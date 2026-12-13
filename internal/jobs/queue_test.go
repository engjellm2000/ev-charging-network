package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"evcharge/internal/jobs"
	"evcharge/internal/testdb"
)

// 200 jobs and 8 workers claiming at once: SKIP LOCKED must hand each job
// to exactly one worker.
func TestSkipLockedClaimsEachJobOnce(t *testing.T) {
	pool := testdb.Open(t, "jobs")
	ctx := context.Background()
	for i := 0; i < 200; i++ {
		if _, _, err := jobs.Enqueue(ctx, pool, "noop", map[string]int{"i": i}, jobs.Options{}); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	seen := map[int64]string{}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			name := fmt.Sprintf("w%d", w)
			for {
				j, err := jobs.Claim(ctx, pool, name)
				if err != nil {
					t.Error(err)
					return
				}
				if j == nil {
					return
				}
				mu.Lock()
				if prev, dup := seen[j.ID]; dup {
					t.Errorf("job %d claimed by %s and %s", j.ID, prev, name)
				}
				seen[j.ID] = name
				mu.Unlock()
				if err := jobs.Complete(ctx, pool, j, name); err != nil {
					t.Error(err)
				}
			}
		}(w)
	}
	wg.Wait()
	if len(seen) != 200 {
		t.Fatalf("claimed %d jobs, want 200", len(seen))
	}
}

func TestPriorityAndRetryAndDeath(t *testing.T) {
	pool := testdb.Open(t, "jobs")
	ctx := context.Background()
	jobs.Enqueue(ctx, pool, "low", nil, jobs.Options{Priority: jobs.PriorityLow})
	jobs.Enqueue(ctx, pool, "critical", nil, jobs.Options{Priority: jobs.PriorityCritical, MaxAttempts: 2})
	j, _ := jobs.Claim(ctx, pool, "w")
	if j == nil || j.Kind != "critical" {
		t.Fatalf("want the critical job first, got %+v", j)
	}
	// Fail it: goes back to the queue with backoff, so it isn't claimable yet.
	if err := jobs.Fail(ctx, pool, j, "w", errors.New("boom"), 0); err != nil {
		t.Fatal(err)
	}
	next, _ := jobs.Claim(ctx, pool, "w")
	if next == nil || next.Kind != "low" {
		t.Fatalf("critical job is backing off; want low next, got %+v", next)
	}
	// Make the retry due now and fail it again: out of attempts, so dead.
	pool.Exec(ctx, `UPDATE jobs SET run_at = now() WHERE id = $1`, j.ID)
	j2, _ := jobs.Claim(ctx, pool, "w")
	if j2 == nil || j2.ID != j.ID || j2.Attempts != 2 {
		t.Fatalf("want retry of job %d on attempt 2, got %+v", j.ID, j2)
	}
	jobs.Fail(ctx, pool, j2, "w", errors.New("boom again"), 0)
	var status string
	pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, j.ID).Scan(&status)
	if status != "dead" {
		t.Fatalf("status %q, want dead", status)
	}
}

func TestDedupeKey(t *testing.T) {
	pool := testdb.Open(t, "jobs")
	ctx := context.Background()
	_, ok1, _ := jobs.Enqueue(ctx, pool, "x", nil, jobs.Options{DedupeKey: "k"})
	_, ok2, _ := jobs.Enqueue(ctx, pool, "x", nil, jobs.Options{DedupeKey: "k"})
	if !ok1 || ok2 {
		t.Fatalf("first enqueue %v, second %v; want true, false", ok1, ok2)
	}
	j, _ := jobs.Claim(ctx, pool, "w")
	jobs.Complete(ctx, pool, j, "w")
	if _, ok3, _ := jobs.Enqueue(ctx, pool, "x", nil, jobs.Options{DedupeKey: "k"}); !ok3 {
		t.Fatal("after the job finished, the key should be free again")
	}
}

// A workflow runs in dependency order; when a step dies, everything
// downstream is skipped while independent branches still run.
func TestWorkflowOrderAndSkip(t *testing.T) {
	pool := testdb.Open(t, "jobs")
	ctx := context.Background()
	wf, ids, err := jobs.StartWorkflow(ctx, pool, "test", []jobs.Task{
		{Name: "a", Kind: "a"},
		{Name: "b", Kind: "b", After: []string{"a"}},
		{Name: "c", Kind: "c", After: []string{"b"}},
		{Name: "side", Kind: "side", After: []string{"a"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	claim := func() *jobs.Job {
		j, err := jobs.Claim(ctx, pool, "w")
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	j := claim()
	if j == nil || j.ID != ids["a"] {
		t.Fatalf("want a first, got %+v", j)
	}
	if extra := claim(); extra != nil {
		t.Fatalf("nothing else may run before a succeeds, got %s", extra.Kind)
	}
	jobs.Complete(ctx, pool, j, "w")

	ran := map[string]bool{}
	for k := 0; k < 2; k++ { // b and side are both ready now
		j := claim()
		if j == nil {
			t.Fatal("expected b and side to be ready")
		}
		ran[j.Kind] = true
		if j.Kind == "b" {
			j.MaxAttempts = j.Attempts // force death on this failure
			pool.Exec(ctx, `UPDATE jobs SET max_attempts = attempts WHERE id = $1`, j.ID)
			jobs.Fail(ctx, pool, j, "w", errors.New("b broke"), 0)
		} else {
			jobs.Complete(ctx, pool, j, "w")
		}
	}
	if !ran["b"] || !ran["side"] {
		t.Fatalf("ran %v", ran)
	}
	var cStatus, wfStatus string
	pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, ids["c"]).Scan(&cStatus)
	pool.QueryRow(ctx, `SELECT status FROM workflow_runs WHERE id = $1`, wf).Scan(&wfStatus)
	if cStatus != "skipped" || wfStatus != "failed" {
		t.Fatalf("c=%s workflow=%s, want skipped/failed", cStatus, wfStatus)
	}
}
