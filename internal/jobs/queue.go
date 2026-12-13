// Package jobs is a job queue on plain Postgres: workers claim jobs with
// FOR UPDATE SKIP LOCKED, failed jobs are retried with exponential backoff,
// higher priorities run first, and jobs can depend on other jobs (workflows).
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DBTX is satisfied by *pgxpool.Pool, *pgx.Conn and pgx.Tx, so jobs can be
// enqueued inside the caller's transaction. A booking and its expiry job
// commit together or not at all.
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Priorities. Higher runs first.
const (
	PriorityCritical = 1000 // safety: overheated charger
	PriorityHigh     = 500  // driver-facing: re-plan a trip
	PriorityNormal   = 100  // booking expiry
	PriorityLow      = 10   // maintenance: rollups, reports
)

type Job struct {
	ID          int64           `json:"id"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	Status      string          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	RunAt       time.Time       `json:"run_at"`
	DependsOn   []int64         `json:"depends_on"`
	WorkflowID  *int64          `json:"workflow_id"`
	LastError   *string         `json:"last_error"`
	CreatedAt   time.Time       `json:"created_at"`
	FinishedAt  *time.Time      `json:"finished_at"`
}

// Decode unmarshals the payload into v.
func (j *Job) Decode(v any) error { return json.Unmarshal(j.Payload, v) }

type Options struct {
	Priority    int
	RunAt       time.Time // zero means now
	MaxAttempts int
	DedupeKey   string // if set, at most one queued/running job has this key
	DependsOn   []int64
	WorkflowID  int64
}

// Enqueue adds a job. With a DedupeKey that is already live it adds nothing
// and returns (0, false, nil).
func Enqueue(ctx context.Context, q DBTX, kind string, payload any, o Options) (int64, bool, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, false, err
	}
	if o.Priority == 0 {
		o.Priority = PriorityNormal
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 5
	}
	var runAt any
	if !o.RunAt.IsZero() {
		runAt = o.RunAt
	}
	var dedupe any
	if o.DedupeKey != "" {
		dedupe = o.DedupeKey
	}
	var wf any
	if o.WorkflowID != 0 {
		wf = o.WorkflowID
	}
	deps := o.DependsOn
	if deps == nil {
		deps = []int64{}
	}
	var id int64
	err = q.QueryRow(ctx, `
		INSERT INTO jobs (kind, payload, priority, max_attempts, run_at, dedupe_key, depends_on, workflow_id)
		VALUES ($1, $2, $3, $4, coalesce($5::timestamptz, now()), $6, $7, $8)
		ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running')
		DO NOTHING
		RETURNING id`,
		kind, body, o.Priority, o.MaxAttempts, runAt, dedupe, deps, wf).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("enqueue %s: %w", kind, err)
	}
	return id, true, nil
}

// claimSQL takes one ready job. "Ready" means queued, due, and every job it
// depends on has succeeded. SKIP LOCKED makes concurrent workers pass over
// rows another worker is claiming right now instead of waiting on them, so N
// workers claim N different jobs without blocking each other.
const claimSQL = `
WITH next AS (
    SELECT j.id
    FROM jobs j
    WHERE j.status = 'queued'
      AND j.run_at <= now()
      AND NOT EXISTS (
          SELECT 1 FROM jobs d
          WHERE d.id = ANY (j.depends_on) AND d.status <> 'succeeded')
    ORDER BY j.priority DESC, j.run_at, j.id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
UPDATE jobs j
SET status = 'running', attempts = j.attempts + 1, locked_by = $1, locked_at = now()
FROM next
WHERE j.id = next.id
RETURNING j.id, j.kind, j.payload, j.priority, j.status, j.attempts, j.max_attempts,
          j.run_at, j.depends_on, j.workflow_id, j.last_error, j.created_at, j.finished_at`

func scanJob(row pgx.Row) (*Job, error) {
	j := &Job{}
	err := row.Scan(&j.ID, &j.Kind, &j.Payload, &j.Priority, &j.Status, &j.Attempts, &j.MaxAttempts,
		&j.RunAt, &j.DependsOn, &j.WorkflowID, &j.LastError, &j.CreatedAt, &j.FinishedAt)
	return j, err
}

// Claim takes the next ready job for worker, or returns (nil, nil).
func Claim(ctx context.Context, q DBTX, worker string) (*Job, error) {
	j, err := scanJob(q.QueryRow(ctx, claimSQL, worker))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return j, err
}

// Complete marks a job done. The locked_by check stops a worker whose job
// was already reclaimed by the reaper from overwriting the newer run.
func Complete(ctx context.Context, q DBTX, j *Job, worker string) error {
	_, err := q.Exec(ctx, `
		UPDATE jobs SET status = 'succeeded', finished_at = now(), locked_by = NULL, last_error = NULL
		WHERE id = $1 AND locked_by = $2 AND status = 'running'`, j.ID, worker)
	if err == nil && j.WorkflowID != nil {
		err = settleWorkflow(ctx, q, *j.WorkflowID)
	}
	return err
}

// permanentError marks an error that retrying can't fix.
type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent wraps err so the job goes straight to dead with no retries.
func Permanent(err error) error { return permanentError{err} }

// Backoff is the delay before retry n (1-based): 2s, 4s, 8s ... up to 5 min.
// A worker adds up to 25% random jitter so that failing jobs don't all
// retry at the same moment.
func Backoff(attempt int) time.Duration {
	d := time.Duration(1<<min(attempt, 12)) * time.Second
	return min(d, 5*time.Minute)
}

// Fail records an error. The job is retried later or, once it is out of
// attempts (or the error is permanent), marked dead. Jobs that depend on a
// dead job are skipped, all the way down the chain.
func Fail(ctx context.Context, q DBTX, j *Job, worker string, cause error, jitter time.Duration) error {
	msg := cause.Error()
	var perm permanentError
	if j.Attempts < j.MaxAttempts && !errors.As(cause, &perm) {
		delay := Backoff(j.Attempts) + jitter
		_, err := q.Exec(ctx, `
			UPDATE jobs SET status = 'queued', locked_by = NULL, locked_at = NULL,
			       last_error = $3, run_at = now() + make_interval(secs => $4)
			WHERE id = $1 AND locked_by = $2 AND status = 'running'`,
			j.ID, worker, msg, delay.Seconds())
		return err
	}
	tag, err := q.Exec(ctx, `
		UPDATE jobs SET status = 'dead', finished_at = now(), locked_by = NULL, last_error = $3
		WHERE id = $1 AND locked_by = $2 AND status = 'running'`, j.ID, worker, msg)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	if _, err := q.Exec(ctx, `
		WITH RECURSIVE downstream AS (
		    SELECT id FROM jobs WHERE $1 = ANY (depends_on) AND status = 'queued'
		    UNION
		    SELECT j.id FROM jobs j JOIN downstream d ON d.id = ANY (j.depends_on)
		    WHERE j.status = 'queued')
		UPDATE jobs SET status = 'skipped', finished_at = now(),
		       last_error = 'skipped: dependency ' || $1::bigint::text || ' failed'
		WHERE id IN (SELECT id FROM downstream)`, j.ID); err != nil {
		return err
	}
	if j.WorkflowID != nil {
		return settleWorkflow(ctx, q, *j.WorkflowID)
	}
	return nil
}

// settleWorkflow closes a workflow run once none of its jobs are left to run.
func settleWorkflow(ctx context.Context, q DBTX, wf int64) error {
	_, err := q.Exec(ctx, `
		UPDATE workflow_runs w
		SET status = CASE WHEN EXISTS (SELECT 1 FROM jobs WHERE workflow_id = w.id AND status IN ('dead', 'skipped'))
		                  THEN 'failed' ELSE 'succeeded' END,
		    finished_at = now()
		WHERE w.id = $1 AND w.status = 'running'
		  AND NOT EXISTS (SELECT 1 FROM jobs WHERE workflow_id = w.id AND status IN ('queued', 'running'))`, wf)
	return err
}

// ReapStale puts jobs back in the queue if they have been running longer
// than timeout, which usually means the worker crashed. Jobs already out of
// attempts are marked dead instead.
func ReapStale(ctx context.Context, q DBTX, timeout time.Duration) (int64, error) {
	tag, err := q.Exec(ctx, `
		UPDATE jobs
		SET status      = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
		    finished_at = CASE WHEN attempts >= max_attempts THEN now() END,
		    last_error  = 'worker lost (lock timeout)',
		    locked_by   = NULL, locked_at = NULL
		WHERE status = 'running' AND locked_at < now() - make_interval(secs => $1)`, timeout.Seconds())
	return tag.RowsAffected(), err
}

// Recent lists the latest jobs, newest first.
func Recent(ctx context.Context, q DBTX, limit int) ([]Job, error) {
	rows, err := q.Query(ctx, `
		SELECT id, kind, payload, priority, status, attempts, max_attempts, run_at,
		       depends_on, workflow_id, last_error, created_at, finished_at
		FROM jobs ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Job, error) {
		j, err := scanJob(r)
		return *j, err
	})
}
