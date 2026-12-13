package jobs

import (
	"context"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Task is one step of a workflow. After names the tasks that must succeed
// before this one may start.
type Task struct {
	Name     string
	Kind     string
	Payload  any
	After    []string
	Priority int
}

// TopoSort orders tasks so every task comes after everything it depends
// on (Kahn's algorithm). Ties are broken by name so the order is stable. It
// fails on unknown dependencies and on cycles, naming the tasks involved.
func TopoSort(tasks []Task) ([]Task, error) {
	byName := make(map[string]Task, len(tasks))
	for _, t := range tasks {
		if _, dup := byName[t.Name]; dup {
			return nil, fmt.Errorf("duplicate task %q", t.Name)
		}
		byName[t.Name] = t
	}
	indeg := make(map[string]int, len(tasks))
	children := map[string][]string{}
	for _, t := range tasks {
		indeg[t.Name] += 0
		for _, dep := range t.After {
			if _, ok := byName[dep]; !ok {
				return nil, fmt.Errorf("task %q depends on unknown task %q", t.Name, dep)
			}
			indeg[t.Name]++
			children[dep] = append(children[dep], t.Name)
		}
	}
	var ready []string
	for name, d := range indeg {
		if d == 0 {
			ready = append(ready, name)
		}
	}
	sort.Strings(ready)
	out := make([]Task, 0, len(tasks))
	for len(ready) > 0 {
		name := ready[0]
		ready = ready[1:]
		out = append(out, byName[name])
		next := children[name]
		sort.Strings(next)
		for _, c := range next {
			indeg[c]--
			if indeg[c] == 0 {
				ready = append(ready, c)
				sort.Strings(ready)
			}
		}
	}
	if len(out) != len(tasks) {
		var stuck []string
		for name, d := range indeg {
			if d > 0 {
				stuck = append(stuck, name)
			}
		}
		sort.Strings(stuck)
		return nil, fmt.Errorf("dependency cycle among %v", stuck)
	}
	return out, nil
}

// StartWorkflow checks the task graph and enqueues every task in one
// transaction, in topological order so that each task's dependencies
// already have job ids. Workers then run each task once its dependencies
// have succeeded (see claimSQL).
func StartWorkflow(ctx context.Context, db *pgxpool.Pool, name string, tasks []Task) (runID int64, ids map[string]int64, err error) {
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		runID, ids, err = StartWorkflowTx(ctx, tx, name, tasks)
		return err
	})
	return runID, ids, err
}

// StartWorkflowTx is StartWorkflow inside the caller's transaction.
func StartWorkflowTx(ctx context.Context, tx pgx.Tx, name string, tasks []Task) (int64, map[string]int64, error) {
	ordered, err := TopoSort(tasks)
	if err != nil {
		return 0, nil, err
	}
	var runID int64
	if err := tx.QueryRow(ctx, `INSERT INTO workflow_runs (name) VALUES ($1) RETURNING id`, name).Scan(&runID); err != nil {
		return 0, nil, err
	}
	ids := map[string]int64{}
	for _, t := range ordered {
		deps := make([]int64, 0, len(t.After))
		for _, d := range t.After {
			deps = append(deps, ids[d])
		}
		payload := t.Payload
		if payload == nil {
			payload = map[string]any{}
		}
		prio := t.Priority
		if prio == 0 {
			prio = PriorityLow
		}
		id, _, err := Enqueue(ctx, tx, t.Kind, payload, Options{Priority: prio, DependsOn: deps, WorkflowID: runID})
		if err != nil {
			return 0, nil, err
		}
		ids[t.Name] = id
	}
	return runID, ids, nil
}
