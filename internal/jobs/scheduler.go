package jobs

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Periodic describes a recurring job. Slots are aligned to Every, shifted
// by Offset: Every=24h with Offset=5m means 00:05 UTC each day.
type Periodic struct {
	Name   string
	Every  time.Duration
	Offset time.Duration
	// Fire enqueues the work for one slot inside tx. Most schedules enqueue
	// a single job; the nightly one starts a workflow.
	Fire func(ctx context.Context, tx pgx.Tx, slot time.Time) error
}

// Slot returns the start of the slot that contains t.
func (p Periodic) Slot(t time.Time) time.Time {
	return t.Add(-p.Offset).Truncate(p.Every).Add(p.Offset)
}

// Scheduler fires each Periodic once per slot, even with several app
// instances running. Firing is a conditional UPDATE of schedules.last_slot,
// and only the instance whose UPDATE changes a row enqueues the work, in
// the same transaction.
type Scheduler struct {
	DB    *pgxpool.Pool
	Specs []Periodic
	Tick  time.Duration
}

func (s *Scheduler) Run(ctx context.Context) {
	tick := s.Tick
	if tick == 0 {
		tick = 5 * time.Second
	}
	for _, sp := range s.Specs {
		if _, err := s.DB.Exec(ctx, `INSERT INTO schedules (name) VALUES ($1) ON CONFLICT DO NOTHING`, sp.Name); err != nil {
			slog.Error("scheduler init", "err", err)
		}
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		s.fireDue(ctx, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Scheduler) fireDue(ctx context.Context, now time.Time) {
	for _, sp := range s.Specs {
		slot := sp.Slot(now.UTC())
		err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
			tag, err := tx.Exec(ctx, `UPDATE schedules SET last_slot = $2 WHERE name = $1 AND last_slot < $2`, sp.Name, slot)
			if err != nil || tag.RowsAffected() == 0 {
				return err // already fired for this slot (here or elsewhere)
			}
			return sp.Fire(ctx, tx, slot)
		})
		if err != nil && ctx.Err() == nil {
			slog.Error("scheduler fire", "name", sp.Name, "err", err)
		}
	}
}
