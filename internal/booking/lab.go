package booking

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/db"
)

// The booking lab: N goroutines try to book the same charger for
// overlapping slots at the same moment, using different strategies. The
// table booking_lab has no exclusion constraint, so app code alone has to
// prevent double booking.
//
//	naive            READ COMMITTED: check for overlap, then insert.
//	                 Everyone checks before anyone inserts, so many succeed.
//	repeatable_read  Same code under REPEATABLE READ. Snapshots don't help:
//	                 nobody updates the same row, so nothing conflicts
//	                 (write skew), and it still double-books.
//	serializable     Same code under SERIALIZABLE. Postgres spots the
//	                 read/write dependency cycle and aborts all but one
//	                 transaction (40001); the losers retry and see the winner.
//	for_update       READ COMMITTED, but first SELECT ... FOR UPDATE on the
//	                 charger row. Bookers for one charger queue on that lock,
//	                 so only one checks at a time.
//	exclusion        The real bookings table: a plain INSERT, and the
//	                 exclusion constraint rejects every overlap.

var Strategies = []string{"naive", "repeatable_read", "serializable", "for_update", "exclusion"}

type LabResult struct {
	Strategy     string  `json:"strategy"`
	Attempts     int     `json:"attempts"`
	Succeeded    int     `json:"succeeded"`
	Rejected     int     `json:"rejected"` // saw the overlap and backed off
	Retries      int     `json:"retries"`  // serialization failures retried
	OtherErrors  int     `json:"other_errors"`
	DoubleBooked int     `json:"double_booked"` // overlapping pairs left behind
	Millis       float64 `json:"millis"`
	Verdict      string  `json:"verdict"`
}

var errOverlap = errors.New("overlap")

// RunLab runs one strategy with n concurrent bookers on chargerID. Every
// booker asks for a slot that overlaps all the others.
func RunLab(ctx context.Context, pool *pgxpool.Pool, strategy string, chargerID, driverID, n int) (*LabResult, error) {
	valid := false
	for _, s := range Strategies {
		valid = valid || s == strategy
	}
	if !valid {
		return nil, fmt.Errorf("unknown strategy %q", strategy)
	}
	// A slot far in the future, away from real bookings; each booker is
	// shifted by one minute, so every pair overlaps.
	base := time.Now().Add(24 * 365 * time.Hour).Truncate(time.Hour)
	if _, err := pool.Exec(ctx, `DELETE FROM booking_lab WHERE charger_id = $1`, chargerID); err != nil {
		return nil, err
	}
	if strategy == "exclusion" {
		if _, err := pool.Exec(ctx, `DELETE FROM bookings WHERE charger_id = $1 AND lower(slot) >= $2`, chargerID, base.Add(-time.Hour)); err != nil {
			return nil, err
		}
	}

	res := &LabResult{Strategy: strategy, Attempts: n}
	var mu sync.Mutex
	var wg sync.WaitGroup
	gate := make(chan struct{})
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-gate // release everyone at once to maximise contention
			s := base.Add(time.Duration(i) * time.Minute)
			e := s.Add(45 * time.Minute)
			retries, err := labBook(ctx, pool, strategy, chargerID, driverID, fmt.Sprintf("lab-%d", i), s, e)
			mu.Lock()
			defer mu.Unlock()
			res.Retries += retries
			switch {
			case err == nil:
				res.Succeeded++
			case errors.Is(err, errOverlap) || errors.Is(err, ErrSlotTaken):
				res.Rejected++
			default:
				res.OtherErrors++
			}
		}(i)
	}
	close(gate)
	wg.Wait()
	res.Millis = float64(time.Since(start).Microseconds()) / 1000

	// Count overlapping pairs actually stored.
	var q string
	if strategy == "exclusion" {
		q = `SELECT count(*) FROM bookings a JOIN bookings b ON a.id < b.id AND a.charger_id = b.charger_id AND a.slot && b.slot
		     WHERE a.charger_id = $1 AND lower(a.slot) >= $2 AND a.status IN ('pending_payment','confirmed') AND b.status IN ('pending_payment','confirmed')`
	} else {
		q = `SELECT count(*) FROM booking_lab a JOIN booking_lab b ON a.id < b.id AND a.charger_id = b.charger_id AND a.slot && b.slot
		     WHERE a.charger_id = $1 AND lower(a.slot) >= $2`
	}
	if err := pool.QueryRow(ctx, q, chargerID, base.Add(-time.Hour)).Scan(&res.DoubleBooked); err != nil {
		return nil, err
	}
	switch {
	case res.DoubleBooked > 0:
		res.Verdict = fmt.Sprintf("BROKEN: %d overlapping pairs stored", res.DoubleBooked)
	case res.Succeeded == 1:
		res.Verdict = "correct: exactly one booking won"
	default:
		res.Verdict = fmt.Sprintf("no overlaps, %d bookings stored", res.Succeeded)
	}
	// Clean up the lab rows in the real table so the dashboard stays tidy.
	if strategy == "exclusion" {
		_, _ = pool.Exec(ctx, `DELETE FROM bookings WHERE charger_id = $1 AND lower(slot) >= $2`, chargerID, base.Add(-time.Hour))
	}
	return res, nil
}

func labBook(ctx context.Context, pool *pgxpool.Pool, strategy string, chargerID, driverID int, who string, s, e time.Time) (retries int, err error) {
	if strategy == "exclusion" {
		_, err := pool.Exec(ctx, `INSERT INTO bookings (charger_id, driver_id, slot) VALUES ($1, $2, tstzrange($3, $4, '[)'))`, chargerID, driverID, s, e)
		if db.SQLState(err) == db.ExclusionViolation {
			return 0, ErrSlotTaken
		}
		return 0, err
	}

	iso := pgx.ReadCommitted
	switch strategy {
	case "repeatable_read":
		iso = pgx.RepeatableRead
	case "serializable":
		iso = pgx.Serializable
	}
	for attempt := 0; ; attempt++ {
		err = pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: iso}, func(tx pgx.Tx) error {
			if strategy == "for_update" {
				// Lock the parent row. Every booker for this charger takes the
				// same lock, so they go through the check one at a time.
				if _, err := tx.Exec(ctx, `SELECT 1 FROM chargers WHERE id = $1 FOR UPDATE`, chargerID); err != nil {
					return err
				}
			}
			var clash bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM booking_lab WHERE charger_id = $1 AND slot && tstzrange($2, $3, '[)'))`,
				chargerID, s, e).Scan(&clash); err != nil {
				return err
			}
			if clash {
				return errOverlap
			}
			// Simulate app work between check and insert (payment lookup,
			// pricing...). This widens the race window, as real code does.
			if _, err := tx.Exec(ctx, `SELECT pg_sleep(0.02)`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO booking_lab (charger_id, driver, slot) VALUES ($1, $2, tstzrange($3, $4, '[)'))`, chargerID, who, s, e)
			return err
		})
		code := db.SQLState(err)
		if (code == db.SerializationFailure || code == db.DeadlockDetected) && attempt < 20 {
			retries++
			time.Sleep(time.Duration(attempt+1) * 5 * time.Millisecond)
			continue
		}
		return retries, err
	}
}
