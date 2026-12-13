package booking_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"evcharge/internal/booking"
	"evcharge/internal/testdb"
)

func TestExclusionConstraint(t *testing.T) {
	pool := testdb.Open(t, "booking")
	ctx := context.Background()
	s := &booking.Service{DB: pool}
	pool.Exec(ctx, `DELETE FROM bookings`)
	base := time.Now().Add(48 * time.Hour).Truncate(time.Hour)

	a, err := s.Create(ctx, "test", booking.Request{ChargerID: 1, DriverID: 1, Start: base, End: base.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	// Overlaps by 30 minutes.
	_, err = s.Create(ctx, "test", booking.Request{ChargerID: 1, DriverID: 2, Start: base.Add(30 * time.Minute), End: base.Add(90 * time.Minute)})
	if !errors.Is(err, booking.ErrSlotTaken) {
		t.Fatalf("want ErrSlotTaken, got %v", err)
	}
	// Back-to-back is fine: ranges are [start, end).
	if _, err := s.Create(ctx, "test", booking.Request{ChargerID: 1, DriverID: 2, Start: base.Add(time.Hour), End: base.Add(2 * time.Hour)}); err != nil {
		t.Fatalf("adjacent slot rejected: %v", err)
	}
	// Same time on another charger is fine.
	if _, err := s.Create(ctx, "test", booking.Request{ChargerID: 2, DriverID: 2, Start: base, End: base.Add(time.Hour)}); err != nil {
		t.Fatalf("other charger rejected: %v", err)
	}
	// Cancelling frees the slot: the constraint only covers live bookings.
	if _, err := s.Cancel(ctx, "test", a.ID, "changed plans"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, "test", booking.Request{ChargerID: 1, DriverID: 2, Start: base.Add(30 * time.Minute), End: base.Add(time.Hour)}); err != nil {
		t.Fatalf("slot should be free after cancel: %v", err)
	}
}

func TestExpiryJobAndAudit(t *testing.T) {
	pool := testdb.Open(t, "booking")
	ctx := context.Background()
	s := &booking.Service{DB: pool}
	start := time.Now().Add(72 * time.Hour).Truncate(time.Hour)
	b, err := s.Create(ctx, "alice", booking.Request{ChargerID: 3, DriverID: 1, Start: start, End: start.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	var runAt time.Time
	if err := pool.QueryRow(ctx, `SELECT run_at FROM jobs WHERE kind = $1 AND (payload->>'booking_id')::bigint = $2`,
		booking.JobExpire, b.ID).Scan(&runAt); err != nil {
		t.Fatalf("expiry job not enqueued with the booking: %v", err)
	}
	if d := runAt.Sub(b.CreatedAt); d != booking.PaymentWindow {
		t.Fatalf("expiry due after %v, want %v", d, booking.PaymentWindow)
	}
	expired, err := s.ExpireIfUnpaid(ctx, b.ID)
	if err != nil || !expired {
		t.Fatalf("expired=%v err=%v", expired, err)
	}
	// Running the job twice is harmless.
	if again, _ := s.ExpireIfUnpaid(ctx, b.ID); again {
		t.Fatal("second expiry should be a no-op")
	}
	if _, err := s.Pay(ctx, "alice", b.ID); !errors.Is(err, booking.ErrBadState) {
		t.Fatalf("paying an expired booking: want ErrBadState, got %v", err)
	}
	var actors []string
	rows, _ := pool.Query(ctx, `SELECT actor || ':' || action FROM audit_log WHERE table_name = 'bookings' AND row_id = $1 ORDER BY id`, b.ID)
	for rows.Next() {
		var a string
		rows.Scan(&a)
		actors = append(actors, a)
	}
	if len(actors) != 2 || actors[0] != "alice:INSERT" || actors[1] != "job:expire_booking:UPDATE" {
		t.Fatalf("audit trail %v", actors)
	}
}

func TestOverheatedChargerCannotBeBooked(t *testing.T) {
	pool := testdb.Open(t, "booking")
	ctx := context.Background()
	pool.Exec(ctx, `UPDATE chargers SET health = 'overheated' WHERE id = 5`)
	s := &booking.Service{DB: pool}
	start := time.Now().Add(96 * time.Hour)
	_, err := s.Create(ctx, "test", booking.Request{ChargerID: 5, DriverID: 1, Start: start, End: start.Add(time.Hour)})
	if !errors.Is(err, booking.ErrChargerUnusable) {
		t.Fatalf("want ErrChargerUnusable, got %v", err)
	}
}

func TestLabShowsTheAnomaly(t *testing.T) {
	pool := testdb.Open(t, "booking")
	ctx := context.Background()
	want := map[string]bool{"naive": false, "repeatable_read": false, "serializable": true, "for_update": true, "exclusion": true}
	for _, st := range booking.Strategies {
		r, err := booking.RunLab(ctx, pool, st, 1, 4, 12)
		if err != nil {
			t.Fatal(err)
		}
		safe := r.DoubleBooked == 0 && r.Succeeded == 1
		if want[st] && !safe {
			t.Errorf("%s should be safe: %+v", st, r)
		}
		if !want[st] && r.DoubleBooked == 0 {
			// The race isn't guaranteed to show; it usually does with the sleep.
			t.Logf("%s happened to avoid the race this run: %+v", st, r)
		}
	}
}

// Writers racing on one charger must lose cleanly (ErrSlotTaken), never by
// deadlock. Each round races 30 inserts for one empty slot, plus 20 inserts
// against a pending booking that is being confirmed at the same moment.
// Before the charger lock (see LockChargers), both races produced
// "deadlock detected" under load.
func TestRacingWritersNeverDeadlock(t *testing.T) {
	pool := testdb.Open(t, "booking")
	ctx := context.Background()
	s := &booking.Service{DB: pool}
	pool.Exec(ctx, `DELETE FROM bookings`)
	base := time.Now().Add(72 * time.Hour).Truncate(time.Hour)

	for round := 0; round < 25; round++ {
		free := base.Add(time.Duration(round) * 4 * time.Hour)
		held := free.Add(2 * time.Hour)
		pending, err := s.Create(ctx, "test", booking.Request{ChargerID: 3, DriverID: 1, Start: held, End: held.Add(time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		var wins int
		var bad []error
		start := make(chan struct{})
		try := func(from time.Time) {
			defer wg.Done()
			<-start
			_, err := s.Create(ctx, "test", booking.Request{ChargerID: 3, DriverID: 2, Start: from, End: from.Add(30 * time.Minute)})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				wins++
			case !errors.Is(err, booking.ErrSlotTaken):
				bad = append(bad, err)
			}
		}
		for i := 0; i < 30; i++ {
			wg.Add(1)
			go try(free.Add(time.Duration(i) * time.Minute)) // all overlap each other
		}
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go try(held.Add(time.Duration(i) * 3 * time.Minute)) // all overlap the pending booking
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := s.Pay(ctx, "test", pending.ID); err != nil {
				mu.Lock()
				bad = append(bad, err)
				mu.Unlock()
			}
		}()
		close(start)
		wg.Wait()
		if len(bad) > 0 {
			t.Fatalf("round %d: unexpected errors (want only ErrSlotTaken): %v", round, bad)
		}
		if wins != 1 {
			t.Fatalf("round %d: %d inserts won the free slot, want exactly 1", round, wins)
		}
	}
}
