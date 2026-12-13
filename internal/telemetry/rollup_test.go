package telemetry_test

import (
	"context"
	"math"
	"testing"
	"time"

	"evcharge/internal/telemetry"
	"evcharge/internal/testdb"
)

func TestPartitionsAndRollups(t *testing.T) {
	pool := testdb.Open(t, "telemetry")
	ctx := context.Background()
	parts := &telemetry.Partitions{DB: pool, Ahead: 1, Retention: 72 * time.Hour}
	live := telemetry.NewLive(10, 3)
	in := telemetry.NewIngestor(pool, live, parts)

	// Readings for 3 full minutes, two hours ago (closed buckets). Charger 1
	// draws 60 kW, then 120 kW, then 0. The partition for that day doesn't
	// exist yet: the ingestor must create it on the fly.
	start := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
	powers := []float64{60, 120, 0}
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { in.Run(cctx); close(done) }()
	for m, p := range powers {
		for s := 0; s < 60; s += 2 {
			in.In <- telemetry.Reading{ChargerID: 1, TS: start.Add(time.Duration(m)*time.Minute + time.Duration(s)*time.Second),
				PowerKW: p, TempC: 30 + float64(m), Status: 1}
		}
	}
	time.Sleep(1500 * time.Millisecond)
	cancel()
	<-done
	if in.Written() != 90 {
		t.Fatalf("wrote %d rows, want 90", in.Written())
	}

	list, err := parts.List(ctx)
	if err != nil || len(list) == 0 {
		t.Fatalf("partitions %v err %v", list, err)
	}

	if _, err := telemetry.RollupMinute(ctx, pool); err != nil {
		t.Fatal(err)
	}
	pts, err := telemetry.Series(ctx, pool, 1, "minute", start.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(pts) != 3 || pts[0].AvgPower != 60 || pts[1].AvgPower != 120 || pts[2].AvgPower != 0 {
		t.Fatalf("minute points %+v", pts)
	}
	// Re-running is idempotent: nothing new, nothing doubled.
	if _, err := telemetry.RollupMinute(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := telemetry.RollupHour(ctx, pool); err != nil {
		t.Fatal(err)
	}
	hrs, _ := telemetry.Series(ctx, pool, 1, "hour", start.Add(-time.Hour))
	if len(hrs) != 1 {
		t.Fatalf("hour points %+v", hrs)
	}
	// Energy: 1 min at 60 kW + 1 min at 120 kW = 3 kWh. Avg power over 90 samples = 60.
	if math.Abs(hrs[0].Energy-3) > 1e-6 || math.Abs(hrs[0].AvgPower-60) > 1e-6 {
		t.Fatalf("hour energy %.4f avg %.4f", hrs[0].Energy, hrs[0].AvgPower)
	}
	n, err := telemetry.DailyReport(ctx, pool, start)
	if err != nil || n == 0 {
		t.Fatalf("daily report rows %d err %v", n, err)
	}
}
