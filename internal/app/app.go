// Package app wires the parts into one running system: simulator ->
// ingestor -> health alarms -> job queue -> trip re-planning, plus the
// periodic rollups and the nightly workflow.
package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/auth"
	"evcharge/internal/booking"
	"evcharge/internal/cluster"
	"evcharge/internal/jobs"
	"evcharge/internal/metrics"
	"evcharge/internal/payments"
	"evcharge/internal/ratelimit"
	"evcharge/internal/roadgraph"
	"evcharge/internal/telemetry"
	"evcharge/internal/trip"
)

// Job kinds.
const (
	JobOverheat       = "charger_overheated"
	JobRecovered      = "charger_recovered"
	JobRollupMinute   = "rollup_minute"
	JobRollupHour     = "rollup_hour"
	JobDailyReport    = "daily_report"
	JobEnsurePart     = "ensure_partitions"
	JobDropPartitions = "drop_old_partitions"
	JobPruneJobs      = "prune_jobs"
	JobPruneLimits    = "prune_rate_buckets"
)

// Notification channels between instances.
const (
	ChanReadings = "evcharge_readings" // telemetry batches from the leader
	ChanFaults   = "evcharge_faults"   // operator fault injection, for the leader's simulator
	ChanChargers = "evcharge_chargers" // a charger's status or health changed (database trigger)
)

type App struct {
	DB         *pgxpool.Pool
	Graph      *roadgraph.Graph
	Bookings   *booking.Service
	Trips      *trip.Service
	Live       *telemetry.Live
	Ingestor   *telemetry.Ingestor
	Simulator  *telemetry.Simulator
	Partitions *telemetry.Partitions
	Workers    *jobs.Pool
	Scheduler  *jobs.Scheduler
	Payments   *payments.Service
	Auth       *auth.Store
	Node       *cluster.Node
	// Changes fires when a charger changes anywhere in the cluster.
	Changes *Signal
}

func New(ctx context.Context, pool *pgxpool.Pool, workers int) (*App, error) {
	g, err := roadgraph.Load(ctx, pool)
	if err != nil {
		return nil, err
	}
	if len(g.Nodes) == 0 {
		return nil, fmt.Errorf("road graph is empty: run `evcharge seed` first")
	}
	a := &App{DB: pool, Graph: g}
	a.Bookings = &booking.Service{DB: pool}
	a.Trips = &trip.Service{DB: pool, Graph: g}
	a.Partitions = &telemetry.Partitions{DB: pool, Ahead: 3, Retention: 72 * time.Hour}
	a.Live = telemetry.NewLive(300, 15)
	a.Ingestor = telemetry.NewIngestor(pool, a.Live, a.Partitions)
	a.Simulator = telemetry.NewSimulator(pool, a.Ingestor.In)
	a.Payments = &payments.Service{DB: pool}
	a.Auth = &auth.Store{DB: pool}
	registerGauges(pool)
	a.Changes = &Signal{}
	a.Node = cluster.NewNode(pool)
	a.wireCluster()
	a.Workers = jobs.NewPool(pool, workers)
	a.registerHandlers()
	a.Scheduler = &jobs.Scheduler{DB: pool, Specs: a.periodic()}

	// Start the alarm state from the database, so a restart doesn't raise
	// alarms again for chargers already flagged.
	rows, err := pool.Query(ctx, `SELECT id, health = 'overheated' FROM chargers`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id int
		var hot bool
		if err := rows.Scan(&id, &hot); err != nil {
			return nil, err
		}
		a.Live.SetOverheated(id, hot)
	}
	rows.Close()

	// Telemetry -> job queue. The ingest loop only enqueues; the work runs
	// on a worker. The dedupe key keeps one pending alarm per charger.
	a.Ingestor.OnHealth = func(chargerID int, overheated bool, tempC float64) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		kind, prio := JobRecovered, jobs.PriorityNormal
		if overheated {
			kind, prio = JobOverheat, jobs.PriorityCritical
		}
		slog.Warn("charger health change", "charger", chargerID, "overheated", overheated, "temp_avg", tempC)
		_, _, err := jobs.Enqueue(ctx, pool, kind, map[string]any{"charger_id": chargerID, "temp_c": tempC},
			jobs.Options{Priority: prio, DedupeKey: fmt.Sprintf("%s:%d", kind, chargerID)})
		if err != nil {
			slog.Error("enqueue health job", "err", err)
		}
	}
	return a, nil
}

// Run starts every background loop and blocks until ctx ends.
func (a *App) Run(ctx context.Context) {
	if _, err := a.Partitions.EnsureUpcoming(ctx); err != nil {
		slog.Error("ensure partitions", "err", err)
	}
	var wg sync.WaitGroup
	// The simulator isn't in this list: only the cluster leader runs it
	// (see wireCluster), so several instances don't triple the telemetry.
	for _, f := range []func(context.Context){a.Ingestor.Run, a.Node.Run, a.Workers.Run, a.Scheduler.Run} {
		wg.Add(1)
		go func(f func(context.Context)) { defer wg.Done(); f(ctx) }(f)
	}
	wg.Wait()
}

// wireCluster connects this instance to the others through Postgres.
//
//   - The leader runs the charger simulator. Its readings are stored by its
//     ingestor, which then publishes each batch; the other instances add
//     them to their live view, so every instance's dashboard shows the
//     same chargers.
//   - Fault injection may arrive at any instance and is published to all;
//     whichever leads applies it.
//   - Charger changes (a database trigger) wake every live stream.
func (a *App) wireCluster() {
	n := a.Node
	n.OnLeader = a.Simulator.Run
	n.OnResync = a.Changes.Fire
	n.Metrics = OwnMetrics
	a.Ingestor.Publish = func(batch []telemetry.Reading) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, chunk := range encodeReadings(n.ID, batch) {
			if err := n.Publish(ctx, ChanReadings, chunk); err != nil {
				slog.Warn("publish readings", "err", err)
				return
			}
		}
	}
	n.Listen(ChanReadings, func(payload string) {
		from, rs, err := decodeReadings(payload)
		if err != nil {
			slog.Warn("bad readings notification", "err", err)
			return
		}
		if from != n.ID { // our own readings are already in Live
			a.Live.Apply(rs)
		}
	})
	n.Listen(ChanFaults, func(payload string) {
		var f struct {
			ChargerID int     `json:"charger_id"`
			Seconds   float64 `json:"seconds"`
		}
		if json.Unmarshal([]byte(payload), &f) != nil {
			return
		}
		if f.Seconds > 0 {
			a.Simulator.Overheat(f.ChargerID, time.Duration(f.Seconds*float64(time.Second)))
		} else {
			a.Simulator.Cool(f.ChargerID)
		}
	})
	n.Listen(ChanChargers, func(string) { a.Changes.Fire() })
}

// Fault makes a charger run hot for d in the simulator, wherever the
// simulator runs; d = 0 ends a fault.
func (a *App) Fault(ctx context.Context, chargerID int, d time.Duration) error {
	return a.Node.Publish(ctx, ChanFaults, map[string]any{"charger_id": chargerID, "seconds": d.Seconds()})
}

// Readings travel as {"from": node, "r": [[charger, unix ms, kW, °C, status], ...]}
// in chunks that stay under NOTIFY's 8000-byte payload limit.
func encodeReadings(from string, batch []telemetry.Reading) []string {
	var out []string
	var b strings.Builder
	start := func() { b.Reset(); fmt.Fprintf(&b, `{"from":%q,"r":[`, from) }
	start()
	n := 0
	for _, r := range batch {
		item := fmt.Sprintf("[%d,%d,%.1f,%.1f,%d]", r.ChargerID, r.TS.UnixMilli(), r.PowerKW, r.TempC, r.Status)
		if n > 0 && b.Len()+len(item)+3 > 7500 {
			b.WriteString("]}")
			out = append(out, b.String())
			start()
			n = 0
		}
		if n > 0 {
			b.WriteByte(',')
		}
		b.WriteString(item)
		n++
	}
	if n > 0 {
		b.WriteString("]}")
		out = append(out, b.String())
	}
	return out
}

func decodeReadings(payload string) (string, []telemetry.Reading, error) {
	var msg struct {
		From string       `json:"from"`
		R    [][5]float64 `json:"r"`
	}
	if err := json.Unmarshal([]byte(payload), &msg); err != nil {
		return "", nil, err
	}
	rs := make([]telemetry.Reading, len(msg.R))
	for i, x := range msg.R {
		rs[i] = telemetry.Reading{ChargerID: int(x[0]), TS: time.UnixMilli(int64(x[1])),
			PowerKW: x[2], TempC: x[3], Status: int16(x[4])}
	}
	return msg.From, rs, nil
}

// Signal is a broadcast: every goroutine waiting on Wait wakes when Fire
// is called. (A channel is closed and replaced, since a closed channel is
// the one thing all receivers see.)
type Signal struct {
	mu sync.Mutex
	ch chan struct{}
}

func (s *Signal) Wait() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

func (s *Signal) Fire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ch != nil {
		close(s.ch)
	}
	s.ch = make(chan struct{})
}

// SharedGaugePrefix marks gauges read from the database: every instance
// reports the same value, so cluster totals take one copy, not the sum.
const SharedGaugePrefix = "evcharge_jobs_queued"

// OwnMetrics is this process's metrics plus two process facts, as sent in
// the cluster heartbeat.
func OwnMetrics() map[string]float64 {
	m := metrics.Default.Snapshot()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	m["process_goroutines"] = float64(runtime.NumGoroutine())
	m["process_heap_bytes"] = float64(mem.HeapAlloc)
	return m
}

func (a *App) registerHandlers() {
	w := a.Workers
	w.Handle(booking.JobExpire, func(ctx context.Context, j *jobs.Job) error {
		var p struct {
			BookingID int64 `json:"booking_id"`
		}
		if err := j.Decode(&p); err != nil {
			return jobs.Permanent(err)
		}
		expired, err := a.Bookings.ExpireIfUnpaid(ctx, p.BookingID)
		if expired {
			slog.Info("expired unpaid booking", "booking", p.BookingID)
		}
		return err
	})
	w.Handle(JobOverheat, func(ctx context.Context, j *jobs.Job) error {
		var p struct {
			ChargerID int     `json:"charger_id"`
			TempC     float64 `json:"temp_c"`
		}
		if err := j.Decode(&p); err != nil {
			return jobs.Permanent(err)
		}
		return pgx.BeginFunc(ctx, a.DB, func(tx pgx.Tx) error {
			n, err := trip.HandleOverheat(ctx, tx, p.ChargerID, p.TempC, time.Now())
			if err == nil {
				slog.Warn("charger taken out of service", "charger", p.ChargerID, "bookings_cancelled", n)
			}
			return err
		})
	})
	w.Handle(JobRecovered, func(ctx context.Context, j *jobs.Job) error {
		var p struct {
			ChargerID int `json:"charger_id"`
		}
		if err := j.Decode(&p); err != nil {
			return jobs.Permanent(err)
		}
		return pgx.BeginFunc(ctx, a.DB, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT set_config('app.actor', 'job:charger_recovered', true)`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE chargers SET health = 'ok', updated_at = now() WHERE id = $1`, p.ChargerID)
			return err
		})
	})
	w.Handle(trip.JobReplan, func(ctx context.Context, j *jobs.Job) error {
		var p struct {
			TripID int64  `json:"trip_id"`
			Reason string `json:"reason"`
		}
		if err := j.Decode(&p); err != nil {
			return jobs.Permanent(err)
		}
		t, err := a.Trips.Replan(ctx, p.TripID, p.Reason)
		if err == nil && t != nil {
			slog.Info("trip re-planned", "trip", t.ID, "status", t.Status, "revision", t.Revision)
		}
		return err
	})
	w.Handle(JobRollupMinute, func(ctx context.Context, j *jobs.Job) error {
		_, err := telemetry.RollupMinute(ctx, a.DB)
		return err
	})
	w.Handle(JobRollupHour, func(ctx context.Context, j *jobs.Job) error {
		_, err := telemetry.RollupHour(ctx, a.DB)
		return err
	})
	w.Handle(JobDailyReport, func(ctx context.Context, j *jobs.Job) error {
		var p struct {
			Day string `json:"day"`
		}
		_ = j.Decode(&p)
		day := time.Now().UTC().AddDate(0, 0, -1)
		if p.Day != "" {
			d, err := time.Parse("2006-01-02", p.Day)
			if err != nil {
				return jobs.Permanent(err)
			}
			day = d
		}
		n, err := telemetry.DailyReport(ctx, a.DB, day)
		slog.Info("daily report", "day", day.Format("2006-01-02"), "rows", n)
		return err
	})
	w.Handle(JobEnsurePart, func(ctx context.Context, j *jobs.Job) error {
		_, err := a.Partitions.EnsureUpcoming(ctx)
		return err
	})
	w.Handle(JobDropPartitions, func(ctx context.Context, j *jobs.Job) error {
		_, err := a.Partitions.DropExpired(ctx)
		return err
	})
	w.Handle(JobPruneJobs, func(ctx context.Context, j *jobs.Job) error {
		_, err := a.DB.Exec(ctx, `DELETE FROM jobs WHERE status IN ('succeeded','skipped')
		                          AND finished_at < now() - interval '7 days' AND workflow_id IS NULL`)
		if err != nil {
			return err
		}
		_, err = a.Auth.PruneExpired(ctx)
		return err
	})
	w.Handle(JobPruneLimits, func(ctx context.Context, j *jobs.Job) error {
		_, err := (&ratelimit.PGStore{DB: a.DB}).Prune(ctx, 10*time.Minute)
		return err
	})
	w.Handle(payments.JobProcessEvent, func(ctx context.Context, j *jobs.Job) error {
		var p struct {
			EventID string `json:"event_id"`
		}
		if err := j.Decode(&p); err != nil {
			return jobs.Permanent(err)
		}
		return a.Payments.ProcessEvent(ctx, p.EventID)
	})
}

// NightlyTasks is the nightly workflow. It's a DAG, not a straight line:
// retention only waits for the minute rollup, while the report waits for
// the hour rollup.
//
//	partitions -> minute -> hour -> report
//	                     \-> retention
//	prune_jobs (independent)
func NightlyTasks(day time.Time) []jobs.Task {
	return []jobs.Task{
		{Name: "partitions", Kind: JobEnsurePart},
		{Name: "minute", Kind: JobRollupMinute, After: []string{"partitions"}},
		{Name: "hour", Kind: JobRollupHour, After: []string{"minute"}},
		{Name: "report", Kind: JobDailyReport, After: []string{"hour"},
			Payload: map[string]string{"day": day.Format("2006-01-02")}},
		{Name: "retention", Kind: JobDropPartitions, After: []string{"minute"}},
		{Name: "prune_jobs", Kind: JobPruneJobs}, // also removes expired sessions
	}
}

func (a *App) periodic() []jobs.Periodic {
	single := func(kind string, prio int) func(context.Context, pgx.Tx, time.Time) error {
		return func(ctx context.Context, tx pgx.Tx, slot time.Time) error {
			_, _, err := jobs.Enqueue(ctx, tx, kind, map[string]any{"slot": slot}, jobs.Options{
				Priority: prio, DedupeKey: kind + ":periodic", MaxAttempts: 3})
			return err
		}
	}
	return []jobs.Periodic{
		{Name: JobRollupMinute, Every: time.Minute, Fire: single(JobRollupMinute, jobs.PriorityLow)},
		{Name: JobRollupHour, Every: 10 * time.Minute, Fire: single(JobRollupHour, jobs.PriorityLow)},
		{Name: JobEnsurePart, Every: time.Hour, Fire: single(JobEnsurePart, jobs.PriorityLow)},
		{Name: JobPruneLimits, Every: 10 * time.Minute, Fire: single(JobPruneLimits, jobs.PriorityLow)},
		{Name: "nightly", Every: 24 * time.Hour, Offset: 5 * time.Minute,
			Fire: func(ctx context.Context, tx pgx.Tx, slot time.Time) error {
				_, _, err := jobs.StartWorkflowTx(ctx, tx, "nightly", NightlyTasks(slot.AddDate(0, 0, -1)))
				return err
			}},
	}
}

// registerGauges exposes values read at scrape time: the connection pool
// (the first thing to saturate under load) and the job queue.
func registerGauges(pool *pgxpool.Pool) {
	gaugesOnce.Do(func() {
		metrics.NewGaugeVecFunc("evcharge_db_pool_connections", "Postgres pool connections by state.", "state",
			func() map[string]float64 {
				st := currentPool.Load().Stat()
				return map[string]float64{"acquired": float64(st.AcquiredConns()), "idle": float64(st.IdleConns()),
					"total": float64(st.TotalConns()), "max": float64(st.MaxConns())}
			})
		metrics.NewGaugeFunc("evcharge_db_pool_wait_seconds_total",
			"Total time callers waited for a free pool connection.", func() float64 {
				return currentPool.Load().Stat().AcquireDuration().Seconds()
			})
		metrics.NewGaugeFunc("evcharge_db_pool_empty_acquires_total",
			"Acquires that had to wait because every connection was busy.", func() float64 {
				return float64(currentPool.Load().Stat().EmptyAcquireCount())
			})
		metrics.NewGaugeVecFunc("evcharge_jobs_queued", "Queued jobs that are ready to run now, by kind.", "kind",
			func() map[string]float64 {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				rows, err := currentPool.Load().Query(ctx, `SELECT kind, count(*) FROM jobs
					WHERE status = 'queued' AND run_at <= now() GROUP BY kind`)
				if err != nil {
					return nil
				}
				out := map[string]float64{}
				for rows.Next() {
					var k string
					var n int64
					if rows.Scan(&k, &n) == nil {
						out[k] = float64(n)
					}
				}
				return out
			})
	})
	currentPool.Store(pool)
}

var (
	gaugesOnce  sync.Once
	currentPool atomic.Pointer[pgxpool.Pool]
)
