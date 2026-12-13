package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/metrics"
)

// Handler runs one job. Returning an error schedules a retry; wrap it in
// Permanent to give up immediately.
type Handler func(ctx context.Context, j *Job) error

type Pool struct {
	DB          *pgxpool.Pool
	Workers     int
	Name        string        // prefix for locked_by
	PollEvery   time.Duration // fallback when no NOTIFY arrives
	JobTimeout  time.Duration // a single run is cancelled after this
	LockTimeout time.Duration // a running job with no result after this is reclaimed

	mu       sync.RWMutex
	handlers map[string]Handler
	wake     chan struct{}
}

func NewPool(db *pgxpool.Pool, workers int) *Pool {
	host, _ := os.Hostname()
	return &Pool{
		DB: db, Workers: workers,
		Name:        fmt.Sprintf("%s-%d", host, os.Getpid()),
		PollEvery:   time.Second,
		JobTimeout:  2 * time.Minute,
		LockTimeout: 5 * time.Minute,
		handlers:    map[string]Handler{},
		wake:        make(chan struct{}, 1),
	}
}

// Handle registers the handler for a job kind.
func (p *Pool) Handle(kind string, h Handler) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handlers[kind] = h
}

// Run starts the workers, the NOTIFY listener and the reaper, and blocks
// until ctx is cancelled and every in-flight job has finished.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); p.listen(ctx) }()
	go func() { defer wg.Done(); p.reap(ctx) }()
	for i := 0; i < p.Workers; i++ {
		wg.Add(1)
		go func(n int) { defer wg.Done(); p.work(ctx, fmt.Sprintf("%s/w%d", p.Name, n)) }(i)
	}
	wg.Wait()
}

// listen holds one connection on LISTEN jobs. Each NOTIFY nudges a sleeping
// worker. If the connection drops it reconnects; polling still covers us.
func (p *Pool) listen(ctx context.Context) {
	for ctx.Err() == nil {
		conn, err := p.DB.Acquire(ctx)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		if _, err := conn.Exec(ctx, "LISTEN jobs"); err != nil {
			conn.Release()
			time.Sleep(time.Second)
			continue
		}
		for {
			if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
				break
			}
			select {
			case p.wake <- struct{}{}:
			default:
			}
		}
		// The connection may be in a bad state; close it rather than
		// returning it to the pool.
		conn.Conn().Close(context.Background())
		conn.Release()
	}
}

func (p *Pool) reap(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := ReapStale(ctx, p.DB, p.LockTimeout); err != nil {
				slog.Warn("reaper", "err", err)
			} else if n > 0 {
				slog.Warn("reaper: reclaimed stuck jobs", "count", n)
			}
		}
	}
}

func (p *Pool) work(ctx context.Context, name string) {
	for ctx.Err() == nil {
		j, err := Claim(ctx, p.DB, name)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("claim", "worker", name, "err", err)
			}
			sleep(ctx, p.PollEvery)
			continue
		}
		if j == nil {
			select {
			case <-ctx.Done():
			case <-p.wake:
			case <-time.After(p.PollEvery):
			}
			continue
		}
		p.execute(name, j)
	}
}

// execute runs one job. It uses a fresh context so a shutdown signal lets
// the current job finish and record its result instead of leaving it stuck
// in "running".
func (p *Pool) execute(worker string, j *Job) {
	p.mu.RLock()
	h, ok := p.handlers[j.Kind]
	p.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), p.JobTimeout)
	defer cancel()
	start := time.Now()
	// Queue lag: how long a ready job waited before a worker picked it up.
	// Jobs with dependencies only become ready when their parents finish,
	// which run_at doesn't record, so they would show that wait as lag.
	if len(j.DependsOn) == 0 {
		metricLag.Observe(math.Max(0, start.Sub(j.RunAt).Seconds()), j.Kind)
	}
	defer func() { metricJobSeconds.Observe(time.Since(start).Seconds(), j.Kind) }()
	var err error
	if !ok {
		err = Permanent(fmt.Errorf("no handler for kind %q", j.Kind))
	} else {
		err = safeRun(ctx, h, j)
	}
	if err == nil {
		if cerr := Complete(ctx, p.DB, j, worker); cerr != nil {
			slog.Error("complete job", "id", j.ID, "err", cerr)
		}
		slog.Debug("job done", "id", j.ID, "kind", j.Kind, "took", time.Since(start))
		metricJobs.Inc(j.Kind, "succeeded")
		return
	}
	jitter := time.Duration(rand.Int63n(int64(Backoff(j.Attempts)/4) + 1))
	if ferr := Fail(ctx, p.DB, j, worker, err, jitter); ferr != nil {
		slog.Error("fail job", "id", j.ID, "err", ferr)
	}
	var perm permanentError
	result := "retry"
	if errors.As(err, &perm) || j.Attempts >= j.MaxAttempts {
		result = "dead"
	}
	metricJobs.Inc(j.Kind, result)
	slog.Warn("job failed", "id", j.ID, "kind", j.Kind, "attempt", j.Attempts,
		"max", j.MaxAttempts, "permanent", errors.As(err, &perm), "err", err)
}

// safeRun turns a panic in a handler into an ordinary job failure.
func safeRun(ctx context.Context, h Handler, j *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, j)
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

var (
	metricLag = metrics.NewHistogram("evcharge_job_queue_lag_seconds",
		"Time from a job becoming ready (run_at) to a worker claiming it; jobs without dependencies only.",
		[]float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}, "kind")
	metricJobSeconds = metrics.NewHistogram("evcharge_job_duration_seconds", "Time spent running a job's handler.",
		metrics.DefBuckets, "kind")
	metricJobs = metrics.NewCounter("evcharge_jobs_total", "Finished job attempts by result (succeeded, retry, dead).",
		"kind", "result")
)
