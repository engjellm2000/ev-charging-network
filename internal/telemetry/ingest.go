package telemetry

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/db"
	"evcharge/internal/metrics"
)

// Thresholds on the 30 s moving average of temperature. The gap between
// them (hysteresis) stops a charger flapping between states around one value.
const (
	OverheatC = 70.0
	RecoverC  = 50.0
)

// Live is the in-memory view of each charger's recent telemetry.
type Live struct {
	mu       sync.RWMutex
	chargers map[int]*liveCharger
	capacity int
	smooth   int
	received int64
}

type liveCharger struct {
	ring       *Ring[Reading]
	tempMA     *MovingAvg
	overheated bool
}

// NewLive keeps `capacity` readings per charger (300 x 2 s = 10 minutes)
// and smooths temperature over `smooth` readings (15 x 2 s = 30 s).
func NewLive(capacity, smooth int) *Live {
	return &Live{chargers: map[int]*liveCharger{}, capacity: capacity, smooth: smooth}
}

func (l *Live) get(id int) *liveCharger {
	c, ok := l.chargers[id]
	if !ok {
		c = &liveCharger{ring: NewRing[Reading](l.capacity), tempMA: NewMovingAvg(l.smooth)}
		l.chargers[id] = c
	}
	return c
}

// SetOverheated sets the health flag directly, e.g. from the database at
// startup or after an operator resets a charger.
func (l *Live) SetOverheated(id int, v bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.get(id).overheated = v
}

// transition is a health change found while adding a reading.
type transition struct {
	ChargerID  int
	Overheated bool
	TempC      float64
}

// Apply adds readings that another instance ingested. Its alarms are
// that instance's business, so transitions are only tracked, not raised.
func (l *Live) Apply(rs []Reading) {
	for _, r := range rs {
		l.add(r)
	}
}

// Received is the number of readings this instance has seen.
func (l *Live) Received() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.received
}

func (l *Live) add(r Reading) *transition {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.received++
	c := l.get(r.ChargerID)
	c.ring.Push(r)
	avg := c.tempMA.Add(r.TempC)
	switch {
	case !c.overheated && c.tempMA.Full() && avg > OverheatC:
		c.overheated = true
		return &transition{r.ChargerID, true, avg}
	case c.overheated && c.tempMA.Full() && avg < RecoverC:
		c.overheated = false
		return &transition{r.ChargerID, false, avg}
	}
	return nil
}

// Status is the live summary of one charger.
type Status struct {
	ChargerID  int         `json:"charger_id"`
	Latest     *Reading    `json:"latest"`
	TempAvg30s float64     `json:"temp_avg_30s"`
	Last1m     WindowStats `json:"last_1m"`
	Last5m     WindowStats `json:"last_5m"`
	Overheated bool        `json:"overheated"`
}

func (l *Live) Statuses() []Status {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]Status, 0, len(l.chargers))
	for id, c := range l.chargers {
		s := Status{ChargerID: id, Overheated: c.overheated, TempAvg30s: round1(c.tempMA.Value())}
		if c.ring.Len() > 0 {
			latest := c.ring.At(0)
			s.Latest = &latest
			s.Last1m = Window(c.ring, time.Minute)
			s.Last5m = Window(c.ring, 5*time.Minute)
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChargerID < out[j].ChargerID })
	return out
}

// Series returns the buffered readings for one charger, oldest first.
func (l *Live) Series(id int) []Reading {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if c, ok := l.chargers[id]; ok {
		return c.ring.Snapshot()
	}
	return nil
}

// Ingestor takes readings from a channel, updates Live right away, and
// writes them to Postgres in batches with COPY (much faster than one
// INSERT per row).
type Ingestor struct {
	DB         *pgxpool.Pool
	In         chan Reading
	Live       *Live
	Partitions *Partitions
	FlushEvery time.Duration
	BatchSize  int
	// OnHealth is called when a charger crosses a temperature threshold.
	OnHealth func(chargerID int, overheated bool, tempC float64)
	// Publish, if set, is called with each batch once it is stored, so
	// other instances can update their live view.
	Publish func(batch []Reading)

	mu      sync.Mutex
	written int64
}

func NewIngestor(pool *pgxpool.Pool, live *Live, parts *Partitions) *Ingestor {
	return &Ingestor{DB: pool, In: make(chan Reading, 10000), Live: live, Partitions: parts,
		FlushEvery: time.Second, BatchSize: 2000}
}

// Written is the number of rows stored so far.
func (in *Ingestor) Written() int64 {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.written
}

func (in *Ingestor) Run(ctx context.Context) {
	t := time.NewTicker(in.FlushEvery)
	defer t.Stop()
	batch := make([]Reading, 0, in.BatchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		fctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := in.write(fctx, batch); err != nil {
			slog.Error("telemetry flush failed; batch dropped", "rows", len(batch), "err", err)
		}
		batch = batch[:0]
	}
	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case r := <-in.In:
			if tr := in.Live.add(r); tr != nil && in.OnHealth != nil {
				in.OnHealth(tr.ChargerID, tr.Overheated, tr.TempC)
			}
			batch = append(batch, r)
			if len(batch) >= in.BatchSize {
				flush()
			}
		case <-t.C:
			flush()
		}
	}
}

func (in *Ingestor) write(ctx context.Context, batch []Reading) error {
	copyRows := func() error {
		_, err := in.DB.CopyFrom(ctx, pgx.Identifier{"readings"},
			[]string{"charger_id", "ts", "power_kw", "temp_c", "status"},
			pgx.CopyFromSlice(len(batch), func(i int) ([]any, error) {
				r := batch[i]
				return []any{r.ChargerID, r.TS, float32(r.PowerKW), float32(r.TempC), r.Status}, nil
			}))
		return err
	}
	err := copyRows()
	// 23514: "no partition of relation found for row". The day's partition is
	// missing (e.g. the clock passed midnight before the partition job ran).
	// Create the partitions and retry once.
	if db.SQLState(err) == "23514" && in.Partitions != nil {
		days := map[time.Time]bool{}
		for _, r := range batch {
			days[dayOf(r.TS)] = true
		}
		for d := range days {
			if perr := in.Partitions.Ensure(ctx, d); perr != nil {
				return perr
			}
		}
		err = copyRows()
	}
	if err == nil {
		if in.Publish != nil {
			in.Publish(batch)
		}
		metricReadings.Add(float64(len(batch)))
		in.mu.Lock()
		in.written += int64(len(batch))
		in.mu.Unlock()
	}
	return err
}

var metricReadings = metrics.NewCounter("evcharge_telemetry_readings_total", "Charger readings written to Postgres.")
