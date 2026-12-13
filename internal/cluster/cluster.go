// Package cluster lets several app instances share one database.
//
// Each instance (a Node) keeps one dedicated Postgres connection, separate
// from the pool, and uses it for two things:
//
//   - LISTEN. Instances tell each other about events with NOTIFY: a charger
//     changed, a batch of telemetry arrived, an operator injected a fault.
//     Postgres delivers each notification to every listening connection.
//   - Leader election. The node holding a session-level advisory lock is
//     the leader and runs the work there must be one of: the charger
//     simulator. If the leader dies, its connection closes, Postgres drops
//     the lock, and another node takes it within a couple of seconds.
//
// Leadership is not a hard guarantee. A leader whose connection silently
// broke keeps leading until its next check fails, so for a few seconds two
// nodes may both lead. Leader-only work must tolerate that; the simulator
// does, and the alarm jobs it triggers are deduplicated.
package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// leaderLock is the advisory lock key the leader holds ("EVCH").
const leaderLock = 0x45564348

// Node is one app instance's membership in the cluster.
type Node struct {
	ID      string
	Host    string
	Started time.Time
	DB      *pgxpool.Pool

	// Handlers for notification channels, called on the listener's
	// goroutine; they must not block for long.
	handlers map[string]func(payload string)
	// OnLeader runs while this node leads; its ctx ends when it stops.
	OnLeader func(ctx context.Context)
	// OnResync runs after (re)connecting, when notifications may have been
	// missed, so subscribers can reload what they cache.
	OnResync func()
	// Metrics returns this node's metrics for the heartbeat.
	Metrics func() map[string]float64

	leader atomic.Bool
	mu     sync.Mutex
}

func NewNode(pool *pgxpool.Pool) *Node {
	host, _ := os.Hostname()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return &Node{ID: host + "-" + hex.EncodeToString(b), Host: host, Started: time.Now(), DB: pool,
		handlers: map[string]func(string){}}
}

// Listen registers a handler for a channel. Call before Run.
func (n *Node) Listen(channel string, h func(payload string)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[channel] = h
}

// IsLeader reports whether this node currently leads.
func (n *Node) IsLeader() bool { return n.leader.Load() }

// Publish sends payload (JSON-encoded unless it is a string) on channel to
// every node, this one included. Payloads are limited to about 8 kB.
func (n *Node) Publish(ctx context.Context, channel string, payload any) error {
	s, ok := payload.(string)
	if !ok {
		b, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		s = string(b)
	}
	_, err := n.DB.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, s)
	return err
}

// Run keeps the node connected until ctx ends, reconnecting after errors.
func (n *Node) Run(ctx context.Context) {
	go n.heartbeat(ctx)
	backoff := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := n.session(ctx)
		if ctx.Err() != nil {
			break
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		slog.Warn("cluster connection lost; reconnecting", "err", err, "in", backoff)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
	n.deregister()
}

// session runs one connection's lifetime: listen, try to lead, dispatch.
func (n *Node) session(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, n.DB.Config().ConnConfig.Copy())
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())

	n.mu.Lock()
	channels := make([]string, 0, len(n.handlers))
	for c := range n.handlers {
		channels = append(channels, c)
	}
	n.mu.Unlock()
	for _, c := range channels {
		if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{c}.Sanitize()); err != nil {
			return err
		}
	}
	if n.OnResync != nil {
		n.OnResync()
	}

	// Leadership lives exactly as long as this connection: stepDown runs
	// on every way out of this function.
	var leadCancel context.CancelFunc
	leadDone := make(chan struct{})
	stepDown := func() {
		if leadCancel != nil {
			leadCancel()
			<-leadDone
			leadCancel = nil
			n.leader.Store(false)
			slog.Warn("no longer the cluster leader", "node", n.ID)
		}
	}
	defer stepDown()

	check := time.NewTicker(2 * time.Second)
	defer check.Stop()
	tryLead := func() error {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if leadCancel != nil {
			// Still connected? A query on a dead connection fails here.
			_, err := conn.Exec(cctx, `SELECT 1`)
			return err
		}
		var got bool
		if err := conn.QueryRow(cctx, `SELECT pg_try_advisory_lock($1)`, int64(leaderLock)).Scan(&got); err != nil {
			return err
		}
		if got && n.OnLeader != nil {
			n.leader.Store(true)
			slog.Info("this node is now the cluster leader", "node", n.ID)
			var lctx context.Context
			lctx, leadCancel = context.WithCancel(ctx)
			go func() { defer close(leadDone); n.OnLeader(lctx) }()
		}
		return nil
	}
	if err := tryLead(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-check.C:
			if err := tryLead(); err != nil {
				return err
			}
			continue
		default:
		}
		wctx, cancel := context.WithTimeout(ctx, time.Second)
		note, err := conn.WaitForNotification(wctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if wctx.Err() != nil && !conn.IsClosed() {
				continue // just the 1 s timeout
			}
			return err
		}
		n.mu.Lock()
		h := n.handlers[note.Channel]
		n.mu.Unlock()
		if h != nil {
			h(note.Payload)
		}
	}
}

// heartbeat records this node in the instances table every 3 s and removes
// nodes that stopped reporting.
func (n *Node) heartbeat(ctx context.Context) {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		var m map[string]float64
		if n.Metrics != nil {
			m = n.Metrics()
		}
		body, _ := json.Marshal(m)
		hctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err := n.DB.Exec(hctx, `INSERT INTO instances (id, host, started_at, seen_at, leader, metrics)
			VALUES ($1, $2, $3, now(), $4, $5)
			ON CONFLICT (id) DO UPDATE SET seen_at = now(), leader = $4, metrics = $5`,
			n.ID, n.Host, n.Started, n.IsLeader(), body)
		if err == nil {
			_, err = n.DB.Exec(hctx, `DELETE FROM instances WHERE seen_at < now() - interval '30 seconds'`)
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("cluster heartbeat", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (n *Node) deregister() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = n.DB.Exec(ctx, `DELETE FROM instances WHERE id = $1`, n.ID)
}

// Instance is one row of the instances table.
type Instance struct {
	ID        string             `json:"id"`
	Host      string             `json:"host"`
	StartedAt time.Time          `json:"started_at"`
	SeenAt    time.Time          `json:"seen_at"`
	Leader    bool               `json:"leader"`
	Metrics   map[string]float64 `json:"-"`
}

// Instances returns the nodes that reported in the last 10 s.
func Instances(ctx context.Context, pool *pgxpool.Pool) ([]Instance, error) {
	rows, err := pool.Query(ctx, `SELECT id, host, started_at, seen_at, leader, metrics FROM instances
		WHERE seen_at > now() - interval '10 seconds' ORDER BY started_at`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Instance, error) {
		var in Instance
		var body []byte
		if err := r.Scan(&in.ID, &in.Host, &in.StartedAt, &in.SeenAt, &in.Leader, &body); err != nil {
			return in, err
		}
		if err := json.Unmarshal(body, &in.Metrics); err != nil {
			return in, fmt.Errorf("instance %s metrics: %w", in.ID, err)
		}
		return in, nil
	})
}
