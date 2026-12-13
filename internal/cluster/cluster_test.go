package cluster_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"evcharge/internal/cluster"
	"evcharge/internal/testdb"
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Two nodes on one database: exactly one leads, both hear every
// notification, and when the leader stops the other takes over.
func TestLeaderFailoverAndNotify(t *testing.T) {
	pool := testdb.Open(t, "cluster")
	var mu sync.Mutex
	got := map[string][]string{}
	leading := map[string]bool{}
	start := func() (*cluster.Node, context.CancelFunc) {
		n := cluster.NewNode(pool)
		n.Listen("test_chan", func(p string) { mu.Lock(); got[n.ID] = append(got[n.ID], p); mu.Unlock() })
		n.OnLeader = func(ctx context.Context) {
			mu.Lock()
			leading[n.ID] = true
			mu.Unlock()
			<-ctx.Done()
			mu.Lock()
			leading[n.ID] = false
			mu.Unlock()
		}
		ctx, cancel := context.WithCancel(context.Background())
		go n.Run(ctx)
		return n, cancel
	}
	a, stopA := start()
	b, stopB := start()
	defer stopB()
	leaders := func() int {
		mu.Lock()
		defer mu.Unlock()
		c := 0
		for _, v := range leading {
			if v {
				c++
			}
		}
		return c
	}
	waitFor(t, "a leader", func() bool { return leaders() == 1 })
	time.Sleep(2500 * time.Millisecond) // both have retried the lock at least once
	if leaders() != 1 || a.IsLeader() == b.IsLeader() {
		t.Fatalf("want exactly one leader, a=%v b=%v", a.IsLeader(), b.IsLeader())
	}

	if err := a.Publish(context.Background(), "test_chan", "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both nodes to hear the notification", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got[a.ID]) == 1 && len(got[b.ID]) == 1
	})

	ins, err := cluster.Instances(context.Background(), pool)
	if err != nil || len(ins) != 2 {
		t.Fatalf("instances = %d, %v; want 2", len(ins), err)
	}

	// Stop whichever leads; the other must take over.
	oldLeader, survivor := a, b
	stopOld := stopA
	if b.IsLeader() {
		oldLeader, survivor, stopOld = b, a, stopB
	}
	stopOld()
	waitFor(t, "the survivor to take over", survivor.IsLeader)
	waitFor(t, "the old leader to step down", func() bool { return !oldLeader.IsLeader() })
	waitFor(t, "the stopped node to leave the instances table", func() bool {
		ins, _ := cluster.Instances(context.Background(), pool)
		return len(ins) == 1 && ins[0].ID == survivor.ID
	})
}
