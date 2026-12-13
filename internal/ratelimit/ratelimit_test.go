package ratelimit

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"evcharge/internal/testdb"
)

func TestBucketBurstThenRefill(t *testing.T) {
	l := New(2, 3) // 2 per second, burst 3
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		if ok, _ := l.Allow("k"); !ok {
			t.Fatalf("request %d of the burst refused", i+1)
		}
	}
	ok, wait := l.Allow("k")
	if ok || wait != 500*time.Millisecond {
		t.Fatalf("4th request: ok=%v wait=%v, want refused with 500ms wait", ok, wait)
	}
	now = now.Add(500 * time.Millisecond) // one token back
	if ok, _ := l.Allow("k"); !ok {
		t.Fatal("token should have refilled")
	}
	if ok, _ := l.Allow("other"); !ok {
		t.Fatal("keys must be independent")
	}
}

func TestIdleBucketsAreForgotten(t *testing.T) {
	l := New(1, 5)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	for i := 0; i < 100; i++ {
		l.Allow(string(rune('a' + i%26)))
	}
	now = now.Add(2 * time.Minute)
	l.Allow("fresh")
	if l.Size() != 1 {
		t.Fatalf("%d buckets kept, want 1", l.Size())
	}
}

func TestClientIPIgnoresForwardedHeaderByDefault(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "10.0.0.5:4321"
	r.Header.Set("X-Forwarded-For", "1.2.3.4, 10.0.0.1")
	if got := ClientIP(r, false); got != "10.0.0.5" {
		t.Fatalf("untrusted: got %s", got)
	}
	// Behind a trusted proxy, the proxy's own entry (the last one) counts;
	// "1.2.3.4" was written by the client and could be anything.
	if got := ClientIP(r, true); got != "10.0.0.1" {
		t.Fatalf("trusted proxy: got %s", got)
	}
}

// Two limiters stand in for two app instances. With the Postgres store
// they draw from one bucket, so the burst is shared, not doubled.
func TestPGStoreIsShared(t *testing.T) {
	pool := testdb.Open(t, "ratelimit")
	store := &PGStore{DB: pool}
	a := New(1, 3).Named("shared_test")
	b := New(1, 3).Named("shared_test")
	a.Store, b.Store = store, store
	ctx := context.Background()
	allowed := 0
	for i := 0; i < 6; i++ {
		l := a
		if i%2 == 1 {
			l = b
		}
		if ok, _ := l.AllowCtx(ctx, "1.2.3.4"); ok {
			allowed++
		}
	}
	if allowed != 3 {
		t.Fatalf("allowed %d of 6 across two instances, want 3 (the burst)", allowed)
	}
	ok, wait := a.AllowCtx(ctx, "1.2.3.4")
	if ok || wait <= 0 || wait > time.Second {
		t.Fatalf("empty bucket: ok=%v wait=%v", ok, wait)
	}
	if ok, _ := a.AllowCtx(ctx, "5.6.7.8"); !ok {
		t.Fatal("another key has its own bucket")
	}
	time.Sleep(1100 * time.Millisecond)
	if ok, _ := b.AllowCtx(ctx, "1.2.3.4"); !ok {
		t.Fatal("bucket should have refilled one token after a second")
	}
	if n, err := store.Prune(ctx, 0); err != nil || n == 0 {
		t.Fatalf("prune: %d, %v", n, err)
	}
}
