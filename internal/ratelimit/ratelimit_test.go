package ratelimit

import (
	"net/http/httptest"
	"testing"
	"time"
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
