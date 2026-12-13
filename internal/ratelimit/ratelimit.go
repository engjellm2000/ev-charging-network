// Package ratelimit is an in-memory token-bucket rate limiter.
//
// Each key (a client IP, a user, an email being logged into) has a bucket
// that holds up to Burst tokens and refills at Rate tokens per second. A
// request takes one token, and an empty bucket means 429 Too Many Requests.
// Bursts are allowed and the long-run rate is capped.
//
// The limits are per process. With several app instances behind a load
// balancer each one counts separately; a shared limit would need the
// buckets in Postgres or Redis.
package ratelimit

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"evcharge/internal/metrics"
)

type bucket struct {
	tokens float64
	last   time.Time
}

type Limiter struct {
	Name  string  // label for the rate-limited counter
	Rate  float64 // tokens per second
	Burst float64

	mu      sync.Mutex
	buckets map[string]*bucket
	now     func() time.Time
	sweep   time.Time
}

func New(ratePerSec, burst float64) *Limiter {
	return &Limiter{Rate: ratePerSec, Burst: burst, buckets: map[string]*bucket{}, now: time.Now}
}

// PerMinute is a convenience for slow limits like logins.
func PerMinute(n, burst float64) *Limiter { return New(n/60, burst) }

// Allow takes a token for key. If none is left it returns false and how
// long until one will be.
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.maybeSweep(now)
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.Burst, last: now}
		l.buckets[key] = b
	}
	// Refill for the time since the last request, capped at Burst.
	b.tokens = math.Min(l.Burst, b.tokens+now.Sub(b.last).Seconds()*l.Rate)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	wait := time.Duration((1 - b.tokens) / l.Rate * float64(time.Second))
	name := l.Name
	if name == "" {
		name = "unnamed"
	}
	metricLimited.Inc(name)
	return false, wait
}

// maybeSweep drops buckets that have refilled completely; they behave
// exactly like new ones, so forgetting them is free and bounds memory.
func (l *Limiter) maybeSweep(now time.Time) {
	if now.Sub(l.sweep) < time.Minute {
		return
	}
	l.sweep = now
	full := time.Duration(l.Burst / l.Rate * float64(time.Second))
	for k, b := range l.buckets {
		if now.Sub(b.last) > full {
			delete(l.buckets, k)
		}
	}
}

// Size is the number of tracked keys (for tests and metrics).
func (l *Limiter) Size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}

// ClientIP returns the caller's IP. X-Forwarded-For is only trusted when
// the app runs behind a proxy you control (trustProxy); otherwise any
// client could set it and dodge the limit. Even then only the last entry
// counts: proxies append the address they saw, so everything to its left
// came from the client and can be made up.
func ClientIP(r *http.Request, trustProxy bool) string {
	if trustProxy {
		if xff := r.Header.Values("X-Forwarded-For"); len(xff) > 0 {
			last := xff[len(xff)-1]
			if i := strings.LastIndexByte(last, ','); i >= 0 {
				last = last[i+1:]
			}
			if ip := strings.TrimSpace(last); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// Middleware limits requests by the key that keyFn returns. Requests
// with an empty key are not limited.
func (l *Limiter) Middleware(keyFn func(*http.Request) string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if key := keyFn(r); key != "" {
			if ok, wait := l.Allow(key); !ok {
				TooMany(w, wait)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// TooMany writes a 429 with Retry-After in whole seconds.
func TooMany(w http.ResponseWriter, wait time.Duration) {
	w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = w.Write([]byte(`{"error":"too many requests; try again in a moment"}`))
}

var metricLimited = metrics.NewCounter("evcharge_rate_limited_total", "Requests refused with 429, by limiter.", "limiter")

// Named sets the limiter's name for metrics and returns it.
func (l *Limiter) Named(name string) *Limiter { l.Name = name; return l }
