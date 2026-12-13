package ratelimit

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore keeps token buckets in the rate_buckets table, so every app
// instance draws from the same bucket. One statement refills and takes a
// token: the row lock makes concurrent requests for the same key queue up,
// and different keys don't touch each other.
type PGStore struct{ DB *pgxpool.Pool }

// The refill expression appears three times because every part of SET
// sees the row as it was before the update.
const takeSQL = `
INSERT INTO rate_buckets AS b (key, tokens, at, ok) VALUES ($1, $3 - 1, now(), true)
ON CONFLICT (key) DO UPDATE SET
    ok     = LEAST($3, b.tokens + GREATEST(0, EXTRACT(EPOCH FROM now() - b.at)) * $2) >= 1,
    tokens = LEAST($3, b.tokens + GREATEST(0, EXTRACT(EPOCH FROM now() - b.at)) * $2)
             - CASE WHEN LEAST($3, b.tokens + GREATEST(0, EXTRACT(EPOCH FROM now() - b.at)) * $2) >= 1
                    THEN 1 ELSE 0 END,
    at     = now()
RETURNING ok, tokens`

func (s *PGStore) Take(ctx context.Context, key string, rate, burst float64) (bool, time.Duration, error) {
	var ok bool
	var tokens float64
	if err := s.DB.QueryRow(ctx, takeSQL, key, rate, burst).Scan(&ok, &tokens); err != nil {
		return false, 0, err
	}
	if ok {
		return true, 0, nil
	}
	return false, time.Duration((1 - tokens) / rate * float64(time.Second)), nil
}

// Prune deletes buckets idle long enough to have refilled; a missing row
// behaves exactly like a full bucket.
func (s *PGStore) Prune(ctx context.Context, idle time.Duration) (int64, error) {
	tag, err := s.DB.Exec(ctx, `DELETE FROM rate_buckets WHERE at < now() - $1::interval`, idle.String())
	return tag.RowsAffected(), err
}
