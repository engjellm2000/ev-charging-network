package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Partitions manages the day partitions of the readings table by hand:
// readings_pYYYYMMDD holds [day 00:00 UTC, next day 00:00 UTC).
//
// Why partition: retention becomes "DROP TABLE" (instant, no vacuum)
// instead of a huge DELETE, and queries with a time filter only scan the
// matching days (partition pruning).
type Partitions struct {
	DB        *pgxpool.Pool
	Ahead     int           // days to create ahead of today
	Retention time.Duration // raw data older than this is dropped
}

func dayOf(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func partName(day time.Time) string { return "readings_p" + day.Format("20060102") }

// Ensure creates the partition for the given day if it is missing.
func (p *Partitions) Ensure(ctx context.Context, day time.Time) error {
	day = dayOf(day)
	// Identifiers can't be bound parameters. The name comes from a date
	// format, so it is safe to put into the SQL text.
	sql := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s PARTITION OF readings FOR VALUES FROM ('%s') TO ('%s')`,
		pgx.Identifier{partName(day)}.Sanitize(),
		day.Format(time.RFC3339), day.AddDate(0, 0, 1).Format(time.RFC3339))
	_, err := p.DB.Exec(ctx, sql)
	return err
}

// EnsureUpcoming creates partitions from yesterday through Ahead days ahead.
func (p *Partitions) EnsureUpcoming(ctx context.Context) (int, error) {
	today := dayOf(time.Now())
	n := 0
	for i := -1; i <= p.Ahead; i++ {
		if err := p.Ensure(ctx, today.AddDate(0, 0, i)); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

type PartitionInfo struct {
	Name     string    `json:"name"`
	Day      time.Time `json:"day"`
	Rows     int64     `json:"rows"` // planner estimate, cheap
	SizeByte int64     `json:"size_bytes"`
}

var partRe = regexp.MustCompile(`^readings_p(\d{8})$`)

func (p *Partitions) List(ctx context.Context) ([]PartitionInfo, error) {
	rows, err := p.DB.Query(ctx, `
		SELECT c.relname, greatest(c.reltuples, 0)::bigint, pg_total_relation_size(c.oid)
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_class parent ON parent.oid = i.inhparent
		WHERE parent.relname = 'readings'
		ORDER BY c.relname`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PartitionInfo
	for rows.Next() {
		var pi PartitionInfo
		if err := rows.Scan(&pi.Name, &pi.Rows, &pi.SizeByte); err != nil {
			return nil, err
		}
		if m := partRe.FindStringSubmatch(pi.Name); m != nil {
			pi.Day, _ = time.Parse("20060102", m[1])
		}
		out = append(out, pi)
	}
	return out, rows.Err()
}

// DropExpired drops partitions past retention. It never drops a day the
// minute rollup hasn't finished with, so no data is lost before it is
// summarised.
func (p *Partitions) DropExpired(ctx context.Context) ([]string, error) {
	parts, err := p.List(ctx)
	if err != nil {
		return nil, err
	}
	rolledUntil, err := watermark(ctx, p.DB, "minute") // zero if never rolled up
	if err != nil {
		return nil, err
	}
	cutoff := time.Now().Add(-p.Retention)
	var dropped []string
	for _, pi := range parts {
		if pi.Day.IsZero() {
			continue
		}
		end := pi.Day.AddDate(0, 0, 1)
		if end.After(cutoff) || end.After(rolledUntil) {
			continue
		}
		name := pgx.Identifier{pi.Name}.Sanitize()
		if _, err := p.DB.Exec(ctx, `ALTER TABLE readings DETACH PARTITION `+name); err != nil {
			return dropped, err
		}
		if _, err := p.DB.Exec(ctx, `DROP TABLE `+name); err != nil {
			return dropped, err
		}
		slog.Info("dropped expired partition", "name", pi.Name)
		dropped = append(dropped, pi.Name)
	}
	return dropped, nil
}
