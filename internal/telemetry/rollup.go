package telemetry

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/jobs"
)

// Rollups: raw -> minute -> hour -> daily report.
//
// Each level keeps a watermark (rollup_watermarks.done_until). A run handles
// only closed buckets in [watermark, upper bound), writes them with an
// upsert, and moves the watermark forward in the same transaction. A
// crashed or repeated run therefore just redoes the same buckets with the
// same result: the rollups are idempotent.

// Lateness is how long a minute stays open for late readings.
const Lateness = 10 * time.Second

// maxChunk caps how much one run does, so catching up after downtime
// happens in bounded transactions.
const maxChunk = 6 * time.Hour

func watermark(ctx context.Context, q jobs.DBTX, name string) (time.Time, error) {
	var t time.Time
	err := q.QueryRow(ctx, `SELECT done_until FROM rollup_watermarks WHERE name = $1`, name).Scan(&t)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	return t, err
}

func setWatermark(ctx context.Context, tx pgx.Tx, name string, t time.Time) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO rollup_watermarks (name, done_until) VALUES ($1, $2)
		ON CONFLICT (name) DO UPDATE SET done_until = excluded.done_until`, name, t)
	return err
}

type RollupResult struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
	Rows int64     `json:"rows"`
}

// lockRollup serialises runs of one rollup level across workers, using a
// transaction-scoped advisory lock.
func lockRollup(ctx context.Context, tx pgx.Tx, name string) (bool, error) {
	var ok bool
	err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtext('rollup:' || $1))`, name).Scan(&ok)
	return ok, err
}

// RollupMinute turns raw readings into per-minute rows.
func RollupMinute(ctx context.Context, pool *pgxpool.Pool) (*RollupResult, error) {
	res := &RollupResult{}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if ok, err := lockRollup(ctx, tx, "minute"); err != nil || !ok {
			return err // another worker is on it
		}
		from, err := watermark(ctx, tx, "minute")
		if err != nil {
			return err
		}
		if from.IsZero() {
			// First run: start at the oldest raw reading.
			var oldest *time.Time
			if err := tx.QueryRow(ctx, `SELECT min(ts) FROM readings`).Scan(&oldest); err != nil {
				return err
			}
			if oldest == nil {
				return nil
			}
			from = oldest.Truncate(time.Minute)
		}
		to := time.Now().Add(-Lateness).Truncate(time.Minute)
		if to.Sub(from) > maxChunk {
			to = from.Add(maxChunk)
		}
		if !to.After(from) {
			return nil
		}
		// energy: average kW over the minute x 1/60 h.
		tag, err := tx.Exec(ctx, `
			INSERT INTO readings_minute (charger_id, bucket, n, sum_power, max_power, sum_temp, max_temp, energy_kwh)
			SELECT charger_id, date_trunc('minute', ts), count(*), sum(power_kw), max(power_kw),
			       sum(temp_c), max(temp_c), avg(power_kw) / 60.0
			FROM readings
			WHERE ts >= $1 AND ts < $2
			GROUP BY 1, 2
			ON CONFLICT (charger_id, bucket) DO UPDATE SET
			    n = excluded.n, sum_power = excluded.sum_power, max_power = excluded.max_power,
			    sum_temp = excluded.sum_temp, max_temp = excluded.max_temp, energy_kwh = excluded.energy_kwh`,
			from, to)
		if err != nil {
			return err
		}
		res.From, res.To, res.Rows = from, to, tag.RowsAffected()
		return setWatermark(ctx, tx, "minute", to)
	})
	return res, err
}

// RollupHour combines minute rows into hours. It only covers hours the
// minute rollup has fully finished.
func RollupHour(ctx context.Context, pool *pgxpool.Pool) (*RollupResult, error) {
	res := &RollupResult{}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if ok, err := lockRollup(ctx, tx, "hour"); err != nil || !ok {
			return err
		}
		minuteDone, err := watermark(ctx, tx, "minute")
		if err != nil || minuteDone.IsZero() {
			return err
		}
		from, err := watermark(ctx, tx, "hour")
		if err != nil {
			return err
		}
		if from.IsZero() {
			var oldest *time.Time
			if err := tx.QueryRow(ctx, `SELECT min(bucket) FROM readings_minute`).Scan(&oldest); err != nil {
				return err
			}
			if oldest == nil {
				return nil
			}
			from = oldest.Truncate(time.Hour)
		}
		to := minuteDone.Truncate(time.Hour)
		if to.Sub(from) > 7*24*time.Hour {
			to = from.Add(7 * 24 * time.Hour)
		}
		if !to.After(from) {
			return nil
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO readings_hour (charger_id, bucket, n, sum_power, max_power, sum_temp, max_temp, energy_kwh)
			SELECT charger_id, date_trunc('hour', bucket), sum(n), sum(sum_power), max(max_power),
			       sum(sum_temp), max(max_temp), sum(energy_kwh)
			FROM readings_minute
			WHERE bucket >= $1 AND bucket < $2
			GROUP BY 1, 2
			ON CONFLICT (charger_id, bucket) DO UPDATE SET
			    n = excluded.n, sum_power = excluded.sum_power, max_power = excluded.max_power,
			    sum_temp = excluded.sum_temp, max_temp = excluded.max_temp, energy_kwh = excluded.energy_kwh`,
			from, to)
		if err != nil {
			return err
		}
		res.From, res.To, res.Rows = from, to, tag.RowsAffected()
		return setWatermark(ctx, tx, "hour", to)
	})
	return res, err
}

// DailyReport writes one row per charger for the given UTC day, built from
// the hour rollup, minute busy-ness and the bookings table.
//
// It uses whatever hours have been rolled up so far, so running it for
// "today" gives a partial report. That is fine for demos; the nightly
// workflow runs it for yesterday.
func DailyReport(ctx context.Context, pool *pgxpool.Pool, day time.Time) (int64, error) {
	day = dayOf(day)
	tag, err := pool.Exec(ctx, `
		WITH h AS (
		    SELECT charger_id, sum(energy_kwh) AS energy, sum(sum_temp) / nullif(sum(n), 0) AS avg_temp,
		           max(max_temp) AS max_temp
		    FROM readings_hour WHERE bucket >= $1 AND bucket < $2 GROUP BY 1),
		m AS (
		    SELECT charger_id, 100.0 * count(*) FILTER (WHERE sum_power / n > 1) / count(*) AS busy
		    FROM readings_minute WHERE bucket >= $1 AND bucket < $2 GROUP BY 1),
		b AS (
		    SELECT charger_id, count(*) AS n FROM bookings
		    WHERE slot && tstzrange($1, $2) AND status IN ('confirmed', 'completed', 'pending_payment')
		    GROUP BY 1)
		INSERT INTO daily_report (day, charger_id, energy_kwh, avg_temp, max_temp, busy_pct, bookings)
		SELECT $3::date, h.charger_id, h.energy, coalesce(h.avg_temp, 0), h.max_temp,
		       coalesce(m.busy, 0), coalesce(b.n, 0)
		FROM h LEFT JOIN m USING (charger_id) LEFT JOIN b USING (charger_id)
		ON CONFLICT (day, charger_id) DO UPDATE SET
		    energy_kwh = excluded.energy_kwh, avg_temp = excluded.avg_temp, max_temp = excluded.max_temp,
		    busy_pct = excluded.busy_pct, bookings = excluded.bookings, created_at = now()`,
		day, day.AddDate(0, 0, 1), day.Format("2006-01-02"))
	return tag.RowsAffected(), err
}

// Point is one bucket of a rollup series.
type Point struct {
	Bucket   time.Time `json:"bucket"`
	AvgPower float64   `json:"avg_power_kw"`
	MaxPower float64   `json:"max_power_kw"`
	AvgTemp  float64   `json:"avg_temp_c"`
	MaxTemp  float64   `json:"max_temp_c"`
	Energy   float64   `json:"energy_kwh"`
}

// Series reads a rollup series for one charger. res is "minute" or "hour".
func Series(ctx context.Context, pool *pgxpool.Pool, chargerID int, res string, since time.Time) ([]Point, error) {
	table := "readings_minute"
	if res == "hour" {
		table = "readings_hour"
	}
	rows, err := pool.Query(ctx, `
		SELECT bucket, sum_power / n, max_power, sum_temp / n, max_temp, energy_kwh
		FROM `+table+` WHERE charger_id = $1 AND bucket >= $2 ORDER BY bucket`, chargerID, since)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Point, error) {
		var p Point
		var maxP, maxT float32
		err := r.Scan(&p.Bucket, &p.AvgPower, &maxP, &p.AvgTemp, &maxT, &p.Energy)
		p.MaxPower, p.MaxTemp = float64(maxP), float64(maxT)
		return p, err
	})
}
