// Package db opens the connection pool and runs schema migrations.
package db

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// DefaultURL matches the docker-compose / README setup.
const DefaultURL = "postgres://ev:ev@127.0.0.1:5433/ev?sslmode=disable"

// URL returns DATABASE_URL, or DefaultURL when it is unset.
func URL() string {
	if u := os.Getenv("DATABASE_URL"); u != "" {
		return u
	}
	return DefaultURL
}

// Open creates a pool and checks that the database answers.
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if cfg.MaxConns < 20 {
		cfg.MaxConns = 20
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return pool, nil
}

type migration struct {
	version int
	name    string
	up      string
	down    string
}

// loadMigrations reads NNNN_name.up.sql / NNNN_name.down.sql pairs. Every
// up file must have a matching down file.
func loadMigrations() ([]migration, error) {
	entries, err := fs.ReadDir(migrationFS, "migrations")
	if err != nil {
		return nil, err
	}
	byVersion := map[int]*migration{}
	for _, e := range entries {
		file := e.Name()
		var dir string
		switch {
		case strings.HasSuffix(file, ".up.sql"):
			dir = "up"
		case strings.HasSuffix(file, ".down.sql"):
			dir = "down"
		default:
			return nil, fmt.Errorf("migration %q: want NNNN_name.up.sql or NNNN_name.down.sql", file)
		}
		base := strings.TrimSuffix(strings.TrimSuffix(file, ".up.sql"), ".down.sql")
		num, _, ok := strings.Cut(base, "_")
		v, err := strconv.Atoi(num)
		if !ok || err != nil {
			return nil, fmt.Errorf("migration %q: want a numeric prefix", file)
		}
		body, err := migrationFS.ReadFile("migrations/" + file)
		if err != nil {
			return nil, err
		}
		m := byVersion[v]
		if m == nil {
			m = &migration{version: v, name: base}
			byVersion[v] = m
		}
		if m.name != base {
			return nil, fmt.Errorf("migration version %d used by %q and %q", v, m.name, base)
		}
		if dir == "up" {
			m.up = string(body)
		} else {
			m.down = string(body)
		}
	}
	var out []migration
	for _, m := range byVersion {
		if m.up == "" || m.down == "" {
			return nil, fmt.Errorf("migration %s needs both an up and a down file", m.name)
		}
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	return out, nil
}

// migrationLockKey is an arbitrary constant for pg_advisory_lock.
const migrationLockKey = 0x6576_6d69 // "evmi"

// withMigrationLock runs fn on one connection holding the migration
// advisory lock, so two instances never migrate at once.
func withMigrationLock(ctx context.Context, pool *pgxpool.Pool, fn func(*pgxpool.Conn, map[int]bool, []migration) error) error {
	migs, err := loadMigrations()
	if err != nil {
		return err
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLockKey); err != nil {
		return err
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLockKey)

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    integer PRIMARY KEY,
		name       text NOT NULL,
		applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	applied := map[int]bool{}
	rows, err := conn.Query(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			return err
		}
		applied[v] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return fn(conn, applied, migs)
}

// Migrate applies every migration that has not run yet, each in its own
// transaction.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return withMigrationLock(ctx, pool, func(conn *pgxpool.Conn, applied map[int]bool, migs []migration) error {
		for _, m := range migs {
			if applied[m.version] {
				continue
			}
			err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, m.up); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version, name) VALUES ($1, $2)`, m.version, m.name)
				return err
			})
			if err != nil {
				return fmt.Errorf("migration %s up: %w", m.name, err)
			}
			slog.Info("applied migration", "name", m.name)
		}
		return nil
	})
}

// MigrateDown reverts the newest `steps` applied migrations, newest first,
// each in its own transaction.
func MigrateDown(ctx context.Context, pool *pgxpool.Pool, steps int) error {
	return withMigrationLock(ctx, pool, func(conn *pgxpool.Conn, applied map[int]bool, migs []migration) error {
		for i := len(migs) - 1; i >= 0 && steps > 0; i-- {
			m := migs[i]
			if !applied[m.version] {
				continue
			}
			err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, m.down); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `DELETE FROM schema_migrations WHERE version = $1`, m.version)
				return err
			})
			if err != nil {
				return fmt.Errorf("migration %s down: %w", m.name, err)
			}
			slog.Info("reverted migration", "name", m.name)
			steps--
		}
		return nil
	})
}

// MigrationStatus lists every known migration and whether it is applied.
type MigrationStatus struct {
	Version int
	Name    string
	Applied bool
}

func Status(ctx context.Context, pool *pgxpool.Pool) ([]MigrationStatus, error) {
	var out []MigrationStatus
	err := withMigrationLock(ctx, pool, func(_ *pgxpool.Conn, applied map[int]bool, migs []migration) error {
		for _, m := range migs {
			out = append(out, MigrationStatus{m.version, m.name, applied[m.version]})
		}
		return nil
	})
	return out, err
}

// SQLState returns the Postgres error code of err, or "".
func SQLState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// Postgres error codes used across the app.
const (
	ExclusionViolation   = "23P01"
	UniqueViolation      = "23505"
	SerializationFailure = "40001"
	DeadlockDetected     = "40P01"
)

// SetActor tags the transaction so the audit trigger records who did it.
func SetActor(ctx context.Context, tx pgx.Tx, actor string) error {
	_, err := tx.Exec(ctx, `SELECT set_config('app.actor', $1, true)`, actor)
	return err
}
