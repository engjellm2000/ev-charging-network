// Package testdb gives integration tests a fresh, migrated and seeded
// database (ev_test_<name>), separate from the dev database. Each test
// package uses its own name because `go test ./...` runs packages in
// parallel. Tests skip if Postgres isn't reachable.
package testdb

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/db"
	"evcharge/internal/seed"
)

// urlFor swaps the database name in a postgres:// URL.
func urlFor(base, name string) string {
	i := strings.LastIndex(base, "/")
	q := ""
	if j := strings.Index(base[i:], "?"); j >= 0 {
		q = base[i+j:]
	}
	return base[:i] + "/" + name + q
}

// Open returns a pool on ev_test_<name>, re-seeded for this test.
func Open(t *testing.T, name string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	dbName := "ev_test_" + name
	admin, err := pgx.Connect(ctx, db.URL())
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	var exists bool
	_ = admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, dbName).Scan(&exists)
	if !exists {
		if _, err := admin.Exec(ctx, `CREATE DATABASE `+pgx.Identifier{dbName}.Sanitize()); err != nil {
			admin.Close(ctx)
			t.Fatal(err)
		}
	}
	admin.Close(ctx)

	pool, err := db.Open(ctx, urlFor(db.URL(), dbName))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := seed.Seed(ctx, pool, seed.DefaultMap, ""); err != nil {
		t.Fatal(err)
	}
	return pool
}
