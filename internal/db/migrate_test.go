package db_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"evcharge/internal/db"
)

// Every migration must undo cleanly: up all, down all, up all again. After
// the full down, nothing the migrations created may remain.
func TestMigrationsRoundTrip(t *testing.T) {
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, db.URL())
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	admin.Exec(ctx, `DROP DATABASE IF EXISTS ev_test_migrate WITH (FORCE)`)
	if _, err := admin.Exec(ctx, `CREATE DATABASE ev_test_migrate`); err != nil {
		t.Fatal(err)
	}
	admin.Close(ctx)

	u := db.URL()
	i := strings.LastIndex(u, "/")
	q := ""
	if j := strings.Index(u[i:], "?"); j >= 0 {
		q = u[i+j:]
	}
	pool, err := db.Open(ctx, u[:i]+"/ev_test_migrate"+q)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	st, _ := db.Status(ctx, pool)
	if err := db.MigrateDown(ctx, pool, len(st)); err != nil {
		t.Fatal(err)
	}
	var leftovers []string
	rows, _ := pool.Query(ctx, `SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v', 'S') AND relname <> 'schema_migrations'`)
	for rows.Next() {
		var n string
		rows.Scan(&n)
		leftovers = append(leftovers, n)
	}
	if len(leftovers) > 0 {
		t.Fatalf("down migrations left objects behind: %v", leftovers)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("re-applying after a full down failed: %v", err)
	}
	// One step down and back up, as you would when fixing the newest migration.
	if err := db.MigrateDown(ctx, pool, 1); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
}
