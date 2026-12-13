-- 0007: state shared by several app instances.

-- Rate-limit buckets, one row per limiter and key (see ratelimit.PGStore).
-- UNLOGGED: not written to the WAL, so updates are cheap, and the table is
-- emptied after a crash, which only means everyone starts with a full bucket.
CREATE UNLOGGED TABLE rate_buckets (
    key     text PRIMARY KEY,
    tokens  double precision NOT NULL,
    at      timestamptz NOT NULL,
    ok      boolean NOT NULL
);

-- One row per running instance, refreshed every few seconds: who is up,
-- who leads, and a copy of its metrics so any instance can show cluster
-- totals. Rows of instances that stopped are removed by the others.
CREATE UNLOGGED TABLE instances (
    id          text PRIMARY KEY,
    host        text NOT NULL,
    started_at  timestamptz NOT NULL,
    seen_at     timestamptz NOT NULL,
    leader      boolean NOT NULL DEFAULT false,
    metrics     jsonb NOT NULL DEFAULT '{}'
);

-- Tell every instance when a charger changes (health, status), so live
-- dashboards update at once instead of on their next poll. Bookings change
-- far more often and are not notified: every NOTIFY takes a database-wide
-- lock at commit, which would serialize all booking transactions.
CREATE FUNCTION notify_charger_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('evcharge_chargers', NEW.id::text);
    RETURN NULL;
END $$;

CREATE TRIGGER chargers_notify AFTER UPDATE OF status, health ON chargers
    FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.health IS DISTINCT FROM NEW.health)
    EXECUTE FUNCTION notify_charger_change();
