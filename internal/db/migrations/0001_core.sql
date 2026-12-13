-- 0001: road graph, stations, chargers, drivers, trips, bookings, audit.

-- btree_gist lets a GiST index mix "=" on an integer column with "&&" on a
-- range column. That combination is what the exclusion constraint needs.
CREATE EXTENSION IF NOT EXISTS btree_gist;

-- Road graph ---------------------------------------------------------------
CREATE TABLE road_nodes (
    id   integer PRIMARY KEY,
    x_km double precision NOT NULL,   -- planar coordinates, kilometres
    y_km double precision NOT NULL
);

CREATE TABLE road_edges (
    from_node integer NOT NULL REFERENCES road_nodes(id),
    to_node   integer NOT NULL REFERENCES road_nodes(id),
    length_km double precision NOT NULL CHECK (length_km > 0),
    speed_kmh double precision NOT NULL CHECK (speed_kmh > 0),
    PRIMARY KEY (from_node, to_node)
);

-- Network ----------------------------------------------------------------
CREATE TABLE stations (
    id         serial PRIMARY KEY,
    name       text    NOT NULL UNIQUE,
    node_id    integer NOT NULL REFERENCES road_nodes(id),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE chargers (
    id         serial PRIMARY KEY,
    station_id integer NOT NULL REFERENCES stations(id),
    label      text    NOT NULL,
    max_kw     double precision NOT NULL CHECK (max_kw > 0),
    -- status is set by operators; health is set from telemetry.
    status     text NOT NULL DEFAULT 'available'
               CHECK (status IN ('available', 'maintenance', 'offline')),
    health     text NOT NULL DEFAULT 'ok'
               CHECK (health IN ('ok', 'overheated')),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (station_id, label)
);

CREATE TABLE drivers (
    id               serial PRIMARY KEY,
    name             text NOT NULL,
    email            text NOT NULL UNIQUE,
    battery_kwh      double precision NOT NULL DEFAULT 60 CHECK (battery_kwh > 0),
    kwh_per_km       double precision NOT NULL DEFAULT 0.18 CHECK (kwh_per_km > 0),
    created_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE trips (
    id          bigserial PRIMARY KEY,
    driver_id   integer NOT NULL REFERENCES drivers(id),
    origin_node integer NOT NULL REFERENCES road_nodes(id),
    dest_node   integer NOT NULL REFERENCES road_nodes(id),
    start_soc   double precision NOT NULL CHECK (start_soc BETWEEN 0 AND 1),
    depart_at   timestamptz NOT NULL,
    status      text NOT NULL DEFAULT 'planned'
                CHECK (status IN ('planned', 'replanning', 'completed', 'failed', 'cancelled')),
    plan        jsonb NOT NULL,
    revision    integer NOT NULL DEFAULT 1,
    note        text,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Bookings ---------------------------------------------------------------
CREATE TABLE bookings (
    id          bigserial PRIMARY KEY,
    charger_id  integer NOT NULL REFERENCES chargers(id),
    driver_id   integer NOT NULL REFERENCES drivers(id),
    trip_id     bigint  REFERENCES trips(id),
    slot        tstzrange NOT NULL CHECK (NOT isempty(slot) AND lower_inc(slot) AND NOT upper_inc(slot)),
    status      text NOT NULL DEFAULT 'pending_payment'
                CHECK (status IN ('pending_payment', 'confirmed', 'cancelled', 'expired', 'completed')),
    cancel_reason text,
    created_at  timestamptz NOT NULL DEFAULT now(),
    paid_at     timestamptz,
    -- The core idea: two *live* bookings on the same charger can never
    -- overlap in time. The database enforces this no matter how many app
    -- servers race, and no matter which isolation level they use.
    CONSTRAINT bookings_no_overlap EXCLUDE USING gist (
        charger_id WITH =,
        slot       WITH &&
    ) WHERE (status IN ('pending_payment', 'confirmed'))
);
CREATE INDEX bookings_trip_idx   ON bookings (trip_id);
CREATE INDEX bookings_driver_idx ON bookings (driver_id);

-- Audit ------------------------------------------------------------------
-- Every change to the tables below is recorded by a trigger, so the history
-- is complete even when someone edits rows by hand in psql.
CREATE TABLE audit_log (
    id         bigserial PRIMARY KEY,
    at         timestamptz NOT NULL DEFAULT clock_timestamp(),
    actor      text NOT NULL,
    table_name text NOT NULL,
    row_id     bigint,
    action     text NOT NULL,
    old_row    jsonb,
    new_row    jsonb
);
CREATE INDEX audit_log_row_idx ON audit_log (table_name, row_id);

CREATE FUNCTION audit_row() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    -- The app sets app.actor with set_config(..., true) per transaction.
    who text := coalesce(nullif(current_setting('app.actor', true), ''), session_user);
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO audit_log (actor, table_name, row_id, action, old_row)
        VALUES (who, TG_TABLE_NAME, OLD.id, TG_OP, to_jsonb(OLD));
        RETURN OLD;
    ELSIF TG_OP = 'UPDATE' THEN
        IF to_jsonb(OLD) = to_jsonb(NEW) THEN RETURN NEW; END IF;
        INSERT INTO audit_log (actor, table_name, row_id, action, old_row, new_row)
        VALUES (who, TG_TABLE_NAME, NEW.id, TG_OP, to_jsonb(OLD), to_jsonb(NEW));
        RETURN NEW;
    ELSE
        INSERT INTO audit_log (actor, table_name, row_id, action, new_row)
        VALUES (who, TG_TABLE_NAME, NEW.id, TG_OP, to_jsonb(NEW));
        RETURN NEW;
    END IF;
END $$;

CREATE TRIGGER bookings_audit AFTER INSERT OR UPDATE OR DELETE ON bookings
    FOR EACH ROW EXECUTE FUNCTION audit_row();
CREATE TRIGGER chargers_audit AFTER INSERT OR UPDATE OR DELETE ON chargers
    FOR EACH ROW EXECUTE FUNCTION audit_row();
CREATE TRIGGER trips_audit AFTER INSERT OR UPDATE OR DELETE ON trips
    FOR EACH ROW EXECUTE FUNCTION audit_row();
