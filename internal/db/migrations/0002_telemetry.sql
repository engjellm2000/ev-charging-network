-- 0002: telemetry. Raw readings are range-partitioned by day; the
-- partitions themselves are created and dropped by the app
-- (internal/telemetry/partitions.go), not by an extension.

CREATE TABLE readings (
    charger_id integer          NOT NULL,
    ts         timestamptz      NOT NULL,
    power_kw   real             NOT NULL,
    temp_c     real             NOT NULL,
    status     smallint         NOT NULL   -- 0 idle, 1 charging, 2 fault
) PARTITION BY RANGE (ts);

-- Declared on the parent, so every partition gets its own copy.
CREATE INDEX readings_charger_ts_idx ON readings (charger_id, ts);

-- Rollups keep sums and counts rather than averages, so the next level up
-- can combine them exactly: avg(hour) = sum(sum_x) / sum(n).
CREATE TABLE readings_minute (
    charger_id integer     NOT NULL,
    bucket     timestamptz NOT NULL,
    n          integer     NOT NULL,
    sum_power  double precision NOT NULL,
    max_power  real        NOT NULL,
    sum_temp   double precision NOT NULL,
    max_temp   real        NOT NULL,
    energy_kwh double precision NOT NULL,
    PRIMARY KEY (charger_id, bucket)
);

CREATE TABLE readings_hour (LIKE readings_minute INCLUDING ALL);

CREATE TABLE daily_report (
    day         date    NOT NULL,
    charger_id  integer NOT NULL,
    energy_kwh  double precision NOT NULL,
    avg_temp    double precision NOT NULL,
    max_temp    real    NOT NULL,
    busy_pct    double precision NOT NULL,   -- share of minutes with power > 1 kW
    bookings    integer NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (day, charger_id)
);

-- Rollups remember how far they got, so each run only does new, closed buckets.
CREATE TABLE rollup_watermarks (
    name       text PRIMARY KEY,
    done_until timestamptz NOT NULL
);
