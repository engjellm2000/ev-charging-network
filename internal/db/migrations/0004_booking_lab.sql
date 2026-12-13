-- 0004: a copy of bookings with no exclusion constraint. The booking lab
-- (internal/booking/lab.go) uses it to show what goes wrong without the
-- constraint, and how row locks or SERIALIZABLE isolation prevent it.
CREATE TABLE booking_lab (
    id         bigserial PRIMARY KEY,
    charger_id integer   NOT NULL,
    driver     text      NOT NULL,
    slot       tstzrange NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX booking_lab_charger_idx ON booking_lab (charger_id);
