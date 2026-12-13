-- 0006: login, sessions, payments and incoming payment webhooks.

-- Drivers are the app's users. Operators can also inject faults, run the
-- booking lab and see jobs and the audit log.
ALTER TABLE drivers
    ADD COLUMN password_hash text,
    ADD COLUMN role text NOT NULL DEFAULT 'driver' CHECK (role IN ('driver', 'operator'));

-- Server-side sessions. Only a SHA-256 hash of the token is stored, so a
-- leaked copy of this table can't be used to log in. Each session has its
-- own CSRF token, which the browser must echo in a header on every write.
CREATE TABLE sessions (
    token_hash   bytea PRIMARY KEY,
    driver_id    integer NOT NULL REFERENCES drivers(id) ON DELETE CASCADE,
    csrf_token   text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL
);
CREATE INDEX sessions_expires_idx ON sessions (expires_at);

-- One payment per checkout. provider_ref is the id the payment provider
-- knows it by; webhooks refer to it.
CREATE TABLE payments (
    id           bigserial PRIMARY KEY,
    trip_id      bigint  NOT NULL REFERENCES trips(id),
    driver_id    integer NOT NULL REFERENCES drivers(id),
    amount_cents integer NOT NULL CHECK (amount_cents > 0),
    currency     text    NOT NULL DEFAULT 'EUR',
    status       text    NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'succeeded', 'failed', 'refund_due')),
    provider_ref text    NOT NULL UNIQUE,
    -- The bookings this payment covers, fixed at checkout. A re-plan that
    -- adds stops later needs a new checkout.
    booking_ids  bigint[] NOT NULL,
    note         text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
-- At most one open checkout per trip.
CREATE UNIQUE INDEX payments_one_pending_idx ON payments (trip_id) WHERE status = 'pending';

CREATE TRIGGER payments_audit AFTER INSERT OR UPDATE OR DELETE ON payments
    FOR EACH ROW EXECUTE FUNCTION audit_row();

-- Every webhook event we accepted, keyed by the provider's event id.
-- Providers deliver "at least once", so the same event can arrive several
-- times; the primary key makes the second delivery a no-op.
CREATE TABLE webhook_events (
    event_id     text PRIMARY KEY,
    type         text NOT NULL,
    payload      jsonb NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now()
);
