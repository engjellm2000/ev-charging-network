-- 0003: a job queue built on plain Postgres.

CREATE TABLE workflow_runs (
    id         bigserial PRIMARY KEY,
    name       text NOT NULL,
    status     text NOT NULL DEFAULT 'running'
               CHECK (status IN ('running', 'succeeded', 'failed')),
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

CREATE TABLE jobs (
    id           bigserial PRIMARY KEY,
    kind         text    NOT NULL,
    payload      jsonb   NOT NULL DEFAULT '{}',
    priority     integer NOT NULL DEFAULT 100,       -- higher runs first
    status       text    NOT NULL DEFAULT 'queued'
                 CHECK (status IN ('queued', 'running', 'succeeded', 'dead', 'skipped')),
    attempts     integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 5,
    run_at       timestamptz NOT NULL DEFAULT now(), -- not before this time
    dedupe_key   text,                                -- at most one live job per key
    depends_on   bigint[] NOT NULL DEFAULT '{}',     -- jobs that must succeed first
    workflow_id  bigint REFERENCES workflow_runs(id),
    locked_by    text,
    locked_at    timestamptz,
    last_error   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz
);

-- Workers scan only this small partial index: the queued jobs in claim order.
CREATE INDEX jobs_ready_idx ON jobs (priority DESC, run_at, id) WHERE status = 'queued';
CREATE INDEX jobs_running_idx ON jobs (locked_at) WHERE status = 'running';
CREATE INDEX jobs_workflow_idx ON jobs (workflow_id);
-- Deduplication only applies to live jobs: once a job is finished, the same key can be queued again.
CREATE UNIQUE INDEX jobs_dedupe_idx ON jobs (dedupe_key)
    WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running');

-- Periodic jobs: one row per schedule. Each instance tries to move last_slot
-- forward, and only the one whose UPDATE succeeds enqueues the job.
CREATE TABLE schedules (
    name      text PRIMARY KEY,
    last_slot timestamptz NOT NULL DEFAULT '-infinity'
);

-- Wake idle workers right away instead of waiting for their next poll.
CREATE FUNCTION jobs_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('jobs', NEW.kind);
    RETURN NEW;
END $$;
CREATE TRIGGER jobs_notify AFTER INSERT ON jobs
    FOR EACH ROW EXECUTE FUNCTION jobs_notify();
