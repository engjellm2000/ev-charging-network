-- Reverses 0003.
DROP TRIGGER IF EXISTS jobs_notify ON jobs;
DROP FUNCTION IF EXISTS jobs_notify();
DROP TABLE IF EXISTS schedules;
DROP TABLE IF EXISTS jobs;
DROP TABLE IF EXISTS workflow_runs;
