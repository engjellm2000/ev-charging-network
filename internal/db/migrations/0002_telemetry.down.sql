-- Reverses 0002. Dropping the partitioned parent also drops every day
-- partition the app created.
DROP TABLE IF EXISTS rollup_watermarks;
DROP TABLE IF EXISTS daily_report;
DROP TABLE IF EXISTS readings_hour;
DROP TABLE IF EXISTS readings_minute;
DROP TABLE IF EXISTS readings;
