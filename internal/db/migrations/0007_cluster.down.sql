-- Reverses 0007.
DROP TRIGGER IF EXISTS chargers_notify ON chargers;
DROP FUNCTION IF EXISTS notify_charger_change();
DROP TABLE IF EXISTS instances;
DROP TABLE IF EXISTS rate_buckets;
