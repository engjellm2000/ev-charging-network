-- Reverses 0001. Drops everything in dependency order.
DROP TABLE IF EXISTS audit_log;
DROP TABLE IF EXISTS bookings;
DROP TABLE IF EXISTS trips;
DROP TABLE IF EXISTS drivers;
DROP TABLE IF EXISTS chargers;
DROP TABLE IF EXISTS stations;
DROP TABLE IF EXISTS road_edges;
DROP TABLE IF EXISTS road_nodes;
DROP FUNCTION IF EXISTS audit_row();
DROP EXTENSION IF EXISTS btree_gist;
