-- 0005: road class, so the map can draw motorways, primary and secondary
-- roads differently, and the seed can put stations on major roads.
-- 0 = motorway/trunk, 1 = primary, 2 = secondary or local.
ALTER TABLE road_edges ADD COLUMN class smallint NOT NULL DEFAULT 2;

-- Map metadata: which region the graph came from, plus its place names.
CREATE TABLE road_map (
    id     boolean PRIMARY KEY DEFAULT true CHECK (id),  -- single row
    name   text  NOT NULL,
    source text  NOT NULL,
    places jsonb NOT NULL DEFAULT '[]'
);
