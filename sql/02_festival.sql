-- Harvest festival: the hot-partition experiment (dashboard, Experiments > 3.1).
-- One famous field that thousands of players harvest at once. Shard 0 alone is
-- the whole field; when the field is split into sub-plots it has shards 0..N-1,
-- spread over the regions so each player harvests a sub-plot near home.
-- Additive only: nothing in 01_schema.sql depends on this table.
CREATE TABLE IF NOT EXISTS festival_plots (
    field_id       INT NOT NULL,
    shard          INT NOT NULL,
    region         crdb_internal_region NOT NULL,
    item_type_id   INT NOT NULL REFERENCES item_catalog (item_type_id),
    crop_remaining INT8 NOT NULL CHECK (crop_remaining >= 0),
    initial_crop   INT8 NOT NULL,
    PRIMARY KEY (field_id, shard)
) LOCALITY REGIONAL BY ROW AS region;
