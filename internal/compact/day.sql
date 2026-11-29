-- Rolls a day's hourly files (and any earlier rollup) into one file. The
-- hourly files are already deduplicated and never overlap, so this only
-- concatenates and re-sorts.
COPY (
    SELECT *
    FROM read_parquet({{files}}, union_by_name = true)
    ORDER BY kind, origin_id, received_at
) TO {{out}} (FORMAT parquet, COMPRESSION zstd);
