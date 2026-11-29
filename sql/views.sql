-- The archive's views, defined over the Parquet files listed in the
-- meshcore_files variable. Set it first, then run this file:
--
--   * over HTTPS, fetch /setup.sql, which sets it from /v1/manifest.json;
--   * on a local copy or mount, run sql/local.sql.
--
-- The schema is v1 and stable, so only the first file's schema is read.

CREATE OR REPLACE VIEW messages AS
SELECT *
FROM read_parquet(getvariable('meshcore_files'), hive_partitioning = true);

-- One row per observer hearing a packet. The same RF packet heard by several
-- observers shares a packet_hash; copies of it that took different repeater
-- paths have different raw bytes.
CREATE OR REPLACE VIEW packets AS
SELECT
    date, received_at, event_at, region, origin_id, origin, brokers, copies,
    packet_hash, packet_type, route, len, payload_len, raw, snr, rssi, score
FROM messages
WHERE kind = 'packets';

-- Observer status reports. Retained redeliveries are excluded.
CREATE OR REPLACE VIEW status AS
SELECT
    date, received_at, event_at, region, origin_id, origin, brokers,
    payload::JSON AS status
FROM messages
WHERE kind = 'status' AND NOT retained;
