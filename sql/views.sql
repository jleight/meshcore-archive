-- Views over a local copy (or mount) of the archive, for ad-hoc analysis:
--
--   ARCHIVE=/Volumes/Backups/.../v1 duckdb -init sql/views.sql
--
-- ARCHIVE is the directory holding messages/.

SET VARIABLE archive = getenv('ARCHIVE');

CREATE OR REPLACE VIEW messages AS
SELECT *
FROM read_parquet(getvariable('archive') || '/messages/*/*.parquet', hive_partitioning = true, union_by_name = true);

-- One row per observer hearing a packet.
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
