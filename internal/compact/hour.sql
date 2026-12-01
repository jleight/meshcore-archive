-- Compacts one hour of raw segments into deduplicated Parquet, one file per
-- region (written as region=<region>/ under {{out}}).
--
-- The same message reaches the archive many times over:
--
--   * every recorder replica receives every message;
--   * a broker that bridges or scrapes another re-publishes the same bytes,
--     possibly under a rewritten topic;
--   * a retained message is redelivered on every reconnect;
--   * an observer that publishes to more than one broker sends the same packet
--     to each, sometimes with a fresh timestamp per copy;
--   * a misbehaving observer can re-publish one packet dozens of times within
--     a fraction of a second, each copy with its own timestamp.
--
-- Pass 1 collapses byte-identical payloads, which covers the first three.
-- Pass 2 collapses packets from the same observer with the same raw bytes that
-- arrive within {{gap}} of each other, which covers the rest. The copies column
-- counts the distinct payloads merged in pass 2, so a spamming observer still
-- stands out.
--
-- Different observers hearing the same RF packet are never merged: those rows
-- are the coverage data.

CREATE TEMP TABLE raw AS
SELECT *
FROM read_json(
    {{files}},
    format = 'newline_delimited',
    compression = 'zstd',
    columns = {
        received_at: 'TIMESTAMPTZ',
        broker: 'VARCHAR',
        topic: 'VARCHAR',
        retained: 'BOOLEAN',
        qos: 'UTINYINT',
        payload: 'VARCHAR',
        payload_b64: 'VARCHAR'
    }
);

-- Pass 1: byte-identical payloads.
CREATE TEMP TABLE exact AS
SELECT
    min(received_at) AS received_at,
    arg_min(topic, received_at) AS topic,
    list_sort(list(DISTINCT broker)) AS brokers,
    -- Only true if every copy was a retained redelivery.
    bool_and(retained) AS retained,
    payload,
    payload_b64
FROM raw
GROUP BY payload, payload_b64;

-- Pass 2: the same packet from the same observer, close together in time.
CREATE TEMP TABLE keyed AS
SELECT
    *,
    CASE
        WHEN string_split(topic, '/')[4] = 'packets'
            AND j ->> 'raw' IS NOT NULL
        THEN coalesce(j ->> 'origin_id', string_split(topic, '/')[3]) || '/' || (j ->> 'raw')
    END AS packet_key
FROM (SELECT *, try_cast(payload AS JSON) AS j FROM exact);

CREATE TEMP TABLE sessions AS
SELECT
    *,
    sum(new_session) OVER (PARTITION BY packet_key ORDER BY received_at ROWS UNBOUNDED PRECEDING) AS session
FROM (
    SELECT
        *,
        CASE
            WHEN received_at - lag(received_at) OVER (PARTITION BY packet_key ORDER BY received_at)
                <= INTERVAL {{gap}}
            THEN 0
            ELSE 1
        END AS new_session
    FROM keyed
    WHERE packet_key IS NOT NULL
);

CREATE TEMP TABLE merged AS
SELECT
    min(received_at) AS received_at,
    arg_min(topic, received_at) AS topic,
    list_sort(list_distinct(flatten(list(brokers)))) AS brokers,
    count(*)::INTEGER AS copies,
    bool_and(retained) AS retained,
    arg_min(payload, received_at) AS payload,
    arg_min(payload_b64, received_at) AS payload_b64
FROM sessions
GROUP BY packet_key, session
UNION ALL
SELECT received_at, topic, brokers, 1, retained, payload, payload_b64
FROM keyed
WHERE packet_key IS NULL;

-- Keep only the messages first received in this hour; the neighbouring hours
-- were read for their copies, and their own runs keep their own messages.
COPY (
    SELECT
        received_at,
        try_cast(j ->> 'timestamp' AS TIMESTAMPTZ) AS event_at,
        -- Partition key: one file per region, so a client can fetch only
        -- the regions it wants. NULL rather than '', which can't be a path.
        nullif(parts[2], '') AS region,
        coalesce(j ->> 'origin_id', parts[3]) AS origin_id,
        j ->> 'origin' AS origin,
        parts[4] AS kind,
        topic,
        brokers,
        copies,
        retained,
        j ->> 'hash' AS packet_hash,
        try_cast(j ->> 'packet_type' AS UTINYINT) AS packet_type,
        j ->> 'route' AS route,
        try_cast(j ->> 'len' AS USMALLINT) AS len,
        try_cast(j ->> 'payload_len' AS USMALLINT) AS payload_len,
        j ->> 'raw' AS raw,
        try_cast(j ->> 'SNR' AS DOUBLE) AS snr,
        try_cast(j ->> 'RSSI' AS SMALLINT) AS rssi,
        try_cast(j ->> 'score' AS SMALLINT) AS score,
        j ->> 'direction' AS direction,
        payload,
        payload_b64
    FROM (
        SELECT *, try_cast(payload AS JSON) AS j, string_split(topic, '/') AS parts
        FROM merged
    )
    WHERE received_at >= TIMESTAMPTZ {{hour_start}}
      AND received_at < TIMESTAMPTZ {{hour_end}}
    ORDER BY region, kind, origin_id, received_at
) TO {{out}} (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (region), WRITE_PARTITION_COLUMNS true);
