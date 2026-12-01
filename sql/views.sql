-- The archive's views, defined over the Parquet files listed in the
-- meshcore_files variable. Don't run this file by itself: it expects the
-- mc_region_tz macro and the channels view, which are generated from the
-- archive configuration. Get the whole script from
--
--   * /setup.sql on the server (over HTTPS), or
--   * `meshcore-archive sql -dir <archive> -config <archive.yaml>` for a
--     local copy or mount.
--
-- The schema is v1 and stable, so only the first file's schema is read.
--
-- Everything about a packet is decoded here from its raw bytes rather than
-- taken from what the observer reported: observers disagree on route letters,
-- path hash sizes and payload lengths, and some send lowercase hex. Decoding
-- at query time means a fix here applies to the whole archive at once.
--
-- The web page splits this file on semicolons at the end of a line, so keep
-- those to the ends of statements.

-- Byte i (0-based) of a hex string, or NULL past its end.
CREATE OR REPLACE MACRO mc_u8(hex, i) AS
    TRY_CAST('0x' || substr(hex, 2 * (i) + 1, 2) AS UTINYINT);

-- Little-endian unsigned 32-bit integer at byte i, or NULL if it runs past
-- the end.
CREATE OR REPLACE MACRO mc_u32le(hex, i) AS
    CASE WHEN length(hex) >= 2 * (i) + 8 THEN TRY_CAST(
        '0x' || substr(hex, 2 * (i) + 7, 2) || substr(hex, 2 * (i) + 5, 2)
             || substr(hex, 2 * (i) + 3, 2) || substr(hex, 2 * (i) + 1, 2)
        AS UBIGINT) END;

-- Little-endian signed 32-bit integer at byte i.
CREATE OR REPLACE MACRO mc_i32le(hex, i) AS
    CASE WHEN mc_u32le(hex, i) >= 2147483648
        THEN mc_u32le(hex, i)::BIGINT - 4294967296
        ELSE mc_u32le(hex, i)::BIGINT END;

-- An observer's timestamp string as an instant. Some clients send local time
-- with no offset, which is read in the region's configured time zone.
CREATE OR REPLACE MACRO mc_event_at(ts, region) AS
    CASE
        WHEN regexp_matches(ts, '(Z|[+-]\d\d(:?\d\d)?)$') THEN TRY_CAST(ts AS TIMESTAMPTZ)
        ELSE timezone(mc_region_tz(region), TRY_CAST(ts AS TIMESTAMP))
    END;

CREATE OR REPLACE VIEW messages AS
SELECT *
FROM read_parquet(getvariable('meshcore_files'), hive_partitioning = true);

-- One row per observer hearing a packet. The same RF packet heard by several
-- observers shares a packet_hash; copies of it that took different repeater
-- paths have different raw bytes.
--
-- Packet layout: a header byte (route type in bits 0-1, payload type in bits
-- 2-5, payload version in bits 6-7), four bytes of transport codes for the
-- transport route types, a path length byte (hop count in bits 0-5, hash size
-- minus one in bits 6-7), the path, then the payload.
CREATE OR REPLACE VIEW packets AS
SELECT
    date, received_at,
    mc_event_at(payload ->> 'timestamp', region) AS event_at,
    NOT regexp_matches(payload ->> 'timestamp', '(Z|[+-]\d\d(:?\d\d)?)$') AS event_tz_assumed,
    round(epoch(received_at) - epoch(mc_event_at(payload ->> 'timestamp', region)), 3) AS clock_skew_s,
    region, origin_id, origin, brokers, copies, packet_hash,
    pt AS packet_type,
    pv AS payload_version,
    ['transport_flood', 'flood', 'direct', 'transport_direct'][rc + 1] AS route,
    CASE WHEN rc IN (0, 3) THEN substr(r, 3, 8) END AS transport_codes,
    CASE WHEN valid THEN hs END AS path_hash_size,
    CASE WHEN valid THEN hops END AS path_hops,
    -- Trace packets collect an SNR per hop in the path, not hop hashes.
    CASE WHEN valid AND pt <> 9 THEN
        [substr(r, 2 * (po + 1) + 2 * hs * i + 1, 2 * hs) FOR i IN range(hops)]
    END AS path,
    -- The repeater the observer heard the packet from. Only flood packets
    -- carry it: each repeater appends its hash before re-sending, whereas a
    -- direct packet's path is the route still ahead of it.
    CASE WHEN valid AND rc IN (0, 1) AND hops > 0 THEN
        substr(r, 2 * (po + 1) + 2 * hs * (hops - 1) + 1, 2 * hs)
    END AS last_hop,
    nb::USMALLINT AS len,
    CASE WHEN valid THEN nb - bo END::USMALLINT AS payload_len,
    snr, rssi, score,
    -- Group text and data start with the channel hash.
    CASE WHEN pt IN (5, 6) THEN substr(body, 1, 2) END AS channel_hash,
    -- Requests, responses, direct messages, paths and anonymous requests
    -- start with the destination's hash. All but the anonymous request follow
    -- it with the sender's hash, while the anonymous request sends its whole
    -- public key.
    --
    -- Those types are tested as bits of a mask (391 = bits 0, 1, 2, 7 and 8),
    -- not with IN (0, 1, 2, 7, 8): DuckDB plans an IN list of five or more
    -- values (or list_contains, which it rewrites to IN) as a join it never
    -- prunes, so every query on this view would read all of raw.
    CASE WHEN (391 >> pt) & 1 = 1 THEN substr(body, 1, 2) END AS dest_hash,
    CASE WHEN (391 >> pt) & 1 = 1 THEN substr(body, 3, 2) END AS src_hash,
    CASE WHEN pt = 7 AND length(body) >= 66 THEN substr(body, 3, 64) END AS src_pubkey,
    -- Adverts: public key (32), timestamp (4), signature (64), flags (1), then
    -- latitude and longitude (4 each, millionths of a degree) if flag 0x10,
    -- two feature bytes each for flags 0x20 and 0x40, and the name if 0x80.
    CASE WHEN adv THEN substr(body, 1, 64) END AS adv_pubkey,
    CASE WHEN adv THEN to_timestamp(mc_u32le(body, 32)) END AS adv_timestamp,
    CASE WHEN adv THEN
        CASE adv_flags & 15 WHEN 1 THEN 'chat' WHEN 2 THEN 'repeater' WHEN 3 THEN 'room' WHEN 4 THEN 'sensor' END
    END AS adv_role,
    -- 0, 0 means no location set.
    CASE WHEN adv AND adv_flags & 16 > 0 AND (mc_i32le(body, 101) <> 0 OR mc_i32le(body, 105) <> 0)
        THEN mc_i32le(body, 101) / 1e6 END AS adv_lat,
    CASE WHEN adv AND adv_flags & 16 > 0 AND (mc_i32le(body, 101) <> 0 OR mc_i32le(body, 105) <> 0)
        THEN mc_i32le(body, 105) / 1e6 END AS adv_lon,
    CASE WHEN adv AND adv_flags & 128 > 0 THEN
        rtrim(try(decode(unhex(substr(body,
            2 * (101 + 8 * (adv_flags & 16 > 0)::INT + 2 * (adv_flags & 32 > 0)::INT + 2 * (adv_flags & 64 > 0)::INT) + 1)))), chr(0))
    END AS adv_name,
    r AS raw,
    body AS payload_hex,
    valid
FROM (
    SELECT *, pt = 4 AND length(body) >= 202 AS adv, mc_u8(body, 100) AS adv_flags
    FROM (
        SELECT *, CASE WHEN valid THEN substr(r, 2 * bo + 1) END AS body
        FROM (
            SELECT
                *,
                hdr & 3 AS rc,
                (hdr >> 2) & 15 AS pt,
                hdr >> 6 AS pv,
                CASE WHEN hdr & 3 IN (0, 3) THEN 5 ELSE 1 END AS po,
                mc_u8(r, po) AS plb,
                (plb >> 6) + 1 AS hs,
                plb & 63 AS hops,
                po + 1 + hops * hs AS bo,
                length(r) % 2 = 0 AND regexp_full_match(r, '[0-9A-F]+')
                    AND plb IS NOT NULL AND hs <= 3 AND bo <= nb AS valid
            FROM (
                SELECT
                    * EXCLUDE (raw, packet_type, route, len, payload_len, event_at),
                    upper(raw) AS r,
                    mc_u8(upper(raw), 0) AS hdr,
                    length(raw) // 2 AS nb
                FROM messages
                WHERE kind = 'packets'
            )
        )
    )
);

-- Observer status reports, with the common fields typed. Retained
-- redeliveries are excluded. Values are as reported: some observers report
-- nonsense, e.g. a battery_mv of 64.
CREATE OR REPLACE VIEW status AS
SELECT
    date, received_at,
    mc_event_at(j ->> 'timestamp', region) AS event_at,
    region, origin_id, origin, brokers,
    j ->> 'status' = 'online' AS online,
    j ->> 'model' AS model,
    j ->> 'firmware_version' AS firmware,
    j ->> 'client_version' AS client,
    j ->> 'radio' AS radio,
    TRY_CAST(string_split(j ->> 'radio', ',')[1] AS DOUBLE) AS freq,
    TRY_CAST(string_split(j ->> 'radio', ',')[2] AS DOUBLE) AS bw,
    TRY_CAST(string_split(j ->> 'radio', ',')[3] AS UTINYINT) AS sf,
    TRY_CAST(string_split(j ->> 'radio', ',')[4] AS UTINYINT) AS cr,
    TRY_CAST(j -> 'stats' ->> 'battery_mv' AS INTEGER) AS battery_mv,
    TRY_CAST(j -> 'stats' ->> 'noise_floor' AS DOUBLE) AS noise_floor,
    TRY_CAST(j -> 'stats' ->> 'uptime_secs' AS BIGINT) AS uptime_s,
    TRY_CAST(j -> 'stats' ->> 'tx_air_secs' AS DOUBLE) AS tx_air_s,
    TRY_CAST(j -> 'stats' ->> 'rx_air_secs' AS DOUBLE) AS rx_air_s,
    TRY_CAST(j -> 'stats' ->> 'packets_sent' AS BIGINT) AS packets_sent,
    TRY_CAST(j -> 'stats' ->> 'packets_received' AS BIGINT) AS packets_received,
    TRY_CAST(j -> 'stats' ->> 'recv_errors' AS BIGINT) AS recv_errors,
    j AS status
FROM (SELECT *, payload::JSON AS j FROM messages WHERE kind = 'status' AND NOT retained);

-- One row per observer, from its latest status report (including retained
-- ones, so observers that have gone offline are still listed). The client is
-- what to blame for most quirks in an observer's data.
CREATE OR REPLACE VIEW observers AS
SELECT
    origin_id,
    arg_max(origin, received_at) AS origin,
    arg_max(region, received_at) AS region,
    arg_max(j ->> 'client_version', received_at) AS client,
    arg_max(j ->> 'model', received_at) AS model,
    arg_max(j ->> 'firmware_version', received_at) AS firmware,
    arg_max(j ->> 'radio', received_at) AS radio,
    arg_max(j ->> 'status' = 'online', received_at) AS online,
    max(received_at) AS last_status_at
FROM (SELECT *, payload::JSON AS j FROM messages WHERE kind = 'status')
GROUP BY origin_id;

-- One row per node that has advertised, from its latest advert. Path hops
-- are prefixes of a node's public key, so join with
-- starts_with(nodes.pubkey, hop). Short prefixes can match several nodes.
-- Signatures aren't checked.
CREATE OR REPLACE VIEW nodes AS
SELECT
    adv_pubkey AS pubkey,
    arg_max(adv_name, received_at) AS name,
    arg_max(adv_role, received_at) AS role,
    arg_max(adv_lat, received_at) FILTER (WHERE adv_lat IS NOT NULL) AS lat,
    arg_max(adv_lon, received_at) FILTER (WHERE adv_lat IS NOT NULL) AS lon,
    max(adv_timestamp) AS last_advert_at,
    min(received_at) AS first_heard,
    max(received_at) AS last_heard,
    count(DISTINCT packet_hash) AS adverts,
    count(DISTINCT origin_id) AS observers
FROM packets
WHERE adv_pubkey IS NOT NULL
GROUP BY adv_pubkey;

-- One row per packet per day: how widely and by which routes it was heard.
-- A packet heard either side of midnight UTC has a row on each day.
CREATE OR REPLACE VIEW packet_summary AS
SELECT
    date, packet_hash,
    any_value(packet_type) AS packet_type,
    mode(route) AS route,
    min(received_at) AS first_seen,
    max(received_at) AS last_seen,
    round(epoch(max(received_at)) - epoch(min(received_at)), 3) AS spread_s,
    count(*) AS receptions,
    count(DISTINCT origin_id) AS observers,
    count(DISTINCT raw) AS paths,
    min(path_hops) AS min_hops,
    max(path_hops) AS max_hops,
    any_value(payload_len) AS payload_len,
    any_value(channel_hash) AS channel_hash,
    any_value(dest_hash) AS dest_hash,
    any_value(src_hash) AS src_hash,
    any_value(adv_pubkey) AS adv_pubkey,
    any_value(adv_name) AS adv_name
FROM packets
GROUP BY date, packet_hash;
