# meshcore-archive

Records every message MeshCore observers publish to one or more MQTT brokers,
and compacts it into deduplicated Parquet for occasional analysis with DuckDB.

```
broker A ──┐   record (×2 replicas)        compact (hourly CronJob)
broker B ──┴─► raw/date=…/hour=…/*.ndjson.zst ─► v1/messages/date=…/region=…/HH.parquet ─► day.parquet
```

One binary, four subcommands: `record`, `compact`, `serve` and `sql`.

## `record`

Subscribes to every configured broker and writes each message, untouched, to
zstd-compressed NDJSON segments:

```json
{"received_at":"2026-11-29T19:46:22.997428Z","broker":"wnymeshcore","topic":"meshcore/BUF/<id>/packets","retained":false,"qos":0,"payload":"{…}"}
```

- Segments cover a fixed window (`segmentInterval`, default 5m) aligned to the
  clock, so none crosses an hour boundary. They are written as `*.partial` and
  renamed when finished, so readers only ever see whole files.
- Run two or more replicas. Each records everything; the compactor removes the
  duplicates. A replica restarting, crashing or losing its node costs nothing,
  because the others have the same messages.
- Sessions are clean. Pod names change on every restart, so a persistent session
  would be orphaned and queued for indefinitely. Observers publish at QoS 0
  anyway, so a broker has nothing to redeliver.
- Payloads that are valid UTF-8 (all observer JSON) are stored as a string, and
  anything else as `payload_b64`.

```yaml
# recorder.yaml
output: /data/raw
segmentInterval: 5m
brokers:
  - name: wnymeshcore      # stored with every message; keep it stable
    url: tcp://mqtt.mesh.svc.cluster.local:1883
    username: meshcore_archive
    password: …
  - name: other
    url: wss://mqtt.example.org:443/mqtt
    username: …
    password: …
    topics: ["meshcore/#"] # the default
```

## `compact`

Runs DuckDB over the raw segments. Every run works out what is pending from
what is on disk, so it catches up after missed runs and can be re-run after a
failure.

1. **Hours.** An hour is compacted once it is `-grace` (15m) past its end. Its
   neighbouring hours are read too, so copies that straddle the boundary are
   merged, but only messages first received in the hour are kept. It is
   written as one file per region (the topic's IATA-style code), and a
   `date=…/HH.done` marker records that the hour is finished.
2. **Days.** Once a day is over and all its hours are done, each region's
   hourly files are rolled up into its `day.parquet` and deleted, and
   `date=…/day.done` replaces the hour markers.
3. **Raw retention.** Raw days older than `-raw-retention` (14d) are deleted,
   but only once their day is rolled up.

```
v1/messages/date=2026-11-30/region=BUF/day.parquet
v1/messages/date=2026-11-30/region=YYZ/day.parquet
v1/messages/date=2026-11-30/day.done
v1/messages/date=2026-12-01/region=BUF/14.parquet
v1/messages/date=2026-12-01/14.done
```

One file per region lets the web page fetch only the regions it shows; most
of the traffic on a large broker is from regions a given mesh doesn't care
about.

### Deduplication

The same message arrives many times over: from each replica, through a broker
that bridges or scrapes another, as retained redeliveries, from observers that
publish to several brokers, and from observers that re-publish a packet over
and over (one was seen sending each packet 127 times in 100ms).

- **Pass 1** merges byte-identical payloads, whichever broker or topic they came
  from.
- **Pass 2** merges packets from the same observer with the same `raw` bytes
  that arrive within `-gap` (5s) of each other, since those copies differ only in
  their timestamp.

`brokers` lists every broker a message came from, and `copies` counts the
distinct payloads merged in pass 2. Different observers hearing the same RF
packet are never merged, and neither are copies of a packet that took different
paths, since their `raw` bytes differ.

### Schema (`v1`)

| column | |
|---|---|
| `received_at` | first time any recorder received it (UTC) |
| `event_at` | the observer's own `timestamp`, which can be stale or wrong |
| `region`, `origin_id`, `kind` | from the topic `meshcore/<region>/<origin_id>/<kind>` |
| `origin` | observer name |
| `topic` | first topic it was seen on |
| `brokers`, `copies`, `retained` | see above |
| `packet_hash`, `packet_type`, `route`, `len`, `payload_len`, `raw`, `snr`, `rssi`, `score`, `direction` | packet fields, typed |
| `payload`, `payload_b64` | the original message, verbatim |
| `date` | Hive partition, when read with `hive_partitioning = true` |

Files are sorted by `kind`, `origin_id`, `received_at`. `region` is both
in the files and in their path.

### Backfills

The markers, not the Parquet files, say what is done, so a day is never added
to and an hour can't be counted twice. To redo a day, delete its `date=…`
directory and run `compact` while the raw segments are still kept; to redo
everything, delete `messages/`. Changing the deduplication rules or the file
layout works the same way. Files from an older layout (`date=…/day.parquet`
with no `region=` directory) are ignored and can be deleted.

## `serve`

Publishes the archive over HTTP. Everything but `/healthz` and `/login` needs
one of the users in `users.json`, either way:

- **HTTP basic auth**, for DuckDB, curl and agents. A request without
  credentials gets a `401` with a basic-auth challenge.
- **A session cookie**, for browsers. A browser loading a page without one is
  sent to `/login`, and logging in keeps it signed in for `-session-ttl`
  (default 30 days). The cookie is signed with a key derived from the user's
  password, so it needs no extra secret, survives restarts and works across
  replicas; changing a password or removing the user signs them out.

| path | |
|---|---|
| `/` | web app, running DuckDB-Wasm in the browser over the Parquet: a dashboard, channel messages (`#/channels/<name>`), a SQL box, and DuckDB CLI setup |
| `/llms.txt` | schema and quick start, written for agents |
| `/setup.sql` | defines the views; reads the live manifest, so it never goes stale |
| `/v1/manifest.json` | every Parquet file with its URL, date and size |
| `/v1/messages/…` | the Parquet files, with range requests |

```sh
meshcore-archive serve -dir /data/v1 -users users.json -public-url https://archive.example.com \
  -config archive.yaml
```

`users.json` is a JSON object of username to password.

`-config` is optional. It describes the mesh, for the views and `/llms.txt`:

```yaml
# archive.yaml
description: the Western New York area   # "observers in …" in /llms.txt

# Some observer clients send local time with no UTC offset. Those timestamps
# are read in this zone (default UTC), or a region's own.
timeZone: America/New_York
regionTimeZones:
  YYZ: America/Toronto

# Regions the dashboard and channels pages show until a viewer picks their
# own (default: all). Query and DuckDB always see every region.
defaultRegions: [BUF, ROC, SYR]

# Names in the region picker. Regions are usually airport codes, named from
# OurAirports (internal/iata, refreshed with `go generate ./internal/iata`);
# this names other codes or replaces an airport's city with a better-known one.
regionNames:
  test: Test network
  YKF: Kitchener-Waterloo

# Names for the channels view. Public is built in. A hashtag channel derives
# its key from its name; any other channel needs its key (16 or 32 bytes, hex).
channels:
  - name: "#test"
  - name: Club
    key: 0123456789abcdef0123456789abcdef

# Publish private channels' keys to everyone who can log in, so the page
# decrypts their messages. Off by default.
publishChannelKeys: true
```

The `channels` view carries each channel's hash, name and key. Public and
hashtag keys are always included, since anyone can derive them from the name.
Private keys are included only with `publishChannelKeys: true`, and then
anyone who can log in can read them in `/setup.sql`, `/views.sql` and the
view. Without it, private channels appear by hash and name only.

The page decrypts channel messages in the browser with those keys. Viewers can
add more (a hashtag name, or any channel's key), which stay in their
browser's localStorage and are never sent anywhere. The names are visible to
anyone who can log in. Unknown fields are errors, so a typo fails at startup
rather than being ignored.

DuckDB binds a view's files when the view is created, so a prebuilt catalog
would have to be written by something that can fetch the public URLs. Instead,
clients run `setup.sql`, which lists the files from the manifest at that moment.

### Server-side queries (`-quack`, beta)

With `-quack`, the web page's queries run on the server instead of in the
browser. `serve` starts a DuckDB process that serves the archive's views over
[Quack](https://duckdb.org/docs/2.0/quack/overview), DuckDB's client-server
protocol, on a localhost port, and proxies `POST /quack` to it behind the same
login as everything else. The page, still running DuckDB-Wasm, sends SQL and
gets back only results: a dashboard load is about 20 small requests instead of
megabytes of Parquet, and queries over every region read from local disk.

```sh
meshcore-archive serve -dir /data/v1 -users users.json -public-url https://archive.example.com -quack
```

It needs DuckDB 2.0 or later with the `quack` and `httpfs` extensions; the
image installs them at build time (`$MESHCORE_DUCKDB_EXTENSIONS`). Without
`-quack`, or if the Quack server is down, the page reads Parquet in the
browser as before. `setup.sql`, `/llms.txt` and DuckDB CLI connections always
read Parquet over HTTP.

Viewers can run any SQL the page lets them type, so the DuckDB process is
locked down before it starts serving:

- It can read the archive directory and nothing else: no other files, no
  network, no extensions beyond those loaded at startup, no settings changes.
- Quack's authorization hook only accepts queries that start like a read
  (`SELECT`, `FROM`, `WITH`, `DESCRIBE`, ...) and don't contain a word that
  writes or changes state (`CREATE`, `COPY`, `INSERT`, `SET`, `ATTACH`, ...),
  `quack_` functions, or `getenv`, anywhere, even in a string literal.
- `-quack-memory-limit` (1GB), `-quack-threads` (2) and
  `-quack-max-connections` (64) bound what queries can use. There is no
  per-query timeout.

Mount the archive read-only in the `serve` pod too. Quack streams results, so
a proxy in front of the pod must not buffer `/quack` and should allow long
reads; with ingress-nginx:

```yaml
nginx.ingress.kubernetes.io/proxy-buffering: "off"
nginx.ingress.kubernetes.io/proxy-read-timeout: "600"
nginx.ingress.kubernetes.io/proxy-send-timeout: "600"
```

Quack is beta in DuckDB 2.0, and its protocol may change between releases.
The browser's DuckDB-Wasm and the server's DuckDB must both speak the same
version of it.

## Querying

Over HTTPS, see `/llms.txt` on the server. On a local copy or mount:

```sh
meshcore-archive sql -dir /path/to/v1 -config archive.yaml > setup.sql
duckdb -init setup.sql
```

```sql
-- Packets heard per observer per day
SELECT date, origin, count(*) FROM packets GROUP BY ALL ORDER BY ALL;
```

`sql` prints the same views as the server's `/setup.sql`, over the files on
disk. The views are defined once, in `sql/views.sql`, over the files in the
`meshcore_files` variable, after a preamble generated from the configuration:

| view | |
|---|---|
| `packets` | one row per reception, with every packet field decoded from `raw`: route type, transport codes, path hash size, the path as a list of hops, the hop it was heard from, channel and node hashes, and advert contents |
| `packet_summary` | one row per packet per day: reach, paths, hop range, timing |
| `nodes` | every node that has advertised, from its latest advert |
| `observers` | every observer, from its latest status report |
| `status` | status reports with the common fields typed |
| `channels` | known channel hashes |
| `messages` | the Parquet as stored |

Packets are decoded at query time rather than when compacting, because
observers' own fields can't be trusted (different clients get the route type,
payload length, hex case and timestamp zone wrong) and a decoding fix then
applies to the whole archive without rewriting it. `/llms.txt` documents every
column.

## Development

```sh
go test ./...   # set DUCKDB=/path/to/duckdb if it isn't on PATH
```
