# meshcore-archive

Records every message MeshCore observers publish to one or more MQTT brokers,
and compacts it into deduplicated Parquet for occasional analysis with DuckDB.

```
broker A ──┐   record (×2 replicas)        compact (hourly CronJob)
broker B ──┴─► raw/date=…/hour=…/*.ndjson.zst ─► v1/messages/date=…/HH.parquet ─► day.parquet
```

One binary, three subcommands: `record`, `compact` and `serve`.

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
   merged, but only messages first received in the hour are kept.
2. **Days.** Once a day is over and all its hours are done, the hourly files are
   rolled up into `day.parquet` and deleted.
3. **Raw retention.** Raw days older than `-raw-retention` (14d) are deleted,
   but only once their day is rolled up.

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

Files are sorted by `kind`, `origin_id`, `received_at`.

### Backfills

`day.parquet` is never added to, so an hour can't be counted twice. To redo a
day, delete its `day.parquet` (and any hourly files) and run
`compact -now <a time after that day>` while the raw segments are still kept.
Changing the deduplication rules works the same way.

## `serve`

Publishes the archive over HTTP, behind basic auth (everything but `/healthz`):

| path | |
|---|---|
| `/` | dashboard and SQL box, running DuckDB-Wasm in the browser over the Parquet |
| `/llms.txt` | schema and quick start, written for agents |
| `/setup.sql` | defines the views; reads the live manifest, so it never goes stale |
| `/v1/manifest.json` | every Parquet file with its URL, date and size |
| `/v1/messages/…` | the Parquet files, with range requests |

```sh
meshcore-archive serve -dir /data/v1 -users users.json -public-url https://archive.example.com
```

`users.json` is a JSON object of username to password.

DuckDB binds a view's files when the view is created, so a prebuilt catalog
would have to be written by something that can fetch the public URLs. Instead,
clients run `setup.sql`, which lists the files from the manifest at that moment.

## Querying

Over HTTPS, see `/llms.txt` on the server. On a local copy or mount:

```sh
ARCHIVE=/path/to/v1 duckdb -init sql/local.sql
```

```sql
-- Packets heard per observer per day
SELECT date, origin, count(*) FROM packets GROUP BY ALL ORDER BY ALL;
```

The views are defined once, in `sql/views.sql`, over the files in the
`meshcore_files` variable.

## Development

```sh
go test ./...   # set DUCKDB=/path/to/duckdb if it isn't on PATH
```
