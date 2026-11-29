import * as duckdb from "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/+esm";
import * as Plot from "https://cdn.jsdelivr.net/npm/@observablehq/plot@0.6.19/+esm";

// MeshCore payload types (the packet header's type nibble).
const PACKET_TYPES = {
  0: "Request", 1: "Response", 2: "Direct message", 3: "Ack", 4: "Advert",
  5: "Group text", 6: "Group data", 7: "Anon request", 8: "Path", 9: "Trace",
  10: "Multipart", 11: "Control", 15: "Raw custom",
};

const EXAMPLES = [
  ["Busiest hours", `SELECT date_trunc('hour', received_at) AS hour, count(*) AS receptions
FROM packets
WHERE date >= current_date - 1
GROUP BY ALL ORDER BY hour;`],
  ["Best-heard packets", `-- Unique packets heard by the most observers
SELECT packet_hash, any_value(packet_type) AS type, count(DISTINCT origin_id) AS observers,
       min(received_at) AS first_heard
FROM packets
WHERE date >= current_date - 7
GROUP BY packet_hash ORDER BY observers DESC LIMIT 25;`],
  ["Observer signal", `SELECT origin, count(*) AS receptions,
       round(avg(snr), 1) AS avg_snr, round(avg(rssi)) AS avg_rssi
FROM packets
WHERE date >= current_date - 7
GROUP BY origin ORDER BY receptions DESC;`],
  ["Repeaters heard", `-- Which repeater each observer heard flood packets from
SELECT p.origin, p.last_hop, any_value(n.name) AS repeater, count(*) AS receptions,
       round(avg(p.snr), 1) AS avg_snr
FROM packets p
LEFT JOIN nodes n ON starts_with(n.pubkey, p.last_hop) AND n.role = 'repeater'
WHERE p.date >= current_date - 1 AND p.last_hop IS NOT NULL
GROUP BY ALL ORDER BY receptions DESC LIMIT 50;`],
  ["Channels", `SELECT channel_hash, c.name, count(DISTINCT packet_hash) AS messages
FROM packets LEFT JOIN channels c USING (channel_hash)
WHERE date >= current_date - 7 AND channel_hash IS NOT NULL
GROUP BY ALL ORDER BY messages DESC;`],
  ["Observers", `SELECT origin, client, model, firmware, radio, online, last_status_at
FROM observers ORDER BY last_status_at DESC;`],
  ["Schema", `DESCRIBE messages;`],
];

const $ = (id) => document.getElementById(id);
// Every request is built on origin and path rather than href, which can carry
// user:pass@ (a link with credentials in it) and makes fetch refuse. Same-origin
// requests still get the browser's cached basic-auth credentials.
const BASE = location.origin + location.pathname;
const url = (path) => new URL(path, BASE).href;
const fmt = new Intl.NumberFormat();
let conn;
let days = 7;
let lastRows = null;

// --- DuckDB -----------------------------------------------------------------

async function start() {
  $("cli").textContent = cliInstructions();
  renderExamples();
  wireControls();

  try {
    const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
    const workerUrl = URL.createObjectURL(
      new Blob([`importScripts("${bundle.mainWorker}");`], { type: "text/javascript" }),
    );
    const db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(duckdb.LogLevel.WARNING), new Worker(workerUrl));
    await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
    URL.revokeObjectURL(workerUrl);
    conn = await db.connect();

    const [manifest, views] = await Promise.all([
      fetch(url("v1/manifest.json"), { cache: "no-store" }).then(ok).then((r) => r.json()),
      fetch(url("views.sql"), { cache: "no-store" }).then(ok).then((r) => r.text()),
    ]);
    if (!manifest.files.length) {
      $("coverage").textContent = "No data compacted yet. The first hour appears about 15 minutes after it ends.";
      return;
    }

    const urls = manifest.files.map((f) => url("v1/" + f.path));
    await conn.query(`SET VARIABLE meshcore_files = [${urls.map(sqlString).join(", ")}]`);
    for (const stmt of splitSQL(views)) await conn.query(stmt);

    const first = manifest.files[0].date;
    const last = manifest.files[manifest.files.length - 1].date;
    const mb = manifest.files.reduce((n, f) => n + f.bytes, 0) / 1e6;
    $("coverage").textContent =
      `${first === last ? first : `${first} to ${last}`} · ${manifest.files.length} files · ${mb.toFixed(1)} MB`;

    $("sql").value = EXAMPLES[0][1];
    await refresh();
  } catch (err) {
    console.error(err);
    $("coverage").textContent = `Couldn't load the archive: ${err.message}`;
    $("coverage").classList.add("error");
  }
}

function ok(r) {
  if (!r.ok) throw new Error(`${r.url}: ${r.status} ${r.statusText}`);
  return r;
}

const sqlString = (s) => `'${String(s).replaceAll("'", "''")}'`;

// Splits a script on semicolons that end a line, dropping comment-only chunks.
function splitSQL(text) {
  return text
    .split(/;\s*$/m)
    .map((s) => s.trim())
    .filter((s) => s.replace(/--.*$/gm, "").trim());
}

async function rows(sql) {
  const table = await conn.query(sql);
  return table.toArray().map((r) => r.toJSON());
}

// --- Dashboard --------------------------------------------------------------

function rangeFilter() {
  if (!days) return "true";
  const since = new Date(Date.now() - days * 864e5);
  // The date predicate prunes whole files; the timestamp trims the edge.
  return `date >= DATE '${since.toISOString().slice(0, 10)}' AND received_at >= TIMESTAMPTZ '${since.toISOString()}'`;
}

async function refresh() {
  const where = rangeFilter();
  document.querySelectorAll(".chart").forEach((el) => (el.innerHTML = '<div class="empty">Loading…</div>'));

  const [totals] = await rows(`
    SELECT count(*)::DOUBLE AS rx,
           count(DISTINCT packet_hash)::DOUBLE AS pk,
           count(DISTINCT origin_id)::DOUBLE AS obs,
           coalesce(sum(copies - 1), 0)::DOUBLE AS dup
    FROM packets WHERE ${where}`);
  $("t-rx").textContent = fmt.format(totals.rx);
  $("t-pk").textContent = fmt.format(totals.pk);
  $("t-obs").textContent = fmt.format(totals.obs);
  $("t-dup").textContent = fmt.format(totals.dup);

  const bucket = days && days <= 7 ? "hour" : "day";
  await Promise.all([
    chart("c-time", async () => {
      const data = await rows(`
        SELECT epoch_ms(date_trunc('${bucket}', received_at))::DOUBLE AS t, count(*)::DOUBLE AS n
        FROM packets WHERE ${where} GROUP BY 1 ORDER BY 1`);
      data.forEach((d) => (d.t = new Date(d.t)));
      return timeChart(data, bucket);
    }),
    chart("c-obs", async () => {
      const data = await rows(`
        SELECT coalesce(any_value(origin), left(origin_id, 8)) AS label, count(*)::DOUBLE AS n
        FROM packets WHERE ${where} GROUP BY origin_id ORDER BY n DESC LIMIT 15`);
      return barChart("c-obs", data, "receptions");
    }),
    chart("c-type", async () => {
      const data = await rows(`
        SELECT packet_type AS type, count(DISTINCT packet_hash)::DOUBLE AS n
        FROM packets WHERE ${where} GROUP BY 1 ORDER BY n DESC`);
      data.forEach((d) => (d.label = PACKET_TYPES[d.type] ?? `Type ${d.type}`));
      return barChart("c-type", data, "unique packets");
    }),
    chart("c-reach", async () => {
      const data = await rows(`
        SELECT observers::DOUBLE AS observers, count(*)::DOUBLE AS n FROM (
          SELECT packet_hash, count(DISTINCT origin_id) AS observers
          FROM packets WHERE ${where} GROUP BY 1
        ) GROUP BY 1 ORDER BY 1`);
      return reachChart(data);
    }),
    chart("c-dup", async () => {
      const data = await rows(`
        SELECT coalesce(any_value(origin), left(origin_id, 8)) AS label,
               sum(copies - 1)::DOUBLE AS n, max(copies)::DOUBLE AS worst
        FROM packets WHERE ${where} GROUP BY origin_id HAVING sum(copies - 1) > 0
        ORDER BY n DESC LIMIT 10`);
      if (!data.length) return emptyNode("No observer re-published anything in this range.");
      return barChart("c-dup", data, "extra copies", (d) => `worst burst: ${fmt.format(d.worst)} copies`);
    }),
  ]);
}

async function chart(id, build) {
  const el = $(id);
  try {
    const node = await build();
    el.replaceChildren(node);
  } catch (err) {
    console.error(err);
    el.innerHTML = "";
    const div = document.createElement("div");
    div.className = "error";
    div.textContent = err.message;
    el.append(div);
  }
}

function emptyNode(text) {
  const div = document.createElement("div");
  div.className = "empty";
  div.textContent = text;
  return div;
}

const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

function baseOptions(width) {
  return {
    width,
    style: { background: "transparent", color: css("--text-secondary"), fontSize: "12px" },
  };
}

function widthOf(id) {
  return Math.max(280, $(id).clientWidth || 600);
}

function timeChart(data, bucket) {
  if (!data.length) return emptyNode("Nothing in this range.");
  const series = css("--series-1");
  const when = (t) =>
    bucket === "hour"
      ? t.toLocaleString(undefined, { month: "short", day: "numeric", hour: "numeric" })
      : t.toLocaleDateString(undefined, { month: "short", day: "numeric", year: "numeric" });
  return Plot.plot({
    ...baseOptions(widthOf("c-time")),
    height: 240,
    marginLeft: 48,
    y: { grid: true, label: null, tickFormat: "~s" },
    x: { label: null },
    marks: [
      // One bar per bucket: these are counts, not a continuous measure.
      Plot.rectY(data, {
        x: "t", y: "n", interval: bucket, fill: series,
        insetLeft: 1, insetRight: 1, ry1: 0, rx: 2,
      }),
      Plot.ruleY([0], { stroke: css("--border") }),
      Plot.tip(data, Plot.pointerX({
        x: "t", y: "n", interval: bucket,
        title: (d) => `${when(d.t)}\n${fmt.format(d.n)} receptions`,
      })),
    ],
  });
}

function barChart(id, data, unit, extra) {
  if (!data.length) return emptyNode("Nothing in this range.");
  const labels = data.map((d) => truncate(d.label, 24));
  data.forEach((d, i) => (d.short = labels[i]));
  return Plot.plot({
    ...baseOptions(widthOf(id)),
    // Fixed margins, so a single row still gets a full-height bar.
    height: 28 * data.length + 40,
    marginTop: 8,
    marginBottom: 32,
    marginLeft: 170,
    marginRight: 48,
    x: { grid: true, label: null, tickFormat: "~s" },
    y: { label: null, domain: data.map((d) => d.short) },
    marks: [
      Plot.barX(data, { x: "n", y: "short", fill: css("--series-1"), rx2: 4, insetTop: 4, insetBottom: 4 }),
      Plot.text(data, { x: "n", y: "short", text: (d) => fmt.format(d.n), dx: 6, textAnchor: "start", fill: css("--text-secondary") }),
      Plot.ruleX([0], { stroke: css("--border") }),
      Plot.tip(data, Plot.pointerY({
        x: "n", y: "short",
        title: (d) => `${d.label}\n${fmt.format(d.n)} ${unit}${extra ? "\n" + extra(d) : ""}`,
      })),
    ],
  });
}

function reachChart(data) {
  if (!data.length) return emptyNode("Nothing in this range.");
  return Plot.plot({
    ...baseOptions(widthOf("c-reach")),
    height: 240,
    marginLeft: 48,
    x: { label: null, type: "band", tickSize: 0 },
    y: { grid: true, label: null, tickFormat: "~s" },
    marks: [
      Plot.barY(data, { x: "observers", y: "n", fill: css("--series-1"), ry1: 0, insetLeft: 1, insetRight: 1 }),
      Plot.ruleY([0], { stroke: css("--border") }),
      Plot.tip(data, Plot.pointerX({
        x: "observers", y: "n",
        title: (d) => `Heard by ${d.observers} observer${d.observers === 1 ? "" : "s"}\n${fmt.format(d.n)} unique packets`,
      })),
    ],
  });
}

function truncate(s, n) {
  s = String(s ?? "");
  return s.length > n ? s.slice(0, n - 1) + "…" : s;
}

// --- Query box --------------------------------------------------------------

async function runQuery() {
  const sql = $("sql").value.trim();
  if (!sql || !conn) return;
  const status = $("qstatus");
  status.className = "status";
  status.textContent = "Running…";
  $("run").disabled = true;
  const t0 = performance.now();
  try {
    const statements = splitSQL(sql);
    let table;
    for (const s of statements) table = await conn.query(s);
    const fields = table.schema.fields;
    lastRows = { fields, rows: table.toArray().map((r) => r.toJSON()) };
    renderTable(lastRows);
    status.textContent = `${fmt.format(lastRows.rows.length)} rows in ${((performance.now() - t0) / 1000).toFixed(2)}s`;
    $("csv").disabled = !lastRows.rows.length;
  } catch (err) {
    status.className = "status error";
    status.textContent = err.message;
    $("result").innerHTML = "";
    $("csv").disabled = true;
  } finally {
    $("run").disabled = false;
  }
}

function cell(value, field) {
  if (value === null || value === undefined) return "";
  const type = String(field.type);
  if (type.startsWith("Timestamp") && typeof value === "number") return new Date(value).toISOString().replace("T", " ").replace(".000Z", "Z");
  if (type.startsWith("Date") && typeof value === "number") return new Date(value).toISOString().slice(0, 10);
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "object") return JSON.stringify(value, (_, v) => (typeof v === "bigint" ? v.toString() : v));
  return String(value);
}

function renderTable({ fields, rows }) {
  const limit = 1000;
  const table = document.createElement("table");
  const head = table.createTHead().insertRow();
  for (const f of fields) {
    const th = document.createElement("th");
    th.textContent = f.name;
    head.append(th);
  }
  const body = table.createTBody();
  for (const r of rows.slice(0, limit)) {
    const tr = body.insertRow();
    for (const f of fields) {
      const td = tr.insertCell();
      const v = r[f.name];
      td.textContent = cell(v, f);
      if (typeof v === "number" || typeof v === "bigint") td.className = "num";
    }
  }
  $("result").replaceChildren(table);
  if (rows.length > limit) {
    $("qstatus").textContent += ` (showing ${limit}; the CSV has all)`;
  }
}

function downloadCSV() {
  if (!lastRows) return;
  const esc = (s) => (/[",\n]/.test(s) ? `"${s.replaceAll('"', '""')}"` : s);
  const lines = [lastRows.fields.map((f) => esc(f.name)).join(",")];
  for (const r of lastRows.rows) lines.push(lastRows.fields.map((f) => esc(cell(r[f.name], f))).join(","));
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([lines.join("\n")], { type: "text/csv" }));
  a.download = "meshcore-query.csv";
  a.click();
  URL.revokeObjectURL(a.href);
}

function renderExamples() {
  for (const [name, sql] of EXAMPLES) {
    const b = document.createElement("button");
    b.type = "button";
    b.textContent = name;
    b.addEventListener("click", () => {
      $("sql").value = sql;
      runQuery();
    });
    $("examples").append(b);
  }
}

function cliInstructions() {
  const origin = location.origin;
  return `# Store your credentials once (DuckDB keeps them in ~/.duckdb/stored_secrets)
duckdb -c "CREATE PERSISTENT SECRET meshcore (TYPE http, SCOPE '${origin}/',
  EXTRA_HTTP_HEADERS MAP {'Authorization': 'Basic ' || to_base64(encode('USER:PASSWORD'))})"

# Fetch the setup script (it reads the live file list), then open DuckDB with it
curl -su USER:PASSWORD ${origin}/setup.sql > meshcore.sql
duckdb -init meshcore.sql

# Then, for example:
#   SELECT origin, count(*) FROM packets WHERE date >= current_date - 7 GROUP BY ALL;`;
}

function wireControls() {
  document.querySelectorAll(".range button").forEach((b) => {
    b.addEventListener("click", () => {
      document.querySelectorAll(".range button").forEach((o) => o.setAttribute("aria-pressed", String(o === b)));
      days = Number(b.dataset.days);
      if (conn) refresh();
    });
  });
  $("run").addEventListener("click", runQuery);
  $("csv").addEventListener("click", downloadCSV);
  $("sql").addEventListener("keydown", (e) => {
    if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
      e.preventDefault();
      runQuery();
    }
  });
  let resize;
  window.addEventListener("resize", () => {
    clearTimeout(resize);
    resize = setTimeout(() => conn && refresh(), 250);
  });
}

start();
