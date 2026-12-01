// Query: a SQL box over the views, with examples and CSV download.

import { $, fmt, queryAll, runsOnServer, splitSQL } from "./db.js";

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

let lastRows = null;

export function init() {
  renderExamples();
  $("sql").value = EXAMPLES[0][1];
  $("run").addEventListener("click", runQuery);
  $("csv").addEventListener("click", downloadCSV);
  $("sql").addEventListener("keydown", (e) => {
    if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
      e.preventDefault();
      runQuery();
    }
  });
}

export function show() {
  $("qwhere").textContent = runsOnServer()
    ? "Queries run on the server, over the archive's views"
    : "DuckDB runs in your browser over the archive's Parquet files";
  if (!schemaLoaded) loadSchema();
}

// --- Schema panel -----------------------------------------------------------

// The views worth reaching for first; any others follow alphabetically.
const VIEW_ORDER = ["packets", "packet_summary", "nodes", "observers", "status", "channels", "messages"];
let schemaLoaded = false;

async function loadSchema() {
  schemaLoaded = true;
  const el = $("schema");
  try {
    const table = await queryAll(`
      SELECT table_name, column_name, data_type
      FROM information_schema.columns
      WHERE table_schema = 'main'
      ORDER BY table_name, ordinal_position`);
    const views = new Map();
    for (const r of table.toArray().map((r) => r.toJSON())) {
      if (!views.has(r.table_name)) views.set(r.table_name, []);
      views.get(r.table_name).push(r);
    }
    const rank = (name) => (VIEW_ORDER.includes(name) ? VIEW_ORDER.indexOf(name) : VIEW_ORDER.length);
    const names = [...views.keys()].sort((a, b) => rank(a) - rank(b) || a.localeCompare(b));
    el.replaceChildren(...names.map((name) => viewNode(name, views.get(name))));
  } catch (err) {
    schemaLoaded = false; // try again next visit
    const p = document.createElement("p");
    p.className = "note error";
    p.textContent = `Couldn't load the schema: ${err.message}`;
    el.replaceChildren(p);
  }
}

function viewNode(name, columns) {
  const details = document.createElement("details");
  details.open = name === "packets";
  const summary = document.createElement("summary");
  const count = document.createElement("span");
  count.className = "type";
  count.textContent = `${columns.length} columns`;
  summary.append(nameButton(name), count);
  const ul = document.createElement("ul");
  for (const c of columns) {
    const li = document.createElement("li");
    const type = document.createElement("span");
    type.className = "type";
    type.textContent = c.data_type;
    type.title = c.data_type;
    li.append(nameButton(c.column_name), type);
    ul.append(li);
  }
  details.append(summary, ul);
  return details;
}

function nameButton(name) {
  const b = document.createElement("button");
  b.type = "button";
  b.className = "name";
  b.textContent = name;
  b.title = `Insert ${name}`;
  b.addEventListener("click", (e) => {
    e.preventDefault(); // inside a summary, don't also open or close it
    insertAtCursor(/^[a-z_][a-z0-9_]*$/.test(name) ? name : `"${name.replaceAll('"', '""')}"`);
  });
  return b;
}

function insertAtCursor(text) {
  const area = $("sql");
  const { selectionStart: start, selectionEnd: end, value } = area;
  // Keep words apart: add a space if the text would run into the one before.
  const pad = start > 0 && /[\w"]/.test(value[start - 1]) ? " " : "";
  area.setRangeText(pad + text, start, end, "end");
  area.focus();
}

async function runQuery() {
  const sql = $("sql").value.trim();
  if (!sql) return;
  const status = $("qstatus");
  status.className = "status";
  status.textContent = "Running…";
  $("run").disabled = true;
  const t0 = performance.now();
  try {
    const statements = splitSQL(sql);
    let table;
    for (const s of statements) table = await queryAll(s);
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

