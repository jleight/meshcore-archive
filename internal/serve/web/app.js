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
    await Promise.all([refresh(), refreshMessages()]);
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

// --- Channel messages -------------------------------------------------------
//
// A group text packet's payload is the channel hash (1 byte), a MAC (2), then
// AES-128-ECB ciphertext. The MAC is the first two bytes of HMAC-SHA256 over
// the ciphertext, keyed with the channel secret zero-padded to 32 bytes. The
// plaintext is the sender's timestamp (uint32 LE), a flags byte, then
// "sender: text", zero-padded to the block size.
//
// Keys come from the channels view (Public and hashtag keys always, private
// ones when the server publishes them) and from keys the viewer adds, which
// live in this browser's localStorage and are never sent anywhere.

const PUBLIC_CHANNEL_KEY = "8b3387e9c5cdea6ac9e5edbaa115cd72";
const KEY_STORE = "meshcore-channel-keys";
const MESSAGE_LIMIT = 500;
const subtle = globalThis.crypto?.subtle;
const utf8 = new TextDecoder("utf-8", { fatal: true });
let channels = null; // Map of channel hash to the channels that have it
let messagesRun = 0;

const fromHex = (h) => Uint8Array.from(h.match(/../g) ?? [], (x) => parseInt(x, 16));
const toHex = (b) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("").toUpperCase();

function savedKeys() {
  try {
    const list = JSON.parse(localStorage.getItem(KEY_STORE));
    return Array.isArray(list) ? list : [];
  } catch {
    return [];
  }
}

function saveKeys(list) {
  try {
    localStorage.setItem(KEY_STORE, JSON.stringify(list));
    return true;
  } catch {
    return false;
  }
}

async function sha256(bytes) {
  return new Uint8Array(await subtle.digest("SHA-256", bytes));
}

// A hashtag channel's secret is the first 16 bytes of sha256(name).
async function hashtagSecret(name) {
  return (await sha256(new TextEncoder().encode(name))).slice(0, 16);
}

async function makeChannel(name, secret, source) {
  const padded = new Uint8Array(32);
  padded.set(secret);
  return {
    name,
    source,
    hash: toHex((await sha256(secret)).slice(0, 1)),
    aes: await subtle.importKey("raw", secret.slice(0, 16), "AES-CBC", false, ["encrypt", "decrypt"]),
    hmac: await subtle.importKey("raw", padded, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]),
  };
}

async function loadChannels() {
  const list = [];
  const listed = await rows(`
    SELECT unnest(names) AS name, unnest(keys) AS key FROM channels ORDER BY name`);
  for (const { name, key } of listed) {
    if (key) list.push(await makeChannel(name, fromHex(key), "server"));
  }
  if (!list.some((c) => c.hash === "11")) {
    list.unshift(await makeChannel("Public", fromHex(PUBLIC_CHANNEL_KEY), "built in"));
  }
  for (const k of savedKeys()) {
    try {
      list.push(await makeChannel(k.name, k.key ? fromHex(k.key) : await hashtagSecret(k.name), "browser"));
    } catch (err) {
      console.warn(`Skipping saved key ${k.name}:`, err);
    }
  }
  channels = new Map();
  for (const c of list) {
    const same = channels.get(c.hash) ?? [];
    if (!same.some((o) => o.name === c.name)) same.push(c);
    channels.set(c.hash, same);
  }
  renderKeys(list);
}

// WebCrypto has no ECB mode. Each block is decrypted as one-block CBC with a
// zero IV, followed by a block crafted so the PKCS#7 padding check passes:
// CBC-encrypting a full padding block with the ciphertext block as IV.
async function ecbDecrypt(key, ct) {
  const out = new Uint8Array(ct.length);
  const pad = new Uint8Array(16).fill(16);
  const zero = new Uint8Array(16);
  for (let i = 0; i < ct.length; i += 16) {
    const block = ct.slice(i, i + 16);
    const tail = new Uint8Array(await subtle.encrypt({ name: "AES-CBC", iv: block }, key, pad)).slice(0, 16);
    const both = new Uint8Array(32);
    both.set(block);
    both.set(tail, 16);
    out.set(new Uint8Array(await subtle.decrypt({ name: "AES-CBC", iv: zero }, key, both)), i);
  }
  return out;
}

// Returns the decrypted message, or null if this channel's key doesn't fit.
async function decrypt(channel, payload) {
  const mac = payload.subarray(1, 3);
  const ct = payload.subarray(3);
  if (!ct.length || ct.length % 16) return null;
  const sig = new Uint8Array(await subtle.sign("HMAC", channel.hmac, ct));
  if (sig[0] !== mac[0] || sig[1] !== mac[1]) return null;

  const pt = await ecbDecrypt(channel.aes, ct);
  const end = pt.indexOf(0, 5);
  let text;
  try {
    text = utf8.decode(pt.subarray(5, end < 0 ? pt.length : end));
  } catch {
    return null; // a two-byte MAC matches by chance 1 time in 65,536
  }
  const sep = text.indexOf(": ");
  return {
    sentAt: pt[0] + pt[1] * 2 ** 8 + pt[2] * 2 ** 16 + pt[3] * 2 ** 24, // seconds
    sender: sep < 0 ? "" : text.slice(0, sep),
    text: sep < 0 ? text : text.slice(sep + 2),
  };
}

async function refreshMessages() {
  const run = ++messagesRun;
  const status = $("m-status");
  status.className = "status";
  if (!subtle) {
    status.textContent = "Decrypting needs a secure page (HTTPS).";
    return;
  }
  status.textContent = "Loading…";
  try {
    if (!channels) await loadChannels();
    const data = await rows(`
      SELECT channel_hash, payload_hex,
             epoch_ms(min(received_at))::DOUBLE AS heard,
             count(DISTINCT origin_id)::DOUBLE AS observers
      FROM packets
      WHERE ${rangeFilter()} AND packet_type = 5 AND valid
      GROUP BY packet_hash, channel_hash, payload_hex
      ORDER BY heard DESC
      LIMIT ${MESSAGE_LIMIT + 1}`);
    const more = data.length > MESSAGE_LIMIT;
    const shown = data.slice(0, MESSAGE_LIMIT);

    const decrypted = [];
    const unknown = new Map();
    for (const d of shown) {
      const payload = fromHex(d.payload_hex);
      let found = null;
      for (const c of channels.get(d.channel_hash) ?? []) {
        const m = await decrypt(c, payload);
        if (m) {
          found = { ...m, channel: c.name, heard: new Date(d.heard), observers: d.observers };
          break;
        }
      }
      if (found) decrypted.push(found);
      else unknown.set(d.channel_hash, (unknown.get(d.channel_hash) ?? 0) + 1);
    }
    if (run !== messagesRun) return; // the range changed while decrypting

    renderMessages(decrypted);
    let summary = `${fmt.format(decrypted.length)} of ${fmt.format(shown.length)} ${more ? "newest " : ""}messages decrypted`;
    if (unknown.size) {
      const rest = [...unknown].sort((a, b) => b[1] - a[1]).map(([h, n]) => `${h} (${fmt.format(n)})`);
      summary += `. No key for channel hashes ${rest.join(", ")}.`;
    }
    status.textContent = summary;
  } catch (err) {
    if (run !== messagesRun) return;
    console.error(err);
    status.className = "status error";
    status.textContent = err.message;
  }
}

function renderMessages(list) {
  if (!list.length) {
    $("m-result").replaceChildren();
    return;
  }
  const when = (t) => t.toLocaleString(undefined, { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
  const table = document.createElement("table");
  const head = table.createTHead().insertRow();
  for (const name of ["Heard", "Channel", "Sender", "Message", "Observers"]) {
    const th = document.createElement("th");
    th.textContent = name;
    head.append(th);
  }
  const body = table.createTBody();
  for (const m of list) {
    const tr = body.insertRow();
    const add = (text, cls) => {
      const td = tr.insertCell();
      td.textContent = text; // message text is untrusted: never innerHTML
      if (cls) td.className = cls;
      return td;
    };
    add(when(m.heard)).title = `Sender's clock: ${new Date(m.sentAt * 1000).toLocaleString()}`;
    add(m.channel, "who");
    add(m.sender, "who");
    add(m.text, "text");
    add(fmt.format(m.observers), "num");
  }
  $("m-result").replaceChildren(table);
}

function renderKeys(list) {
  const auto = list.filter((c) => c.source !== "browser").map((c) => c.name);
  $("m-auto").textContent = `Automatic: ${auto.join(", ")}.`;
  const hashes = new Map(list.filter((c) => c.source === "browser").map((c) => [c.name, c.hash]));
  const ul = $("m-keys");
  ul.replaceChildren();
  savedKeys().forEach((k, i) => {
    const li = document.createElement("li");
    const name = document.createElement("span");
    name.textContent = k.name;
    const hash = document.createElement("code");
    hash.textContent = hashes.has(k.name) ? `hash ${hashes.get(k.name)}` : "invalid key";
    const remove = document.createElement("button");
    remove.type = "button";
    remove.textContent = "Remove";
    remove.addEventListener("click", () => {
      const keys = savedKeys();
      keys.splice(i, 1);
      saveKeys(keys);
      channels = null;
      refreshMessages();
    });
    li.append(name, hash, remove);
    ul.append(li);
  });
}

async function addKey(e) {
  e.preventDefault();
  const status = $("m-key-status");
  status.className = "status";
  const name = $("m-name").value.trim();
  const key = $("m-key").value.trim().replace(/\s+/g, "").toLowerCase();
  let error = "";
  if (!name) error = "Give the channel a name.";
  else if (!key && !name.startsWith("#")) error = "Only hashtag channels (#name) work without a key.";
  else if (key && !/^([0-9a-f]{32}|[0-9a-f]{64})$/.test(key)) error = "The key must be 32 or 64 hex digits.";
  if (error) {
    status.className = "status error";
    status.textContent = error;
    return;
  }
  const keys = savedKeys().filter((k) => k.name !== name);
  keys.push({ name, key });
  if (!saveKeys(keys)) {
    status.className = "status error";
    status.textContent = "This browser won't store keys (private window?).";
    return;
  }
  $("m-name").value = "";
  $("m-key").value = "";
  status.textContent = `Added ${name}.`;
  channels = null;
  if (conn) refreshMessages();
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
      if (conn) {
        refresh();
        refreshMessages();
      }
    });
  });
  $("run").addEventListener("click", runQuery);
  $("m-add").addEventListener("submit", addKey);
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
