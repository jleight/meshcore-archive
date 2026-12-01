// DuckDB-Wasm over the archive, shared by every page, plus small helpers.
//
// Queries run in one of two places:
//
//   * On the server, over Quack, when it offers it (/quack.json): DuckDB-Wasm
//     sends each query to the server's DuckDB with quack_query() and gets back
//     only the results. The dashboard and channels pages scope `packets` to
//     the selected regions with a CTE, and the server reads only those
//     regions' files.
//   * Otherwise in the browser, reading the Parquet over HTTP, as below.
//
// In the browser, the views are defined twice. In the main schema they read every file, for
// the Query page. In the dash schema they read only the selected regions'
// files, for the dashboard and channels pages, so those fetch nothing from
// regions nobody is looking at. Each set has its own connection. A view reads
// its file-list variable on every query, so changing regions only resets the
// variable.
//
// Defining a view makes DuckDB check every file it reads (a HEAD request
// each), so the every-region views are only defined the first time the Query
// page needs them: the dashboard never waits on files it won't read.

// A development build of duckdb-wasm's main branch, which embeds DuckDB 2.0.1:
// the last stable release, 1.32.0, embeds 1.4.3, and 1.33.0 was tagged but
// never published. Pinned exactly; move to a stable release once one ships.
import * as duckdb from "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.33.1-dev127.0/+esm";

export const $ = (id) => document.getElementById(id);
export const fmt = new Intl.NumberFormat();
export const sqlString = (s) => `'${String(s).replaceAll("'", "''")}'`;

// Every request is built on origin and path rather than href, which can carry
// user:pass@ (a link with credentials in it) and makes fetch refuse. Same-origin
// requests still get the browser's cached basic-auth credentials.
const BASE = location.origin + location.pathname;
export const url = (path) => new URL(path, BASE).href;

// Splits a script on semicolons that end a line, dropping comment-only chunks.
export function splitSQL(text) {
  return text
    .split(/;\s*$/m)
    .map((s) => s.trim())
    .filter((s) => s.replace(/--.*$/gm, "").trim());
}

let conn; // main schema: every region
let dashConn; // dash schema: the selected regions
let manifest;
let viewsSQL;
let allReady = null; // defines the every-region views, once
let quack = null; // { uri, disableSSL } when queries run on the server

// Resolves to the manifest once the views are defined. With no files yet,
// there are no views either, and manifest.files is empty.
export const ready = connect();

async function connect() {
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  const workerUrl = URL.createObjectURL(
    new Blob([`importScripts("${bundle.mainWorker}");`], { type: "text/javascript" }),
  );
  const db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(duckdb.LogLevel.WARNING), new Worker(workerUrl));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  URL.revokeObjectURL(workerUrl);
  // Read Parquet with range requests, fetching only the columns and row
  // groups a query needs. Left to its defaults, DuckDB-Wasm downloads every
  // file whole. The server always answers range requests.
  await db.open({
    filesystem: { reliableHeadRequests: true, allowFullHTTPReads: false, forceFullHTTPReads: false },
  });
  conn = await db.connect();

  let views;
  [manifest, views] = await Promise.all([
    fetch(url("v1/manifest.json"), { cache: "no-store" }).then(ok).then((r) => r.json()),
    fetch(url("views.sql"), { cache: "no-store" }).then(ok).then((r) => r.text()),
  ]);
  if (!manifest.files.length) return manifest;

  if (await connectQuack()) {
    range.regions = initialRegions();
    return manifest;
  }

  viewsSQL = views;

  // Register every file by its path in the archive. DuckDB-Wasm then knows
  // the files exist, rather than checking each URL with a HEAD request every
  // time a view over it is defined or queried. The paths keep date= and
  // region=, so hive partitioning still reads both from them.
  await Promise.all(
    manifest.files.map((f) => db.registerFileURL(f.path, url("v1/" + f.path), duckdb.DuckDBDataProtocol.HTTP, false)),
  );
  // Keep Parquet footers between queries instead of re-reading them.
  await conn.query("SET parquet_metadata_cache = true");

  dashConn = await db.connect();
  await dashConn.query("CREATE SCHEMA IF NOT EXISTS dash");
  await dashConn.query("USE dash");
  await setRegions(initialRegions());
  const dashViews = views.replaceAll("getvariable('meshcore_files')", "getvariable('meshcore_dash_files')");
  for (const stmt of splitSQL(dashViews)) await dashConn.query(stmt);
  return manifest;
}

// Switches to running queries on the server, if it offers Quack and the
// extension loads. Returns false to fall back to reading Parquet here.
async function connectQuack() {
  let config;
  try {
    const res = await fetch(url("quack.json"), { cache: "no-store" });
    if (!res.ok) return false;
    config = await res.json();
  } catch {
    return false;
  }
  try {
    await conn.query("INSTALL quack");
    await conn.query("LOAD quack");
    // Quack addresses are host:port only; clients POST to /quack there, which
    // this server proxies. It picks plain HTTP for localhost by itself.
    const port = location.port || (location.protocol === "https:" ? "443" : "80");
    const uri = `quack:${location.hostname}:${port}`;
    await conn.query(`CREATE SECRET meshcore_quack (TYPE quack, TOKEN ${sqlString(config.token)}, SCOPE ${sqlString(uri)})`);
    quack = { uri, disableSSL: location.protocol === "http:" };
    await remote("SELECT 1"); // fail now, not on the first chart
    return true;
  } catch (err) {
    console.warn("Quack unavailable, reading Parquet in the browser instead:", err);
    quack = null;
    return false;
  }
}

// Runs sql on the server and returns the Arrow table.
function remote(sql) {
  // Dollar quoting passes the query through untouched, unless it contains
  // the tag itself.
  const tag = "$meshcore$";
  const quoted = sql.includes(tag) ? sqlString(sql) : tag + sql + tag;
  const ssl = quack.disableSSL ? ", disable_ssl = true" : "";
  return conn.query(`SELECT * FROM quack_query(${sqlString(quack.uri)}, ${quoted}${ssl})`).catch((err) => {
    // The error quotes the wrapper query, not the viewer's; say what happened.
    if (/Authorization failed/.test(err.message)) {
      throw new Error(
        "The server only runs read-only queries: SELECT, FROM, WITH, DESCRIBE and the like, " +
          "without words such as CREATE, COPY or SET anywhere in them (even inside a string).",
      );
    }
    throw new Error(err.message.replace(/\n+LINE 1: SELECT \* FROM quack_query[\s\S]*$/, ""));
  });
}

// Narrows `packets` to the selected regions for one query, by putting a CTE of
// the same name in front of it. The region filter is on the region= path, so
// the server skips the other regions' files.
function scoped(sql) {
  const regions = range.regions.map(sqlString).join(", ");
  const cte = `packets AS (SELECT * FROM memory.main.packets WHERE region IN (${regions}))`;
  return /^\s*with\b/i.test(sql) ? sql.replace(/^\s*with\b/i, `WITH ${cte},`) : `WITH ${cte}\n${sql}`;
}

function ok(r) {
  if (!r.ok) throw new Error(`${r.url}: ${r.status} ${r.statusText}`);
  return r;
}

// Runs one statement over the selected regions and returns the Arrow table.
export async function query(sql) {
  await ready;
  return quack ? remote(scoped(sql)) : dashConn.query(sql);
}

// Runs one statement over the selected regions and returns its rows as plain
// objects.
export async function rows(sql) {
  return (await query(sql)).toArray().map((r) => r.toJSON());
}

// Whether queries run on the server (Quack) rather than in the browser.
export function runsOnServer() {
  return quack !== null;
}

// Runs one statement over every region.
export async function queryAll(sql) {
  await ready;
  if (quack) return remote(sql);
  allReady ??= defineAllViews().catch((err) => {
    allReady = null; // try again next time
    throw err;
  });
  await allReady;
  return conn.query(sql);
}

async function defineAllViews() {
  const paths = manifest.files.map((f) => f.path);
  await conn.query(`SET VARIABLE meshcore_files = [${paths.map(sqlString).join(", ")}]`);
  for (const stmt of splitSQL(viewsSQL)) await conn.query(stmt);
}

// --- Regions ----------------------------------------------------------------

const REGION_STORE = "meshcore-regions";

// Every region with data, biggest first, with its total size.
export function allRegions() {
  const bytes = new Map();
  for (const f of manifest?.files ?? []) bytes.set(f.region, (bytes.get(f.region) ?? 0) + f.bytes);
  return [...bytes].sort((a, b) => b[1] - a[1]).map(([name, size]) => ({ name, bytes: size }));
}

// What a region code stands for, if the server knows: { city, airport,
// subdivision, country, countryCode }.
export function regionPlace(code) {
  return manifest?.regions?.[code];
}

// The server's default regions that have data, or every region if none do.
export function defaultRegions() {
  const have = new Set(allRegions().map((r) => r.name));
  const defaults = (manifest?.defaultRegions ?? []).filter((r) => have.has(r));
  return defaults.length ? defaults : [...have];
}

// This viewer's last pick, if any of it still has data, else the defaults.
function initialRegions() {
  try {
    const saved = JSON.parse(localStorage.getItem(REGION_STORE));
    const have = new Set(allRegions().map((r) => r.name));
    const picked = Array.isArray(saved) ? saved.filter((r) => have.has(r)) : [];
    if (picked.length) return picked;
  } catch {
    // no storage, or nothing saved
  }
  return defaultRegions();
}

// Points the dash views at the given regions' files and remembers the pick.
export async function setRegions(regions) {
  const keep = new Set(regions);
  const paths = manifest.files.filter((f) => keep.has(f.region)).map((f) => f.path);
  if (!paths.length) throw new Error("Pick at least one region.");
  if (!quack) await dashConn.query(`SET VARIABLE meshcore_dash_files = [${paths.map(sqlString).join(", ")}]`);
  range.regions = [...keep].sort();
  try {
    localStorage.setItem(REGION_STORE, JSON.stringify(range.regions));
  } catch {
    // the pick just won't survive a reload
  }
}

// What the dashboard and channels pages show: the last `days` days (0 means
// everything) from `regions`. key() changes whenever either does.
export const range = {
  days: 7,
  regions: [],
  key() {
    return `${this.days}|${this.regions.join(",")}`;
  },
};

export function rangeFilter() {
  if (!range.days) return "true";
  const since = new Date(Date.now() - range.days * 864e5);
  // The date predicate prunes whole files; the timestamp trims the edge.
  return `date >= DATE '${since.toISOString().slice(0, 10)}' AND received_at >= TIMESTAMPTZ '${since.toISOString()}'`;
}
