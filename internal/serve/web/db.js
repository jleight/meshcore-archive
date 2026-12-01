// DuckDB-Wasm over the archive, shared by every page, plus small helpers.

import * as duckdb from "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/+esm";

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

let conn;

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

  const [manifest, views] = await Promise.all([
    fetch(url("v1/manifest.json"), { cache: "no-store" }).then(ok).then((r) => r.json()),
    fetch(url("views.sql"), { cache: "no-store" }).then(ok).then((r) => r.text()),
  ]);
  if (!manifest.files.length) return manifest;

  const urls = manifest.files.map((f) => url("v1/" + f.path));
  await conn.query(`SET VARIABLE meshcore_files = [${urls.map(sqlString).join(", ")}]`);
  for (const stmt of splitSQL(views)) await conn.query(stmt);
  return manifest;
}

function ok(r) {
  if (!r.ok) throw new Error(`${r.url}: ${r.status} ${r.statusText}`);
  return r;
}

// Runs one statement and returns the Arrow table.
export async function query(sql) {
  await ready;
  return conn.query(sql);
}

// Runs one statement and returns its rows as plain objects.
export async function rows(sql) {
  return (await query(sql)).toArray().map((r) => r.toJSON());
}

// The time range the dashboard and channels pages show. 0 means everything.
export const range = { days: 7 };

export function rangeFilter() {
  if (!range.days) return "true";
  const since = new Date(Date.now() - range.days * 864e5);
  // The date predicate prunes whole files; the timestamp trims the edge.
  return `date >= DATE '${since.toISOString().slice(0, 10)}' AND received_at >= TIMESTAMPTZ '${since.toISOString()}'`;
}
