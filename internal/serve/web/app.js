// The page's shell: one DuckDB-Wasm instance shared by every page, and a hash
// router (#/dashboard, #/channels/<name>, #/query, #/duckdb) that shows one
// page at a time, so switching pages never reloads the archive.

import { $, allRegions, defaultRegions, range, ready, regionPlace, runsOnServer, setRegions } from "./db.js";
import * as dashboard from "./dashboard.js";
import * as channels from "./channels.js";
import * as query from "./query.js";

const duckdb = {
  init() {
    const origin = location.origin;
    $("cli").textContent = `# Store your credentials once (DuckDB keeps them in ~/.duckdb/stored_secrets)
duckdb -c "CREATE PERSISTENT SECRET meshcore (TYPE http, SCOPE '${origin}/',
  EXTRA_HTTP_HEADERS MAP {'Authorization': 'Basic ' || to_base64(encode('USER:PASSWORD'))})"

# Fetch the setup script (it reads the live file list), then open DuckDB with it
curl -su USER:PASSWORD ${origin}/setup.sql > meshcore.sql
duckdb -init meshcore.sql

# Then, for example:
#   SELECT origin, count(*) FROM packets WHERE date >= current_date - 7 GROUP BY ALL;`;
  },
  show() {},
};

const PAGES = {
  dashboard: { module: dashboard, title: "Dashboard", ranged: true, data: true },
  channels: { module: channels, title: "Channels", ranged: true, data: true },
  query: { module: query, title: "Query", data: true },
  duckdb: { module: duckdb, title: "DuckDB" },
};

let loaded = false;

// The page name and its parameter: everything after the second slash, so a
// channel name may contain slashes.
function route() {
  const m = location.hash.match(/^#\/([^/]*)\/?(.*)$/);
  const name = m && PAGES[m[1]] ? m[1] : "dashboard";
  const param = m?.[2] ? decodeURIComponent(m[2]) : undefined;
  return { name, params: param === undefined ? [] : [param] };
}

function render() {
  const { name, params } = route();
  const page = PAGES[name];
  document.querySelectorAll("main > [data-page]").forEach((el) => (el.hidden = el.dataset.page !== name));
  document.querySelectorAll("nav a").forEach((a) => {
    if (a.dataset.nav === name) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
  $("filters").hidden = !page.ranged;
  document.title = `${page.title} · MeshCore Archive`;
  if (loaded || !page.data) page.module.show(params);
}

function start() {
  for (const p of Object.values(PAGES)) p.module.init();

  document.querySelectorAll("#range button").forEach((b) => {
    b.addEventListener("click", () => {
      document.querySelectorAll("#range button").forEach((o) => o.setAttribute("aria-pressed", String(o === b)));
      range.days = Number(b.dataset.days);
      render();
    });
  });
  window.addEventListener("hashchange", render);
  let resize;
  window.addEventListener("resize", () => {
    clearTimeout(resize);
    resize = setTimeout(() => route().name === "dashboard" && render(), 250);
  });
  render();

  ready.then(
    (manifest) => {
      if (!manifest.files.length) {
        $("coverage").textContent = "No data compacted yet. The first hour appears about 15 minutes after it ends.";
        return;
      }
      const first = manifest.files[0].date;
      const last = manifest.files[manifest.files.length - 1].date;
      const total = manifest.files.reduce((n, f) => n + f.bytes, 0);
      $("coverage").textContent =
        `${first === last ? first : `${first} to ${last}`} · ${manifest.files.length} files · ${mb(total)}`;
      renderRegions();
      loaded = true;
      render();
    },
    (err) => {
      console.error(err);
      $("coverage").textContent = `Couldn't load the archive: ${err.message}`;
      $("coverage").classList.add("error");
    },
  );
}

// --- Region picker ----------------------------------------------------------

// A data size: KB below a megabyte, so small regions don't all read "0.0 MB".
const mb = (bytes) =>
  bytes < 1e3 ? "<1 KB"
  : bytes < 1e6 ? `${Math.round(bytes / 1e3)} KB`
  : `${(bytes / 1e6).toFixed(bytes < 1e7 ? 1 : 0)} MB`;
let regionTimer;

function renderRegions() {
  const regions = allRegions();
  const picked = new Set(range.regions);
  const list = $("regions-list");
  list.replaceChildren();
  // Picked regions first. Only when the list is built, so it doesn't reorder
  // under the pointer while picking.
  const ordered = [...regions.filter((r) => picked.has(r.name)), ...regions.filter((r) => !picked.has(r.name))];
  for (const r of ordered) {
    const li = document.createElement("li");
    const label = document.createElement("label");
    const box = document.createElement("input");
    box.type = "checkbox";
    box.value = r.name;
    box.checked = picked.has(r.name);
    box.addEventListener("change", () => {
      // Never leave nothing selected: the views need at least one file.
      if (!list.querySelector("input:checked")) box.checked = true;
      clearTimeout(regionTimer);
      regionTimer = setTimeout(() => applyRegions([...list.querySelectorAll("input:checked")].map((b) => b.value)), 350);
    });
    const name = document.createElement("span");
    name.className = "code";
    name.textContent = r.name;
    const place = regionPlace(r.name);
    const where = document.createElement("span");
    where.className = "place";
    where.textContent = place ? [place.city, place.subdivision || place.country].filter(Boolean).join(", ") : "";
    const size = document.createElement("span");
    size.className = "size";
    size.textContent = mb(r.bytes);
    label.append(box, name, where, size);
    if (place) label.title = [place.airport, place.subdivision, place.country].filter(Boolean).join(", ");
    li.dataset.search = searchable([r.name, place?.city, place?.airport, place?.subdivision, place?.country, place?.countryCode]);
    li.append(label);
    list.append(li);
  }
  syncRegions();
}

// Updates the checkboxes and the summary to the current pick, without
// rebuilding the list (which would lose its scroll position).
function syncRegions() {
  const regions = allRegions();
  const picked = new Set(range.regions);
  $("regions-list").querySelectorAll("input").forEach((b) => (b.checked = picked.has(b.value)));
  const bytes = regions.filter((r) => picked.has(r.name)).reduce((n, r) => n + r.bytes, 0);
  const names = range.regions;
  // The size is what the browser downloads; with queries on the server it
  // downloads none of it.
  const size = runsOnServer() ? "" : ` · ${mb(bytes)}`;
  $("regions-label").title = names.map((n) => [n, regionPlace(n)?.city].filter(Boolean).join(" ")).join(", ");
  $("regions-label").textContent =
    (names.length === regions.length ? "All regions"
    : names.length <= 3 ? names.join(", ")
    : `${names.length} regions`) + size;
}

async function applyRegions(regions) {
  try {
    await setRegions(regions);
  } catch (err) {
    console.error(err);
    return;
  }
  syncRegions();
  render();
}

$("regions-defaults").addEventListener("click", () => applyRegions(defaultRegions()));
// Lowercase without accents, so "montreal" finds Montréal.
const searchable = (parts) =>
  parts.filter(Boolean).join(" ").normalize("NFD").replace(/\p{Diacritic}/gu, "").toLowerCase();

$("regions-filter").addEventListener("input", (e) => {
  const words = searchable([e.target.value]).split(/\s+/).filter(Boolean);
  $("regions-list").querySelectorAll("li").forEach((li) => {
    li.hidden = !words.every((w) => li.dataset.search.includes(w));
  });
});
$("regions-all").addEventListener("click", () => applyRegions(allRegions().map((r) => r.name)));
// Close the picker on a click outside it or Escape.
document.addEventListener("click", (e) => {
  if (!$("regions").contains(e.target)) $("regions").open = false;
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape") $("regions").open = false;
});

start();
