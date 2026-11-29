// The page's shell: one DuckDB-Wasm instance shared by every page, and a hash
// router (#/dashboard, #/channels/<name>, #/query, #/duckdb) that shows one
// page at a time, so switching pages never reloads the archive.

import { $, range, ready } from "./db.js";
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
  $("range").hidden = !page.ranged;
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
      const mb = manifest.files.reduce((n, f) => n + f.bytes, 0) / 1e6;
      $("coverage").textContent =
        `${first === last ? first : `${first} to ${last}`} · ${manifest.files.length} files · ${mb.toFixed(1)} MB`;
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

start();
