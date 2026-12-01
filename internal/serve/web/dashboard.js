// Dashboard: totals and charts over the selected time range.

import * as Plot from "https://cdn.jsdelivr.net/npm/@observablehq/plot@0.6.19/+esm";
import { $, fmt, rangeFilter, range, rows } from "./db.js";

// MeshCore payload types (the packet header's type nibble).
const PACKET_TYPES = {
  0: "Request", 1: "Response", 2: "Direct message", 3: "Ack", 4: "Advert",
  5: "Group text", 6: "Group data", 7: "Anon request", 8: "Path", 9: "Trace",
  10: "Multipart", 11: "Control", 15: "Raw custom",
};

// Compact counts (1.2M, 92.7K) for tiles, axes and bar labels; tooltips and
// titles keep the exact number.
const compact = new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 });
const RANGE_LABELS = { 1: "24h", 7: "7d", 30: "30d" };
const rangeLabel = () => (range.days ? RANGE_LABELS[range.days] ?? `${range.days}d` : "all time");

// The totals tiles: value element, sparkline element, series column, unit.
const TILES = [
  { value: "t-rx", spark: "s-rx", key: "rx", unit: "receptions" },
  { value: "t-pk", spark: "s-pk", key: "pk", unit: "unique packets" },
  { value: "t-obs", spark: "s-obs", key: "obs", unit: "observers" },
  { value: "t-dup", spark: "s-dup", key: "dup", unit: "duplicates" },
];

let shown = ""; // the range and width last drawn, to skip redrawing on revisit

export function init() {}

// Draws the page unless it already shows this range at this width.
export function show() {
  const key = `${range.key()}/${$("c-time").clientWidth}`;
  if (key === shown) return;
  shown = key;
  return refresh();
}

async function refresh() {
  const where = rangeFilter();
  const bucket = range.days && range.days <= 7 ? "hour" : "day";
  document.querySelectorAll("[data-page=dashboard] .range-tag").forEach((el) => (el.textContent = rangeLabel()));
  document.querySelectorAll("[data-page=dashboard] .chart, [data-page=dashboard] .spark")
    .forEach((el) => (el.innerHTML = el.classList.contains("chart") ? '<div class="empty">Loading…</div>' : ""));

  // Totals over the whole range (distinct counts don't add up across
  // buckets), and the same measures per bucket for the sparklines and the
  // main chart.
  const totalsQuery = rows(`
    SELECT count(*)::DOUBLE AS rx,
           count(DISTINCT packet_hash)::DOUBLE AS pk,
           count(DISTINCT origin_id)::DOUBLE AS obs,
           coalesce(sum(copies - 1), 0)::DOUBLE AS dup
    FROM packets WHERE ${where}`);
  const seriesQuery = rows(`
    SELECT epoch_ms(date_trunc('${bucket}', received_at))::DOUBLE AS t,
           count(*)::DOUBLE AS rx,
           count(DISTINCT packet_hash)::DOUBLE AS pk,
           count(DISTINCT origin_id)::DOUBLE AS obs,
           coalesce(sum(copies - 1), 0)::DOUBLE AS dup
    FROM packets WHERE ${where} GROUP BY 1 ORDER BY 1`);

  const tiles = Promise.all([totalsQuery, seriesQuery]).then(([[totals], series]) => {
    series.forEach((d) => (d.t = new Date(d.t)));
    for (const tile of TILES) {
      const el = $(tile.value);
      el.textContent = compact.format(totals[tile.key]);
      el.title = `${fmt.format(totals[tile.key])} ${tile.unit}`;
      const spark = $(tile.spark);
      spark.replaceChildren(sparkline(spark, series, tile, totals[tile.key], bucket));
    }
    return series;
  });

  await Promise.all([
    tiles.catch((err) => console.error(err)), // the main chart shows the error
    chart("c-time", async () => timeChart(await tiles, bucket)),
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
      data.forEach((d) => (d.label = d.type === null ? "Unparseable" : PACKET_TYPES[d.type] ?? `Type ${d.type}`));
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

const when = (t, bucket) =>
  bucket === "hour"
    ? t.toLocaleString(undefined, { month: "short", day: "numeric", hour: "numeric" })
    : t.toLocaleDateString(undefined, { month: "short", day: "numeric", year: "numeric" });

// A tile's trend, edge to edge along the bottom of the tile. The tile clips
// it to its rounded corners, which would clip a tooltip too, so hovering
// shows the pointed bucket in the tile's own value and range tag instead.
function sparkline(el, data, tile, total, bucket) {
  if (data.length < 2) return emptyNode("");
  const key = tile.key;
  const fig = Plot.plot({
    width: Math.max(120, el.clientWidth || 200),
    height: 48,
    marginTop: 6, marginRight: 0, marginBottom: 0, marginLeft: 0,
    style: { background: "transparent" },
    x: { axis: null, type: "time" },
    y: { axis: null, zero: true },
    marks: [
      Plot.areaY(data, { x: "t", y: key, fill: css("--series-1"), fillOpacity: 0.14, curve: "monotone-x" }),
      Plot.lineY(data, { x: "t", y: key, stroke: css("--series-1"), strokeWidth: 2, curve: "monotone-x" }),
      Plot.ruleX(data, Plot.pointerX({ x: "t", stroke: css("--text-secondary"), strokeOpacity: 0.5 })),
      Plot.dot(data, Plot.pointerX({ x: "t", y: key, r: 3.5, fill: css("--accent"), stroke: css("--surface-1"), strokeWidth: 1.5 })),
    ],
  });
  const value = $(tile.value);
  const tag = el.closest(".tile").querySelector(".range-tag");
  fig.addEventListener("input", () => {
    const d = fig.value;
    value.textContent = compact.format(d ? d[key] : total);
    tag.textContent = d ? when(d.t, bucket) : rangeLabel();
    tag.classList.toggle("pointed", !!d);
  });
  return fig;
}

// Receptions (filled) and unique packets (dashed) per bucket, on one axis:
// both are counts of the same packets. The legend is in the card's header;
// the dash, as well as the color, tells the lines apart.
function timeChart(data, bucket) {
  if (!data.length) return emptyNode("Nothing in this range.");
  const rx = css("--series-1");
  const pk = css("--series-2");
  return Plot.plot({
    ...baseOptions(widthOf("c-time")),
    height: 260,
    marginLeft: 48,
    marginRight: 16,
    y: { grid: true, label: null, tickFormat: (n) => compact.format(n), zero: true },
    // Local time, like the tooltips; Plot defaults to UTC.
    x: { label: null, type: "time" },
    marks: [
      Plot.areaY(data, { x: "t", y: "rx", fill: rx, fillOpacity: 0.12, curve: "monotone-x" }),
      Plot.lineY(data, { x: "t", y: "rx", stroke: rx, strokeWidth: 2, curve: "monotone-x" }),
      Plot.lineY(data, { x: "t", y: "pk", stroke: pk, strokeWidth: 2, strokeDasharray: "5,3", curve: "monotone-x" }),
      Plot.ruleY([0], { stroke: css("--border") }),
      Plot.ruleX(data, Plot.pointerX({ x: "t", stroke: css("--text-secondary"), strokeOpacity: 0.4 })),
      Plot.dot(data, Plot.pointerX({ x: "t", y: "rx", r: 4, fill: rx, stroke: css("--surface-1"), strokeWidth: 2 })),
      Plot.dot(data, Plot.pointerX({ x: "t", y: "pk", r: 4, fill: pk, stroke: css("--surface-1"), strokeWidth: 2 })),
      Plot.tip(data, Plot.pointerX({
        x: "t", y: "rx",
        title: (d) => `${when(d.t, bucket)}\nReceptions: ${fmt.format(d.rx)}\nUnique packets: ${fmt.format(d.pk)}`,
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
    x: { grid: true, label: null, tickFormat: (n) => compact.format(n) },
    y: { label: null, domain: data.map((d) => d.short) },
    marks: [
      Plot.barX(data, { x: "n", y: "short", fill: css("--series-1"), rx2: 4, insetTop: 4, insetBottom: 4 }),
      Plot.text(data, { x: "n", y: "short", text: (d) => compact.format(d.n), dx: 6, textAnchor: "start", fill: css("--text-secondary") }),
      Plot.ruleX([0], { stroke: css("--border") }),
      Plot.tip(data, Plot.pointerY({
        x: "n", y: "short",
        title: (d) => `${d.label}\n${fmt.format(d.n)} ${unit}${extra ? "\n" + extra(d) : ""}`,
      })),
    ],
  });
}

// One bar per observer count, on a numeric axis so the ticks thin out
// however many observers the best-heard packet reached.
function reachChart(data) {
  if (!data.length) return emptyNode("Nothing in this range.");
  return Plot.plot({
    ...baseOptions(widthOf("c-reach")),
    height: 240,
    marginLeft: 48,
    x: { label: null, tickFormat: "d", nice: false },
    y: { grid: true, label: null, tickFormat: (n) => compact.format(n) },
    marks: [
      Plot.rectY(data, {
        x1: (d) => d.observers - 0.5, x2: (d) => d.observers + 0.5, y: "n",
        fill: css("--series-1"), insetLeft: 0.5, insetRight: 0.5,
      }),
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

