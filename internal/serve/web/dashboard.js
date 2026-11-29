// Dashboard: totals and charts over the selected time range.

import * as Plot from "https://cdn.jsdelivr.net/npm/@observablehq/plot@0.6.19/+esm";
import { $, fmt, rangeFilter, range, rows } from "./db.js";

// MeshCore payload types (the packet header's type nibble).
const PACKET_TYPES = {
  0: "Request", 1: "Response", 2: "Direct message", 3: "Ack", 4: "Advert",
  5: "Group text", 6: "Group data", 7: "Anon request", 8: "Path", 9: "Trace",
  10: "Multipart", 11: "Control", 15: "Raw custom",
};

let shown = ""; // the range and width last drawn, to skip redrawing on revisit

export function init() {}

// Draws the page unless it already shows this range at this width.
export function show() {
  const key = `${range.days}/${$("c-time").clientWidth}`;
  if (key === shown) return;
  shown = key;
  return refresh();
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

  const bucket = range.days && range.days <= 7 ? "hour" : "day";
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

