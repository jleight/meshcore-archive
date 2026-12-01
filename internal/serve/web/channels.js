// Channels: group text messages, decrypted in the browser, one channel at a
// time, oldest first.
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

import { $, fmt, range, rangeFilter, rows, sqlString } from "./db.js";

const PUBLIC_CHANNEL_KEY = "8b3387e9c5cdea6ac9e5edbaa115cd72";
const KEY_STORE = "meshcore-channel-keys";
const MESSAGE_LIMIT = 500;
const subtle = globalThis.crypto?.subtle;
const utf8 = new TextDecoder("utf-8", { fatal: true });

let known = null; // every channel with a key, by name, in list order
let counts = null; // { key, byHash: Map of hash to { n, last } }
// The thread on screen, or being drawn, and the promise for drawing it. A
// second show() for the same thread waits on that promise instead of either
// drawing it twice or assuming it's already drawn.
let threadKey = "";
let threadDrawn = null;
let runs = 0;

export function init() {
  $("ch-add").addEventListener("submit", addKey);
}

export async function show(params) {
  const run = ++runs;
  const status = $("ch-status");
  status.className = "status";
  if (!subtle) {
    status.textContent = "Decrypting needs a secure page (HTTPS).";
    return;
  }
  try {
    if (!known) {
      status.textContent = "Loading keys…";
      known = await loadKnown();
      threadKey = "";
    }
    const key = range.key();
    if (counts?.key !== key) {
      status.textContent = "Counting messages…";
      counts = { key, byHash: await loadCounts() };
    }
    if (run !== runs) return;

    let channel = known.find((c) => c.name === params[0]);
    if (!channel) {
      channel = sorted().find((c) => counts.byHash.has(c.hash));
      if (channel) history.replaceState(null, "", `#/channels/${encodeURIComponent(channel.name)}`);
    }
    renderList(channel);
    renderKeys();
    status.textContent = "";
    if (!channel) {
      threadKey = "";
      $("ch-title").textContent = "";
      $("ch-meta").textContent = "";
      $("ch-thread").replaceChildren();
      return;
    }

    const tk = `${channel.name}/${key}`;
    if (tk !== threadKey) {
      threadKey = tk;
      threadDrawn = renderThread(channel, tk);
    }
    await threadDrawn;
  } catch (err) {
    if (run !== runs) return;
    console.error(err);
    threadKey = "";
    status.className = "status error";
    status.textContent = err.message;
  }
}

// --- Keys -------------------------------------------------------------------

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

// The server's channels, Public if the server doesn't list it, then the ones
// added in this browser. A name listed twice keeps its first key.
async function loadKnown() {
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
  return list.filter((c, i) => list.findIndex((o) => o.name === c.name) === i);
}

// --- Decryption -------------------------------------------------------------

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

// --- Channel list -----------------------------------------------------------

// Messages per channel hash in range. Channels that share a hash share a
// count, so the list's counts are by hash; the thread's count is exact.
async function loadCounts() {
  const data = await rows(`
    SELECT channel_hash, count(DISTINCT packet_hash)::DOUBLE AS n,
           epoch_ms(max(received_at))::DOUBLE AS last
    FROM packets
    WHERE ${rangeFilter()} AND packet_type = 5 AND valid
    GROUP BY channel_hash`);
  return new Map(data.map((d) => [d.channel_hash, { n: d.n, last: d.last }]));
}

// Busiest first, then by name.
function sorted() {
  const n = (c) => counts.byHash.get(c.hash)?.n ?? 0;
  return [...known].sort((a, b) => n(b) - n(a) || a.name.localeCompare(b.name));
}

// Channels with messages in range, plus the selected one even if it has none
// (one just added, or opened from a link), so the list shows what's open.
function renderList(selected) {
  const ul = $("ch-list");
  ul.replaceChildren();
  const shown = sorted().filter((c) => c === selected || counts.byHash.has(c.hash));
  if (!shown.length) {
    const li = document.createElement("li");
    li.className = "note";
    li.textContent = "No channel messages in this range.";
    ul.append(li);
  }
  for (const c of shown) {
    const count = counts.byHash.get(c.hash);
    const a = document.createElement("a");
    a.href = `#/channels/${encodeURIComponent(c.name)}`;
    if (c === selected) a.setAttribute("aria-current", "page");
    if (!count) a.className = "quiet";
    const name = document.createElement("span");
    name.textContent = c.name;
    const n = document.createElement("span");
    n.className = "count";
    n.textContent = count ? fmt.format(count.n) : "0";
    n.title = `Messages with channel hash ${c.hash} in range`;
    a.append(name, n);
    const li = document.createElement("li");
    li.append(a);
    ul.append(li);
  }

  const knownHashes = new Set(known.map((c) => c.hash));
  const unknown = [...counts.byHash]
    .filter(([h]) => !knownHashes.has(h))
    .sort((a, b) => b[1].n - a[1].n)
    .map(([h, c]) => `${h} (${fmt.format(c.n)})`);
  $("ch-unknown").textContent = unknown.length ? `No key for channel hashes ${unknown.join(", ")}.` : "";
}

// --- Thread -----------------------------------------------------------------

// Draws a channel's thread, unless another thread is picked meanwhile.
async function renderThread(channel, tk) {
  const stale = () => threadKey !== tk;
  $("ch-title").textContent = channel.name;
  $("ch-meta").textContent = "Decrypting…";
  const data = await rows(`
    SELECT payload_hex,
           epoch_ms(min(received_at))::DOUBLE AS heard,
           count(DISTINCT origin_id)::DOUBLE AS observers,
           min(path_hops)::DOUBLE AS hops
    FROM packets
    WHERE ${rangeFilter()} AND packet_type = 5 AND valid AND channel_hash = ${sqlString(channel.hash)}
    GROUP BY packet_hash, payload_hex
    ORDER BY heard DESC
    LIMIT ${MESSAGE_LIMIT + 1}`);
  if (stale()) return;
  const more = data.length > MESSAGE_LIMIT;

  const messages = [];
  for (const d of data.slice(0, MESSAGE_LIMIT)) {
    const m = await decrypt(channel, fromHex(d.payload_hex));
    if (m) messages.push({ ...m, heard: new Date(d.heard), observers: d.observers, hops: d.hops });
    if (stale()) return; // another channel or range was picked
  }
  messages.reverse(); // oldest first, like a chat

  const others = Math.min(data.length, MESSAGE_LIMIT) - messages.length;
  let meta = `Hash ${channel.hash} · ${fmt.format(messages.length)} message${messages.length === 1 ? "" : "s"}`;
  if (more) meta += ` · the newest ${fmt.format(MESSAGE_LIMIT)} with this hash`;
  if (others) meta += ` · ${fmt.format(others)} more with this hash belong to another channel`;
  $("ch-meta").textContent = meta;

  const list = $("ch-thread");
  list.replaceChildren();
  if (!messages.length) {
    const li = document.createElement("li");
    li.className = "empty";
    li.textContent = "No messages in this range.";
    list.append(li);
    return;
  }
  const day = (t) => t.toLocaleDateString(undefined, { weekday: "short", month: "short", day: "numeric", year: "numeric" });
  const time = (t) => t.toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit" });
  let lastDay = "";
  for (const m of messages) {
    if (day(m.heard) !== lastDay) {
      lastDay = day(m.heard);
      const li = document.createElement("li");
      li.className = "day";
      li.textContent = lastDay;
      list.append(li);
    }
    // Message text is untrusted: only ever textContent, never innerHTML.
    const li = document.createElement("li");
    li.className = "msg";
    const head = document.createElement("div");
    head.className = "meta";
    const sender = document.createElement("span");
    sender.className = "sender";
    sender.textContent = m.sender || "(no name)";
    const when = document.createElement("time");
    when.dateTime = m.heard.toISOString();
    when.textContent = time(m.heard);
    when.title = `Heard ${m.heard.toLocaleString()}\nSender's clock: ${new Date(m.sentAt * 1000).toLocaleString()}`;
    const reach = document.createElement("span");
    reach.className = "reach";
    reach.textContent = `${fmt.format(m.observers)} observer${m.observers === 1 ? "" : "s"}` +
      (m.hops === null ? "" : ` · ${fmt.format(m.hops)} hop${m.hops === 1 ? "" : "s"}`);
    head.append(sender, when, reach);
    const text = document.createElement("div");
    text.className = "text";
    text.textContent = m.text;
    li.append(head, text);
    list.append(li);
  }
  const scroller = $("ch-scroll");
  scroller.scrollTop = scroller.scrollHeight;
}

// --- Adding keys ------------------------------------------------------------

function renderKeys() {
  const hashes = new Map(known.filter((c) => c.source === "browser").map((c) => [c.name, c.hash]));
  const ul = $("ch-keys");
  ul.replaceChildren();
  savedKeys().forEach((k, i) => {
    const li = document.createElement("li");
    const name = document.createElement("span");
    name.textContent = k.name;
    const hash = document.createElement("code");
    hash.textContent = hashes.has(k.name) ? hashes.get(k.name) : "unused";
    hash.title = hashes.has(k.name) ? "Channel hash" : "The server has a channel with this name";
    const remove = document.createElement("button");
    remove.type = "button";
    remove.textContent = "Remove";
    remove.addEventListener("click", () => {
      const keys = savedKeys();
      keys.splice(i, 1);
      saveKeys(keys);
      known = null;
      if (location.hash === "#/channels") show([]);
      else location.hash = "#/channels";
    });
    li.append(name, hash, remove);
    ul.append(li);
  });
}

function addKey(e) {
  e.preventDefault();
  const status = $("ch-key-status");
  status.className = "status";
  const name = $("ch-name").value.trim();
  const key = $("ch-key").value.trim().replace(/\s+/g, "").toLowerCase();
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
  $("ch-name").value = "";
  $("ch-key").value = "";
  status.textContent = `Added ${name}.`;
  known = null;
  const target = `#/channels/${encodeURIComponent(name)}`;
  if (location.hash === target) show([name]);
  else location.hash = target;
}
