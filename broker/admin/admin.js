"use strict";

const byID = (id) => document.getElementById(id);
const text = (id, value) => { byID(id).textContent = value; };
const format = new Intl.NumberFormat();
const count = (value) => format.format(value ?? 0);
const clock = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const views = { overview: "Overview", connections: "Connections", cluster: "Cluster" };
const canvas = byID("traffic");
let overview;
let view;
let paused = false;
let windowSeconds = 120;
let pages = [""];
let next = "";
let requestID = 0;
let currentRequest;
let refreshing = false;
let filterTimer;

function bytes(value) {
  let i = 0;
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  while (value >= 1024 && i < units.length - 1) {
    value /= 1024;
    i++;
  }
  return `${value.toLocaleString(undefined, { maximumFractionDigits: i === 0 ? 0 : 1 })} ${units[i]}`;
}

function duration(seconds) {
  seconds = Math.max(0, Math.floor(seconds));
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor(seconds / 3600) % 24;
  const minutes = Math.floor(seconds / 60) % 60;
  if (days) return `${days}d ${hours}h`;
  if (hours) return `${hours}h ${minutes}m`;
  if (minutes) return `${minutes}m ${seconds % 60}s`;
  return `${seconds}s`;
}

function label(value) {
  return value.charAt(0).toUpperCase() + value.slice(1);
}

function pairs(id, rows) {
  const items = rows.map(([name, value]) => {
    const div = document.createElement("div");
    const dt = document.createElement("dt");
    const dd = document.createElement("dd");
    dt.textContent = name;
    dd.textContent = value;
    div.append(dt, dd);
    return div;
  });
  byID(id).replaceChildren(...items);
}

function table(id, rows, columns, emptyMessage, numeric = []) {
  const items = rows.map((values) => {
    const tr = document.createElement("tr");
    values.forEach((value, i) => {
      const cell = tr.insertCell();
      cell.textContent = value;
      if (numeric.includes(i)) cell.className = "numeric";
    });
    return tr;
  });
  if (items.length === 0) {
    const tr = document.createElement("tr");
    const cell = tr.insertCell();
    cell.colSpan = columns;
    cell.textContent = emptyMessage;
    cell.className = "empty";
    items.push(tr);
  }
  byID(id).replaceChildren(...items);
}

function renderOverview(m) {
  const c = m.capacity;
  const durable = c.persistentSessions;
  text("broker-mode", m.mode);
  text("node-id", m.nodeID || "Local node");
  text("clients-count", count(c.connectedClients));
  text("socket-detail", `${count(m.sockets)} / ${count(m.maxConnections)} admitted sockets`);
  text("received-count", count(m.received.packets));
  text("received-detail", `${bytes(m.received.payloadBytes)} payload`);
  text("sent-count", count(m.sent.packets));
  text("sent-detail", `${bytes(m.sent.payloadBytes)} payload`);
  text("queued-count", durable ? count(durable.queued.messages) : "--");
  text("queue-detail", durable ? `${bytes(durable.queued.bytes)} queued` : "Session storage disabled");
  text("connection-total", `${count(c.connectedClients)} clients connected`);
  pairs("runtime", [["Uptime", duration(m.uptimeSeconds)], ["Go heap objects", bytes(m.heapBytes)], ["Goroutines", count(m.goroutines)]]);
  pairs("backpressure", [["Quota rejections", count(c.quotaRejections)], ["Slow consumer disconnects", count(c.slowConsumerDisconnects)], ["Rejected sockets", count(m.rejectedSockets)]]);
  pairs("durability", [
    ["Saved sessions", durable ? count(durable.sessions) : "Disabled"],
    ["Oldest queued", c.oldestQueuedAgeSeconds === undefined ? "--" : duration(c.oldestQueuedAgeSeconds)],
    ["Outbound inflight", `${count(c.connectedOutboundInflight)} connected`],
    ["Saved outbound inflight", durable ? count(durable.outboundInflight.messages) : "--"],
    ["Inbound QoS 2", durable ? count(durable.inboundQos2.messages) : "--"],
    ["Per-session limit", c.sessionQuota.maxPendingMessages ? count(c.sessionQuota.maxPendingMessages) : "Unlimited"],
    ["Per-session bytes", c.sessionQuota.maxPendingBytes ? bytes(c.sessionQuota.maxPendingBytes) : "Unlimited"],
  ]);
  table("qos", m.received.qos.map((n, i) => [`QoS ${i}`, count(n), count(m.sent.qos[i])]), 3, "No traffic", [1, 2]);
  const updated = new Date(m.at);
  text("updated", `Updated at ${clock.format(updated)}`);
  byID("updated").dateTime = updated.toISOString();
  renderCluster(m);
  draw();
}

function renderCluster(m) {
  const q = m.quorum;
  const r = m.reliable;
  const raft = m.capacity.raft;
  const rows = [["Routing mode", m.mode], ["Peer transport", label(m.cluster.state)], ["Local node", m.nodeID || "--"]];
  if (q.state !== "disabled") {
    rows.push(["Raft state", label(q.state)], ["Leader", q.leaderID || "--"],
      ["Delivery consumer", q.consumerFailed ? "Failed" : "Healthy"],
      ["Proposal slots", `${count(q.activeRequests)} / ${count(q.proposalLimit)}`]);
  }
  if (r.state !== "disabled") {
    rows.push(["Reliable status", label(r.state)], ["Failed links", count(r.failedLinks)],
      ["Failed inbox consumers", count(r.failedInboxConsumers)]);
  }
  pairs("cluster-summary", rows);
  table("peers", m.cluster.peers.map((p) => [p.id, label(p.direction), q.leaderID === p.id ? "Leader" : "--"]),
    3, m.cluster.state === "disabled" ? "Cluster is disabled" : "No connected peers");
  byID("quorum-section").hidden = !raft;
  if (!raft) return;
  table("cursors", Object.entries(raft.memberCursors ?? {}).sort(([a], [b]) => a.localeCompare(b))
    .map(([id, cursor]) => [id, count(cursor)]), 2, "No durable cursor reports", [1]);
  pairs("raft", [["Local delivery cursor", count(q.cursor)], ["Entries", `${count(raft.entries)} / ${count(raft.maxEntries)}`],
    ["History bytes", `${bytes(raft.bytes)} / ${bytes(raft.maxBytes)}`], ["Compacted through", count(raft.compactedThrough)],
    ["Compaction status", raft.compactionFailed ? "Failed" : "OK"], ["Transient delivery gaps", count(q.transientDeliveryGaps)]]);
}

function draw() {
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  if (!width || !height) return;
  const dpr = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * dpr);
  canvas.height = Math.round(height * dpr);
  const ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);
  const history = overview?.history ?? [];
  const end = history.at(-1)?.at ?? Date.now();
  const beginning = end - windowSeconds * 1000;
  const rates = history.flatMap((s, i) => {
    const prev = history[i - 1];
    if (!prev || s.at < beginning || s.at <= prev.at) return [];
    const seconds = (s.at - prev.at) / 1000;
    return [{ at: s.at, received: (s.received - prev.received) / seconds, sent: (s.sent - prev.sent) / seconds }];
  });
  const latest = rates.at(-1);
  const rateFormat = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
  text("receive-rate", latest ? rateFormat.format(latest.received) : "--");
  text("send-rate", latest ? rateFormat.format(latest.sent) : "--");
  const maximum = Math.max(1, ...rates.map((r) => Math.max(r.received, r.sent)));
  const order = 10 ** Math.floor(Math.log10(maximum));
  const ceiling = Math.ceil(maximum / order) * order;
  const x1 = 40, x2 = width - 9, y1 = 10, y2 = height - 25;
  const x = (at) => x1 + ((at - beginning) / (end - beginning)) * (x2 - x1);
  const y = (value) => y2 - (value / ceiling) * (y2 - y1);
  ctx.font = "11px system-ui";
  ctx.fillStyle = "#536576";
  ctx.strokeStyle = "#e4eaf0";
  ctx.lineWidth = 1;
  ctx.textBaseline = "middle";
  ctx.textAlign = "right";
  const axis = new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 });
  for (let i = 0; i <= 4; i++) {
    const value = ceiling * i / 4;
    const pos = y(value);
    ctx.beginPath();
    ctx.moveTo(x1, pos);
    ctx.lineTo(x2, pos);
    ctx.stroke();
    ctx.fillText(axis.format(value), x1 - 7, pos);
  }
  ctx.textBaseline = "top";
  ctx.textAlign = "left";
  ctx.fillText(`${windowSeconds / 60}m ago`, x1, y2 + 8);
  ctx.textAlign = "center";
  ctx.fillText(`${windowSeconds / 2}s ago`, (x1 + x2) / 2, y2 + 8);
  ctx.textAlign = "right";
  ctx.fillText("Latest", x2, y2 + 8);
  const styles = getComputedStyle(document.documentElement);
  for (const key of ["received", "sent"]) {
    if (!latest) continue;
    ctx.strokeStyle = ctx.fillStyle = styles.getPropertyValue(`--${key}`).trim();
    ctx.lineWidth = key === "sent" ? 1.7 : 2.5;
    ctx.setLineDash(key === "sent" ? [5, 4] : []);
    ctx.beginPath();
    rates.forEach((r, i) => i === 0 ? ctx.moveTo(x(r.at), y(r[key])) : ctx.lineTo(x(r.at), y(r[key])));
    ctx.stroke();
    ctx.beginPath();
    ctx.arc(x(latest.at), y(latest[key]), key === "sent" ? 4.2 : 2.3, 0, 2 * Math.PI);
    ctx.fill();
  }
}

function renderConnections(page) {
  next = page.next ?? "";
  table("connection-rows", page.clients.map((c) => [c.id, c.protocol, label(c.session),
    count(c.inflight), c.lastSeen ? clock.format(new Date(c.lastSeen * 1000)) : "--"]),
  5, "No matching connections", [3]);
  text("page-number", `Page ${pages.length}`);
  byID("next").disabled = !next;
  byID("previous").disabled = pages.length === 1;
}

async function get(path, signal) {
  const response = await fetch(path, { signal, cache: "no-store" });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}

function setLive(message, tone) {
  text("live-label", message);
  byID("live-state").dataset.tone = tone;
}

async function refresh() {
  currentRequest?.abort();
  const controller = new AbortController();
  currentRequest = controller;
  const timeout = setTimeout(() => controller.abort(), 8500);
  const signal = controller.signal;
  const id = ++requestID;
  refreshing = true;
  const params = new URLSearchParams({ prefix: byID("client-filter").value, after: pages.at(-1) });
  try {
    const [status, page] = await Promise.all([get("/api/v1/overview", signal),
      view === "connections" ? get(`/api/v1/connections?${params}`, signal) : null]);
    if (id !== requestID) return;
    overview = status;
    renderOverview(status);
    if (page) renderConnections(page);
    byID("notice").hidden = true;
    setLive(paused ? "Paused" : "Live", paused ? "neutral" : "good");
  } catch {
    if (id !== requestID) return;
    text("notice", overview ? "Broker unavailable. Showing the last successful update." : "Unable to load broker data.");
    byID("notice").hidden = false;
    setLive("Unavailable", "bad");
  } finally {
    clearTimeout(timeout);
    if (id === requestID) refreshing = false;
  }
}

function navigate() {
  const requested = location.hash.slice(1);
  view = Object.hasOwn(views, requested) ? requested : "overview";
  for (const link of document.querySelectorAll("nav [data-view]")) {
    if (link.dataset.view === view) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
    byID(`view-${link.dataset.view}`).hidden = link.dataset.view !== view;
  }
  text("page-title", views[view]);
  text("location", views[view]);
  if (view === "overview") draw();
  refresh();
}

byID("pause").addEventListener("click", () => {
  paused = !paused;
  const button = byID("pause");
  const name = paused ? "Resume auto-refresh" : "Pause auto-refresh";
  button.title = name;
  button.setAttribute("aria-label", name);
  button.setAttribute("aria-pressed", String(paused));
  byID("pause-icon").setAttribute("href", paused ? "#i-play" : "#i-pause");
  if (paused) setLive("Paused", "neutral");
  else refresh();
});
byID("refresh").addEventListener("click", refresh);
byID("client-filter").addEventListener("input", () => {
  pages = [""];
  byID("next").disabled = byID("previous").disabled = true;
  clearTimeout(filterTimer);
  filterTimer = setTimeout(refresh, 200);
});
byID("previous").addEventListener("click", () => {
  if (pages.length > 1) pages.pop();
  byID("next").disabled = byID("previous").disabled = true;
  refresh();
});
byID("next").addEventListener("click", () => {
  if (next) pages.push(next);
  byID("next").disabled = byID("previous").disabled = true;
  refresh();
});
for (const button of document.querySelectorAll("[data-window]")) {
  button.addEventListener("click", () => {
    windowSeconds = Number(button.dataset.window);
    for (const choice of document.querySelectorAll("[data-window]")) {
      choice.setAttribute("aria-pressed", String(choice === button));
    }
    draw();
  });
}
window.addEventListener("hashchange", navigate);
new ResizeObserver(draw).observe(canvas);
navigate();
setInterval(() => { if (!paused && !refreshing && !document.hidden) refresh(); }, 2500);
