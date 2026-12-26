// Local live log monitor: node/hub log streams plus per-node provider quota
// snapshots and placement scores. Serves a single-page dashboard on
// http://127.0.0.1:47610/ (override with LOGMON_PORT).
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO = path.resolve(__dirname, "..", "..");
const NODE_LOG = process.env.LOGMON_NODE_LOG || path.join(REPO, "tmp", "node-run.log");
const HTML = path.join(__dirname, "index.html");
const SSH = process.env.LOGMON_SSH || (process.platform === "win32" ? "C:\\Windows\\System32\\OpenSSH\\ssh.exe" : "ssh");
const KEY = process.env.LOGMON_SSH_KEY || path.join(os.homedir(), ".ssh", "trinity_ed25519");
const PORT = Number(process.env.LOGMON_PORT || 47610);
const RING_MAX = 4000;
const BACKLOG = 300;
const STATUS_INTERVAL = Number(process.env.LOGMON_STATUS_INTERVAL || 5000);

// Endpoints are configurable through LOGMON_ENDPOINTS (JSON array of
// {id,label,kind,url,host,cmd}); the defaults match the documented deployment.
const DEFAULT_ENDPOINTS = [
  { id: "laptop", label: "laptop", kind: "local", url: "http://127.0.0.1:8787/status" },
  {
    id: "hub", label: "hub A", kind: "ssh", host: "zhangyz@101.200.36.237",
    cmd: "curl -s --max-time 4 http://127.0.0.1:8787/status",
  },
  {
    id: "hub-b", label: "hub B", kind: "ssh", host: "ubuntu@101.42.239.160",
    cmd: "curl -s --max-time 4 http://127.0.0.1:8787/status",
  },
  {
    id: "node-c", label: "node-c", kind: "ssh", host: "zhangyz@101.200.36.237",
    cmd: "ssh -i ~/.ssh/id_intranet -o BatchMode=yes -o ConnectTimeout=4 -p 22022 trinity@127.0.0.1 'curl -s --max-time 4 http://127.0.0.1:8787/status'",
  },
];
const endpoints = (() => {
  try {
    const raw = process.env.LOGMON_ENDPOINTS;
    if (raw) {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed) && parsed.length) return parsed;
    }
  } catch {}
  return DEFAULT_ENDPOINTS;
})();

const sshOpts = [
  "-i", KEY,
  "-o", "BatchMode=yes",
  "-o", "ConnectTimeout=8",
  "-o", "ServerAliveInterval=15",
  "-o", "ServerAliveCountMax=2",
  "-o", "StrictHostKeyChecking=accept-new",
];

const sources = {
  node: { label: "laptop node", kind: "file", file: NODE_LOG, ring: [], state: "connecting", detail: "" },
  huba: {
    label: "hub A", kind: "ssh", host: "zhangyz@101.200.36.237",
    remote: "tail -n 250 -F ~/trinity/hub.log",
    ring: [], state: "connecting", detail: "",
  },
  hubb: {
    label: "hub B", kind: "ssh", host: "ubuntu@101.42.239.160",
    remote: "journalctl -u trinity-hub-b -n 250 --no-pager -f -o cat",
    ring: [], state: "connecting", detail: "",
  },
};

const clients = new Set();
let lastQuotas = { rows: [], placements: [], at: 0 };
const placementScores = new Map(); // account -> { pace, weight, share, rule, window, at, source }

function writeTo(res, obj) {
  try { res.write("data: " + JSON.stringify(obj) + "\n\n"); } catch {}
}
function send(obj) {
  const frame = "data: " + JSON.stringify(obj) + "\n\n";
  for (const res of clients) { try { res.write(frame); } catch {} }
}

// Parse hub placement lines so every account shows the pace/weight/share from
// the last time a task was placed on it.
function parsePlacementLine(src, line) {
  let m = line.match(/hub: place candidate (\S+) month=(\d+)% reset=(\S+) pace=([0-9.]+) headroom=([0-9.]+)(.*)$/);
  if (m) {
    const [, account, month, reset, pace, headroom, rest] = m;
    const prev = placementScores.get(account) || {};
    placementScores.set(account, {
      ...prev,
      monthPct: Number(month),
      resetAt: reset,
      pace: Number(pace),
      headroom: Number(headroom),
      usable: /\busable=true\b/.test(rest),
      fromLog: true,
      seenAt: Date.now(),
    });
    return;
  }
  m = line.match(/hub: place candidate (\S+) .*?\bpace=([0-9.]+)\b/);
  if (m) {
    const [, account, pace] = m;
    const prev = placementScores.get(account) || {};
    placementScores.set(account, { ...prev, pace: Number(pace), paceSrc: src, paceAt: Date.now() });
    return;
  }
  m = line.match(/hub: place selected (\S+) /);
  if (!m) return;
  const account = m[1];
  const reason = (line.match(/\breason=(.*)$/) || [])[1] || "";
  const prev = placementScores.get(account) || {};
  const next = { ...prev, selectedAt: Date.now(), selectedSrc: src, reason };
  const pace = reason.match(/\bweighted pace ([0-9.]+)/);
  const weight = reason.match(/\bweight=([0-9.]+)/);
  const share = reason.match(/\bshare=(\d+(?:\.\d+)?)%/);
  const window = reason.match(/\bwindow=(peak|off-peak)\b/);
  if (pace) next.pace = Number(pace[1]);
  if (weight) next.weight = Number(weight[1]);
  if (share) next.share = Number(share[1]);
  if (window) next.window = window[1];
  if (reason.includes("rule=time-share")) next.rule = "time-share";
  else if (reason.includes("rule=original")) next.rule = "original";
  placementScores.set(account, next);
}

function recordStatusPlacement(nodeId, pl) {
  if (!pl || !pl.selected || !pl.at) return;
  const prev = placementScores.get(pl.selected) || {};
  const next = { ...prev, reason: pl.reason || "", selectedAt: Date.parse(pl.at) || Date.now(), source: nodeId };
  const pace = (pl.reason || "").match(/\bweighted pace ([0-9.]+)/);
  const weight = (pl.reason || "").match(/\bweight=([0-9.]+)/);
  const share = (pl.reason || "").match(/\bshare=(\d+(?:\.\d+)?)%/);
  const window = (pl.reason || "").match(/\bwindow=(peak|off-peak)\b/);
  if (pace) next.pace = Number(pace[1]);
  if (weight) next.weight = Number(weight[1]);
  if (share) next.share = Number(share[1]);
  if (window) next.window = window[1];
  if (pl.rule) next.rule = pl.rule;
  placementScores.set(pl.selected, next);
}

const pending = new Map();
function pushLine(key, line) {
  parsePlacementLine(key, line);
  const src = sources[key];
  src.ring.push(line);
  if (src.ring.length > RING_MAX) src.ring.splice(0, src.ring.length - RING_MAX);
  let b = pending.get(key);
  if (!b) { b = { lines: [], timer: null }; pending.set(key, b); }
  b.lines.push(line);
  if (!b.timer) {
    b.timer = setTimeout(() => {
      b.timer = null;
      const lines = b.lines;
      b.lines = [];
      send({ type: "lines", src: key, lines });
    }, 100);
  }
}

function setState(key, state, detail) {
  const src = sources[key];
  detail = detail || "";
  if (src.state === state && (src.detail || "") === detail) return;
  src.state = state;
  src.detail = detail;
  send({ type: "conn", src: key, state, detail, at: Date.now() });
}

// ---- laptop node-run.log: poll file, follow rotation/truncation ----
let fileOffset = 0;
let filePartial = "";

function pollNodeFile() {
  const src = sources.node;
  let st;
  try {
    st = fs.statSync(NODE_LOG);
  } catch (e) {
    fileOffset = 0;
    setState("node", "down", e.code === "ENOENT" ? "文件不存在" : String(e.message || e));
    return;
  }
  const size = st.size;

  if (size < fileOffset) {
    fileOffset = 0;
    filePartial = "";
    src.ring.length = 0;
    send({ type: "reset", src: "node" });
  }

  try {
    if (fileOffset === 0) {
      const start = Math.max(0, size - 512 * 1024);
      const len = size - start;
      const buf = Buffer.alloc(len);
      const fd = fs.openSync(NODE_LOG, "r");
      try { if (len) fs.readSync(fd, buf, 0, len, start); } finally { fs.closeSync(fd); }
      const text = buf.toString("utf8");
      const lines = text.split(/\r?\n/);
      if (start > 0) lines.shift();
      filePartial = "";
      if (lines.length && !text.endsWith("\n")) filePartial = lines.pop();
      const initial = lines.slice(-BACKLOG);
      src.ring.length = 0;
      for (const l of initial) src.ring.push(l);
      fileOffset = size;
      setState("node", "up", "");
      send({ type: "snapshot", src: "node", lines: initial });
      return;
    }
    if (size > fileOffset) {
      const len = size - fileOffset;
      const buf = Buffer.alloc(len);
      const fd = fs.openSync(NODE_LOG, "r");
      try { fs.readSync(fd, buf, 0, len, fileOffset); } finally { fs.closeSync(fd); }
      fileOffset = size;
      const text = filePartial + buf.toString("utf8");
      const lines = text.split(/\r?\n/);
      filePartial = lines.pop() || "";
      if (src.state !== "up") setState("node", "up", "");
      for (const l of lines) pushLine("node", l);
    } else if (src.state !== "up") {
      setState("node", "up", "");
    }
  } catch (e) {
    setState("node", "down", String(e.message || e));
  }
}

// ---- hub A / hub B: persistent ssh tail with reconnect and overlap dedupe ----
function startSshSource(key) {
  const src = sources[key];
  let attempt = 0;
  let stopped = false;
  let child = null;

  const run = () => {
    if (stopped) return;
    setState(key, "connecting", attempt === 0 ? "" : "重连中…");
    const args = [...sshOpts, src.host, src.remote];
    child = spawn(SSH, args, { windowsHide: true, stdio: ["ignore", "pipe", "pipe"] });

    let buf = "";
    let errBuf = "";
    let pendingLines = [];
    let live = false;
    let settleTimer = null;

    const flushPending = () => {
      if (settleTimer) { clearTimeout(settleTimer); settleTimer = null; }
      if (live) return;
      live = true;
      setState(key, "up", attempt === 0 ? "" : "已重连");
      let startIdx = 0;
      if (attempt > 0 && pendingLines.length) {
        const ring = src.ring;
        const maxK = Math.min(ring.length, pendingLines.length, 250);
        let k = maxK;
        for (; k > 0; k--) {
          let ok = true;
          for (let i = 0; i < k; i++) {
            if (ring[ring.length - k + i] !== pendingLines[i]) { ok = false; break; }
          }
          if (ok) break;
        }
        startIdx = k;
      }
      const lines = pendingLines.slice(startIdx);
      pendingLines = [];
      for (const l of lines) pushLine(key, l);
    };

    const onLine = (line) => {
      if (live) { pushLine(key, line); return; }
      pendingLines.push(line);
      if (pendingLines.length >= 250) { flushPending(); return; }
      if (settleTimer) clearTimeout(settleTimer);
      settleTimer = setTimeout(flushPending, 300);
    };

    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      buf += chunk;
      let idx;
      while ((idx = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, idx).replace(/\r$/, "");
        buf = buf.slice(idx + 1);
        onLine(line);
      }
    });
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk) => { errBuf = (errBuf + chunk).slice(-500); });
    child.on("error", (e) => { setState(key, "down", String(e.message || e)); });
    child.on("close", (code) => {
      if (stopped) return;
      if (settleTimer) { clearTimeout(settleTimer); settleTimer = null; }
      if (!live && pendingLines.length) flushPending();
      const msg = errBuf.trim().split(/\r?\n/).filter(Boolean).slice(-1)[0] || ("ssh exit " + code);
      setState(key, "down", msg.slice(0, 160));
      attempt++;
      setTimeout(run, Math.min(1000 * attempt, 5000));
    });
  };

  run();
  return () => { stopped = true; try { if (child) child.kill(); } catch {} };
}

// ---- provider quota snapshots from every reachable node ----
function fetchStatus(ep) {
  if (ep.kind === "local") {
    return fetch(ep.url, { signal: AbortSignal.timeout(4000) })
      .then((r) => { if (!r.ok) throw new Error("status " + r.status); return r.json(); });
  }
  return new Promise((resolve, reject) => {
    const args = [...sshOpts, ep.host, ep.cmd];
    const child = spawn(SSH, args, { windowsHide: true, stdio: ["ignore", "pipe", "pipe"] });
    let out = "", err = "", done = false;
    const timer = setTimeout(() => {
      if (done) return;
      done = true;
      child.kill();
      reject(new Error("status timeout"));
    }, 7000);
    const finish = (fn, val) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      fn(val);
    };
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (c) => { out += c; });
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (c) => { err = (err + c).slice(-200); });
    child.on("error", (e) => finish(reject, e));
    child.on("close", (code) => {
      if (code !== 0) return finish(reject, new Error(err.trim() || "ssh exit " + code));
      try { finish(resolve, JSON.parse(out.trim())); } catch (e) { finish(reject, e); }
    });
  });
}

function windowView(w, ok, fresh) {
  const has = w && ok && fresh && w.resetsAt && !String(w.resetsAt).startsWith("0001-");
  return has
    ? { pct: Number(w.percent || 0), resetsAt: w.resetsAt, status: w.status || "ok" }
    : null;
}

// Beijing time (UTC+8, no DST) time-share rule, matching the hub placement.
function beijingTimeShare(now = new Date()) {
  const bj = new Date(now.getTime() + 8 * 3600 * 1000);
  const minutes = bj.getUTCHours() * 60 + bj.getUTCMinutes();
  const peak = (minutes >= 9 * 60 && minutes < 11 * 60) || (minutes >= 14 * 60 && minutes < 18 * 60);
  return { share: peak ? 95 : 50, window: peak ? "peak" : "off-peak" };
}

async function pollQuotas() {
  const results = await Promise.allSettled(endpoints.map(async (ep) => ({ ep, status: await fetchStatus(ep) })));
  const rows = [];
  const placements = [];
  const seen = new Set();
  const odProbes = new Map();
  for (const r of results) {
    if (r.status !== "fulfilled") continue;
    const { ep, status } = r.value;
    const nodeId = status.id || ep.id;
    for (const acct of (status.openDesign && status.openDesign.accounts) || []) {
      odProbes.set(acct.account, { ...acct, blocked: !!acct.blocked });
    }
    if (status.placement) {
      recordStatusPlacement(nodeId, status.placement);
      placements.push({ node: ep.label || nodeId, ...status.placement });
    }
    for (const p of status.providers || []) {
      const w = p.windows || {};
      const ok = !!p.ok;
      const fresh = !!p.fresh;
      const account = `${nodeId}/${p.name}`;
      seen.add(account);
      rows.push({
        node: ep.label || nodeId,
        nodeId,
        provider: p.name,
        model: p.model || "",
        usable: !!p.usable,
        active: !!p.active,
        blocked: !!p.blocked,
        cooling: !!p.cooling,
        weeklyFull: !!p.weeklyFull,
        reason: p.reason || p.error || "",
        selections: p.selections || 0,
        // OpenDesign ignores pace/headroom and is placed purely by the
        // Beijing-time share; show the active rule instead of its synthetic
        // floor pace (4.5000) from placement logs.
        score: p.name === "open-design"
          ? { ...beijingTimeShare(), rule: "time-share", fromRule: true }
          : (placementScores.get(account) || null),
        odProbe: p.name === "open-design" ? (odProbes.get(account) || null) : null,
        rolling: windowView(w.rolling, ok, fresh),
        weekly: windowView(w.weekly, ok, fresh),
        monthly: windowView(w.monthly, ok, fresh),
        fetchedAt: w.fetchedAt && !String(w.fetchedAt).startsWith("0001-") ? w.fetchedAt : null,
        statusAt: status.windows && status.windows.fetchedAt ? status.windows.fetchedAt : null,
      });
    }
  }
  // When a node's management tunnel is down, use the most recent per-account
  // snapshot from hub placement logs so its monthly quota and pace stay visible.
  const nodeLabels = Object.fromEntries(endpoints.map((ep) => [ep.id, ep.label || ep.id]));
  for (const [account, score] of placementScores) {
    if (seen.has(account) || !score.fromLog || (!score.pace && score.monthPct == null)) continue;
    const i = account.indexOf("/");
    if (i <= 0) continue;
    const nodeId = account.slice(0, i);
    const provider = account.slice(i + 1);
    rows.push({
      node: nodeLabels[nodeId] || nodeId,
      nodeId,
      provider,
      model: "",
      usable: score.usable !== false,
      active: false,
      blocked: false,
      cooling: false,
      weeklyFull: false,
      reason: "来自 hub 放置日志（该节点 /status 暂不可达）",
      fromLog: true,
      score,
      odProbe: null,
      rolling: null,
      weekly: null,
      monthly: score.monthPct == null ? null : { pct: score.monthPct, resetsAt: score.resetAt, status: "ok" },
      fetchedAt: score.seenAt ? new Date(score.seenAt).toISOString() : null,
      statusAt: null,
    });
  }
  lastQuotas = { rows, placements, at: Date.now() };
  send({ type: "quotas", ...lastQuotas });
}

// ---- recent placement history for nodes whose /status is not directly reachable ----
function runRemoteLines(host, cmd) {
  return new Promise((resolve) => {
    const child = spawn(SSH, [...sshOpts, host, cmd], { windowsHide: true, stdio: ["ignore", "pipe", "pipe"] });
    let out = "", done = false;
    const timer = setTimeout(() => { if (!done) { done = true; child.kill(); resolve(""); } }, 10000);
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (c) => { if (out.length < 2_000_000) out += c; });
    child.on("error", () => { if (!done) { done = true; clearTimeout(timer); resolve(""); } });
    child.on("close", () => { if (!done) { done = true; clearTimeout(timer); resolve(out); } });
  });
}

async function pollPlacementHistory() {
  const [a, b] = await Promise.all([
    runRemoteLines(sources.huba.host, "grep -aE 'hub: place (candidate|selected)' ~/trinity/hub.log | tail -n 300"),
    runRemoteLines(sources.hubb.host, "journalctl -u trinity-hub-b -n 6000 --no-pager -o cat 2>/dev/null | grep -E 'hub: place (candidate|selected)' | tail -n 300"),
  ]);
  for (const line of a.split(/\r?\n/)) if (line) parsePlacementLine("huba", line);
  for (const line of b.split(/\r?\n/)) if (line) parsePlacementLine("hubb", line);
  pollQuotas();
}

// ---- HTTP ----
const server = http.createServer((req, res) => {
  const pathname = (req.url || "/").split("?")[0];
  if (pathname === "/" || pathname === "/index.html") {
    try {
      const html = fs.readFileSync(HTML);
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
      res.end(html);
    } catch (e) {
      res.writeHead(500, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("index.html: " + String(e));
    }
    return;
  }
  if (pathname === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  if (pathname === "/api/stream") {
    res.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      "Connection": "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.write(": connected\n\n");
    clients.add(res);
    writeTo(res, {
      type: "hello",
      now: Date.now(),
      nodeLog: NODE_LOG,
      sources: Object.fromEntries(Object.entries(sources).map(([k, s]) => [
        k,
        { label: s.label, kind: s.kind, state: s.state, detail: s.detail, lines: s.ring.slice(-BACKLOG) },
      ])),
      ...lastQuotas,
    });
    const beat = setInterval(() => { try { res.write(": ping\n\n"); } catch {} }, 15000);
    req.on("close", () => { clearInterval(beat); clients.delete(res); });
    return;
  }
  if (pathname === "/api/health") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({
      ok: true,
      pid: process.pid,
      clients: clients.size,
      sources: Object.fromEntries(Object.entries(sources).map(([k, s]) => [k, { state: s.state, detail: s.detail, buffered: s.ring.length }])),
      rows: lastQuotas.rows.length,
      at: lastQuotas.at,
    }));
    return;
  }
  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("not found");
});

server.listen(PORT, "127.0.0.1", () => {
  console.log(`logmon listening on http://127.0.0.1:${PORT}/ pid=${process.pid} nodeLog=${NODE_LOG}`);
  startSshSource("huba");
  startSshSource("hubb");
  pollNodeFile();
  setInterval(pollNodeFile, 350);
  pollQuotas();
  setInterval(pollQuotas, STATUS_INTERVAL);
  pollPlacementHistory();
  setInterval(pollPlacementHistory, 30000);
});

function shutdown() {
  for (const res of clients) { try { res.end(); } catch {} }
  server.close();
  process.exit(0);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
