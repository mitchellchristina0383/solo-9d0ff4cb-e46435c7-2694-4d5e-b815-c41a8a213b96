"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const runsEl = $("#runs");
const archiveStatsEl = $("#archive-stats");
const delayInput = $("#delay");
const delayValue = $("#delay-value");
const template = $("#run-template");

const runNodes = new Map(); // run_id -> {el, ...refs}
let lastRuns = [];
let refreshTimer = null;
let delayTimer = null;

function fmtInt(n) {
  return Number(n || 0).toLocaleString("zh-CN");
}

function fmtBytes(n) {
  if (!n) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB"];
  let v = n, i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(i ? 1 : 0)} ${units[i]}`;
}

function fmtTime(epoch) {
  if (!epoch) return "–";
  const d = new Date(epoch * 1000);
  return d.toLocaleTimeString("zh-CN", { hour12: false });
}

function fmtBound(v) {
  return v === null || v === undefined ? "不限" : `${v} kPa`;
}

async function api(path, options) {
  const res = await fetch(path, options);
  let body = null;
  try { body = await res.json(); } catch (_) { /* ignore */ }
  if (!res.ok) {
    const message = (body && body.error) || `HTTP ${res.status}`;
    throw new Error(message);
  }
  return body;
}

function setStats(el, values) {
  for (const [key, val] of Object.entries(values)) {
    const dd = el.querySelector(`[data-k="${key}"]`);
    if (dd) dd.textContent = val;
  }
}

function renderArchive(archive) {
  const eofText = archive.eof ? "已扫完" : archive.open ? "扫描中" : "未打开";
  const total = (archive.physical_rows || 0) + (archive.replay_rows || 0);
  setStats(archiveStatsEl, {
    size_bytes: fmtBytes(archive.size_bytes),
    cursor_bytes: `${fmtBytes(archive.cursor_bytes)} (${((archive.cursor_bytes / Math.max(1, archive.size_bytes)) * 100).toFixed(0)}%)`,
    physical_rows: fmtInt(archive.physical_rows),
    replay_rows: fmtInt(archive.replay_rows),
    total_rows: fmtInt(total),
    broadcast_rows: fmtInt(archive.broadcast_rows),
    subscriptions: fmtInt(archive.subscriptions),
    eof_text: eofText,
  });
}

function ensureRunNode(run) {
  let node = runNodes.get(run.run_id);
  if (node) return node;
  const el = template.content.firstElementChild.cloneNode(true);
  const refs = {
    el,
    title: $(".run-title", el),
    status: $(".run-status", el),
    cancel: $(".cancel", el),
    meta: $(".run-meta", el),
    stats: $(".run-stats", el),
    table: $(".run-table", el),
  };
  refs.cancel.addEventListener("click", async () => {
    refs.cancel.disabled = true;
    try {
      await api(`/api/queries/${run.run_id}/cancel`, { method: "POST" });
      scheduleRefresh(120);
    } catch (err) {
      refs.cancel.disabled = false;
      alert(`撤销失败：${err.message}`);
    }
  });
  node = refs;
  runNodes.set(run.run_id, node);
  runsEl.appendChild(el);
  return node;
}

function statusText(run) {
  if (run.cancelled) return ["已撤销", "cancelled"];
  if (run.error) return ["出错", "error"];
  if (run.done) return ["已完成", "done"];
  return ["扫描中", "running"];
}

function renderRun(run) {
  const node = ensureRunNode(run);
  const [text, cls] = statusText(run);
  node.status.textContent = text;
  node.status.className = `badge run-status ${cls}`;
  node.el.classList.toggle("is-done", !!run.done || !!run.cancelled || !!run.error);

  const q = run.query;
  node.title.textContent = q.vehicle;
  node.meta.textContent =
    `压力区间 ${fmtBound(q.low)} ~ ${fmtBound(q.high)} · ` +
    `发起于 ${fmtTime(run.added_at)}` +
    (run.finished_at ? ` · 结束于 ${fmtTime(run.finished_at)}` : "");

  const canCancel = !run.done && !run.cancelled && !run.error;
  node.cancel.disabled = !canCancel;
  node.cancel.style.visibility = canCancel ? "visible" : "hidden";

  const scan = run.scan || {};
  const totalBytes = (scan.position || 0);
  setStats(node.stats, {
    count: fmtInt(run.count),
    rows_seen: fmtInt(run.rows_seen),
    position: `${fmtBytes(totalBytes)}${scan.position < (scan.attach_offset || 0) ? " · 补查中" : ""}`,
    catch_up_rows: fmtInt(scan.catch_up_rows),
    shared_rows: fmtInt(scan.shared_rows),
    queued: fmtInt(scan.queued),
  });

  renderTable(node, run);
}

function renderTable(node, run) {
  const rows = run.earliest || [];
  if (!rows.length) {
    node.table.innerHTML = run.count > 0
      ? `<p class="empty">暂无明细。</p>`
      : `<p class="empty">${run.done ? "未发现越界记录。" : "尚无越界记录。"}</p>`;
    return;
  }
  const q = run.query;
  const parts = [];
  parts.push("<table><thead><tr>");
  parts.push("<th>序号</th><th>时间</th><th>车号</th><th>压力 (kPa)</th><th>越界方向</th><th>备注</th>");
  parts.push("</tr></thead><tbody>");
  for (const row of rows) {
    let dir = "";
    let cls = "";
    if (q.low !== null && row.pressure_kpa < q.low) { dir = "低于下限"; cls = "low"; }
    else if (q.high !== null && row.pressure_kpa > q.high) { dir = "高于上限"; cls = "high"; }
    parts.push("<tr>");
    parts.push(`<td class="num">${row.line}</td>`);
    parts.push(`<td>${row.timestamp}</td>`);
    parts.push(`<td>${row.vehicle}</td>`);
    parts.push(`<td class="num ${cls}">${row.pressure_kpa.toFixed(2)}</td>`);
    parts.push(`<td class="${cls}">${dir}</td>`);
    parts.push(`<td>${row.note || ""}</td>`);
    parts.push("</tr>");
  }
  parts.push("</tbody></table>");
  if (run.count > rows.length) {
    parts.push(`<p class="empty">共 ${run.count} 条越界，此处只列最早 ${rows.length} 条。</p>`);
  }
  node.table.innerHTML = parts.join("");
}

function renderAll(snapshot) {
  renderArchive(snapshot.archive);
  lastRuns = snapshot.runs;

  const seen = new Set();
  for (const run of snapshot.runs) {
    seen.add(run.run_id);
    renderRun(run);
  }
  for (const [id, node] of runNodes) {
    if (!seen.has(id)) {
      node.el.remove();
      runNodes.delete(id);
    }
  }
  if (!snapshot.runs.length) {
    runsEl.innerHTML = '<p class="empty">还没有查询。</p>';
  } else if (runsEl.querySelector(".empty")) {
    runsEl.querySelector(".empty").remove();
  }
}

function anyRunning() {
  return lastRuns.some(r => !r.done && !r.cancelled && !r.error);
}

function scheduleRefresh(ms = 500) {
  if (refreshTimer) return;
  refreshTimer = setTimeout(async () => {
    refreshTimer = null;
    try {
      const snap = await api("/api/state");
      renderAll(snap);
    } catch (err) {
      console.error(err);
    }
    if (anyRunning()) scheduleRefresh(500);
  }, ms);
}

async function refreshNow() {
  const snap = await api("/api/state");
  renderAll(snap);
  if (anyRunning()) scheduleRefresh(500);
}

$("#query-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const vehicle = $("#vehicle").value.trim();
  if (!vehicle) return;
  const low = $("#low").value.trim();
  const high = $("#high").value.trim();
  const btn = ev.target.querySelector("button[type=submit]");
  btn.disabled = true;
  try {
    const run = await api("/api/queries", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        vehicle,
        low: low === "" ? null : low,
        high: high === "" ? null : high,
      }),
    });
    rememberVehicle(vehicle, run);
    await refreshNow();
  } catch (err) {
    alert(`查询失败：${err.message}`);
  } finally {
    btn.disabled = false;
  }
});

function rememberVehicle(vehicle, run) {
  const dl = $("#vehicles");
  if (![...dl.options].some(o => o.value === vehicle)) {
    const opt = document.createElement("option");
    opt.value = vehicle;
    dl.appendChild(opt);
  }
  if (run && run.earliest) {
    for (const row of run.earliest) {
      if (![...dl.options].some(o => o.value === row.vehicle)) {
        const opt = document.createElement("option");
        opt.value = row.vehicle;
        dl.appendChild(opt);
      }
    }
  }
}

delayInput.addEventListener("input", () => {
  delayValue.textContent = `${delayInput.value} ms/行`;
  if (delayTimer) clearTimeout(delayTimer);
  delayTimer = setTimeout(async () => {
    try {
      await api("/api/delay", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ delay_ms: Number(delayInput.value) }),
      });
    } catch (err) {
      console.error(err);
    }
  }, 150);
});

$("#reset").addEventListener("click", async () => {
  if (!confirm("重置演示会清空当前所有查询并从头扫描归档，确定？")) return;
  try {
    const snap = await api("/api/reset", { method: "POST" });
    renderAll(snap);
    if (anyRunning()) scheduleRefresh(500);
  } catch (err) {
    alert(`重置失败：${err.message}`);
  }
});

// Keep the delay slider in sync with the server state on first load.
(async () => {
  try {
    const snap = await api("/api/state");
    renderAll(snap);
    if (typeof snap.delay_ms === "number") {
      delayInput.value = Math.round(snap.delay_ms);
      delayValue.textContent = `${Math.round(snap.delay_ms)} ms/行`;
    }
    if (anyRunning()) scheduleRefresh(500);
  } catch (err) {
    console.error(err);
  }
})();
