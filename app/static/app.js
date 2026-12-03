"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));
const runsEl = $("#runs");
const archiveStatsEl = $("#archive-stats");
const delayInput = $("#delay");
const delayValue = $("#delay-value");
const scenarioSelect = $("#scenario");
const template = $("#run-template");
const diskCardsEl = $("#disk-cards");
const scenarioBannerEl = $("#scenario-banner");
const faultPlanEl = $("#fault-plan");
const chunkGridEl = $("#chunk-grid");
const chunkCountHintEl = $("#chunk-count-hint");
const abnormalEl = $("#abnormal-chunks");
const globalMissingEl = $("#global-missing");

const runNodes = new Map(); // run_id -> {el, ...refs}
const chunkCells = new Map(); // chunk index -> cell element
const manifestChunks = new Map(); // chunk index -> manifest chunk metadata
let manifestVehicles = [];
let lastRuns = [];
let refreshTimer = null;
let delayTimer = null;

function fmtInt(n) {
  return Number(n || 0).toLocaleString("zh-CN");
}

function fmtBytes(n) {
  n = Number(n || 0);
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

function shortSha(sha) {
  return sha ? `${sha.slice(0, 12)}…${sha.slice(-6)}` : "–";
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
    if (dd) {
      dd.textContent = val.text !== undefined ? val.text : val;
      if (val.title) dd.title = val.title;
    }
  }
}

function vehicleChips(vehicles) {
  return (vehicles || []).map((v) =>
    `<button type="button" class="vehicle-chip" data-vehicle="${escapeHtml(v)}">${escapeHtml(v)}</button>`
  ).join("");
}

function escapeHtml(s) {
  return String(s == null ? "" : s).replace(/[&<>"']/g, (c) => (
    { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
  ));
}

function missingChunkList(chunks) {
  if (!chunks || !chunks.length) return "";
  const items = chunks.map((c) => {
    const attempts = (c.attempts || []).map((a) => {
      const cls = a.ok ? "att-ok" : "att-bad";
      const detail = a.ok
        ? `校验通过（${fmtBytes(a.bytes_read)}）`
        : `${escapeHtml(a.error || "校验失败")} · 实读 ${fmtBytes(a.bytes_read)} · ${shortSha(a.sha256)}`;
      return `<li class="${cls}"><b>${a.disk === "A" ? "原盘" : "镜像"}</b>：${detail}</li>`;
    }).join("");
    return `
      <li class="missing-chunk-item">
        <div class="mc-head">块 #${c.index}
          <code>[${c.start}, ${c.end})</code>
          <span class="mc-len">${fmtBytes(c.length || (c.end - c.start))} · ${c.rows} 行</span>
        </div>
        <div class="mc-sha">SHA-256 <code title="${escapeHtml(c.sha256)}">${escapeHtml(c.sha256)}</code></div>
        <div class="mc-vehicles">所含车号：${vehicleChips(c.vehicles)}</div>
        <ul class="mc-attempts">${attempts}</ul>
      </li>`;
  }).join("");
  return `<div class="missing-list"><p class="missing-title">逐笔缺失的块（两盘同块均不可用）：</p><ul>${items}</ul></div>`;
}

function renderArchive(archive, redundancy) {
  const eofText = archive.eof ? "已扫完" : archive.open ? "扫描中" : "未打开";
  const total = (archive.physical_rows || 0) + (archive.replay_rows || 0);
  const disks = (redundancy && redundancy.disks) || [];
  const diskA = disks.find((d) => d.id === "A");
  const diskB = disks.find((d) => d.id === "B");
  setStats(archiveStatsEl, {
    size_bytes: fmtBytes(archive.size_bytes),
    cursor_bytes: {
      text: `${fmtBytes(archive.cursor_bytes)} (${((archive.cursor_bytes / Math.max(1, archive.size_bytes)) * 100).toFixed(0)}%)`,
      title: `游标字节 ${archive.cursor_bytes} / ${archive.size_bytes}`,
    },
    physical_rows: fmtInt(archive.physical_rows),
    replay_rows: fmtInt(archive.replay_rows),
    total_rows: fmtInt(total),
    broadcast_rows: fmtInt(archive.broadcast_rows),
    subscriptions: fmtInt(archive.subscriptions),
    eof_text: eofText,
    disk_a_bytes: { text: fmtBytes(diskA ? diskA.bytes_read : 0), title: `原盘累计实读 ${diskA ? diskA.bytes_read : 0} 字节（含校验不符的坏块读取）` },
    disk_b_bytes: { text: fmtBytes(diskB ? diskB.bytes_read : 0), title: `镜像累计实读 ${diskB ? diskB.bytes_read : 0} 字节（含校验不符的坏块读取）` },
  });
}

function renderDiskCards(red) {
  const disks = (red && red.disks) || [];
  if (!disks.length) { diskCardsEl.innerHTML = ""; return; }
  diskCardsEl.innerHTML = disks.map((d) => `
    <div class="disk-card disk-${d.id.toLowerCase()}">
      <div class="disk-head"><span class="disk-tag">${escapeHtml(d.label)}</span><span class="disk-id">磁盘 ${d.id}</span></div>
      <div class="disk-path" title="${escapeHtml(d.path)}">${escapeHtml(d.path)}</div>
      <div class="disk-bytes">${fmtBytes(d.bytes_read)}</div>
      <dl class="disk-meta">
        <div><dt>读取调用</dt><dd>${fmtInt(d.read_calls)}</dd></div>
        <div><dt>校验通过块</dt><dd>${fmtInt(d.chunks_verified)}</dd></div>
        <div><dt>校验不符</dt><dd class="${d.checksum_failures ? "warn-text" : ""}">${fmtInt(d.checksum_failures)}</dd></div>
        <div><dt>读错误</dt><dd class="${d.read_errors ? "bad-text" : ""}">${fmtInt(d.read_errors)}</dd></div>
      </dl>
    </div>`).join("");
}

function renderScenarioPlan(red) {
  const plan = red && red.plan;
  if (!plan) { scenarioBannerEl.innerHTML = ""; faultPlanEl.innerHTML = ""; return; }
  const labelMap = { staggered: "两盘错开损坏样例", same: "两盘同块损坏样例", healthy: "完好对照样例" };
  const bannerClass = plan.scenario === "same" ? "banner-bad" : plan.scenario === "staggered" ? "banner-warn" : "banner-good";
  scenarioBannerEl.className = `scenario-banner ${bannerClass}`;
  scenarioBannerEl.innerHTML = `
    <strong>${escapeHtml(labelMap[plan.scenario] || plan.scenario)}</strong>
    <span>${escapeHtml(plan.description || "")}</span>
    ${plan.affected_vehicles && plan.affected_vehicles.length ? `<span class="banner-vehicles">涉及车号：${vehicleChips(plan.affected_vehicles)}</span>` : ""}`;

  if (!plan.targets || !plan.targets.length) {
    faultPlanEl.innerHTML = `<p class="hint">本样例未注入损坏：原盘与镜像内容都与完好归档一致。</p>`;
    return;
  }
  faultPlanEl.innerHTML = `
    <p class="fault-title">重置时按清单在副本上注入的确定性损坏（块内逐字节翻转，偏移不变、SHA-256 失配）：</p>
    <ul class="fault-targets">${plan.targets.map((t) => `
      <li class="fault-target ft-${t.disk.toLowerCase()}">
        <span class="disk-tag">${t.disk === "A" ? "原盘" : "镜像"}</span>
        块 <b>#${t.chunk_index}</b> 字节范围 <code>[${t.start}, ${t.end})</code>
        <span class="hint">翻转偏移 ${t.mutated_offset}（0x${t.original_byte.toString(16).padStart(2, "0")}→0x${t.corrupted_byte.toString(16).padStart(2, "0")}）</span>
        <div class="mc-vehicles">清单车号：${vehicleChips(t.vehicles)}</div>
      </li>`).join("")}</ul>`;
}

function ensureChunkGrid(count) {
  if (chunkGridEl.childElementCount === count) return;
  chunkGridEl.innerHTML = "";
  chunkCells.clear();
  const frag = document.createDocumentFragment();
  for (let i = 0; i < count; i++) {
    const cell = document.createElement("button");
    cell.type = "button";
    cell.className = "chunk-cell state-pending";
    cell.dataset.index = String(i);
    cell.textContent = String(i);
    frag.appendChild(cell);
    chunkCells.set(i, cell);
  }
  chunkGridEl.appendChild(frag);
}

function renderChunkGrid(archive, red) {
  const statuses = archive.chunk_status || [];
  const count = (red && red.chunks_total) || statuses.length;
  if (!count) return;
  ensureChunkGrid(count);
  const counts = { served: 0, recovered: 0, missing: 0, pending: 0 };
  for (const st of statuses) {
    const cell = chunkCells.get(st.index);
    if (!cell) continue;
    const state = st.state || "pending";
    counts[state] = (counts[state] || 0) + 1;
    cell.className = `chunk-cell state-${state}`;
    const meta = manifestChunks.get(st.index) || {};
    const veh = (meta.vehicles || []).join("、");
    cell.title = `块 #${st.index} [${meta.start ?? "?"}, ${meta.end ?? "?"}) ${meta.rows ?? st.rows} 行\n` +
      `状态：${stateLabel(state)}${st.source ? ` · 供数磁盘 ${st.source}` : ""}\n车号：${veh}`;
    cell.setAttribute("aria-label", cell.title);
  }
  chunkCountHintEl.textContent =
    `共 ${count} 块 · 原盘直过 ${counts.served} · 镜像补回 ${counts.recovered} · 两盘缺失 ${counts.missing} · 待扫 ${counts.pending}`;

  const abnormal = statuses.filter((s) => s.state === "recovered" || s.state === "missing");
  if (!abnormal.length) {
    abnormalEl.innerHTML = `<p class="hint">尚未出现回退或缺失块（扫描推进后这里列出异常块）。</p>`;
    return;
  }
  abnormalEl.innerHTML = `
    <h3 class="subhead">异常块明细（${abnormal.length}）</h3>
    <ul class="abnormal-list">${abnormal.map((s) => {
      const meta = manifestChunks.get(s.index) || {};
      const stateText = s.state === "recovered"
        ? `原盘校验失败，已用${s.source === "B" ? "镜像" : "原盘"}同块补回`
        : "两盘同块均不可用，已跳过";
      return `<li class="abnormal-item state-${s.state}">
        <b>块 #${s.index}</b> <code>[${meta.start ?? "?"}, ${meta.end ?? "?"})</code>
        <span class="badge ${s.state === "missing" ? "badge-bad" : "badge-warn"}">${stateLabel(s.state)}</span>
        <span class="hint">${escapeHtml(stateText)}</span>
        <div class="mc-vehicles">车号：${vehicleChips(meta.vehicles || [])}</div>
      </li>`;
    }).join("")}</ul>`;
}

function stateLabel(state) {
  return { pending: "待扫描", served: "原盘通过", recovered: "镜像补回", missing: "两盘缺失" }[state] || state;
}

function renderGlobalMissing(red) {
  const missing = (red && red.missing_chunks) || [];
  if (!missing.length) {
    globalMissingEl.innerHTML = "";
    return;
  }
  globalMissingEl.innerHTML = `
    <h3 class="subhead bad-text">两盘同块不可用 · 缺失块逐笔清单（${missing.length}）</h3>
    ${missingChunkList(missing)}`;
}

function renderRedundancy(snapshot) {
  const red = snapshot.redundancy || {};
  renderDiskCards(red);
  renderScenarioPlan(red);
  renderChunkGrid(snapshot.archive || {}, red);
  renderGlobalMissing(red);
}

function ensureRunNode(run) {
  let node = runNodes.get(run.run_id);
  if (node) return node;
  const el = template.content.firstElementChild.cloneNode(true);
  const refs = {
    el,
    title: $(".run-title", el),
    status: $(".run-status", el),
    completeness: $(".run-completeness", el),
    completenessBox: $(".run-completeness-box", el),
    cancel: $(".cancel", el),
    meta: $(".run-meta", el),
    stats: $(".run-stats", el),
    missing: $(".run-missing", el),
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

  if (run.complete === false) {
    node.completeness.textContent = "结果不完整";
    node.completeness.className = "badge run-completeness complete-bad";
    node.completeness.hidden = false;
  } else if (run.done && run.complete === true) {
    node.completeness.textContent = "记录完整";
    node.completeness.className = "badge run-completeness complete-ok";
    node.completeness.hidden = false;
  } else {
    node.completeness.hidden = true;
  }

  const q = run.query;
  node.title.textContent = q.vehicle;
  node.meta.textContent =
    `压力区间 ${fmtBound(q.low)} ~ ${fmtBound(q.high)} · ` +
    `发起于 ${fmtTime(run.added_at)}` +
    (run.finished_at ? ` · 结束于 ${fmtTime(run.finished_at)}` : "");

  if (run.complete === false) {
    const n = run.missing_chunk_count || (run.missing_chunks || []).length;
    node.completenessBox.innerHTML = `
      <div class="incomplete-banner">
        ⚠ 清单显示有 <b>${n}</b> 个含车号 <code>${escapeHtml(q.vehicle)}</code> 的块在两盘上都校验失败/不可读，
        本查询只能统计可用块：<b>越界次数是下界，不是全归档总数</b>；下方最早 20 条也可能因缺块而不完整。
        其余不涉及缺失块的查询结果仍准确。
      </div>`;
    node.missing.innerHTML = missingChunkList(run.missing_chunks || []);
  } else if (run.done) {
    node.completenessBox.innerHTML = `<div class="complete-banner">本车涉及的全部块均已校验通过（原盘或镜像），统计覆盖完整归档。</div>`;
    node.missing.innerHTML = "";
  } else {
    node.completenessBox.innerHTML = "";
    node.missing.innerHTML = "";
  }

  const canCancel = !run.done && !run.cancelled && !run.error;
  node.cancel.disabled = !canCancel;
  node.cancel.style.visibility = canCancel ? "visible" : "hidden";

  const scan = run.scan || {};
  setStats(node.stats, {
    count: fmtInt(run.count),
    rows_seen: fmtInt(run.rows_seen),
    position: `${fmtBytes(scan.position || 0)}${scan.position < (scan.attach_offset || 0) ? " · 补查中" : ""}`,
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
      : `<p class="empty">${run.done ? (run.complete === false ? "可用块中未发现越界记录。" : "未发现越界记录。") : "尚无越界记录。"}</p>`;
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
    parts.push(`<td>${escapeHtml(row.timestamp)}</td>`);
    parts.push(`<td>${escapeHtml(row.vehicle)}</td>`);
    parts.push(`<td class="num ${cls}">${Number(row.pressure_kpa).toFixed(2)}</td>`);
    parts.push(`<td class="${cls}">${dir}</td>`);
    parts.push(`<td>${escapeHtml(row.note || "")}</td>`);
    parts.push("</tr>");
  }
  parts.push("</tbody></table>");
  if (run.count > rows.length) {
    parts.push(`<p class="empty">可用块中共 ${run.count} 条越界，此处只列最早 ${rows.length} 条。</p>`);
  }
  if (run.complete === false) {
    parts.push(`<p class="empty incomplete-note">注意：以上为缺块情况下的部分最早明细，不保证是全归档最早 20 条。</p>`);
  }
  node.table.innerHTML = parts.join("");
}

function renderAll(snapshot) {
  renderArchive(snapshot.archive || {}, snapshot.redundancy || {});
  renderRedundancy(snapshot);
  if (snapshot.manifest && Array.isArray(snapshot.manifest.vehicles)) {
    manifestVehicles = snapshot.manifest.vehicles;
    populateVehicleList();
  }
  lastRuns = snapshot.runs || [];

  const seen = new Set();
  for (const run of lastRuns) {
    seen.add(run.run_id);
    renderRun(run);
  }
  for (const [id, node] of runNodes) {
    if (!seen.has(id)) {
      node.el.remove();
      runNodes.delete(id);
    }
  }
  if (!lastRuns.length) {
    runsEl.innerHTML = '<p class="empty">还没有查询。</p>';
  } else if (runsEl.querySelector(".empty")) {
    runsEl.querySelector(".empty").remove();
  }
}

function populateVehicleList() {
  const dl = $("#vehicles");
  const existing = new Set([...dl.options].map((o) => o.value));
  for (const v of manifestVehicles) {
    if (!existing.has(v)) {
      const opt = document.createElement("option");
      opt.value = v;
      dl.appendChild(opt);
      existing.add(v);
    }
  }
}

function anyRunning() {
  return lastRuns.some((r) => !r.done && !r.cancelled && !r.error);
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
  if (![...dl.options].some((o) => o.value === vehicle)) {
    const opt = document.createElement("option");
    opt.value = vehicle;
    dl.appendChild(opt);
  }
  if (run && run.earliest) {
    for (const row of run.earliest) {
      if (![...dl.options].some((o) => o.value === row.vehicle)) {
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
  const scenario = scenarioSelect.value;
  const label = scenarioSelect.selectedOptions[0].textContent;
  if (!confirm(`将按「${label}」重建原盘与镜像两份副本，清空当前所有查询并从头扫描。确定重置？`)) return;
  const btn = $("#reset");
  btn.disabled = true;
  try {
    const snap = await api("/api/reset", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ scenario }),
    });
    scenarioSelect.value = snap.scenario || scenario;
    runNodes.forEach((node) => node.el.remove());
    runNodes.clear();
    renderAll(snap);
    if (anyRunning()) scheduleRefresh(500);
    else scheduleRefresh(300); // one extra poll to let the idle state settle
  } catch (err) {
    alert(`重置失败：${err.message}`);
  } finally {
    btn.disabled = false;
  }
});

// Clicking a vehicle chip fills the query box.
document.addEventListener("click", (ev) => {
  const chip = ev.target.closest(".vehicle-chip");
  if (!chip) return;
  const input = $("#vehicle");
  input.value = chip.dataset.vehicle || chip.textContent.trim();
  input.focus();
  input.scrollIntoView({ behavior: "smooth", block: "center" });
});

async function loadManifestChunks() {
  try {
    const body = await api("/api/manifest");
    for (const c of body.manifest.chunks || []) manifestChunks.set(c.index, c);
  } catch (err) {
    console.error("manifest load failed", err);
  }
}

// Keep the delay slider in sync with the server state on first load.
(async () => {
  await loadManifestChunks();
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
