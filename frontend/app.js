/* Single-page dashboard. Talks only to the FastAPI backend (never to Kafka). Every value shown comes from the API;
   missing measurements are shown as "n/a", never invented. */
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
const fmt = (v, d = 0) => (v === null || v === undefined ? "n/a" : Number(v).toLocaleString(undefined, {maximumFractionDigits: d}));
const hhmmss = (iso) => (iso ? new Date(iso).toLocaleTimeString() : "");
const api = async (path, opts) => { const r = await fetch("/api" + path, opts); if (!r.ok) throw new Error(path + " " + r.status); return r.json(); };
const PRI = {High: "#c0392b", Medium: "#e1a100", Low: "#4a8f5c"};
const STRESS = {Overloaded: "#7b1e1e", Critical: "#c0392b", High: "#e1a100", Moderate: "#9aa84a", Low: "#4a8f5c"};
let view = "ops", selectedTrace = null, selectedOrch = null, selectedReq = null;

// ---------------------------------------------------------------- navigation
document.querySelectorAll("nav button").forEach((b) => b.onclick = () => {
  view = b.dataset.view;
  document.querySelectorAll("nav button").forEach((x) => x.classList.toggle("active", x === b));
  for (const v of ["ops", "stream", "agents"]) $("#view-" + v).hidden = v !== view;
  if (view === "ops") setTimeout(() => map.invalidateSize(), 50);
  refresh();
});
const cards = (el, items) => { $(el).innerHTML = items.map(([l, v]) => `<div class="card"><b>${esc(v)}</b><span>${esc(l)}</span></div>`).join(""); };

// ---------------------------------------------------------------- charts
const charts = {};
function chart(id, cfg) {
  if (charts[id]) { charts[id].data = cfg.data; charts[id].update("none"); return; }
  cfg.options = {animation: false, plugins: {legend: {display: cfg.legend ?? false}}, ...(cfg.options || {})};
  charts[id] = new Chart($("#" + id), cfg);
}

// ---------------------------------------------------------------- map
const map = L.map("map").setView([12.9716, 77.5946], 12);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {attribution: "© OpenStreetMap contributors", maxZoom: 18}).addTo(map);
const layers = {request: L.layerGroup().addTo(map), tank: L.layerGroup().addTo(map), sensor: L.layerGroup()};
$("#lay-req").onchange = (e) => e.target.checked ? layers.request.addTo(map) : map.removeLayer(layers.request);
$("#lay-tank").onchange = (e) => e.target.checked ? layers.tank.addTo(map) : map.removeLayer(layers.tank);
$("#lay-sen").onchange = (e) => { e.target.checked ? layers.sensor.addTo(map) : map.removeLayer(layers.sensor); refreshOps(); };

async function refreshMap() {
  const g = await api("/ops/map?sensors=" + $("#lay-sen").checked);
  Object.values(layers).forEach((l) => l.clearLayers());
  for (const f of g.features) {
    const p = f.properties, [lon, lat] = f.geometry.coordinates;
    if (p.layer === "request") {
      const m = L.circleMarker([lat, lon], {radius: 4 + (p.severity || 0) * 0.5, color: PRI[p.priority_category] || "#888", fillOpacity: 0.7, weight: 1});
      m.bindTooltip(`${p.event_id} ${p.event_type} (${p.priority_category || "unscored"})`).on("click", () => showRequest(p.event_id));
      m.addTo(layers.request);
    } else if (p.layer === "tank") {
      L.circleMarker([lat, lon], {radius: 7, color: STRESS[p.stress_level] || "#555", fillColor: STRESS[p.stress_level] || "#555", fillOpacity: 0.5, weight: 2})
        .bindTooltip(`${p.tank_id}: stress ${fmt(p.stress_score, 0)} (${p.stress_level}), utilisation ${fmt(p.utilization_percent, 0)}% [synthetic]`).addTo(layers.tank);
    } else if (p.layer === "sensor") {
      L.circleMarker([lat, lon], {radius: 2, color: "#2c5aa0", weight: 1}).bindTooltip(`${p.sensor_type} ${fmt(p.value, 1)} [synthetic]`).addTo(layers.sensor);
    }
  }
}

async function showRequest(id) {
  selectedReq = id;
  const d = await api("/ops/requests/" + encodeURIComponent(id));
  const e = d.event;
  let html = `<b>${esc(e.event_id)}</b> ${esc(e.event_type)} <span class="tag">${esc(e.data_source)}</span><br>
    severity ${esc(e.severity)} · status ${esc(e.status)} · <span class="${esc(e.priority_category)}">${esc(e.priority_category || "unscored")} ${fmt(e.priority_score, 1)}</span>
    <p>${esc(e.description)}</p>`;
  if (d.priority_breakdown) {
    html += "<h2>Priority breakdown</h2>" + d.priority_breakdown.map((b) =>
      `<div>${esc(b.component)} (w ${b.weight}) <span class="bar" style="width:${Math.max(0, Math.min(100, b.score || 0))}px"></span> ${fmt(b.score, 0)}</div>`).join("");
    html += `<h2>Geospatial features</h2><div class="muted">nearest hospital ${fmt(e.nearest_hospital_m)} m · school ${fmt(e.nearest_school_m)} m · tank ${fmt(e.nearest_tank_m)} m<br>
      roads ≤500 m: ${fmt(e.nearby_road_count)} · facilities ≤1 km: ${fmt(e.nearby_facility_count)} · other requests ≤500 m: ${fmt(e.nearby_request_count)}<br>
      traffic avg ${fmt(e.traffic_avg, 1)} (${fmt(e.traffic_count)}) · water pressure ${fmt(e.water_pressure_avg, 1)} (${fmt(e.water_pressure_count)})</div>`;
  }
  const a = d.agent;
  if (a && a.orchestration.final) {
    const r = a.orchestration.final.recommendation;
    html += `<h2>Agent recommendation</h2><b>${esc(r.decision)}</b> ${Object.entries(a.orchestration.final.reasoning).map(([k, v]) => `<span class="tag ${esc(v)}">${esc(k)}: ${esc(v)}</span>`).join(" ")}
      <p>${esc(r.summary || r.rationale || "")}</p><a href="#" id="to-orch">Open full agent timeline</a>`;
  } else html += `<h2>Agent recommendation</h2><span class="muted">${a ? "orchestration " + esc(a.orchestration.status) : "none (only High-priority open requests are sent to the agents)"}</span>`;
  $("#req-detail").innerHTML = html;
  const link = $("#to-orch"); if (link) link.onclick = (ev) => { ev.preventDefault(); selectedOrch = id; document.querySelector('[data-view="agents"]').click(); };
}

// ---------------------------------------------------------------- Urban Operations
async function refreshOps() {
  const [s, hp, ev] = await Promise.all([api("/ops/summary"), api("/ops/high-priority?limit=30"), api("/stream/events?limit=40")]);
  cards("#ops-cards", [["events stored", fmt(s.total)], ["requests", fmt(s.by_category.REQUEST || 0)], ["sensor readings", fmt(s.by_category.SENSOR || 0)],
    [`severity ≥ ${s.high_severity.threshold}`, fmt(s.high_severity.count)], ["High priority", fmt(s.by_priority.High || 0)],
    ["avg latency ms", fmt(s.latency_ms.avg, 1)], ["agent jobs queued", fmt(s.agent_jobs.queued)]]);
  $("#feed tbody").innerHTML = ev.events.map((e) => `<tr data-id="${esc(e.id)}"><td>${hhmmss(e.ts)}</td><td>${esc(e.id)}</td><td>${esc(e.event_type || e.status)}</td>
    <td>${e.severity ?? fmt(e.value, 1)}</td><td class="${esc(e.priority_category)}">${e.priority_score != null ? fmt(e.priority_score, 0) : ""}</td></tr>`).join("");
  $("#feed tbody").querySelectorAll("tr").forEach((tr) => tr.onclick = () => showRequest(tr.dataset.id).catch(() => {}));
  $("#highlist tbody").innerHTML = hp.requests.map((r) => `<tr data-id="${esc(r.event_id)}"><td>${esc(r.event_id)}</td><td>${esc(r.event_type)}</td>
    <td class="High">${fmt(r.priority_score, 1)}</td><td>${esc(r.agent_status || (r.status === "Resolved" ? "resolved" : "pending"))}</td></tr>`).join("");
  $("#highlist tbody").querySelectorAll("tr").forEach((tr) => tr.onclick = () => showRequest(tr.dataset.id));
  chart("ch-type", {type: "bar", data: {labels: Object.keys(s.by_type), datasets: [{data: Object.values(s.by_type), backgroundColor: "#2c5aa0"}]}, options: {indexAxis: "y"}});
  chart("ch-time", {type: "line", data: {labels: s.events_over_time.series.map((p) => hhmmss(p.t)), datasets: [{data: s.events_over_time.series.map((p) => p.count), borderColor: "#2c5aa0", pointRadius: 0}]}});
  await refreshMap();
}

// ---------------------------------------------------------------- Stream Processing
const STATE_CLASS = (s) => (s === "up" ? "running" : ["running", "idle", "finished", "stopped", "not_started"].includes(s) ? s : s === "paused" ? "paused" : "offline");
async function refreshStream() {
  const [m, ev, lag] = await Promise.all([api("/stream/metrics"), api("/stream/events?limit=60"), api("/stream/lag-history")]);
  const c = m.components, st = m.stage_counts, node = (title, n, state, extra = "") =>
    `<div class="node ${STATE_CLASS(state || "")}"><b>${esc(title)}</b><span class="n">${fmt(n)}</span><div class="st">${esc(state || "")} ${esc(extra)}</div></div>`;
  const kafka = m.kafka.available;
  $("#pipeline").innerHTML = [
    node("Producer", m.produced, c.producer.state, "sent"),
    node("Kafka topic", kafka ? m.kafka.events.messages : null, kafka ? "up" : "unreachable", kafka ? `lag ${m.lag}` : ""),
    node("Consumer", m.consumed, c.consumer.state, "consumed"),
    node("Geospatial processing", st.ENRICHED || 0, c.consumer.state, "enriched"),
    node("Priority calculation", st.PRIORITISED || 0, c.consumer.state, "scored"),
    node("Database", m.processed, "up", "stored"),
    node("Agent orchestration", st.AGENTS_COMPLETE || 0, c.agent_worker.state, `${st.AGENTS_QUEUED || 0} queued`)]
    .join('<span class="arrow">→</span>');
  cards("#stream-cards", [["produced", fmt(m.produced)], ["consumed", fmt(m.consumed)], ["processed", fmt(m.processed)],
    ["rejected (validation)", fmt(m.rejected)], ["failed (processing)", fmt(m.failures)], ["lag", fmt(m.lag)], ["DLQ messages", fmt(m.dlq_size)],
    ["events/s (10 s)", fmt(m.throughput_eps.last_10s, 2)], ["events/s (60 s)", fmt(m.throughput_eps.last_60s, 2)],
    ["latency avg ms", fmt(m.latency_ms.avg, 1)], ["latency p95 ms", fmt(m.latency_ms.p95, 1)], ["latency max ms", fmt(m.latency_ms.max, 1)]]);
  const ps = $("#pause-state"); ps.textContent = m.consumer_paused ? "pause requested · consumer " + c.consumer.state : "consumer " + c.consumer.state;
  ps.className = "pill " + (m.consumer_paused ? "off" : "on");
  $("#lag-note").textContent = kafka ? "" : "Kafka unreachable: " + (m.kafka.reason || "") + " (lag cannot be measured)";
  chart("ch-lag", {type: "line", data: {labels: lag.samples.map((s) => hhmmss(s.ts)), datasets: [{label: "lag", data: lag.samples.map((s) => s.lag), borderColor: "#c0392b", pointRadius: 0}]}});
  $("#events tbody").innerHTML = ev.events.map((e) => `<tr data-id="${esc(e.trace_key)}"><td>${hhmmss(e.ts)}</td><td>${esc(e.id)}</td><td>${esc(e.event_type || "")}</td>
    <td>${esc(e.status)}${e.reason ? ` <span class="muted" title="${esc(e.reason)}">(why?)</span>` : ""}</td><td>${e.latency_ms != null ? fmt(e.latency_ms, 1) + " ms" : ""}</td></tr>`).join("");
  $("#events tbody").querySelectorAll("tr").forEach((tr) => tr.onclick = () => { selectedTrace = tr.dataset.id; showTrace(); });
}
async function showTrace() {
  if (!selectedTrace) return;
  $("#trace-id").textContent = selectedTrace;
  try {
    const t = await api("/stream/events/" + encodeURIComponent(selectedTrace) + "/trace");
    const max = Math.max(...t.stages.map((s) => s.since_start_ms), 1);
    $("#trace").innerHTML = t.stages.map((s) => `<div>${esc(s.stage)} <span class="muted">${hhmmss(s.ts)}.${esc(s.ts.slice(20, 23))} +${fmt(s.since_previous_ms, 1)} ms</span>
      <div><span class="bar" style="width:${(s.since_start_ms / max) * 100}%"></span></div><span class="muted">${esc(s.detail || "")}</span></div>`).join("") + `<b>total ${fmt(t.total_ms, 1)} ms</b>`;
  } catch { $("#trace").textContent = "No trace stored for this message."; }
}
$("#btn-pause").onclick = () => api("/stream/consumer/pause", {method: "POST"}).then(refreshStream);
$("#btn-resume").onclick = () => api("/stream/consumer/resume", {method: "POST"}).then(refreshStream);
$("#btn-apause").onclick = () => api("/agents/worker/pause", {method: "POST"}).then(refreshAgents);
$("#btn-aresume").onclick = () => api("/agents/worker/resume", {method: "POST"}).then(refreshAgents);

// ---------------------------------------------------------------- Agent Collaboration
async function refreshAgents() {
  const o = await api("/agents/orchestrations?limit=50");
  const mix = o.reasoning_mix;
  cards("#agent-cards", [["queued", o.jobs.queued], ["running", o.jobs.running], ["done", o.jobs.done], ["failed", o.jobs.failed],
    ...Object.entries(mix).map(([k, v]) => ["runs: " + k, v])]);
  $("#orchs tbody").innerHTML = o.orchestrations.map((r) => `<tr data-id="${esc(r.event_id)}"><td>${esc(r.event_id)}</td><td>${esc(r.event_type)}</td>
    <td>${fmt(r.priority_score, 1)}</td><td>${esc(r.agents.join(", "))}</td><td>${esc(r.status)}</td></tr>`).join("");
  $("#orchs tbody").querySelectorAll("tr").forEach((tr) => tr.onclick = () => { selectedOrch = tr.dataset.id; showOrch(); });
  if (selectedOrch) showOrch();
}
const json = (x) => `<pre>${esc(JSON.stringify(x, null, 1))}</pre>`;
async function showOrch() {
  $("#orch-id").textContent = selectedOrch;
  let d; try { d = await api("/agents/orchestrations/" + encodeURIComponent(selectedOrch)); } catch { $("#orch-detail").textContent = "No orchestration for this event."; return; }
  const o = d.orchestration, route = o.routing || {selected: [], skipped: []};
  let h = `<div>status <b>${esc(o.status)}</b> · ${fmt(o.duration_ms)} ms ${o.error ? `· <span class="High">${esc(o.error)}</span>` : ""}</div><h2>Routing</h2>`;
  h += route.selected.map((s) => `<div>✔ <b>${esc(s.agent)}</b> — ${esc(s.reason)}</div>`).join("");
  h += route.skipped.map((s) => `<div class="skip">✘ ${esc(s.agent)} — ${esc(s.reason)}</div>`).join("");
  for (const r of d.runs) {
    const steps = d.steps.filter((s) => s.run_id === r.run_id);
    h += `<div class="run"><h3>${esc(r.agent)} <span class="tag ${esc(r.reasoning)}">${esc(r.reasoning || r.status)}</span>
      <span class="muted">${esc(r.status)} · ${fmt(r.duration_ms)} ms · ${r.llm_calls} Gemini call(s) ${r.model ? "· " + esc(r.model) : ""}</span></h3>${r.error ? `<div class="High">${esc(r.error)}</div>` : ""}`;
    h += steps.map((s) => `<div class="step ${esc(s.kind)}"><span class="muted">${hhmmss(s.ts)}</span> <b>${esc(s.kind)}</b> ${esc(s.name)} ${s.duration_ms != null ? `<span class="muted">${fmt(s.duration_ms, 1)} ms</span>` : ""}
      <details><summary>details</summary>${json(s.payload)}</details></div>`).join("");
    h += `<details open><summary>${r.role === "coordinator" ? "final plan" : "finding and evidence"}</summary>${json(r.output)}</details></div>`;
  }
  const orchSteps = d.steps.filter((s) => !s.run_id);
  h += "<h2>Orchestration timeline</h2>" + orchSteps.map((s) => `<div class="step ${esc(s.kind)}"><span class="muted">${hhmmss(s.ts)}</span> <b>${esc(s.kind)}</b> ${esc(s.name)}</div>`).join("");
  if (o.final) h += `<h2>Final recommendation</h2>${json(o.final.recommendation)}<div class="muted">reasoning: ${esc(JSON.stringify(o.final.reasoning))}${o.final.synthetic_data ? " · synthetic data" : ""}</div>`;
  $("#orch-detail").innerHTML = h;
}

// ---------------------------------------------------------------- refresh loop and live updates
async function refresh() {
  try { await ({ops: refreshOps, stream: refreshStream, agents: refreshAgents}[view])(); if (view === "stream") await showTrace(); } catch (e) { console.warn(e); }
}
let pending = null;
const debounced = () => { clearTimeout(pending); pending = setTimeout(refresh, 400); };
function connectLive() {
  const es = new EventSource("/api/live");
  const pill = $("#live");
  es.onopen = () => { pill.textContent = "live: connected"; pill.className = "pill on"; };
  es.onerror = () => { pill.textContent = "live: reconnecting"; pill.className = "pill off"; };
  for (const k of ["events", "components", "orchestrations"]) es.addEventListener(k, debounced);
}
// ?nolive turns off the Server-Sent Events connection (the 5 s poll still runs), e.g. for headless screenshots;
// ?view=stream|agents opens that view directly.
const params = new URLSearchParams(location.search);
if (params.has("nolive")) { $("#live").textContent = "live: off (polling)"; } else connectLive();
if (params.get("event")) { selectedOrch = selectedTrace = params.get("event"); setTimeout(() => showRequest(params.get("event")).catch(() => {}), 0); }
if (params.get("view")) setTimeout(() => document.querySelector(`[data-view="${params.get("view")}"]`)?.click(), 0);
setInterval(refresh, 5000);     // also polls, so lag and throughput stay current even with no new events
refresh();
