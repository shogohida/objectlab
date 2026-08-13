const state = {
  nodes: [], // [{id, up}]
  config: { n: 3, w: 2, r: 2 },
  lastPrefList: [], // node IDs highlighted from the most recent put/get
  lastAcked: [],
};

const SVG_NS = "http://www.w3.org/2000/svg";
const CX = 150;
const CY = 150;
const RADIUS = 105;

async function api(path, opts) {
  const res = await fetch(path, opts);
  const body = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, body };
}

function nodePosition(i, total) {
  const angle = (2 * Math.PI * i) / Math.max(total, 1) - Math.PI / 2;
  return [CX + RADIUS * Math.cos(angle), CY + RADIUS * Math.sin(angle)];
}

function renderRing() {
  const svg = document.getElementById("ring-svg");
  svg.innerHTML = "";
  const total = state.nodes.length;

  const track = document.createElementNS(SVG_NS, "circle");
  track.setAttribute("cx", CX);
  track.setAttribute("cy", CY);
  track.setAttribute("r", RADIUS);
  track.setAttribute("fill", "none");
  track.setAttribute("stroke", "var(--edge)");
  track.setAttribute("stroke-width", "1.5");
  svg.appendChild(track);

  state.nodes.forEach((node, i) => {
    const [x, y] = nodePosition(i, total);
    const highlighted = state.lastPrefList.includes(node.id);
    const acked = state.lastAcked.includes(node.id);

    const circle = document.createElementNS(SVG_NS, "circle");
    circle.setAttribute("cx", x);
    circle.setAttribute("cy", y);
    circle.setAttribute("r", highlighted ? 14 : 11);
    circle.setAttribute(
      "fill",
      !node.up ? "var(--bad)" : highlighted ? (acked ? "var(--accent)" : "var(--warn)") : "var(--good)",
    );
    circle.setAttribute("stroke", highlighted ? "var(--text)" : "none");
    circle.setAttribute("stroke-width", "2");
    circle.style.cursor = "pointer";
    circle.addEventListener("click", () => toggleNode(node));
    svg.appendChild(circle);

    const label = document.createElementNS(SVG_NS, "text");
    label.setAttribute("x", x);
    label.setAttribute("y", y - 16);
    label.setAttribute("text-anchor", "middle");
    label.setAttribute("class", "node-label");
    label.textContent = node.id;
    svg.appendChild(label);
  });

  document.getElementById("ring-note").innerHTML =
    `<b>${total}</b> storage nodes · replication N=<b>${state.config.n}</b>, ` +
    `write quorum W=<b>${state.config.w}</b>, read quorum R=<b>${state.config.r}</b>`;
}

async function refreshRing() {
  const { body } = await api("/api/ring");
  state.nodes = body.nodes || [];
  state.config = { n: body.n, w: body.w, r: body.r };
  renderRing();
}

async function toggleNode(node) {
  const action = node.up ? "fail" : "recover";
  await api(`/api/nodes/${encodeURIComponent(node.id)}/${action}`, { method: "POST" });
  await refreshRing();
}

function renderOpMetrics(elId, label, resp) {
  const el = document.getElementById(elId);
  const quorumClass = resp.quorumMet ? "good" : "bad";
  el.innerHTML = `
    <div class="row"><span class="k">Contacted</span><span class="v">${(resp.contacted || []).join(", ") || "—"}</span></div>
    <div class="row"><span class="k">Acked</span><span class="v ${quorumClass}">${(resp.acked || []).join(", ") || "—"} (${(resp.acked || []).length}/${resp.required} required)</span></div>
    <div class="row"><span class="k">Quorum met</span><span class="v ${quorumClass}">${resp.quorumMet ? "yes" : "no"}</span></div>
    <div class="row"><span class="k">Elapsed</span><span class="v">${(resp.elapsedUs || 0).toLocaleString()} µs</span></div>
    ${resp.error ? `<div class="row"><span class="k">Error</span><span class="v bad">${resp.error}</span></div>` : ""}
  `;
}

async function put() {
  const key = document.getElementById("put-key").value.trim();
  const value = document.getElementById("put-value").value;
  if (!key) return;

  const { body } = await api(`/api/objects/${encodeURIComponent(key)}`, {
    method: "PUT",
    body: value,
  });

  state.lastPrefList = body.contacted || [];
  state.lastAcked = body.acked || [];
  await refreshRing();
  renderOpMetrics("put-metrics", "Put", body);
}

async function get() {
  const key = document.getElementById("get-key").value.trim();
  if (!key) return;

  const { body } = await api(`/api/objects/${encodeURIComponent(key)}`);

  state.lastPrefList = body.contacted || [];
  state.lastAcked = body.acked || [];
  await refreshRing();

  document.getElementById("get-value").textContent =
    body.value !== undefined && body.value !== "" ? body.value : body.error ? `(${body.error})` : "(empty)";
  renderOpMetrics("get-metrics", "Get", body);
}

function setRemapBar(kind, moved, total) {
  const pct = total > 0 ? Math.max(2, (moved / total) * 100) : 2;
  document.getElementById(`bar-${kind}`).style.width = pct + "%";
  document.getElementById(`moved-${kind}`).textContent = `${moved} / ${total} keys moved`;
}

async function addNode() {
  const nextId = `node-${state.nodes.length + 1}`;
  const { body } = await api("/api/nodes", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ id: nextId }),
  });

  setRemapBar("consistent", body.moved || 0, body.totalKeys || 0);
  setRemapBar("naive", body.naiveMoved || 0, body.totalKeys || 0);
  await refreshRing();
}

document.getElementById("put-btn").addEventListener("click", put);
document.getElementById("get-btn").addEventListener("click", get);
document.getElementById("add-node-btn").addEventListener("click", addNode);

refreshRing();
