/* Control room: polls Prometheus, the inference servers and the load generator
 * (all proxied by nginx on this origin) and renders the live view. */
"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const { svgEl, htmlEl } = Charts;
const REDUCED_MOTION = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

const state = {
  window: 300,
  preset: "realistic",
  totalRps: 0,
  hitRps: 0,
  routes: { small: 0, large: 0 },
  replicas: [],          // [{instance, name, rps}]
  breakers: { small: 0, large: 0 },
  llm: { small: null, large: null },
  tokens: { small: 0, large: 0 },
  ttftP99: { small: null, large: null },
  gen: null,
  seenEvents: new Set(),
};

// ------------------------------------------------------------- formatting
const fmt = {
  num(v, digits = 1) {
    if (v == null || !isFinite(v)) return "–";
    if (Math.abs(v) >= 1000) return Math.round(v).toLocaleString();
    return v.toLocaleString(undefined, { maximumFractionDigits: digits, minimumFractionDigits: 0 });
  },
  rate: (v) => (v == null ? "–" : `${fmt.num(v, v < 10 ? 1 : 0)}/s`),
  ms(v) {
    if (v == null || !isFinite(v)) return "–";
    return v >= 1000 ? `${(v / 1000).toFixed(v >= 10000 ? 1 : 2)} s` : `${Math.round(v)} ms`;
  },
  pct: (v) => (v == null || !isFinite(v) ? "–" : `${v.toFixed(v < 10 && v > 0 ? 1 : 0)}%`),
  usd(v) {
    if (v == null || !isFinite(v)) return "–";
    if (v === 0) return "$0";
    if (v < 0.01) return `$${v.toFixed(5)}`;
    return `$${v.toFixed(v < 1 ? 3 : 2)}`;
  },
};

// ------------------------------------------------------------------ theme
(function initTheme() {
  let saved = null;
  try { saved = localStorage.getItem("theme"); } catch { /* storage unavailable */ }
  const fromUrl = new URLSearchParams(location.search).get("theme");  // e.g. ?theme=light for screenshots
  if (fromUrl) saved = fromUrl;
  if (saved === "light" || saved === "dark") document.documentElement.dataset.theme = saved;
  $("#theme-toggle").addEventListener("click", () => {
    const current = document.documentElement.dataset.theme
      || (window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
    const next = current === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem("theme", next); } catch { /* ignore */ }
  });
  $("#grafana-link").href = `${location.protocol}//${location.hostname}:3001`;
})();

// ------------------------------------------------------------- HTTP utils
async function getJSON(url, opts) {
  const r = await fetch(url, opts);
  if (!r.ok) throw new Error(`${url} -> ${r.status}`);
  return r.json();
}
function postJSON(url, body) {
  return getJSON(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body || {}) });
}
const parseVal = (s) => { const v = parseFloat(s); return isFinite(v) ? v : null; };

async function promInstant(query) {
  const j = await getJSON(`/prom/api/v1/query?${new URLSearchParams({ query })}`);
  return j.data.result.map((r) => ({ metric: r.metric, value: parseVal(r.value[1]) }));
}

function rangeParams() {
  const step = state.window <= 300 ? 2 : 6;
  const end = Math.floor(Date.now() / 1000 / step) * step;
  const start = end - state.window;
  const t = [];
  for (let ts = start; ts <= end; ts += step) t.push(ts);
  return { start, end, step, t };
}

async function promRange(query, rp) {
  const params = new URLSearchParams({ query, start: rp.start, end: rp.end, step: rp.step });
  const j = await getJSON(`/prom/api/v1/query_range?${params}`);
  return j.data.result.map((r) => {
    const byTs = new Map(r.values.map(([ts, v]) => [Math.round(ts), parseVal(v)]));
    return { metric: r.metric, values: rp.t.map((ts) => (byTs.has(ts) ? byTs.get(ts) : null)) };
  });
}

// Combine several result series into one array per label value.
function groupSeries(results, label, mapKey = (k) => k) {
  const out = {};
  for (const r of results) {
    const key = mapKey(r.metric[label]);
    if (!key) continue;
    if (!out[key]) out[key] = r.values.slice();
    else out[key] = out[key].map((v, i) => (v == null && r.values[i] == null ? null : (v || 0) + (r.values[i] || 0)));
  }
  return out;
}
const sumArrays = (arrays, n) => Array.from({ length: n }, (_, i) => {
  let any = false; let s = 0;
  for (const a of arrays) if (a && a[i] != null) { s += a[i]; any = true; }
  return any ? s : null;
});
const lastVal = (arr) => { if (!arr) return null; for (let i = arr.length - 1; i >= 0; i--) if (arr[i] != null) return arr[i]; return null; };

// ----------------------------------------------------------------- charts
const charts = {
  latency: new Charts.TimeSeriesChart($("#chart-latency"), {
    title: "Chat latency",
    subtitle: "Gateway end-to-end, all replicas",
    series: [
      { key: "p50", name: "p50", color: "var(--s1)" },
      { key: "p95", name: "p95", color: "var(--s3)" },
      { key: "p99", name: "p99", color: "var(--s2)" },
    ],
    format: fmt.ms,
    axisFormat: (v) => (v >= 1000 ? `${(v / 1000).toFixed(v >= 10000 ? 0 : 1)}s` : `${Math.round(v)}ms`),
  }),
  outcomes: new Charts.TimeSeriesChart($("#chart-outcomes"), {
    title: "Request outcomes",
    subtitle: "Requests per second by result",
    stacked: true,
    series: [
      { key: "ok", name: "Success", color: "var(--good)" },
      { key: "limited", name: "Rate-limited 429", color: "var(--warning)" },
      { key: "error", name: "Server error 5xx", color: "var(--critical)" },
    ],
    format: (v) => `${fmt.num(v)}/s`,
    axisFormat: (v) => fmt.num(v, 0),
  }),
  cache: new Charts.TimeSeriesChart($("#chart-cache"), {
    title: "Cache lookups",
    subtitle: "Where answers came from, per second",
    stacked: true,
    series: [
      { key: "exact_hit", name: "Exact hit", color: "var(--s1)" },
      { key: "semantic_hit", name: "Semantic hit", color: "var(--s2)" },
      { key: "coalesced", name: "Coalesced", color: "var(--s3)" },
      { key: "miss", name: "Miss → LLM", color: "var(--muted)" },
    ],
    format: (v) => `${fmt.num(v)}/s`,
    axisFormat: (v) => fmt.num(v, 0),
  }),
  tokens: new Charts.TimeSeriesChart($("#chart-tokens"), {
    title: "Tokens generated",
    subtitle: "Output tokens per second per model",
    series: [
      { key: "small", name: "small", color: "var(--s1)" },
      { key: "large", name: "large", color: "var(--s2)" },
    ],
    format: (v) => `${fmt.num(v, 0)} tok/s`,
    axisFormat: (v) => fmt.num(v, 0),
  }),
  ttft: new Charts.TimeSeriesChart($("#chart-ttft"), {
    title: "Time to first token · p99",
    subtitle: "Queueing + prefill inside each GPU",
    series: [
      { key: "small", name: "small", color: "var(--s1)" },
      { key: "large", name: "large", color: "var(--s2)" },
    ],
    format: fmt.ms,
    axisFormat: (v) => (v >= 1000 ? `${(v / 1000).toFixed(1)}s` : `${Math.round(v)}ms`),
  }),
  tiers: new Charts.TimeSeriesChart($("#chart-tiers"), {
    title: "Paid vs free under load",
    subtitle: "Success rate per customer tier. Paid is scheduled first and has reserved queue capacity",
    series: [
      { key: "paid", name: "Paid tier", color: "var(--s1)" },
      { key: "free", name: "Free tier", color: "var(--s2)" },
    ],
    format: (v) => `${v.toFixed(1)}%`,
    axisFormat: (v) => `${Math.round(v)}%`,
    yMax: 100,
    emptyText: "Start traffic to compare tiers…",
  }),
  replicas: new Charts.BarChart($("#chart-replicas"), {
    title: "Load across gateway replicas",
    subtitle: "nginx least-connections, requests per second",
    format: (v) => `${fmt.num(v)}/s`,
    unit: "req/s",
    nameHeader: "Replica",
    color: "var(--s1)",
    emptyText: "Discovering replicas…",
  }),
};

// ------------------------------------------------------------------- KPIs
function setKpi(name, value, unit, sub, series, critical = false) {
  const tile = $(`.kpi[data-kpi="${name}"]`);
  $(".kpi-value span", tile).textContent = value;
  $(".kpi-value small", tile).textContent = unit;
  $(".kpi-sub", tile).textContent = sub;
  tile.dataset.state = critical ? "critical" : "";
  Charts.sparkline($(".spark", tile), series);
}

const Q = {
  outcomes: 'sum by (status) (rate(gateway_requests_total{route=~"/v1/(chat|rag|documents)"}[30s]))',
  p50: 'histogram_quantile(0.50, sum by (le) (rate(gateway_request_latency_seconds_bucket{route="/v1/chat"}[30s]))) * 1000',
  p95: 'histogram_quantile(0.95, sum by (le) (rate(gateway_request_latency_seconds_bucket{route="/v1/chat"}[30s]))) * 1000',
  p99: 'histogram_quantile(0.99, sum by (le) (rate(gateway_request_latency_seconds_bucket{route="/v1/chat"}[30s]))) * 1000',
  cache: "sum by (result) (rate(gateway_cache_lookups_total[30s]))",
  tokens: "sum by (model) (rate(llm_tokens_generated_total[30s]))",
  ttft: "histogram_quantile(0.99, sum by (le, model) (rate(llm_ttft_seconds_bucket[30s]))) * 1000",
  cost: "sum(rate(gateway_estimated_cost_usd_total[1m])) * 3600",
  replicaRps: 'sum by (instance) (rate(gateway_requests_total{route=~"/v1/.*"}[30s]))',
  replicaUp: 'up{job="gateway"}',
  routes: "sum by (model) (rate(gateway_route_decisions_total[30s]))",
  breakers: "max by (backend) (gateway_circuit_breaker_state)",
  degraded: "sum(rate(gateway_degraded_responses_total[30s]))",
  tierOk: 'sum by (tier) (rate(gateway_tier_requests_total{outcome="ok"}[30s]))',
  tierAll: "sum by (tier) (rate(gateway_tier_requests_total[30s]))",
};

const statusClass = (s) => (s === "429" ? "limited" : s.startsWith("5") ? "error" : s.startsWith("2") ? "ok" : null);

async function refreshMetrics() {
  const rp = rangeParams();
  const n = rp.t.length;
  const [tierOk, tierAll] = await Promise.all([promRange(Q.tierOk, rp), promRange(Q.tierAll, rp)]);
  const ok = groupSeries(tierOk, "tier");
  const all = groupSeries(tierAll, "tier");
  const pct = (k) => (all[k] || []).map((v, i) => (v ? Math.min(100, (((ok[k] || [])[i] || 0) / v) * 100) : null));
  charts.tiers.update({ t: rp.t, values: { paid: pct("paid"), free: pct("free") } });

  const [outcomes, p50, p95, p99, cache, tokens, ttft, cost, repRps, repUp, routes, breakers, degraded] = await Promise.all([
    promRange(Q.outcomes, rp), promRange(Q.p50, rp), promRange(Q.p95, rp), promRange(Q.p99, rp),
    promRange(Q.cache, rp), promRange(Q.tokens, rp), promRange(Q.ttft, rp), promRange(Q.cost, rp),
    promInstant(Q.replicaRps), promInstant(Q.replicaUp), promInstant(Q.routes),
    promInstant(Q.breakers), promInstant(Q.degraded),
  ]);

  // --- time series
  const out = groupSeries(outcomes, "status", statusClass);
  charts.outcomes.update({ t: rp.t, values: out });
  const lat = { p50: p50[0]?.values || [], p95: p95[0]?.values || [], p99: p99[0]?.values || [] };
  charts.latency.update({ t: rp.t, values: lat });
  const cacheS = groupSeries(cache, "result", (k) => (k === "bypass" || k === "error" ? null : k));
  charts.cache.update({ t: rp.t, values: cacheS });
  const tok = groupSeries(tokens, "model");
  charts.tokens.update({ t: rp.t, values: tok });
  const ttftS = groupSeries(ttft, "model");
  charts.ttft.update({ t: rp.t, values: ttftS });

  // --- KPIs
  const total = sumArrays([out.ok, out.limited, out.error], n);
  const hits = sumArrays([cacheS.exact_hit, cacheS.semantic_hit, cacheS.coalesced], n);
  const lookups = sumArrays([hits, cacheS.miss], n);
  const hitPct = hits.map((h, i) => (lookups[i] ? (h / lookups[i]) * 100 : null));
  const errPct = total.map((tv, i) => (tv ? (((out.error || [])[i] || 0) / tv) * 100 : null));
  const tps = sumArrays([tok.small, tok.large], n);
  const costS = cost[0]?.values || [];

  state.totalRps = lastVal(total) || 0;
  state.hitRps = lastVal(hits) || 0;
  state.tokens = { small: lastVal(tok.small) || 0, large: lastVal(tok.large) || 0 };
  state.ttftP99 = { small: lastVal(ttftS.small), large: lastVal(ttftS.large) };

  setKpi("rps", fmt.num(state.totalRps), "req/s",
    `${fmt.num(lastVal(out.limited) || 0)}/s rate-limited`, total);
  const p99v = lastVal(lat.p99);
  setKpi("p99", p99v == null ? "–" : p99v >= 1000 ? (p99v / 1000).toFixed(2) : Math.round(p99v),
    p99v != null && p99v >= 1000 ? "s" : "ms", `p50 ${fmt.ms(lastVal(lat.p50))}`, lat.p99);
  setKpi("hit", lastVal(hitPct) == null ? "–" : Math.round(lastVal(hitPct)), "%",
    `exact ${fmt.num(lastVal(cacheS.exact_hit) || 0)}/s · semantic ${fmt.num(lastVal(cacheS.semantic_hit) || 0)}/s`, hitPct);
  setKpi("tps", fmt.num(lastVal(tps) || 0, 0), "tok/s",
    `small ${fmt.num(state.tokens.small, 0)} · large ${fmt.num(state.tokens.large, 0)}`, tps);
  const c = lastVal(costS) || 0;
  setKpi("cost", c < 1 ? c.toFixed(3) : c.toFixed(2), "$/hr", `≈ ${fmt.usd(c * 24)} per day at this rate`, costS);
  const e = lastVal(errPct);
  const deg = degraded[0]?.value || 0;
  setKpi("err", e == null ? "–" : e.toFixed(e > 0 && e < 10 ? 1 : 0), "%",
    deg > 0.05 ? `${fmt.num(deg)}/s served degraded` : "of all requests", errPct, (e || 0) >= 1);

  // --- topology inputs
  const upSet = new Set(repUp.filter((r) => r.value === 1).map((r) => r.metric.instance));
  const rpsBy = Object.fromEntries(repRps.map((r) => [r.metric.instance, r.value || 0]));
  const instances = [...upSet].sort((a, b) => ipNum(a) - ipNum(b));
  state.replicas = instances.map((inst, i) => ({ instance: inst, name: `gateway-${i + 1}`, rps: rpsBy[inst] || 0 }));
  charts.replicas.update(state.replicas.map((r) => ({ name: r.name, value: r.rps, sub: r.instance.replace(":8000", "") })));
  state.routes = Object.fromEntries(routes.map((r) => [r.metric.model, r.value || 0]));
  state.breakers = Object.fromEntries(breakers.map((r) => [r.metric.backend, r.value || 0]));

  $("#updated").textContent = `Updated ${Charts.clock(Date.now() / 1000)} · ${state.window / 60} min window · refreshes every 2 s`;
}
const ipNum = (inst) => inst.split(":")[0].split(".").reduce((acc, o) => acc * 256 + Number(o), 0);

function setConnection(ok, text) {
  const pill = $("#conn");
  pill.className = `pill ${ok ? "pill-live" : "pill-down"}`;
  $("#conn-text").textContent = text;
}

// ============================================================ architecture
const Arch = (() => {
  const svg = $("#arch");
  const W = 1000;
  let nodes = {};
  let edges = [];
  let particlesLayer;
  let replicaKey = "";
  const particles = [];

  const box = (id, x, y, w, h) => ({ id, x, y, w, h, cx: x + w / 2, cy: y + h / 2 });
  const right = (n) => ({ x: n.x + n.w, y: n.cy });
  const left = (n) => ({ x: n.x, y: n.cy });
  const bottom = (n, dx = 0) => ({ x: n.cx + dx, y: n.y + n.h });
  const top = (n, dx = 0) => ({ x: n.cx + dx, y: n.y });

  function curve(a, b, vertical) {
    if (vertical) {
      const dy = (b.y - a.y) / 2;
      return [a, { x: a.x, y: a.y + dy }, { x: b.x, y: b.y - dy }, b];
    }
    const dx = (b.x - a.x) / 2;
    return [a, { x: a.x + dx, y: a.y }, { x: b.x - dx, y: b.y }, b];
  }
  const pathD = (c) => `M${c[0].x},${c[0].y}C${c[1].x},${c[1].y} ${c[2].x},${c[2].y} ${c[3].x},${c[3].y}`;
  function bez(c, t) {
    const u = 1 - t;
    return {
      x: u * u * u * c[0].x + 3 * u * u * t * c[1].x + 3 * u * t * t * c[2].x + t * t * t * c[3].x,
      y: u * u * u * c[0].y + 3 * u * u * t * c[1].y + 3 * u * t * t * c[2].y + t * t * t * c[3].y,
    };
  }

  function nodeGroup(n, title, accent) {
    const g = svgEl("g", { class: "node" }, svg);
    svgEl("rect", { class: "box", x: n.x, y: n.y, width: n.w, height: n.h, rx: 12 }, g);
    if (accent) {
      const bar = svgEl("rect", { x: n.x, y: n.y + 12, width: 4, height: n.h - 24, rx: 2 }, g);
      bar.style.fill = accent;
    }
    const t = svgEl("text", { class: "title", x: n.x + 16, y: n.y + 24 }, g);
    t.textContent = title;
    n.g = g;
    n.lines = [0, 1, 2].map((k) => {
      const line = svgEl("text", { class: k === 0 ? "meta-strong" : "meta", x: n.x + 16, y: n.y + 42 + k * 16 }, g);
      return line;
    });
    n.badge = svgEl("g", {}, g);
    return n;
  }

  function setBadge(n, kind, text) {
    n.badge.replaceChildren();
    n.g.classList.remove("state-critical", "state-warning");
    if (!kind) return;
    n.g.classList.add(`state-${kind}`);
    const w = text.length * 6.6 + 16;
    svgEl("rect", { class: `badge-bg-${kind}`, x: n.x + n.w - w - 8, y: n.y - 10, width: w, height: 20, rx: 10 }, n.badge);
    const label = svgEl("text", { class: "badge-text", x: n.x + n.w - w / 2 - 8, y: n.y + 4, "text-anchor": "middle" }, n.badge);
    label.textContent = text;
  }

  function zone(x, y, w, h, label) {
    svgEl("rect", { class: "arch-zone", x, y, width: w, height: h, rx: 16 }, svg);
    const t = svgEl("text", { class: "arch-zone-label", x: x + 14, y: y + 18 }, svg);
    t.textContent = label;
  }

  function build(replicaCount) {
    svg.replaceChildren();
    nodes = {};
    edges = [];
    const nGw = Math.max(1, replicaCount);
    zone(20, 40, 360, 300, "Edge");
    zone(395, 40, 210, 300, "Stateless app tier");
    zone(620, 40, 360, 300, "Inference fleet");
    zone(20, 352, 960, 108, "Data & async tier");

    nodes.clients = box("clients", 40, 160, 140, 92);
    nodes.nginx = box("nginx", 220, 160, 140, 92);
    const gwH = 56;
    const gap = Math.min(16, (260 - nGw * gwH) / Math.max(1, nGw - 1));
    const totalH = nGw * gwH + (nGw - 1) * Math.max(4, gap);
    const startY = 206 - totalH / 2;
    nodes.gateways = Array.from({ length: nGw }, (_, i) => box(`gw${i}`, 415, startY + i * (gwH + Math.max(4, gap)), 170, gwH));
    nodes.small = box("small", 660, 70, 290, 110);
    nodes.large = box("large", 660, 210, 290, 110);
    nodes.redis = box("redis", 300, 378, 200, 70);
    nodes.postgres = box("postgres", 530, 378, 220, 70);
    nodes.workers = box("workers", 780, 378, 180, 70);

    const edgeLayer = svgEl("g", {}, svg);
    const addEdge = (key, c, cls = "") => {
      const path = svgEl("path", { class: `arch-edge ${cls}`, d: pathD(c), "stroke-width": 1.4 }, edgeLayer);
      const e = { key, c, path };
      edges.push(e);
      return e;
    };
    nodes.e = {};
    nodes.e.cn = addEdge("cn", curve(right(nodes.clients), left(nodes.nginx)));
    nodes.e.ng = nodes.gateways.map((g, i) => addEdge(`ng${i}`, curve(right(nodes.nginx), left(g))));
    nodes.e.gs = nodes.gateways.map((g, i) => addEdge(`gs${i}`, curve(right(g), left(nodes.small))));
    nodes.e.gl = nodes.gateways.map((g, i) => addEdge(`gl${i}`, curve(right(g), left(nodes.large))));
    const lastGw = nodes.gateways[nodes.gateways.length - 1];
    nodes.e.gr = addEdge("gr", curve(bottom(lastGw, -40), top(nodes.redis, 40), true));
    nodes.e.gp = addEdge("gp", curve(bottom(lastGw, 40), top(nodes.postgres, -50), true));
    nodes.e.rw = addEdge("rw", curve(right(nodes.redis), left(nodes.postgres)));
    nodes.e.wp = addEdge("wp", curve(right(nodes.postgres), left(nodes.workers)));

    nodeGroup(nodes.clients, "Clients");
    nodeGroup(nodes.nginx, "nginx");
    nodes.gateways.forEach((g, i) => nodeGroup(g, `gateway-${i + 1}`));
    nodeGroup(nodes.small, "llm-small", "var(--s1)");
    nodeGroup(nodes.large, "llm-large", "var(--s2)");
    nodeGroup(nodes.redis, "Redis");
    nodeGroup(nodes.postgres, "Postgres + pgvector");
    nodeGroup(nodes.workers, "Ingest workers ×2");
    for (const id of ["small", "large"]) {
      const n = nodes[id];
      svgEl("rect", { class: "bar-bg", x: n.x + 16, y: n.y + n.h - 20, width: n.w - 32, height: 6, rx: 3 }, n.g);
      n.kv = svgEl("rect", { class: "bar-fg", x: n.x + 16, y: n.y + n.h - 20, width: 0, height: 6, rx: 3 }, n.g);
      n.kv.style.fill = id === "small" ? "var(--s1)" : "var(--s2)";
    }
    particlesLayer = svgEl("g", {}, svg);
    particles.length = 0;
  }

  function weightedPick(items) {
    const total = items.reduce((a, it) => a + it.w, 0);
    if (total <= 0) return null;
    let r = Math.random() * total;
    for (const it of items) { r -= it.w; if (r <= 0) return it; }
    return items[items.length - 1];
  }

  function update() {
    const reps = state.replicas;
    const key = reps.map((r) => r.instance).join(",");
    if (key !== replicaKey || !nodes.clients) { replicaKey = key; build(reps.length || 3); }

    const total = state.totalRps;
    const gen = state.gen;
    const genRate = gen && gen.running ? gen.achieved_rps : 0;
    const lines = (n, a, b, c) => { n.lines[0].textContent = a || ""; n.lines[1].textContent = b || ""; n.lines[2].textContent = c || ""; };
    lines(nodes.clients, gen && gen.running ? `${fmt.num(genRate)} req/s` : "idle",
      gen && gen.running ? `${gen.in_flight} in flight` : "start traffic →", "");
    lines(nodes.nginx, `${fmt.num(total)} req/s`, "least_conn · L7", "DNS re-resolve 5 s");
    nodes.gateways.forEach((g, i) => {
      const r = reps[i];
      g.lines[0].textContent = r ? `${fmt.num(r.rps)} req/s` : "–";
      g.lines[1].textContent = "";
      g.lines[2].textContent = "";
    });
    const hitPct = total > 0 ? Math.min(100, (state.hitRps / Math.max(total, 1e-9)) * 100) : null;
    lines(nodes.redis, hitPct == null ? "rate limits · L1 cache" : `${fmt.num(state.hitRps)} cache hits/s`, "token buckets · streams", "");
    lines(nodes.postgres, "HNSW vector search", "semantic cache · RAG", "");
    lines(nodes.workers, "consumer group", "retries · dead-letter", "");

    for (const id of ["small", "large"]) {
      const n = nodes[id];
      const s = state.llm[id];
      if (s) {
        const real = s.engine === "ollama";
        lines(n, `${fmt.num(state.tokens[id], 0)} tok/s${real ? ` · ${s.backend_model}` : ""}`,
          real ? `${s.running}/${s.max_batch_size} slots busy · queue ${s.queue_depth} · real model`
            : `batch ${s.running}/${s.max_batch_size} · queue ${s.queue_depth} · ${s.mode}`,
          real ? "decode slots" : "KV cache");
        n.kv.setAttribute("width", Math.max(0, (n.w - 32) * s.kv_utilization));
      } else {
        lines(n, "unreachable", "", "");
      }
      const br = state.breakers[id] || 0;
      if (br >= 2) setBadge(n, "critical", "BREAKER OPEN");
      else if (br >= 1) setBadge(n, "warning", "HALF-OPEN");
      else if (s && s.failure_rate > 0) setBadge(n, "critical", `CHAOS ${Math.round(s.failure_rate * 100)}%`);
      else setBadge(n, null);
    }

    // edge weights follow traffic
    const width = (rps) => 1.2 + Math.min(6, Math.sqrt(Math.max(0, rps)) * 0.9);
    nodes.e.cn.path.setAttribute("stroke-width", width(total));
    nodes.e.ng.forEach((e, i) => e.path.setAttribute("stroke-width", width(reps[i]?.rps || 0)));
    const miss = Math.max(0, total - state.hitRps);
    const routeTotal = (state.routes.small || 0) + (state.routes.large || 0);
    const pSmall = routeTotal ? state.routes.small / routeTotal : 0.5;
    const largeBroken = (state.breakers.large || 0) >= 2;
    nodes.e.gs.forEach((e, i) => {
      const share = total ? (reps[i]?.rps || 0) / total : 0;
      e.path.setAttribute("stroke-width", width(miss * pSmall * share));
      e.path.classList.toggle("hot-s1", miss * pSmall * share > 0.2);
    });
    nodes.e.gl.forEach((e, i) => {
      const share = total ? (reps[i]?.rps || 0) / total : 0;
      e.path.setAttribute("stroke-width", width(largeBroken ? 0 : miss * (1 - pSmall) * share));
      e.path.classList.toggle("hot-s2", !largeBroken && miss * (1 - pSmall) * share > 0.2);
      e.path.classList.toggle("broken", largeBroken);
    });
    nodes.e.gr.path.setAttribute("stroke-width", width(total));
  }

  // ---- particles: each dot is one sampled request travelling client → nginx → gateway → destination
  let lastFrame = performance.now();
  let spawnDebt = 0;
  function spawn() {
    const reps = state.replicas;
    if (!nodes.gateways || !reps.length) return;
    const gwPick = weightedPick(reps.map((r, i) => ({ i, w: r.rps || 0.01 })));
    if (!gwPick) return;
    const total = state.totalRps || 1;
    const hit = state.hitRps;
    const miss = Math.max(0, total - hit);
    const routeTotal = (state.routes.small || 0) + (state.routes.large || 0);
    const pSmall = routeTotal ? state.routes.small / routeTotal : 0.5;
    const largeBroken = (state.breakers.large || 0) >= 2;
    const dest = weightedPick([
      { d: "cache", w: hit },
      { d: "small", w: miss * pSmall + (largeBroken ? miss * (1 - pSmall) : 0) },
      { d: "large", w: largeBroken ? 0 : miss * (1 - pSmall) },
    ]);
    if (!dest) return;
    const i = gwPick.i;
    const segs = [nodes.e.cn.c, nodes.e.ng[i].c];
    let color = "var(--s3)";
    if (dest.d === "small") { segs.push(nodes.e.gs[i].c); color = "var(--s1)"; }
    else if (dest.d === "large") { segs.push(nodes.e.gl[i].c); color = "var(--s2)"; }
    else {
      const g = nodes.gateways[i];
      segs.push(curve(bottom(g, -40), top(nodes.redis, 40), true));
    }
    const el = svgEl("circle", { class: "particle", r: 4 }, particlesLayer);
    el.style.fill = color;
    particles.push({ segs, t: 0, speed: 0.9 + Math.random() * 0.4, el });
  }

  function frame(now) {
    const dt = Math.min(0.1, (now - lastFrame) / 1000);
    lastFrame = now;
    if (!REDUCED_MOTION && nodes.clients) {
      // sample ~1 dot per request, capped so the view stays readable
      const rate = Math.min(28, state.totalRps * 0.8);
      spawnDebt += rate * dt;
      while (spawnDebt >= 1 && particles.length < 160) { spawn(); spawnDebt -= 1; }
      if (particles.length >= 160) spawnDebt = 0;
      for (let k = particles.length - 1; k >= 0; k--) {
        const p = particles[k];
        p.t += dt * p.speed;                     // one segment per ~1/speed seconds
        const seg = Math.floor(p.t);
        if (seg >= p.segs.length) { p.el.remove(); particles.splice(k, 1); continue; }
        const pt = bez(p.segs[seg], p.t - seg);
        p.el.setAttribute("cx", pt.x.toFixed(1));
        p.el.setAttribute("cy", pt.y.toFixed(1));
        p.el.setAttribute("opacity", seg === p.segs.length - 1 && p.t - seg > 0.85 ? (1 - (p.t - seg)) / 0.15 : 1);
      }
    }
    requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);

  return { update, build };
})();

// ============================================================== GPU cards
function renderGpu(id) {
  const card = $(`#gpu-${id}`);
  const s = state.llm[id];
  const color = id === "small" ? "var(--s1)" : "var(--s2)";
  card.style.setProperty("--c", color);
  card.replaceChildren();
  const top = htmlEl("div", "gpu-top", card);
  const title = htmlEl("div", "gpu-title", top);
  const chip = htmlEl("div", "gpu-chip", title);
  chip.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="5" y="5" width="14" height="14" rx="2"/><path d="M9 1v4M15 1v4M9 19v4M15 19v4M1 9h4M1 15h4M19 9h4M19 15h4"/></svg>';
  const tt = htmlEl("div", "", title);
  htmlEl("h2", "", tt, `llm-${id}`);
  const real = s && s.engine === "ollama";
  htmlEl("p", "card-sub", tt, real
    ? `${s.backend_model} · real model on Apple GPU via Ollama`
    : id === "small" ? "Fast, cheap model · simulated GPU" : "Slow, capable model · simulated GPU");
  const tags = htmlEl("div", "", top);
  tags.style.display = "flex";
  tags.style.gap = "6px";
  if (!s) { htmlEl("span", "tag critical", tags, "✕ unreachable"); return; }
  htmlEl("span", "tag", tags, real ? "Ollama · Metal" : s.mode === "continuous" ? "Continuous batching" : "Static batching");
  const br = state.breakers[id] || 0;
  if (s.failure_rate > 0) htmlEl("span", "tag critical", tags, `✕ failing ${Math.round(s.failure_rate * 100)}%`);
  else if (br >= 2) htmlEl("span", "tag critical", tags, "✕ breaker open");
  else htmlEl("span", "tag good", tags, "✓ healthy");

  const stats = htmlEl("div", "gpu-stats", card);
  const stat = (label, value, unit) => {
    const box = htmlEl("div", "stat", stats);
    htmlEl("div", "stat-label", box, label);
    const v = htmlEl("div", "stat-value", box, value);
    if (unit) htmlEl("small", "", v, unit);
  };
  stat("Batch size", `${s.running}`, `/ ${s.max_batch_size}`);
  stat("Queue depth", `${s.queue_depth}`, "waiting");
  stat("Throughput", fmt.num(state.tokens[id], 0), "tok/s");
  const ttft = state.ttftP99[id];
  stat("TTFT p99", ttft == null ? "–" : ttft >= 1000 ? (ttft / 1000).toFixed(2) : Math.round(ttft), ttft != null && ttft >= 1000 ? "s" : "ms");

  const slotsWrap = htmlEl("div", "", card);
  const sl = htmlEl("div", "slots-label", slotsWrap);
  htmlEl("span", "", sl, real ? "Parallel decode slots (one square = one request generating)" : "Batch slots (one square = one sequence decoding)");
  htmlEl("span", "", sl, `${s.running} active`);
  const slots = htmlEl("div", "slots", slotsWrap);
  slots.style.gridTemplateColumns = `repeat(${Math.min(32, s.max_batch_size)}, minmax(0, 1fr))`;
  for (let i = 0; i < s.max_batch_size; i++) htmlEl("i", i < s.running ? "on" : "", slots);

  const meter = (label, frac, text) => {
    const row = htmlEl("div", "meter-row", card);
    htmlEl("span", "", row, label);
    const m = htmlEl("div", "meter", row);
    const fill = htmlEl("div", "", m);
    fill.style.width = `${Math.min(100, Math.max(0, frac * 100))}%`;
    htmlEl("b", "", row, text);
  };
  meter(real ? "Slots busy" : "KV cache reserved", s.kv_utilization, `${Math.round(s.kv_utilization * 100)}%`);
  meter("Avg batch size", s.avg_batch_size / s.max_batch_size, fmt.num(s.avg_batch_size));
}

// ======================================================= traffic generator
const PRESETS = {
  realistic: { simple: 55, complex: 20, unique: 10, rag: 15 },
  viral: { simple: 92, complex: 4, unique: 4, rag: 0 },
  reasoning: { simple: 20, complex: 70, unique: 10, rag: 0 },
  rag: { simple: 0, complex: 0, unique: 0, rag: 100 },
};

function genConfig() {
  return {
    rps: Number($("#rps").value), mix: PRESETS[state.preset], single_key: $("#single-key").checked,
    paid_share: Number($("#paid-share").value) / 100,
  };
}
let restartTimer = null;
function restartIfRunning() {
  if (!state.gen || !state.gen.running) return;
  clearTimeout(restartTimer);
  restartTimer = setTimeout(() => postJSON("/loadgen/start", genConfig()).then(applyGen).catch(() => {}), 250);
}

$("#rps").addEventListener("input", () => { $("#rps-value").textContent = `${$("#rps").value} req/s`; restartIfRunning(); });
$("#single-key").addEventListener("change", restartIfRunning);
$("#paid-share").addEventListener("input", () => {
  $("#paid-value").textContent = `${$("#paid-share").value}%`;
  restartIfRunning();
});
$$("#presets button").forEach((b) => b.addEventListener("click", () => {
  state.preset = b.dataset.preset;
  $$("#presets button").forEach((x) => x.setAttribute("aria-checked", String(x === b)));
  restartIfRunning();
}));
$("#gen-toggle").addEventListener("click", async () => {
  const btn = $("#gen-toggle");
  btn.disabled = true;
  try {
    const running = state.gen && state.gen.running;
    applyGen(await postJSON(running ? "/loadgen/stop" : "/loadgen/start", running ? {} : genConfig()));
  } catch (e) {
    $("#gen-status").textContent = `Load generator unreachable (${e.message})`;
  } finally {
    btn.disabled = false;
  }
});

function applyGen(g) {
  state.gen = g;
  const btn = $("#gen-toggle");
  btn.textContent = g.running ? "Stop traffic" : "Start traffic";
  btn.classList.toggle("running", g.running);
  const st = $("#gen-status");
  st.replaceChildren();
  if (!g.running) { st.textContent = g.sent ? `Stopped · ${g.sent.toLocaleString()} requests sent` : "Idle"; return; }
  const add = (txt, bold) => { if (bold) htmlEl("b", "", st, txt); else st.appendChild(document.createTextNode(txt)); };
  add("Running · "); add(fmt.num(g.achieved_rps), true); add(" req/s done · ");
  add(String(g.in_flight), true); add(" in flight · ");
  add(g.sent.toLocaleString(), true); add(" sent");
  const limited = g.by_status["429"] || 0;
  if (limited) { add(" · "); add(limited.toLocaleString(), true); add(" got 429"); }
  renderFeed(g.events);
}

// ================================================================ feed
const ICON_OK = '<svg viewBox="0 0 12 12" aria-hidden="true"><path d="M2.5 6.5l2.2 2.2 4.8-5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>';
const ICON_WARN = '<svg viewBox="0 0 12 12" aria-hidden="true"><path d="M6 1l5 9.5H1z"/></svg>';
const ICON_ERR = '<svg viewBox="0 0 12 12" aria-hidden="true"><circle cx="6" cy="6" r="5" fill="currentColor"/><path d="M4 4l4 4M8 4l-4 4" stroke="#fff" stroke-width="1.5"/></svg>';

function renderFeed(events) {
  const body = $("#feed-body");
  if (!events || !events.length) return;
  body.replaceChildren();
  for (const ev of events.slice(0, 11)) {
    const id = `${ev.t}-${ev.kind}-${ev.latency_ms}`;
    const tr = htmlEl("tr", state.seenEvents.has(id) ? "" : "fresh", body);
    state.seenEvents.add(id);
    htmlEl("td", "time", tr, Charts.clock(ev.t));
    htmlEl("span", `tier-tag ${ev.tier || "free"}`, htmlEl("td", "", tr), ev.tier || "free");
    htmlEl("td", "", tr, ev.kind);
    if (ev.trace_id) {
      tr.dataset.trace = ev.trace_id;
      tr.tabIndex = 0;
      tr.title = "Click to see this request's trace";
      const open = () => Trace.load(ev.trace_id, `${ev.tier || "free"} ${ev.kind} request · ${ev.status}`);
      tr.addEventListener("click", open);
      tr.addEventListener("keydown", (e) => { if (e.key === "Enter") open(); });
    }
    const m = htmlEl("td", "", tr);
    if (ev.model) {
      const tag = htmlEl("span", "model-tag", m);
      const dot = htmlEl("i", "key-dot", tag);
      dot.style.setProperty("--c", ev.model === "small" ? "var(--s1)" : "var(--s2)");
      tag.appendChild(document.createTextNode(ev.model + (ev.degraded ? " (fallback)" : "")));
    } else m.textContent = "–";
    htmlEl("td", "", tr, ev.cache || "–");
    const st = htmlEl("td", "", tr);
    const code = ev.status;
    const span = htmlEl("span", `status ${code === 200 || code === 202 ? "good" : code === 429 ? "warning" : "critical"}`, st);
    span.innerHTML = code === 200 || code === 202 ? ICON_OK : code === 429 ? ICON_WARN : ICON_ERR;
    span.appendChild(document.createTextNode(code === 0 ? (ev.error || "error") : String(code)));
    htmlEl("td", "num", tr, fmt.ms(ev.latency_ms));
  }
  if (state.seenEvents.size > 2000) state.seenEvents = new Set([...state.seenEvents].slice(-500));
}

// ============================================================== chaos lab
$("#chaos-large").addEventListener("change", async (e) => {
  try { await postJSON("/llm/large/admin/config", { failure_rate: e.target.checked ? 1.0 : 0.0 }); } catch { e.target.checked = !e.target.checked; }
});
$$("#mode-select button").forEach((b) => b.addEventListener("click", async () => {
  $$("#mode-select button").forEach((x) => x.setAttribute("aria-checked", String(x === b)));
  await Promise.allSettled(["small", "large"].map((m) => postJSON(`/llm/${m}/admin/config`, { mode: b.dataset.mode })));
}));
$("#flush").addEventListener("click", async () => {
  const btn = $("#flush");
  btn.disabled = true;
  try {
    const r = await postJSON("/admin/cache/flush");
    btn.textContent = `Flushed ${r.exact_keys_deleted} exact keys + semantic cache ✓`;
  } catch { btn.textContent = "Flush failed"; }
  setTimeout(() => { btn.textContent = "Flush caches"; btn.disabled = false; }, 2200);
});

// ============================================================= playground
$$("#pg-tabs button").forEach((b) => b.addEventListener("click", () => {
  $$("#pg-tabs button").forEach((x) => x.setAttribute("aria-selected", String(x === b)));
  $$(".pg-pane").forEach((p) => { p.hidden = p.dataset.pane !== b.dataset.tab; });
}));
$$("#chat-examples button").forEach((b) => b.addEventListener("click", () => { $("#chat-input").value = b.textContent; $("#chat-form").requestSubmit(); }));
$$("#rag-examples button").forEach((b) => b.addEventListener("click", () => { $("#rag-input").value = b.textContent; $("#rag-form").requestSubmit(); }));

function chip(parent, label, value, color) {
  const c = htmlEl("span", "chip", parent);
  if (color) { const d = htmlEl("i", "key-dot", c); d.style.setProperty("--c", color); }
  c.appendChild(document.createTextNode(`${label} `));
  htmlEl("b", "", c, value);
}
const modelColor = (m) => (m === "large" ? "var(--s2)" : "var(--s1)");

function renderChatMeta(meta, extra) {
  const box = $("#chat-meta");
  box.replaceChildren();
  if (meta.model) chip(box, "model", meta.model + (meta.degraded ? " (fallback)" : ""), modelColor(meta.model));
  if (meta.cache) chip(box, "cache", meta.cache + (meta.similarity && meta.cache === "semantic" ? ` · sim ${meta.similarity}` : ""));
  if (meta.route) chip(box, "route", meta.route.reasons.join(", "));
  if (extra.latency != null) chip(box, "latency", fmt.ms(extra.latency));
  if (extra.ttft != null) chip(box, "first token", fmt.ms(extra.ttft));
  if (extra.cost != null) chip(box, "cost", fmt.usd(extra.cost));
  if (extra.servedBy) chip(box, "served by", extra.servedBy.slice(0, 12));
  if (extra.traceId) traceChip(box, extra.traceId, "chat request");
}

$("#chat-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const answer = $("#chat-answer");
  const prompt = $("#chat-input").value.trim();
  if (!prompt) return;
  const stream = $("#chat-stream").checked;
  answer.replaceChildren();
  const textNode = document.createTextNode("");
  answer.appendChild(textNode);
  const cursor = htmlEl("span", "cursor", answer);
  $("#chat-meta").replaceChildren();
  const t0 = performance.now();
  let ttft = null;
  try {
    const r = await fetch("/v1/chat", {
      method: "POST",
      headers: { "content-type": "application/json", "x-api-key": "paid-playground" },
      body: JSON.stringify({ prompt, model: $("#chat-model").value, stream, max_tokens: 160 }),
    });
    const servedBy = r.headers.get("x-served-by");
    const traceId = r.headers.get("x-trace-id");
    if (!r.ok) {
      const body = await r.json().catch(() => ({}));
      throw new Error(`${r.status} ${typeof body.detail === "string" ? body.detail : r.statusText}`);
    }
    if (!stream) {
      const j = await r.json();
      textNode.data = j.text;
      renderChatMeta(j, { latency: performance.now() - t0, cost: j.estimated_cost_usd, servedBy, traceId,
        ttft: j.timings?.ttft_ms });
    } else {
      const reader = r.body.getReader();
      const dec = new TextDecoder();
      let buf = "";
      let meta = {};
      let first = true;
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        let idx;
        while ((idx = buf.indexOf("\n\n")) >= 0) {
          const line = buf.slice(0, idx).trim();
          buf = buf.slice(idx + 2);
          if (!line.startsWith("data: ") || line === "data: [DONE]") continue;
          const ev = JSON.parse(line.slice(6));
          if (ev.meta) { meta = ev.meta; renderChatMeta(meta, { servedBy }); }
          else if (ev.token !== undefined) {
            if (ttft == null) ttft = performance.now() - t0;
            textNode.data += first ? ev.token.trimStart() : ev.token;
            first = false;
          } else if (ev.done) {
            renderChatMeta(meta, { latency: performance.now() - t0, ttft, cost: ev.estimated_cost_usd, servedBy,
              traceId });
          } else if (ev.error) throw new Error(ev.error);
        }
      }
    }
  } catch (err) {
    textNode.data = `Request failed: ${err.message}`;
  } finally {
    cursor.remove();
  }
});

$("#rag-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const list = $("#rag-sources");
  const meta = $("#rag-meta");
  list.replaceChildren();
  meta.replaceChildren();
  htmlEl("li", "", list, "Searching…");
  const t0 = performance.now();
  try {
    const r = await fetch("/v1/rag", {
      method: "POST",
      headers: { "content-type": "application/json", "x-api-key": "paid-playground" },
      body: JSON.stringify({ question: $("#rag-input").value.trim(), top_k: 4, max_tokens: 160 }),
    });
    const j = await r.json();
    if (!r.ok) throw new Error(`${r.status} ${typeof j.detail === "string" ? j.detail : ""}`);
    list.replaceChildren();
    if (!j.sources || !j.sources.length) { htmlEl("li", "", list, j.detail || "No documents yet. Run make seed."); return; }
    chip(meta, "model", j.model + (j.degraded ? " (fallback)" : ""), modelColor(j.model));
    chip(meta, "vector search", fmt.ms(j.retrieval_ms));
    chip(meta, "generation", fmt.ms(j.generation_ms));
    chip(meta, "total", fmt.ms(performance.now() - t0));
    chip(meta, "cost", fmt.usd(j.estimated_cost_usd));
    const ragTrace = r.headers.get("x-trace-id");
    if (ragTrace) traceChip(meta, ragTrace, "RAG request");
    const best = Math.max(...j.sources.map((s) => s.score), 0.0001);
    j.sources.forEach((s, i) => {
      const li = htmlEl("li", "", list);
      const topRow = htmlEl("div", "src-top", li);
      htmlEl("b", "", topRow, `[${i + 1}] ${s.title}`);
      const sc = htmlEl("span", "src-score", topRow);
      const m = htmlEl("div", "meter", sc);
      m.style.setProperty("--c", "var(--s1)");
      const fill = htmlEl("div", "", m);
      fill.style.width = `${(s.score / best) * 100}%`;
      sc.appendChild(document.createTextNode(`similarity ${s.score.toFixed(3)}`));
      htmlEl("div", "src-snippet", li, `${s.snippet}…`);
    });
  } catch (err) {
    list.replaceChildren();
    htmlEl("li", "", list, `Request failed: ${err.message}`);
  }
});

// ========================================================== window filter
$$("#window-select button").forEach((b) => b.addEventListener("click", () => {
  state.window = Number(b.dataset.window);
  $$("#window-select button").forEach((x) => x.setAttribute("aria-checked", String(x === b)));
  $$(".chart-body").forEach((el) => el.classList.add("refreshing"));
  metricsLoop(true);
}));

// ================================================================= loops
let metricsTimer = null;
async function metricsLoop(once = false) {
  clearTimeout(metricsTimer);
  try {
    await refreshMetrics();
    setConnection(true, "Live");
  } catch (e) {
    setConnection(false, "Metrics unavailable");
    console.warn(e);
  }
  $$(".chart-body").forEach((el) => el.classList.remove("refreshing"));
  Arch.update();
  metricsTimer = setTimeout(metricsLoop, 2000);
}

async function fastLoop() {
  const [small, large, gen] = await Promise.allSettled([
    getJSON("/llm/small/admin/stats"), getJSON("/llm/large/admin/stats"), getJSON("/loadgen/status"),
  ]);
  state.llm.small = small.status === "fulfilled" ? small.value : null;
  state.llm.large = large.status === "fulfilled" ? large.value : null;
  if (gen.status === "fulfilled") applyGen(gen.value);
  else $("#gen-status").textContent = "Load generator unreachable";
  if (state.llm.large && document.activeElement !== $("#chaos-large")) {
    $("#chaos-large").checked = state.llm.large.failure_rate > 0;
  }
  if (state.llm.small) {
    const real = state.llm.small.engine === "ollama";
    if (real && !state.rateDefaulted && !(state.gen && state.gen.running)) {
      state.rateDefaulted = true;
      $("#rps").value = 3;
      $("#rps-value").textContent = "3 req/s";
    }
    $$("#mode-select button").forEach((x) => {
      x.setAttribute("aria-checked", String(x.dataset.mode === state.llm.small.mode));
      x.disabled = real;
      x.title = real ? "Batching happens inside Ollama in real-model mode" : "";
    });
    $("#engine-note").textContent = real
      ? `Real models: ${state.llm.small.backend_model} (small) and ${state.llm.large?.backend_model || "?"} (large) via Ollama.`
      : "Simulated inference: a GPU cost model emits placeholder tokens. All infrastructure is real.";
  }
  renderGpu("small");
  renderGpu("large");
  Arch.update();
  setTimeout(fastLoop, 1000);
}

metricsLoop();
fastLoop();


// ============================================================ trace waterfall
function traceChip(parent, traceId, label) {
  const b = htmlEl("button", "chip chip-btn", parent, "View trace →");
  b.type = "button";
  b.addEventListener("click", () => {
    Trace.load(traceId, label);
    $("#trace-card").scrollIntoView({ behavior: "smooth", block: "center" });
  });
}

const Trace = (() => {
  const body = $("#trace-body");
  const SERVICE_COLOR = { gateway: "var(--s3)", "llm-small": "var(--s1)", "llm-large": "var(--s2)", worker: "var(--muted)" };
  let current = null;

  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const fmtUs = (us) => (us >= 1e6 ? `${(us / 1e6).toFixed(2)} s` : us >= 1000 ? `${(us / 1000).toFixed(us >= 1e5 ? 0 : 1)} ms` : `${us} µs`);

  async function load(traceId, label) {
    current = traceId;
    body.replaceChildren(htmlEl("div", "trace-empty", null, "Loading trace…"));
    // Spans are exported in batches every ~0.5 s and children can arrive after
    // the root, so poll briefly until the span count stops growing.
    let trace = null;
    let lastCount = -1;
    for (let attempt = 0; attempt < 8; attempt++) {
      try {
        const r = await fetch(`/jaeger/api/traces/${traceId}`);
        if (r.ok) {
          const j = await r.json();
          trace = j.data && j.data[0];
          const n = trace ? trace.spans.length : 0;
          if (n && n === lastCount) break;
          lastCount = n;
        }
      } catch { /* jaeger not reachable yet */ }
      await sleep(600);
    }
    if (current !== traceId) return;
    if (!trace) {
      body.replaceChildren(htmlEl("div", "trace-empty", null, "Trace not found yet. Jaeger keeps traces in memory; try a newer request."));
      return;
    }
    render(trace, label);
  }

  function render(trace, label) {
    const spans = trace.spans;
    const byId = new Map(spans.map((sp) => [sp.spanID, sp]));
    const parentOf = (sp) => (sp.references || []).find((r) => r.refType === "CHILD_OF" && byId.has(r.spanID))?.spanID;
    const children = new Map();
    const roots = [];
    for (const sp of spans) {
      const p = parentOf(sp);
      if (p) { if (!children.has(p)) children.set(p, []); children.get(p).push(sp); } else roots.push(sp);
    }
    const byStart = (a, b) => a.startTime - b.startTime;
    const ordered = [];
    const walk = (sp, depth) => {
      ordered.push({ sp, depth });
      (children.get(sp.spanID) || []).sort(byStart).forEach((c) => walk(c, depth + 1));
    };
    roots.sort(byStart).forEach((r) => walk(r, 0));

    const t0 = Math.min(...spans.map((sp) => sp.startTime));
    const t1 = Math.max(...spans.map((sp) => sp.startTime + sp.duration));
    const total = Math.max(1, t1 - t0);
    const services = [...new Set(spans.map((sp) => trace.processes[sp.processID]?.serviceName))].filter(Boolean);

    $("#trace-sub").textContent = label ? `Trace of a ${label}` : "Trace";
    const link = $("#trace-jaeger");
    link.href = `${location.protocol}//${location.hostname}:16686/trace/${trace.traceID}`;
    link.hidden = false;

    body.replaceChildren();
    const summary = htmlEl("div", "trace-summary", body);
    chip(summary, "total", fmtUs(total));
    chip(summary, "spans", String(spans.length));
    chip(summary, "services", services.join(" → "));

    for (const { sp, depth } of ordered.slice(0, 80)) {
      const service = trace.processes[sp.processID]?.serviceName || "?";
      const tags = Object.fromEntries((sp.tags || []).map((t) => [t.key, t.value]));
      const isError = tags.error === true || Number(tags["http.status_code"]) >= 500;
      const row = htmlEl("div", `trace-row${isError ? " error" : ""}`, body);
      row.tabIndex = 0;
      const name = htmlEl("div", "trace-name", row);
      name.style.paddingLeft = `${depth * 12}px`;
      // auto-instrumented client spans are just "POST"/"GET": show where they went
      let op = sp.operationName;
      const url = tags["http.url"] || tags["url.full"];
      if (/^(GET|POST|PUT|DELETE)$/.test(op) && url) {
        try { const u = new URL(url); op = `${op} ${u.hostname.replace("host.docker.internal", "ollama")}${u.pathname}`; } catch { /* keep */ }
      }
      htmlEl("b", "", name, op);
      name.appendChild(document.createTextNode(`  ${service}`));
      const track = htmlEl("div", "trace-track", row);
      const bar = htmlEl("div", "trace-bar", track);
      bar.style.setProperty("--c", SERVICE_COLOR[service] || "var(--ink-2)");
      bar.style.left = `${((sp.startTime - t0) / total) * 100}%`;
      bar.style.width = `${Math.max(0.4, (sp.duration / total) * 100)}%`;
      htmlEl("div", "trace-dur", row, fmtUs(sp.duration));

      const interesting = Object.entries(tags)
        .filter(([k]) => /^(llm|cache|customer|rag|db|http\.(status_code|url|route)|job|net\.peer)/.test(k))
        .slice(0, 8)
        .map(([k, v]) => ({ color: "transparent", name: k, value: String(v).slice(0, 60) }));
      const tip = (e) => {
        const rect = row.getBoundingClientRect();
        Charts.showTooltip(e.clientX ?? rect.left + 40, e.clientY ?? rect.bottom,
          `${service} · ${sp.operationName} · ${fmtUs(sp.duration)}`, interesting);
      };
      row.addEventListener("pointermove", tip);
      row.addEventListener("focus", tip);
      row.addEventListener("pointerleave", Charts.hideTooltip);
      row.addEventListener("blur", Charts.hideTooltip);
    }
  }

  return { load };
})();

// Shareable deep link: /?trace=<id> opens the control room with that trace loaded.
(() => {
  const id = new URLSearchParams(location.search).get("trace");
  if (id && /^[0-9a-f]{16,32}$/.test(id)) Trace.load(id, "shared request");
})();
