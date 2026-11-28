/* Minimal, dependency-free SVG charts for the control room.
 * Line / stacked-area time series with crosshair + tooltip + table view,
 * horizontal bars, and sparklines. Colours come from CSS custom properties,
 * so light/dark theme switches need no re-render logic. */
"use strict";

const Charts = (() => {
  const NS = "http://www.w3.org/2000/svg";
  const tooltip = document.getElementById("tooltip");

  function svgEl(tag, attrs = {}, parent) {
    const node = document.createElementNS(NS, tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (parent) parent.appendChild(node);
    return node;
  }
  function htmlEl(tag, cls, parent, text) {
    const node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined) node.textContent = text;
    if (parent) parent.appendChild(node);
    return node;
  }

  // ------------------------------------------------------------ tooltip
  function showTooltip(clientX, clientY, title, rows) {
    tooltip.replaceChildren();
    htmlEl("div", "tt-title", tooltip, title);
    for (const r of rows) {
      const row = htmlEl("div", "tt-row", tooltip);
      const key = htmlEl("i", r.shape === "rect" ? "key-rect" : "key-line", row);
      key.style.setProperty("--c", r.color);
      htmlEl("b", "", row, r.value);
      htmlEl("span", "", row, r.name);
    }
    tooltip.hidden = false;
    const pad = 14;
    const { width, height } = tooltip.getBoundingClientRect();
    let x = clientX + pad;
    let y = clientY + pad;
    if (x + width > window.innerWidth - 8) x = clientX - width - pad;
    if (y + height > window.innerHeight - 8) y = clientY - height - pad;
    tooltip.style.left = `${Math.max(8, x)}px`;
    tooltip.style.top = `${Math.max(8, y)}px`;
  }
  function hideTooltip() { tooltip.hidden = true; }

  // ------------------------------------------------------------- scales
  function niceMax(v) {
    if (!isFinite(v) || v <= 0) return 1;
    const exp = Math.pow(10, Math.floor(Math.log10(v)));
    const f = v / exp;
    const nice = f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10;
    return nice * exp;
  }
  const pad2 = (n) => String(n).padStart(2, "0");
  function clock(ts) {
    const d = new Date(ts * 1000);
    return `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
  }
  function clockShort(ts) {
    const d = new Date(ts * 1000);
    return `${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
  }

  // --------------------------------------------------------- card shell
  function buildShell(card, opts) {
    card.replaceChildren();
    const head = htmlEl("div", "chart-head", card);
    const titles = htmlEl("div", "", head);
    htmlEl("h2", "", titles, opts.title);
    if (opts.subtitle) htmlEl("p", "card-sub", titles, opts.subtitle);
    const toggle = htmlEl("button", "table-toggle", head, "Table");
    toggle.type = "button";
    toggle.setAttribute("aria-pressed", "false");
    toggle.title = "Show the data as a table";

    let legend = null;
    if (opts.series && opts.series.length >= 2) {
      legend = htmlEl("div", "legend", card);
      for (const s of opts.series) {
        const item = htmlEl("span", "", legend);
        const key = htmlEl("i", opts.legendShape === "rect" ? "key-rect" : "key-line", item);
        key.style.setProperty("--c", s.color);
        item.appendChild(document.createTextNode(s.name));
      }
    }
    const body = htmlEl("div", "chart-body", card);
    const svg = svgEl("svg", { class: "chart-svg", tabindex: "0", role: "img", "aria-label": opts.title }, body);
    svg.style.height = `${opts.height || 190}px`;
    const empty = htmlEl("div", "chart-empty", body, opts.emptyText || "Waiting for traffic…");
    const tableWrap = htmlEl("div", "", card);
    tableWrap.hidden = true;
    toggle.addEventListener("click", () => {
      const on = toggle.getAttribute("aria-pressed") !== "true";
      toggle.setAttribute("aria-pressed", String(on));
      tableWrap.hidden = !on;
      body.hidden = on;
      if (legend) legend.hidden = on;
    });
    return { svg, empty, tableWrap, body };
  }

  // ------------------------------------------------------ time series
  class TimeSeriesChart {
    constructor(card, opts) {
      this.opts = { stacked: false, height: 190, ...opts };
      this.format = opts.format || ((v) => v.toFixed(1));
      this.axisFormat = opts.axisFormat || this.format;
      Object.assign(this, buildShell(card, { ...this.opts, legendShape: this.opts.stacked ? "rect" : "line" }));
      this.data = null;
      this.hoverIndex = null;
      new ResizeObserver(() => this.render()).observe(this.body);
      this.svg.addEventListener("pointermove", (e) => this.onPointer(e));
      this.svg.addEventListener("pointerleave", () => { this.hoverIndex = null; hideTooltip(); this.drawHover(); });
      this.svg.addEventListener("focus", () => this.keyHover(0));
      this.svg.addEventListener("blur", () => { this.hoverIndex = null; hideTooltip(); this.drawHover(); });
      this.svg.addEventListener("keydown", (e) => {
        if (e.key === "ArrowLeft") { this.keyHover(-1); e.preventDefault(); }
        if (e.key === "ArrowRight") { this.keyHover(1); e.preventDefault(); }
      });
    }

    update(data) { this.data = data; this.render(); this.renderTable(); }

    layout() {
      const width = this.body.clientWidth || 400;
      const height = this.opts.height;
      const labels = this.opts.series.length >= 2 && this.opts.series.length <= 4 && this.opts.endLabels !== false;
      return { width, height, left: 42, right: labels ? 74 : 10, top: 8, bottom: 22 };
    }

    stackedValues() {
      // returns per-series arrays of [y0, y1]
      const { t, values } = this.data;
      const base = new Array(t.length).fill(0);
      return this.opts.series.map((s) => {
        const arr = values[s.key] || [];
        return t.map((_, i) => {
          const v = arr[i];
          const y0 = base[i];
          if (v == null) return [y0, y0, false];
          base[i] += v;
          return [y0, base[i], true];
        });
      });
    }

    render() {
      const svg = this.svg;
      svg.replaceChildren();
      if (!this.data || !this.data.t.length) { this.empty.hidden = false; return; }
      const L = this.layout();
      this.L = L;
      svg.setAttribute("viewBox", `0 0 ${L.width} ${L.height}`);
      const { t, values } = this.data;
      const series = this.opts.series;
      const stacks = this.opts.stacked ? this.stackedValues() : null;

      let max = 0;
      let any = false;
      if (stacks) {
        for (let i = 0; i < t.length; i++) {
          const top = stacks.length ? stacks[stacks.length - 1][i][1] : 0;
          max = Math.max(max, top);
        }
        any = stacks.some((s) => s.some((p) => p[2]));
      } else {
        for (const s of series) for (const v of values[s.key] || []) if (v != null) { max = Math.max(max, v); any = true; }
      }
      this.empty.hidden = any && max > 0;
      // round tick steps (1, 2, 2.5, 5 x 10^n) and as many ticks as needed (<= 5)
      const fixedMax = this.opts.yMax;  // e.g. 100 for percentages
      const step = fixedMax ? fixedMax / 4 : niceMax((max * 1.05 || 1) / 4);
      const nTicks = fixedMax ? 4 : Math.max(1, Math.ceil((max * 1.05 || 1) / step));
      const yMax = step * nTicks;
      const t0 = t[0];
      const t1 = t[t.length - 1];
      const x = (ts) => L.left + ((ts - t0) / Math.max(1, t1 - t0)) * (L.width - L.left - L.right);
      const y = (v) => L.top + (1 - v / yMax) * (L.height - L.top - L.bottom);
      this.x = x; this.y = y;

      // grid + y ticks (recessive hairlines)
      const grid = svgEl("g", { class: "grid" }, svg);
      for (let k = 0; k <= nTicks; k++) {
        const v = step * k;
        const yy = y(v);
        if (k > 0) svgEl("line", { x1: L.left, x2: L.width - L.right, y1: yy, y2: yy }, grid);
        const label = svgEl("text", { class: "tick", x: L.left - 8, y: yy + 4, "text-anchor": "end" }, svg);
        label.textContent = this.axisFormat(v);
      }
      svgEl("line", { class: "baseline", x1: L.left, x2: L.width - L.right, y1: y(0), y2: y(0) }, svg);
      // x ticks
      const span = t1 - t0;
      for (let k = 0; k <= 3; k++) {
        const ts = t0 + (span * k) / 3;
        const label = svgEl("text", {
          class: "tick", x: x(ts), y: L.height - 4,
          "text-anchor": k === 0 ? "start" : k === 3 ? "end" : "middle",
        }, svg);
        label.textContent = span > 600 ? clockShort(ts) : clock(ts);
      }

      const ends = [];
      if (stacks) {
        stacks.forEach((pts, si) => {
          const s = series[si];
          let d = "";
          let line = "";
          // area polygon: top edge forward, bottom edge backward
          const top = pts.map((p, i) => `${x(t[i]).toFixed(1)},${y(p[1]).toFixed(1)}`);
          const bot = pts.map((p, i) => `${x(t[i]).toFixed(1)},${y(p[0]).toFixed(1)}`).reverse();
          d = `M${top.join("L")}L${bot.join("L")}Z`;
          line = `M${top.join("L")}`;
          const area = svgEl("path", { class: "series-area", d }, svg);
          area.style.fill = `color-mix(in srgb, ${s.color} 30%, transparent)`;
          const stroke = svgEl("path", { class: "series-line", d: line }, svg);
          stroke.style.stroke = s.color;
          const last = pts[pts.length - 1];
          if (last[1] - last[0] > 0) ends.push({ name: s.name, y: y((last[0] + last[1]) / 2) });
        });
      } else {
        for (const s of series) {
          const arr = values[s.key] || [];
          let d = "";
          let pen = false;
          arr.forEach((v, i) => {
            if (v == null) { pen = false; return; }
            d += `${pen ? "L" : "M"}${x(t[i]).toFixed(1)},${y(v).toFixed(1)}`;
            pen = true;
          });
          if (!d) continue;
          const path = svgEl("path", { class: "series-line", d }, svg);
          path.style.stroke = s.color;
          for (let i = arr.length - 1; i >= 0; i--) {
            if (arr[i] != null) { ends.push({ name: s.name, y: y(arr[i]) }); break; }
          }
        }
      }

      // selective direct labels at the right edge, nudged apart
      if (L.right > 20 && ends.length) {
        ends.sort((a, b) => a.y - b.y);
        for (let i = 1; i < ends.length; i++) ends[i].y = Math.max(ends[i].y, ends[i - 1].y + 13);
        const overflow = ends[ends.length - 1].y - (L.height - L.bottom);
        if (overflow > 0) ends.forEach((e) => { e.y -= overflow; });
        for (const e of ends) {
          const label = svgEl("text", { class: "end-label", x: L.width - L.right + 8, y: e.y + 4 }, svg);
          label.textContent = e.name;
        }
      }
      this.hoverLayer = svgEl("g", {}, svg);
      this.drawHover();
    }

    indexAt(clientX) {
      const rect = this.svg.getBoundingClientRect();
      const px = ((clientX - rect.left) / rect.width) * this.L.width;
      const { t } = this.data;
      const frac = (px - this.L.left) / (this.L.width - this.L.left - this.L.right);
      return Math.max(0, Math.min(t.length - 1, Math.round(frac * (t.length - 1))));
    }

    onPointer(e) {
      if (!this.data || !this.data.t.length) return;
      this.hoverIndex = this.indexAt(e.clientX);
      this.drawHover();
      this.showTip(e.clientX, e.clientY);
    }

    keyHover(delta) {
      if (!this.data || !this.data.t.length) return;
      const n = this.data.t.length;
      this.hoverIndex = this.hoverIndex == null ? n - 1 : Math.max(0, Math.min(n - 1, this.hoverIndex + delta));
      this.drawHover();
      const rect = this.svg.getBoundingClientRect();
      const px = rect.left + (this.x(this.data.t[this.hoverIndex]) / this.L.width) * rect.width;
      this.showTip(px, rect.top + 10);
    }

    showTip(cx, cy) {
      const i = this.hoverIndex;
      const { t, values } = this.data;
      const rows = this.opts.series.map((s) => {
        const v = (values[s.key] || [])[i];
        return { color: s.color, name: s.name, value: v == null ? "–" : this.format(v), shape: this.opts.stacked ? "rect" : "line" };
      });
      if (this.opts.stacked && this.opts.showTotal !== false) {
        const total = this.opts.series.reduce((acc, s) => acc + ((values[s.key] || [])[i] || 0), 0);
        rows.push({ color: "transparent", name: "total", value: this.format(total) });
      }
      showTooltip(cx, cy, clock(t[i]), rows);
    }

    drawHover() {
      if (!this.hoverLayer) return;
      this.hoverLayer.replaceChildren();
      if (this.hoverIndex == null || !this.data) return;
      const i = this.hoverIndex;
      const { t, values } = this.data;
      const xx = this.x(t[i]);
      svgEl("line", { class: "crosshair", x1: xx, x2: xx, y1: this.L.top, y2: this.L.height - this.L.bottom }, this.hoverLayer);
      const stacks = this.opts.stacked ? this.stackedValues() : null;
      this.opts.series.forEach((s, si) => {
        const v = stacks ? (stacks[si][i][2] ? stacks[si][i][1] : null) : (values[s.key] || [])[i];
        if (v == null) return;
        const dot = svgEl("circle", { class: "hover-dot", cx: xx, cy: this.y(v), r: 4 }, this.hoverLayer);
        dot.style.fill = s.color;
      });
    }

    renderTable() {
      this.tableWrap.replaceChildren();
      if (!this.data) return;
      const table = htmlEl("table", "data-table", this.tableWrap);
      const hr = htmlEl("tr", "", htmlEl("thead", "", table));
      htmlEl("th", "", hr, "Time");
      for (const s of this.opts.series) htmlEl("th", "", hr, s.name);
      const tbody = htmlEl("tbody", "", table);
      const { t, values } = this.data;
      const step = Math.max(1, Math.floor(t.length / 10));
      for (let i = t.length - 1; i >= 0; i -= step) {
        const tr = htmlEl("tr", "", tbody);
        htmlEl("td", "", tr, clock(t[i]));
        for (const s of this.opts.series) {
          const v = (values[s.key] || [])[i];
          htmlEl("td", "", tr, v == null ? "–" : this.format(v));
        }
      }
    }
  }

  // ---------------------------------------------------- horizontal bars
  class BarChart {
    constructor(card, opts) {
      this.opts = opts;
      this.format = opts.format || ((v) => v.toFixed(1));
      Object.assign(this, buildShell(card, { ...opts, series: [] }));
      this.items = [];
      new ResizeObserver(() => this.render()).observe(this.body);
    }

    update(items) { this.items = items; this.render(); this.renderTable(); }

    render() {
      const svg = this.svg;
      svg.replaceChildren();
      const items = this.items;
      this.empty.hidden = items.length > 0;
      if (!items.length) return;
      const width = this.body.clientWidth || 400;
      const rowH = 34;
      const height = Math.max(this.opts.height || 190, items.length * rowH + 8);
      svg.style.height = `${height}px`;
      svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
      const left = 96;
      const right = 64;
      const max = niceMax(Math.max(...items.map((d) => d.value), 0.0001));
      const barW = (v) => Math.max(v > 0 ? 3 : 0, (v / max) * (width - left - right));
      items.forEach((d, i) => {
        const y0 = 6 + i * rowH;
        const name = svgEl("text", { class: "bar-name", x: 0, y: y0 + 13 }, svg);
        name.textContent = d.name;
        if (d.sub) {
          const sub = svgEl("text", { class: "tick", x: 0, y: y0 + 27 }, svg);
          sub.textContent = d.sub;
        }
        const w = barW(d.value);
        // 4px rounded data end, square at the baseline
        const h = 14;
        const by = y0 + 5;
        const r = Math.min(4, w / 2);
        const path = w > 0
          ? `M${left},${by}H${left + w - r}Q${left + w},${by} ${left + w},${by + r}V${by + h - r}Q${left + w},${by + h} ${left + w - r},${by + h}H${left}Z`
          : "";
        const track = svgEl("rect", { x: left, y: by, width: width - left - right, height: h, rx: 4 }, svg);
        track.style.fill = "var(--surface-2)";
        if (path) {
          const bar = svgEl("path", { class: "bar", d: path, tabindex: "0" }, svg);
          bar.style.fill = d.color || this.opts.color || "var(--s1)";
          const tip = (e) => {
            const rect = bar.getBoundingClientRect();
            showTooltip(e.clientX ?? rect.right, e.clientY ?? rect.top,
              d.name, [{ color: d.color || this.opts.color || "var(--s1)", name: this.opts.unit || "", value: this.format(d.value), shape: "rect" }]);
          };
          bar.addEventListener("pointermove", tip);
          bar.addEventListener("focus", (e) => tip(e));
          bar.addEventListener("pointerleave", hideTooltip);
          bar.addEventListener("blur", hideTooltip);
        }
        const label = svgEl("text", { class: "bar-label", x: left + w + 8, y: by + 11 }, svg);
        label.textContent = this.format(d.value);
      });
    }

    renderTable() {
      this.tableWrap.replaceChildren();
      const table = htmlEl("table", "data-table", this.tableWrap);
      const hr = htmlEl("tr", "", htmlEl("thead", "", table));
      htmlEl("th", "", hr, this.opts.nameHeader || "Name");
      htmlEl("th", "", hr, this.opts.unit || "Value");
      const tbody = htmlEl("tbody", "", table);
      for (const d of this.items) {
        const tr = htmlEl("tr", "", tbody);
        htmlEl("td", "", tr, d.name);
        htmlEl("td", "", tr, this.format(d.value));
      }
    }
  }

  // ------------------------------------------------------------ sparkline
  function sparkline(svg, values) {
    svg.replaceChildren();
    const pts = values.map((v, i) => [i, v]).filter((p) => p[1] != null);
    const width = svg.clientWidth || 160;
    const height = 34;
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    if (pts.length < 2) return;
    const n = values.length - 1;
    const max = Math.max(...pts.map((p) => p[1])) || 1;
    const x = (i) => (i / n) * (width - 4) + 2;
    const y = (v) => height - 3 - (v / max) * (height - 8);
    const line = pts.map((p, k) => `${k ? "L" : "M"}${x(p[0]).toFixed(1)},${y(p[1]).toFixed(1)}`).join("");
    const first = pts[0];
    const last = pts[pts.length - 1];
    svgEl("path", { class: "area", d: `${line}L${x(last[0])},${height}L${x(first[0])},${height}Z` }, svg);
    svgEl("path", { class: "line", d: line }, svg);
    svgEl("circle", { class: "end", cx: x(last[0]), cy: y(last[1]), r: 3.5 }, svg);
  }

  return { TimeSeriesChart, BarChart, sparkline, showTooltip, hideTooltip, svgEl, htmlEl, clock };
})();
