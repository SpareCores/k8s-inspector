// "Servers over time": one canvas for the rows and one for the time axis, no libraries. app.js calls renderTimeline() on
// every refresh with `timeline` from status.json and the vendor names; the view (range, position, collapsed clouds)
// lives here and survives refreshes. Text is drawn on the canvas or set with textContent, never parsed as markup.
"use strict";

(() => {
  const LANE = 16, GAP = 3, VENDOR_ROW = 30, REGION_PAD = 6, REGION_LABEL = 16; // px
  const PHONE_PX = 600; // below this width the region name sits above its lanes instead of in a left column
  const WIDE_LABEL_PX = 170;
  const MIN_SPAN = 600, MAX_SPAN = 7 * 86400, DEFAULT_SPAN = 6 * 3600; // seconds
  const REDRAW_MS = 10_000;
  const STATE_LABEL = {
    Completed: "completed", SpotInterrupted: "spot interrupted", NodeLost: "node lost", ProvisioningFailed: "provisioning failed",
    LaunchFailed: "launch failed", SpotUnavailable: "spot unavailable", SpotRejected: "spot rejected", Cancelled: "cancelled",
    HarnessError: "harness error", running: "running", waiting: "waiting for capacity", starting: "starting",
  };

  const $ = id => document.getElementById(id);
  let servers = [], names = new Map(), windowDays = 7;
  let rows = [], hits = [];
  let span = DEFAULT_SPAN, viewEnd = 0, follow = true;
  const collapsed = new Set();
  let started = false, palette = null;

  const nowS = () => Date.now() / 1000;
  const live = b => b.end === null;
  const labelWidth = () => ($("tl-chart").clientWidth < PHONE_PX ? 0 : WIDE_LABEL_PX);

  // The colours are the page's CSS tokens, read once.
  function colors() {
    if (!palette) {
      const css = name => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
      palette = { spot: css("--emerald"), "on-demand": css("--sky-400"), unknown: css("--muted"), wait: css("--yellow"), red: css("--red"),
        text: css("--text-soft"), muted: css("--muted"), bg: css("--secondary"), vendorBg: css("--primary"), box: css("--primary"),
        line: "rgb(52 211 153 / 18%)", edge: "#ffffff" };
    }
    return palette;
  }

  // Rows of the status document -> boxes. A row of the wrong shape is skipped.
  function parse(timeline) {
    const out = [];
    if (!timeline || !Array.isArray(timeline.servers)) return out;
    for (const r of timeline.servers) {
      if (!Array.isArray(r) || r.length !== 9) continue;
      const [vendor, region, zone, sku, cap, start, startup, end, state] = r;
      const text = [vendor, region, sku, state].every(v => typeof v === "string");
      const time = v => typeof v === "number" && Number.isFinite(v);
      if (!text || !Object.hasOwn(STATE_LABEL, state) || !time(start) || !(startup === null || time(startup)) || !(end === null || time(end))) continue;
      out.push({ vendor, region, zone: typeof zone === "string" ? zone : null, sku, cap, start, startup, end, state });
    }
    return out;
  }

  // ---------- layout: cloud -> region -> lanes. Only the boxes in view count, so empty regions and clouds vanish.
  function layout() {
    const byVendor = new Map(), t0 = viewEnd - span, now = nowS();
    for (const b of servers) {
      if (b.start > viewEnd || (b.end ?? now) < t0) continue;
      if (!byVendor.has(b.vendor)) byVendor.set(b.vendor, new Map());
      const regions = byVendor.get(b.vendor);
      if (!regions.has(b.region)) regions.set(b.region, []);
      regions.get(b.region).push(b);
    }
    // Clouds with live servers first, then the busiest.
    const score = regions => [...regions.values()].flat().reduce((s, b) => s + (live(b) ? 1000 : 1), 0);
    const vendors = [...byVendor.entries()].sort((a, b) => score(b[1]) - score(a[1]) || a[0].localeCompare(b[0]));
    const labelH = labelWidth() ? 0 : REGION_LABEL;

    rows = [];
    let y = 0;
    for (const [vendor, regions] of vendors) {
      const all = [...regions.values()].flat();
      rows.push({ type: "vendor", vendor, y, h: VENDOR_ROW, live: all.filter(live).length });
      y += VENDOR_ROW;
      if (collapsed.has(vendor)) continue;
      for (const [region, list] of [...regions.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
        const lanes = []; // the end of the last box of each lane
        for (const b of list.sort((p, q) => p.start - q.start)) {
          let lane = lanes.findIndex(end => end <= b.start - 60);
          if (lane < 0) { lane = lanes.length; lanes.push(0); }
          lanes[lane] = b.end ?? Infinity;
          b.lane = lane;
        }
        const h = lanes.length * (LANE + GAP) + REGION_PAD * 2 + labelH;
        rows.push({ type: "region", vendor, region, y, h, boxes: list, top: y + REGION_PAD + labelH });
        y += h;
      }
    }
    return y;
  }

  // ---------- drawing
  function setupCanvas(canvas, cssHeight) {
    const dpr = window.devicePixelRatio || 1, w = canvas.clientWidth;
    canvas.style.height = `${cssHeight}px`;
    canvas.width = Math.round(w * dpr);
    canvas.height = Math.round(cssHeight * dpr);
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return [ctx, w];
  }

  function ticks(t0, t1, px) {
    const steps = [300, 900, 1800, 3600, 3 * 3600, 6 * 3600, 12 * 3600, 86400, 2 * 86400];
    const step = steps.find(s => (s / (t1 - t0)) * px >= 90) ?? 7 * 86400;
    const out = [];
    for (let t = Math.ceil(t0 / step) * step; t <= t1; t += step) out.push([t, step]);
    return out;
  }

  function fmtTick(t, step) {
    const d = new Date(t * 1000);
    const hm = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false });
    return step >= 86400 || (d.getHours() === 0 && d.getMinutes() === 0) ? d.toLocaleDateString([], { month: "short", day: "numeric" }) : hm;
  }

  function ellipsis(ctx, s, max) {
    if (ctx.measureText(s).width <= max) return s;
    while (s.length > 1 && ctx.measureText(`${s}…`).width > max) s = s.slice(0, -1);
    return `${s}…`;
  }

  function draw() {
    if (!started) return;
    const col = colors(), now = nowS();
    if (follow) viewEnd = now + span * 0.05;
    const height = layout();
    const [ctx, w] = setupCanvas($("tl-chart"), Math.max(height, 60));
    const [actx] = setupCanvas($("tl-axis"), 28);
    const L = labelWidth(), plotW = w - L, t0 = viewEnd - span;
    const x = t => L + ((t - t0) / span) * plotW;
    const nowX = x(now);
    hits = [];

    actx.font = "12px Inter, system-ui, sans-serif"; actx.fillStyle = col.muted; actx.textBaseline = "middle";
    for (const [t, step] of ticks(t0, viewEnd, plotW)) {
      const px = x(t);
      ctx.fillStyle = col.line; ctx.fillRect(px, 0, 1, height);
      if (px > L && Math.abs(px - nowX) > 48) actx.fillText(fmtTick(t, step), px + 4, 14); // clear of the "now" label
    }

    if (!rows.length) {
      ctx.fillStyle = col.muted; ctx.font = "14px Inter, system-ui, sans-serif"; ctx.textBaseline = "middle";
      ctx.fillText("No servers in this time range.", 12, 30);
    }
    for (const row of rows) {
      if (row.type === "vendor") {
        drawVendor(ctx, row, w, L, col);
        continue;
      }
      ctx.fillStyle = col.line; ctx.fillRect(0, row.y + row.h - 1, w, 1);
      ctx.save(); ctx.beginPath(); ctx.rect(L, row.y, plotW, row.h); ctx.clip();
      for (const b of row.boxes) drawBox(ctx, b, row, x, now, L, plotW, col);
      ctx.restore();
      ctx.fillStyle = col.muted; ctx.font = "12px 'Roboto Mono', ui-monospace, monospace"; ctx.textBaseline = "top";
      if (L) { // a solid column, so boxes scroll under the name
        ctx.fillStyle = col.bg; ctx.fillRect(0, row.y, L - 1, row.h - 1);
        ctx.fillStyle = col.muted;
        ctx.fillText(ellipsis(ctx, row.region, L - 16), 12, row.y + REGION_PAD + 1);
      } else ctx.fillText(ellipsis(ctx, row.region, w - 16), 8, row.y + REGION_PAD);
    }

    if (nowX > L && nowX < w) {
      ctx.fillStyle = col["spot"]; ctx.globalAlpha = 0.8; ctx.fillRect(nowX, 0, 1.5, height); ctx.globalAlpha = 1;
      actx.fillStyle = col["spot"]; actx.font = "600 12px Inter, system-ui, sans-serif"; actx.fillText("now", nowX - 30, 14);
    }
  }

  function drawVendor(ctx, row, w, L, col) {
    const name = names.get(row.vendor) || row.vendor, title = `${collapsed.has(row.vendor) ? "▸" : "▾"} ${name}`;
    ctx.fillStyle = col.vendorBg; ctx.fillRect(0, row.y, w, row.h);
    ctx.fillStyle = col.text; ctx.font = "600 14px Inter, system-ui, sans-serif"; ctx.textBaseline = "middle";
    ctx.fillText(title, 8, row.y + row.h / 2);
    if (row.live) {
      ctx.fillStyle = col.muted; ctx.font = "13px Inter, system-ui, sans-serif";
      ctx.fillText(`${row.live} running now`, Math.max(L, 8 + ctx.measureText(title).width + 24), row.y + row.h / 2);
    }
    hits.push({ y0: row.y, y1: row.y + row.h, x0: 0, x1: w, vendor: row.vendor });
  }

  function drawBox(ctx, b, row, x, now, L, plotW, col) {
    const y = row.top + b.lane * (LANE + GAP), x0 = x(b.start), x1 = Math.max(x(b.end ?? now), x0 + 2);
    if (x1 < L || x0 > L + plotW) return;
    if (b.state === "waiting" || b.state === "starting") { // not up yet: an outline only
      ctx.setLineDash([4, 3]); ctx.strokeStyle = b.state === "waiting" ? col.wait : col.muted; ctx.lineWidth = 1;
      ctx.strokeRect(x0 + 0.5, y + 0.5, x1 - x0 - 1, LANE - 1); ctx.setLineDash([]);
    } else {
      const color = col[b.cap] || col.unknown;
      const xr = b.startup === null ? x1 : Math.min(Math.max(x(b.startup), x0), x1); // light: start-up, solid: the benchmark
      ctx.fillStyle = color; ctx.globalAlpha = 0.35; ctx.fillRect(x0, y, xr - x0, LANE);
      ctx.globalAlpha = 1; ctx.fillRect(xr, y, x1 - xr, LANE);
      if (b.state === "SpotInterrupted" || b.state === "NodeLost") {
        const cap = Math.min(4, x1 - x0);
        ctx.fillStyle = b.state === "NodeLost" ? col.wait : col.red; ctx.fillRect(x1 - cap, y, cap, LANE);
      }
      if (live(b)) { ctx.fillStyle = col.edge; ctx.globalAlpha = 0.9; ctx.fillRect(x1 - 2, y, 2, LANE); ctx.globalAlpha = 1; }
    }
    ctx.font = "11px 'Roboto Mono', ui-monospace, monospace"; ctx.textBaseline = "middle";
    const tx = Math.max(x0, L) + 4, room = x1 - tx - 4;
    if (room > 30) {
      ctx.fillStyle = b.state === "waiting" ? col.wait : b.state === "starting" ? col.muted : col.box;
      ctx.fillText(ellipsis(ctx, b.sku, room), tx, y + LANE / 2 + 1);
    }
    hits.push({ y0: y, y1: y + LANE, x0, x1, box: b });
  }

  // ---------- tooltip
  const dur = s => (s < 90 ? `${Math.round(s)} s` : s < 5400 ? `${Math.round(s / 60)} min` : `${(s / 3600).toFixed(1)} h`);
  const when = t => new Date(t * 1000).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hour12: false });

  function showTip(b, px, py) {
    const tip = $("tl-tip"), lines = [];
    const add = (k, v) => {
      const line = document.createElement("div"), key = document.createElement("span");
      key.className = "k"; key.textContent = `${k} `;
      line.append(key, v);
      lines.push(line);
    };
    const title = document.createElement("b");
    title.textContent = b.sku;
    add("cloud", names.get(b.vendor) || b.vendor);
    add("region", b.zone ? `${b.region} / ${b.zone}` : b.region);
    add("capacity", b.cap || "unknown");
    add("state", STATE_LABEL[b.state]);
    add("started", when(b.start));
    if (b.startup !== null) add("start-up took", dur(b.startup - b.start));
    if (b.state === "running") add("up for", dur(nowS() - b.start));
    else if (!["waiting", "starting"].includes(b.state)) add("ran for", dur(b.end - b.start));
    else add("waiting for", dur(nowS() - b.start));
    tip.replaceChildren(title, ...lines);
    tip.hidden = false;
    const frame = tip.parentElement.getBoundingClientRect();
    const left = Math.min(px - frame.left + 12, frame.width - tip.offsetWidth - 8);
    const below = py - frame.top + 14;
    const top = below + tip.offsetHeight > frame.height ? py - frame.top - tip.offsetHeight - 10 : below;
    tip.style.left = `${Math.max(8, left)}px`;
    tip.style.top = `${Math.max(8, top)}px`;
  }

  function hitAt(ev) {
    const r = $("tl-chart").getBoundingClientRect(), px = ev.clientX - r.left, py = ev.clientY - r.top;
    for (let i = hits.length - 1; i >= 0; i--) {
      const h = hits[i];
      if (py >= h.y0 && py <= h.y1 && px >= h.x0 - 2 && px <= h.x1 + 2) return h;
    }
    return null;
  }

  // ---------- view: drag or swipe pans, pinch or Ctrl + wheel zooms, a horizontal wheel pans, a vertical wheel scrolls the rows
  function clampView() { // no further than the window of the data, and no further into the future than the follow position
    const now = nowS();
    viewEnd = Math.min(Math.max(viewEnd, now - windowDays * 86400 + span * 0.1), now + span * 0.05);
  }

  function setFollow(on) {
    follow = on;
    $("tl-now").classList.toggle("on", on);
    $("tl-now").setAttribute("aria-pressed", String(on));
  }

  function moved(newEnd) {
    viewEnd = newEnd;
    clampView();
    setFollow(viewEnd >= nowS());
    draw();
  }

  function markRange() {
    for (const b of document.querySelectorAll("[data-range]")) b.classList.toggle("on", Number(b.dataset.range) === span);
  }

  function zoomAt(factor, clientX) {
    const r = $("tl-chart").getBoundingClientRect(), L = labelWidth();
    const frac = Math.min(Math.max((clientX - r.left - L) / (r.width - L), 0), 1);
    const anchor = viewEnd - span + frac * span;
    span = Math.min(Math.max(span * factor, MIN_SPAN), MAX_SPAN);
    markRange();
    moved(anchor + (1 - frac) * span);
  }

  const pointers = new Map();
  let dragStart = null, pinchStart = null, dragged = false;
  const plotPx = () => $("tl-chart").clientWidth - labelWidth();

  function bindView() {
    const chart = $("tl-chart"), tip = $("tl-tip");
    for (const canvas of [chart, $("tl-axis")]) {
      canvas.addEventListener("wheel", ev => {
        if (ev.ctrlKey || ev.metaKey) { ev.preventDefault(); zoomAt(Math.exp(ev.deltaY * 0.01), ev.clientX); }
        else if (Math.abs(ev.deltaX) > Math.abs(ev.deltaY)) { ev.preventDefault(); moved(viewEnd + (ev.deltaX / plotPx()) * span); }
      }, { passive: false });
      canvas.addEventListener("pointerdown", ev => {
        pointers.set(ev.pointerId, ev.clientX); dragged = false;
        if (pointers.size === 1) dragStart = { x: ev.clientX, end: viewEnd };
        if (pointers.size === 2) {
          const xs = [...pointers.values()];
          pinchStart = { d: Math.abs(xs[0] - xs[1]), span, mid: (xs[0] + xs[1]) / 2 };
        }
      });
    }
    window.addEventListener("pointermove", ev => {
      if (pointers.has(ev.pointerId)) {
        pointers.set(ev.pointerId, ev.clientX);
        if (pointers.size === 2 && pinchStart) {
          const xs = [...pointers.values()], d = Math.abs(xs[0] - xs[1]);
          if (d > 10) zoomAt((pinchStart.span * pinchStart.d / d) / span, pinchStart.mid);
          dragged = true;
        } else if (dragStart) {
          const dx = ev.clientX - dragStart.x;
          if (Math.abs(dx) > 4) { dragged = true; document.body.classList.add("tl-dragging"); tip.hidden = true; }
          moved(dragStart.end - (dx / plotPx()) * span);
        }
      } else if (ev.pointerType === "mouse" && ev.target === chart) {
        const h = hitAt(ev);
        if (h && h.box) showTip(h.box, ev.clientX, ev.clientY); else tip.hidden = true;
      }
    });
    const release = ev => {
      pointers.delete(ev.pointerId);
      if (pointers.size < 2) pinchStart = null;
      if (pointers.size === 0) { dragStart = null; document.body.classList.remove("tl-dragging"); }
    };
    window.addEventListener("pointerup", release);
    window.addEventListener("pointercancel", release);
    chart.addEventListener("mouseleave", () => { tip.hidden = true; });
    chart.addEventListener("click", ev => {
      if (dragged) return;
      const h = hitAt(ev);
      if (h && h.vendor) {
        if (!collapsed.delete(h.vendor)) collapsed.add(h.vendor);
        tip.hidden = true; draw();
      } else if (h && h.box) showTip(h.box, ev.clientX, ev.clientY);
      else tip.hidden = true;
    });
    $("tl-scroll").addEventListener("scroll", () => { tip.hidden = true; });
    for (const b of document.querySelectorAll("[data-range]")) {
      b.addEventListener("click", () => { span = Number(b.dataset.range); setFollow(true); markRange(); draw(); });
    }
    $("tl-now").addEventListener("click", () => { setFollow(true); draw(); });
    window.addEventListener("resize", draw);
    if (document.fonts) document.fonts.ready.then(draw); // the canvas text uses the page fonts
    setInterval(() => { if (follow) draw(); }, REDRAW_MS); // keeps the live edges moving between data refreshes
  }

  // Called by app.js on every refresh. A document without a timeline (an older collector) hides the section.
  function renderTimeline(timeline, vendorNames) {
    servers = parse(timeline);
    names = vendorNames;
    $("timeline").hidden = !timeline || !Array.isArray(timeline.servers);
    if ($("timeline").hidden) return;
    windowDays = Number.isInteger(timeline.days) && timeline.days > 0 ? Math.min(timeline.days, 30) : 7;
    if (!started) {
      started = true;
      viewEnd = nowS() + span * 0.05;
      markRange();
      bindView();
    }
    const up = servers.filter(b => b.state === "running").length;
    $("tl-meta").textContent = `${servers.length} servers in the last ${windowDays} days, ${up} up now. Times are in your local time zone.`;
    draw();
  }

  window.renderTimeline = renderTimeline;
})();
