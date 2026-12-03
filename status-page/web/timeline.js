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
  const MAX_CANVAS_PX = 16_000_000; // device pixels of one canvas (iOS Safari refuses more)
  const NOT_LAUNCHED = ["waiting", "starting"]; // states of a run that has no server yet, so no region
  const NOT_LAUNCHED_LABEL = "not launched yet";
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
  let started = false, palette = null, frame = 0, lastDraw = 0;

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
      const text = [vendor, sku, state].every(v => typeof v === "string") && (typeof region === "string" || (region === null && NOT_LAUNCHED.includes(state)));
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
      const byName = ([a], [b]) => (a === null) - (b === null) || String(a).localeCompare(String(b)); // "not launched yet" last
      for (const [region, list] of [...regions.entries()].sort(byName)) {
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
  // Resizing a canvas clears it and is slow, so it is done only when the size changed; else the canvas is just cleared.
  function setupCanvas(canvas, cssHeight) {
    const w = canvas.clientWidth;
    const dpr = Math.min(window.devicePixelRatio || 1, Math.sqrt(MAX_CANVAS_PX / Math.max(1, w * cssHeight)));
    const pw = Math.round(w * dpr), ph = Math.round(cssHeight * dpr);
    const ctx = canvas.getContext("2d");
    canvas.style.height = `${cssHeight}px`;
    if (canvas.width !== pw || canvas.height !== ph) {
      canvas.width = pw;
      canvas.height = ph;
    }
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return [ctx, w];
  }

  // All redraws go through here: any number of requests in one frame draw once.
  function schedule() {
    if (!frame) frame = requestAnimationFrame(() => { frame = 0; draw(); });
  }

  function ticks(t0, t1, px) {
    const steps = [300, 900, 1800, 3600, 3 * 3600, 6 * 3600, 12 * 3600, 86400, 2 * 86400];
    const step = steps.find(s => (s / (t1 - t0)) * px >= 90) ?? 7 * 86400;
    const out = [];
    if (step < 3600) { // minutes: the same in every time zone that is a whole number of quarter hours from UTC
      for (let t = Math.ceil(t0 / step) * step; t <= t1; t += step) out.push([t, step]);
      return out;
    }
    // Hours and days on local time, by calendar arithmetic, so a clock change in view does not shift the ticks.
    const d = new Date(t0 * 1000);
    d.setMinutes(0, 0, 0);
    if (step >= 86400) d.setHours(0);
    else d.setHours(Math.floor(d.getHours() / (step / 3600)) * (step / 3600));
    for (; d.getTime() / 1000 <= t1; ) {
      if (d.getTime() / 1000 >= t0) out.push([d.getTime() / 1000, step]);
      if (step >= 86400) d.setDate(d.getDate() + step / 86400); else d.setHours(d.getHours() + step / 3600);
    }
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
    if (follow) viewEnd += now - lastDraw; // the view moves with time
    lastDraw = now;
    clampView();
    const height = layout();
    const [ctx, w] = setupCanvas($("tl-chart"), Math.max(height, 60));
    const [actx] = setupCanvas($("tl-axis"), 28);
    const L = labelWidth(), plotW = w - L, t0 = viewEnd - span;
    const x = t => L + ((t - t0) / span) * plotW;
    const nowX = x(now);
    hits = [];

    actx.textBaseline = "middle";
    actx.font = "600 12px Inter, system-ui, sans-serif";
    const nowW = actx.measureText("now").width, nowLeft = nowX - nowW - 4; // the "now" label sits left of its line
    actx.font = "12px Inter, system-ui, sans-serif"; actx.fillStyle = col.muted;
    for (const [t, step] of ticks(t0, viewEnd, plotW)) {
      const px = x(t), text = fmtTick(t, step), tx = px + 4;
      ctx.fillStyle = col.line; ctx.fillRect(px, 0, 1, height);
      const overlapsNow = nowX > L && tx < nowX + 4 && tx + actx.measureText(text).width > nowLeft - 4;
      if (px > L && !overlapsNow) { actx.fillStyle = col.muted; actx.fillText(text, tx, 14); }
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
      const region = row.region ?? NOT_LAUNCHED_LABEL;
      ctx.font = "12px 'Roboto Mono', ui-monospace, monospace"; ctx.textBaseline = "top";
      if (L) { // a solid column, so boxes scroll under the name
        ctx.fillStyle = col.bg; ctx.fillRect(0, row.y, L - 1, row.h - 1);
        ctx.fillStyle = col.muted;
        ctx.fillText(ellipsis(ctx, region, L - 16), 12, row.y + REGION_PAD + 1);
      } else { ctx.fillStyle = col.muted; ctx.fillText(ellipsis(ctx, region, w - 16), 8, row.y + REGION_PAD); }
    }

    if (nowX > L && nowX < w) {
      ctx.fillStyle = col["spot"]; ctx.globalAlpha = 0.8; ctx.fillRect(nowX, 0, 1.5, height); ctx.globalAlpha = 1;
      actx.fillStyle = col["spot"]; actx.font = "600 12px Inter, system-ui, sans-serif"; actx.fillText("now", nowLeft, 14);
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
    hits.push({ y0: y, y1: y + LANE, x0: Math.max(x0, L), x1, box: b }); // never in the label column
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
    add("region", b.region === null ? NOT_LAUNCHED_LABEL : b.zone ? `${b.region} / ${b.zone}` : b.region);
    if (b.region !== null) add("capacity", b.cap || "unknown");
    add("state", STATE_LABEL[b.state]);
    add("started", when(b.start));
    if (b.startup !== null) add("start-up took", dur(b.startup - b.start));
    if (b.state === "running") add("up for", dur(nowS() - b.start));
    else if (!["waiting", "starting"].includes(b.state)) add("ran for", dur(b.end - b.start));
    else add(b.state === "waiting" ? "waiting for" : "starting for", dur(nowS() - b.start));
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

  function followNow() { // the present at the right edge, and the view moving with it
    viewEnd = nowS() + span * 0.05;
    lastDraw = nowS();
    setFollow(true);
  }

  function setFollow(on) {
    follow = on;
    $("tl-now").classList.toggle("on", on);
    $("tl-now").setAttribute("aria-pressed", String(on));
  }

  function pan(newEnd) { // any pan stops following
    viewEnd = newEnd;
    setFollow(false);
    schedule();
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
    viewEnd = anchor + (1 - frac) * span;
    clampView();
    setFollow(follow && viewEnd >= nowS()); // following goes on while the present stays in view
    schedule();
  }

  const pointers = new Map();
  let dragStart = null, pinchStart = null, dragged = false;
  const plotPx = () => $("tl-chart").clientWidth - labelWidth();

  function bindView() {
    const chart = $("tl-chart"), tip = $("tl-tip");
    for (const canvas of [chart, $("tl-axis")]) {
      canvas.addEventListener("wheel", ev => {
        if (ev.ctrlKey || ev.metaKey) { ev.preventDefault(); zoomAt(Math.exp(ev.deltaY * 0.01), ev.clientX); }
        else if (Math.abs(ev.deltaX) > Math.abs(ev.deltaY)) { ev.preventDefault(); pan(viewEnd + (ev.deltaX / plotPx()) * span); }
      }, { passive: false });
      canvas.addEventListener("pointerdown", ev => {
        if (ev.pointerType === "mouse" && ev.button !== 0) return;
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
          if (dragged) pan(dragStart.end - (dx / plotPx()) * span); // a tap or click must not stop following
        }
      } else if (ev.pointerType === "mouse" && ev.target === chart) {
        const h = hitAt(ev);
        if (h && h.box) showTip(h.box, ev.clientX, ev.clientY); else tip.hidden = true;
      }
    });
    const release = ev => {
      pointers.delete(ev.pointerId);
      if (pointers.size < 2) pinchStart = null;
      if (pointers.size === 1) dragStart = { x: [...pointers.values()][0], end: viewEnd }; // the finger left continues as a drag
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
        tip.hidden = true; schedule();
      } else if (h && h.box) showTip(h.box, ev.clientX, ev.clientY);
      else tip.hidden = true;
    });
    $("tl-scroll").addEventListener("scroll", () => { tip.hidden = true; });
    for (const b of document.querySelectorAll("[data-range]")) {
      b.addEventListener("click", () => { span = Number(b.dataset.range); followNow(); markRange(); schedule(); });
    }
    $("tl-now").addEventListener("click", () => { followNow(); schedule(); });
    window.addEventListener("resize", schedule);
    if (document.fonts) document.fonts.ready.then(schedule); // the canvas text uses the page fonts
    setInterval(() => { if (follow) schedule(); }, REDRAW_MS); // keeps the live edges moving between data refreshes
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
      followNow();
      markRange();
      bindView();
    }
    const up = servers.filter(b => b.state === "running").length;
    $("tl-meta").textContent = `${servers.length} servers in the last ${windowDays} days, ${up} up now. Times are in your local time zone.`;
    schedule();
  }

  window.renderTimeline = renderTimeline;
})();
