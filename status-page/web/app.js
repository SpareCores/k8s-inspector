// Renders data/status.json. Builds the DOM with createElement/textContent only (no innerHTML), so data is never parsed as
// markup; the CSP also enforces Trusted Types.
"use strict";

const REFRESH_MS = 60_000;
const STALE_MIN = 10;
const MIN_SAMPLES = 20; // a statistic over fewer samples shows its count instead of a value
const MIN_NODE_HOURS = 50; // the interruption rate needs this much spot server time as well
const MAX_STATUS_BYTES = 1024 * 1024; // the collector caps it at 512 KB; anything bigger is not ours
const VENDOR_RE = /^[a-z][a-z0-9-]{1,31}$/;
const LOGO_RE = /^https:\/\/sparecores\.com\/assets\/images\/vendors\/[a-z0-9-]{1,40}\.svg$/; // same pattern as the collector
const PHASE_LABEL = { Pending: "Queued", Provisioning: "Starting server", Running: "Benchmarking", Releasing: "Releasing server", Publishing: "Publishing" };
const OUTCOME = new Map([["Done", ["Completed", ""]], ["Failed", ["Failed", "bad"]], ["Cancelled", ["Cancelled", "warn"]]]);

let names = new Map();
let logos = new Map();
const TASK_STATES = new Set(["done", "running", "failed", "pending"]);
const nameOf = v => names.get(v) || v;

function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = String(text);
  return e;
}

function add(parent, ...kids) { for (const k of kids) if (k) parent.append(k); return parent; }

// Link to the server's page on sparecores.com. The SKU is the api_reference used in its URLs. The fixed origin and
// the same patterns as the collector keep the href to that one path shape; anything else renders as plain text.
const SERVER_PAGE = "https://sparecores.com/server/";
const VENDOR_PAGE = "https://sparecores.com/vendors/";
const SKU_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
function serverLink(cls, vendor, sku) {
  if (!VENDOR_RE.test(vendor) || !SKU_RE.test(sku)) return el("span", cls, sku);
  const a = el("a", cls, sku);
  a.href = SERVER_PAGE + encodeURIComponent(vendor) + "/" + encodeURIComponent(sku);
  a.rel = "noopener noreferrer";
  a.title = "Server details on sparecores.com";
  return a;
}

function fmtInt(n) { return n === null || n === undefined ? "–" : Number(n).toLocaleString("en-US"); }

function ago(iso, now) {
  if (!iso) return "–";
  const min = Math.max(0, Math.round((now - Date.parse(iso)) / 60000));
  if (min < 1) return "just now";
  if (min < 60) return `${min} min ago`;
  const h = Math.floor(min / 60);
  if (h < 48) return `${h} h ago`;
  return `${Math.floor(h / 24)} days ago`;
}

function duration(minutes) {
  if (minutes === null || minutes === undefined) return "–";
  if (minutes < 60) return `${minutes} min`;
  return `${Math.floor(minutes / 60)} h ${String(minutes % 60).padStart(2, "0")} min`;
}

// The logo URL comes from Keeper through the collector and is checked again here. The image sits on a white tile
// (CSS), the way sparecores.com shows it. A logo that fails to load is removed with its tile.
function vendorLogo(vendor, cls) {
  const url = logos.get(vendor);
  if (!VENDOR_RE.test(vendor) || typeof url !== "string" || !LOGO_RE.test(url)) return null;
  const tile = el("span", cls || "vlogo");
  const img = el("img");
  img.alt = "";
  img.width = 32; img.height = 32;
  img.src = url;
  img.addEventListener("error", () => tile.remove(), { once: true });
  tile.append(img);
  return tile;
}

// The cloud's name links to its vendor page on sparecores.com, built the same way as serverLink.
function vendorName(cls, vendor) {
  if (!VENDOR_RE.test(vendor)) return el("span", cls, nameOf(vendor));
  const a = el("a", cls, nameOf(vendor));
  a.href = VENDOR_PAGE + encodeURIComponent(vendor);
  a.rel = "noopener noreferrer";
  a.title = "Cloud details on sparecores.com";
  return a;
}

function vendorCell(vendor) {
  return add(el("div", "vcell"), vendorLogo(vendor), vendorName(null, vendor));
}

function pctOf(part, whole) { return whole ? `${Math.round(100 * part / whole)}%` : "–"; }

function capacityBadge(cap) {
  if (cap === "spot") return el("span", "badge info", "spot");
  if (cap === "on-demand") return el("span", "badge plain", "on-demand");
  return null;
}

function renderTiles(d) {
  const running = d.active.filter(a => a.phase !== "Pending").length;
  const queued = d.active.length - running;
  const week = d.vendors.reduce((s, v) => s + (v.runs7d || 0), 0);
  const servers = d.vendors.reduce((s, v) => s + (v.benchmarked || 0), 0);
  const offered = d.vendors.reduce((s, v) => s + (v.offered || 0), 0);
  const covered = d.vendors.reduce((s, v) => s + (v.offeredBenchmarked || 0), 0);
  document.getElementById("t-active").textContent = fmtInt(running);
  document.getElementById("t-queued").textContent = fmtInt(queued);
  document.getElementById("t-week").textContent = fmtInt(week);
  document.getElementById("t-servers").textContent = fmtInt(servers);
  document.getElementById("t-coverage").textContent = offered ? `${Math.floor(100 * covered / offered)}%` : "–";
  document.getElementById("live-dot").classList.toggle("on", running > 0);
}

function renderNow(d, now) {
  const root = document.getElementById("now");
  root.replaceChildren();
  if (!d.active.length) {
    const last = d.recent[0];
    const card = el("div", "sc-card idle");
    const icon = add(el("div", "idle-icon"), el("span"));
    const text = el("div");
    add(text, el("h3", null, "The cluster is idle"),
      el("p", null, "No benchmark is running or queued right now." +
        (last ? ` The last run finished ${ago(last.endedAt, now)}.` : "")));
    root.append(add(card, icon, text));
    return;
  }
  const grid = el("div", "runs");
  for (const a of d.active) {
    const card = el("article", a.phase === "Pending" ? "sc-card run queued" : "sc-card run");
    const title = add(el("div", "run-title"), serverLink("run-sku", a.vendor, a.sku), vendorName("run-vendor", a.vendor));
    const phase = el("span", a.phase === "Pending" ? "badge plain" : a.phase === "Running" ? "badge" : "badge info", (Object.hasOwn(PHASE_LABEL, a.phase) ? PHASE_LABEL[a.phase] : a.phase));
    add(card, add(el("div", "run-head"), vendorLogo(a.vendor), title, phase));

    if (a.total) {
      const bar = el("div", "progress");
      const fill = el("div");
      fill.style.width = `${Math.min(100, Math.round(100 * a.done / a.total))}%`;
      bar.setAttribute("role", "progressbar");
      bar.setAttribute("aria-valuemin", "0");
      bar.setAttribute("aria-valuemax", String(a.total));
      bar.setAttribute("aria-valuenow", String(a.done));
      add(card, add(bar, fill));
    }
    const facts = el("div", "run-facts");
    const running = a.tasks.find(t => t.state === "running");
    if (a.total) add(facts, add(el("span"), el("b", null, `${a.done}/${a.total}`), document.createTextNode(" tasks")));
    if (running) add(facts, add(el("span"), document.createTextNode("now "), el("b", null, running.name)));
    if (a.startedAt) add(facts, el("span", null, `started ${ago(a.startedAt, now)}`));
    else if (a.queuedAt) add(facts, el("span", null, `queued ${ago(a.queuedAt, now)}`));
    if (a.region) add(facts, el("span", null, a.region));
    if (a.attempt > 1) add(facts, el("span", null, `attempt ${a.attempt}`));
    add(facts, capacityBadge(a.capacity));
    add(card, facts);

    if (a.tasks.length) {
      const tasks = el("div", "tasks");
      for (const t of a.tasks) add(tasks, el("span", `task ${TASK_STATES.has(t.state) ? t.state : "pending"}`, t.name));
      add(card, tasks);
    }
    grid.append(card);
  }
  root.append(grid);
}

function renderChart(d) {
  const chart = document.getElementById("chart");
  const axis = el("div", "chart-x");
  chart.replaceChildren();
  const totals = d.daily.map(x => Object.values(x.byVendor).reduce((s, n) => s + n, 0));
  const max = Math.max(1, ...totals);
  d.daily.forEach((x, i) => {
    const n = totals[i];
    const bar = el("div", "bar");
    const fill = el("div", n ? "bar-fill" : "bar-fill zero");
    fill.style.height = `${Math.max(1, Math.round(85 * n / max))}%`;
    bar.title = `${x.day}: ${n} runs` + Object.entries(x.byVendor).map(([v, c]) => `\n${nameOf(v)}: ${c}`).join("");
    add(chart, add(bar, el("span", "bar-n", n || ""), fill));
    const date = new Date(`${x.day}T00:00:00Z`);
    axis.append(el("span", null, date.toLocaleDateString("en-GB", { day: "numeric", month: "short", timeZone: "UTC" })));
  });
  const old = chart.parentElement.querySelector(".chart-x");
  if (old) old.remove();
  chart.after(axis);
}

function renderCoverage(d) {
  const body = document.querySelector("#coverage tbody");
  body.replaceChildren();
  const rows = [...d.vendors].sort((a, b) => (b.offered || 0) - (a.offered || 0));
  for (const v of rows) {
    const tr = el("tr");
    const pct = v.offered ? Math.floor(100 * v.offeredBenchmarked / v.offered) : null;
    const cov = el("div", "cov");
    if (pct !== null) {
      const track = el("div", "cov-track");
      const fill = el("div");
      fill.style.width = `${pct}%`;
      add(cov, add(track, fill), el("span", "cov-pct", `${pct}%`));
    } else add(cov, el("span", "muted", "no listing"));
    const td = (cls, text) => el("td", cls, text);
    add(tr, add(el("td"), vendorCell(v.vendor)), td("num", fmtInt(v.offered)), td("num", fmtInt(v.offeredBenchmarked)),
      add(el("td"), cov), td("num", fmtInt(v.benchmarked)));
    body.append(tr);
  }
}

function renderWeek(d) {
  const body = document.querySelector("#week tbody");
  body.replaceChildren();
  const rows = [...d.vendors].sort((a, b) => (b.runs7d + b.failed7d) - (a.runs7d + a.failed7d));
  for (const v of rows) {
    const td = (text) => el("td", "num", text);
    add(body, add(el("tr"), add(el("td"), vendorCell(v.vendor)), td(fmtInt(v.runs7d)), td(v.failed7d ? fmtInt(v.failed7d) : "–"),
      td(pctOf(v.spotRuns7d, v.capacityKnown7d)), td(v.spotReclaims7d ? fmtInt(v.spotReclaims7d) : "–"),
      td(duration(v.medianMinutes7d)), td(v.new7d ? fmtInt(v.new7d) : "–")));
  }
}

function fmtSeconds(s) {
  if (s === null || s === undefined) return "–";
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${(s / 60).toFixed(1)} min`;
  return `${(s / 3600).toFixed(1)} h`;
}

// A table cell for a statistic over n samples: the value with smaller lines below it, or only "n=<count>" (dimmed)
// while the sample is too small to show a rate or a percentile. Nothing is hidden in a tooltip.
function statCell(n, value, subs, enough = n >= MIN_SAMPLES) {
  const td = el("td", "num");
  if (!n) { td.textContent = "–"; return td; }
  if (!enough) { td.className = "num dim"; td.textContent = `n=${n}`; return td; }
  td.append(value);
  for (const sub of subs || []) td.append(el("span", "sub", sub));
  return td;
}

function startCell(s) {
  const parts = `API ${fmtSeconds(s.apiS)} · boot ${fmtSeconds(s.bootS)} · join ${fmtSeconds(s.joinS)}`;
  return statCell(s.n, fmtSeconds(s.medianS), [`p90 ${fmtSeconds(s.p90S)}`, parts]);
}

function renderReliability(d) {
  const body = document.querySelector("#reliability tbody");
  body.replaceChildren();
  const rows = d.reliability.filter(v => v && v.startSpot && v.startOnDemand && v.spotWait);
  rows.sort((a, b) => (b.startSpot.n + b.startOnDemand.n) - (a.startSpot.n + a.startOnDemand.n));
  for (const v of rows) {
    try {
      const per100h = v.spotNodeHours > 0 ? (100 * v.spotInterrupted / v.spotNodeHours).toFixed(1) : "–";
      add(body, add(el("tr"), add(el("td"), vendorCell(v.vendor)),
        startCell(v.startSpot), startCell(v.startOnDemand),
        statCell(v.spotWait.n, fmtSeconds(v.spotWait.medianS), [`p90 ${fmtSeconds(v.spotWait.p90S)}`]),
        statCell(v.spotTypes, pctOf(v.spotTypesWithoutSpot, v.spotTypes), [`${fmtInt(v.spotTypesWithoutSpot)} of ${fmtInt(v.spotTypes)} types`]),
        statCell(v.spotAttempts, per100h, [`${fmtInt(v.spotInterrupted)} in ${fmtInt(Math.round(v.spotNodeHours))} h`],
          v.spotAttempts >= MIN_SAMPLES && v.spotNodeHours >= MIN_NODE_HOURS),
        statCell(v.spotAttempts, pctOf(v.spotCompleted, v.spotAttempts), [`of ${fmtInt(v.spotAttempts)} spot servers`]),
        statCell(v.launches, pctOf(v.launchesNoCapacity, v.launches), [`${fmtInt(v.launchesNoCapacity)} of ${fmtInt(v.launches)} launches`])));
    } catch (e) { /* a malformed row is skipped */ }
  }
}

// Waves longer than two days are shown in days. An ongoing wave lasts until now.
function waveDuration(minutes) {
  return minutes >= 48 * 60 ? `${(minutes / 1440).toFixed(1)} days` : duration(minutes);
}

function renderWaves(d, now) {
  const body = document.querySelector("#waves tbody");
  body.replaceChildren();
  if (!d.waves.length) {
    const tr = el("tr"); const td = el("td", "empty", "No runs yet.");
    td.colSpan = 8; body.append(add(tr, td)); return;
  }
  for (const w of d.waves) {
    try {
      const started = el("td", null, ago(w.start, now));
      started.title = w.start;
      const ended = w.ongoing ? add(el("td"), el("span", "badge", "ongoing")) : el("td", null, ago(w.end, now));
      if (!w.ongoing) ended.title = w.end;
      const last = w.ongoing ? now : Date.parse(w.end);
      const minutes = Math.max(0, Math.round((last - Date.parse(w.start)) / 60000));
      add(body, add(el("tr"), started, ended, el("td", "num", waveDuration(minutes)), el("td", "num", fmtInt(w.runsDone)),
        el("td", "num", w.runsFailed ? fmtInt(w.runsFailed) : "–"), el("td", "num", w.newTypes ? fmtInt(w.newTypes) : "–"),
        el("td", "num", pctOf(w.spotRuns, w.capacityKnown)), el("td", "num", w.spotReclaims ? fmtInt(w.spotReclaims) : "–")));
    } catch (e) { /* a malformed row is skipped */ }
  }
}

function renderNew(d, now) {
  const body = document.querySelector("#new tbody");
  body.replaceChildren();
  const total = d.vendors.reduce((n, v) => n + (v.new7d || 0), 0);
  document.getElementById("new-count").textContent = total > d.newTypes.length
    ? `${fmtInt(total)} server types got their first results in the last 7 days. The newest ${d.newTypes.length} are listed.`
    : `${fmtInt(total)} server ${total === 1 ? "type" : "types"} got their first results in the last 7 days.`;
  for (const n of d.newTypes) {
    const when = el("td", null, ago(n.firstAt, now));
    when.title = n.firstAt;
    add(body, add(el("tr"), when, add(el("td"), vendorCell(n.vendor)), add(el("td", "sku"), serverLink("", n.vendor, n.sku))));
  }
}

function renderRecent(d, now) {
  const body = document.querySelector("#recent tbody");
  body.replaceChildren();
  if (!d.recent.length) {
    const tr = el("tr"); const td = el("td", "empty", "No finished runs yet.");
    td.colSpan = 7; body.append(add(tr, td)); return;
  }
  for (const r of d.recent) {
    const [label, cls] = OUTCOME.get(r.phase) || [String(r.phase), "plain"];
    const outcome = add(el("td"), el("span", `badge ${cls}`, label));
    if (r.spotReclaims) outcome.append(document.createTextNode(` · ${r.spotReclaims} spot ${r.spotReclaims > 1 ? "reclaims" : "reclaim"}`));
    const when = el("td", null, ago(r.endedAt, now));
    when.title = r.endedAt;
    add(body, add(el("tr"), when, add(el("td"), vendorCell(r.vendor)), add(el("td", "sku"), serverLink("", r.vendor, r.sku)), outcome,
      el("td", "num", r.tasks), el("td", "num", duration(r.minutes)), add(el("td"), capacityBadge(r.capacity))));
  }
}

function renderFreshness(d, now) {
  const p = document.getElementById("freshness");
  const age = (now - Date.parse(d.generatedAt)) / 60000;
  p.textContent = `Updated ${ago(d.generatedAt, now)} · results published ${ago(d.resultsAt, now)}`;
  p.classList.toggle("stale", age > STALE_MIN);
  if (age > STALE_MIN) p.textContent += " · this data is out of date";
}

// A shape change in one section must not blank the page: the section stays as it was, the others render.
function section(render) {
  try { render(); } catch (e) { /* this section is left empty */ }
}

async function load() {
  try {
    const resp = await fetch("data/status.json", { cache: "no-cache", credentials: "omit" });
    if (!resp.ok) throw new Error(String(resp.status));
    if (Number(resp.headers.get("content-length")) > MAX_STATUS_BYTES) throw new Error("size");
    const text = await resp.text();
    if (text.length > MAX_STATUS_BYTES) throw new Error("size");
    const d = JSON.parse(text);
    if (d.schema !== 1) throw new Error("schema");
    const now = Date.now();
    names = new Map(d.vendors.map(v => [v.vendor, v.name]));
    logos = new Map(d.vendors.map(v => [v.vendor, v.logo]));
    // collectors from before these two sections do not send them
    d.reliability = Array.isArray(d.reliability) ? d.reliability : [];
    d.waves = Array.isArray(d.waves) ? d.waves : [];
    renderTiles(d); renderNow(d, now); renderChart(d); renderCoverage(d); renderWeek(d);
    section(() => renderReliability(d)); section(() => renderWaves(d, now));
    renderNew(d, now); renderRecent(d, now); renderFreshness(d, now);
  } catch (e) {
    const p = document.getElementById("freshness");
    p.textContent = "Status data is not available right now.";
    p.classList.add("stale");
  }
}

load();
setInterval(load, REFRESH_MS);
