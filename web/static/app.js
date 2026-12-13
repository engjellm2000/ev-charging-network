"use strict";

// ---------- small helpers ----------
const $ = (s) => document.querySelector(s);
const NS = "http://www.w3.org/2000/svg";
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const hhmm = (t) => new Date(t).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
const pct = (x) => Math.round(x * 100) + "%";
const mins = (m) => (m >= 60 ? `${Math.floor(m / 60)} h ${Math.round(m % 60)} min` : `${Math.round(m)} min`);
function svg(tag, attrs = {}, parent) {
  const el = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  if (parent) parent.appendChild(el);
  return el;
}
// api calls the JSON API. Writes carry the session's CSRF token; a 401
// means the session ended, so the sign-in form comes back.
async function api(path, opts = {}) {
  const headers = { "Content-Type": "application/json", ...(opts.headers || {}) };
  if (S.me) headers["X-CSRF-Token"] = S.me.csrf_token;
  const res = await fetch(path, { ...opts, headers, body: opts.body ? JSON.stringify(opts.body) : undefined });
  const data = await res.json().catch(() => ({}));
  if (res.status === 401 && S.me && path !== "/api/login") signedOut();
  if (res.status === 429) throw new Error(`Too many requests. Try again in ${res.headers.get("Retry-After") || "a few"} seconds.`);
  if (!res.ok) throw new Error(data.error || `${res.status} ${res.statusText}`);
  return data;
}
function say(text, kind = "") {
  const m = $("#msg");
  m.textContent = text;
  m.className = kind;
}

// ---------- state ----------
const S = {
  me: null,
  nodes: [], stations: [], telemetry: new Map(), drivers: [],
  origin: null, dest: null, trip: null, tripTimer: null,
  selCharger: null, chartTimer: null, layers: {},
};

// ---------- map ----------
const map = $("#map");

async function drawMap() {
  const g = await api("/api/graph");
  S.nodes = g.nodes;
  S.places = g.places || [];
  const xs = g.nodes.map((n) => n.x), ys = g.nodes.map((n) => n.y);
  const spanX = Math.max(...xs) - Math.min(...xs), spanY = Math.max(...ys) - Math.min(...ys);
  const pad = Math.max(spanX, spanY) / 150; // scale padding with the region
  const minX = Math.min(...xs) - 6 * pad, maxX = Math.max(...xs) + 6 * pad;
  const minY = Math.min(...ys) - 26 * pad, maxY = Math.max(...ys) + 12 * pad; // room for the title and legend
  map.setAttribute("viewBox", `${minX} ${minY} ${maxX - minX} ${maxY - minY}`);
  map.setAttribute("preserveAspectRatio", "xMidYMid meet");

  // Marker and label sizes are in km, so scale them to the region.
  S.k = pad;
  document.documentElement.style.setProperty("--label-size", (2.1 * S.k) + "px");

  // One path per road type is far lighter than one <line> per segment.
  const byClass = [[], [], []];
  for (const e of g.edges) {
    const a = S.nodes[e.A], b = S.nodes[e.B];
    byClass[Math.min(2, e.Class)].push(`M${a.x} ${a.y}L${b.x} ${b.y}`);
  }
  const roads = svg("g", {}, map);
  const k = S.k;
  const draw = (cls, cases, w) => svg("path", { d: byClass[cls].join(""), class: cases, "stroke-width": w * k, fill: "none" }, roads);
  // Casing first, fill on top, like a printed atlas.
  draw(2, "road-case", 0.95); draw(1, "road-case", 1.35);
  draw(2, "road", 0.6); draw(1, "road major", 0.95);
  draw(0, "hwy-case", 1.7); draw(0, "hwy", 1.2);
  if (g.name) $("#map-name").textContent = g.name;
  if (g.source) $("#attribution").textContent = g.source.split(". Imported")[0];

  S.layers.route = svg("g", {}, map);
  S.layers.stations = svg("g", {}, map);
  S.layers.pins = svg("g", {}, map);
  S.layers.car = svg("g", {}, map);

  map.addEventListener("click", onMapClick);
}

function svgPoint(evt) {
  const p = map.createSVGPoint();
  p.x = evt.clientX; p.y = evt.clientY;
  return p.matrixTransform(map.getScreenCTM().inverse());
}

function nearestNode(x, y) {
  let best = 0, bd = Infinity;
  for (const n of S.nodes) {
    const d = (n.x - x) ** 2 + (n.y - y) ** 2;
    if (d < bd) { bd = d; best = n.id; }
  }
  return best;
}

function onMapClick(evt) {
  if (evt.target.closest(".station")) return;
  const p = svgPoint(evt);
  const id = nearestNode(p.x, p.y);
  if (S.origin === null || S.dest !== null) {
    S.origin = id; S.dest = null;
  } else {
    S.dest = id;
  }
  drawPins();
  updateForm();
  switchTab("trip");
}

function drawPins() {
  const L = S.layers.pins;
  L.replaceChildren();
  const pin = (id, label, color) => {
    const n = S.nodes[id];
    const g = svg("g", { class: "endpin" }, L);
    svg("circle", { cx: n.x, cy: n.y, r: 1.8 * S.k, fill: color, "stroke-width": 0.5 * S.k }, g);
    svg("text", { x: n.x, y: n.y, "font-size": 2.2 * S.k }, g).textContent = label;
  };
  if (S.origin !== null) pin(S.origin, "A", "#1C2526");
  if (S.dest !== null) pin(S.dest, "B", "#1F3B8C");
}

function placeLabel(id) {
  const n = S.nodes[id];
  const near = S.stations.reduce((b, s) => {
    const d = Math.hypot(s.x - n.x, s.y - n.y);
    return d < (b?.d ?? 6) ? { s, d } : b;
  }, null);
  if (near) return `${near.d < 1 ? "At the" : `${near.d.toFixed(0)} km from the`} ${near.s.name} station`;
  // Otherwise name the nearest town or village from the map.
  const town = S.places.reduce((b, p) => {
    const d = Math.hypot(p.x - n.x, p.y - n.y);
    return d < (b?.d ?? Infinity) ? { p, d } : b;
  }, null);
  return town ? `${town.d < 1.5 ? "In" : "Near"} ${town.p.name}` : `Junction ${id}`;
}

// Station markers: plug colour from health and bookings, outer ring from temperature.
function tempColor(t) {
  if (t >= 70) return "#C8243B";
  if (t >= 55) return "#B86E00";
  if (t >= 40) return "#C9A227";
  return "#7FA9A1";
}

function stationState(st) {
  let hot = false, maxT = 0, busy = 0;
  for (const c of st.chargers) {
    const tl = S.telemetry.get(c.id);
    const t = tl?.temp_avg_30s ?? 0;
    maxT = Math.max(maxT, t);
    if (c.health === "overheated" || tl?.overheated) hot = true;
    if (c.booked_now || (tl?.latest && tl.latest.status === 1)) busy++;
  }
  return { hot, maxT, allBusy: busy === st.chargers.length };
}

function drawStations() {
  const L = S.layers.stations;
  L.replaceChildren();
  for (const st of S.stations) {
    const { hot, maxT, allBusy } = stationState(st);
    const g = svg("g", { class: "station" + (S.selStation === st.id ? " sel" : ""), tabindex: 0, role: "button",
      "aria-label": `${st.name}, ${st.chargers.length} chargers${hot ? ", overheated" : ""}` }, L);
    const k = S.k;
    if (hot) svg("circle", { class: "alarm", cx: st.x, cy: st.y, r: 1.6 * k, "stroke-width": 0.5 * k }, g);
    svg("circle", { class: "heat", cx: st.x, cy: st.y, r: 2.2 * k, stroke: tempColor(maxT), "stroke-width": 0.55 * k }, g);
    svg("circle", { class: "plug", cx: st.x, cy: st.y, r: 1.45 * k, "stroke-width": 0.4 * k,
      fill: hot ? "#C8243B" : allBusy ? "#6B5CA5" : "#0F7A6C" }, g);
    svg("text", { x: st.x + 2.8 * k, y: st.y + 0.7 * k, "stroke-width": 0.6 * k }, g).textContent = st.name;
    const open = () => { if (!S.me) return; S.selStation = st.id; switchTab("chargers"); renderStations(); drawStations();
      document.getElementById("st-" + st.id)?.scrollIntoView({ block: "nearest" }); };
    g.addEventListener("click", open);
    g.addEventListener("keydown", (e) => { if (e.key === "Enter") open(); });
  }
}

// ---------- live feed ----------
function startLive() {
  const es = new EventSource("/api/live");
  es.onmessage = (e) => {
    const d = JSON.parse(e.data);
    S.stations = d.stations;
    S.telemetry = new Map(d.telemetry.map((t) => [t.charger_id, t]));
    const hot = d.stations.flatMap((s) => s.chargers).filter((c) => c.health === "overheated").length;
    const total = d.stations.reduce((a, s) => a + s.chargers.length, 0);
    $("#live-line").textContent =
      `${S.stations.length} stations, ${total} chargers` +
      (hot ? `, ${hot} out of service` : ", all healthy") +
      `. ${d.rows_written.toLocaleString()} readings stored since start.`;
    drawStations();
    if (!$("#tab-chargers").hidden) renderStations();
  };
  es.onerror = () => { $("#live-line").textContent = "Lost the live feed. Reconnecting…"; };
}

// ---------- trip planning ----------
function updateForm() {
  $("#origin-label").textContent = S.origin !== null ? placeLabel(S.origin) : "Pick a start on the map";
  $("#dest-label").textContent = S.dest !== null ? placeLabel(S.dest) : "Pick a destination";
  const ready = S.origin !== null && S.dest !== null;
  for (const id of ["#book-btn", "#preview-btn", "#compare-btn"]) $(id).disabled = !ready;
  $("#map-hint").hidden = ready;
}

function planBody(dry) {
  return {
    driver_id: S.me.role === "operator" ? +$("#driver").value : S.me.id, origin: S.origin, dest: S.dest,
    start_soc: +$("#soc").value / 100, reserve_soc: +$("#reserve").value / 100, dry_run: dry,
  };
}

$("#soc").addEventListener("input", (e) => ($("#soc-out").textContent = e.target.value + "%"));
$("#reserve").addEventListener("input", (e) => ($("#res-out").textContent = e.target.value + "%"));

$("#trip-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  say("Planning and booking every stop in one transaction…");
  try {
    const t = await api("/api/trips", { method: "POST", body: planBody(false) });
    say(`Booked trip ${t.id}: ${t.bookings.length} charging ${t.bookings.length === 1 ? "stop" : "stops"}. Pay within 10 minutes or the slots are released.`, "ok");
    showTrip(t);
    loadTrips();
  } catch (err) { say(err.message, "err"); }
});

$("#preview-btn").addEventListener("click", async () => {
  say("Planning…");
  try {
    const { plan } = await api("/api/trips", { method: "POST", body: planBody(true) });
    say("Preview only: nothing is booked.", "ok");
    stopTripPolling();
    S.trip = null;
    renderPlan(plan, null);
  } catch (err) { say(err.message, "err"); }
});

$("#compare-btn").addEventListener("click", async () => {
  try {
    const r = await api("/api/route", { method: "POST", body: { from: S.origin, to: S.dest } });
    const d = r.dijkstra, a = r.astar;
    say("");
    $("#trip-out").innerHTML = `
      <h2 class="sub">Fastest road route, ignoring the battery</h2>
      <table class="grid"><tr><th>Search</th><th>Time</th><th>Distance</th><th>Nodes explored</th><th>µs</th></tr>
      <tr><td>Dijkstra</td><td>${mins(d.path.minutes)}</td><td class="num">${d.path.km.toFixed(1)} km</td><td class="num">${d.path.visited}</td><td class="num">${d.micros}</td></tr>
      <tr><td>A*</td><td>${mins(a.path.minutes)}</td><td class="num">${a.path.km.toFixed(1)} km</td><td class="num">${a.path.visited}</td><td class="num">${a.micros}</td></tr></table>
      <p class="note">Both find a route with the same travel time. A* explores ${Math.round(100 * a.path.visited / d.path.visited)}% of the nodes because it heads toward the destination first.</p>`;
    drawRoute([{ path: a.path.nodes }], null);
  } catch (err) { say(err.message, "err"); }
});

function drawRoute(legs, position) {
  const L = S.layers.route;
  L.replaceChildren();
  const now = Date.now();
  for (const leg of legs) {
    const pts = leg.path.map((id) => `${S.nodes[id].x},${S.nodes[id].y}`).join(" ");
    svg("polyline", { points: pts, class: "route-case", "stroke-width": 2.1 * S.k }, L);
    const done = leg.arrive && new Date(leg.arrive).getTime() < now;
    svg("polyline", { points: pts, class: "route" + (done ? " done" : ""), "stroke-width": 1.2 * S.k }, L);
  }
  const C = S.layers.car;
  C.replaceChildren();
  if (position && position.phase !== "not_started") {
    svg("circle", { class: "car", cx: position.x, cy: position.y, r: 1.3 * S.k, "stroke-width": 0.6 * S.k }, C);
  }
}

function renderPlan(plan, trip) {
  drawRoute(plan.legs, trip?.position);
  const bookings = trip?.bookings || [];
  const liveFor = (st) => bookings.find((b) => b.charger_id === st.charger_id && new Date(b.start).getTime() === new Date(st.start).getTime());
  const cancelled = bookings.filter((b) => b.status === "cancelled" && !plan.stops.some((s) => s.charger_id === b.charger_id && new Date(s.start).getTime() === new Date(b.start).getTime()));

  let items = `<li><div class="t">Leave at ${hhmm(plan.depart)}</div><div class="d">Battery ${pct(plan.legs[0]?.start_soc ?? 0)}</div></li>`;
  plan.legs.forEach((leg, i) => {
    const st = plan.stops[i];
    if (!st) return;
    const b = liveFor(st);
    const wait = (new Date(st.start) - new Date(st.arrive)) / 60000;
    items += `<li class="stop">
      <div class="t">${esc(st.station_name)}, charger ${st.charger_id} (${st.charger_kw} kW)</div>
      <div class="d">Arrive ${hhmm(st.arrive)} at ${pct(st.arrive_soc)}${wait >= 1 ? `, wait ${Math.round(wait)} min` : ""}.
      Charge ${hhmm(st.start)}–${hhmm(st.end)} to ${pct(st.depart_soc)} (${st.energy_kwh.toFixed(1)} kWh).
      ${b ? `<span class="booking-st ${b.status}">Booking ${b.id}: ${b.status.replace("_", " ")}</span>` : ""}</div></li>`;
  });
  for (const b of cancelled) {
    items += `<li class="gone"><div class="t">Charger ${b.charger_id}, ${hhmm(b.start)}–${hhmm(b.end)}</div>
      <div class="d">${esc(b.cancel_reason || b.status)}</div></li>`;
  }
  items += `<li><div class="t">Arrive at ${hhmm(plan.arrive)}</div><div class="d">Battery ${pct(plan.final_soc)}</div></li>`;

  const head = trip
    ? `<div class="trip-head"><h3>Trip ${trip.id}, revision ${trip.revision}</h3><span class="status ${trip.status}">${trip.status}</span></div>
       ${trip.note ? `<div class="trip-note">${esc(trip.note)}</div>` : ""}
       ${trip.position ? `<p class="note">Car now: ${trip.position.phase.replace("_", " ")}, about ${pct(trip.position.soc)} battery.</p>` : ""}`
    : `<div class="trip-head"><h3>Route preview</h3></div>`;
  const pending = bookings.some((b) => b.status === "pending_payment");
  const live = trip && ["planned", "replanning"].includes(trip.status);
  const actions = trip && live ? `<div class="actions">
      ${pending ? `<button class="primary" id="pay-btn">Pay for all stops</button>` : ""}
      ${plan.stops.length && isOp() ? `<button id="fault-btn" title="Makes the next stop's charger overheat in the simulator">Make next charger overheat</button>` : ""}
      <button id="cancel-trip-btn">Cancel trip</button></div>` : "";

  $("#trip-out").innerHTML = `${head}
    <div class="trip-stats">
      <div>${mins((new Date(plan.arrive) - new Date(plan.depart)) / 60000)}<small>door to door</small></div>
      <div>${plan.km.toFixed(0)} km<small>${mins(plan.drive_minutes)} driving</small></div>
      <div>${plan.stops.length}<small>charging ${plan.stops.length === 1 ? "stop" : "stops"}, ${mins(plan.charge_minutes)}</small></div>
      <div>${plan.states_visited}<small>planner states</small></div>
    </div>
    ${actions}
    ${paymentsList(trip)}
    <ol class="itin">${items}</ol>`;

  if (trip) {
    // Paying happens on the provider's checkout page. The bookings are only
    // confirmed when the provider's signed webhook arrives, not on return.
    $("#pay-btn")?.addEventListener("click", async () => {
      try {
        const p = await api(`/api/trips/${trip.id}/checkout`, { method: "POST" });
        say(`Opening checkout for ${euro(p.amount_cents)}…`);
        window.location.href = p.checkout_url;
      } catch (err) { say(err.message, "err"); }
    });
    $("#fault-btn")?.addEventListener("click", async () => {
      try {
        const r = await api(`/api/trips/${trip.id}/fault-next-stop`, { method: "POST" });
        say(`Charger ${r.charger_id} at ${r.station} is heating up. Telemetry should take it out of service within about 40 seconds, then the trip re-plans.`, "");
      } catch (err) { say(err.message, "err"); }
    });
    $("#cancel-trip-btn")?.addEventListener("click", async () => {
      await api(`/api/trips/${trip.id}/cancel`, { method: "POST" });
      say(`Trip ${trip.id} cancelled and its slots released.`, "ok");
      refreshTrip(); loadTrips();
    });
  }
}

const euro = (c) => "€" + (c / 100).toFixed(2);
const isOp = () => S.me?.role === "operator";
const payWords = { pending: "waiting for payment", succeeded: "paid", failed: "not paid", refund_due: "needs a refund" };
function paymentsList(trip) {
  if (!trip?.payments?.length) return "";
  return `<ul class="payments">${trip.payments.map((p) => `<li class="${p.status}">Payment of ${euro(p.amount_cents)}: ${payWords[p.status] || p.status}${p.note ? `. ${esc(p.note)}` : ""}</li>`).join("")}</ul>`;
}

function showTrip(t) {
  S.trip = t;
  S.origin = t.origin; S.dest = t.dest;
  drawPins(); updateForm();
  renderPlan(t.plan, t);
  stopTripPolling();
  S.tripTimer = setInterval(refreshTrip, 3000);
}
function stopTripPolling() { if (S.tripTimer) clearInterval(S.tripTimer); S.tripTimer = null; }
async function refreshTrip() {
  if (!S.trip) return;
  try {
    const t = await api(`/api/trips/${S.trip.id}`);
    const paySig = (x) => (x.payments || []).map((p) => p.status).join() + x.bookings.map((b) => b.status).join();
    const changed = t.revision !== S.trip.revision || t.status !== S.trip.status || paySig(t) !== paySig(S.trip);
    S.trip = t;
    if (changed) {
      say(t.status === "replanning" ? "A charger on your route failed. Re-planning…" : t.note || "", t.status === "failed" ? "err" : "ok");
      loadTrips();
    }
    if (!$("#tab-trip").hidden || changed) renderPlan(t.plan, t);
    else drawRoute(t.plan.legs, t.position);
  } catch { /* keep polling */ }
}

async function loadTrips() {
  const trips = await api("/api/trips?limit=8");
  $("#trip-list").innerHTML = trips.length
    ? trips.map((t) => `<li data-id="${t.id}"><span>Trip ${t.id}, ${t.plan.stops.length} stops, arrive ${hhmm(t.plan.arrive)}</span><span class="status ${t.status}">${t.status}</span></li>`).join("")
    : `<li>No trips yet. Pick two points on the map to plan one.</li>`;
  $("#trip-list").querySelectorAll("li[data-id]").forEach((li) =>
    li.addEventListener("click", async () => showTrip(await api(`/api/trips/${li.dataset.id}`))));
}

// ---------- chargers ----------
function renderStations() {
  const html = S.stations.map((st) => {
    const rows = st.chargers.map((c) => {
      const tl = S.telemetry.get(c.id);
      const t = tl?.temp_avg_30s ?? 0;
      const hot = c.health === "overheated";
      const tag = hot ? `<span class="tag hot">out of service</span>`
        : tl?.latest?.status === 1 ? `<span class="tag busy">${tl.latest.power_kw.toFixed(0)} kW</span>`
        : `<span class="tag idle">idle</span>`;
      return `<div class="chg${S.selCharger === c.id ? " sel" : ""}" data-id="${c.id}" tabindex="0" role="button">
        <span class="lbl">${esc(c.label)}</span><span class="kw">#${c.id}, ${c.max_kw} kW, ${c.next_bookings} bookings next 4 h</span>
        ${tag}<span class="temp ${t >= 70 ? "hot" : t >= 55 ? "warm" : ""}">${t ? t.toFixed(1) + " °C" : "–"}</span></div>`;
    }).join("");
    return `<div class="station-block" id="st-${st.id}"><h3>${esc(st.name)}</h3>${rows}</div>`;
  }).join("");
  $("#station-list").innerHTML = html;
  $("#station-list").querySelectorAll(".chg").forEach((el) => {
    const open = () => selectCharger(+el.dataset.id);
    el.addEventListener("click", open);
    el.addEventListener("keydown", (e) => { if (e.key === "Enter") open(); });
  });
}

function selectCharger(id) {
  S.selCharger = id;
  renderStations();
  loadChargerDetail();
  if (S.chartTimer) clearInterval(S.chartTimer);
  S.chartTimer = setInterval(loadChargerDetail, 4000);
  $("#tab-chargers").scrollTop = 0;
}

function lineChart(series, opts) {
  // series: [{points:[[t,v]], cls}], shared x (time) axis, own y scale per chart.
  const W = 400, H = 130, P = { l: 30, r: 6, t: 8, b: 16 };
  const all = series.flatMap((s) => s.points);
  if (all.length < 2) return `<p class="note">Not enough data yet.</p>`;
  const t0 = Math.min(...all.map((p) => p[0])), t1 = Math.max(...all.map((p) => p[0]));
  const vMax = Math.max(opts.min ?? 0, ...all.map((p) => p[1])) * 1.08 || 1;
  const x = (t) => P.l + ((t - t0) / Math.max(1, t1 - t0)) * (W - P.l - P.r);
  const y = (v) => H - P.b - (v / vMax) * (H - P.t - P.b);
  let out = `<svg class="chart" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="${esc(opts.label)}">`;
  out += `<line class="ax" x1="${P.l}" x2="${W - P.r}" y1="${H - P.b}" y2="${H - P.b}"/>`;
  out += `<text x="2" y="${P.t + 8}">${Math.round(vMax)}</text><text x="2" y="${H - P.b}">0</text>`;
  out += `<text x="${P.l}" y="${H - 3}">${hhmm(t0)}</text><text x="${W - P.r - 30}" y="${H - 3}">${hhmm(t1)}</text>`;
  if (opts.limit) out += `<line class="lim" x1="${P.l}" x2="${W - P.r}" y1="${y(opts.limit)}" y2="${y(opts.limit)}"/>`;
  for (const s of series) {
    out += `<polyline class="${s.cls}" vector-effect="non-scaling-stroke" points="${s.points.map((p) => `${x(p[0]).toFixed(1)},${y(p[1]).toFixed(1)}`).join(" ")}"/>`;
  }
  return out + "</svg>";
}

async function loadChargerDetail() {
  const id = S.selCharger;
  if (!id) return;
  const d = await api(`/api/chargers/${id}/series?hours=2`);
  const st = S.stations.find((s) => s.chargers.some((c) => c.id === id));
  const c = st?.chargers.find((c) => c.id === id);
  const tl = S.telemetry.get(id);
  const live = d.live.map((r) => [new Date(r.ts).getTime(), r]);
  const roll = d.rollup.map((p) => [new Date(p.bucket).getTime(), p]);
  const energy = d.rollup.reduce((a, p) => a + p.energy_kwh, 0);
  $("#charger-detail").innerHTML = `<div class="detail">
    <h3>${esc(st?.name)} ${esc(c?.label)}, charger ${id}</h3>
    <div class="note">${c?.max_kw} kW. Status: ${esc(c?.status)}. Health: <b>${esc(c?.health)}</b>.</div>
    <div class="stats3">
      <div>${tl?.last_1m.avg_power_kw.toFixed(1) ?? "–"} kW<small>average, last minute</small></div>
      <div>${tl?.temp_avg_30s.toFixed(1) ?? "–"} °C<small>average, last 30 s</small></div>
      <div>${energy.toFixed(1)} kWh<small>delivered, last 2 h</small></div>
    </div>
    ${isOp() ? `<div class="actions">
      <button class="mini danger" id="heat-btn">Make it overheat</button>
      <button class="mini" id="cool-btn">Cool it down</button>
    </div>` : ""}
    <div class="chart-key"><span class="ck-p"><b>Power</b> kW</span><span class="ck-t"><b>Temperature</b> °C, dashed line at 70</span></div>
    <p class="note" style="margin:6px 0 0">Last 10 minutes from the in-memory ring buffer</p>
    ${lineChart([{ points: live.map(([t, r]) => [t, r.power_kw]), cls: "p" }], { label: "power, last 10 minutes" })}
    ${lineChart([{ points: live.map(([t, r]) => [t, r.temp_c]), cls: "tmp" }], { label: "temperature, last 10 minutes", limit: 70, min: 80 })}
    <p class="note" style="margin:6px 0 0">Last 2 hours from the per-minute rollup table</p>
    ${lineChart([{ points: roll.map(([t, p]) => [t, p.avg_power_kw]), cls: "p" }], { label: "power per minute, last 2 hours" })}
  </div>`;
  $("#heat-btn")?.addEventListener("click", () => api(`/api/chargers/${id}/overheat`, { method: "POST" }));
  $("#cool-btn")?.addEventListener("click", () => api(`/api/chargers/${id}/cool`, { method: "POST" }));
}

// ---------- jobs ----------
async function loadJobs() {
  const [j, wfs, parts] = await Promise.all([api("/api/jobs?limit=40"), api("/api/workflows"), api("/api/telemetry/partitions")]);
  $("#job-counts").innerHTML = (j.counts || []).map((c) => `<div>${c.n.toLocaleString()}<small>${c.status}</small></div>`).join("");
  $("#jobs-table").innerHTML = `<tr><th>#</th><th>Kind</th><th>Priority</th><th>Status</th><th>Tries</th><th>Note</th></tr>` +
    j.jobs.map((x) => `<tr><td class="num">${x.id}</td><td>${esc(x.kind)}</td><td class="num">${x.priority}</td>
      <td class="js-${x.status}">${x.status}</td><td class="num">${x.attempts}/${x.max_attempts}</td>
      <td>${x.status === "queued" && new Date(x.run_at) > Date.now() ? "runs at " + hhmm(x.run_at) : esc(x.last_error || "")}</td></tr>`).join("");
  $("#workflows").innerHTML = wfs.length ? wfs.map((w) => `<div class="wf">
      <div class="wf-head"><span>${esc(w.name)} #${w.id}, ${hhmm(w.created_at)}</span><span class="js-${w.status === "running" ? "running" : w.status === "failed" ? "dead" : "succeeded"}">${w.status}</span></div>
      <div class="wf-steps">${w.jobs.map((s) => `<span class="js-${s.status}" title="${esc(s.error || "")}">${esc(s.kind)}${s.depends_on.length ? ` after #${s.depends_on.join(", #")}` : ""}: #${s.id}</span>`).join("")}</div>
    </div>`).join("") : `<p class="note">No workflow has run yet. The nightly chain runs at 00:05 UTC, or start one now.</p>`;
  const wm = Object.fromEntries((parts.watermarks || []).map((w) => [w.name, w.done_until]));
  $("#partitions").innerHTML = `<table class="grid"><tr><th>Partition</th><th>Rows (estimate)</th><th>Size</th></tr>` +
    (parts.partitions || []).map((p) => `<tr><td>${esc(p.name)}</td><td class="num">${p.rows.toLocaleString()}</td><td class="num">${(p.size_bytes / 1024).toFixed(0)} kB</td></tr>`).join("") +
    `</table><p class="note">${wm.minute ? `Per-minute summaries are complete up to ${hhmm(wm.minute)}.` : "Per-minute summaries start once the first full minute of readings has closed."}
    ${wm.hour ? `Hourly summaries are complete up to ${hhmm(wm.hour)}.` : "Hourly summaries start once the first full hour has closed."}</p>`;
}
$("#nightly-btn").addEventListener("click", async () => {
  const r = await api("/api/workflows/nightly", { method: "POST" });
  say(`Started workflow ${r.workflow_id}.`, "ok");
  loadJobs();
});

// ---------- lab ----------
$("#lab-btn").addEventListener("click", async () => {
  const btn = $("#lab-btn");
  btn.disabled = true; btn.textContent = "Racing…";
  try {
    const rows = await api("/api/lab/booking-race", { method: "POST", body: { strategy: "all", n: +$("#lab-n").value, charger_id: +$("#lab-charger").value } });
    $("#lab-table").innerHTML = `<tr><th>Strategy</th><th>Won</th><th>Refused</th><th>Retries</th><th>Double booked</th><th>ms</th></tr>` +
      rows.map((r) => `<tr><td>${r.strategy}</td><td class="num">${r.succeeded}</td><td class="num">${r.rejected}</td><td class="num">${r.retries}</td>
        <td class="num ${r.double_booked ? "bad" : "good"}">${r.double_booked}</td><td class="num">${r.millis.toFixed(0)}</td></tr>`).join("");
  } catch (err) { $("#lab-table").innerHTML = `<tr><td class="bad">${esc(err.message)}</td></tr>`; }
  btn.disabled = false; btn.textContent = "Run the race";
});

// ---------- audit ----------
async function loadAudit() {
  const rows = await api("/api/audit?limit=60");
  $("#audit").innerHTML = rows.map((r) => {
    let change = "";
    if (r.change && r.action === "UPDATE") {
      change = Object.entries(r.change).map(([k, v]) => `${k}: ${JSON.stringify(v.from)} → ${JSON.stringify(v.to)}`).join("; ");
    } else if (r.change) {
      const c = r.change;
      change = c.slot ? `charger ${c.charger_id}, ${esc(c.slot)}, ${c.status}` : Object.entries(c).slice(0, 4).map(([k, v]) => `${k}: ${JSON.stringify(v)}`).join("; ");
    }
    return `<li><span class="who">${esc(r.actor)}</span> ${r.action.toLowerCase()} ${esc(r.table)} ${r.row_id ?? ""} at ${new Date(r.at).toLocaleTimeString()}
      <div class="chg-list">${esc(change)}</div></li>`;
  }).join("") || `<li>Nothing recorded yet.</li>`;
}

// ---------- system health (operators) ----------
// Metrics arrive as "name{labels}" -> value. Counters only grow, so the
// page keeps the previous poll and works with differences.
const lbl = (k, name) => (k.match(new RegExp(`${name}="([^"]*)"`)) || [])[1];
function msum(m, name, keep = () => true) {
  let t = 0;
  for (const [k, v] of Object.entries(m)) if ((k === name || k.startsWith(name + "{")) && keep(k)) t += v;
  return t;
}
// histQuantile works like Prometheus' histogram_quantile on the change in
// bucket counts between two polls.
function histQuantile(prev, cur, name, q, keep = () => true) {
  const byLe = new Map();
  for (const [k, v] of Object.entries(cur)) {
    if (!k.startsWith(name + "_bucket{") || !keep(k)) continue;
    const le = lbl(k, "le") === "+Inf" ? Infinity : +lbl(k, "le");
    byLe.set(le, (byLe.get(le) || 0) + v - (prev[k] || 0));
  }
  const les = [...byLe.keys()].sort((a, b) => a - b);
  const total = byLe.get(Infinity) || 0;
  if (!total) return null;
  let pl = 0, pc = 0;
  for (const le of les) {
    const c = byLe.get(le);
    if (c >= q * total) return le === Infinity ? pl : pl + (le - pl) * (q * total - pc) / Math.max(1e-9, c - pc);
    pl = le; pc = c;
  }
  return pl;
}
const stat = (v, label, cls = "") => `<div class="${cls}">${v}<small>${label}</small></div>`;
const fmtMs = (s) => (s == null ? "–" : s >= 1 ? `${s.toFixed(1)} s` : `${Math.round(s * 1000)} ms`);
const notLive = (k) => !k.includes('route="GET /api/live"');

const ago = (s) => (s > 3600 ? `${(s / 3600).toFixed(1)} h` : s > 90 ? `${Math.round(s / 60)} min` : `${Math.round(s)} s`);

async function loadSystem() {
  const h = await api("/api/ops/health");
  const cur = h.metrics, now = new Date(h.now).getTime();
  const sys = (S.sys ||= { prev: null, hist: [] });
  const nodes = h.instances || [];
  $("#sys-nodes").innerHTML = `<table class="grid"><tr><th>Instance</th><th>Role</th><th>Up for</th><th>Requests</th><th>Server errors</th><th>Heap</th><th>Goroutines</th></tr>`
    + nodes.map((n) => `<tr><td>${esc(n.id)}${n.this ? " <small>(answering this page)</small>" : ""}</td>
        <td>${n.leader ? "leader: runs the charger simulator" : "follower"}</td>
        <td>${ago((now - new Date(n.started_at).getTime()) / 1000)}</td>
        <td class="num">${n.requests.toLocaleString()}</td><td class="num">${n.errors.toLocaleString()}</td>
        <td class="num">${n.heap_mb.toFixed(0)} MB</td><td class="num">${n.goroutines}</td></tr>`).join("")
    + `</table>` + (nodes.some((n) => n.leader) ? "" : `<p class="note bad">No instance is leading right now, so no telemetry is arriving.</p>`);

  // Totals are sums over instances. If an instance joined or left since
  // the last poll, the difference would count its whole history (or go
  // negative), so start over from this sample.
  const ids = nodes.map((n) => n.id).sort().join(",");
  const prev = sys.prev && sys.prev.ids === ids ? sys.prev : null;
  sys.prev = { m: cur, t: now, ids };
  if (!prev) { $("#sys-http").innerHTML = `<p class="note">Collecting a first sample…</p>`; return; }
  const dt = Math.max(0.5, (now - prev.t) / 1000), p = prev.m;
  const d = (name, keep) => msum(cur, name, keep) - msum(p, name, keep);
  const rate = (name, keep) => d(name, keep) / dt;

  const reqs = rate("evcharge_http_requests_total", notLive);
  const errs = rate("evcharge_http_requests_total", (k) => /code="5/.test(k));
  const p95 = histQuantile(p, cur, "evcharge_http_request_seconds", 0.95, notLive);
  const slowest = Object.keys(cur).filter((k) => k.startsWith("evcharge_http_request_seconds_count{") && notLive(k))
    .map((k) => ({ route: lbl(k, "route"), n: cur[k] - (p[k] || 0) })).filter((x) => x.n > 0)
    .map((x) => ({ ...x, p95: histQuantile(p, cur, "evcharge_http_request_seconds", 0.95, (k) => lbl(k, "route") === x.route) }))
    .sort((a, b) => b.p95 - a.p95)[0];
  $("#sys-http").innerHTML = stat(reqs.toFixed(1), "requests per second")
    + stat(errs.toFixed(2), "server errors per second", errs > 0 ? "bad" : "")
    + stat(fmtMs(p95), "95th percentile latency", p95 > 1 ? "bad" : p95 > 0.25 ? "meh" : "")
    + (slowest ? stat(fmtMs(slowest.p95), `slowest: ${esc(slowest.route)}`, slowest.p95 > 1 ? "bad" : "") : "")
    + stat(msum(cur, "evcharge_rate_limited_total").toLocaleString(), "refused by rate limits since start");

  const att = (r) => d("evcharge_trip_booking_attempts_total", (k) => lbl(k, "result") === r);
  const wh = (r) => msum(cur, "evcharge_payment_webhooks_total", (k) => lbl(k, "result") === r);
  $("#sys-book").innerHTML = stat((att("booked") * 60 / dt).toFixed(0), "trips booked per minute")
    + stat((att("slot_conflict") * 60 / dt).toFixed(0), "lost races per minute (re-planned)")
    + stat(msum(cur, "evcharge_trip_booking_attempts_total", (k) => /gave_up|deadlock|error/.test(lbl(k, "result"))).toLocaleString(), "failed bookings since start")
    + stat(wh("accepted").toLocaleString(), "payment webhooks accepted")
    + stat(wh("duplicate").toLocaleString(), "duplicate deliveries ignored")
    + stat((wh("bad_signature") + wh("stale") + wh("malformed")).toLocaleString(), "webhooks rejected", wh("bad_signature") > 0 ? "meh" : "");

  const lag = histQuantile(p, cur, "evcharge_job_queue_lag_seconds", 0.95);
  $("#sys-jobs").innerHTML = stat(msum(cur, "evcharge_jobs_queued").toLocaleString(), "ready jobs waiting")
    + stat(fmtMs(lag), "95th percentile wait before a worker starts", lag > 5 ? "bad" : lag > 1 ? "meh" : "")
    + stat((rate("evcharge_jobs_total") * 60).toFixed(0), "jobs finished per minute")
    + stat(msum(cur, "evcharge_jobs_total", (k) => lbl(k, "result") === "dead").toLocaleString(), "dead jobs since start");

  const pool = (s) => msum(cur, "evcharge_db_pool_connections", (k) => lbl(k, "state") === s);
  const waits = rate("evcharge_db_pool_empty_acquires_total");
  $("#sys-db").innerHTML = stat(`${pool("acquired")} of ${pool("max")}`, "database connections in use", pool("acquired") >= pool("max") ? "meh" : "")
    + stat(waits.toFixed(1), "waits for a free connection per second", waits > 1 ? "meh" : "")
    + stat(rate("evcharge_telemetry_readings_total").toFixed(0), "charger readings stored per second")
    + stat(nodes.length, nodes.length === 1 ? "instance running" : "instances running");

  sys.hist.push({ t: now, reqs, p95: (p95 || 0) * 1000, pool: pool("acquired") });
  if (sys.hist.length > 120) sys.hist.shift();
  $("#sys-http-chart").innerHTML = `<div class="chart-key"><span class="ck-p"><b>Requests</b> per second</span><span class="ck-t"><b>95th percentile</b> ms</span></div>`
    + lineChart([{ points: sys.hist.map((x) => [x.t, x.reqs]), cls: "p" }], { label: "requests per second" })
    + lineChart([{ points: sys.hist.map((x) => [x.t, x.p95]), cls: "tmp" }], { label: "95th percentile latency in ms" });
  $("#sys-db-chart").innerHTML = lineChart([{ points: sys.hist.map((x) => [x.t, x.pool]), cls: "p" }], { label: "database connections in use", min: pool("max") });
}

// ---------- tabs ----------
let tabTimer = null;
function switchTab(name) {
  document.querySelectorAll(".tabs button").forEach((b) => b.setAttribute("aria-selected", b.dataset.tab === name));
  document.querySelectorAll(".tab").forEach((t) => (t.hidden = t.id !== "tab-" + name));
  if (tabTimer) clearInterval(tabTimer);
  if (name === "jobs") { loadJobs(); tabTimer = setInterval(loadJobs, 3000); }
  if (name === "audit") { loadAudit(); tabTimer = setInterval(loadAudit, 4000); }
  if (name === "chargers") renderStations();
  if (name === "system") { loadSystem(); tabTimer = setInterval(loadSystem, 3000); }
}
document.querySelectorAll(".tabs button").forEach((b) => b.addEventListener("click", () => switchTab(b.dataset.tab)));

// ---------- account ----------
function signedIn(me) {
  S.me = me;
  $("#signin").hidden = true;
  $("#who").hidden = false; $("#tabs").hidden = false;
  $("#who-name").textContent = me.name;
  $("#who-role").textContent = isOp() ? "operator" : "";
  document.querySelectorAll("[data-op]").forEach((el) => (el.hidden = !isOp()));
  switchTab("trip");
}
function signedOut() {
  S.me = null; S.trip = null;
  stopTripPolling(); if (tabTimer) clearInterval(tabTimer);
  $("#signin").hidden = false;
  $("#who").hidden = true; $("#tabs").hidden = true;
  document.querySelectorAll(".tab").forEach((t) => (t.hidden = true));
  $("#trip-out").innerHTML = ""; say("");
  drawRoute([]);
}
async function afterSignIn() {
  if (isOp()) {
    S.drivers = await api("/api/drivers");
    $("#driver").innerHTML = S.drivers.filter((d) => !d.email.startsWith("fleet"))
      .map((d) => `<option value="${d.id}">${esc(d.name)}, ${d.battery_kwh} kWh, about ${Math.round(d.battery_kwh / d.kwh_per_km)} km range</option>`).join("");
  }
  await loadTrips();
  updateForm();
  // Back from the payment provider's checkout page.
  const q = new URLSearchParams(location.search);
  if (q.get("trip")) {
    history.replaceState(null, "", location.pathname);
    try {
      showTrip(await api(`/api/trips/${q.get("trip")}`));
      say(q.get("checkout") === "succeeded"
        ? "Payment sent. Your stops are confirmed as soon as the payment provider tells us, usually within a few seconds."
        : "Payment was declined. Your stops stay held until the 10-minute payment window ends.", q.get("checkout") === "succeeded" ? "ok" : "err");
    } catch (err) { say(err.message, "err"); }
  }
}
$("#signin-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  $("#si-msg").textContent = "";
  try {
    const me = await api("/api/login", { method: "POST", body: { email: $("#si-email").value, password: $("#si-password").value } });
    $("#si-password").value = "";
    signedIn(me);
    afterSignIn();
  } catch (err) { $("#si-msg").textContent = err.message; }
});
$("#logout-btn").addEventListener("click", async () => {
  await api("/api/logout", { method: "POST" }).catch(() => {});
  signedOut();
});

// ---------- boot ----------
(async function boot() {
  await drawMap();
  S.stations = await api("/api/stations");
  drawStations();
  startLive();
  updateForm();
  const me = await fetch("/api/me").then((r) => (r.ok ? r.json() : null));
  if (me) { signedIn(me); afterSignIn(); } else signedOut();
})();
