// Chargeway on the road: the driver's phone view.
//
// It shows one thing well: the next charging stop and whether that charger
// is still fine, live. If the network re-plans the trip (a charger failed),
// a yellow notice says what changed. The service worker (sw.js) keeps the
// page and the last known trip available without a connection.
"use strict";

const $ = (s) => document.querySelector(s);
const S = { me: null, places: [], byName: new Map(), byNode: new Map(), trip: null, stations: new Map(), live: false };
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const hhmm = (t) => new Date(t).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
const pct = (soc) => `${Math.round(soc * 100)}%`;
const store = {
  get: (k) => { try { return JSON.parse(localStorage.getItem(k)); } catch { return null; } },
  set: (k, v) => localStorage.setItem(k, JSON.stringify(v)),
  del: (k) => localStorage.removeItem(k),
};

class HTTPError extends Error {
  constructor(status, msg) { super(msg); this.status = status; }
}

// api calls the server. The service worker answers GETs from its cache when
// the network is down and marks such answers with X-Offline-Since.
async function api(path, opts = {}) {
  const headers = { "Content-Type": "application/json" };
  if (S.me) headers["X-CSRF-Token"] = S.me.csrf_token;
  const res = await fetch(path, { ...opts, headers, credentials: "same-origin" });
  const since = res.headers.get("X-Offline-Since");
  // The age that matters is the trip's; other answers only switch it off.
  if (!since || path.startsWith("/api/trips/")) showOffline(since);
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new HTTPError(res.status, body.error || `request failed (${res.status})`);
  return body;
}

function showOffline(since) {
  const el = $("#offline");
  if (since) {
    el.textContent = `No connection. Showing your trip as it was at ${hhmm(since)}.`;
    el.hidden = false;
  } else if (navigator.onLine) {
    el.hidden = true;
  }
}

function show(view) {
  for (const v of ["login", "plan", "trip"]) $("#v-" + v).hidden = v !== view;
  $("#logout").hidden = view === "login";
}

// ---------- sign in ----------
$("#login-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const f = new FormData(e.target);
  $("#login-err").textContent = "";
  try {
    S.me = await api("/api/login", { method: "POST", body: JSON.stringify({ email: f.get("email"), password: f.get("password") }) });
    e.target.reset();
    await start();
  } catch (err) {
    $("#login-err").textContent = err.status === 429 ? "Too many attempts. Wait a minute and try again." : "That email and password don't match.";
  }
});

$("#logout").addEventListener("click", async () => {
  await api("/api/logout", { method: "POST" }).catch(() => {});
  S.me = null; S.trip = null;
  store.del("active-trip");
  show("login");
});

// ---------- planning ----------
async function loadPlaces() {
  if (S.places.length) return;
  S.places = await api("/api/places");
  for (const p of S.places) {
    S.byName.set(p.name.toLowerCase(), p);
    if (!S.byNode.has(p.node)) S.byNode.set(p.node, p.name);
  }
  $("#places").innerHTML = S.places.map((p) => `<option value="${esc(p.name)}">`).join("");
}

const socInput = $("#plan-form [name=soc]");
socInput.addEventListener("input", () => ($("#soc-out").textContent = socInput.value + "%"));

$("#plan-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const f = new FormData(e.target);
  const from = S.byName.get(String(f.get("from")).trim().toLowerCase());
  const to = S.byName.get(String(f.get("to")).trim().toLowerCase());
  const err = $("#plan-err");
  err.textContent = "";
  if (!from || !to) { err.textContent = `Pick ${!from ? "where you start" : "where you're going"} from the list.`; return; }
  if (from.node === to.node) { err.textContent = "Start and destination are the same place."; return; }
  const btn = $("#plan-btn");
  btn.disabled = true; btn.textContent = "Finding stops…";
  try {
    const t = await api("/api/trips", { method: "POST", body: JSON.stringify({ origin: from.node, dest: to.node, start_soc: f.get("soc") / 100 }) });
    store.set("active-trip", t.id);
    store.set(`names-${t.id}`, { from: from.name, to: to.name });
    store.set(`seen-rev-${t.id}`, t.revision);
    showTrip(t);
  } catch (ex) {
    err.textContent = ex.status === 422
      ? "No route works right now: either it's out of range or every charger on the way is booked. Try a higher battery level or another time."
      : ex.message;
  } finally {
    btn.disabled = false; btn.textContent = "Plan and book stops";
  }
});

$("#new-trip").addEventListener("click", async () => {
  store.del("active-trip");
  S.trip = null;
  await loadPlaces().catch(() => {});
  show("plan");
});

// ---------- the trip ----------
async function findActiveTrip() {
  const id = store.get("active-trip");
  if (id) {
    try { return await api(`/api/trips/${id}`); } catch (e) { if (e.status !== 404) throw e; store.del("active-trip"); }
  }
  const list = await api("/api/trips?limit=5");
  const live = list.find((t) => (t.status === "planned" || t.status === "replanning") && new Date(t.plan.arrive) > Date.now());
  if (!live) return null;
  store.set("active-trip", live.id);
  return api(`/api/trips/${live.id}`);
}

function bookingFor(t, stop) {
  return (t.bookings || []).find((b) => b.charger_id === stop.charger_id && new Date(b.start).getTime() === new Date(stop.start).getTime());
}

function showTrip(t) {
  const prev = S.trip;
  S.trip = t;
  show("trip");
  checkDetour(t, prev);
  renderSign();
  renderPay();
  renderRoute();
}

function nextStop(t) {
  const now = Date.now();
  return (t.plan.stops || []).find((s) => new Date(s.end) > now);
}

// The band at the bottom of the sign: what the charger is doing right now.
function chargerBand(stop) {
  const st = S.stations.get(stop.station_id);
  const c = st && st.chargers.find((x) => x.id === stop.charger_id);
  const label = c ? `Charger ${esc(c.label)}, ${Math.round(stop.charger_kw)} kW` : `${Math.round(stop.charger_kw)} kW charger`;
  if (!c) return { cls: "", text: S.live ? label : `${label}. Live status unavailable.` };
  if (c.health === "overheated") return { cls: "hot", text: `${label} has overheated. Finding you another stop…` };
  if (c.status !== "available") return { cls: "hot", text: `${label} is out of service. Finding you another stop…` };
  const now = Date.now(), inSlot = new Date(stop.start) <= now;
  if (inSlot) return { cls: "ok", text: `${label}. Your slot is running.` };
  if (c.booked_now) return { cls: "busy", text: `${label}. In use now, free for your slot.` };
  return { cls: "ok", text: `${label}. Free now and held for you.` };
}

function renderSign() {
  const t = S.trip;
  if (!t) return;
  const sign = $("#sign");
  const names = store.get(`names-${t.id}`) || {};
  const s = nextStop(t);
  if (!s) {
    const arrived = new Date(t.plan.arrive) <= Date.now();
    sign.className = "sign done";
    sign.innerHTML = `<div class="sign-in">
      <p class="kicker">${arrived ? "You have arrived" : "No more charging stops"}</p>
      <p class="place">${esc(names.to || S.byNode.get(t.dest) || "Your destination")}</p>
      <p class="slot">${arrived ? "" : "Arrive "}${hhmm(t.plan.arrive)}</p>
      <div class="facts"><span>${pct(t.plan.final_soc)} left in the battery</span></div></div>`;
    return;
  }
  const charging = new Date(s.start) <= Date.now();
  const band = chargerBand(s);
  const wait = Math.round((new Date(s.start) - new Date(s.arrive)) / 60000);
  sign.className = "sign";
  sign.innerHTML = `<div class="sign-in">
    <p class="kicker">${charging ? "Charging now" : "Next charge"}</p>
    <p class="place">${esc(s.station_name)}</p>
    <p class="slot">${hhmm(s.start)} – ${hhmm(s.end)}</p>
    <div class="facts">
      <span>${pct(s.arrive_soc)} on arrival</span><span>leave with ${pct(s.depart_soc)}</span>
      ${wait > 0 ? `<span>${wait} min wait</span>` : ""}
    </div>
    <div class="band ${band.cls}"><i></i><span>${band.text}</span></div></div>`;
}

function renderPay() {
  const t = S.trip, el = $("#pay");
  const unpaid = (t.bookings || []).filter((b) => b.status === "pending_payment");
  const params = new URLSearchParams(location.search);
  if (!unpaid.length) {
    const justPaid = params.get("checkout") === "succeeded" && Number(params.get("trip")) === t.id;
    el.hidden = !justPaid;
    el.className = "pay paid";
    el.innerHTML = `<p>Paid. Your stops are confirmed.</p>`;
    return;
  }
  el.hidden = false;
  el.className = "pay";
  if (params.get("checkout") === "succeeded" && Number(params.get("trip")) === t.id) {
    el.innerHTML = `<p>Payment received. Confirming your stops…</p>`;
    return;
  }
  const n = unpaid.length;
  el.innerHTML = `<p>${n === 1 ? "This stop is" : `These ${n} stops are`} held for you until you pay. Unpaid holds are released after a few minutes.</p>
    <button class="btn" id="pay-btn" type="button">Pay for ${n === 1 ? "1 stop" : `${n} stops`}</button>`;
  $("#pay-btn").addEventListener("click", async (e) => {
    e.target.disabled = true;
    try {
      const p = await api(`/api/trips/${t.id}/checkout`, { method: "POST" });
      let url = p.checkout_url;
      // Ask the checkout to bring the driver back here, not to the desktop map.
      if (url.startsWith("/")) url += (url.includes("?") ? "&" : "?") + "return=" + encodeURIComponent("/drive/");
      location.href = url;
    } catch (ex) {
      e.target.disabled = false;
      el.querySelector("p").textContent = ex.message;
    }
  });
}

function renderRoute() {
  const t = S.trip, names = store.get(`names-${t.id}`) || {}, now = Date.now();
  const rows = [`<li class="start past"><span class="name">${esc(names.from || S.byNode.get(t.origin) || "Start")}</span>
    <span class="time">${hhmm(t.plan.depart)}</span><span class="meta">Leave with ${pct(t.start_soc)}</span></li>`];
  for (const s of t.plan.stops || []) {
    const b = bookingFor(t, s);
    const done = new Date(s.end) <= now;
    const status = !b ? "" : b.status === "confirmed" ? "paid" : b.status === "pending_payment" ? "waiting for payment" : b.status;
    rows.push(`<li class="stop ${done ? "past" : ""} ${b && b.status === "cancelled" ? "cancelled" : ""}">
      <span class="name">${esc(s.station_name)}</span><span class="time">${hhmm(s.start)}</span>
      <span class="meta">${Math.round(s.charger_kw)} kW, ${pct(s.arrive_soc)} to ${pct(s.depart_soc)}${status ? `, ${status}` : ""}</span></li>`);
  }
  rows.push(`<li class="end ${new Date(t.plan.arrive) <= now ? "past" : ""}"><span class="name">${esc(names.to || S.byNode.get(t.dest) || "Destination")}</span>
    <span class="time">${hhmm(t.plan.arrive)}</span><span class="meta">Arrive with ${pct(t.plan.final_soc)}, ${Math.round(t.plan.km)} km in all</span></li>`);
  $("#route").innerHTML = rows.join("");
}

// ---------- re-plans ----------
// A trip's revision goes up each time the network re-plans it. The last
// revision the driver acknowledged is kept on the phone.
function checkDetour(t, prev) {
  const key = `seen-rev-${t.id}`;
  const seen = store.get(key);
  const box = $("#detour");
  if (seen == null || t.revision <= seen) {
    // Remember the stop the driver knows about, to name it if it changes.
    if (seen == null) store.set(key, t.revision);
    store.set(`seen-stop-${t.id}`, nextStop(t)?.station_name || null);
    box.hidden = true;
    return;
  }
  const s = nextStop(t), old = store.get(`seen-stop-${t.id}`);
  // The server's note is written for operators; say it in the driver's terms.
  const what = /overheat/i.test(t.note || "") ? "overheated" : "went out of service";
  $("#detour-text").textContent = `${old ? `The charger at ${old}` : "A charger on your route"} ${what}. `
    + (s ? `Your next stop is now ${s.station_name} at ${hhmm(s.start)}.` : `You no longer need to stop. Arrive ${hhmm(t.plan.arrive)}.`);
  const first = box.hidden;
  box.hidden = false;
  if (first) {
    box.classList.remove("arrive"); void box.offsetWidth; box.classList.add("arrive");
    // Browsers only allow vibration after the person has touched the page.
    if (navigator.vibrate && navigator.userActivation?.hasBeenActive) navigator.vibrate([120, 80, 120]);
    if (prev && document.hidden) notify("Your charging stop changed", $("#detour-text").textContent);
  }
}

$("#detour-ok").addEventListener("click", () => {
  if (S.trip) {
    store.set(`seen-rev-${S.trip.id}`, S.trip.revision);
    store.set(`seen-stop-${S.trip.id}`, nextStop(S.trip)?.station_name || null);
  }
  $("#detour").hidden = true;
});

async function notify(title, body) {
  if (!("Notification" in window) || Notification.permission !== "granted") return;
  const reg = await navigator.serviceWorker?.getRegistration();
  if (reg) reg.showNotification(title, { body, icon: "icon.svg", tag: "replan" });
  else new Notification(title, { body });
}

function setupNotifyButton() {
  const btn = $("#notify");
  btn.hidden = !("Notification" in window) || Notification.permission !== "default";
  btn.onclick = async () => { await Notification.requestPermission(); setupNotifyButton(); };
}

// ---------- live charger status ----------
function connectLive() {
  const es = new EventSource("/api/live");
  es.onopen = () => { S.live = true; $("#conn").textContent = "Live"; $("#conn").className = "conn live"; };
  es.onmessage = (e) => {
    const d = JSON.parse(e.data);
    S.stations = new Map(d.stations.map((s) => [s.id, s]));
    if (S.trip) renderSign();
  };
  es.onerror = () => { S.live = false; $("#conn").textContent = navigator.onLine ? "Reconnecting…" : "Offline"; $("#conn").className = "conn"; };
}

// ---------- start ----------
async function refreshTrip() {
  if (!S.trip || !S.me) return;
  try { showTrip(await api(`/api/trips/${S.trip.id}`)); } catch { /* keep what we have */ }
}

async function start() {
  try {
    S.me = await api("/api/me");
  } catch (e) {
    if (e.status === 401) { show("login"); return; }
    $("#offline").textContent = "No connection, and nothing saved yet. Open this page once while online.";
    $("#offline").hidden = false;
    return;
  }
  setupNotifyButton();
  loadPlaces().catch(() => {});
  const t = await findActiveTrip().catch(() => null);
  if (t) showTrip(t); else show("plan");
}

if ("serviceWorker" in navigator) navigator.serviceWorker.register("sw.js").catch(() => {});
window.addEventListener("online", () => { showOffline(null); refreshTrip(); });
window.addEventListener("offline", () => { $("#conn").textContent = "Offline"; $("#conn").className = "conn"; });
document.addEventListener("visibilitychange", () => { if (!document.hidden) refreshTrip(); });
setInterval(refreshTrip, 10000);
setInterval(() => { if (S.trip) renderSign(); }, 30000); // "next stop" moves on with the clock
connectLive();
start();
