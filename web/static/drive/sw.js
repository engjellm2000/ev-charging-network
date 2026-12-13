// Service worker for the phone view (scope /drive/).
//
// The page and the driver's own data are fetched network-first: when the
// network answers, the answer is used and a copy kept; when it doesn't, the
// copy is served, marked with X-Offline-Since so the page can say how old
// it is. The live feed is never cached. Signing out deletes the copies.
const SHELL = "drive-shell-v1";
const DATA = "drive-data-v1";
const SHELL_FILES = ["./", "index.html", "drive.js", "drive.css", "manifest.webmanifest", "icon.svg"];
const CACHED_API = /^\/api\/(me|places|trips(\/\d+)?)$/;

self.addEventListener("install", (e) => {
  e.waitUntil(caches.open(SHELL).then((c) => c.addAll(SHELL_FILES)).then(() => self.skipWaiting()));
});

self.addEventListener("activate", (e) => {
  e.waitUntil(caches.keys()
    .then((keys) => Promise.all(keys.filter((k) => k !== SHELL && k !== DATA).map((k) => caches.delete(k))))
    .then(() => self.clients.claim()));
});

self.addEventListener("fetch", (e) => {
  const url = new URL(e.request.url);
  if (url.origin !== location.origin) return;
  if (e.request.method === "POST" && (url.pathname === "/api/logout" || url.pathname === "/api/login")) {
    e.waitUntil(caches.delete(DATA)); // never show one person's trips to the next
    return;
  }
  if (e.request.method !== "GET") return;
  if (CACHED_API.test(url.pathname)) {
    e.respondWith(networkFirst(e.request, DATA, true));
  } else if (url.pathname.startsWith("/drive/")) {
    e.respondWith(networkFirst(e.request, SHELL, false));
  }
});

async function networkFirst(req, cacheName, mark) {
  const cache = await caches.open(cacheName);
  try {
    const res = await fetch(req);
    if (res.ok) {
      const copy = res.clone();
      const headers = new Headers(copy.headers);
      headers.set("X-Cached-At", new Date().toISOString());
      cache.put(req, new Response(await copy.blob(), { status: copy.status, headers }));
    } else if (res.status === 401) {
      await caches.delete(DATA); // signed out elsewhere
    }
    return res;
  } catch {
    const hit = await cache.match(req, { ignoreSearch: !mark });
    if (!hit) {
      return new Response(JSON.stringify({ error: "offline" }), { status: 503, headers: { "Content-Type": "application/json" } });
    }
    if (!mark) return hit;
    const headers = new Headers(hit.headers);
    headers.set("X-Offline-Since", hit.headers.get("X-Cached-At") || new Date().toISOString());
    return new Response(await hit.blob(), { status: hit.status, headers });
  }
}

// Tapping a "stop changed" notification opens (or focuses) the page.
self.addEventListener("notificationclick", (e) => {
  e.notification.close();
  e.waitUntil(self.clients.matchAll({ type: "window" }).then((cs) => {
    const c = cs.find((x) => new URL(x.url).pathname.startsWith("/drive/"));
    return c ? c.focus() : self.clients.openWindow("/drive/");
  }));
});
