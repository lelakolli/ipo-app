const CACHE = 'ipo-center-v43';   // fix #47: bumped — v42 shells were hiding UI updates
const SHELL = ['/', '/manifest.json', '/static/icons/icon-512.png'];

self.addEventListener('install', (e) => {
  self.skipWaiting();
  e.waitUntil(caches.open(CACHE).then((c) => c.addAll(SHELL)).catch(() => {}));
});

self.addEventListener('activate', (e) => {
  // wipe old caches (v1's cache-first copy of '/' hides app updates)
  e.waitUntil(
    caches.keys()
      .then((names) => Promise.all(names.filter((n) => n !== CACHE).map((n) => caches.delete(n))))
      .then(() => clients.claim())
      .then(() => clients.matchAll({ type: 'window', includeUncontrolled: true }))
      .then((list) => {
        // fix #47: a new cache version means this page may be running old code.
        // Ask open windows to reload once so the UI is never stale after a deploy.
        for (const c of list) { try { c.postMessage({ type: 'ipo-reload', cache: CACHE }); } catch (_) {} }
      })
  );
});

self.addEventListener('fetch', (e) => {
  const url = new URL(e.request.url);
  // /bs/* is the proxied registrar assist: captcha/search/assets must ALWAYS
  // go to the network (a cached captcha JSON = stale token = broken checks),
  // and caching them unboundedly grows the Cache API store with junk.
  if (e.request.method !== 'GET' || url.pathname.startsWith('/api/') || url.pathname.startsWith('/bs/')) return; // always network

  const isPage = e.request.mode === 'navigate' || url.pathname === '/' || url.pathname.endsWith('.html');
  if (isPage) {
    // NETWORK-FIRST for pages: always show the latest app when online,
    // fall back to cache only when offline
    e.respondWith(
      fetch(e.request).then((resp) => {
        if (resp.ok) {
          const copy = resp.clone();
          caches.open(CACHE).then((c) => c.put(e.request, copy)).catch(() => {});
          return resp;
        }
        // fix #31: a sleeping/waking host answers 5xx. Serve the cached shell so
        // the user sees the app (which retries) instead of a browser error page.
        // fix #47: ONLY as a fallback — and never let a cached shell outlive the
        // network. The old build could serve a v42 page for days while the
        // server had long since changed, which is why he could not see the
        // Telegram setup or a fresh bell.
        if (resp.status >= 500) {
          return caches.match(e.request).then((hit) => hit || caches.match('/').then((h2) => h2 || resp));
        }
        return resp;
      }).catch(() => caches.match(e.request).then((hit) => hit || caches.match('/')))
    );
    return;
  }

  // static assets (icon, manifest): cache-first is fine
  e.respondWith(
    caches.match(e.request).then((hit) =>
      hit ||
      fetch(e.request).then((resp) => {
        if (resp.ok) {
          const copy = resp.clone();
          caches.open(CACHE).then((c) => c.put(e.request, copy)).catch(() => {});
        }
        return resp;
      })
    )
  );
});

// ---- background push notifications (work even when the app is closed) ----
self.addEventListener('push', (e) => {
  let d = {};
  try { d = e.data.json(); } catch (_) { d = { title: 'IPO Center', body: e.data ? e.data.text() : '' }; }
  e.waitUntil(self.registration.showNotification(d.title || 'IPO Center', {
    body: d.body || '',
    icon: '/static/icons/icon-512.png',
    badge: '/static/icons/icon-512.png',
    data: { url: d.url || '/' },
    // fix #12: server sends a stable per-title tag — a repeated alert REPLACES
    // itself in the shade instead of stacking into a wall of cards
    tag: d.tag || 'ipo-center',
  }));
});

self.addEventListener('notificationclick', (e) => {
  e.notification.close();
  const url = (e.notification.data && e.notification.data.url) || '/';
  e.waitUntil(
    clients.matchAll({ type: 'window', includeUncontrolled: true }).then((list) => {
      for (const c of list) {
        if (c.url.startsWith(self.location.origin)) return c.focus();
      }
      return clients.openWindow(url);
    })
  );
});
