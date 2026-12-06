// The page's service worker: it shows notifications. It caches nothing —
// the page is small and served from this machine, and a stale copy of it
// talking to a newer server is a worse failure than no page while the
// computer is off.
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (e) => e.waitUntil(self.clients.claim()));

self.addEventListener("push", (e) => {
  let data = {};
  try { data = e.data ? e.data.json() : {}; } catch { data = { body: e.data && e.data.text() }; }
  e.waitUntil(self.registration.showNotification(data.title || "omatether", {
    body: data.body || "",
    tag: data.tag || "omatether",
    renotify: true,
    icon: "/icon.svg",
    data: { url: "/" },
  }));
});

// A tap opens the chat, or brings an open one to the front.
self.addEventListener("notificationclick", (e) => {
  e.notification.close();
  e.waitUntil((async () => {
    const open = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
    for (const c of open) if ("focus" in c) return c.focus();
    return self.clients.openWindow("/");
  })());
});
