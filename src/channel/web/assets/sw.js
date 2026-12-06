// Present so the page can be installed as an app, and where Web Push will
// land. It caches nothing: the page is small and served from this machine,
// and a stale copy of it talking to a newer server is a worse failure than
// no page while the computer is off.
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (e) => e.waitUntil(self.clients.claim()));
