// omatether's web chat. No framework and no build: the server owns every
// message, and this page draws what it is sent. On every (re)connect the
// server sends the whole recent history, so a phone that slept comes back to
// exactly what is there now.
"use strict";

const KEY = "omatether.key";
const MAX_UPLOAD = 20 * 1024 * 1024;
const $ = (id) => document.getElementById(id);

let ws = null;
let retry = 0;
let retryTimer = null;
let typingTimer = null;
let pending = []; // {name, id?, error?, uploading}
let commands = []; // {name, about, arg}, from the server's hello
let picked = -1; // highlighted suggestion, for arrow keys
const rows = new Map(); // message id -> <li>

function key() { return localStorage.getItem(KEY); }

function show(screen) {
  $("pair").hidden = screen !== "pair";
  $("chat").hidden = screen !== "chat";
  $("composer").hidden = screen !== "chat";
}

function status(text, cls) {
  const el = $("status");
  el.textContent = text;
  el.className = "status " + cls;
}

// ---- pairing -------------------------------------------------------------

async function pair(code) {
  $("pair-error").hidden = true;
  const button = $("pair-form").querySelector("button");
  button.disabled = true;
  try {
    const res = await fetch("/api/pair", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ code }),
    });
    if (!res.ok) throw new Error((await res.text()).trim() || res.statusText);
    const body = await res.json();
    localStorage.setItem(KEY, body.key);
    history.replaceState(null, "", "/");
    start();
  } catch (e) {
    $("pair-error").textContent = e.message || String(e);
    $("pair-error").hidden = false;
  } finally {
    button.disabled = false;
  }
}

$("pair-form").addEventListener("submit", (e) => {
  e.preventDefault();
  pair($("pair-code").value);
});

// ---- socket --------------------------------------------------------------

function connect() {
  clearTimeout(retryTimer);
  if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return;
  status("connecting", "wait");
  const sock = new WebSocket(`wss://${location.host}/ws`);
  ws = sock;
  sock.onopen = () => {
    sock.send(JSON.stringify({ t: "auth", key: key() }));
  };
  sock.onmessage = (e) => {
    let frame;
    try { frame = JSON.parse(e.data); } catch { return; }
    onFrame(frame);
  };
  sock.onclose = () => {
    if (ws !== sock) return;
    ws = null;
    // On the pairing form there is nothing to retry: what the page waits
    // for now is a code, and a code is what a person types.
    if (!$("pair").hidden) return;
    status("offline", "off");
    // Back off to 15s; a phone coming back to the foreground retries at once.
    const wait = Math.min(15000, 500 * 2 ** retry++);
    retryTimer = setTimeout(connect, wait);
  };
}

function onFrame(f) {
  switch (f.t) {
    case "hello":
      retry = 0;
      show("chat");
      status(f.device, "on");
      commands = f.commands || [];
      $("log").replaceChildren();
      rows.clear();
      for (const m of f.msgs) put(m);
      setTyping(f.typing);
      scrollDown(true);
      drawBell();
      seen();
      break;
    case "msg": {
      const near = nearBottom();
      put(f.m);
      if (f.m.kind !== "mine") setTyping(false);
      scrollDown(near || f.m.kind === "mine");
      break;
    }
    case "edit": {
      const near = nearBottom();
      put(f.m);
      scrollDown(near);
      break;
    }
    case "del":
      removeMsg(f.id);
      break;
    case "typing":
      setTyping(f.on);
      break;
    case "denied": {
      const hadKey = !!key();
      localStorage.removeItem(KEY);
      if (ws) ws.close();
      show("pair");
      status("not paired", "off");
      // A fresh unpaired phone lands on the form cleanly; only show the
      // error banner when a stored key was rejected or revoked.
      if (hadKey) {
        $("pair-error").textContent = f.text;
        $("pair-error").hidden = false;
      } else {
        $("pair-error").hidden = true;
      }
      drawBell();
      break;
    }
    case "error":
      notice(f.text);
      break;
  }
}

function send(frame) {
  if (!ws || ws.readyState !== WebSocket.OPEN) {
    notice("Not connected — try again in a moment.");
    return false;
  }
  ws.send(JSON.stringify(frame));
  return true;
}

// ---- drawing -------------------------------------------------------------

function nearBottom() {
  const m = $("chat");
  return m.scrollHeight - m.scrollTop - m.clientHeight < 120;
}

function scrollDown(force) {
  if (!force) return;
  const m = $("chat");
  requestAnimationFrame(() => { m.scrollTop = m.scrollHeight; });
}

function setTyping(on) {
  clearTimeout(typingTimer);
  $("typing").hidden = !on;
  // The server refreshes this every few seconds while a turn runs; a
  // heartbeat that stops is a turn that stopped.
  if (on) typingTimer = setTimeout(() => { $("typing").hidden = true; }, 12000);
}

function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined) e.textContent = text;
  return e;
}

function time(ms) {
  return new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function put(m) {
  const li = el("li", m.kind === "mine" ? "mine" : m.kind);
  const bubble = el("div", "bubble");
  li.append(bubble);

  switch (m.kind) {
    case "text":
      // Rendered by the server, which escapes everything and writes only
      // its own tags; nothing here builds HTML out of message text.
      bubble.innerHTML = m.html;
      break;
    case "mine":
      bubble.textContent = m.text;
      if (m.files.length) bubble.append(el("div", "files", "📎 " + m.files.join(", ")));
      break;
    case "question":
      bubble.append(el("pre", "ask", m.text));
      if (m.answer) {
        bubble.append(el("div", "answered", m.answer));
      } else {
        const row = el("div", "actions");
        const allow = el("button", "allow", "Allow");
        const deny = el("button", "deny", "Deny");
        allow.onclick = () => decide(m, true, row);
        deny.onclick = () => decide(m, false, row);
        row.append(allow, deny);
        bubble.append(row);
      }
      break;
    case "choices": {
      bubble.innerHTML = m.html;
      if (m.choices && m.choices.length) {
        const row = el("div", "actions stack");
        for (const c of m.choices) {
          const tone = choiceTone(c.token);
          const b = el("button", tone ? `choice ${tone}` : "choice", c.label);
          b.onclick = () => {
            if (send({ t: "pick", token: c.token, m: m.id }) && isOneShotChoice(c.token)) {
              removeMsg(m.id);
            }
          };
          row.append(b);
        }
        bubble.append(row);
      }
      break;
    }
    case "file":
      li.classList.add("file");
      drawFile(bubble, m);
      break;
  }
  bubble.append(el("div", "meta", time(m.at) + (m.kind === "mine" ? " · " + m.device : "")));

  const old = rows.get(m.id);
  if (old) old.replaceWith(li); else $("log").append(li);
  rows.set(m.id, li);
}

function removeMsg(id) {
  const li = rows.get(id);
  if (!li) return;
  rows.delete(id);
  li.classList.add("vanish");
  setTimeout(() => li.remove(), 180);
}

function decide(m, allow, row) {
  if (send({ t: "decide", allow, q: m.question, m: m.id })) {
    for (const b of row.querySelectorAll("button")) b.disabled = true;
  }
}

function choiceTone(token) {
  if (!token) return "";
  if (token.startsWith("queue:")) return "choice-queue";
  if (token.startsWith("sendnow:")) return "choice-sendnow";
  if (token.startsWith("subtask:") || token === "new") return "choice-subtask";
  return "";
}

function isOneShotChoice(token) {
  return Boolean(
    token && (token.startsWith("queue:") || token.startsWith("sendnow:") || token.startsWith("subtask:"))
  );
}

// Files come down with the device key when there is one, which an <img src>
// cannot send; a local page has no key and fetches without.
async function drawFile(bubble, m) {
  const label = el("div", null, `📄 ${m.name} (${human(m.size)})`);
  bubble.append(label);
  if (m.caption) bubble.append(el("div", null, m.caption));
  try {
    const res = await fetch(`/api/file/${m.file}`, {
      headers: key() ? { Authorization: `Bearer ${key()}` } : {},
    });
    if (!res.ok) throw new Error((await res.text()).trim());
    const url = URL.createObjectURL(await res.blob());
    if (m.mime.startsWith("image/")) {
      const img = el("img");
      img.src = url;
      img.alt = m.name;
      label.replaceWith(img);
    }
    const a = el("a", "dl", "Download");
    a.href = url;
    a.download = m.name;
    bubble.insertBefore(a, bubble.querySelector(".meta"));
  } catch (e) {
    label.textContent += ` — ${e.message || e}`;
  }
}

function human(n) {
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return (n / 1024).toFixed(0) + " KB";
  return (n / 1024 / 1024).toFixed(1) + " MB";
}

function notice(text) {
  // Local only: it is about this page, and the next hello clears it.
  const li = el("li", "notice");
  const bubble = el("div", "bubble");
  bubble.append(el("span", "error", text));
  li.append(bubble);
  $("log").append(li);
  scrollDown(true);
}

// ---- composing -----------------------------------------------------------

const input = $("input");

function grow() {
  input.style.height = "auto";
  input.style.height = Math.min(input.scrollHeight, window.innerHeight * 0.4) + "px";
}
input.addEventListener("input", () => { grow(); suggest(); });

// ---- the command menu ------------------------------------------------------

// Suggestions while the message is a bare "/word", and the whole list from
// the / button. A command with no argument is sent on tap, as Telegram's menu
// does; one that takes an argument is filled in for you to finish.
function suggest(all) {
  const box = $("commands");
  const m = input.value.match(/^\/(\w*)$/);
  if (!all && !m) { box.hidden = true; return; }
  const prefix = all ? "" : m[1].toLowerCase();
  const found = commands.filter((c) => c.name.startsWith(prefix));
  if (!found.length || (found.length === 1 && found[0].name === prefix && !all)) {
    box.hidden = true;
    return;
  }
  picked = -1;
  box.replaceChildren();
  for (const c of found) {
    const li = el("li");
    li.append(el("b", null, "/" + c.name), el("span", null, c.about));
    li.onclick = () => choose(c);
    box.append(li);
  }
  box.hidden = false;
}

function choose(c) {
  $("commands").hidden = true;
  if (c.arg) {
    input.value = `/${c.name} `;
    input.focus();
    grow();
  } else if (send({ t: "say", text: "/" + c.name, files: [] })) {
    input.value = "";
    grow();
  }
}

$("slash").addEventListener("click", () => {
  if (!$("commands").hidden) { $("commands").hidden = true; return; }
  suggest(true);
});

// Enter sends on a keyboard; on a phone the return key makes a new line and
// the button sends, which is what people expect there.
input.addEventListener("keydown", (e) => {
  const box = $("commands");
  if (!box.hidden) {
    const items = [...box.children];
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault();
      picked = (picked + (e.key === "ArrowDown" ? 1 : -1) + items.length) % items.length;
      items.forEach((li, i) => li.classList.toggle("on", i === picked));
      items[picked].scrollIntoView({ block: "nearest" });
      return;
    }
    if ((e.key === "Enter" || e.key === "Tab") && picked >= 0) {
      e.preventDefault();
      items[picked].click();
      return;
    }
    if (e.key === "Escape") { box.hidden = true; return; }
  }
  const touch = matchMedia("(pointer: coarse)").matches;
  if (e.key === "Enter" && !e.shiftKey && !touch && !e.isComposing) {
    e.preventDefault();
    $("composer").requestSubmit();
  }
});

$("composer").addEventListener("submit", (e) => {
  e.preventDefault();
  if (pending.some((p) => p.uploading)) {
    notice("Still uploading — wait a moment.");
    return;
  }
  const text = input.value;
  const files = pending.filter((p) => p.id).map((p) => p.id);
  const failed = pending.filter((p) => p.error);
  if (!text.trim() && !files.length) return;
  let note = "";
  if (failed.length) {
    note = "\n\n" + failed.map((p) => `[${p.name} did not upload: ${p.error}]`).join("\n");
  }
  if (send({ t: "say", text: text + note, files })) {
    $("commands").hidden = true;
    input.value = "";
    pending = [];
    drawPending();
    grow();
  }
});

$("file").addEventListener("change", async (e) => {
  for (const file of e.target.files) upload(file);
  e.target.value = "";
});

async function upload(file) {
  const item = { name: file.name, uploading: true };
  pending.push(item);
  drawPending();
  try {
    if (file.size > MAX_UPLOAD) throw new Error(`${human(file.size)}, over the 20 MB limit`);
    const res = await fetch("/api/upload", {
      method: "POST",
      headers: {
        ...(key() ? { Authorization: `Bearer ${key()}` } : {}),
        "X-File-Name": encodeURIComponent(file.name),
        "Content-Type": file.type || "application/octet-stream",
      },
      body: file,
    });
    if (!res.ok) throw new Error((await res.text()).trim() || res.statusText);
    item.id = (await res.json()).id;
  } catch (err) {
    item.error = err.message || String(err);
  }
  item.uploading = false;
  drawPending();
}

function drawPending() {
  const box = $("pending");
  box.replaceChildren();
  for (const p of pending) {
    const chip = el("span", "chip" + (p.error ? " bad" : ""),
      (p.uploading ? "⏳ " : p.error ? "⚠ " : "📎 ") + p.name);
    const x = el("button", null, "×");
    x.type = "button";
    x.onclick = () => { pending = pending.filter((q) => q !== p); drawPending(); };
    chip.append(x);
    box.append(chip);
  }
}

// ---- start ---------------------------------------------------------------

function start() {
  // Whether this page needs a key is the server's call: a hello opens the
  // chat (a page on localhost needs no pairing), a denied frame opens the
  // form. When a key is already stored, show the chat screen right away;
  // without one, stay blank for the brief handshake so an unpaired phone
  // never flashes the chat screen.
  if (key()) {
    show("chat");
    drawBell();
  }
  connect();
}

// Whether this page is in front of someone. The server only sends a
// notification when no open page is.
function seen() {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ t: "seen", visible: document.visibilityState === "visible" }));
  }
}

document.addEventListener("visibilitychange", () => {
  seen();
  // Any screen other than the pairing form reconnects; one sitting on the
  // pairing form waits for its code.
  if (document.visibilityState === "visible" && $("pair").hidden) {
    retry = 0;
    connect();
  }
});
window.addEventListener("online", () => { if ($("pair").hidden) { retry = 0; connect(); } });

if ("serviceWorker" in navigator) navigator.serviceWorker.register("/sw.js").catch(() => {});

// ---- notifications ---------------------------------------------------------

// On an iPhone this exists only once the page is added to the home screen
// and opened from there; in Safari itself the bell stays hidden.
const canPush = "serviceWorker" in navigator && "PushManager" in window && "Notification" in window;

function b64ToBytes(s) {
  const pad = "=".repeat((4 - (s.length % 4)) % 4);
  const raw = atob((s + pad).replace(/-/g, "+").replace(/_/g, "/"));
  return Uint8Array.from(raw, (c) => c.charCodeAt(0));
}

async function currentSub() {
  const reg = await navigator.serviceWorker.ready;
  return reg.pushManager.getSubscription();
}

async function drawBell() {
  if (!canPush || $("chat").hidden) { $("bell").hidden = true; return; }
  const on = Notification.permission === "granted" && !!(await currentSub());
  $("bell").textContent = on ? "🔔" : "🔕";
  $("bell").title = on ? "Notifications on — tap to turn off" : "Turn on notifications";
  $("bell").hidden = false;
}

async function api(path, body) {
  const res = await fetch(path, {
    method: "POST",
    headers: {
      ...(key() ? { Authorization: `Bearer ${key()}` } : {}),
      "Content-Type": "application/json",
    },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error((await res.text()).trim() || res.statusText);
}

$("bell").addEventListener("click", async () => {
  try {
    const existing = await currentSub();
    if (existing && Notification.permission === "granted") {
      await api("/api/push/unsubscribe", { endpoint: existing.endpoint });
      await existing.unsubscribe();
    } else {
      // Asked from the tap itself: iOS refuses a request that is not.
      const permission = await Notification.requestPermission();
      if (permission !== "granted") throw new Error("Notifications are blocked for this app in Settings.");
      const res = await fetch("/api/push/key");
      if (!res.ok) throw new Error((await res.text()).trim());
      const { key: serverKey } = await res.json();
      const reg = await navigator.serviceWorker.ready;
      const sub = existing || await reg.pushManager.subscribe({
        userVisibleOnly: true,
        applicationServerKey: b64ToBytes(serverKey),
      });
      await api("/api/push/subscribe", sub.toJSON());
    }
  } catch (e) {
    notice(e.message || String(e));
  }
  drawBell();
});

// A pairing link carries its code in the fragment, which never leaves the
// phone except in the POST that redeems it.
const fromLink = new URLSearchParams(location.hash.slice(1)).get("pair");
if (fromLink && !key()) {
  show("pair");
  $("pair-code").value = fromLink;
  pair(fromLink);
} else {
  start();
}
