//! The web channel: a chat page served by omatether itself, for a phone on the
//! same LAN or tailnet, with no Telegram or iMessage in between.
//!
//! **Off by default**, like MCP: it is a listener, and a machine should not
//! start listening because a package was upgraded. `OMATETHER_WEB` says where
//! it may be reached from — a comma-separated list of `tailnet`, `lan` and
//! `local` — and nothing set is off. A page on `local` (localhost) needs no
//! pairing: whoever can reach the loopback already has this machine.
//!
//! **Always HTTPS**, from omatether's own name-constrained CA ([`tls`]). The
//! tailnet is already encrypted, but a page with a certificate error is not a
//! secure context, and the home-screen app and Web Push need one. On the LAN
//! the CA is what stands between the Wi-Fi and the conversation.
//!
//! **Every device is paired.** `omatether web pair <name>` opens a one-time
//! code; the phone trades it at `POST /api/pair` for a device key, which it
//! keeps in `localStorage` and presents on every request and as the first
//! frame of the WebSocket. Only the key's SHA-256 is stored (the same file
//! format as MCP's keys, [`crate::mcp_keys`]), the file is read on every check
//! so `web revoke` cuts a device off at once, and with no devices paired every
//! request is refused. On the LAN there is no `tailscale whois` to say which
//! device is calling, so the key is the whole of it, and it is the same on the
//! tailnet so there is one rule to reason about.
//!
//! **One chat, every device.** All paired devices see one conversation
//! (`web:owner`), as a person's phone and laptop would in a chat app. The page
//! keeps nothing the server does not have: on (re)connect it is sent the last
//! [`HISTORY`] messages whole, which is what makes a phone that slept, lost the
//! socket and came back show the turn as it is now. History is memory only.
//!
//! Rendering is the Telegram converter's ([`super::markup::to_html`]): it
//! escapes everything and emits only tags it wrote, and only `http(s)`,
//! `mailto:` and `tg:` links, which is what makes its output safe to hand to
//! `innerHTML`. Permission questions skip it, as on every channel.

mod page;
pub mod push;
pub mod tls;

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{SinkExt as _, StreamExt as _};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;

use super::{inbox, Attachment, Channel, Inbound, InboundKind, MessageId, TaskPick, ThreadKey};

const NAME: &str = "web";

/// The one conversation every paired device shares.
const CHAT: &str = "owner";

/// The device name a pairing-free local page gets.
const LOCAL_DEVICE: &str = "local";

/// Where the page is served when no port is configured. One past MCP's.
pub const DEFAULT_PORT: u16 = 8743;

/// Messages kept for a page that (re)connects.
const HISTORY: usize = 300;

/// Largest file sent back to the page.
const MAX_FILE_OUT: u64 = 50 * 1024 * 1024;

/// How long a new socket has to present its key.
const AUTH_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a TLS handshake may take before the connection is dropped.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Failed pairing attempts allowed per [`PAIR_WINDOW`], across all callers.
const PAIR_FAILURES: usize = 10;
const PAIR_WINDOW: Duration = Duration::from_secs(600);

/// Keepalive. Mobile networks and NATs drop a quiet socket within a minute.
const PING_EVERY: Duration = Duration::from_secs(25);

/// Where the web page may be reached from, as `OMATETHER_WEB` names them: a
/// comma-separated list of `tailnet`, `lan` and `local`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Modes {
    /// Tailscale's addresses; the listener binds those and nothing else.
    pub tailnet: bool,
    /// The LAN as well: the listener binds the wildcard and
    /// [`Web::peer_allowed`] turns away anything that is not local.
    pub lan: bool,
    /// This machine alone. A page on the loopback needs no pairing — see
    /// [`Web::pairing_free`] — because anything that can reach it can
    /// already read this machine's config and store.
    pub local: bool,
}

impl Modes {
    /// Whether any mode is on: nothing set, nothing listens.
    pub fn is_on(&self) -> bool {
        self.tailnet || self.lan || self.local
    }

    /// A comma-separated list. Case and padding are not fussed over; an
    /// unknown word is refused by name rather than guessed at.
    pub fn parse(value: &str) -> Result<Self> {
        let mut modes = Self::default();
        for part in value.split(',').map(str::trim) {
            match part.to_ascii_lowercase().as_str() {
                "tailnet" => modes.tailnet = true,
                "lan" => modes.lan = true,
                "local" => modes.local = true,
                // A trailing comma, and nothing at all: neither is a mode.
                "" => {}
                other => bail!(
                    "unknown web mode '{other}' — OMATETHER_WEB takes a comma-separated \
                     list of tailnet, lan, local"
                ),
            }
        }
        Ok(modes)
    }

    /// The modes by name, for the log: "tailnet, lan, local".
    pub fn label(&self) -> String {
        let mut parts = Vec::new();
        if self.tailnet {
            parts.push("tailnet");
        }
        if self.lan {
            parts.push("lan");
        }
        if self.local {
            parts.push("local");
        }
        parts.join(", ")
    }
}

pub struct Config {
    pub port: u16,
    /// Where the page may be reached from.
    pub modes: Modes,
    pub inbox_dir: PathBuf,
    pub devices_file: PathBuf,
    pub tls: Arc<tls::Tls>,
    /// Where the chat is kept across restarts. `None` keeps it in memory.
    pub history_file: Option<PathBuf>,
    /// Web Push, when it could be set up.
    pub push: Option<Arc<push::Push>>,
}

/// How long after a change the history is written. A streaming turn edits
/// its message every flush; this turns that into one write a second.
const SAVE_EVERY: Duration = Duration::from_secs(1);

/// What a question still open when omatether stopped says on its way back:
/// the turn that asked it is gone, and the core would refuse the answer.
const EXPIRED: &str = "Expired — omatether restarted before it was answered";

/// The history file as written: the messages, and where their files are.
#[derive(Default, Serialize, Deserialize)]
struct Saved {
    msgs: Vec<Msg>,
    files: HashMap<String, (PathBuf, String)>,
}

/// The paired devices' key file, `~/.config/omatether/web-devices`.
pub fn devices_path() -> PathBuf {
    crate::mcp_keys::default_path().with_file_name("web-devices")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Msg {
    id: u64,
    /// Unix milliseconds.
    at: u64,
    #[serde(flatten)]
    body: Body,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Body {
    /// From the core: a turn, a command's answer. Rendered HTML.
    Text { html: String },
    /// What a person sent, from whichever device.
    Mine {
        text: String,
        files: Vec<String>,
        device: String,
    },
    /// A permission question, as plain text, never rendered.
    Question {
        text: String,
        question: String,
        answer: Option<String>,
    },
    /// A message with buttons under it (the task list).
    Choices { html: String, choices: Vec<Choice> },
    /// A file the agent sent.
    File {
        file: String,
        name: String,
        mime: String,
        size: u64,
        caption: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Choice {
    label: String,
    token: String,
}

#[derive(Default)]
struct State {
    msgs: VecDeque<Msg>,
    /// Files handed to the page, by the id in their message.
    files: HashMap<String, (PathBuf, String)>,
    /// Files the page uploaded, waiting for the message that names them.
    uploads: HashMap<String, Attachment>,
    typing: bool,
}

pub struct Web {
    inbound: mpsc::Sender<Inbound>,
    state: Mutex<State>,
    events: broadcast::Sender<Arc<str>>,
    next_id: AtomicU64,
    inbox_dir: PathBuf,
    devices_file: PathBuf,
    tls: Arc<tls::Tls>,
    modes: Modes,
    failures: Mutex<VecDeque<Instant>>,
    history_file: Option<PathBuf>,
    /// Set by every change, cleared by the write that saves it.
    dirty: AtomicBool,
    changed: tokio::sync::Notify,
    push: Option<Arc<push::Push>>,
    /// Open pages someone is looking at. A notification is only sent when
    /// this is zero: whoever is reading the page already sees the reply.
    visible: AtomicUsize,
    /// The newest message a notification was sent about.
    pushed: AtomicU64,
}

fn thread() -> ThreadKey {
    ThreadKey {
        channel: NAME,
        chat_id: CHAT.to_string(),
        topic_id: None,
        task_id: None,
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl Web {
    pub fn new(config: &Config) -> (Arc<Self>, mpsc::Receiver<Inbound>) {
        let (tx, rx) = mpsc::channel(64);
        let (events, _) = broadcast::channel(256);
        let saved = config
            .history_file
            .as_deref()
            .map(load_history)
            .unwrap_or_default();
        let next_id = saved.msgs.iter().map(|m| m.id).max().unwrap_or(0) + 1;
        let state = State {
            msgs: saved.msgs.into(),
            files: saved.files,
            ..State::default()
        };
        let web = Arc::new(Self {
            inbound: tx,
            state: Mutex::new(state),
            events,
            next_id: AtomicU64::new(next_id),
            inbox_dir: config.inbox_dir.clone(),
            devices_file: config.devices_file.clone(),
            tls: config.tls.clone(),
            modes: config.modes,
            failures: Mutex::new(VecDeque::new()),
            history_file: config.history_file.clone(),
            dirty: AtomicBool::new(false),
            changed: tokio::sync::Notify::new(),
            push: config.push.clone(),
            visible: AtomicUsize::new(0),
            pushed: AtomicU64::new(next_id.saturating_sub(1)),
        });
        (web, rx)
    }

    /// Write the history whenever it changes, at most once per
    /// [`SAVE_EVERY`]. Off the core's task, and off the runtime's threads.
    fn keep_history(self: Arc<Self>) {
        let Some(path) = self.history_file.clone() else {
            return;
        };
        tokio::spawn(async move {
            loop {
                self.changed.notified().await;
                tokio::time::sleep(SAVE_EVERY).await;
                if !self.dirty.swap(false, Ordering::AcqRel) {
                    continue;
                }
                let text = self.history_text();
                let path = path.clone();
                let written = tokio::task::spawn_blocking(move || {
                    crate::mcp_keys::write_private(&path, &text)
                })
                .await;
                if let Ok(Err(e)) = written {
                    tracing::warn!("web: saving the chat: {e:#}");
                }
            }
        });
    }

    fn history_text(&self) -> String {
        let state = self.state.lock().unwrap();
        let saved = Saved {
            msgs: state.msgs.iter().cloned().collect(),
            files: state.files.clone(),
        };
        serde_json::to_string(&saved).unwrap_or_default()
    }

    fn changed(&self) {
        self.dirty.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    /// Bind and serve in the background, retrying until the addresses exist
    /// (Tailscale may come up after this service at boot). Returns at once.
    /// When `lan` is off, `local` and `tailnet` bind independently so a
    /// delayed Tailscale start never holds up localhost.
    pub fn serve(self: Arc<Self>, port: u16) {
        self.clone().keep_history();
        if self.modes.lan {
            self.spawn_bind_loop(port, "lan", bind_wildcard);
            return;
        }
        if self.modes.local {
            self.clone().spawn_bind_loop(port, "local", bind_loopback);
        }
        if self.modes.tailnet {
            self.spawn_bind_loop(port, "tailnet", super::mcp::bind);
        }
    }

    fn spawn_bind_loop<F, Fut>(self: Arc<Self>, port: u16, label: &'static str, bind: F)
    where
        F: Fn(u16) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<tokio::net::TcpListener>>> + Send,
    {
        tokio::spawn(async move {
            let mut warned = false;
            loop {
                match bind(port).await {
                    Ok(listeners) => {
                        for listener in listeners {
                            tracing::info!(
                                "web ({label}) listening on https://{}",
                                listener
                                    .local_addr()
                                    .map(|a| a.to_string())
                                    .unwrap_or_default()
                            );
                            tokio::spawn(self.clone().accept(listener));
                        }
                        return;
                    }
                    Err(e) => {
                        if !warned {
                            tracing::warn!("web ({label}) not serving yet, retrying: {e:#}");
                            warned = true;
                        }
                        tokio::time::sleep(Duration::from_secs(15)).await;
                    }
                }
            }
        });
    }

    fn peer_allowed(&self, ip: IpAddr) -> bool {
        let ip = tls::canonical(ip);
        (self.modes.tailnet && super::mcp::in_tailnet(ip))
            || (self.modes.lan && is_lan(ip))
            || (self.modes.local && ip.is_loopback())
    }

    /// A page on the loopback of a `local` mode machine is the machine
    /// itself: pairing it would be theatre, since anything that can reach
    /// it can already read the config and the store. The Origin check in
    /// [`Web::handle`] is what keeps a page elsewhere from riding along.
    fn pairing_free(&self, peer: IpAddr) -> bool {
        self.modes.local && tls::canonical(peer).is_loopback()
    }

    async fn accept(self: Arc<Self>, listener: tokio::net::TcpListener) {
        let listener = match super::listen::Listener::new(listener) {
            Ok(listener) => listener,
            Err(e) => {
                tracing::warn!("web: cannot accept on this listener: {e}");
                return;
            }
        };
        loop {
            let (stream, peer) = match listener.accept().await {
                Ok(pair) => pair,
                Err(e) => {
                    tracing::warn!("web accept: {e}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
            };
            if !self.peer_allowed(peer.ip()) {
                tracing::warn!(
                    %peer,
                    "web: refused a connection from outside {}",
                    self.modes.label()
                );
                continue;
            }
            let this = self.clone();
            tokio::spawn(async move {
                let local = match stream.local_addr() {
                    Ok(addr) => addr.ip(),
                    Err(_) => return,
                };
                let config = match this.tls.config_for(local) {
                    Ok(config) => config,
                    Err(e) => {
                        tracing::warn!("web: no certificate for {local}: {e:#}");
                        return;
                    }
                };
                let acceptor = tokio_rustls::TlsAcceptor::from(config);
                let tls =
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                        Ok(Ok(tls)) => tls,
                        // Expected once per phone before the CA is installed: the
                        // browser hangs up on a certificate it does not trust yet.
                        Ok(Err(e)) => {
                            tracing::debug!(%peer, "web: TLS handshake: {e}");
                            return;
                        }
                        Err(_) => return,
                    };
                let service = hyper::service::service_fn(move |request| {
                    let this = this.clone();
                    async move { Ok::<_, std::convert::Infallible>(this.handle(request, peer).await) }
                });
                let io = hyper_util::rt::TokioIo::new(tls);
                if let Err(e) = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .with_upgrades()
                    .await
                {
                    tracing::debug!(%peer, "web connection: {e}");
                }
            });
        }
    }

    async fn handle(
        self: Arc<Self>,
        request: Request<Incoming>,
        peer: SocketAddr,
    ) -> Response<Full<Bytes>> {
        let path = request.uri().path().to_string();
        let method = request.method().clone();

        // A cross-site page has no business here. Browsers send Origin on
        // every POST and WebSocket; it must be this very host.
        if method != Method::GET || path == "/ws" {
            if let Some(origin) = request.headers().get(hyper::header::ORIGIN) {
                let host = request
                    .headers()
                    .get(hyper::header::HOST)
                    .and_then(|h| h.to_str().ok())
                    .unwrap_or_default();
                if origin.to_str().ok() != Some(&format!("https://{host}")) {
                    return plain(StatusCode::FORBIDDEN, "cross-origin requests are refused");
                }
            }
        }

        match (method, path.as_str()) {
            (Method::GET, "/ws") => self.upgrade(request, peer),
            (Method::GET, "/ca.crt") => {
                let mut response = bytes_response(
                    StatusCode::OK,
                    "application/x-x509-ca-cert",
                    Bytes::copy_from_slice(self.tls.ca_der()),
                );
                response.headers_mut().insert(
                    hyper::header::CONTENT_DISPOSITION,
                    "attachment; filename=\"omatether-ca.crt\"".parse().unwrap(),
                );
                response
            }
            (Method::POST, "/api/pair") => self.pair(request, peer).await,
            (Method::GET, "/api/push/key") => match &self.push {
                Some(push) => json_response(StatusCode::OK, &json!({ "key": push.public_key() })),
                None => plain(StatusCode::NOT_FOUND, "notifications are not set up here"),
            },
            (Method::POST, "/api/push/subscribe" | "/api/push/unsubscribe") => {
                match self.authenticate(request.headers(), peer.ip()) {
                    Ok(device) => self.subscription(request, &device, &path).await,
                    Err(e) => plain(StatusCode::UNAUTHORIZED, &format!("{e:#}")),
                }
            }
            (Method::POST, "/api/upload") => {
                match self.authenticate(request.headers(), peer.ip()) {
                    Ok(device) => self.upload(request, &device).await,
                    Err(e) => plain(StatusCode::UNAUTHORIZED, &format!("{e:#}")),
                }
            }
            (Method::GET, p) if p.starts_with("/api/file/") => {
                match self.authenticate(request.headers(), peer.ip()) {
                    Ok(_) => self.file(&p["/api/file/".len()..]).await,
                    Err(e) => plain(StatusCode::UNAUTHORIZED, &format!("{e:#}")),
                }
            }
            (Method::GET, p) => match page::asset(p) {
                Some((mime, body)) => {
                    let mut response =
                        bytes_response(StatusCode::OK, mime, Bytes::from_static(body));
                    let headers = response.headers_mut();
                    headers.insert(hyper::header::CACHE_CONTROL, "no-cache".parse().unwrap());
                    headers.insert(
                        hyper::header::CONTENT_SECURITY_POLICY,
                        page::CSP.parse().unwrap(),
                    );
                    response
                }
                None => plain(StatusCode::NOT_FOUND, "not found"),
            },
            _ => plain(StatusCode::METHOD_NOT_ALLOWED, "not allowed"),
        }
    }

    /// The device a request's `Authorization: Bearer <key>` belongs to. A
    /// loopback page on a `local` mode machine needs no key at all; a key
    /// that *is* presented is checked either way, so revoking cuts it off.
    fn authenticate(&self, headers: &hyper::HeaderMap, peer: IpAddr) -> Result<String> {
        let presented = headers
            .get(hyper::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::trim)
            .filter(|k| !k.is_empty());
        match presented {
            Some(key) => self.device_for(key),
            None if self.pairing_free(peer) => Ok(LOCAL_DEVICE.to_string()),
            None => bail!("this device is not paired"),
        }
    }

    fn device_for(&self, key: &str) -> Result<String> {
        let keys = crate::mcp_keys::load(&self.devices_file)?;
        if keys.is_empty() {
            bail!("no devices are paired; run `omatether web pair <name>` on the computer");
        }
        crate::mcp_keys::verify(&keys, key)
            .context("this device's key is not valid (revoked?) — pair it again")
    }

    /// Trade a pairing code for a device key, once.
    async fn pair(&self, request: Request<Incoming>, peer: SocketAddr) -> Response<Full<Bytes>> {
        {
            let mut failures = self.failures.lock().unwrap();
            while failures
                .front()
                .is_some_and(|at| at.elapsed() > PAIR_WINDOW)
            {
                failures.pop_front();
            }
            if failures.len() >= PAIR_FAILURES {
                return plain(
                    StatusCode::TOO_MANY_REQUESTS,
                    "too many wrong codes; wait ten minutes",
                );
            }
        }
        let body = match Limited::new(request.into_body(), 4096).collect().await {
            Ok(body) => body.to_bytes(),
            Err(_) => return plain(StatusCode::PAYLOAD_TOO_LARGE, "too large"),
        };
        let code = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|v| v.get("code").and_then(Value::as_str).map(normalize_code))
            .unwrap_or_default();
        let wanted = crate::mcp_keys::digest_hex(&code);
        let claimed = if code.is_empty() {
            Ok(None)
        } else {
            crate::mcp_keys::claim_matching(&self.devices_file, |o| o.node == wanted)
        };
        match claimed {
            Ok(Some((name, key))) => {
                tracing::info!(%peer, device = %name, "web: device paired");
                let mut response =
                    json_response(StatusCode::OK, &json!({ "key": key, "device": name }));
                response
                    .headers_mut()
                    .insert(hyper::header::CACHE_CONTROL, "no-store".parse().unwrap());
                response
            }
            Ok(None) => {
                self.failures.lock().unwrap().push_back(Instant::now());
                tracing::warn!(%peer, "web: pairing with a code nobody offered");
                plain(
                    StatusCode::NOT_FOUND,
                    "that code is not valid or has expired; run `omatether web pair <name>` again",
                )
            }
            Err(e) => {
                tracing::error!("web: pairing: {e:#}");
                plain(StatusCode::INTERNAL_SERVER_ERROR, "could not pair")
            }
        }
    }

    /// One file from the page, saved to the inbox and held for the message
    /// that names it. The page checks the size first; this is the backstop.
    async fn upload(&self, request: Request<Incoming>, device: &str) -> Response<Full<Bytes>> {
        let name = request
            .headers()
            .get("x-file-name")
            .and_then(|v| v.to_str().ok())
            .map(percent_decode)
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| "file".to_string());
        let mime = request
            .headers()
            .get(hyper::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .filter(|m| !m.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| super::mcp::mime_for(&name).to_string());
        let body = match Limited::new(request.into_body(), inbox::MAX_BYTES as usize)
            .collect()
            .await
        {
            Ok(body) => body.to_bytes(),
            Err(_) => {
                return plain(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    &format!("over the {} limit", inbox::human(inbox::MAX_BYTES)),
                )
            }
        };
        let saved = inbox::save(&self.inbox_dir, &thread(), &name, &body)
            .map_err(|e| format!("it could not be saved: {e}"));
        inbox::prune(&self.inbox_dir);
        let id = uuid::Uuid::new_v4().simple().to_string();
        tracing::info!(%device, %name, size = body.len(), "web: file received");
        self.state.lock().unwrap().uploads.insert(
            id.clone(),
            Attachment {
                name,
                mime,
                size: body.len() as u64,
                saved,
            },
        );
        json_response(StatusCode::OK, &json!({ "id": id }))
    }

    /// A page turning notifications on or off for itself.
    async fn subscription(
        &self,
        request: Request<Incoming>,
        device: &str,
        path: &str,
    ) -> Response<Full<Bytes>> {
        let Some(push) = &self.push else {
            return plain(StatusCode::NOT_FOUND, "notifications are not set up here");
        };
        let body = match Limited::new(request.into_body(), 8192).collect().await {
            Ok(body) => body.to_bytes(),
            Err(_) => return plain(StatusCode::PAYLOAD_TOO_LARGE, "too large"),
        };
        let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let field = |pointer: &str| {
            value
                .pointer(pointer)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let result = if path.ends_with("/unsubscribe") {
            push.unsubscribe(&field("/endpoint"))
        } else {
            push.subscribe(push::Subscription {
                device: device.to_string(),
                endpoint: field("/endpoint"),
                p256dh: field("/keys/p256dh"),
                auth: field("/keys/auth"),
            })
        };
        match result {
            Ok(()) => {
                tracing::info!(%device, "web: notifications {}", if path.ends_with("/unsubscribe") { "off" } else { "on" });
                json_response(StatusCode::OK, &json!({ "ok": true }))
            }
            Err(e) => plain(StatusCode::BAD_REQUEST, &format!("{e:#}")),
        }
    }

    /// Tell the phone what the chat ended on, if nobody is looking at it.
    fn notify(&self) {
        let Some(push) = self.push.clone() else {
            return;
        };
        if self.visible.load(Ordering::Acquire) > 0 {
            return;
        }
        let (id, title, body) = {
            let state = self.state.lock().unwrap();
            let Some(last) = state.msgs.back() else {
                return;
            };
            let (title, body) = match &last.body {
                // Nothing came back yet; a notification would only echo.
                Body::Mine { .. } => return,
                Body::Question {
                    text, answer: None, ..
                } => (
                    "Waiting for your approval",
                    text.lines().take(3).collect::<Vec<_>>().join(" "),
                ),
                Body::Question { .. } => return,
                Body::Text { html } | Body::Choices { html, .. } => {
                    ("omatether", push::plain_text(html))
                }
                Body::File { name, caption, .. } => (
                    "omatether sent a file",
                    if caption.is_empty() {
                        name.clone()
                    } else {
                        format!("{name}: {caption}")
                    },
                ),
            };
            (last.id, title, body)
        };
        if self.pushed.fetch_max(id, Ordering::AcqRel) >= id {
            return;
        }
        let payload = push::payload(title, &body);
        let devices = self.devices_file.clone();
        tokio::spawn(async move {
            let paired: Vec<String> = crate::mcp_keys::load(&devices)
                .map(|keys| keys.into_iter().map(|k| k.name).collect())
                .unwrap_or_default();
            for sub in push.subscriptions() {
                // An unpaired device stops hearing from this machine too.
                if !paired.contains(&sub.device) {
                    let _ = push.unsubscribe(&sub.endpoint);
                    continue;
                }
                match push.send(&sub, &payload).await {
                    Ok(push::Sent::Ok) => {
                        tracing::info!(device = %sub.device, "web: notification sent")
                    }
                    Ok(push::Sent::Gone) => {
                        tracing::info!(device = %sub.device, "web: subscription expired; dropped");
                        let _ = push.unsubscribe(&sub.endpoint);
                    }
                    Err(e) => tracing::warn!(device = %sub.device, "web: notification: {e:#}"),
                }
            }
        });
    }

    async fn file(&self, id: &str) -> Response<Full<Bytes>> {
        let Some((path, mime)) = self.state.lock().unwrap().files.get(id).cloned() else {
            return plain(StatusCode::NOT_FOUND, "no such file");
        };
        match tokio::fs::read(&path).await {
            Ok(bytes) => {
                let mut response = bytes_response(StatusCode::OK, &mime, Bytes::from(bytes));
                response.headers_mut().insert(
                    hyper::header::CACHE_CONTROL,
                    "private, max-age=86400".parse().unwrap(),
                );
                response
            }
            Err(e) => plain(StatusCode::GONE, &format!("the file is gone: {e}")),
        }
    }

    fn upgrade(
        self: Arc<Self>,
        mut request: Request<Incoming>,
        peer: SocketAddr,
    ) -> Response<Full<Bytes>> {
        let upgrade = request
            .headers()
            .get(hyper::header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
        let Some(key) = request.headers().get("sec-websocket-key").cloned() else {
            return plain(StatusCode::BAD_REQUEST, "a WebSocket upgrade is expected");
        };
        if !upgrade {
            return plain(StatusCode::BAD_REQUEST, "a WebSocket upgrade is expected");
        }
        let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes());
        let upgrading = hyper::upgrade::on(&mut request);
        tokio::spawn(async move {
            match upgrading.await {
                Ok(upgraded) => {
                    let config = WebSocketConfig::default()
                        .max_message_size(Some(1 << 20))
                        .max_frame_size(Some(1 << 20));
                    let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
                        hyper_util::rt::TokioIo::new(upgraded),
                        Role::Server,
                        Some(config),
                    )
                    .await;
                    self.session(ws, peer).await;
                }
                Err(e) => tracing::debug!(%peer, "web: upgrade: {e}"),
            }
        });
        let mut response = Response::new(Full::new(Bytes::new()));
        *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
        let headers = response.headers_mut();
        headers.insert(hyper::header::UPGRADE, "websocket".parse().unwrap());
        headers.insert(hyper::header::CONNECTION, "Upgrade".parse().unwrap());
        headers.insert("sec-websocket-accept", accept.parse().unwrap());
        response
    }

    /// One page's socket: a key first, then the history, then live events
    /// out and the person's messages in.
    async fn session<S>(&self, ws: tokio_tungstenite::WebSocketStream<S>, peer: SocketAddr)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let (mut tx, mut rx) = ws.split();
        let auth = match tokio::time::timeout(AUTH_TIMEOUT, rx.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => serde_json::from_str::<Value>(text.as_str())
                .ok()
                .filter(|v| v.get("t").and_then(Value::as_str) == Some("auth"))
                .map(|v| {
                    v.get("key")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|k| !k.is_empty())
                        .map(str::to_string)
                }),
            _ => None,
        };
        let Some(key) = auth else {
            let _ = tx.close().await;
            return;
        };
        // A key that is presented is always checked, so revoking cuts a
        // local page off too; only a *missing* key leans on `local` mode.
        let pair_free = key.is_none() && self.pairing_free(peer.ip());
        let device = match key.as_deref() {
            Some(k) => match self.device_for(k) {
                Ok(device) => device,
                Err(e) => {
                    tracing::warn!(%peer, "web: socket refused: {e:#}");
                    let frame = json!({ "t": "denied", "text": format!("{e:#}") }).to_string();
                    let _ = tx.send(Message::Text(frame.into())).await;
                    let _ = tx.close().await;
                    return;
                }
            },
            None if pair_free => LOCAL_DEVICE.to_string(),
            // Nothing presented and nothing to lean on: say so rather than
            // hang up in silence, so the page can show the pairing form.
            None => {
                let frame = json!({
                    "t": "denied",
                    "text": "this device is not paired; run `omatether web pair <name>` \
                             on the computer"
                })
                .to_string();
                let _ = tx.send(Message::Text(frame.into())).await;
                let _ = tx.close().await;
                return;
            }
        };
        let key = key.unwrap_or_default();
        tracing::info!(%peer, %device, "web: connected");

        // Subscribed before the snapshot is taken, so nothing lands between.
        let mut events = self.events.subscribe();
        if tx
            .send(Message::Text(self.hello(&device).into()))
            .await
            .is_err()
        {
            return;
        }
        let mut ping = tokio::time::interval(PING_EVERY);
        ping.tick().await;
        let mut visible = false;

        loop {
            tokio::select! {
                event = events.recv() => {
                    let frame = match event {
                        Ok(frame) => frame.to_string(),
                        // Too far behind to patch up: start it over.
                        Err(broadcast::error::RecvError::Lagged(_)) => self.hello(&device),
                        Err(broadcast::error::RecvError::Closed) => break,
                    };
                    if tx.send(Message::Text(frame.into())).await.is_err() {
                        break;
                    }
                }
                incoming = rx.next() => match incoming {
                    Some(Ok(Message::Text(text))) => {
                        // Re-checked per message, so a revoked device stops at
                        // once. A pairing-free local page has no key to check.
                        if !pair_free {
                            if let Err(e) = self.device_for(&key) {
                                let frame = json!({ "t": "denied", "text": format!("{e:#}") }).to_string();
                                let _ = tx.send(Message::Text(frame.into())).await;
                                break;
                            }
                        }
                        // Whether this page is in front of someone, so a
                        // notification is not sent to a phone already showing it.
                        if let Some(on) = serde_json::from_str::<Value>(text.as_str())
                            .ok()
                            .filter(|v| v.get("t").and_then(Value::as_str) == Some("seen"))
                            .map(|v| v.get("visible").and_then(Value::as_bool).unwrap_or(false))
                        {
                            if on != visible {
                                visible = on;
                                if on {
                                    self.visible.fetch_add(1, Ordering::AcqRel);
                                } else {
                                    self.visible.fetch_sub(1, Ordering::AcqRel);
                                }
                            }
                            continue;
                        }
                        if let Err(e) = self.on_frame(&device, text.as_str()).await {
                            let frame = json!({ "t": "error", "text": format!("{e:#}") }).to_string();
                            if tx.send(Message::Text(frame.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                },
                _ = ping.tick() => {
                    let revoked = !pair_free && self.device_for(&key).is_err();
                    if revoked || tx.send(Message::Ping(Bytes::new())).await.is_err() {
                        break;
                    }
                }
            }
        }
        if visible {
            self.visible.fetch_sub(1, Ordering::AcqRel);
        }
        let _ = tx.close().await;
        tracing::info!(%peer, %device, "web: disconnected");
    }

    fn hello(&self, device: &str) -> String {
        let state = self.state.lock().unwrap();
        json!({
            "t": "hello",
            "device": device,
            "msgs": state.msgs,
            "typing": state.typing,
            "fingerprint": self.tls.fingerprint(),
            "commands": super::COMMANDS
                .iter()
                .map(|(name, about, arg)| json!({ "name": name, "about": about, "arg": arg }))
                .collect::<Vec<_>>(),
        })
        .to_string()
    }

    /// Something the page sent.
    async fn on_frame(&self, device: &str, text: &str) -> Result<()> {
        let frame: Value = serde_json::from_str(text).context("not JSON")?;
        let kind = match frame.get("t").and_then(Value::as_str) {
            Some("say") => {
                let text = frame
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let ids: Vec<String> = frame
                    .get("files")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                let files: Vec<Attachment> = {
                    let mut state = self.state.lock().unwrap();
                    ids.iter()
                        .filter_map(|id| state.uploads.remove(id))
                        .collect()
                };
                if text.trim().is_empty() && files.is_empty() {
                    return Ok(());
                }
                self.push(Body::Mine {
                    text: text.clone(),
                    files: files.iter().map(|f| f.name.clone()).collect(),
                    device: device.to_string(),
                });
                InboundKind::Text { text, files }
            }
            Some("decide") => InboundKind::Decision {
                allow: frame.get("allow").and_then(Value::as_bool).unwrap_or(false),
                ack: frame
                    .get("m")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    .to_string(),
                question: frame
                    .get("q")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
            },
            Some("pick") => {
                let token = frame
                    .get("token")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let pick = match token {
                    "new" => TaskPick::New,
                    t => {
                        if let Some(rest) = t.strip_prefix("use:") {
                            TaskPick::Use((!rest.is_empty()).then(|| rest.to_string()))
                        } else if let Some(rest) =
                            t.strip_prefix("queue:").filter(|s| !s.is_empty())
                        {
                            TaskPick::BusyQueue(rest.to_string())
                        } else if let Some(rest) =
                            t.strip_prefix("sendnow:").filter(|s| !s.is_empty())
                        {
                            TaskPick::BusySendNow(rest.to_string())
                        } else if let Some(rest) =
                            t.strip_prefix("subtask:").filter(|s| !s.is_empty())
                        {
                            TaskPick::BusyNew(rest.to_string())
                        } else {
                            bail!("unknown choice")
                        }
                    }
                };
                InboundKind::Pick {
                    pick,
                    ack: frame
                        .get("m")
                        .and_then(Value::as_u64)
                        .unwrap_or(0)
                        .to_string(),
                }
            }
            _ => bail!("unknown message"),
        };
        self.inbound
            .send(Inbound {
                thread: thread(),
                user_id: device.to_string(),
                kind,
                message_id: None,
                replying_to: None,
            })
            .await
            .map_err(|_| anyhow::anyhow!("omatether is shutting down"))
    }

    fn push(&self, body: Body) -> MessageId {
        let msg = Msg {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            at: now_ms(),
            body,
        };
        let id = msg.id.to_string();
        let frame = json!({ "t": "msg", "m": msg }).to_string();
        {
            let mut state = self.state.lock().unwrap();
            state.msgs.push_back(msg);
            while state.msgs.len() > HISTORY {
                if let Some(old) = state.msgs.pop_front() {
                    if let Body::File { file, .. } = old.body {
                        state.files.remove(&file);
                    }
                }
            }
        }
        self.changed();
        let _ = self.events.send(frame.into());
        id
    }

    /// Change a message in place and tell every page.
    fn update(&self, id: &str, change: impl FnOnce(&mut Body)) {
        let Ok(id) = id.parse::<u64>() else { return };
        let frame = {
            let mut state = self.state.lock().unwrap();
            let Some(msg) = state.msgs.iter_mut().find(|m| m.id == id) else {
                return;
            };
            change(&mut msg.body);
            json!({ "t": "edit", "m": msg }).to_string()
        };
        self.changed();
        let _ = self.events.send(frame.into());
    }

    /// Delete a message from history and tell every page to drop it.
    fn remove(&self, id: &str) -> bool {
        let Ok(id) = id.parse::<u64>() else {
            return false;
        };
        let removed = {
            let mut state = self.state.lock().unwrap();
            let before = state.msgs.len();
            state.msgs.retain(|m| m.id != id);
            state.msgs.len() != before
        };
        if removed {
            self.changed();
            let _ = self
                .events
                .send(json!({ "t": "del", "id": id }).to_string().into());
        }
        removed
    }

    #[cfg(test)]
    fn snapshot(&self) -> Vec<Msg> {
        self.state.lock().unwrap().msgs.iter().cloned().collect()
    }
}

#[async_trait]
impl Channel for Web {
    fn name(&self) -> &'static str {
        NAME
    }

    fn can_edit(&self) -> bool {
        true
    }

    fn can_send_files(&self) -> bool {
        true
    }

    fn offers_choices(&self) -> bool {
        true
    }

    async fn send(&self, _thread: &ThreadKey, text: &str) -> Result<MessageId> {
        Ok(self.push(Body::Text {
            html: super::markup::to_html(text),
        }))
    }

    async fn edit(&self, _thread: &ThreadKey, id: &MessageId, text: &str) -> Result<()> {
        let html = super::markup::to_html(text);
        self.update(id, |body| {
            if let Body::Text { html: old } | Body::Choices { html: old, .. } = body {
                *old = html;
            }
        });
        Ok(())
    }

    async fn offer(
        &self,
        _thread: &ThreadKey,
        text: &str,
        choices: &[(String, String)],
    ) -> Result<MessageId> {
        Ok(self.push(Body::Choices {
            html: super::markup::to_html(text),
            choices: choices
                .iter()
                .map(|(label, token)| Choice {
                    label: label.clone(),
                    token: token.clone(),
                })
                .collect(),
        }))
    }

    async fn ask_permission(
        &self,
        _thread: &ThreadKey,
        text: &str,
        question: &str,
    ) -> Result<MessageId> {
        Ok(self.push(Body::Question {
            text: text.to_string(),
            question: question.to_string(),
            answer: None,
        }))
    }

    async fn ack_decision(&self, token: &str, note: &str) -> Result<()> {
        let delete = token.parse::<u64>().ok().is_some_and(|id| {
            self.state.lock().unwrap().msgs.iter().any(|m| {
                m.id == id
                    && matches!(&m.body, Body::Choices { choices, .. } if is_one_shot_choices(choices))
            })
        });
        if delete {
            self.remove(token);
            return Ok(());
        }
        let note = if note.trim().is_empty() {
            "Answered".to_string()
        } else {
            note.to_string()
        };
        self.update(token, |body| {
            if let Body::Question { answer, .. } = body {
                *answer = Some(note);
            }
        });
        Ok(())
    }

    async fn send_file(
        &self,
        _thread: &ThreadKey,
        path: &Path,
        caption: &str,
    ) -> Result<MessageId> {
        let size = tokio::fs::metadata(path)
            .await
            .with_context(|| format!("{} is gone", path.display()))?
            .len();
        if size > MAX_FILE_OUT {
            bail!(
                "{} is over the {} the page is sent",
                inbox::human(size),
                inbox::human(MAX_FILE_OUT)
            );
        }
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "file".to_string());
        let mime = super::mcp::mime_for(&name).to_string();
        let file = uuid::Uuid::new_v4().simple().to_string();
        self.state
            .lock()
            .unwrap()
            .files
            .insert(file.clone(), (path.to_path_buf(), mime.clone()));
        Ok(self.push(Body::File {
            file,
            name,
            mime,
            size,
            caption: caption.to_string(),
        }))
    }

    async fn idle(&self, _thread: &ThreadKey) {
        self.notify();
    }

    async fn typing(&self, _thread: &ThreadKey, on: bool) -> Result<()> {
        self.state.lock().unwrap().typing = on;
        let _ = self
            .events
            .send(json!({ "t": "typing", "on": on }).to_string().into());
        Ok(())
    }
}

/// The chat as it was when omatether last wrote it. A missing or unreadable
/// file is an empty chat: losing the scrollback must never stop the channel.
fn load_history(path: &Path) -> Saved {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Saved::default(),
        Err(e) => {
            tracing::warn!("web: reading {}: {e}", path.display());
            return Saved::default();
        }
    };
    let mut saved: Saved = match serde_json::from_str(&text) {
        Ok(saved) => saved,
        Err(e) => {
            tracing::warn!(
                "web: {} is not a chat history ({e}); starting empty",
                path.display()
            );
            return Saved::default();
        }
    };
    let skip = saved.msgs.len().saturating_sub(HISTORY);
    saved.msgs.drain(..skip);
    saved.msgs.retain(
        |msg| !matches!(&msg.body, Body::Choices { choices, .. } if is_one_shot_choices(choices)),
    );
    for msg in &mut saved.msgs {
        if let Body::Question {
            answer: answer @ None,
            ..
        } = &mut msg.body
        {
            *answer = Some(EXPIRED.to_string());
        }
    }
    saved
}

fn is_one_shot_choices(choices: &[Choice]) -> bool {
    choices.iter().any(|c| {
        c.token.starts_with("queue:")
            || c.token.starts_with("sendnow:")
            || c.token.starts_with("subtask:")
    })
}

/// A private or link-local LAN address — excluding loopback (which belongs
/// to `local` mode) and Tailscale's ULA range (which belongs to `tailnet`).
fn is_lan(ip: IpAddr) -> bool {
    let ip = tls::canonical(ip);
    if super::mcp::in_tailnet(ip) {
        return false;
    }
    match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            let first = v6.segments()[0];
            (first & 0xfe00) == 0xfc00 || (first & 0xffc0) == 0xfe80
        }
    }
}

/// Bind the wildcard for `lan` mode — and then [`Web::peer_allowed`] turns
/// away anything outside the enabled modes. Binding the wildcard rather than
/// today's LAN address is what survives a DHCP lease changing under a running
/// service.
async fn bind_wildcard(port: u16) -> Result<Vec<tokio::net::TcpListener>> {
    // `[::]` is dual-stack on Linux and macOS; a host with IPv6 off refuses
    // it, and then IPv4 alone is what there is.
    match tokio::net::TcpListener::bind(SocketAddr::from(([0u16; 8], port))).await {
        Ok(listener) => Ok(vec![listener]),
        Err(_) => Ok(vec![tokio::net::TcpListener::bind(SocketAddr::from((
            [0, 0, 0, 0],
            port,
        )))
        .await
        .with_context(|| format!("binding port {port}"))?]),
    }
}

/// Listeners on this machine's own loopback, for the `local` mode. Both
/// families are tried: a host with IPv6 off refuses `[::1]` and still has
/// `127.0.0.1`, and the reverse is rare but not the failure worth stopping
/// for. An address that will not bind is skipped, not fatal — the mode is
/// up as long as one family answered.
pub(super) async fn bind_loopback(port: u16) -> Result<Vec<tokio::net::TcpListener>> {
    let mut listeners = Vec::new();
    let mut last_error = None;
    for ip in [
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
    ] {
        let addr = SocketAddr::new(ip, port);
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => listeners.push(listener),
            Err(e) => {
                tracing::debug!("not listening on {addr}: {e}");
                last_error = Some(e);
            }
        }
    }
    if listeners.is_empty() {
        match last_error {
            Some(e) => bail!("binding loopback port {port}: {e}"),
            None => bail!("no loopback address to bind on port {port}"),
        }
    }
    Ok(listeners)
}

// ---- pairing codes ------------------------------------------------------------

/// Crockford's base32: no I, L, O or U, so a code read off a screen and typed
/// on a phone has nothing to confuse.
const CODE_ALPHABET: &[u8] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// A new pairing code, `XXXXX-XXXXX`: 50 bits, single use, minutes to live.
pub fn new_code() -> Result<String> {
    let mut bytes = [0u8; 10];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes)
        .map_err(|_| anyhow::anyhow!("the system random number generator failed"))?;
    let chars: String = bytes
        .iter()
        .map(|b| CODE_ALPHABET[(*b & 31) as usize] as char)
        .collect();
    Ok(format!("{}-{}", &chars[..5], &chars[5..]))
}

/// A code as typed, in the one spelling it is stored under: upper case, no
/// separators, and the letters people read as digits read as those digits.
pub fn normalize_code(code: &str) -> String {
    code.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| match c.to_ascii_uppercase() {
            'O' => '0',
            'I' | 'L' => '1',
            c => c,
        })
        .collect()
}

/// Open a pairing offer for a device called `name`; returns the code.
pub fn offer_pairing(devices: &Path, name: &str, minutes: u64) -> Result<String> {
    let code = new_code()?;
    crate::mcp_keys::offer(
        devices,
        name,
        &crate::mcp_keys::digest_hex(&normalize_code(&code)),
        minutes,
    )?;
    Ok(code)
}

// ---- http helpers ---------------------------------------------------------------

fn bytes_response(status: StatusCode, mime: &str, body: Bytes) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    if let Ok(mime) = mime.parse() {
        headers.insert(hyper::header::CONTENT_TYPE, mime);
    }
    headers.insert("x-content-type-options", "nosniff".parse().unwrap());
    headers.insert("referrer-policy", "no-referrer".parse().unwrap());
    headers.insert("x-frame-options", "DENY".parse().unwrap());
    headers.insert(
        hyper::header::STRICT_TRANSPORT_SECURITY,
        "max-age=31536000".parse().unwrap(),
    );
    response
}

fn plain(status: StatusCode, text: &str) -> Response<Full<Bytes>> {
    bytes_response(
        status,
        "text/plain; charset=utf-8",
        Bytes::from(format!("{text}\n")),
    )
}

fn json_response(status: StatusCode, value: &Value) -> Response<Full<Bytes>> {
    bytes_response(status, "application/json", Bytes::from(value.to_string()))
}

/// `encodeURIComponent`, undone. Bytes that do not decode are kept as typed.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn web() -> (Arc<Web>, mpsc::Receiver<Inbound>, PathBuf) {
        web_in(Modes {
            tailnet: true,
            lan: true,
            local: true,
        })
    }

    fn web_in(modes: Modes) -> (Arc<Web>, mpsc::Receiver<Inbound>, PathBuf) {
        let dir = std::env::temp_dir().join(format!("omt-web-{}", uuid::Uuid::new_v4()));
        let tls = Arc::new(tls::Tls::load_or_create(&dir.join("tls"), Vec::new()).unwrap());
        let (web, rx) = Web::new(&Config {
            port: 0,
            modes,
            inbox_dir: dir.join("in"),
            devices_file: dir.join("web-devices"),
            tls,
            history_file: None,
            push: None,
        });
        (web, rx, dir)
    }

    #[test]
    fn codes_survive_how_people_type_them() {
        let code = new_code().unwrap();
        assert_eq!(code.len(), 11);
        assert_eq!(normalize_code(&code.to_lowercase()), normalize_code(&code));
        assert_eq!(normalize_code(" ab0o1-ilxyz "), "AB00111XYZ");
    }

    #[test]
    fn a_pairing_code_is_good_once_and_only_its_hash_is_kept() {
        let (web, _rx, dir) = web();
        let code = offer_pairing(&web.devices_file, "phone", 15).unwrap();
        let offers =
            std::fs::read_to_string(crate::mcp_keys::offers_path(&web.devices_file)).unwrap();
        assert!(
            !offers.contains(&normalize_code(&code)),
            "the code itself is not stored"
        );

        let wanted = crate::mcp_keys::digest_hex(&normalize_code(&code.to_lowercase()));
        let (name, key) = crate::mcp_keys::claim_matching(&web.devices_file, |o| o.node == wanted)
            .unwrap()
            .unwrap();
        assert_eq!(name, "phone");
        assert_eq!(web.device_for(&key).unwrap(), "phone");
        assert!(
            crate::mcp_keys::claim_matching(&web.devices_file, |o| o.node == wanted)
                .unwrap()
                .is_none()
        );

        crate::mcp_keys::revoke(&web.devices_file, "phone").unwrap();
        assert!(web.device_for(&key).is_err(), "revoked at once");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn each_mode_lets_its_own_addresses_in() {
        let (web, _rx, dir) = web();
        // The helper runs all three modes: the union of what they allow.
        for ip in [
            "192.168.1.9",
            "10.1.2.3",
            "172.20.0.1",
            "100.101.1.1",
            "::ffff:192.168.0.2",
            "fe80::1",
            "fd00::5",
            "127.0.0.1",
            "::1",
        ] {
            assert!(web.peer_allowed(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["8.8.8.8", "2001:db8::1", "172.32.0.1", "::ffff:1.1.1.1"] {
            assert!(!web.peer_allowed(ip.parse().unwrap()), "{ip}");
        }
        std::fs::remove_dir_all(&dir).ok();

        let (tailnet_only, _rx, dir) = web_in(Modes {
            tailnet: true,
            ..Modes::default()
        });
        assert!(tailnet_only.peer_allowed("100.101.1.1".parse().unwrap()));
        assert!(!tailnet_only.peer_allowed("192.168.1.9".parse().unwrap()));
        assert!(!tailnet_only.peer_allowed("127.0.0.1".parse().unwrap()));
        std::fs::remove_dir_all(&dir).ok();

        let (lan_only, _rx, dir) = web_in(Modes {
            lan: true,
            ..Modes::default()
        });
        assert!(lan_only.peer_allowed("192.168.1.9".parse().unwrap()));
        assert!(lan_only.peer_allowed("fd00::5".parse().unwrap()));
        assert!(!lan_only.peer_allowed("100.101.1.1".parse().unwrap()));
        assert!(!lan_only.peer_allowed("fd7a:115c:a1e0::1".parse().unwrap()));
        assert!(!lan_only.peer_allowed("127.0.0.1".parse().unwrap()));
        assert!(!lan_only.peer_allowed("::1".parse().unwrap()));
        assert!(!lan_only.peer_allowed("8.8.8.8".parse().unwrap()));
        std::fs::remove_dir_all(&dir).ok();

        let (local_only, _rx, dir) = web_in(Modes {
            local: true,
            ..Modes::default()
        });
        assert!(local_only.peer_allowed("127.0.0.1".parse().unwrap()));
        assert!(local_only.peer_allowed("::1".parse().unwrap()));
        assert!(local_only.peer_allowed("::ffff:127.0.0.1".parse().unwrap()));
        assert!(!local_only.peer_allowed("192.168.1.9".parse().unwrap()));
        assert!(!local_only.peer_allowed("100.101.1.1".parse().unwrap()));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_local_page_needs_no_pairing_and_only_from_the_loopback() {
        let (web, _rx, dir) = web();
        assert!(web.pairing_free(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)));
        assert!(web.pairing_free(IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)));
        assert!(web.pairing_free("::ffff:127.0.0.1".parse().unwrap()));
        assert!(!web.pairing_free("192.168.1.9".parse().unwrap()));
        std::fs::remove_dir_all(&dir).ok();

        // No `local` mode, no exemption — a loopback page pairs like any
        // other.
        let (web, _rx, dir) = web_in(Modes {
            lan: true,
            ..Modes::default()
        });
        assert!(!web.pairing_free(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_modes_are_read_the_way_people_write_them() {
        assert_eq!(
            Modes::parse("tailnet, lan, local").unwrap(),
            Modes {
                tailnet: true,
                lan: true,
                local: true
            }
        );
        assert_eq!(
            Modes::parse(" TAILNET ,, lan ,").unwrap(),
            Modes {
                tailnet: true,
                lan: true,
                ..Modes::default()
            }
        );
        assert!(!Modes::parse("").unwrap().is_on(), "nothing set is off");
        assert!(!Modes::parse("   ").unwrap().is_on());
        assert!(Modes::parse("on").is_err());
        assert!(Modes::parse("off").is_err());
        assert!(Modes::parse("wan").is_err());
        assert!(Modes::parse("tailnet, wan").is_err());
        assert_eq!(
            Modes {
                tailnet: true,
                lan: true,
                local: true
            }
            .label(),
            "tailnet, lan, local"
        );
        assert_eq!(Modes::default().label(), "");
    }

    #[test]
    fn http_auth_accepts_loopback_without_key_only_in_local_mode() {
        let (web, _rx, dir) = web();
        let empty = hyper::HeaderMap::new();
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let lan_ip: IpAddr = "192.168.1.10".parse().unwrap();

        assert_eq!(web.authenticate(&empty, loopback).unwrap(), LOCAL_DEVICE);
        assert!(web.authenticate(&empty, lan_ip).is_err());

        // Presenting a bad/revoked key is still refused even from loopback.
        let mut bad = hyper::HeaderMap::new();
        bad.insert(
            hyper::header::AUTHORIZATION,
            "Bearer revoked-key".parse().unwrap(),
        );
        assert!(web.authenticate(&bad, loopback).is_err());
        std::fs::remove_dir_all(&dir).ok();

        let (lan_only, _rx, dir) = web_in(Modes {
            lan: true,
            ..Modes::default()
        });
        assert!(lan_only.authenticate(&empty, loopback).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn ws_session_handles_local_pairing_free_and_rejects_bad_first_frame() {
        use tokio_tungstenite::tungstenite::protocol::Role;

        let (web, _rx, dir) = web();
        let loopback: SocketAddr = "127.0.0.1:40000".parse().unwrap();
        let lan_peer: SocketAddr = "192.168.1.20:40000".parse().unwrap();

        // 1. Loopback + local mode + auth frame without key => hello as "local".
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let server_ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(server_io, Role::Server, None)
                .await;
        let mut client_ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(client_io, Role::Client, None)
                .await;
        let w = web.clone();
        let task = tokio::spawn(async move { w.session(server_ws, loopback).await });
        client_ws
            .send(Message::Text(r#"{"t":"auth","key":null}"#.into()))
            .await
            .unwrap();
        let reply = match client_ws.next().await.unwrap().unwrap() {
            Message::Text(t) => serde_json::from_str::<Value>(t.as_str()).unwrap(),
            other => panic!("expected hello text frame, got {other:?}"),
        };
        assert_eq!(reply["t"], "hello");
        assert_eq!(reply["device"], LOCAL_DEVICE);
        client_ws.close(None).await.ok();
        task.await.unwrap();

        // 2. Non-loopback without key => denied frame.
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let server_ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(server_io, Role::Server, None)
                .await;
        let mut client_ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(client_io, Role::Client, None)
                .await;
        let w = web.clone();
        let task = tokio::spawn(async move { w.session(server_ws, lan_peer).await });
        client_ws
            .send(Message::Text(r#"{"t":"auth","key":null}"#.into()))
            .await
            .unwrap();
        let reply = match client_ws.next().await.unwrap().unwrap() {
            Message::Text(t) => serde_json::from_str::<Value>(t.as_str()).unwrap(),
            other => panic!("expected denied text frame, got {other:?}"),
        };
        assert_eq!(reply["t"], "denied");
        task.await.unwrap();

        // 3. Loopback + non-auth first frame => closed without sending hello.
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let server_ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(server_io, Role::Server, None)
                .await;
        let mut client_ws =
            tokio_tungstenite::WebSocketStream::from_raw_socket(client_io, Role::Client, None)
                .await;
        let w = web.clone();
        let task = tokio::spawn(async move { w.session(server_ws, loopback).await });
        client_ws
            .send(Message::Text(r#"{"t":"say","text":"sneak"}"#.into()))
            .await
            .unwrap();
        let reply = client_ws.next().await;
        assert!(
            !matches!(reply, Some(Ok(Message::Text(_)))),
            "non-auth frame must not open a session: {reply:?}"
        );
        task.await.unwrap();

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_turn_streams_into_one_message_and_a_question_is_never_rendered() {
        let (web, _rx, dir) = web();
        let mut events = web.events.subscribe();
        let id = web.send(&thread(), "working on **it**").await.unwrap();
        web.edit(&thread(), &id, "done with **it**").await.unwrap();
        let msgs = web.snapshot();
        assert_eq!(msgs.len(), 1);
        match &msgs[0].body {
            Body::Text { html } => assert_eq!(html, "done with <b>it</b>"),
            other => panic!("{other:?}"),
        }
        let first: Value = serde_json::from_str(&events.recv().await.unwrap()).unwrap();
        assert_eq!(first["t"], "msg");
        let second: Value = serde_json::from_str(&events.recv().await.unwrap()).unwrap();
        assert_eq!(second["t"], "edit");

        let q = web
            .ask_permission(&thread(), "Bash: rm /tmp/*_cache*", "tok1")
            .await
            .unwrap();
        web.ack_decision(&q, "Allowed").await.unwrap();
        match &web.snapshot()[1].body {
            Body::Question { text, answer, .. } => {
                assert_eq!(text, "Bash: rm /tmp/*_cache*");
                assert_eq!(answer.as_deref(), Some("Allowed"));
            }
            other => panic!("{other:?}"),
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn the_page_says_and_decides_through_the_core() {
        let (web, mut rx, dir) = web();
        web.state.lock().unwrap().uploads.insert(
            "u1".into(),
            Attachment {
                name: "shot.png".into(),
                mime: "image/png".into(),
                size: 3,
                saved: Ok(PathBuf::from("/x/shot.png")),
            },
        );
        web.on_frame(
            "phone",
            r#"{"t":"say","text":"look","files":["u1","nope"]}"#,
        )
        .await
        .unwrap();
        let inbound = rx.recv().await.unwrap();
        assert_eq!(inbound.thread.to_string(), "web:owner");
        match inbound.kind {
            InboundKind::Text { text, files } => {
                assert_eq!(text, "look");
                assert_eq!(files.len(), 1);
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(web.snapshot()[0].body, Body::Mine { .. }));

        web.on_frame("phone", r#"{"t":"decide","allow":true,"q":"tok1","m":7}"#)
            .await
            .unwrap();
        match rx.recv().await.unwrap().kind {
            InboundKind::Decision {
                allow,
                ack,
                question,
            } => {
                assert!(allow);
                assert_eq!(ack, "7");
                assert_eq!(question, "tok1");
            }
            other => panic!("{other:?}"),
        }

        web.on_frame("phone", r#"{"t":"pick","token":"use:t2","m":3}"#)
            .await
            .unwrap();
        match rx.recv().await.unwrap().kind {
            InboundKind::Pick { pick, .. } => assert_eq!(pick, TaskPick::Use(Some("t2".into()))),
            other => panic!("{other:?}"),
        }
        assert!(web
            .on_frame("phone", r#"{"t":"auto","on":true}"#)
            .await
            .is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn history_is_capped_and_takes_its_files_with_it() {
        let (web, _rx, dir) = web();
        web.state
            .lock()
            .unwrap()
            .files
            .insert("f1".into(), (PathBuf::from("/x"), "text/plain".into()));
        web.push(Body::File {
            file: "f1".into(),
            name: "x".into(),
            mime: "text/plain".into(),
            size: 1,
            caption: String::new(),
        });
        for _ in 0..HISTORY {
            web.push(Body::Text { html: "x".into() });
        }
        assert_eq!(web.snapshot().len(), HISTORY);
        assert!(web.state.lock().unwrap().files.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn the_chat_survives_a_restart_and_open_questions_expire() {
        let dir = std::env::temp_dir().join(format!("omt-web-{}", uuid::Uuid::new_v4()));
        let tls = Arc::new(tls::Tls::load_or_create(&dir.join("tls"), Vec::new()).unwrap());
        let config = Config {
            port: 0,
            modes: Modes::default(),
            inbox_dir: dir.join("in"),
            devices_file: dir.join("web-devices"),
            tls,
            history_file: Some(dir.join("web-history.json")),
            push: None,
        };
        let (first, _rx) = Web::new(&config);
        first
            .on_frame("phone", r#"{"t":"say","text":"hi","files":[]}"#)
            .await
            .unwrap();
        let id = first.send(&thread(), "working").await.unwrap();
        first.edit(&thread(), &id, "**done**").await.unwrap();
        first
            .ask_permission(&thread(), "Run Bash?", "tok")
            .await
            .unwrap();
        crate::mcp_keys::write_private(
            config.history_file.as_ref().unwrap(),
            &first.history_text(),
        )
        .unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(config.history_file.as_ref().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "the chat is private");
        }

        let (second, _rx) = Web::new(&config);
        let msgs = second.snapshot();
        assert_eq!(msgs.len(), 3);
        assert!(matches!(&msgs[0].body, Body::Mine { text, .. } if text == "hi"));
        assert!(matches!(&msgs[1].body, Body::Text { html } if html == "<b>done</b>"));
        assert!(
            matches!(&msgs[2].body, Body::Question { answer: Some(a), .. } if a == EXPIRED),
            "a question from before the restart cannot be answered"
        );
        let next = second.send(&thread(), "after").await.unwrap();
        assert!(
            next.parse::<u64>().unwrap() > msgs[2].id,
            "ids carry on, never reused"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_damaged_history_is_an_empty_chat() {
        let dir = std::env::temp_dir().join(format!("omt-web-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("h.json"), "{not json").unwrap();
        assert!(load_history(&dir.join("h.json")).msgs.is_empty());
        assert!(load_history(&dir.join("missing.json")).msgs.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn file_names_are_decoded() {
        assert_eq!(percent_decode("caf%C3%A9%20menu.png"), "café menu.png");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("a%zzb"), "a%zzb");
    }

    #[tokio::test]
    async fn ack_decision_clears_one_shot_busy_choices_but_keeps_task_list() {
        let (web, _rx, dir) = web();

        let busy_id = web
            .offer(
                &thread(),
                "Busy",
                &[
                    ("Queue for this task".into(), "queue:abc".into()),
                    ("Interrupt & send now".into(), "sendnow:abc".into()),
                    ("New subtask".into(), "subtask:abc".into()),
                ],
            )
            .await
            .unwrap();
        let list_id = web
            .offer(
                &thread(),
                "Tasks",
                &[
                    ("1. main".into(), "use:".into()),
                    ("New task".into(), "new".into()),
                ],
            )
            .await
            .unwrap();

        web.ack_decision(&busy_id, "Queued").await.unwrap();
        web.ack_decision(&list_id, "Switched").await.unwrap();

        let msgs = web.snapshot();
        assert_eq!(msgs.len(), 1);
        assert!(matches!(&msgs[0].body, Body::Choices { choices, .. } if choices.len() == 2));

        std::fs::remove_dir_all(&dir).ok();
    }
}
