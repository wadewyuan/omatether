//! WeChat (Weixin) channel, through Tencent's iLink bot API.
//!
//! iLink is what Tencent built for its ClawBot plugin: a QR login in WeChat
//! binds a bot contact (`…@im.bot`) to a token, and that bot is driven over
//! HTTP/JSON at `ilinkai.weixin.qq.com`. Tencent publishes the reference
//! client as `@tencent-weixin/openclaw-weixin` (MIT); the shapes here follow
//! its 2.4.10 source, and Hermes's `gateway/platforms/weixin.py` for what
//! running it for months taught.
//!
//! What the platform decides, and so this channel:
//!
//! * **Long poll in, plain POST out.** `getupdates` holds a request up to
//!   ~35 s and hands back a cursor (`get_updates_buf`) to send next time. It
//!   is saved, so a restart picks up where it stopped.
//! * **A `context_token` per peer.** Every inbound message carries one, and a
//!   reply is supposed to echo the latest. It goes stale after a while; a
//!   send refused for that is retried once without it, and a send refused
//!   *again* means the person has to message the bot before it can speak.
//!   Kept on disk with the cursor, because the core speaks first after a
//!   restart ("the service is up") and would otherwise have none.
//! * **No editing, no buttons.** Each turn is delivered whole, and a
//!   permission question asks for `/allow` or `/deny` in words, as iMessage
//!   does. Tencent's own client sends every message `FINISH`ed too.
//! * **Direct messages only.** The bot identity cannot really join ordinary
//!   groups, and group events are not delivered to it.
//!
//! Text only for now: pictures and files travel through an AES-encrypted CDN
//! and are a later step. One that arrives is named in the prompt so the
//! agent can say it did not get it.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;

use super::{Channel, Inbound, InboundKind, MessageId, ThreadKey};

pub const CHANNEL: &str = "weixin";

/// Where QR login starts. A login may move an account to another host
/// (`baseurl` in the confirmation); that one is saved and used after.
pub const DEFAULT_BASE_URL: &str = "https://ilinkai.weixin.qq.com";

/// The protocol revision spoken, as Tencent's client reports its own package
/// version in `base_info.channel_version` and `iLink-App-ClientVersion`.
/// Pinned to the release these shapes were read from.
const CHANNEL_VERSION: &str = "2.4.10";
const APP_ID: &str = "bot";

/// What this client calls itself in `base_info.bot_agent`, the field Tencent
/// added for exactly this ("UA-style `name/version`").
fn bot_agent() -> String {
    format!("omatether/{}", env!("CARGO_PKG_VERSION"))
}

/// `0x00MMNNPP` of [`CHANNEL_VERSION`].
fn client_version() -> u32 {
    let mut parts = CHANNEL_VERSION
        .split('.')
        .map(|p| p.parse::<u32>().unwrap_or(0) & 0xff);
    let (major, minor, patch) = (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    );
    (major << 16) | (minor << 8) | patch
}

/// The longest message sent. Tencent's client allows 4000; Hermes settled on
/// 2000 after long ones went missing, and the core's whole-turn pages are
/// 2800, so a long page goes out as two.
const MAX_TEXT: usize = 2000;
/// Between the parts of one long message, so iLink's rate limit is not
/// what decides their order.
const BETWEEN_PARTS: Duration = Duration::from_millis(1200);

const LONG_POLL: Duration = Duration::from_secs(35);
const API_TIMEOUT: Duration = Duration::from_secs(15);
const CONFIG_TIMEOUT: Duration = Duration::from_secs(10);

/// `ret`/`errcode` for a bot token the server no longer accepts.
const SESSION_EXPIRED: i64 = -14;
/// `ret`/`errcode` for "too fast", and, with `prepare failed` or `unknown
/// error`, for a stale `context_token`.
const RATE_LIMITED: i64 = -2;
/// How long the poll stops after [`SESSION_EXPIRED`], as Tencent's client
/// does: retrying sooner does not bring a token back.
const EXPIRED_PAUSE: Duration = Duration::from_secs(60 * 60);

/// How long a `typing_ticket` from `getconfig` is reused.
const TICKET_TTL: Duration = Duration::from_secs(10 * 60);
/// The core asks for the indicator on every flush; WeChat keeps it up until
/// told otherwise, so it is re-sent no more often than this.
const TYPING_EVERY: Duration = Duration::from_secs(8);

/// How many inbound message ids are remembered to drop a redelivery.
const SEEN: usize = 512;

/// `item_list` entry types.
const ITEM_TEXT: i64 = 1;
const ITEM_IMAGE: i64 = 2;
const ITEM_VOICE: i64 = 3;
const ITEM_FILE: i64 = 4;
const ITEM_VIDEO: i64 = 5;
/// `message_type`: a person, or a bot (our own sends, echoed back).
const FROM_BOT: i64 = 2;

pub struct Config {
    pub token: String,
    pub account_id: String,
    pub base_url: String,
    pub allowed_users: Vec<String>,
    /// Where the cursor and the context tokens are kept.
    pub state_dir: PathBuf,
}

pub struct Weixin {
    http: reqwest::Client,
    token: String,
    account_id: String,
    base_url: String,
    allowed_users: Vec<String>,
    state_path: PathBuf,
    state: Mutex<State>,
    typing: Mutex<HashMap<String, Typing>>,
}

/// What survives a restart.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct State {
    #[serde(default)]
    get_updates_buf: String,
    /// Peer → the newest `context_token` they sent.
    #[serde(default)]
    context_tokens: BTreeMap<String, String>,
}

#[derive(Default)]
struct Typing {
    ticket: Option<(String, Instant)>,
    started: Option<Instant>,
}

/// What a send was refused for.
#[derive(Debug, PartialEq)]
enum Refusal {
    /// The `context_token` (or, with `-14`, the token) is stale.
    Stale,
    RateLimited,
    Other,
}

fn refusal(resp: &Value) -> Option<(Refusal, String)> {
    let code = |field: &str| resp.get(field).and_then(Value::as_i64).unwrap_or(0);
    let (ret, errcode) = (code("ret"), code("errcode"));
    if ret == 0 && errcode == 0 {
        return None;
    }
    let message = resp
        .get("errmsg")
        .or_else(|| resp.get("msg"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let has = |c: i64| ret == c || errcode == c;
    let kind = if has(SESSION_EXPIRED)
        || (has(RATE_LIMITED)
            && matches!(
                message.to_ascii_lowercase().as_str(),
                "prepare failed" | "unknown error"
            )) {
        Refusal::Stale
    } else if has(RATE_LIMITED) {
        Refusal::RateLimited
    } else {
        Refusal::Other
    };
    Some((
        kind,
        format!(
            "ret={ret} errcode={errcode} errmsg={}",
            if message.is_empty() { "(none)" } else { &message }
        ),
    ))
}

impl Weixin {
    pub fn new(config: Config) -> Result<Self> {
        if config.token.trim().is_empty() || config.account_id.trim().is_empty() {
            bail!("a WeChat bot token and account id are both needed");
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .build()
            .context("building the HTTP client")?;
        let state_path = state_path(&config.state_dir, &config.account_id);
        let state = load_state(&state_path);
        Ok(Self {
            http,
            token: config.token.trim().to_string(),
            account_id: config.account_id.trim().to_string(),
            base_url: config.base_url.trim_end_matches('/').to_string(),
            allowed_users: config.allowed_users,
            state_path,
            state: Mutex::new(state),
            typing: Mutex::new(HashMap::new()),
        })
    }

    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    /// POST to an iLink endpoint as Tencent's client does: the bot token as a
    /// bearer, a random `X-WECHAT-UIN`, and `base_info` in the body.
    async fn post(&self, endpoint: &str, mut body: Value, timeout: Duration) -> Result<Value> {
        body["base_info"] = json!({
            "channel_version": CHANNEL_VERSION,
            "bot_agent": bot_agent(),
        });
        post(&self.http, &self.base_url, endpoint, Some(&self.token), &body, timeout).await
    }

    /// Tell iLink this client is up, as Tencent's does at start. Best effort:
    /// it reconciles an "online" state on their side and nothing here waits
    /// on it.
    pub async fn notify_start(&self) {
        if let Err(e) = self
            .post("ilink/bot/msg/notifystart", json!({}), CONFIG_TIMEOUT)
            .await
        {
            tracing::debug!("weixin notifystart: {e:#}");
        }
    }

    pub fn start_polling(self: std::sync::Arc<Self>) -> mpsc::Receiver<Inbound> {
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut timeout = LONG_POLL;
            let mut failures: u32 = 0;
            let mut seen = Seen::default();
            loop {
                let buf = self.state.lock().unwrap().get_updates_buf.clone();
                let reply = self
                    .post(
                        "ilink/bot/getupdates",
                        json!({ "get_updates_buf": buf }),
                        // A little past what the server holds it for, so the
                        // server's own "nothing yet" is what ends a quiet poll.
                        timeout + Duration::from_secs(5),
                    )
                    .await;
                let resp = match reply {
                    Ok(resp) => resp,
                    Err(e) if is_timeout(&e) => continue,
                    Err(e) => {
                        failures += 1;
                        tracing::warn!("weixin getupdates failed ({failures}): {e:#}");
                        tokio::time::sleep(backoff(failures)).await;
                        continue;
                    }
                };
                if let Some(ms) = resp.get("longpolling_timeout_ms").and_then(Value::as_u64) {
                    if ms > 0 {
                        timeout = Duration::from_millis(ms);
                    }
                }
                if let Some((kind, why)) = refusal(&resp) {
                    let expired = resp.get("ret").and_then(Value::as_i64) == Some(SESSION_EXPIRED)
                        || resp.get("errcode").and_then(Value::as_i64) == Some(SESSION_EXPIRED);
                    if expired {
                        tracing::error!(
                            "weixin: the bot's login has expired ({why}). Messages from WeChat \
                             stop until `omatether weixin-setup` logs in again; trying again \
                             in an hour."
                        );
                        failures = 0;
                        tokio::time::sleep(EXPIRED_PAUSE).await;
                        continue;
                    }
                    failures += 1;
                    tracing::warn!("weixin getupdates refused ({kind:?}, {failures}): {why}");
                    tokio::time::sleep(backoff(failures)).await;
                    continue;
                }
                if failures > 0 {
                    tracing::info!("weixin getupdates recovered after {failures} failures");
                    failures = 0;
                }

                let messages = resp
                    .get("msgs")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut tokens_changed = false;
                for message in &messages {
                    if let Some(id) = message_id(message) {
                        if !seen.first_time(&id) {
                            continue;
                        }
                    }
                    let Some(parsed) = self.parse_message(message) else {
                        continue;
                    };
                    if let Some(token) = parsed.context_token {
                        let mut state = self.state.lock().unwrap();
                        let slot = state.context_tokens.entry(parsed.from.clone()).or_default();
                        if *slot != token {
                            *slot = token;
                            tokens_changed = true;
                        }
                    }
                    if tx.send(parsed.inbound).await.is_err() {
                        return;
                    }
                }
                // Delivered first, then the cursor moves: a crash between the
                // two redelivers a batch, and the id check above drops it.
                let next = resp
                    .get("get_updates_buf")
                    .and_then(Value::as_str)
                    .filter(|b| !b.is_empty())
                    .map(str::to_string);
                let moved = {
                    let mut state = self.state.lock().unwrap();
                    match next {
                        Some(next) if next != state.get_updates_buf => {
                            state.get_updates_buf = next;
                            true
                        }
                        _ => false,
                    }
                };
                if moved || tokens_changed {
                    self.save_state();
                }
            }
        });
        rx
    }

    fn save_state(&self) {
        let state = self.state.lock().unwrap().clone();
        if let Err(e) = save_state(&self.state_path, &state) {
            tracing::warn!("weixin: saving {}: {e:#}", self.state_path.display());
        }
    }

    fn parse_message(&self, message: &Value) -> Option<Parsed> {
        let from = text_field(message, "from_user_id")?;
        if from == self.account_id
            || message.get("message_type").and_then(Value::as_i64) == Some(FROM_BOT)
        {
            return None;
        }
        // Groups do not reach a bot identity in practice; if one ever does, it
        // is not the person this chat belongs to.
        if text_field(message, "group_id").is_some() || text_field(message, "room_id").is_some() {
            tracing::info!("weixin: ignoring a group message");
            return None;
        }
        if !self.allowed_users.iter().any(|u| *u == from) {
            tracing::info!("weixin: ignoring a message from {from}, who is not allowed");
            return None;
        }
        let items = message
            .get("item_list")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let kind = inbound_kind(&items)?;
        Some(Parsed {
            context_token: text_field(message, "context_token"),
            inbound: Inbound {
                thread: ThreadKey {
                    channel: CHANNEL,
                    chat_id: from.clone(),
                    topic_id: None,
                    task_id: None,
                },
                user_id: from.clone(),
                kind,
                message_id: message_id(message),
                replying_to: None,
            },
            from,
        })
    }

    fn context_token(&self, peer: &str) -> Option<String> {
        self.state.lock().unwrap().context_tokens.get(peer).cloned()
    }

    fn forget_context_token(&self, peer: &str) {
        let removed = self
            .state
            .lock()
            .unwrap()
            .context_tokens
            .remove(peer)
            .is_some();
        if removed {
            self.save_state();
        }
    }

    /// One message of at most [`MAX_TEXT`] characters.
    async fn send_part(&self, to: &str, text: &str) -> Result<MessageId> {
        // One id for every attempt, so a retry of a send that did land is the
        // same message, not a second one.
        let client_id = format!("omatether-{}", uuid::Uuid::new_v4().simple());
        let mut context_token = self.context_token(to);
        let mut attempt = 0u32;
        loop {
            let mut msg = json!({
                "from_user_id": "",
                "to_user_id": to,
                "client_id": client_id,
                "message_type": FROM_BOT,
                "message_state": 2,
                "item_list": [{"type": ITEM_TEXT, "text_item": {"text": text}}],
            });
            if let Some(token) = &context_token {
                msg["context_token"] = json!(token);
            }
            let resp = match self
                .post("ilink/bot/sendmessage", json!({ "msg": msg }), API_TIMEOUT)
                .await
            {
                Ok(resp) => resp,
                Err(e) if attempt < 3 => {
                    attempt += 1;
                    tracing::warn!("weixin sendmessage failed (attempt {attempt}): {e:#}");
                    tokio::time::sleep(Duration::from_secs(attempt as u64)).await;
                    continue;
                }
                Err(e) => return Err(e.context("sending to WeChat")),
            };
            match refusal(&resp) {
                None => return Ok(client_id),
                Some((Refusal::Stale, why)) if context_token.is_some() => {
                    tracing::info!("weixin: context token for {to} is stale ({why}); without it");
                    context_token = None;
                    self.forget_context_token(to);
                }
                Some((Refusal::Stale, why)) => bail!(
                    "WeChat will not deliver this until you send the bot a message ({why})"
                ),
                Some((Refusal::RateLimited, why)) if attempt < 3 => {
                    attempt += 1;
                    tracing::warn!("weixin: rate limited ({why}); waiting");
                    tokio::time::sleep(Duration::from_secs(3 * attempt as u64)).await;
                }
                Some((_, why)) => bail!("WeChat refused the message: {why}"),
            }
        }
    }

    /// A `typing_ticket` for this peer, from `getconfig` when the cached one
    /// is old.
    async fn typing_ticket(&self, peer: &str) -> Option<String> {
        if let Some((ticket, at)) = self
            .typing
            .lock()
            .unwrap()
            .get(peer)
            .and_then(|t| t.ticket.clone())
        {
            if at.elapsed() < TICKET_TTL {
                return Some(ticket);
            }
        }
        let mut body = json!({ "ilink_user_id": peer });
        if let Some(token) = self.context_token(peer) {
            body["context_token"] = json!(token);
        }
        let resp = self
            .post("ilink/bot/getconfig", body, CONFIG_TIMEOUT)
            .await
            .ok()?;
        let ticket = text_field(&resp, "typing_ticket")?;
        self.typing
            .lock()
            .unwrap()
            .entry(peer.to_string())
            .or_default()
            .ticket = Some((ticket.clone(), Instant::now()));
        Some(ticket)
    }
}

struct Parsed {
    from: String,
    context_token: Option<String>,
    inbound: Inbound,
}

/// What the person sent, as a prompt. `None` for nothing at all.
///
/// A quote ("reply to" a message) is carried as a line above the words, so
/// the agent sees what was pointed at. A voice message is WeChat's own
/// transcript where there is one, said to be one. Pictures, files and videos
/// are not fetched yet; they are named, so the agent can say so.
fn inbound_kind(items: &[Value]) -> Option<InboundKind> {
    let mut words: Vec<String> = Vec::new();
    let mut unfetched: Vec<&str> = Vec::new();
    for item in items {
        match item.get("type").and_then(Value::as_i64) {
            Some(ITEM_TEXT) => {
                let Some(text) = item
                    .pointer("/text_item/text")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                else {
                    continue;
                };
                match quoted(item) {
                    Some(quote) => words.push(format!("> {quote}\n\n{text}")),
                    None => words.push(text.to_string()),
                }
            }
            Some(ITEM_VOICE) => match item
                .pointer("/voice_item/text")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|t| !t.is_empty())
            {
                Some(text) => words.push(format!("[voice message, transcribed by WeChat]\n{text}")),
                None => unfetched.push("a voice message"),
            },
            Some(ITEM_IMAGE) => unfetched.push("a picture"),
            Some(ITEM_FILE) => unfetched.push("a file"),
            Some(ITEM_VIDEO) => unfetched.push("a video"),
            _ => {}
        }
    }
    if words.is_empty() && unfetched.is_empty() {
        return None;
    }
    if words.is_empty() {
        return Some(InboundKind::Unsupported(format!(
            "WeChat sent {}, and only words get through from WeChat so far. Say \
             it in words, or send it another way.",
            unfetched.join(" and ")
        )));
    }
    let mut text = words.join("\n\n");
    if !unfetched.is_empty() {
        text.push_str(&format!(
            "\n\n[They also sent {} over WeChat, which does not reach you yet.]",
            unfetched.join(" and ")
        ));
    }
    Some(InboundKind::Text {
        text,
        files: Vec::new(),
    })
}

/// The quoted message's words, or what kind of thing it was, on one line.
fn quoted(item: &Value) -> Option<String> {
    let reference = item.get("ref_msg")?;
    let inner = reference.get("message_item");
    let title = reference
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let body = inner.and_then(|inner| match inner.get("type").and_then(Value::as_i64) {
        Some(ITEM_TEXT) => inner
            .pointer("/text_item/text")
            .and_then(Value::as_str)
            .map(str::to_string),
        Some(ITEM_IMAGE) => Some("[picture]".into()),
        Some(ITEM_VOICE) => Some("[voice message]".into()),
        Some(ITEM_FILE) => Some("[file]".into()),
        Some(ITEM_VIDEO) => Some("[video]".into()),
        _ => None,
    });
    let line = [title.map(str::to_string), body]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" | ");
    let flat = line.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.is_empty() {
        return None;
    }
    let short: String = flat.chars().take(200).collect();
    Some(if short.len() < flat.len() {
        format!("{short}…")
    } else {
        short
    })
}

fn text_field(value: &Value, field: &str) -> Option<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// `message_id` is a uint64 on the wire; a string either way here.
fn message_id(message: &Value) -> Option<String> {
    match message.get("message_id")? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

/// Recent inbound ids, oldest forgotten first.
#[derive(Default)]
struct Seen {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

impl Seen {
    fn first_time(&mut self, id: &str) -> bool {
        if !self.ids.insert(id.to_string()) {
            return false;
        }
        self.order.push_back(id.to_string());
        if self.order.len() > SEEN {
            if let Some(old) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
        true
    }
}

/// 2 s, 2 s, then 30 s, as Tencent's client backs off.
fn backoff(failures: u32) -> Duration {
    if failures >= 3 {
        Duration::from_secs(30)
    } else {
        Duration::from_secs(2)
    }
}

fn is_timeout(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| {
        cause
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|e| e.is_timeout())
    })
}

/// One iLink request. `token` is `None` for the login calls, which are made
/// before there is one.
pub(crate) async fn post(
    http: &reqwest::Client,
    base_url: &str,
    endpoint: &str,
    token: Option<&str>,
    body: &Value,
    timeout: Duration,
) -> Result<Value> {
    let uin = rand_u32().to_string();
    let mut request = http
        .post(format!("{}/{endpoint}", base_url.trim_end_matches('/')))
        .timeout(timeout)
        .header("Content-Type", "application/json")
        .header("AuthorizationType", "ilink_bot_token")
        .header(
            "X-WECHAT-UIN",
            base64::engine::general_purpose::STANDARD.encode(uin),
        )
        .header("iLink-App-Id", APP_ID)
        .header("iLink-App-ClientVersion", client_version().to_string())
        .body(body.to_string());
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request
        .send()
        .await
        .with_context(|| format!("iLink {endpoint}"))?;
    read_json(endpoint, response).await
}

/// A GET, for the login status poll.
pub(crate) async fn get(
    http: &reqwest::Client,
    base_url: &str,
    endpoint: &str,
    timeout: Duration,
) -> Result<Value> {
    let response = http
        .get(format!("{}/{endpoint}", base_url.trim_end_matches('/')))
        .timeout(timeout)
        .header("iLink-App-Id", APP_ID)
        .header("iLink-App-ClientVersion", client_version().to_string())
        .send()
        .await
        .with_context(|| format!("iLink {endpoint}"))?;
    read_json(endpoint, response).await
}

async fn read_json(endpoint: &str, response: reqwest::Response) -> Result<Value> {
    let status = response.status();
    let text = response
        .text()
        .await
        .with_context(|| format!("reading iLink {endpoint}"))?;
    if !status.is_success() {
        let head: String = text.chars().take(200).collect();
        bail!("iLink {endpoint}: HTTP {status}: {head}");
    }
    serde_json::from_str(&text).with_context(|| format!("iLink {endpoint} answered with non-JSON"))
}

fn rand_u32() -> u32 {
    let bytes = uuid::Uuid::new_v4().into_bytes();
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn state_path(state_dir: &Path, account_id: &str) -> PathBuf {
    let safe: String = account_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || "@._-".contains(c) { c } else { '_' })
        .collect();
    state_dir.join("weixin").join(format!("{safe}.json"))
}

fn load_state(path: &Path) -> State {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

/// Written whole and renamed into place, owner-only: the context tokens let
/// the bot speak to people.
fn save_state(path: &Path, state: &State) -> Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let dir = path.parent().context("state path has no directory")?;
    std::fs::create_dir_all(dir)?;
    let tmp = path.with_extension("json.tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(serde_json::to_string(state)?.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[async_trait]
impl Channel for Weixin {
    fn name(&self) -> &'static str {
        CHANNEL
    }

    /// WeChat cannot rewrite a sent message, so the core delivers each turn
    /// whole.
    fn can_edit(&self) -> bool {
        false
    }

    async fn send(&self, thread: &ThreadKey, text: &str) -> Result<MessageId> {
        let parts = crate::render::split(text, MAX_TEXT);
        let mut last = None;
        for (i, part) in parts.iter().filter(|p| !p.trim().is_empty()).enumerate() {
            if i > 0 {
                tokio::time::sleep(BETWEEN_PARTS).await;
            }
            last = Some(self.send_part(&thread.chat_id, part).await?);
        }
        last.context("nothing to send")
    }

    async fn edit(&self, _thread: &ThreadKey, _id: &MessageId, _text: &str) -> Result<()> {
        bail!("WeChat cannot edit a sent message")
    }

    async fn ask_permission(
        &self,
        thread: &ThreadKey,
        text: &str,
        _question: &str,
    ) -> Result<MessageId> {
        self.send(thread, &format!("{text}\n\nReply /allow or /deny <why>"))
            .await
    }

    async fn typing(&self, thread: &ThreadKey, on: bool) -> Result<()> {
        let peer = &thread.chat_id;
        {
            let mut typing = self.typing.lock().unwrap();
            let entry = typing.entry(peer.clone()).or_default();
            match (on, entry.started) {
                (true, Some(at)) if at.elapsed() < TYPING_EVERY => return Ok(()),
                (false, None) => return Ok(()),
                (true, _) => entry.started = Some(Instant::now()),
                (false, Some(_)) => entry.started = None,
            }
        }
        let Some(ticket) = self.typing_ticket(peer).await else {
            return Ok(());
        };
        let body = json!({
            "ilink_user_id": peer,
            "typing_ticket": ticket,
            "status": if on { 1 } else { 2 },
        });
        if let Err(e) = self
            .post("ilink/bot/sendtyping", body, CONFIG_TIMEOUT)
            .await
        {
            tracing::debug!("weixin typing: {e:#}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn channel(dir: &Path) -> Weixin {
        Weixin::new(Config {
            token: "tok".into(),
            account_id: "bot1@im.bot".into(),
            base_url: DEFAULT_BASE_URL.into(),
            allowed_users: vec!["me@im.wechat".into()],
            state_dir: dir.to_path_buf(),
        })
        .unwrap()
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("om-weixin-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn text(t: &str) -> Value {
        json!({"type": ITEM_TEXT, "text_item": {"text": t}})
    }

    #[test]
    fn the_client_version_packs_the_protocol_version() {
        assert_eq!(client_version(), (2 << 16) | (4 << 8) | 10);
    }

    #[test]
    fn a_message_from_the_owner_becomes_a_prompt_and_keeps_its_token() {
        let dir = scratch("owner");
        let wx = channel(&dir);
        let parsed = wx
            .parse_message(&json!({
                "message_id": 7_444_123_456_789_012_345u64,
                "from_user_id": "me@im.wechat",
                "to_user_id": "bot1@im.bot",
                "message_type": 1,
                "context_token": "ctx-1",
                "item_list": [text("hello there")],
            }))
            .unwrap();
        assert_eq!(parsed.context_token.as_deref(), Some("ctx-1"));
        assert_eq!(parsed.inbound.thread.to_string(), "weixin:me@im.wechat");
        assert_eq!(
            parsed.inbound.message_id.as_deref(),
            Some("7444123456789012345")
        );
        match parsed.inbound.kind {
            InboundKind::Text { text, files } => {
                assert_eq!(text, "hello there");
                assert!(files.is_empty());
            }
            other => panic!("{other:?}"),
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn strangers_groups_and_our_own_echoes_are_dropped() {
        let dir = scratch("drop");
        let wx = channel(&dir);
        let base = |from: &str| {
            json!({"from_user_id": from, "message_type": 1, "item_list": [text("hi")]})
        };
        assert!(wx.parse_message(&base("someone@im.wechat")).is_none());
        assert!(wx.parse_message(&base("bot1@im.bot")).is_none());
        let mut echo = base("me@im.wechat");
        echo["message_type"] = json!(FROM_BOT);
        assert!(wx.parse_message(&echo).is_none());
        let mut group = base("me@im.wechat");
        group["group_id"] = json!("g1");
        assert!(wx.parse_message(&group).is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn quotes_voice_and_attachments_read_as_words() {
        let quoted_reply = json!({"type": ITEM_TEXT, "text_item": {"text": "yes, that one"},
            "ref_msg": {"title": "", "message_item": text("Deploy   the\nbuild?")}});
        match inbound_kind(&[quoted_reply]).unwrap() {
            InboundKind::Text { text, .. } => {
                assert_eq!(text, "> Deploy the build?\n\nyes, that one")
            }
            other => panic!("{other:?}"),
        }

        let voice = json!({"type": ITEM_VOICE, "voice_item": {"text": "打开浏览器"}});
        match inbound_kind(&[voice]).unwrap() {
            InboundKind::Text { text, .. } => assert!(text.ends_with("打开浏览器"), "{text}"),
            other => panic!("{other:?}"),
        }

        let picture = json!({"type": ITEM_IMAGE, "image_item": {}});
        assert!(matches!(
            inbound_kind(&[picture.clone()]),
            Some(InboundKind::Unsupported(_))
        ));
        match inbound_kind(&[text("what is this"), picture]).unwrap() {
            InboundKind::Text { text, .. } => assert!(text.contains("a picture"), "{text}"),
            other => panic!("{other:?}"),
        }
        assert!(inbound_kind(&[]).is_none());
    }

    #[test]
    fn refusals_tell_a_stale_token_from_a_rate_limit() {
        assert_eq!(refusal(&json!({"ret": 0})), None);
        assert_eq!(refusal(&json!({})), None);
        let kind = |v: Value| refusal(&v).unwrap().0;
        assert_eq!(kind(json!({"ret": -14})), Refusal::Stale);
        assert_eq!(
            kind(json!({"ret": -2, "errmsg": "prepare failed"})),
            Refusal::Stale
        );
        assert_eq!(kind(json!({"errcode": -2, "errmsg": "freq"})), Refusal::RateLimited);
        assert_eq!(kind(json!({"ret": -1})), Refusal::Other);
    }

    #[test]
    fn the_cursor_and_tokens_survive_a_restart() {
        let dir = scratch("state");
        let path = state_path(&dir, "bot1@im.bot");
        let state = State {
            get_updates_buf: "cursor".into(),
            context_tokens: [("me@im.wechat".to_string(), "ctx".to_string())].into(),
        };
        save_state(&path, &state).unwrap();
        assert_eq!(load_state(&path), state);
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let wx = channel(&dir);
        assert_eq!(wx.context_token("me@im.wechat").as_deref(), Some("ctx"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_redelivered_message_is_seen_once() {
        let mut seen = Seen::default();
        assert!(seen.first_time("1"));
        assert!(!seen.first_time("1"));
        for i in 0..SEEN + 1 {
            seen.first_time(&format!("x{i}"));
        }
        assert!(seen.first_time("1"), "old ids are forgotten");
    }
}
