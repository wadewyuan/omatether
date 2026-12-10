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
//! Pictures, files and videos travel through an AES-encrypted CDN
//! (`weixin_media.rs`): inbound ones are fetched into the inbox like any other
//! channel's, outbound ones are encrypted and uploaded. Voice stays words —
//! WeChat's own transcript — because its audio is SILK, which no agent reads.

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

use super::weixin_media::{self as media, Kind};
use super::{inbox, Attachment, Channel, Inbound, InboundKind, MessageId, ThreadKey};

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

/// The longest a CDN transfer may take, either way.
const CDN_TIMEOUT: Duration = Duration::from_secs(120);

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
    /// Where received files land.
    pub inbox_dir: PathBuf,
}

pub struct Weixin {
    http: reqwest::Client,
    token: String,
    account_id: String,
    base_url: String,
    allowed_users: Vec<String>,
    state_path: PathBuf,
    inbox_dir: PathBuf,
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
            if message.is_empty() {
                "(none)"
            } else {
                &message
            }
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
            inbox_dir: config.inbox_dir,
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
        post(
            &self.http,
            &self.base_url,
            endpoint,
            Some(&self.token),
            &body,
            timeout,
        )
        .await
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
                    let Some(mut parsed) = self.parse_message(message) else {
                        continue;
                    };
                    // Fetched only now, after the allowlist: a stranger's file
                    // is never downloaded.
                    if !parsed.media.is_empty() {
                        let fetched = self.fetch_all(&parsed.inbound.thread, &parsed.media).await;
                        if let InboundKind::Text { files, .. } = &mut parsed.inbound.kind {
                            *files = fetched;
                        }
                    }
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
        if !self.allowed_users.contains(&from) {
            tracing::info!("weixin: ignoring a message from {from}, who is not allowed");
            return None;
        }
        let items = message
            .get("item_list")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let (kind, media) = inbound_kind(&items)?;
        Some(Parsed {
            media,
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
        self.send_item(to, json!({"type": ITEM_TEXT, "text_item": {"text": text}}))
            .await
    }

    /// One message carrying one item, with the context-token and rate-limit
    /// retries every send needs.
    async fn send_item(&self, to: &str, item: Value) -> Result<MessageId> {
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
                "item_list": [item.clone()],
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
                Some((Refusal::Stale, why)) => {
                    bail!("WeChat will not deliver this until you send the bot a message ({why})")
                }
                Some((Refusal::RateLimited, why)) if attempt < 3 => {
                    attempt += 1;
                    tracing::warn!("weixin: rate limited ({why}); waiting");
                    tokio::time::sleep(Duration::from_secs(3 * attempt as u64)).await;
                }
                Some((_, why)) => bail!("WeChat refused the message: {why}"),
            }
        }
    }

    /// Bring down one message's files. A failure is an attachment carrying
    /// the reason, never a dropped file: the reply has to say "I could not
    /// open the picture you sent", not answer as though none was attached.
    async fn fetch_all(&self, thread: &ThreadKey, wanted: &[Wanted]) -> Vec<Attachment> {
        let mut files = Vec::with_capacity(wanted.len());
        for want in wanted {
            let fetched = self.fetch_one(thread, want).await;
            let (name, mime, size, saved) = match fetched {
                Ok((name, mime, size, path)) => {
                    tracing::info!(thread = %thread, "received {name} -> {}", path.display());
                    (name, mime, size, Ok(path))
                }
                Err(e) => {
                    tracing::warn!(thread = %thread, "weixin: fetching {}: {e:#}", want.name);
                    let mime = super::http::mime_for(&want.name).to_string();
                    (want.name.clone(), mime, want.size, Err(format!("{e:#}")))
                }
            };
            files.push(Attachment {
                name,
                mime,
                size,
                saved,
            });
        }
        inbox::prune(&self.inbox_dir);
        files
    }

    async fn fetch_one(
        &self,
        thread: &ThreadKey,
        want: &Wanted,
    ) -> Result<(String, String, u64, PathBuf)> {
        if want.size > inbox::MAX_BYTES {
            bail!(
                "it is {}, over the {} limit",
                inbox::human(want.size),
                inbox::human(inbox::MAX_BYTES)
            );
        }
        let source = media::source(media::CDN_BASE_URL, &want.payload)?;
        let response = self
            .http
            .get(&source.url)
            .timeout(CDN_TIMEOUT)
            .send()
            .await
            .context("downloading from WeChat's CDN")?;
        let status = response.status();
        if !status.is_success() {
            bail!("WeChat's CDN answered HTTP {status}");
        }
        // The ciphertext is at most a block longer than the file.
        let ceiling = inbox::MAX_BYTES + 16;
        if response.content_length().is_some_and(|len| len > ceiling) {
            bail!("it is over the {} limit", inbox::human(inbox::MAX_BYTES));
        }
        let bytes = response
            .bytes()
            .await
            .context("downloading from WeChat's CDN")?;
        if bytes.len() as u64 > ceiling {
            bail!("it is over the {} limit", inbox::human(inbox::MAX_BYTES));
        }
        let plain = match &source.key {
            Some(key) => media::decrypt(&bytes, key)?,
            None => bytes.to_vec(),
        };
        let (name, mime) = match want.kind {
            Kind::Picture => {
                let (name, mime) = media::picture_name(&plain);
                (name.to_string(), mime.to_string())
            }
            _ => (
                want.name.clone(),
                super::http::mime_for(&want.name).to_string(),
            ),
        };
        let path = inbox::save(&self.inbox_dir, thread, &name, &plain)
            .context("saving it to the inbox")?;
        Ok((name, mime, plain.len() as u64, path))
    }

    /// Encrypt and upload a file for `to`, and return the item that carries
    /// it in a message.
    async fn upload(&self, to: &str, name: &str, plain: &[u8]) -> Result<Value> {
        let kind = media::kind_of(name);
        let mut random = [0u8; 32];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut random)
            .map_err(|_| anyhow::anyhow!("no randomness for the file key"))?;
        let key: media::Key = random[..16].try_into().expect("16 bytes");
        let filekey = media::hex(&random[16..]);
        let md5 = media::md5_hex(plain);

        let resp = self
            .post(
                "ilink/bot/getuploadurl",
                json!({
                    "filekey": filekey,
                    "media_type": match kind {
                        Kind::Picture => media::UPLOAD_IMAGE,
                        Kind::Video => media::UPLOAD_VIDEO,
                        Kind::File => media::UPLOAD_FILE,
                    },
                    "to_user_id": to,
                    "rawsize": plain.len(),
                    "rawfilemd5": md5,
                    "filesize": media::padded_len(plain.len()),
                    "no_need_thumb": true,
                    "aeskey": media::hex(&key),
                }),
                API_TIMEOUT,
            )
            .await?;
        if let Some((_, why)) = refusal(&resp) {
            bail!("WeChat would not take the upload: {why}");
        }
        let url = match (
            text_field(&resp, "upload_full_url"),
            text_field(&resp, "upload_param"),
        ) {
            (Some(full), _) => full,
            (None, Some(param)) => reqwest::Url::parse_with_params(
                &format!("{}/upload", media::CDN_BASE_URL),
                [
                    ("encrypted_query_param", param.as_str()),
                    ("filekey", filekey.as_str()),
                ],
            )
            .context("building the upload URL")?
            .to_string(),
            (None, None) => bail!("WeChat gave no upload address"),
        };

        let sealed = media::encrypt(plain, &key);
        let sealed_len = sealed.len();
        let reference = self.put_on_cdn(&url, sealed).await?;
        let block = json!({
            "encrypt_query_param": reference,
            "aes_key": media::key_for_message(&key),
            "encrypt_type": 1,
        });
        Ok(match kind {
            Kind::Picture => json!({"type": ITEM_IMAGE, "image_item": {
                "media": block, "mid_size": sealed_len,
            }}),
            Kind::Video => json!({"type": ITEM_VIDEO, "video_item": {
                "media": block, "video_size": sealed_len, "play_length": 0, "video_md5": md5,
            }}),
            Kind::File => json!({"type": ITEM_FILE, "file_item": {
                "media": block, "file_name": name, "len": plain.len().to_string(),
            }}),
        })
    }

    /// POST the ciphertext; the CDN's answer is the reference for the message.
    /// Retried on the network and on 5xx, not on 4xx, which will not change.
    async fn put_on_cdn(&self, url: &str, sealed: Vec<u8>) -> Result<String> {
        let mut last = None;
        for attempt in 1..=3u64 {
            if attempt > 1 {
                tokio::time::sleep(Duration::from_secs(attempt)).await;
            }
            let response = match self
                .http
                .post(url)
                .timeout(CDN_TIMEOUT)
                .header("Content-Type", "application/octet-stream")
                .body(sealed.clone())
                .send()
                .await
            {
                Ok(response) => response,
                Err(e) => {
                    tracing::warn!("weixin: CDN upload (attempt {attempt}): {e}");
                    last = Some(anyhow::Error::new(e.without_url()));
                    continue;
                }
            };
            let status = response.status();
            let header = |name: &str| {
                response
                    .headers()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
            };
            if status.is_success() {
                return header("x-encrypted-param")
                    .filter(|p| !p.is_empty())
                    .context("WeChat's CDN took the file but gave no reference for it");
            }
            let why = header("x-error-message").unwrap_or_default();
            if status.is_client_error() {
                bail!("WeChat's CDN refused the file: HTTP {status} {why}");
            }
            last = Some(anyhow::anyhow!("WeChat's CDN answered HTTP {status} {why}"));
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("uploading to WeChat's CDN")))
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
    /// Files to fetch before the message is handed on.
    media: Vec<Wanted>,
    context_token: Option<String>,
    inbound: Inbound,
}

/// A picture, file or video named in a message, still on the CDN.
#[derive(Debug, Clone)]
struct Wanted {
    kind: Kind,
    /// The sender's file name; pictures and videos have none.
    name: String,
    /// Bytes as the message states them, or zero.
    size: u64,
    /// The item's `image_item`/`file_item`/`video_item`, for its `media` block.
    payload: Value,
}

/// What the person sent, as a prompt, and the files to fetch for it. `None`
/// for nothing at all.
///
/// A quote ("reply to" a message) is carried as a line above the words, so
/// the agent sees what was pointed at. A voice message is WeChat's own
/// transcript where there is one, said to be one.
fn inbound_kind(items: &[Value]) -> Option<(InboundKind, Vec<Wanted>)> {
    let mut words: Vec<String> = Vec::new();
    let mut wanted: Vec<Wanted> = Vec::new();
    let mut untranscribed = false;
    for item in items {
        let payload = |key: &str| item.get(key).cloned().unwrap_or(Value::Null);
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
                None => untranscribed = true,
            },
            Some(ITEM_IMAGE) => wanted.push(Wanted {
                kind: Kind::Picture,
                name: "picture.jpg".into(),
                size: 0,
                payload: payload("image_item"),
            }),
            Some(ITEM_VIDEO) => {
                let payload = payload("video_item");
                wanted.push(Wanted {
                    kind: Kind::Video,
                    name: "video.mp4".into(),
                    size: 0,
                    payload,
                })
            }
            Some(ITEM_FILE) => {
                let payload = payload("file_item");
                wanted.push(Wanted {
                    kind: Kind::File,
                    name: text_field(&payload, "file_name").unwrap_or_else(|| "file".into()),
                    // A string on the wire.
                    size: match payload.get("len") {
                        Some(Value::String(s)) => s.trim().parse().unwrap_or(0),
                        Some(Value::Number(n)) => n.as_u64().unwrap_or(0),
                        _ => 0,
                    },
                    payload,
                })
            }
            _ => {}
        }
    }
    if words.is_empty() && wanted.is_empty() {
        return untranscribed.then(|| {
            (
                InboundKind::Unsupported(
                    "WeChat did not transcribe that voice message, so it did not reach \
                     me. Try again, or type it."
                        .to_string(),
                ),
                Vec::new(),
            )
        });
    }
    if untranscribed {
        words.push("[They also sent a voice message WeChat did not transcribe.]".to_string());
    }
    Some((
        InboundKind::Text {
            text: words.join("\n\n"),
            files: Vec::new(),
        },
        wanted,
    ))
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
        .map(|c| {
            if c.is_ascii_alphanumeric() || "@._-".contains(c) {
                c
            } else {
                '_'
            }
        })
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
    let dir = path.parent().context("state path has no directory")?;
    crate::platform::create_dir_private(dir)?;
    let tmp = path.with_extension("json.tmp");
    let mut file = crate::platform::open_private_truncate(&tmp)?;
    file.write_all(serde_json::to_string(state)?.as_bytes())?;
    file.sync_all()?;
    drop(file);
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

    fn can_send_files(&self) -> bool {
        true
    }

    /// A picture or video shows inline; anything else arrives as a file to
    /// save. The caption goes first, as its own message: WeChat has no
    /// caption field.
    async fn send_file(&self, thread: &ThreadKey, path: &Path, caption: &str) -> Result<MessageId> {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file")
            .to_string();
        let plain = tokio::fs::read(path)
            .await
            .with_context(|| format!("reading {}", path.display()))?;
        if plain.is_empty() {
            bail!("{name} is empty");
        }
        let item = self.upload(&thread.chat_id, &name, &plain).await?;
        if !caption.trim().is_empty() {
            self.send(thread, caption).await?;
            tokio::time::sleep(BETWEEN_PARTS).await;
        }
        self.send_item(&thread.chat_id, item).await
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
            inbox_dir: dir.join("in"),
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
        let base = |from: &str| json!({"from_user_id": from, "message_type": 1, "item_list": [text("hi")]});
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

    fn words(items: &[Value]) -> String {
        match inbound_kind(items).unwrap().0 {
            InboundKind::Text { text, .. } => text,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn quotes_and_voice_read_as_words() {
        let quoted_reply = json!({"type": ITEM_TEXT, "text_item": {"text": "yes, that one"},
            "ref_msg": {"title": "", "message_item": text("Deploy   the\nbuild?")}});
        assert_eq!(
            words(&[quoted_reply]),
            "> Deploy the build?\n\nyes, that one"
        );

        let voice = json!({"type": ITEM_VOICE, "voice_item": {"text": "打开浏览器"}});
        assert!(words(&[voice]).ends_with("打开浏览器"));

        let silent = json!({"type": ITEM_VOICE, "voice_item": {}});
        assert!(matches!(
            inbound_kind(std::slice::from_ref(&silent)),
            Some((InboundKind::Unsupported(_), _))
        ));
        assert!(words(&[text("listen"), silent]).contains("did not transcribe"));
        assert!(inbound_kind(&[]).is_none());
    }

    #[test]
    fn pictures_files_and_videos_are_fetched_words_or_not() {
        let picture =
            json!({"type": ITEM_IMAGE, "image_item": {"media": {"encrypt_query_param": "p"}}});
        let file =
            json!({"type": ITEM_FILE, "file_item": {"file_name": "report.pdf", "len": "2048"}});
        let video = json!({"type": ITEM_VIDEO, "video_item": {}});

        let (kind, wanted) = inbound_kind(std::slice::from_ref(&picture)).unwrap();
        assert!(matches!(kind, InboundKind::Text { ref text, .. } if text.is_empty()));
        assert_eq!(wanted.len(), 1);
        assert_eq!(wanted[0].kind, Kind::Picture);
        assert_eq!(wanted[0].payload["media"]["encrypt_query_param"], "p");

        let (kind, wanted) = inbound_kind(&[text("what is in these"), file, video]).unwrap();
        assert!(matches!(kind, InboundKind::Text { ref text, .. } if text == "what is in these"));
        assert_eq!(
            wanted
                .iter()
                .map(|w| (w.kind, w.name.as_str(), w.size))
                .collect::<Vec<_>>(),
            [
                (Kind::File, "report.pdf", 2048),
                (Kind::Video, "video.mp4", 0)
            ]
        );
    }

    #[tokio::test]
    async fn a_file_too_big_is_said_not_fetched() {
        let dir = scratch("big");
        let wx = channel(&dir);
        let thread = ThreadKey {
            channel: CHANNEL,
            chat_id: "me@im.wechat".into(),
            topic_id: None,
            task_id: None,
        };
        let want = Wanted {
            kind: Kind::File,
            name: "huge.iso".into(),
            size: inbox::MAX_BYTES + 1,
            payload: json!({"media": {"encrypt_query_param": "p"}}),
        };
        let files = wx.fetch_all(&thread, &[want]).await;
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].name, "huge.iso");
        assert!(files[0].saved.as_ref().unwrap_err().contains("limit"));
        std::fs::remove_dir_all(&dir).ok();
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
        assert_eq!(
            kind(json!({"errcode": -2, "errmsg": "freq"})),
            Refusal::RateLimited
        );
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
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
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
