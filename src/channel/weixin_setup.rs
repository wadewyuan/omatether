//! WeChat QR login: a code scanned in WeChat binds a bot contact to this
//! machine and hands back its token.
//!
//! The steps are Tencent's (`src/auth/login-qr.ts` in
//! `@tencent-weixin/openclaw-weixin` 2.4.10): ask for a code, show it, then
//! long-poll its status. After the scan WeChat may show a number that has to
//! be typed here (`need_verifycode`), the poll may be moved to another host
//! (`scaned_but_redirect`), and a code expires after a few minutes and is
//! replaced, up to three times. The confirmation carries the bot's token and
//! id, the host to use from then on, and the id of the person who scanned —
//! the one person the channel then answers.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};

use super::weixin::{get, post, DEFAULT_BASE_URL};

/// `bot_type` Tencent's channel asks for.
const BOT_TYPE: &str = "3";
const STATUS_POLL: Duration = Duration::from_secs(35);
/// How many fresh codes are fetched after the first expires.
pub const MAX_REFRESHES: u32 = 3;

/// A code to scan: `qrcode` is the handle the status poll takes, `url` is what
/// the picture encodes (and what to open if it cannot be scanned).
#[derive(Debug, Clone)]
pub struct Code {
    pub qrcode: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Login {
    pub token: String,
    /// The bot's own id, `…@im.bot`.
    pub account_id: String,
    pub base_url: String,
    /// Who scanned: the WeChat user the bot will answer.
    pub user_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Status {
    Waiting,
    Scanned,
    /// WeChat is showing a number to type here.
    NeedsCode,
    /// The number was wrong too many times; start over with a new code.
    CodeBlocked,
    Expired,
    /// Keep polling, but at this host.
    Redirect(String),
    /// This bot is already bound to a token given in `local_token_list`.
    AlreadyBound,
    Confirmed(Login),
}

pub struct Client {
    http: reqwest::Client,
}

impl Client {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(15))
                .build()?,
        })
    }

    /// A new code. `known_tokens` are bots this machine already holds: the
    /// server answers [`Status::AlreadyBound`] rather than binding the same
    /// one twice.
    pub async fn code(&self, known_tokens: &[String]) -> Result<Code> {
        let resp = post(
            &self.http,
            DEFAULT_BASE_URL,
            &format!("ilink/bot/get_bot_qrcode?bot_type={BOT_TYPE}"),
            None,
            &json!({ "local_token_list": known_tokens }),
            Duration::from_secs(15),
        )
        .await
        .context("asking WeChat for a login code")?;
        let field = |name: &str| {
            resp.get(name)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let code = Code {
            qrcode: field("qrcode"),
            url: field("qrcode_img_content"),
        };
        if code.qrcode.is_empty() || code.url.is_empty() {
            bail!("WeChat answered without a login code: {resp}");
        }
        Ok(code)
    }

    /// Where the scan has got to. A network failure or a quiet poll reads as
    /// [`Status::Waiting`]: the caller is looping anyway.
    pub async fn status(&self, base_url: &str, code: &Code, verify: Option<&str>) -> Status {
        let mut endpoint = format!(
            "ilink/bot/get_qrcode_status?qrcode={}",
            urlencode(&code.qrcode)
        );
        if let Some(verify) = verify {
            endpoint.push_str(&format!("&verify_code={}", urlencode(verify)));
        }
        match get(&self.http, base_url, &endpoint, STATUS_POLL).await {
            Ok(resp) => parse_status(&resp),
            Err(e) => {
                tracing::debug!("weixin login status: {e:#}");
                Status::Waiting
            }
        }
    }
}

pub fn parse_status(resp: &Value) -> Status {
    let field = |name: &str| {
        resp.get(name)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    match field("status").as_deref() {
        Some("scaned") => Status::Scanned,
        Some("need_verifycode") => Status::NeedsCode,
        Some("verify_code_blocked") => Status::CodeBlocked,
        Some("expired") => Status::Expired,
        Some("binded_redirect") => Status::AlreadyBound,
        Some("scaned_but_redirect") => match field("redirect_host") {
            Some(host) => Status::Redirect(format!("https://{host}")),
            None => Status::Scanned,
        },
        Some("confirmed") => match (field("bot_token"), field("ilink_bot_id")) {
            (Some(token), Some(account_id)) => Status::Confirmed(Login {
                token,
                account_id,
                base_url: field("baseurl").unwrap_or_else(|| DEFAULT_BASE_URL.to_string()),
                user_id: field("ilink_user_id").unwrap_or_default(),
            }),
            // Confirmed without credentials: nothing to save, and waiting
            // will not produce them.
            _ => Status::Expired,
        },
        _ => Status::Waiting,
    }
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The code as a picture for a terminal.
pub fn terminal_qr(url: &str) -> Option<String> {
    let qr = qrcode::QrCode::new(url.as_bytes()).ok()?;
    Some(
        qr.render::<qrcode::render::unicode::Dense1x2>()
            .dark_color(qrcode::render::unicode::Dense1x2::Light)
            .light_color(qrcode::render::unicode::Dense1x2::Dark)
            .quiet_zone(true)
            .build(),
    )
}

/// The code as an SVG file, for when the terminal is not where the phone is:
/// send the picture to the phone and scan it from the album in WeChat.
pub fn svg_qr(url: &str) -> Result<String> {
    let qr = qrcode::QrCode::new(url.as_bytes())
        .map_err(|e| anyhow::anyhow!("encoding the login code: {e:?}"))?;
    Ok(qr
        .render::<qrcode::render::svg::Color>()
        .min_dimensions(480, 480)
        .quiet_zone(true)
        .build())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_read_as_tencent_spells_them() {
        assert_eq!(parse_status(&json!({"status": "wait"})), Status::Waiting);
        assert_eq!(parse_status(&json!({})), Status::Waiting);
        assert_eq!(parse_status(&json!({"status": "scaned"})), Status::Scanned);
        assert_eq!(
            parse_status(&json!({"status": "need_verifycode"})),
            Status::NeedsCode
        );
        assert_eq!(
            parse_status(&json!({"status": "scaned_but_redirect", "redirect_host": "sh.ilink"})),
            Status::Redirect("https://sh.ilink".into())
        );
        assert_eq!(
            parse_status(&json!({"status": "binded_redirect"})),
            Status::AlreadyBound
        );
        assert_eq!(
            parse_status(&json!({"status": "confirmed", "bot_token": "t",
                "ilink_bot_id": "b@im.bot", "ilink_user_id": "me@im.wechat"})),
            Status::Confirmed(Login {
                token: "t".into(),
                account_id: "b@im.bot".into(),
                base_url: DEFAULT_BASE_URL.into(),
                user_id: "me@im.wechat".into(),
            })
        );
        assert_eq!(
            parse_status(&json!({"status": "confirmed"})),
            Status::Expired,
            "no credentials to keep"
        );
    }

    #[test]
    fn codes_are_url_encoded() {
        assert_eq!(urlencode("a b+c/="), "a%20b%2Bc%2F%3D");
    }

    #[test]
    fn the_code_renders_both_ways() {
        let url = "https://liteapp.weixin.qq.com/q/abc?qrcode=123";
        assert!(terminal_qr(url).is_some());
        assert!(svg_qr(url).unwrap().starts_with("<?xml"));
    }
}
