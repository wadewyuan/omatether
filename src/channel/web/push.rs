//! Web Push: a notification on the phone when a turn finishes or a question
//! is waiting, while the page is closed or in the background.
//!
//! Written on `ring` rather than a push crate: the whole of it is VAPID (an
//! ES256 JWT, RFC 8292) and the `aes128gcm` payload encryption (RFC 8291 over
//! RFC 8188), and `ring` already has every primitive — the crates on offer
//! bring OpenSSL or a second HTTP stack with them.
//!
//! **What leaves this machine.** The notification goes through the browser
//! vendor's push service (Apple's, for an iPhone), because that is the only
//! way to wake a phone. The payload is encrypted to a key only the phone
//! holds, so the service sees that a notification was sent, when, and to
//! which subscription — not what it says. It says a short preview of the
//! reply, which is the point of it.
//!
//! **Endpoints are allowlisted** to the push services browsers actually use.
//! A subscription is a URL this machine will POST to; without the list, a
//! paired page could point that at anything reachable from here.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
use serde::{Deserialize, Serialize};

/// Who the push services can contact about this sender. Apple rejects a JWT
/// without one; the project page names the software, not the person.
const SUBJECT: &str = "https://github.com/wadewyuan/omatether";

/// How long a push service holds a notification for a phone that is off.
const TTL_SECONDS: u64 = 24 * 3600;

/// Hosts a subscription may point at: Apple, Google, Mozilla, Microsoft.
const PUSH_HOSTS: &[&str] = &[
    "push.apple.com",
    "fcm.googleapis.com",
    "android.googleapis.com",
    "push.services.mozilla.com",
    "notify.windows.com",
];

/// One device's subscription, as the browser's `PushSubscription.toJSON()`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Subscription {
    pub device: String,
    pub endpoint: String,
    /// The browser's P-256 public key, base64url, 65 bytes uncompressed.
    pub p256dh: String,
    /// The browser's 16-byte auth secret, base64url.
    pub auth: String,
}

pub struct Push {
    vapid: EcdsaKeyPair,
    file: PathBuf,
    subs: Mutex<Vec<Subscription>>,
    http: reqwest::Client,
}

pub enum Sent {
    Ok,
    /// The push service says this subscription is gone; forget it.
    Gone,
}

impl Push {
    /// The VAPID key from `key_file` (made on first use) and the stored
    /// subscriptions from `subs_file`.
    pub fn load(key_file: &Path, subs_file: &Path) -> Result<Self> {
        let rng = SystemRandom::new();
        let pkcs8 = match std::fs::read(key_file) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let doc = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
                    .map_err(|_| anyhow::anyhow!("generating the push key"))?;
                let text = B64.encode(doc.as_ref());
                crate::mcp_keys::write_private(key_file, &text)?;
                doc.as_ref().to_vec()
            }
            Err(e) => return Err(e).with_context(|| format!("reading {}", key_file.display())),
        };
        // Stored as base64 text, so it is a plain line like the other files.
        let pkcs8 = B64
            .decode(String::from_utf8_lossy(&pkcs8).trim())
            .unwrap_or(pkcs8);
        let vapid = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &pkcs8, &rng)
            .map_err(|e| {
                anyhow::anyhow!("the push key in {} is not usable: {e}", key_file.display())
            })?;
        let subs = match std::fs::read_to_string(subs_file) {
            Ok(text) => serde_json::from_str(&text).unwrap_or_default(),
            Err(_) => Vec::new(),
        };
        Ok(Self {
            vapid,
            file: subs_file.to_path_buf(),
            subs: Mutex::new(subs),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .build()?,
        })
    }

    /// The application server key the page subscribes with.
    pub fn public_key(&self) -> String {
        B64.encode(self.vapid.public_key().as_ref())
    }

    /// Keep `sub`, replacing any earlier one with the same endpoint.
    pub fn subscribe(&self, sub: Subscription) -> Result<()> {
        check_endpoint(&sub.endpoint)?;
        let p256dh = B64.decode(&sub.p256dh).context("p256dh is not base64url")?;
        let auth = B64.decode(&sub.auth).context("auth is not base64url")?;
        if p256dh.len() != 65 || p256dh[0] != 4 || auth.len() != 16 {
            bail!("not a P-256 push subscription");
        }
        let mut subs = self.subs.lock().unwrap();
        subs.retain(|s| s.endpoint != sub.endpoint);
        subs.push(sub);
        self.save(&subs)
    }

    pub fn unsubscribe(&self, endpoint: &str) -> Result<()> {
        let mut subs = self.subs.lock().unwrap();
        subs.retain(|s| s.endpoint != endpoint);
        self.save(&subs)
    }

    pub fn subscriptions(&self) -> Vec<Subscription> {
        self.subs.lock().unwrap().clone()
    }

    fn save(&self, subs: &[Subscription]) -> Result<()> {
        crate::mcp_keys::write_private(&self.file, &serde_json::to_string(subs)?)
    }

    /// Send `payload` to one subscription.
    pub async fn send(&self, sub: &Subscription, payload: &[u8]) -> Result<Sent> {
        check_endpoint(&sub.endpoint)?;
        let body = encrypt(&B64.decode(&sub.p256dh)?, &B64.decode(&sub.auth)?, payload)?;
        let jwt = self.jwt(&audience(&sub.endpoint)?)?;
        let response = self
            .http
            .post(&sub.endpoint)
            .header("TTL", TTL_SECONDS.to_string())
            .header("Urgency", "high")
            .header("Content-Encoding", "aes128gcm")
            .header("Content-Type", "application/octet-stream")
            .header(
                "Authorization",
                format!("vapid t={jwt}, k={}", self.public_key()),
            )
            .body(body)
            .send()
            .await
            .map_err(|e| e.without_url())
            .context("reaching the push service")?;
        let status = response.status();
        if status.is_success() {
            return Ok(Sent::Ok);
        }
        if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::GONE {
            return Ok(Sent::Gone);
        }
        let text = response.text().await.unwrap_or_default();
        bail!("push service answered {status}: {}", text.trim());
    }

    /// The VAPID JWT for one push service origin, good for twelve hours.
    fn jwt(&self, aud: &str) -> Result<String> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        let header = B64.encode(br#"{"typ":"JWT","alg":"ES256"}"#);
        let claims = B64.encode(
            serde_json::json!({ "aud": aud, "exp": now + 12 * 3600, "sub": SUBJECT }).to_string(),
        );
        let signing_input = format!("{header}.{claims}");
        let signature = self
            .vapid
            .sign(&SystemRandom::new(), signing_input.as_bytes())
            .map_err(|_| anyhow::anyhow!("signing the push token"))?;
        Ok(format!(
            "{signing_input}.{}",
            B64.encode(signature.as_ref())
        ))
    }
}

fn check_endpoint(endpoint: &str) -> Result<()> {
    let url = reqwest::Url::parse(endpoint).context("the push endpoint is not a URL")?;
    let host = url.host_str().unwrap_or_default();
    let known = PUSH_HOSTS
        .iter()
        .any(|h| host == *h || host.ends_with(&format!(".{h}")));
    if url.scheme() != "https" || !known {
        bail!("{host} is not a push service this server sends to");
    }
    Ok(())
}

/// The origin a VAPID token is for: the push service's, not ours.
fn audience(endpoint: &str) -> Result<String> {
    let url = reqwest::Url::parse(endpoint)?;
    Ok(url.origin().ascii_serialization())
}

// ---- RFC 8291: message encryption for Web Push ----------------------------------

struct Len(usize);

impl ring::hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

fn hkdf(salt: &[u8], ikm: &[u8], info: &[u8], len: usize) -> Result<Vec<u8>> {
    let prk = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, salt).extract(ikm);
    let mut out = vec![0u8; len];
    prk.expand(&[info], Len(len))
        .and_then(|okm| okm.fill(&mut out))
        .map_err(|_| anyhow::anyhow!("HKDF"))?;
    Ok(out)
}

/// The content-encryption key and nonce, from the shared secret and salt.
fn derive(
    ecdh: &[u8],
    auth: &[u8],
    ua_public: &[u8],
    as_public: &[u8],
    salt: &[u8],
) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut key_info = b"WebPush: info\0".to_vec();
    key_info.extend_from_slice(ua_public);
    key_info.extend_from_slice(as_public);
    let ikm = hkdf(auth, ecdh, &key_info, 32)?;
    let cek = hkdf(salt, &ikm, b"Content-Encoding: aes128gcm\0", 16)?;
    let nonce = hkdf(salt, &ikm, b"Content-Encoding: nonce\0", 12)?;
    Ok((cek, nonce))
}

/// `payload` as one `aes128gcm` record, encrypted to the browser's key.
pub fn encrypt(ua_public: &[u8], auth: &[u8], payload: &[u8]) -> Result<Vec<u8>> {
    use ring::aead::{AES_128_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
    use ring::agreement::{ECDH_P256, EphemeralPrivateKey, UnparsedPublicKey, agree_ephemeral};

    if payload.len() > 3800 {
        bail!("a push payload is at most about 4 KB");
    }
    let rng = SystemRandom::new();
    let private = EphemeralPrivateKey::generate(&ECDH_P256, &rng)
        .map_err(|_| anyhow::anyhow!("generating a push key"))?;
    let as_public = private
        .compute_public_key()
        .map_err(|_| anyhow::anyhow!("push key"))?
        .as_ref()
        .to_vec();
    let ecdh = agree_ephemeral(
        private,
        &UnparsedPublicKey::new(&ECDH_P256, ua_public),
        |s| s.to_vec(),
    )
    .map_err(|_| anyhow::anyhow!("the subscription's key is not a P-256 point"))?;

    let mut salt = [0u8; 16];
    rng.fill(&mut salt).map_err(|_| anyhow::anyhow!("random"))?;
    let (cek, nonce) = derive(&ecdh, auth, ua_public, &as_public, &salt)?;

    // One record, so the delimiter is 2 ("last record") and no padding.
    let mut record = payload.to_vec();
    record.push(2);
    let key =
        LessSafeKey::new(UnboundKey::new(&AES_128_GCM, &cek).map_err(|_| anyhow::anyhow!("key"))?);
    let nonce = Nonce::try_assume_unique_for_key(&nonce).map_err(|_| anyhow::anyhow!("nonce"))?;
    key.seal_in_place_append_tag(nonce, Aad::empty(), &mut record)
        .map_err(|_| anyhow::anyhow!("encrypting the push payload"))?;

    let mut out = Vec::with_capacity(86 + record.len());
    out.extend_from_slice(&salt);
    out.extend_from_slice(&4096u32.to_be_bytes());
    out.push(as_public.len() as u8);
    out.extend_from_slice(&as_public);
    out.extend_from_slice(&record);
    Ok(out)
}

/// The notification for whatever the chat ended on, as the service worker
/// reads it: a title, a body, and a tag so a newer one replaces an older one.
pub fn payload(title: &str, body: &str) -> Vec<u8> {
    let body: String = body.chars().take(240).collect();
    serde_json::json!({ "title": title, "body": body, "tag": "omatether" })
        .to_string()
        .into_bytes()
}

/// HTML from the renderer, as one line of plain text for a notification.
pub fn plain_text(html: &str) -> String {
    let mut out = String::new();
    let mut in_tag = false;
    for c in html.chars() {
        match c {
            '<' => in_tag = true,
            '>' => in_tag = false,
            c if !in_tag => out.push(c),
            _ => {}
        }
    }
    let out = out
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&amp;", "&");
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::aead::{AES_128_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
    use ring::agreement::{ECDH_P256, EphemeralPrivateKey, UnparsedPublicKey, agree_ephemeral};

    /// Decrypt as a browser would, with the receiving side's private key.
    fn decrypt(
        receiver: EphemeralPrivateKey,
        ua_public: &[u8],
        auth: &[u8],
        body: &[u8],
    ) -> Vec<u8> {
        let salt = &body[..16];
        assert_eq!(u32::from_be_bytes(body[16..20].try_into().unwrap()), 4096);
        let idlen = body[20] as usize;
        let as_public = &body[21..21 + idlen];
        let ecdh = agree_ephemeral(
            receiver,
            &UnparsedPublicKey::new(&ECDH_P256, as_public),
            |s| s.to_vec(),
        )
        .unwrap();
        let (cek, nonce) = derive(&ecdh, auth, ua_public, as_public, salt).unwrap();
        let key = LessSafeKey::new(UnboundKey::new(&AES_128_GCM, &cek).unwrap());
        let mut record = body[21 + idlen..].to_vec();
        let plain = key
            .open_in_place(
                Nonce::try_assume_unique_for_key(&nonce).unwrap(),
                Aad::empty(),
                &mut record,
            )
            .unwrap()
            .to_vec();
        assert_eq!(plain.last(), Some(&2), "last-record delimiter");
        plain[..plain.len() - 1].to_vec()
    }

    #[test]
    fn a_payload_decrypts_with_the_browsers_key_and_only_that() {
        let rng = SystemRandom::new();
        let receiver = EphemeralPrivateKey::generate(&ECDH_P256, &rng).unwrap();
        let ua_public = receiver.compute_public_key().unwrap().as_ref().to_vec();
        let auth = [7u8; 16];
        let body = encrypt(&ua_public, &auth, b"turn finished").unwrap();
        assert!(!body.windows(4).any(|w| w == b"turn"), "not in the clear");
        assert_eq!(
            decrypt(receiver, &ua_public, &auth, &body),
            b"turn finished"
        );
    }

    /// RFC 8291 Appendix A: the worked example's keys give its CEK and
    /// nonce. The round trip above decrypts with this same `derive`, so only
    /// a known answer catches a mistake in it.
    #[test]
    fn key_derivation_matches_rfc_8291() {
        use base64::Engine as _;
        let b64 = |s: &str| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(s)
                .unwrap()
        };
        let ecdh = b64("kyrL1jIIOHEzg3sM2ZWRHDRB62YACZhhSlknJ672kSs");
        let auth = b64("BTBZMqHH6r4Tts7J_aSIgg");
        let ua_public = b64(
            "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
        );
        let as_public = b64(
            "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8",
        );
        let salt = b64("DGv6ra1nlYgDCS1FRnbzlw");
        let (cek, nonce) = derive(&ecdh, &auth, &ua_public, &as_public, &salt).unwrap();
        assert_eq!(cek.as_slice(), b64("oIhVW04MRdy2XN9CiKLxTg").as_slice());
        assert_eq!(nonce.as_slice(), b64("4h_95klXJ5E_qnoN").as_slice());
    }

    #[test]
    fn the_vapid_token_verifies_against_the_public_key() {
        let dir = std::env::temp_dir().join(format!("omt-push-{}", uuid::Uuid::new_v4()));
        let push = Push::load(&dir.join("vapid.key"), &dir.join("subs.json")).unwrap();
        let again = Push::load(&dir.join("vapid.key"), &dir.join("subs.json")).unwrap();
        assert_eq!(push.public_key(), again.public_key(), "the key is kept");

        let jwt = push.jwt("https://web.push.apple.com").unwrap();
        let (input, sig) = jwt.rsplit_once('.').unwrap();
        let public = B64.decode(push.public_key()).unwrap();
        ring::signature::UnparsedPublicKey::new(&ring::signature::ECDSA_P256_SHA256_FIXED, &public)
            .verify(input.as_bytes(), &B64.decode(sig).unwrap())
            .unwrap();
        let claims: serde_json::Value =
            serde_json::from_slice(&B64.decode(input.split('.').nth(1).unwrap()).unwrap()).unwrap();
        assert_eq!(claims["aud"], "https://web.push.apple.com");
        assert_eq!(claims["sub"], SUBJECT);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(dir.join("vapid.key"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn only_real_push_services_are_accepted_as_endpoints() {
        assert!(check_endpoint("https://web.push.apple.com/QGx").is_ok());
        assert!(check_endpoint("https://fcm.googleapis.com/fcm/send/x").is_ok());
        assert!(check_endpoint("https://updates.push.services.mozilla.com/wpush/v2/x").is_ok());
        assert!(check_endpoint("http://web.push.apple.com/x").is_err());
        assert!(check_endpoint("https://evil.example/web.push.apple.com").is_err());
        assert!(check_endpoint("https://push.apple.com.evil.example/x").is_err());
        assert!(check_endpoint("https://192.168.1.1/x").is_err());
        assert_eq!(
            audience("https://web.push.apple.com/QGx?a=1").unwrap(),
            "https://web.push.apple.com"
        );
    }

    #[test]
    fn a_notification_reads_as_plain_text() {
        assert_eq!(
            plain_text("<b>Done</b> — see <code>a &lt; b</code>\n• next"),
            "Done — see a < b • next"
        );
    }
}
