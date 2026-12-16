//! WeChat's media CDN: how a picture or file gets in and out.
//!
//! Every file on `novac2c.cdn.weixin.qq.com` is AES-128-ECB with PKCS#7
//! padding, under a key that travels in the message beside the CDN reference.
//! Shapes follow Tencent's reference client (`@tencent-weixin/openclaw-weixin`)
//! as Hermes and cc-connect both implement it:
//!
//! * **In:** an item carries `media.encrypt_query_param` (or, rarely, a
//!   `full_url`) and a key. GET `{cdn}/download?encrypted_query_param=…`,
//!   decrypt. A picture's key may also sit beside the media block as a raw
//!   hex `aeskey`, which wins.
//! * **Out:** `getuploadurl` with the plaintext's size and MD5 and our key as
//!   hex; POST the ciphertext to the URL it returns; the CDN answers with the
//!   reference (`x-encrypted-param`) that goes in the message. The key goes in
//!   the message as base64 of the *hex string* — base64 of the raw bytes
//!   renders as a grey box.
//!
//! Pure functions here; the requests are in `weixin.rs`, next to the token.

use aes::Aes128;
use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit, generic_array::GenericArray};
use anyhow::{Context, Result, bail};
use base64::Engine as _;
use md5::Digest as _;
use serde_json::Value;

pub const CDN_BASE_URL: &str = "https://novac2c.cdn.weixin.qq.com/c2c";

/// `getuploadurl`'s `media_type`, which is not the same numbering as an
/// `item_list` entry's `type`.
pub const UPLOAD_IMAGE: i64 = 1;
pub const UPLOAD_VIDEO: i64 = 2;
pub const UPLOAD_FILE: i64 = 3;

/// Hosts a `full_url` may point at. Everything else is refused: the URL came
/// off the wire, and this process fetches it with the machine's network.
const FULL_URL_HOSTS: &[&str] = &[
    "novac2c.cdn.weixin.qq.com",
    "ilinkai.weixin.qq.com",
    "wx.qlogo.cn",
    "thirdwx.qlogo.cn",
    "res.wx.qq.com",
    "mmbiz.qpic.cn",
    "mmbiz.qlogo.cn",
];

pub type Key = [u8; 16];

pub fn encrypt(plaintext: &[u8], key: &Key) -> Vec<u8> {
    let cipher = Aes128::new(GenericArray::from_slice(key));
    let pad = 16 - plaintext.len() % 16;
    let mut out = Vec::with_capacity(plaintext.len() + pad);
    out.extend_from_slice(plaintext);
    out.extend(std::iter::repeat_n(pad as u8, pad));
    for block in out.as_chunks_mut::<16>().0 {
        cipher.encrypt_block(GenericArray::from_mut_slice(block));
    }
    out
}

/// Decrypt, and strip the padding when it is well formed. Hermes found
/// objects whose last block is not PKCS#7; those come back as they decrypt
/// rather than as an error, since the bytes are almost always still right.
pub fn decrypt(ciphertext: &[u8], key: &Key) -> Result<Vec<u8>> {
    if !ciphertext.len().is_multiple_of(16) {
        bail!(
            "the download is {} bytes, not whole AES blocks",
            ciphertext.len()
        );
    }
    let cipher = Aes128::new(GenericArray::from_slice(key));
    let mut out = ciphertext.to_vec();
    for block in out.as_chunks_mut::<16>().0 {
        cipher.decrypt_block(GenericArray::from_mut_slice(block));
    }
    if let Some(&pad) = out.last() {
        let pad = pad as usize;
        if (1..=16).contains(&pad) && out[out.len() - pad..].iter().all(|&b| b as usize == pad) {
            out.truncate(out.len() - pad);
        }
    }
    Ok(out)
}

/// What [`encrypt`] makes of `len` bytes.
pub fn padded_len(len: usize) -> usize {
    (len / 16 + 1) * 16
}

pub fn md5_hex(bytes: &[u8]) -> String {
    hex(&md5::Md5::digest(bytes))
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
}

/// A key as `sendmessage` wants it: base64 of the hex.
pub fn key_for_message(key: &Key) -> String {
    base64::engine::general_purpose::STANDARD.encode(hex(key))
}

/// A `media.aes_key` off the wire: base64 of either the 16 raw bytes or the
/// 32-character hex of them — both are seen.
pub fn parse_key(b64: &str) -> Result<Key> {
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(b64.trim())
        .context("aes_key is not base64")?;
    if let Ok(key) = Key::try_from(decoded.as_slice()) {
        return Ok(key);
    }
    std::str::from_utf8(&decoded)
        .ok()
        .and_then(parse_hex_key)
        .with_context(|| format!("aes_key is {} bytes, not a 16-byte key", decoded.len()))
}

pub fn parse_hex_key(text: &str) -> Option<Key> {
    Key::try_from(unhex(text.trim())?.as_slice()).ok()
}

/// Where one inbound item's bytes are.
#[derive(Debug, Clone, PartialEq)]
pub struct Source {
    pub url: String,
    pub key: Option<Key>,
}

/// Read an item's `media` block (and a picture's side `aeskey`).
pub fn source(cdn_base: &str, payload: &Value) -> Result<Source> {
    let media = payload.get("media").unwrap_or(&Value::Null);
    let field = |v: &Value, name: &str| {
        v.get(name)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let key = match field(payload, "aeskey").and_then(|h| parse_hex_key(&h)) {
        Some(key) => Some(key),
        None => field(media, "aes_key").map(|k| parse_key(&k)).transpose()?,
    };
    let url = if let Some(param) = field(media, "encrypt_query_param") {
        reqwest::Url::parse_with_params(
            &format!("{}/download", cdn_base.trim_end_matches('/')),
            [("encrypted_query_param", param)],
        )
        .context("building the download URL")?
        .to_string()
    } else if let Some(full) = field(media, "full_url") {
        let url = reqwest::Url::parse(&full).context("the media URL does not parse")?;
        let host = url.host_str().unwrap_or_default();
        if url.scheme() != "https" && url.scheme() != "http" || !FULL_URL_HOSTS.contains(&host) {
            bail!("the media URL points at {host}, which is not WeChat's CDN");
        }
        full
    } else {
        bail!("it came without a download reference");
    };
    Ok(Source { url, key })
}

/// What to call a picture: WeChat sends no name, and an agent's file tools
/// go by the extension.
pub fn picture_name(bytes: &[u8]) -> (&'static str, &'static str) {
    if bytes.starts_with(b"\x89PNG") {
        ("picture.png", "image/png")
    } else if bytes.starts_with(b"GIF8") {
        ("picture.gif", "image/gif")
    } else if bytes.len() > 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        ("picture.webp", "image/webp")
    } else {
        ("picture.jpg", "image/jpeg")
    }
}

/// How an outbound file is sent: as a picture, a video, or a file.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind {
    Picture,
    Video,
    File,
}

pub fn kind_of(name: &str) -> Kind {
    let ext = name
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "jpg" | "jpeg" | "png" | "gif" | "webp" | "bmp" => Kind::Picture,
        // What WeChat plays inline. Anything else is a file to save.
        "mp4" | "mov" | "m4v" => Kind::Video,
        _ => Kind::File,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const KEY: Key = *b"0123456789abcdef";

    #[test]
    fn encryption_round_trips_and_pads_a_whole_block() {
        for len in [0, 1, 15, 16, 17, 1000] {
            let plain: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let sealed = encrypt(&plain, &KEY);
            assert_eq!(sealed.len(), padded_len(len));
            assert_eq!(decrypt(&sealed, &KEY).unwrap(), plain);
        }
        assert!(decrypt(&[0; 15], &KEY).is_err());
    }

    #[test]
    fn matches_a_known_aes_vector() {
        // FIPS-197 C.1: one block, no padding involved in the first 16 bytes.
        let key: Key = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f,
        ];
        let plain: Vec<u8> = (0..16).map(|i| (i * 0x11) as u8).collect();
        assert_eq!(
            hex(&encrypt(&plain, &key)[..16]),
            "69c4e0d86a7b0430d8cdb78070b4c55a"
        );
    }

    #[test]
    fn keys_arrive_raw_or_as_hex_and_leave_as_hex() {
        let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
        assert_eq!(parse_key(&b64(&KEY)).unwrap(), KEY);
        assert_eq!(parse_key(&b64(hex(&KEY).as_bytes())).unwrap(), KEY);
        assert!(parse_key(&b64(b"short")).is_err());
        assert_eq!(parse_key(&key_for_message(&KEY)).unwrap(), KEY);
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
    }

    #[test]
    fn a_source_prefers_the_cdn_reference_and_a_pictures_side_key() {
        let item = json!({
            "aeskey": hex(&KEY),
            "media": {"encrypt_query_param": "a+b/c=", "aes_key": "bm90IHVzZWQ="},
        });
        let source = source(CDN_BASE_URL, &item).unwrap();
        assert_eq!(source.key, Some(KEY));
        assert_eq!(
            source.url,
            "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param=a%2Bb%2Fc%3D"
        );

        let elsewhere = json!({"media": {"full_url": "https://evil.example/x"}});
        assert!(super::source(CDN_BASE_URL, &elsewhere).is_err());
        let cdn = json!({"media": {"full_url": "https://mmbiz.qpic.cn/x.jpg"}});
        assert_eq!(super::source(CDN_BASE_URL, &cdn).unwrap().key, None);
        assert!(super::source(CDN_BASE_URL, &json!({})).is_err());
    }

    #[test]
    fn pictures_are_named_by_their_bytes_and_files_sent_by_their_name() {
        assert_eq!(picture_name(b"\x89PNG\r\n").0, "picture.png");
        assert_eq!(picture_name(b"RIFF\0\0\0\0WEBPVP8 ").0, "picture.webp");
        assert_eq!(picture_name(b"\xff\xd8\xff").0, "picture.jpg");
        assert_eq!(kind_of("shot.PNG"), Kind::Picture);
        assert_eq!(kind_of("clip.mp4"), Kind::Video);
        assert_eq!(kind_of("report.pdf"), Kind::File);
        assert_eq!(kind_of("Makefile"), Kind::File);
    }
}
