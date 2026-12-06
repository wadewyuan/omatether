//! HTTPS for the web channel: omatether's own certificate authority.
//!
//! **Why a CA and not a self-signed certificate.** A phone browser will let a
//! person tap through the warning on a self-signed page, but iOS still refuses
//! the WebSocket under it, and a page with a certificate error does not count
//! as a secure context: no home-screen app, no service worker, no Web Push.
//! So the phone installs this CA once, and every certificate after that is
//! trusted.
//!
//! **Why not encrypt inside the page over plain HTTP.** A browser turns off
//! `crypto.subtle` on an insecure page, and anyone on the Wi-Fi can rewrite
//! the page itself and take the key. It would look secure and not be.
//!
//! **The CA is name-constrained**, so it cannot vouch for any public site:
//! only private and Tailscale addresses, `.local`, `.ts.net`, `localhost` and
//! this machine's own name. Installing a CA on a phone means trusting whoever
//! holds its key, and this is what limits that to this bridge if
//! `~/.config/omatether/web/ca.key` ever leaks.
//!
//! **A leaf per local address, made on demand.** The certificate a connection
//! gets names the address it arrived on, so a DHCP lease that changes while
//! `serve` runs does not break HTTPS. Leaves are cached and remade weekly.

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rcgen::{
    BasicConstraints, CertificateParams, CidrSubnet, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, GeneralSubtree, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    NameConstraints, SanType,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use time::OffsetDateTime;

/// How long a leaf is cached before it is made again.
const LEAF_REFRESH: Duration = Duration::from_secs(7 * 24 * 3600);

/// A leaf's lifetime. Apple refuses a TLS certificate valid for longer than
/// 825 days even from a CA the user installed; this stays well inside it.
const LEAF_DAYS: i64 = 390;

const CA_YEARS: i64 = 10;

pub struct Tls {
    issuer: Issuer<'static, KeyPair>,
    ca_der: CertificateDer<'static>,
    leaf_key: KeyPair,
    /// Extra DNS names every leaf carries: `<host>.local`, the MagicDNS name.
    names: Vec<String>,
    leaves: Mutex<HashMap<IpAddr, (Instant, Arc<rustls::ServerConfig>)>>,
}

/// The directory the CA lives in.
pub fn default_dir() -> PathBuf {
    crate::mcp_keys::default_path()
        .parent()
        .map(|p| p.join("web"))
        .unwrap_or_else(|| PathBuf::from("web"))
}

pub fn ca_cert_path(dir: &Path) -> PathBuf {
    dir.join("ca.crt")
}

impl Tls {
    /// Load the CA from `dir`, making it on first use.
    pub fn load_or_create(dir: &Path, names: Vec<String>) -> Result<Self> {
        let (issuer, ca_der) = load_or_create_ca(dir)?;
        let leaf_key = KeyPair::generate().context("generating the TLS key")?;
        Ok(Self {
            issuer,
            ca_der,
            leaf_key,
            names,
            leaves: Mutex::new(HashMap::new()),
        })
    }

    /// The CA certificate, DER, as a phone installs it.
    pub fn ca_der(&self) -> &[u8] {
        self.ca_der.as_ref()
    }

    /// SHA-256 of the CA certificate, as iOS shows it under "More Details".
    pub fn fingerprint(&self) -> String {
        fingerprint(self.ca_der.as_ref())
    }

    /// The server config for a connection that arrived on `local`.
    pub fn config_for(&self, local: IpAddr) -> Result<Arc<rustls::ServerConfig>> {
        let local = canonical(local);
        let mut leaves = self.leaves.lock().unwrap();
        if let Some((made, config)) = leaves.get(&local) {
            if made.elapsed() < LEAF_REFRESH {
                return Ok(config.clone());
            }
        }
        let config = Arc::new(self.server_config(local)?);
        leaves.insert(local, (Instant::now(), config.clone()));
        Ok(config)
    }

    fn server_config(&self, local: IpAddr) -> Result<rustls::ServerConfig> {
        let leaf = self.leaf(local)?;
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.leaf_key.serialize_der()));
        // Deprecated in rustls 0.23.48 for lacking post-quantum key exchange.
        // ring is kept on purpose: aws-lc-rs needs cmake and a C toolchain
        // at build time, and this server only ever talks to the owner's
        // paired devices on the LAN or tailnet.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .context("TLS protocol versions")?
            .with_no_client_auth()
            .with_single_cert(vec![leaf, self.ca_der.clone()], key)
            .context("building the TLS config")?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(config)
    }

    fn leaf(&self, local: IpAddr) -> Result<CertificateDer<'static>> {
        let mut params = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        // Not a hostname on purpose: some verifiers check a hostname-shaped
        // CN against the CA's name constraints.
        dn.push(DnType::CommonName, "omatether web");
        params.distinguished_name = dn;
        params.subject_alt_names = vec![SanType::IpAddress(local)];
        for name in &self.names {
            if let Ok(name) = name.clone().try_into() {
                params.subject_alt_names.push(SanType::DnsName(name));
            }
        }
        let now = OffsetDateTime::now_utc();
        params.not_before = now - time::Duration::hours(1);
        params.not_after = now + time::Duration::days(LEAF_DAYS);
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.use_authority_key_identifier_extension = true;
        let cert = params
            .signed_by(&self.leaf_key, &self.issuer)
            .context("signing the TLS certificate")?;
        Ok(cert.der().clone())
    }
}

/// The CA at `dir`, made there if absent: `ca.key` (0600) and `ca.crt`.
pub fn load_or_create_ca(
    dir: &Path,
) -> Result<(Issuer<'static, KeyPair>, CertificateDer<'static>)> {
    let key_path = dir.join("ca.key");
    let cert_path = ca_cert_path(dir);
    if key_path.exists() && cert_path.exists() {
        let key_pem = std::fs::read_to_string(&key_path)
            .with_context(|| format!("reading {}", key_path.display()))?;
        let cert_pem = std::fs::read_to_string(&cert_path)
            .with_context(|| format!("reading {}", cert_path.display()))?;
        let key = KeyPair::from_pem(&key_pem).context("parsing the web CA key")?;
        let der = pem_to_der(&cert_pem).context("parsing the web CA certificate")?;
        let issuer =
            Issuer::from_ca_cert_der(&der, key).context("reading the web CA certificate")?;
        return Ok((issuer, der));
    }

    let key = KeyPair::generate().context("generating the CA key")?;
    let params = ca_params(&crate::core::hostname());
    let cert = params.self_signed(&key).context("signing the CA")?;
    write_private(&key_path, &key.serialize_pem())?;
    write_private(&cert_path, &cert.pem())?;
    tracing::info!("web: made a certificate authority in {}", dir.display());
    let der = cert.der().clone();
    Ok((Issuer::new(params, key), der))
}

fn ca_params(host: &str) -> CertificateParams {
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, format!("omatether on {host}"));
    dn.push(DnType::OrganizationName, "omatether");
    params.distinguished_name = dn;
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let now = OffsetDateTime::now_utc();
    params.not_before = now - time::Duration::days(1);
    params.not_after = now + time::Duration::days(365 * CA_YEARS);

    let mut permitted: Vec<GeneralSubtree> = [
        ([10, 0, 0, 0], 8),
        ([172, 16, 0, 0], 12),
        ([192, 168, 0, 0], 16),
        ([100, 64, 0, 0], 10),
        ([169, 254, 0, 0], 16),
        ([127, 0, 0, 0], 8),
    ]
    .into_iter()
    .map(|(addr, prefix)| GeneralSubtree::IpAddress(CidrSubnet::from_v4_prefix(addr, prefix)))
    .collect();
    for (addr, prefix) in [
        ("fc00::", 7),  // unique local, Tailscale's fd7a:115c:a1e0::/48 included
        ("fe80::", 10), // link local
        ("::1", 128),
    ] {
        let addr: std::net::Ipv6Addr = addr.parse().unwrap();
        permitted.push(GeneralSubtree::IpAddress(CidrSubnet::from_v6_prefix(
            addr.octets(),
            prefix,
        )));
    }
    let mut names = vec![
        "local".to_string(),
        "ts.net".to_string(),
        "localhost".to_string(),
    ];
    let host = host.trim().to_ascii_lowercase();
    if !host.is_empty() && !host.contains('.') && host != "localhost" {
        names.push(host);
    }
    permitted.extend(names.into_iter().map(GeneralSubtree::DnsName));
    params.name_constraints = Some(NameConstraints {
        permitted_subtrees: permitted,
        excluded_subtrees: Vec::new(),
    });
    params
}

/// The DNS names a leaf carries beside its address: `<host>.local`, and the
/// MagicDNS name when it is one the CA may vouch for.
pub fn leaf_names(host: &str, magic_dns: Option<&str>) -> Vec<String> {
    let mut names = Vec::new();
    let host = host.trim().to_ascii_lowercase();
    if !host.is_empty() && !host.contains('.') {
        names.push(format!("{host}.local"));
    }
    if let Some(dns) = magic_dns {
        let dns = dns.trim().trim_end_matches('.').to_ascii_lowercase();
        if dns.ends_with(".ts.net") {
            names.push(dns);
        }
    }
    names
}

/// An IPv4-mapped IPv6 address is the IPv4 one: a dual-stack listener reports
/// a phone on 192.168.1.20 as `::ffff:192.168.1.20`.
pub fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
        v4 => v4,
    }
}

pub fn fingerprint(der: &[u8]) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, der);
    digest
        .as_ref()
        .iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join(":")
}

fn pem_to_der(pem: &str) -> Result<CertificateDer<'static>> {
    use base64::Engine as _;
    let body: String = pem
        .lines()
        .filter(|l| !l.starts_with("-----"))
        .map(str::trim)
        .collect();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(body)
        .context("the certificate is not PEM")?;
    Ok(CertificateDer::from(bytes))
}

fn write_private(path: &Path, text: &str) -> Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
    let dir = path.parent().context("no directory")?;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("writing {}", path.display()))?
        .write_all(text.as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch() -> PathBuf {
        std::env::temp_dir().join(format!("omt-web-tls-{}", uuid::Uuid::new_v4()))
    }

    #[test]
    fn the_ca_is_made_once_and_kept() {
        let dir = scratch();
        let first = Tls::load_or_create(&dir, Vec::new()).unwrap();
        let second = Tls::load_or_create(&dir, Vec::new()).unwrap();
        assert_eq!(first.fingerprint(), second.fingerprint());

        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(dir.join("ca.key"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_leaf_names_the_address_it_was_asked_for_and_chains_to_the_ca() {
        let dir = scratch();
        let tls = Tls::load_or_create(&dir, leaf_names("box", None)).unwrap();
        let ip: IpAddr = "192.168.1.5".parse().unwrap();
        let der = tls.leaf(ip).unwrap();
        let (_, cert) = x509_parser::parse_x509_certificate(der.as_ref()).unwrap();
        let sans = cert.subject_alternative_name().unwrap().unwrap();
        let text = format!("{:?}", sans.value.general_names);
        assert!(
            text.contains("192") || text.contains("[192, 168, 1, 5]"),
            "{text}"
        );
        assert!(text.contains("box.local"), "{text}");

        let (_, ca) = x509_parser::parse_x509_certificate(tls.ca_der()).unwrap();
        assert_eq!(cert.issuer(), ca.subject());
        cert.verify_signature(Some(ca.public_key())).unwrap();
        assert!(
            ca.name_constraints().unwrap().is_some(),
            "the CA must be constrained"
        );

        // A mapped address gets the same leaf as the plain one.
        let mapped: IpAddr = "::ffff:192.168.1.5".parse().unwrap();
        assert_eq!(canonical(mapped), ip);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn only_a_tailnet_magic_dns_name_is_put_in_a_leaf() {
        assert_eq!(
            leaf_names("Box", Some("box.tail1234.ts.net.")),
            vec!["box.local", "box.tail1234.ts.net"]
        );
        assert_eq!(
            leaf_names("box", Some("box.example.com")),
            vec!["box.local"]
        );
    }
}
