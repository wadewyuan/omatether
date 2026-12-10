//! Tailscale: which addresses are on the tailnet, where its CLI lives, and
//! listening on this machine's tailnet addresses. Shared by the MCP and web
//! channels, which both offer a `tailnet` mode.

use std::net::{IpAddr, SocketAddr};
use std::path::Path;

use anyhow::{Context, Result, bail};

/// Whether an address is one Tailscale hands out: 100.64.0.0/10, or its
/// IPv6 range fd7a:115c:a1e0::/48.
pub fn in_tailnet(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, ..] = v4.octets();
            a == 100 && (64..128).contains(&b)
        }
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => in_tailnet(IpAddr::V4(v4)),
            None => {
                let s = v6.segments();
                s[0] == 0xfd7a && s[1] == 0x115c && s[2] == 0xa1e0
            }
        },
    }
}

/// The Tailscale CLI. On Linux and with Homebrew's `tailscale` it is on
/// `PATH`. The macOS apps keep it inside the bundle, and the Windows installer
/// puts it under `Program Files\Tailscale\tailscale.exe`.
pub fn tailscale() -> tokio::process::Command {
    crate::platform::tokio_command(tailscale_program(
        crate::agent::on_path("tailscale"),
        Path::new(APP_CLI).is_file(),
    ))
}

pub fn tailscale_std() -> std::process::Command {
    crate::platform::std_command(tailscale_program(
        crate::agent::on_path("tailscale"),
        Path::new(APP_CLI).is_file(),
    ))
}

#[cfg(not(windows))]
const APP_CLI: &str = "/Applications/Tailscale.app/Contents/MacOS/Tailscale";
#[cfg(windows)]
const APP_CLI: &str = r"C:\Program Files\Tailscale\tailscale.exe";

/// Whether this machine has a Tailscale CLI at all, on `PATH` or in the app.
pub fn tailscale_installed() -> bool {
    crate::agent::on_path("tailscale") || Path::new(APP_CLI).is_file()
}

fn tailscale_program(on_path: bool, app_cli: bool) -> &'static str {
    if !on_path && app_cli {
        APP_CLI
    } else {
        "tailscale"
    }
}

/// Listen on every Tailscale address this machine has.
pub async fn bind(port: u16) -> Result<Vec<tokio::net::TcpListener>> {
    let mut addresses = Vec::new();
    for family in ["-4", "-6"] {
        let output = tailscale()
            .args(["ip", family])
            .output()
            .await
            .context("running `tailscale ip`")?;
        if output.status.success() {
            addresses.extend(
                String::from_utf8_lossy(&output.stdout)
                    .lines()
                    .filter_map(|line| line.trim().parse::<IpAddr>().ok())
                    .filter(|ip| in_tailnet(*ip)),
            );
        }
    }
    if addresses.is_empty() {
        bail!("Tailscale has no address yet — is it up?");
    }

    let mut listeners = Vec::new();
    let mut last_error = None;
    for ip in addresses {
        match tokio::net::TcpListener::bind(SocketAddr::new(ip, port)).await {
            Ok(listener) => listeners.push(listener),
            Err(e) => last_error = Some(anyhow::anyhow!("binding {ip}:{port}: {e}")),
        }
    }
    match (listeners.is_empty(), last_error) {
        (true, Some(e)) => Err(e),
        _ => Ok(listeners),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_macos_app_cli_is_used_only_when_nothing_is_on_path() {
        assert_eq!(tailscale_program(true, true), "tailscale");
        assert_eq!(tailscale_program(true, false), "tailscale");
        assert_eq!(tailscale_program(false, true), APP_CLI);
        // Neither: the spawn fails naming `tailscale`, which is the thing to install.
        assert_eq!(tailscale_program(false, false), "tailscale");
    }

    #[test]
    fn only_tailscale_addresses_are_in_the_tailnet() {
        for ok in [
            "100.64.0.1",
            "100.89.169.35",
            "100.127.255.254",
            "fd7a:115c:a1e0::1",
            "::ffff:100.90.1.1",
        ] {
            assert!(in_tailnet(ok.parse().unwrap()), "{ok}");
        }
        for no in [
            "100.63.255.255",
            "100.128.0.1",
            "192.168.1.10",
            "127.0.0.1",
            "10.0.0.1",
            "::1",
            "fd7a:115c:a1e1::1",
        ] {
            assert!(!in_tailnet(no.parse().unwrap()), "{no}");
        }
    }
}
