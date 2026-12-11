//! The Windows half of `omatether setup`'s service step: a per-user Task
//! Scheduler job that runs at logon, the Windows counterpart of a systemd user
//! unit or macOS LaunchAgent.
//!
//! Why Task Scheduler instead of a Windows Service:
//!
//! - **Runs in the user's session with least privilege.** The task XML asks
//!   for `LeastPrivilege`, so the daemon sees `%USERPROFILE%`, `%APPDATA%`,
//!   `%LOCALAPPDATA%`, SSH keys, git config, and every coding agent's login.
//!   Registering it is a different question: `schtasks /Create` writes the
//!   system task store, and Windows refuses that unless the terminal is
//!   elevated. The running service does not need an administrator.
//! - **Credentials stay in `%APPDATA%\omatether\env`.** `serve` loads that
//!   file itself ([`crate::config::load_into_env`]), so nothing secret sits in
//!   the task XML.
//! - **Unlimited runtime and restart on failure.** Default Task Scheduler jobs
//!   are killed after 72 hours (`ExecutionTimeLimit`); setting `PT0S` keeps
//!   the bridge up indefinitely.
//!
//! XML rendering and parsing are plain functions tested on Linux and macOS too;
//! only [`install`] invokes `schtasks.exe`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::setup::{Prompter, SETTLE, same_file};

/// The scheduled task's name in Windows Task Scheduler.
pub const TASK_NAME: &str = "Omatether";

pub fn log_path(state_home: &Path) -> PathBuf {
    state_home.join("omatether").join("omatether.log")
}

/// Task Scheduler XML (v1.2) for `exe`.
pub fn render_task_xml(exe: &Path, home: &Path, log: &Path) -> String {
    let exe_str = xml_escape(&exe.display().to_string());
    let home_str = xml_escape(&home.display().to_string());
    let args_str = xml_escape(&format!(
        "serve --dir \"{}\" --log-file \"{}\"",
        home.display(),
        log.display()
    ));
    format!(
        r#"<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>omatether — coding agent over chat</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <IdleSettings>
      <StopOnIdleEnd>false</StopOnIdleEnd>
      <RestartOnIdle>false</RestartOnIdle>
    </IdleSettings>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>false</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <WakeToRun>false</WakeToRun>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>7</Priority>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{exe_str}</Command>
      <Arguments>{args_str}</Arguments>
      <WorkingDirectory>{home_str}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"#
    )
}

/// Extract `<Command>…</Command>` from exported Task Scheduler XML.
pub fn task_exe(xml: &str) -> Option<PathBuf> {
    let start = xml.find("<Command>")? + "<Command>".len();
    let rest = &xml[start..];
    let end = rest.find("</Command>")?;
    let raw = xml_unescape(rest[..end].trim());
    let cleaned = raw.trim_matches('"');
    (!cleaned.is_empty()).then(|| PathBuf::from(cleaned))
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn xml_unescape(text: &str) -> String {
    text.replace("&quot;", "\"")
        .replace("&gt;", ">")
        .replace("&lt;", "<")
        .replace("&amp;", "&")
}

/// Encode XML as UTF-16LE with BOM, which `schtasks /Create /XML` expects
/// whenever the declaration specifies `encoding="UTF-16"`.
pub fn encode_utf16le_bom(xml: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + xml.len() * 2);
    out.extend_from_slice(&[0xFF, 0xFE]);
    for unit in xml.encode_utf16() {
        out.extend_from_slice(&unit.to_le_bytes());
    }
    out
}

/// Register (or update) the `Omatether` scheduled task, start it, and verify
/// it stayed up.
pub async fn install(prompter: &mut Prompter) -> Result<()> {
    let home = crate::platform::home_dir().context("home directory is not set")?;
    let exe = std::env::current_exe().context("finding this binary")?;
    let exe = exe.canonicalize().unwrap_or(exe);
    // Strip Windows' extended-length `\\?\` prefix so Task Scheduler accepts the path.
    let exe = strip_verbatim_prefix(&exe);
    let log = log_path(&crate::platform::state_home());

    println!("\nService (Windows Task Scheduler):");

    let existing_xml = schtasks_output(&["/Query", "/TN", TASK_NAME, "/XML"])
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).into_owned());

    let mut need_register = true;
    if let Some(xml) = &existing_xml {
        match task_exe(xml) {
            Some(existing_exe) if same_file(&existing_exe, &exe) => {
                println!(
                    "  ✓ task {TASK_NAME} already runs {}",
                    existing_exe.display()
                );
                need_register = false;
            }
            Some(existing_exe) => {
                println!(
                    "  task {TASK_NAME} currently runs {}, not {}.",
                    existing_exe.display(),
                    exe.display()
                );
                if !prompter
                    .confirm("Update it to run this binary?", true)
                    .await?
                {
                    println!("  leaving the existing task as it is.");
                    return Ok(());
                }
            }
            None => {
                println!("  task {TASK_NAME} exists, replacing it with a fresh definition.");
            }
        }
    }

    if need_register {
        if let Some(parent) = log.parent() {
            crate::platform::create_dir_private(parent)?;
        }
        let xml = render_task_xml(&exe, &home, &log);
        let tmp = std::env::temp_dir().join(format!("omatether-task-{}.xml", std::process::id()));
        std::fs::write(&tmp, encode_utf16le_bom(&xml))
            .with_context(|| format!("writing {}", tmp.display()))?;
        let tmp_str = tmp.to_string_lossy().into_owned();
        let create = schtasks(&["/Create", "/TN", TASK_NAME, "/XML", &tmp_str, "/F"]);
        let _ = std::fs::remove_file(&tmp);
        create?;
        println!("  ✓ registered scheduled task {TASK_NAME} (starts at logon)");
    }

    // Stop any previous instance so it reloads the env file and new binary.
    let _ = schtasks_output(&["/End", "/TN", TASK_NAME]);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    schtasks(&["/Run", "/TN", TASK_NAME])?;

    tokio::time::sleep(SETTLE).await;
    let query = schtasks_output(&["/Query", "/TN", TASK_NAME, "/FO", "LIST"])?;
    let listing = String::from_utf8_lossy(&query.stdout);
    if !query.status.success() || !listing.to_ascii_lowercase().contains("running") {
        bail!(
            "task {TASK_NAME} did not stay running.\nCheck the log: {}",
            log.display()
        );
    }
    println!("  ✓ {TASK_NAME} is running (log: {})", log.display());
    Ok(())
}

fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    if let Some(stripped) = text.strip_prefix(r"\\?\") {
        PathBuf::from(stripped)
    } else {
        path.to_path_buf()
    }
}

fn schtasks_output(args: &[&str]) -> Result<std::process::Output> {
    crate::platform::std_command("schtasks")
        .args(args)
        .output()
        .with_context(|| format!("running schtasks {}", args.join(" ")))
}

fn schtasks(args: &[&str]) -> Result<()> {
    let out = schtasks_output(args)?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        bail!(
            "schtasks {} failed: {} {}",
            args.join(" "),
            stderr.trim(),
            stdout.trim()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_xml_renders_and_parses_the_binary_back() {
        let exe = Path::new(r"C:\Users\alice\.local\bin\omatether.exe");
        let home = Path::new(r"C:\Users\alice");
        let log = Path::new(r"C:\Users\alice\AppData\Local\omatether\omatether.log");
        let xml = render_task_xml(exe, home, log);

        assert_eq!(task_exe(&xml), Some(exe.to_path_buf()));
        assert!(xml.contains("<ExecutionTimeLimit>PT0S</ExecutionTimeLimit>"));
        assert!(xml.contains("<RunLevel>LeastPrivilege</RunLevel>"));
        assert!(xml.contains("--log-file"));

        let encoded = encode_utf16le_bom(&xml);
        assert_eq!(&encoded[..2], &[0xFF, 0xFE]);
    }

    #[test]
    fn special_characters_in_paths_round_trip_through_xml() {
        let exe = Path::new(r"C:\Users\A & B\bin\omatether.exe");
        let home = Path::new(r"C:\Users\A & B");
        let log = Path::new(r"C:\Users\A & B\omatether.log");
        let xml = render_task_xml(exe, home, log);
        assert!(xml.contains("A &amp; B"));
        assert_eq!(task_exe(&xml), Some(exe.to_path_buf()));
    }

    #[test]
    fn verbatim_prefix_is_stripped() {
        assert_eq!(
            strip_verbatim_prefix(Path::new(r"\\?\C:\Users\alice\omatether.exe")),
            PathBuf::from(r"C:\Users\alice\omatether.exe")
        );
        assert_eq!(
            strip_verbatim_prefix(Path::new("/usr/bin/omatether")),
            PathBuf::from("/usr/bin/omatether")
        );
    }
}
