//! `~/.config/omatether/env`: where the configuration lives, and how `serve`
//! reads it.
//!
//! systemd hands the file over as `EnvironmentFile=`, and for a long time that
//! was the only way it was read. launchd has nothing like it — a LaunchAgent's
//! environment is spelt out inside its plist, which would put a bot token in a
//! world-readable file under `~/Library` — so `serve` now loads the file
//! itself, and the service manager only has to start the binary.
//!
//! Anything already in the environment wins. Under systemd both sources hold
//! the same values; an operator testing a change with `OMATETHER_X=… omatether
//! serve` must not be overruled by the file they are trying not to edit.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

/// `$XDG_CONFIG_HOME/omatether/env`, else `~/.config/omatether/env` — on macOS
/// too, where `~/.config` is what command-line tools use in practice and what
/// the README and setup name.
pub fn env_path() -> PathBuf {
    config_home().join("omatether/env")
}

pub fn config_home() -> PathBuf {
    crate::platform::config_home()
}

/// `KEY=VALUE` lines. Blank lines and `#` comments are skipped, and so is
/// anything without an `=`. A value wrapped in one pair of matching quotes is
/// unwrapped, as systemd does, so a file written for one reads the same here.
pub fn parse(text: &str) -> BTreeMap<String, String> {
    let mut values = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            let key = key.trim();
            if key.is_empty() {
                continue;
            }
            values.insert(key.to_string(), unquote(value.trim()).to_string());
        }
    }
    values
}

fn unquote(value: &str) -> &str {
    for quote in ['"', '\''] {
        if value.len() >= 2 && value.starts_with(quote) && value.ends_with(quote) {
            return &value[1..value.len() - 1];
        }
    }
    value
}

/// Read `path` into this process's environment, leaving alone any variable
/// already set. A missing file is not an error: the environment may carry
/// everything, as it does in tests and under a unit that sets it all.
///
/// Returns the names that were taken from the file, for the log.
///
/// Called first thing in `serve`, before any task that could read the
/// environment is spawned: `set_var` is only sound while nothing else is
/// reading it.
pub fn load_into_env(path: &Path) -> Result<Vec<String>> {
    let missing = vars_to_take(path, |key| std::env::var_os(key).is_some())?;
    let mut taken = Vec::with_capacity(missing.len());
    for (key, value) in missing {
        // SAFETY: see above — called before the runtime or any other thread
        // exists.
        unsafe { std::env::set_var(&key, value) };
        taken.push(key);
    }
    Ok(taken)
}

/// The file's variables that `is_set` says the environment lacks. Apart from
/// [`load_into_env`] so a test can check it without writing the process's
/// environment, which is not sound while other tests run.
fn vars_to_take(path: &Path, is_set: impl Fn(&str) -> bool) -> Result<Vec<(String, String)>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    warn_if_readable_by_others(path);
    // `parse` is a BTreeMap, so this comes out in name order.
    Ok(parse(&text)
        .into_iter()
        .filter(|(key, _)| !is_set(key))
        .collect())
}

/// Put the login shell's `PATH` ahead of the one this process was started with.
///
/// A service manager starts `serve` with whatever `PATH` its unit or plist
/// spells out, and that list goes stale behind the user's back. It did: the
/// unit put `~/.local/bin` ahead of `/usr/bin`, an agent's own installer had
/// left a `claude` symlink there pinned to 2.1.235, and once the mise copy that
/// used to win was cleaned up the service ran that one — which the API then
/// refused for a newer model ("version 2.1.280 or newer is required"), while
/// the shell ran 2.1.337. Omarchy's per-account wrappers for claude, codex and
/// grok were missing from it too. "Whichever `claude` the terminal runs" is the
/// only answer anyone expects, so that is the list asked for, once, here.
///
/// The fixed list is kept behind it rather than dropped: anything only it
/// names (`~/.opencode/bin`, Homebrew on a Mac) is still found. A shell that
/// cannot be asked — missing, hung on its rc files, or turned off with
/// `OMATETHER_LOGIN_PATH=0` — leaves `PATH` as it was, which is how every
/// version before this one ran.
///
/// Same soundness rule as [`load_into_env`]: before the runtime starts.
/// Returns the shell that answered, for the log.
pub fn adopt_login_path() -> Option<String> {
    #[cfg(not(unix))]
    {
        None
    }
    #[cfg(unix)]
    {
        if std::env::var("OMATETHER_LOGIN_PATH").is_ok_and(|v| v == "0") {
            return None;
        }
        let shell = login_shell()?;
        let login = ask_shell_path(&shell)?;
        let current = std::env::var("PATH").unwrap_or_default();
        let merged = merge_paths(&login, &current);
        if merged != current {
            // SAFETY: as for `load_into_env`, before the runtime starts.
            unsafe { std::env::set_var("PATH", &merged) };
        }
        Some(shell)
    }
}

/// `$SHELL`, else the passwd entry, else whatever the platform starts with.
/// A user manager usually sets `SHELL`; launchd does not.
#[cfg(unix)]
fn login_shell() -> Option<String> {
    if let Some(shell) = std::env::var("SHELL").ok().filter(|s| !s.is_empty()) {
        return Some(shell);
    }
    let user = std::env::var("USER").ok().filter(|u| !u.is_empty());
    if let (Some(user), Ok(passwd)) = (user, std::fs::read_to_string("/etc/passwd")) {
        for line in passwd.lines() {
            let fields: Vec<&str> = line.split(':').collect();
            if fields.len() >= 7 && fields[0] == user && !fields[6].is_empty() {
                return Some(fields[6].to_string());
            }
        }
    }
    ["/bin/zsh", "/bin/bash", "/bin/sh"]
        .into_iter()
        .find(|s| Path::new(s).exists())
        .map(str::to_string)
}

/// The marker line `ask_shell_path` looks for. rc files print what they like
/// to stdout (mise's activation line does), so the answer is whatever follows
/// the last copy of this, not line one.
#[cfg(unix)]
const PATH_MARKER: &str = "__OMATETHER_LOGIN_PATH__";

/// Run the shell as a login, interactive one — `.bashrc` is where most people
/// (and mise, and Omarchy) put `PATH` — and read `PATH` back. `printenv`
/// rather than `$PATH`, so fish answers in the same shape as sh. Ten seconds,
/// then it is killed: an rc file waiting on something must not hold the
/// service's start.
#[cfg(unix)]
fn ask_shell_path(shell: &str) -> Option<String> {
    use std::io::Read as _;
    use std::process::{Command, Stdio};

    let script = format!("echo; echo {PATH_MARKER}; printenv PATH");
    // From a bare system PATH, not ours: login scripts keep what a parent put
    // first (Omarchy's does, on purpose), so a shell started under the unit's
    // list answered with that list — `~/.local/bin` and its stale `claude`
    // still ahead of `/usr/bin`. A fresh login is the answer wanted.
    let mut child = Command::new(shell)
        .args(["-l", "-i", "-c", &script])
        .env("PATH", "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut out = String::new();
        let _ = stdout.read_to_string(&mut out);
        let _ = tx.send(out);
    });
    let out = match rx.recv_timeout(std::time::Duration::from_secs(10)) {
        Ok(out) => out,
        Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
            tracing::warn!("{shell} did not report its PATH within 10s; keeping the unit's");
            return None;
        }
    };
    let _ = child.wait();
    parse_shell_path(&out)
}

#[cfg(unix)]
fn parse_shell_path(out: &str) -> Option<String> {
    let mut lines = out.lines();
    let mut found = None;
    while let Some(line) = lines.next() {
        if line.trim() == PATH_MARKER {
            found = lines.next().map(str::trim).filter(|p| p.contains('/'));
        }
    }
    found.map(str::to_string)
}

/// `first`'s entries, then `second`'s that it did not already have. Empty and
/// relative entries are dropped: a relative one resolves against whatever the
/// working directory is, which for an agent is somebody's repository.
#[cfg(unix)]
pub fn merge_paths(first: &str, second: &str) -> String {
    let mut seen = std::collections::HashSet::new();
    first
        .split(':')
        .chain(second.split(':'))
        .filter(|entry| entry.starts_with('/'))
        .filter(|entry| seen.insert(entry.trim_end_matches('/').to_string()))
        .collect::<Vec<_>>()
        .join(":")
}

/// The file is a shell on this machine. Said rather than refused: setup
/// tightens it on every run, and a service that stops starting over a mode
/// bit is a worse failure than the warning.
fn warn_if_readable_by_others(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Ok(meta) = std::fs::metadata(path) {
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                tracing::warn!(
                    "{} is mode {mode:o} — it holds credentials; chmod 600 it \
                     (`omatether setup` does)",
                    path.display()
                );
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn the_login_path_goes_first_and_the_unit_fills_in_behind_it() {
        // The shape of the bug: the unit's ~/.local/bin (a stale claude) ahead
        // of /usr/bin, and the shell's account wrappers missing altogether.
        let unit = "/h/.local/share/mise/shims:/h/.local/bin:/usr/bin:/bin";
        let login = "/h/.local/state/omarchy/agent-accounts/bin:/usr/bin:/h/.local/bin";
        assert_eq!(
            merge_paths(login, unit),
            "/h/.local/state/omarchy/agent-accounts/bin:/usr/bin:/h/.local/bin:\
             /h/.local/share/mise/shims:/bin"
        );
        assert_eq!(merge_paths("relative::/a/", "/a:/b"), "/a/:/b");
    }

    #[cfg(unix)]
    #[test]
    fn the_shell_answer_is_read_past_whatever_the_rc_files_print() {
        let out = format!("mise activated\n\n{PATH_MARKER}\n/a:/b\n");
        assert_eq!(parse_shell_path(&out).as_deref(), Some("/a:/b"));
        assert_eq!(parse_shell_path("no marker here\n/a:/b"), None);
        assert_eq!(parse_shell_path(&format!("{PATH_MARKER}\n")), None);
    }

    #[test]
    fn the_env_file_reads_the_way_systemd_reads_it() {
        let values = parse(
            "# a comment\n\
             \n\
             OMATETHER_TELEGRAM_TOKEN=123:abc=def\n\
             OMATETHER_AGENT = codex \n\
             QUOTED=\"two words\"\n\
             SINGLE='x'\n\
             LOPSIDED=\"x\n\
             not a pair\n\
             =nokey\n",
        );
        // Only the first `=` splits: tokens and URLs carry their own.
        assert_eq!(values["OMATETHER_TELEGRAM_TOKEN"], "123:abc=def");
        assert_eq!(values["OMATETHER_AGENT"], "codex");
        assert_eq!(values["QUOTED"], "two words");
        assert_eq!(values["SINGLE"], "x");
        assert_eq!(values["LOPSIDED"], "\"x");
        assert_eq!(values.len(), 5);
    }

    #[test]
    fn the_environment_wins_over_the_file() {
        let dir = std::env::temp_dir().join(format!("omatether-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("env");
        std::fs::write(
            &path,
            "OMATETHER_TEST_CONFIG_SET=from-file\nOMATETHER_TEST_CONFIG_NEW=from-file\n",
        )
        .unwrap();
        let taken = vars_to_take(&path, |key| key == "OMATETHER_TEST_CONFIG_SET").unwrap();

        assert_eq!(
            taken,
            vec![(
                "OMATETHER_TEST_CONFIG_NEW".to_string(),
                "from-file".to_string()
            )]
        );
        assert!(
            vars_to_take(&dir.join("absent"), |_| false)
                .unwrap()
                .is_empty()
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
