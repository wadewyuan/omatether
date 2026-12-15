//! Platform differences in one place: directories, private files, executable
//! lookup, and child process trees.
//!
//! Linux and macOS keep exact POSIX behavior (XDG directories, `0600`/`0700`
//! modes). On Windows, directories fall back to `%USERPROFILE%`, `%APPDATA%`
//! and `%LOCALAPPDATA%`, executable lookup follows `PATHEXT` (unwrapping npm
//! `.cmd` shims to run `node` directly so arguments never pass through
//! `cmd.exe`), and spawned child trees are attached to a Job Object with
//! `KILL_ON_JOB_CLOSE`.

use std::fs::{DirBuilder, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

// ---- directories ------------------------------------------------------------

fn env_path(var: &str) -> Option<PathBuf> {
    std::env::var_os(var)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// The user's home directory: `$HOME`, falling back to `%USERPROFILE%` (or
/// `%HOMEDRIVE%%HOMEPATH%`) on Windows.
pub fn home_dir() -> Option<PathBuf> {
    if let Some(home) = env_path("HOME") {
        return Some(home);
    }
    #[cfg(windows)]
    {
        if let Some(profile) = env_path("USERPROFILE") {
            return Some(profile);
        }
        if let (Some(drive), Some(path)) = (env_path("HOMEDRIVE"), env_path("HOMEPATH")) {
            let mut combined = drive.into_os_string();
            combined.push(path);
            return Some(PathBuf::from(combined));
        }
    }
    None
}

/// Where configuration lives: `$XDG_CONFIG_HOME`, else `%APPDATA%` on Windows,
/// else `~/.config`.
pub fn config_home() -> PathBuf {
    if let Some(dir) = env_path("XDG_CONFIG_HOME") {
        return dir;
    }
    #[cfg(windows)]
    if let Some(dir) = env_path("APPDATA") {
        return dir;
    }
    home_dir()
        .map(|h| h.join(".config"))
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Where runtime state lives (database, inbox, spill, journal):
/// `$XDG_STATE_HOME`, else `%LOCALAPPDATA%` on Windows, else `~/.local/state`.
pub fn state_home() -> PathBuf {
    if let Some(dir) = env_path("XDG_STATE_HOME") {
        return dir;
    }
    #[cfg(windows)]
    if let Some(dir) = env_path("LOCALAPPDATA") {
        return dir;
    }
    home_dir()
        .map(|h| h.join(".local").join("state"))
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Where installed data lives (skills, bundled sidecar fallback):
/// `$XDG_DATA_HOME`, else `%LOCALAPPDATA%` on Windows, else `~/.local/share`.
pub fn data_home() -> PathBuf {
    if let Some(dir) = env_path("XDG_DATA_HOME") {
        return dir;
    }
    #[cfg(windows)]
    if let Some(dir) = env_path("LOCALAPPDATA") {
        return dir;
    }
    home_dir()
        .map(|h| h.join(".local").join("share"))
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Expand `~` or `~/…` (and `~\…` on Windows) against [`home_dir`].
pub fn expand_tilde(written: &str) -> Option<PathBuf> {
    if written == "~" {
        return home_dir();
    }
    let rest = written.strip_prefix("~/").or_else(|| {
        if cfg!(windows) {
            written.strip_prefix("~\\")
        } else {
            None
        }
    })?;
    Some(home_dir()?.join(rest))
}

/// A path as a person should read it.
///
/// Windows `canonicalize` prefixes a local path with `\\?\` and a UNC path
/// with `\\?\UNC\`. That prefix is how the OS opens a long path. It is not
/// part of the path someone typed, so chat, status and logs leave it off.
/// The `Path` passed to open a file or spawn an agent is not run through
/// here. A Unix path is unchanged.
pub fn display_path(path: &Path) -> String {
    display_path_str(&path.to_string_lossy())
}

/// [`display_path`] for a path that is already a string, such as `threads.cwd`.
pub fn display_path_str(path: &str) -> String {
    if let Some(rest) = strip_prefix_pair(path, &[r"\\?\UNC\", r"\\?\UNC/"], r"\\")
        .or_else(|| strip_prefix_pair(path, &["//?/UNC/", r"//?/UNC\"], "//"))
    {
        return rest;
    }
    if let Some(rest) = path
        .strip_prefix(r"\\?\")
        .or_else(|| path.strip_prefix("//?/"))
    {
        return rest.to_string();
    }
    // One backslash already consumed, as in the `\?\C:\…` form a chat can
    // show. Only when a drive or UNC path follows, so a Unix path is left
    // alone.
    if let Some(rest) = path.strip_prefix(r"\?\") {
        if looks_like_windows_drive(rest) {
            return rest.to_string();
        }
        if let Some(unc) = rest
            .strip_prefix(r"UNC\")
            .or_else(|| rest.strip_prefix("UNC/"))
        {
            return format!(r"\\{unc}");
        }
    }
    path.to_string()
}

fn strip_prefix_pair(path: &str, prefixes: &[&str], replacement: &str) -> Option<String> {
    prefixes
        .iter()
        .find_map(|prefix| path.strip_prefix(prefix))
        .map(|rest| format!("{replacement}{rest}"))
}

fn looks_like_windows_drive(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

// ---- private files and directories ------------------------------------------

/// Create `path` (and missing parents), `0700` on Unix.
pub fn create_dir_private(path: &Path) -> io::Result<()> {
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder.create(path)
}

/// Tighten an existing directory to `0700` on Unix. On Windows, directories
/// under `%USERPROFILE%` / `%APPDATA%` / `%LOCALAPPDATA%` already inherit the
/// user's private profile ACL.
pub fn tighten_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Tighten an existing file to `0600` on Unix.
pub fn tighten_file(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn private_open_options() -> OpenOptions {
    #[allow(unused_mut)]
    let mut opts = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    opts
}

/// Create a brand-new file (`create_new`), `0600` on Unix.
pub fn open_private_new(path: &Path) -> io::Result<File> {
    private_open_options()
        .write(true)
        .create_new(true)
        .open(path)
}

/// Create or truncate a file, `0600` on Unix.
pub fn open_private_truncate(path: &Path) -> io::Result<File> {
    private_open_options()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
}

/// Create or append to a file, `0600` on Unix.
pub fn open_private_append(path: &Path) -> io::Result<File> {
    private_open_options().append(true).create(true).open(path)
}

// ---- executable lookup and spawning -----------------------------------------

/// Find `name` on `PATH`. On Windows, searches `PATHEXT` (`.COM;.EXE;.BAT;.CMD`
/// by default) when `name` has no extension, preferring native `.exe`/`.com`
/// ahead of `.cmd`/`.bat` shims.
pub fn find_on_path(name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    let candidate = Path::new(name);
    if candidate.components().count() > 1 {
        return candidate.is_file().then(|| candidate.to_path_buf());
    }

    #[cfg(not(windows))]
    {
        std::env::split_paths(&path_var)
            .map(|dir| dir.join(name))
            .find(|p| p.is_file())
    }

    #[cfg(windows)]
    {
        let has_ext = candidate.extension().is_some();
        let exts: Vec<String> = if has_ext {
            Vec::new()
        } else {
            let pathext =
                std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".to_string());
            pathext
                .split(';')
                .map(str::trim)
                .filter(|e| !e.is_empty())
                .map(|e| {
                    if e.starts_with('.') {
                        e.to_ascii_lowercase()
                    } else {
                        format!(".{}", e.to_ascii_lowercase())
                    }
                })
                .collect()
        };
        for dir in std::env::split_paths(&path_var) {
            if has_ext {
                let p = dir.join(name);
                if p.is_file() {
                    return Some(p);
                }
            } else {
                for ext in &exts {
                    let p = dir.join(format!("{name}{ext}"));
                    if p.is_file() {
                        return Some(p);
                    }
                }
                let exact = dir.join(name);
                if exact.is_file() {
                    return Some(exact);
                }
            }
        }
        None
    }
}

pub fn on_path(name: &str) -> bool {
    find_on_path(name).is_some()
}

/// Extract the JS script path from a standard npm `.cmd` shim on Windows so we
/// can launch `node <script> <args...>` directly via `CreateProcessW`, avoiding
/// `cmd.exe`'s 8 KB limit and metacharacter parsing on prompts.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) fn parse_npm_cmd_shim(shim_path: &Path, content: &str) -> Option<PathBuf> {
    let dir = shim_path.parent()?;
    for line in content.lines() {
        let trimmed = line.trim();
        for marker in ["\"%dp0%\\", "\"%~dp0\\"] {
            let Some(start) = trimmed.find(marker) else {
                continue;
            };
            let rest = &trimmed[start + marker.len()..];
            let Some(end) = rest.find('"') else {
                continue;
            };
            let rel = &rest[..end];
            if rel.ends_with(".js") || rel.ends_with(".mjs") || rel.ends_with(".cjs") {
                let mut target = dir.to_path_buf();
                for part in rel.split(['\\', '/']) {
                    if !part.is_empty() {
                        target.push(part);
                    }
                }
                return Some(target);
            }
        }
    }
    None
}

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Build a `tokio::process::Command` for `program`. On Windows, resolves
/// `PATHEXT`, unwraps npm `.cmd` shims to `node <script>` when possible, falls
/// back to `cmd.exe /D /C` for other batch scripts, and sets `CREATE_NO_WINDOW`.
pub fn tokio_command(program: &str) -> tokio::process::Command {
    #[cfg(not(windows))]
    {
        tokio::process::Command::new(program)
    }

    #[cfg(windows)]
    {
        let mut cmd = build_windows_tokio_command(program);
        cmd.creation_flags(CREATE_NO_WINDOW);
        cmd
    }
}

/// Synchronous counterpart to [`tokio_command`].
pub fn std_command(program: &str) -> std::process::Command {
    #[cfg(not(windows))]
    {
        std::process::Command::new(program)
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        let mut cmd = build_windows_std_command(program);
        cmd.creation_flags(CREATE_NO_WINDOW);
        cmd
    }
}

#[cfg(windows)]
fn resolve_windows_invocation(program: &str) -> (PathBuf, Vec<std::ffi::OsString>) {
    let resolved = find_on_path(program).unwrap_or_else(|| PathBuf::from(program));
    let is_batch = resolved
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("cmd") || e.eq_ignore_ascii_case("bat"));
    if !is_batch {
        return (resolved, Vec::new());
    }
    if let Ok(content) = std::fs::read_to_string(&resolved)
        && let Some(script) = parse_npm_cmd_shim(&resolved, &content)
        && script.is_file()
    {
        let node = resolved
            .parent()
            .map(|d| d.join("node.exe"))
            .filter(|p| p.is_file())
            .or_else(|| find_on_path("node"))
            .unwrap_or_else(|| PathBuf::from("node.exe"));
        return (node, vec![script.into_os_string()]);
    }
    (
        PathBuf::from("cmd.exe"),
        vec!["/D".into(), "/C".into(), resolved.into_os_string()],
    )
}

#[cfg(windows)]
fn build_windows_tokio_command(program: &str) -> tokio::process::Command {
    let (exe, prefix_args) = resolve_windows_invocation(program);
    let mut cmd = tokio::process::Command::new(exe);
    cmd.args(prefix_args);
    cmd
}

#[cfg(windows)]
fn build_windows_std_command(program: &str) -> std::process::Command {
    let (exe, prefix_args) = resolve_windows_invocation(program);
    let mut cmd = std::process::Command::new(exe);
    cmd.args(prefix_args);
    cmd
}

// ---- child process trees -----------------------------------------------------

/// Keeps a spawned agent's whole process tree bound to this handle, so
/// dropping it (on `/stop`, `/new`, a closed task, or shutdown) ends the tree
/// and not only the outer process: the shells, builds and servers an agent
/// started go with it.
///
/// On Windows that is a Job Object with `KILL_ON_JOB_CLOSE`. On Unix the child
/// leads a process group of its own (see [`spawn_tree`]) and the group is sent
/// `SIGKILL` on drop. Before this, Unix only ever killed the outer process and
/// everything an agent had started outlived it.
///
/// A turn that ended on its own calls [`ProcessJob::release`] instead, so
/// anything the agent deliberately left running in the background keeps
/// running, as it always has.
pub struct ProcessJob {
    #[cfg(windows)]
    handle: usize,
    #[cfg(unix)]
    pgid: Option<libc::pid_t>,
}

/// Spawn `command` as the root of a tree that a [`ProcessJob`] can end as a
/// whole. Every long-lived or per-turn agent process goes through here.
pub fn spawn_tree(
    command: &mut tokio::process::Command,
) -> io::Result<(tokio::process::Child, ProcessJob)> {
    // Its own group, so a signal to the group reaches every descendant that
    // did not deliberately leave it, and nothing of ours.
    #[cfg(unix)]
    command.process_group(0);
    let child = command.spawn()?;
    let job = ProcessJob::attach(&child);
    Ok((child, job))
}

impl ProcessJob {
    /// Bind `child`'s tree to a fresh handle. Best effort: if the platform
    /// refuses (an older Windows host's nested-job restriction, a child that
    /// is already gone), returns an empty guard and `kill_on_drop` is still
    /// the backstop for the outer process.
    fn attach(child: &tokio::process::Child) -> Self {
        #[cfg(unix)]
        {
            // `spawn_tree` made the child its group's leader, so the group id
            // is its pid.
            let pgid = child
                .id()
                .and_then(|pid| libc::pid_t::try_from(pid).ok())
                .filter(|&pid| pid > 0);
            if let Some(pgid) = pgid {
                live_groups().insert(pgid);
            }
            Self { pgid }
        }

        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
            use windows_sys::Win32::System::JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
                SetInformationJobObject,
            };

            let Some(raw_child) = child.raw_handle() else {
                return Self { handle: 0 };
            };
            // SAFETY: plain Win32 calls on a job handle created here and a
            // process handle the `Child` keeps open; `info` is a zeroed POD
            // struct of the size passed.
            unsafe {
                let job: HANDLE = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                if job.is_null() {
                    return Self { handle: 0 };
                }
                let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
                info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                let ok = SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    &info as *const _ as *const _,
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                );
                if ok == 0 || AssignProcessToJobObject(job, raw_child as HANDLE) == 0 {
                    CloseHandle(job);
                    return Self { handle: 0 };
                }
                Self {
                    handle: job as usize,
                }
            }
        }

        #[cfg(not(any(unix, windows)))]
        {
            let _ = child;
            Self {}
        }
    }

    /// Let the tree go without ending it: the outer process finished on its
    /// own, and what it left running in the background was left on purpose.
    pub fn release(mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid.take() {
            live_groups().remove(&pgid);
        }
        #[cfg(windows)]
        {
            // Closing the handle would kill the job; leaking it keeps the
            // tree alive until this process exits, which is the closest
            // Windows has to "detached".
            self.handle = 0;
        }
    }
}

impl Drop for ProcessJob {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid.take() {
            live_groups().remove(&pgid);
            kill_group(pgid);
        }
        #[cfg(windows)]
        if self.handle != 0 {
            // SAFETY: the handle was returned by `CreateJobObjectW` and is
            // closed exactly once, here.
            unsafe {
                windows_sys::Win32::Foundation::CloseHandle(
                    self.handle as windows_sys::Win32::Foundation::HANDLE,
                );
            }
        }
    }
}

/// Process groups owned by a live [`ProcessJob`], for [`end_trees_on_signal`].
#[cfg(unix)]
fn live_groups() -> std::sync::MutexGuard<'static, std::collections::HashSet<libc::pid_t>> {
    static LIVE: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<libc::pid_t>>> =
        std::sync::OnceLock::new();
    LIVE.get_or_init(Default::default)
        .lock()
        // A panic elsewhere while holding it leaves a set of integers that is
        // still perfectly usable.
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(unix)]
fn kill_group(pgid: libc::pid_t) {
    // SAFETY: `kill` takes plain integers. A negative pid addresses the group.
    // ESRCH (the whole group already exited) is the common, harmless case.
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
}

/// End every agent tree when this process is told to stop, then stop the
/// way the signal would have stopped it.
///
/// Agents lead their own process groups ([`spawn_tree`]), so a terminal's
/// Ctrl-C or a service manager's SIGTERM aimed at our group no longer reaches
/// them, and a process killed by a signal runs no destructors. systemd ends
/// the whole cgroup regardless; launchd, Task Scheduler-less shells and the
/// repl do not. No-op off Unix, where the Job Objects die with the process.
pub fn end_trees_on_signal() {
    #[cfg(unix)]
    tokio::spawn(async {
        use tokio::signal::unix::{SignalKind, signal};
        let watch = |kind: SignalKind| {
            signal(kind)
                .map_err(|e| tracing::warn!(target: "omatether::platform", "cannot watch for signal {kind:?}: {e}"))
                .ok()
        };
        let (Some(mut term), Some(mut int), Some(mut hup)) = (
            watch(SignalKind::terminate()),
            watch(SignalKind::interrupt()),
            watch(SignalKind::hangup()),
        ) else {
            return;
        };
        let kind = tokio::select! {
            _ = term.recv() => SignalKind::terminate(),
            _ = int.recv() => SignalKind::interrupt(),
            _ = hup.recv() => SignalKind::hangup(),
        };
        let groups: Vec<_> = live_groups().drain().collect();
        for pgid in &groups {
            kill_group(*pgid);
        }
        if !groups.is_empty() {
            tracing::info!(target: "omatether::platform", "ended {} agent process tree(s) on {kind:?}", groups.len());
        }
        let signo = kind.as_raw_value();
        // SAFETY: restoring the default disposition and raising the same
        // signal, so the exit status is the one the sender expects (systemd
        // treats a SIGTERM death as a clean stop, and an exit code 143 not).
        unsafe {
            libc::signal(signo, libc::SIG_DFL);
            libc::raise(signo);
        }
    });
}

/// Detach from any attached console window when running `serve` in the
/// background on Windows. No-op on Unix.
pub fn detach_console() {
    #[cfg(windows)]
    // SAFETY: no arguments, and nothing here holds a console handle.
    unsafe {
        windows_sys::Win32::System::Console::FreeConsole();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Start `sh` with a background `sleep` of its own, and return the shell,
    /// its job, and the sleep's pid.
    #[cfg(unix)]
    async fn shell_with_a_grandchild() -> (tokio::process::Child, ProcessJob, libc::pid_t) {
        use tokio::io::AsyncBufReadExt as _;
        let mut command = tokio::process::Command::new("sh");
        command
            .args(["-c", "sleep 30 & echo $!; wait"])
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true);
        let (mut child, job) = spawn_tree(&mut command).unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut line = String::new();
        tokio::io::BufReader::new(stdout)
            .read_line(&mut line)
            .await
            .unwrap();
        (child, job, line.trim().parse().unwrap())
    }

    /// Whether `pid` is still running (and not merely an unreaped zombie).
    #[cfg(unix)]
    async fn alive_after_a_moment(pid: libc::pid_t) -> bool {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            Ok(stat) => !stat
                .rsplit(')')
                .next()
                .unwrap_or("")
                .trim_start()
                .starts_with('Z'),
            // No /proc (macOS): ask the kernel instead.
            Err(_) if !std::path::Path::new("/proc/self").exists() => {
                // SAFETY: signal 0 only checks that the pid exists.
                unsafe { libc::kill(pid, 0) == 0 }
            }
            Err(_) => false,
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_the_job_ends_what_the_agent_started() {
        let (child, job, grandchild) = shell_with_a_grandchild().await;
        assert!(live_groups().contains(&job.pgid.unwrap()));
        drop(job);
        drop(child);
        assert!(
            !alive_after_a_moment(grandchild).await,
            "sleep {grandchild} survived"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_released_job_leaves_the_background_alone() {
        let (child, job, grandchild) = shell_with_a_grandchild().await;
        let pgid = job.pgid.unwrap();
        job.release();
        assert!(!live_groups().contains(&pgid));
        drop(child);
        let survived = alive_after_a_moment(grandchild).await;
        kill_group(pgid);
        assert!(survived, "a released tree was killed");
    }

    #[test]
    fn npm_cmd_shim_is_unwrapped_to_its_js_entry() {
        let shim = r#"@ECHO off
GOTO start
:find_dp0
SET dp0=%~dp0
EXIT /b
:start
SETLOCAL
CALL :find_dp0

IF EXIST "%dp0%\node.exe" (
  SET "_prog=%dp0%\node.exe"
) ELSE (
  SET "_prog=node"
  SET PATHEXT=%PATHEXT:;.JS;=;%
)

endLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & "%_prog%"  "%dp0%\node_modules\@anthropic-ai\claude-code\cli.js" %*
"#;
        let path = Path::new("/npm/claude.cmd");
        let target = parse_npm_cmd_shim(path, shim).unwrap();
        assert_eq!(
            target,
            PathBuf::from("/npm")
                .join("node_modules")
                .join("@anthropic-ai")
                .join("claude-code")
                .join("cli.js")
        );
        assert_eq!(parse_npm_cmd_shim(path, "@echo off\necho hi\n"), None);
    }

    #[test]
    fn private_file_and_dir_helpers_create_and_write() {
        use std::io::Write as _;
        let dir = std::env::temp_dir().join(format!("omt-platform-{}", uuid::Uuid::new_v4()));
        create_dir_private(&dir).unwrap();
        tighten_dir(&dir).unwrap();
        let file_path = dir.join("secret.txt");
        open_private_new(&file_path)
            .unwrap()
            .write_all(b"hello")
            .unwrap();
        tighten_file(&file_path).unwrap();
        assert_eq!(std::fs::read(&file_path).unwrap(), b"hello");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::metadata(&file_path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn display_path_drops_the_windows_verbatim_prefix() {
        assert_eq!(
            display_path_str(r"\\?\C:\Users\Administrator"),
            r"C:\Users\Administrator"
        );
        assert_eq!(
            display_path(Path::new(r"\\?\C:\Users\Administrator")),
            r"C:\Users\Administrator"
        );
        // The form a chat showed after one backslash had already been consumed.
        assert_eq!(
            display_path_str(r"\?\C:\Users\Administrator"),
            r"C:\Users\Administrator"
        );
        assert_eq!(
            display_path_str(r"\\?\UNC\server\share\repo"),
            r"\\server\share\repo"
        );
        assert_eq!(
            display_path_str(r"\?\UNC\server\share\repo"),
            r"\\server\share\repo"
        );
        assert_eq!(
            display_path_str("//?/C:/Users/Administrator"),
            "C:/Users/Administrator"
        );
        assert_eq!(display_path_str("//?/UNC/server/share"), "//server/share");
    }

    #[test]
    fn display_path_leaves_ordinary_paths_alone() {
        assert_eq!(display_path_str("/home/wy/Work"), "/home/wy/Work");
        assert_eq!(display_path_str("~/Work"), "~/Work");
        assert_eq!(display_path_str("relative/dir"), "relative/dir");
        assert_eq!(
            display_path_str(r"C:\Users\Administrator"),
            r"C:\Users\Administrator"
        );
        assert_eq!(
            display_path_str(r"\\server\share\repo"),
            r"\\server\share\repo"
        );
        assert_eq!(
            display_path(Path::new("/usr/bin/omatether")),
            "/usr/bin/omatether"
        );
    }
}
