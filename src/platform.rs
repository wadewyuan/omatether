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
    private_open_options()
        .append(true)
        .create(true)
        .open(path)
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
    if let Ok(content) = std::fs::read_to_string(&resolved) {
        if let Some(script) = parse_npm_cmd_shim(&resolved, &content) {
            if script.is_file() {
                let node = resolved
                    .parent()
                    .map(|d| d.join("node.exe"))
                    .filter(|p| p.is_file())
                    .or_else(|| find_on_path("node"))
                    .unwrap_or_else(|| PathBuf::from("node.exe"));
                return (node, vec![script.into_os_string()]);
            }
        }
    }
    (
        PathBuf::from("cmd.exe"),
        vec![
            "/D".into(),
            "/C".into(),
            resolved.into_os_string(),
        ],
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

// ---- Windows Job Object for child process trees -----------------------------

/// Keeps a spawned child's process tree bound to this handle on Windows so
/// dropping it (on `/stop`, timeout, or service shutdown) terminates the whole
/// tree instead of only the outer process. No-op on Unix.
pub struct ProcessJob {
    #[cfg(windows)]
    handle: usize,
}

impl ProcessJob {
    /// Attach `child` to a fresh kill-on-close Job Object on Windows. Best
    /// effort: if Windows refuses (e.g., nested job restriction on an older
    /// host), returns an empty guard and `kill_on_drop` still acts as backstop.
    pub fn attach(child: &tokio::process::Child) -> Self {
        #[cfg(not(windows))]
        {
            let _ = child;
            Self {}
        }

        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
            use windows_sys::Win32::System::JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
                SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            };

            let Some(raw_child) = child.raw_handle() else {
                return Self { handle: 0 };
            };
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
    }
}

#[cfg(windows)]
impl Drop for ProcessJob {
    fn drop(&mut self) {
        if self.handle != 0 {
            unsafe {
                windows_sys::Win32::Foundation::CloseHandle(
                    self.handle as windows_sys::Win32::Foundation::HANDLE,
                );
            }
        }
    }
}

/// Detach from any attached console window when running `serve` in the
/// background on Windows. No-op on Unix.
pub fn detach_console() {
    #[cfg(windows)]
    unsafe {
        windows_sys::Win32::System::Console::FreeConsole();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
