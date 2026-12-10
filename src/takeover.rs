//! Finding a session someone started outside this service, so a chat can
//! take it over.
//!
//! Each agent keeps its sessions its own way, and tells its own from ours
//! (if at all) its own way:
//!
//! - **claude**: `~/.claude/projects/<dir-with-dashes>/<id>.jsonl`. Records
//!   carry `entrypoint` and `cwd`, and `entrypoint` separates a terminal
//!   session (`"cli"`) from one an SDK drives (`"sdk-cli"`, this service and
//!   `claude -p` both).
//! - **codex**: `$CODEX_HOME/sessions/YYYY/MM/DD/rollout-<ts>-<id>.jsonl`.
//!   The first record, `session_meta`, has `source`: `"cli"` for the TUI,
//!   `"exec"` for `codex exec`, which is how this service runs it. Names
//!   given with `/rename` are in `$CODEX_HOME/session_index.jsonl`.
//! - **pi**: `~/.pi/agent/sessions/--<dir>--/<ts>_<id>.jsonl`, a `session`
//!   header with `id` and `cwd`. Nothing records how pi was started, but the
//!   system message keeps its sections, and the brief this service passes
//!   with `--append-system-prompt` is its `addendum`. So: a session whose
//!   addendum opens with [`BRIEF_MARK`] is ours. Other `pi -p` runs are not
//!   told apart from the terminal.
//! - **ACP agents** (opencode, copilot, grok, agy): `session/list`, asked of
//!   the agent itself ([`crate::acp::list_sessions`]), since two of the four
//!   keep sessions in SQLite. That lists every session the agent has, with
//!   no word on who started it.
//!
//! For all of them, a session taken over keeps reading the way it did when
//! it started, and an ACP session this service made reads like any other.
//! That is why the caller also passes the ids it already holds.
//!
//! The title is the one the agent's own picker shows, as near as can be
//! read: a name someone gave it, else the agent's own title, else the first
//! thing said. Transcripts reach tens of MB, so every read here is bounded.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use serde_json::Value;

/// How much of each end of a transcript is read. Codex's first record and
/// pi's system message carry the whole system prompt, tens of KB.
const HEAD: u64 = 1024 * 1024;
const TAIL: u64 = 256 * 1024;
/// How many of each agent's newest transcripts are opened to find ones to
/// offer. Most of the newest are often this service's own.
const SCAN: usize = 60;
/// How many are offered.
pub const LIST: usize = 10;
/// A session written to more recently than this may still be open in a
/// terminal. Two processes on one transcript fork it.
pub const STILL_OPEN: Duration = Duration::from_secs(5 * 60);
/// How long an ACP agent gets to list its sessions. agy takes over two
/// seconds starting cold; the others a fraction of one.
const ACP_LIST_TIMEOUT: Duration = Duration::from_secs(10);
/// How this service's briefs open. Pi keeps the brief in the session, and
/// this is how pi sessions of ours are told from the terminal's.
pub const BRIEF_MARK: &str = "You are being driven";

#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    pub agent: &'static str,
    pub id: String,
    pub cwd: PathBuf,
    pub title: String,
    pub modified: SystemTime,
}

/// Where to look. [`Sources::live`] for the real ones; tests point the
/// fields at scratch directories and leave `acp` empty.
#[derive(Debug, Clone, Default)]
pub struct Sources {
    /// Claude's `projects` directory.
    pub claude: Option<PathBuf>,
    /// `CODEX_HOME`: `sessions/` and `session_index.jsonl` are under it.
    pub codex: Option<PathBuf>,
    /// Pi's sessions directory.
    pub pi: Option<PathBuf>,
    /// The ACP agents to ask.
    pub acp: Vec<&'static str>,
}

impl Sources {
    /// The directories the agents use as this service would start them,
    /// and the ACP agents installed. Runs a helper process on Omarchy, so
    /// not on the core's task.
    pub fn live() -> Self {
        let home = crate::platform::home_dir();
        let claude = agent_home("CLAUDE_CONFIG_DIR", "claude")
            .or_else(|| home.as_ref().map(|h| h.join(".claude")))
            .map(|root| root.join("projects"));
        let codex =
            agent_home("CODEX_HOME", "codex").or_else(|| home.as_ref().map(|h| h.join(".codex")));
        let pi = env_dir("PI_CODING_AGENT_SESSION_DIR").or_else(|| {
            let agent_dir = env_dir("PI_CODING_AGENT_DIR")
                .or_else(|| home.as_ref().map(|h| h.join(".pi").join("agent")))?;
            Some(pi_session_dir(&agent_dir))
        });
        let acp = ["opencode", "copilot", "grok", "agy"]
            .into_iter()
            .filter(|name| crate::agent::on_path(name))
            .collect();
        Sources {
            claude,
            codex,
            pi,
            acp,
        }
    }
}

fn env_dir(var: &str) -> Option<PathBuf> {
    std::env::var_os(var)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// An agent's home: its variable, else, on Omarchy, the account it is
/// switched to (`omarchy-agent-account-home`, which the agent's own
/// dispatcher reads too), else `None` for the default.
fn agent_home(var: &str, provider: &str) -> Option<PathBuf> {
    if let Some(dir) = env_dir(var) {
        return Some(dir);
    }
    #[cfg(unix)]
    if crate::agent::on_path("omarchy-agent-account-home") {
        let out = std::process::Command::new("omarchy-agent-account-home")
            .arg(provider)
            .stderr(std::process::Stdio::null())
            .output()
            .ok()?;
        let dir = String::from_utf8(out.stdout).ok()?;
        let dir = dir.trim();
        return (out.status.success() && !dir.is_empty()).then(|| PathBuf::from(dir));
    }
    #[cfg(not(unix))]
    let _ = provider;
    None
}

/// `sessionDir` from pi's settings, relative to the agent directory when it
/// is relative, else `<agent-dir>/sessions`. A project's own setting is not
/// read: there is no project yet.
fn pi_session_dir(agent_dir: &Path) -> PathBuf {
    let configured = std::fs::read_to_string(agent_dir.join("settings.json"))
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.get("sessionDir")?.as_str().map(PathBuf::from));
    match configured {
        Some(dir) if dir.is_absolute() => dir,
        Some(dir) => agent_dir.join(dir),
        None => agent_dir.join("sessions"),
    }
}

/// Which agents a lookup covers: one, if it named one, else all.
fn wanted(only: Option<&str>, agent: &str) -> bool {
    only.is_none_or(|o| o == agent)
}

/// Every session that could be taken over, newest first, from files and from
/// the ACP agents at once, leaving out the ids in `held`. `only` keeps it to
/// one agent, and spares asking the others.
pub async fn gather(
    sources: Option<Sources>,
    only: Option<&'static str>,
    held: HashSet<String>,
    limit: usize,
) -> Vec<Found> {
    let sources = match sources {
        Some(s) => s,
        None => tokio::task::spawn_blocking(Sources::live)
            .await
            .unwrap_or_default(),
    };
    let mut asks = tokio::task::JoinSet::new();
    for agent in sources.acp.iter().copied().filter(|a| wanted(only, a)) {
        asks.spawn(async move {
            match crate::acp::list_sessions(agent, ACP_LIST_TIMEOUT).await {
                Ok(listed) => from_acp(agent, listed),
                Err(e) => {
                    tracing::warn!("/resume: {agent} did not list its sessions: {e:#}");
                    Vec::new()
                }
            }
        });
    }
    let files = {
        let held = held.clone();
        tokio::task::spawn_blocking(move || scan(&sources, only, &held, limit))
    };
    let mut found = files.await.unwrap_or_default();
    while let Some(listed) = asks.join_next().await {
        found.extend(listed.unwrap_or_default());
    }
    found.retain(|f| !held.contains(&f.id) && f.cwd.is_dir());
    found.sort_by_key(|f| std::cmp::Reverse(f.modified));
    found.truncate(limit);
    found
}

fn from_acp(agent: &'static str, listed: Vec<crate::acp::Listed>) -> Vec<Found> {
    listed
        .into_iter()
        .map(|l| Found {
            agent,
            // opencode's placeholder, "New session - <ISO time>", stays on
            // sessions with real work in them; the time is in the list anyway.
            title: l
                .title
                .filter(|t| !t.starts_with("New session - "))
                .map(|t| one_line(&t, 80))
                .unwrap_or_else(|| "untitled".into()),
            modified: l
                .updated
                .as_deref()
                .and_then(parse_rfc3339)
                .unwrap_or(SystemTime::UNIX_EPOCH),
            id: l.id,
            cwd: l.cwd,
        })
        .collect()
}

/// The sessions on disk (claude, codex, pi), newest first.
pub fn scan(
    sources: &Sources,
    only: Option<&str>,
    held: &HashSet<String>,
    limit: usize,
) -> Vec<Found> {
    let mut found = Vec::new();
    if let Some(dir) = sources.claude.as_deref().filter(|_| wanted(only, "claude")) {
        found.extend(recent_claude(dir, held, limit));
    }
    if let Some(dir) = sources.codex.as_deref().filter(|_| wanted(only, "codex")) {
        found.extend(recent_codex(dir, held, limit));
    }
    if let Some(dir) = sources.pi.as_deref().filter(|_| wanted(only, "pi")) {
        found.extend(recent_pi(dir, held, limit));
    }
    found.sort_by_key(|f| std::cmp::Reverse(f.modified));
    found.truncate(limit);
    found
}

/// Transcripts `depth` directories under `root`, newest first.
fn transcripts(root: &Path, depth: usize) -> Vec<(SystemTime, PathBuf)> {
    let mut dirs = vec![(root.to_path_buf(), 0)];
    let mut files = Vec::new();
    while let Some((dir, level)) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if level < depth {
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    dirs.push((path, level + 1));
                }
                continue;
            }
            if path.extension().is_none_or(|ext| ext != "jsonl") {
                continue;
            }
            if let Ok(modified) = entry.metadata().and_then(|m| m.modified()) {
                files.push((modified, path));
            }
        }
    }
    files.sort_by_key(|(modified, _)| std::cmp::Reverse(*modified));
    files
}

/// Read the newest of `files` with `read` until `limit` are found.
fn first_found(
    files: Vec<(SystemTime, PathBuf)>,
    held: &HashSet<String>,
    limit: usize,
    read: impl Fn(&Path) -> Option<(String, PathBuf, String)>,
    agent: &'static str,
) -> Vec<Found> {
    let mut found = Vec::new();
    for (modified, path) in files.into_iter().take(SCAN) {
        let Some((id, cwd, title)) = read(&path) else {
            continue;
        };
        if held.contains(&id) || !cwd.is_dir() {
            continue;
        }
        found.push(Found {
            agent,
            id,
            cwd,
            title,
            modified,
        });
        if found.len() == limit {
            break;
        }
    }
    found
}

// ---- claude ---------------------------------------------------------------

/// The newest claude terminal sessions, newest first, leaving out the ids in
/// `held`.
pub fn recent_claude(projects: &Path, held: &HashSet<String>, limit: usize) -> Vec<Found> {
    let files = transcripts(projects, 1)
        .into_iter()
        .filter(|(_, path)| {
            path.file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(|stem| uuid::Uuid::parse_str(stem).is_ok() && !held.contains(stem))
        })
        .collect();
    first_found(files, held, limit, read_claude, "claude")
}

/// `(id, cwd, title)` for a terminal session, `None` for anything else: a
/// session an SDK drives, one with nothing said in it yet.
fn read_claude(path: &Path) -> Option<(String, PathBuf, String)> {
    let id = path.file_stem()?.to_str()?.to_string();
    let mut cwd = None;
    let mut first_prompt = None;
    for record in head_records(path, 256 * 1024)? {
        if cwd.is_none() {
            if let Some(entry) = record.get("entrypoint").and_then(Value::as_str) {
                if entry != "cli" {
                    return None;
                }
                cwd = record.get("cwd").and_then(Value::as_str).map(PathBuf::from);
            }
        }
        if first_prompt.is_none() && record.get("type").and_then(Value::as_str) == Some("user") {
            first_prompt = claude_prompt(&record);
        }
        if cwd.is_some() && first_prompt.is_some() {
            break;
        }
    }
    let cwd = cwd?;
    let (mut custom, mut ai, mut last) = (None, None, None);
    for record in tail_records(path)? {
        match record.get("type").and_then(Value::as_str) {
            Some("custom-title") => custom = text(&record, "customTitle").or(custom),
            Some("ai-title") => ai = text(&record, "aiTitle").or(ai),
            Some("last-prompt") => last = text(&record, "lastPrompt").or(last),
            _ => {}
        }
    }
    let title = custom.or(ai).or(last).or(first_prompt)?;
    Some((id, cwd, one_line(&title, 80)))
}

/// What a person typed, from a claude `user` record. Claude's own wrappers
/// (slash commands, caveats, tool results) start with `<` or are not text,
/// and do not count.
fn claude_prompt(record: &Value) -> Option<String> {
    if record.get("isMeta").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    said(record.get("message")?.get("content")?, "text")
}

// ---- codex ----------------------------------------------------------------

/// The newest codex TUI sessions, newest first, leaving out the ids in
/// `held`.
pub fn recent_codex(home: &Path, held: &HashSet<String>, limit: usize) -> Vec<Found> {
    let names = codex_names(home);
    let files = transcripts(&home.join("sessions"), 3);
    first_found(files, held, limit, |path| read_codex(path, &names), "codex")
}

/// Thread names from `session_index.jsonl`: the last line for an id wins.
fn codex_names(home: &Path) -> HashMap<String, String> {
    let mut names = HashMap::new();
    let Ok(file) = std::fs::File::open(home.join("session_index.jsonl")) else {
        return names;
    };
    for line in BufReader::new(file.take(4 * 1024 * 1024)).lines() {
        let Ok(line) = line else {
            break;
        };
        let Ok(record) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if let (Some(id), Some(name)) = (text(&record, "id"), text(&record, "thread_name")) {
            names.insert(id, name);
        }
    }
    names
}

/// `(id, cwd, title)` for a codex TUI session, `None` for an `exec` one or
/// one with nothing said in it.
fn read_codex(path: &Path, names: &HashMap<String, String>) -> Option<(String, PathBuf, String)> {
    let records = head_records(path, HEAD)?;
    let meta = records.first()?;
    if meta.get("type").and_then(Value::as_str) != Some("session_meta") {
        return None;
    }
    let payload = meta.get("payload")?;
    if payload.get("source").and_then(Value::as_str) != Some("cli") {
        return None;
    }
    let id = text(payload, "id")?;
    let cwd = PathBuf::from(text(payload, "cwd")?);
    let title = match names.get(&id) {
        Some(name) => name.clone(),
        None => records.iter().find_map(codex_prompt)?,
    };
    Some((id, cwd, one_line(&title, 80)))
}

/// What a person typed, from a codex `response_item` user message. Codex's
/// own context blocks (`<environment_context>`, `<user_shell_command>`, …)
/// start with `<`.
fn codex_prompt(record: &Value) -> Option<String> {
    if record.get("type").and_then(Value::as_str) != Some("response_item") {
        return None;
    }
    let payload = record.get("payload")?;
    if payload.get("role").and_then(Value::as_str) != Some("user") {
        return None;
    }
    said(payload.get("content")?, "input_text")
}

// ---- pi -------------------------------------------------------------------

/// The newest pi sessions this service did not start, newest first, leaving
/// out the ids in `held`.
pub fn recent_pi(sessions: &Path, held: &HashSet<String>, limit: usize) -> Vec<Found> {
    first_found(transcripts(sessions, 1), held, limit, read_pi, "pi")
}

/// `(id, cwd, title)` for a pi session, `None` for one carrying this
/// service's brief or with nothing said in it.
fn read_pi(path: &Path) -> Option<(String, PathBuf, String)> {
    let records = head_records(path, HEAD)?;
    let header = records.first()?;
    if header.get("type").and_then(Value::as_str) != Some("session") {
        return None;
    }
    let id = text(header, "id")?;
    let cwd = PathBuf::from(text(header, "cwd")?);
    let mut first_prompt = None;
    for record in &records {
        let Some(message) = record.get("message") else {
            continue;
        };
        match message.get("role").and_then(Value::as_str) {
            Some("system") => {
                let addendum = message
                    .pointer("/sections/addendum")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let addendum = addendum
                    .trim_start()
                    .trim_start_matches("<addendum>")
                    .trim_start();
                if addendum.starts_with(BRIEF_MARK) {
                    return None;
                }
            }
            Some("user") if first_prompt.is_none() => {
                first_prompt = message.get("content").and_then(|c| said(c, "text"));
            }
            _ => {}
        }
        if first_prompt.is_some() {
            break;
        }
    }
    let name = tail_records(path)?
        .iter()
        .filter(|r| r.get("type").and_then(Value::as_str) == Some("session_info"))
        .filter_map(|r| text(r, "name"))
        .next_back();
    let title = name.or(first_prompt)?;
    Some((id, cwd, one_line(&title, 80)))
}

// ---- reading --------------------------------------------------------------

/// The JSON records in the first `cap` bytes, whole lines only.
fn head_records(path: &Path, cap: u64) -> Option<Vec<Value>> {
    let file = std::fs::File::open(path).ok()?;
    let mut records = Vec::new();
    let mut reader = BufReader::new(file.take(cap));
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        // A line the cap cut short has no newline, and is not whole.
        if !line.ends_with('\n') && reader.get_ref().limit() == 0 {
            break;
        }
        if let Ok(record) = serde_json::from_str::<Value>(line.trim()) {
            records.push(record);
        }
    }
    Some(records)
}

/// The JSON records in the last [`TAIL`] bytes, whole lines only.
fn tail_records(path: &Path) -> Option<Vec<Value>> {
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(TAIL);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut tail = Vec::new();
    file.take(TAIL).read_to_end(&mut tail).ok()?;
    let mut lines: Vec<&[u8]> = tail.split(|b| *b == b'\n').collect();
    if start > 0 && !lines.is_empty() {
        lines.remove(0);
    }
    Some(
        lines
            .into_iter()
            .filter_map(|l| serde_json::from_slice::<Value>(l).ok())
            .collect(),
    )
}

fn text(record: &Value, field: &str) -> Option<String> {
    record
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// The words in a message's content: a string, or the parts of `part_type`.
/// Wrappers an agent adds itself start with `<`, and are not what was said.
fn said(content: &Value, part_type: &str) -> Option<String> {
    let text = match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter(|p| p.get("type").and_then(Value::as_str) == Some(part_type))
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(" "),
        _ => return None,
    };
    let text = text.trim();
    (!text.is_empty() && !text.starts_with('<')).then(|| text.to_string())
}

fn one_line(text: &str, max: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max {
        return flat;
    }
    let mut cut: String = flat.chars().take(max - 1).collect();
    cut.push('…');
    cut
}

/// `2026-12-07T09:01:56.775Z`, `…T09:01:22.393474961+00:00`: the shapes the
/// ACP agents write. Whole seconds, which is all ordering needs.
fn parse_rfc3339(s: &str) -> Option<SystemTime> {
    let (date, time) = s.trim().split_once(['T', ' '])?;
    let mut ymd = date.splitn(3, '-').map(|p| p.parse::<i64>().ok());
    let (y, m, d) = (ymd.next()??, ymd.next()??, ymd.next()??);
    let zone_at = time.find(['Z', 'z', '+', '-']).unwrap_or(time.len());
    let (clock, zone) = time.split_at(zone_at);
    let clock = clock.split('.').next()?;
    let mut hms = clock.splitn(3, ':').map(|p| p.parse::<i64>().ok());
    let (h, mi) = (hms.next()??, hms.next()??);
    let sec = hms.next().flatten().unwrap_or(0);
    let offset = match zone.chars().next() {
        Some(sign @ ('+' | '-')) => {
            let mut parts = zone[1..].splitn(2, ':').map(|p| p.parse::<i64>().ok());
            let oh = parts.next()??;
            let om = parts.next().flatten().unwrap_or(0);
            let secs = oh * 3600 + om * 60;
            if sign == '+' {
                secs
            } else {
                -secs
            }
        }
        _ => 0,
    };
    // Days since the epoch from the civil date (Howard Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + h * 3600 + mi * 60 + sec - offset;
    u64::try_from(secs)
        .ok()
        .map(|s| SystemTime::UNIX_EPOCH + Duration::from_secs(s))
}

// ---- choosing -------------------------------------------------------------

/// `/resume`'s words split into the agent to keep to, if the first word
/// names one, and which session.
pub fn parse_request(words: &str) -> (Option<&'static str>, String) {
    let words = words.trim();
    let (first, rest) = words
        .split_once(char::is_whitespace)
        .map(|(f, r)| (f, r.trim()))
        .unwrap_or((words, ""));
    match crate::agent::canonical_name(&first.to_ascii_lowercase()) {
        Some(agent) => (Some(agent), rest.to_string()),
        None => (None, words.to_string()),
    }
}

/// The command that lists `found` again, for the hints under a list.
pub fn command_for(only: Option<&str>) -> String {
    match only {
        Some(agent) => format!("/resume {agent}"),
        None => "/resume".into(),
    }
}

/// Which of `found` was meant: empty, `last` or `latest` for the newest, a
/// number as `format_list` numbers them, or the start of an id.
pub fn pick<'a>(found: &'a [Found], which: &str, only: Option<&str>) -> Result<&'a Found, String> {
    let which = which.trim();
    if found.is_empty() {
        return Err(nothing_to_take(only));
    }
    if which.is_empty()
        || which.eq_ignore_ascii_case("last")
        || which.eq_ignore_ascii_case("latest")
    {
        return Ok(&found[0]);
    }
    // Short, or it is the start of an id: ids are hex and can begin with digits.
    if let Some(n) = which.parse::<usize>().ok().filter(|_| which.len() <= 2) {
        return found.get(n.wrapping_sub(1)).ok_or_else(|| {
            format!(
                "There is no session {n}; {} lists {}.",
                command_for(only),
                found.len()
            )
        });
    }
    let hits: Vec<&Found> = found.iter().filter(|f| f.id.starts_with(which)).collect();
    match hits.as_slice() {
        [one] => Ok(one),
        [] => Err(format!("No recent session has an id starting {which}.")),
        _ => Err(format!(
            "More than one session id starts {which}; give more of it."
        )),
    }
}

fn nothing_to_take(only: Option<&str>) -> String {
    format!(
        "No {}session started outside this chat to take over. Sessions this \
         service already runs are left out.",
        only.map(|a| format!("{a} ")).unwrap_or_default()
    )
}

pub fn format_list(found: &[Found], only: Option<&str>, now: SystemTime) -> String {
    if found.is_empty() {
        return nothing_to_take(only);
    }
    let mut lines = vec![format!(
        "{} sessions started outside this chat, newest first:",
        only.unwrap_or("Agent")
    )];
    for (i, f) in found.iter().enumerate() {
        lines.push(format!(
            "{}. {} — {} · {} · {} ago · {}",
            i + 1,
            f.title,
            f.agent,
            tilde(&f.cwd),
            ago(f.modified, now),
            short_id(&f.id)
        ));
    }
    lines.join("\n")
}

/// Enough of an id to pick it by. opencode's all start `ses_`, so those
/// keep more.
fn short_id(id: &str) -> &str {
    let len = if id.starts_with("ses_") { 12 } else { 8 };
    id.get(..len).unwrap_or(id)
}

pub fn tilde(path: &Path) -> String {
    if let Some(home) = crate::platform::home_dir() {
        if let Ok(rest) = path.strip_prefix(&home) {
            return if rest.as_os_str().is_empty() {
                "~".into()
            } else {
                format!("~/{}", rest.display())
            };
        }
    }
    path.display().to_string()
}

pub fn ago(then: SystemTime, now: SystemTime) -> String {
    let secs = now.duration_since(then).unwrap_or_default().as_secs();
    match secs {
        0..=59 => "under a minute".into(),
        60..=3599 => format!("{} min", secs / 60),
        3600..=86_399 => format!("{} h", secs / 3600),
        _ => format!("{} d", secs / 86_400),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn write(path: &Path, lines: &[Value]) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
        std::fs::write(path, body).unwrap();
    }

    fn session(projects: &Path, id: &str, lines: &[Value]) -> PathBuf {
        let path = projects.join("-somewhere").join(format!("{id}.jsonl"));
        write(&path, lines);
        path
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("omatether-takeover-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    const A: &str = "11111111-1111-4111-8111-111111111111";
    const B: &str = "22222222-2222-4222-8222-222222222222";
    const C: &str = "33333333-3333-4333-8333-333333333333";

    #[test]
    fn finds_terminal_sessions_with_their_directory_and_title() {
        let root = scratch("find");
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let cwd = work.to_string_lossy().to_string();
        let projects = root.join("projects");

        session(
            &projects,
            A,
            &[
                json!({"type":"session-owner","sessionId":A}),
                json!({"type":"user","entrypoint":"cli","cwd":cwd,
                    "message":{"role":"user","content":"<command-name>/clear</command-name>"}}),
                json!({"type":"user","entrypoint":"cli","cwd":cwd,
                    "message":{"role":"user","content":[{"type":"text","text":"fix the flaky test"}]}}),
                json!({"type":"ai-title","aiTitle":"Old title"}),
                json!({"type":"ai-title","aiTitle":"Fixing the flaky test"}),
            ],
        );
        // Driven by an SDK (this service, say): not a terminal session.
        session(
            &projects,
            B,
            &[json!({"type":"user","entrypoint":"sdk-cli","cwd":cwd,
                "message":{"role":"user","content":"hello"}})],
        );
        // A terminal session this service already holds.
        session(
            &projects,
            C,
            &[json!({"type":"user","entrypoint":"cli","cwd":cwd,
                "message":{"role":"user","content":"held"}})],
        );

        let held: HashSet<String> = [C.to_string()].into();
        let found = recent_claude(&projects, &held, 8);
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0].id, A);
        assert_eq!(found[0].cwd, work);
        assert_eq!(found[0].title, "Fixing the flaky test");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn without_a_title_the_first_prompt_names_it() {
        let root = scratch("untitled");
        let cwd = root.to_string_lossy().to_string();
        let projects = root.join("projects");
        session(
            &projects,
            A,
            &[json!({"type":"user","entrypoint":"cli","cwd":cwd,
                "message":{"role":"user","content":"why   is\nthe build red"}})],
        );
        let found = recent_claude(&projects, &HashSet::new(), 8);
        assert_eq!(found[0].title, "why is the build red");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_session_whose_directory_is_gone_is_left_out() {
        let root = scratch("gone");
        let projects = root.join("projects");
        session(
            &projects,
            A,
            &[
                json!({"type":"user","entrypoint":"cli","cwd":"/no/such/dir",
                "message":{"role":"user","content":"hi"}}),
            ],
        );
        assert!(recent_claude(&projects, &HashSet::new(), 8).is_empty());
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_title_past_the_head_is_still_read_from_the_tail() {
        let root = scratch("long");
        let cwd = root.to_string_lossy().to_string();
        let projects = root.join("projects");
        let filler = "x".repeat(1000);
        let mut lines = vec![json!({"type":"user","entrypoint":"cli","cwd":cwd,
            "message":{"role":"user","content":"start"}})];
        for _ in 0..600 {
            lines.push(json!({"type":"assistant","text":filler}));
        }
        lines.push(json!({"type":"ai-title","aiTitle":"Late title"}));
        session(&projects, A, &lines);
        let found = recent_claude(&projects, &HashSet::new(), 8);
        assert_eq!(found[0].title, "Late title");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn codex_offers_tui_sessions_named_as_its_index_names_them() {
        let root = scratch("codex");
        let cwd = root.to_string_lossy().to_string();
        let home = root.join("codex");
        let day = home.join("sessions/2026/12/06");
        let meta = |id: &str, source: &str| {
            json!({"type":"session_meta","payload":{"id":id,"cwd":cwd,
                "source":source,"originator":"codex-tui","base_instructions":{"text":"…"}}})
        };
        let user = |text: &str| {
            json!({"type":"response_item","payload":{"type":"message","role":"user",
                "content":[{"type":"input_text","text":text}]}})
        };
        write(
            &day.join(format!("rollout-2026-12-06T22-19-39-{A}.jsonl")),
            &[
                meta(A, "cli"),
                user("<environment_context>\n<cwd>/x</cwd>"),
                user("make the web channel   work off the tailnet"),
            ],
        );
        write(
            &day.join(format!("rollout-2026-12-06T22-20-00-{B}.jsonl")),
            &[meta(B, "cli"), user("renamed one")],
        );
        // `codex exec`, which is how this service runs codex.
        write(
            &day.join(format!("rollout-2026-12-06T22-21-00-{C}.jsonl")),
            &[meta(C, "exec"), user("ours")],
        );
        std::fs::write(
            home.join("session_index.jsonl"),
            format!(
                "{}\n{}\n",
                json!({"id":B,"thread_name":"First name"}),
                json!({"id":B,"thread_name":"Web channel off tailnet"})
            ),
        )
        .unwrap();

        let mut found = recent_codex(&home, &HashSet::new(), 8);
        found.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(found.len(), 2, "{found:?}");
        assert_eq!(found[0].title, "make the web channel work off the tailnet");
        assert_eq!(found[1].title, "Web channel off tailnet");
        assert!(found.iter().all(|f| f.agent == "codex" && f.cwd == root));
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn pi_leaves_out_sessions_carrying_this_services_brief() {
        let root = scratch("pi");
        let cwd = root.to_string_lossy().to_string();
        let sessions = root.join("sessions/--somewhere--");
        let header = |id: &str| json!({"type":"session","version":3,"id":id,"cwd":cwd});
        let system = |addendum: Option<&str>| {
            let mut sections = json!({"preamble":"You are a coding assistant running inside pi"});
            if let Some(a) = addendum {
                sections["addendum"] = json!(a);
            }
            json!({"type":"message","message":{"role":"system","content":"","sections":sections}})
        };
        let user = |text: &str| {
            json!({"type":"message","message":{"role":"user",
                "content":[{"type":"text","text":text}]}})
        };
        write(
            &sessions.join(format!("2026-12-06T03-52-27-018Z_{A}.jsonl")),
            &[header(A), system(None), user("submit a PR")],
        );
        write(
            &sessions.join(format!("2026-12-06T03-53-00-000Z_{B}.jsonl")),
            &[
                header(B),
                system(None),
                user("long talk"),
                json!({"type":"session_info","name":"Old"}),
                json!({"type":"session_info","name":"Refactor auth"}),
            ],
        );
        write(
            &sessions.join(format!("2026-12-07T09-21-10-158Z_{C}.jsonl")),
            &[
                header(C),
                system(Some(&format!(
                    "<addendum>\n{BRIEF_MARK} from a chat app on the user's phone"
                ))),
                user("from the chat"),
            ],
        );

        let mut found = recent_pi(&root.join("sessions"), &HashSet::new(), 8);
        found.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(found.len(), 2, "{found:?}");
        assert_eq!(
            (found[0].id.as_str(), found[0].title.as_str()),
            (A, "submit a PR")
        );
        assert_eq!(found[1].title, "Refactor auth");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn acp_sessions_sort_by_when_they_were_updated() {
        let listed = vec![
            crate::acp::Listed {
                id: "old".into(),
                cwd: "/w".into(),
                title: Some("Older".into()),
                updated: Some("2026-12-06T08:22:23Z".into()),
            },
            crate::acp::Listed {
                id: "new".into(),
                cwd: "/w".into(),
                title: None,
                updated: Some("2026-12-09T14:24:36.393474961+00:00".into()),
            },
            crate::acp::Listed {
                id: "ses_placeholder".into(),
                cwd: "/w".into(),
                title: Some("New session - 2026-12-07T09:01:56.737Z".into()),
                updated: Some("2026-12-07T09:01:56.775Z".into()),
            },
        ];
        let mut found = from_acp("agy", listed);
        found.sort_by_key(|f| std::cmp::Reverse(f.modified));
        assert_eq!(found[0].id, "new");
        assert_eq!(found[0].title, "untitled");
        assert_eq!(found[1].title, "untitled", "opencode's placeholder");
        assert_eq!(found[2].title, "Older");
    }

    #[test]
    fn rfc3339_times_parse_with_and_without_offsets() {
        let at = |s| {
            parse_rfc3339(s)
                .unwrap()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs()
        };
        assert_eq!(at("1970-01-01T00:00:00Z"), 0);
        assert_eq!(at("2000-03-01T00:00:00Z"), 951_868_800);
        assert_eq!(
            at("2026-12-07T09:01:56.775Z"),
            at("2026-12-07T17:01:56+08:00")
        );
        assert_eq!(
            at("2026-12-07T09:01:56.393474961+00:00"),
            at("2026-12-07T04:01:56-05:00")
        );
        assert!(parse_rfc3339("yesterday").is_none());
    }

    #[test]
    fn scan_keeps_to_one_agent_when_asked() {
        let root = scratch("only");
        let cwd = root.to_string_lossy().to_string();
        let projects = root.join("projects");
        session(
            &projects,
            A,
            &[json!({"type":"user","entrypoint":"cli","cwd":cwd,
                "message":{"role":"user","content":"hi"}})],
        );
        let sources = Sources {
            claude: Some(projects),
            ..Default::default()
        };
        let held = HashSet::new();
        assert_eq!(scan(&sources, None, &held, 8).len(), 1);
        assert_eq!(scan(&sources, Some("claude"), &held, 8).len(), 1);
        assert!(scan(&sources, Some("codex"), &held, 8).is_empty());
        std::fs::remove_dir_all(&root).ok();
    }

    /// `cargo test -- --ignored live_resume_list --nocapture` lists what
    /// `/resume` would offer from this machine.
    #[tokio::test]
    #[ignore]
    async fn live_resume_list() {
        let started = std::time::Instant::now();
        let found = gather(None, None, HashSet::new(), LIST).await;
        println!("{}", format_list(&found, None, SystemTime::now()));
        println!("({} ms)", started.elapsed().as_millis());
    }

    fn found(id: &str) -> Found {
        Found {
            agent: "claude",
            id: id.into(),
            cwd: "/tmp".into(),
            title: "t".into(),
            modified: SystemTime::UNIX_EPOCH,
        }
    }

    #[test]
    fn pick_takes_last_a_number_or_an_id_prefix() {
        let list = vec![found(A), found(B)];
        assert_eq!(pick(&list, "", None).unwrap().id, A);
        assert_eq!(pick(&list, "LAST", None).unwrap().id, A);
        assert_eq!(pick(&list, "2", None).unwrap().id, B);
        assert_eq!(pick(&list, "2222", None).unwrap().id, B);
        assert!(pick(&list, "3", None).is_err());
        assert!(pick(&list, "0", None).is_err());
        assert!(pick(&list, "9999", None).is_err());
        assert!(pick(&[], "", None).is_err());
    }

    #[test]
    fn a_request_may_start_with_an_agent() {
        assert_eq!(parse_request(""), (None, String::new()));
        assert_eq!(parse_request("last"), (None, "last".into()));
        assert_eq!(parse_request("codex"), (Some("codex"), String::new()));
        assert_eq!(parse_request("Pi 2"), (Some("pi"), "2".into()));
        assert_eq!(
            parse_request("opencode ses_db04"),
            (Some("opencode"), "ses_db04".into())
        );
        assert_eq!(parse_request("3"), (None, "3".into()));
    }
}
