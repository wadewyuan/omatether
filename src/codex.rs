//! Codex adapter.
//!
//! `codex exec --json` is a different animal from Claude's persistent session:
//! one process per turn, emitting JSONL and exiting. Continuity comes from
//! `codex exec resume <thread_id>`, and the thread id is assigned by Codex on
//! the first turn rather than chosen by us — which is why [`AgentEvent::Ready`]
//! carries a session id the core persists.
//!
//! It also cannot gate tools. `--approve-for-me` routes approvals through an
//! automatic review inside a workspace-write sandbox; there is no callback for
//! a human. [`Agent::gates_tools`] reports false so the core can say so rather
//! than leaving someone waiting for a prompt that will never come. The flag
//! has to precede `exec`: on 0.169 `exec resume` accepts only `--config` and
//! `--json`, and the flag after `resume` is an unexpected argument.
//!
//! Event vocabulary confirmed against codex-cli 0.152.1: `thread.started`,
//! `turn.started`, `turn.completed`, `turn.failed`, `item.started`,
//! `item.updated`, `item.completed`, with item types `agent_message`,
//! `reasoning`, `command_execution`, `file_change`, `mcp_tool_call`,
//! `web_search`, `todo_list` and `error`.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::mpsc;
use tokio::sync::Mutex;

use crate::agent::{ActiveDefaults, Agent, ModelCatalog};
use crate::event::AgentEvent;

const EVENT_BUFFER: usize = 256;

pub struct Config {
    pub cwd: PathBuf,
    /// Codex's own thread id, when resuming.
    pub thread_id: Option<String>,
    /// `-m`, or `None` to let Codex pick.
    pub model: Option<String>,
    /// `-c model_reasoning_effort=...`, or `None` to let Codex pick.
    pub effort: Option<String>,
    /// `developer_instructions`: see [`crate::agent::SpawnConfig::brief`].
    pub brief: Option<String>,
    /// Set on the agent's process: `OMATETHER_THREAD` and `OMATETHER_CTL`,
    /// so `omatether task …` run by the agent knows which thread it is for.
    pub env: Vec<(String, String)>,
}

pub struct CodexSession {
    cwd: PathBuf,
    /// Assigned by Codex on the first turn; used to resume every turn after.
    thread_id: Arc<Mutex<Option<String>>>,
    /// Passed to every turn's process. A plain field rather than shared state:
    /// nothing but `set_model` writes it, and the process it applies to has not
    /// started yet.
    model: Option<String>,
    effort: Option<String>,
    brief: Option<String>,
    env: Vec<(String, String)>,
    events: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    /// The running turn's process, so `cancel` has something to kill.
    child: Arc<Mutex<Option<(tokio::process::Child, crate::platform::ProcessJob)>>>,
    /// Per-turn cancellation flag shared with that turn's reader task, so a
    /// killed process does not emit a late `TurnEnd` or clobber a newer turn.
    cancelled: Option<Arc<AtomicBool>>,
}

impl CodexSession {
    pub fn new(config: Config) -> (Self, mpsc::Receiver<AgentEvent>) {
        let (tx, rx) = mpsc::channel(EVENT_BUFFER);
        (
            Self {
                cwd: config.cwd,
                thread_id: Arc::new(Mutex::new(config.thread_id)),
                model: config.model,
                effort: config.effort,
                brief: config.brief,
                env: config.env,
                events: tx,
                busy: Arc::new(AtomicBool::new(false)),
                child: Arc::new(Mutex::new(None)),
                cancelled: None,
            },
            rx,
        )
    }
}

#[async_trait]
impl Agent for CodexSession {
    fn name(&self) -> &'static str {
        "codex"
    }

    /// `codex exec` approves its own tools inside a sandbox; there is no
    /// callback to route to a human.
    fn gates_tools(&self) -> bool {
        false
    }


    fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    async fn prompt(&mut self, text: &str) -> Result<()> {
        if self.busy.swap(true, Ordering::SeqCst) {
            bail!("a turn is already running — cancel it first");
        }

        let resume = self.thread_id.lock().await.clone();

        let mut command = crate::platform::tokio_command("codex");
        command
            .args(exec_args(
                resume.as_deref(),
                self.model.as_deref(),
                self.effort.as_deref(),
                self.brief.as_deref(),
                text,
            ))
            .current_dir(&self.cwd)
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        // Leave the busy flag honest if the spawn fails. Without this one
        // missing `codex` binary wedges the thread on "a turn is already
        // running" until the service restarts, because nothing else ever
        // clears the flag — only the reader task does, and there is no reader
        // task when there is no process.
        let (mut child, job) = match crate::platform::spawn_tree(&mut command) {
            Ok(spawned) => spawned,
            Err(e) => {
                self.busy.store(false, Ordering::SeqCst);
                return Err(e).context("spawning `codex` — is it on PATH?");
            }
        };

        let stdout = child.stdout.take().expect("stdout was piped");
        let stderr = child.stderr.take().expect("stderr was piped");
        *self.child.lock().await = Some((child, job));
        let cancelled = Arc::new(AtomicBool::new(false));
        self.cancelled = Some(cancelled.clone());

        let stderr = tokio::spawn(log_stderr(stderr));
        tokio::spawn(read_events(
            stdout,
            self.events.clone(),
            self.busy.clone(),
            cancelled,
            self.thread_id.clone(),
            self.child.clone(),
            resume.is_none(),
            stderr,
        ));

        Ok(())
    }

    /// Nothing to tell: the model is a flag on the next turn's process, and
    /// there is no process between turns to reject a bad name. Codex will,
    /// when it runs.
    async fn set_model(&mut self, model: Option<&str>) -> Result<Option<String>> {
        self.model = model.map(String::from);
        Ok(None)
    }

    async fn set_effort(&mut self, effort: Option<&str>) -> Result<Option<String>> {
        match effort {
            None => {
                self.effort = None;
                Ok(None)
            }
            Some(level) => {
                let resolved =
                    validate_effort(&self.cwd, self.model.as_deref(), level).await?;
                self.effort = Some(resolved.clone());
                Ok(Some(resolved))
            }
        }
    }

    fn current_effort(&self) -> Option<String> {
        self.effort.clone().or_else(|| configured_effort(&self.cwd))
    }

    async fn cancel(&mut self) -> Result<()> {
        if let Some(flag) = self.cancelled.take() {
            flag.store(true, Ordering::SeqCst);
        }
        if let Some((mut child, _job)) = self.child.lock().await.take() {
            child.kill().await.ok();
        }
        self.busy.store(false, Ordering::SeqCst);
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.cancel().await
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_events(
    stdout: tokio::process::ChildStdout,
    tx: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    thread_id: Arc<Mutex<Option<String>>>,
    child: Arc<Mutex<Option<(tokio::process::Child, crate::platform::ProcessJob)>>>,
    announce_ready: bool,
    stderr: tokio::task::JoinHandle<Option<String>>,
) {
    let mut lines = BufReader::new(stdout).lines();
    let mut ended = false;

    while let Ok(Some(line)) = lines.next_line().await {
        if cancelled.load(Ordering::SeqCst) {
            return;
        }
        if line.trim().is_empty() {
            continue;
        }

        let frame: Value = match serde_json::from_str(&line) {
            Ok(value) => value,
            Err(e) => {
                let _ = tx
                    .send(AgentEvent::Error {
                        message: format!("unparseable codex frame: {e}: {line}"),
                    })
                    .await;
                continue;
            }
        };

        // Capture the thread id before normalizing, so the core can persist it
        // and resume this conversation after a restart.
        if frame.get("type").and_then(Value::as_str) == Some("thread.started") {
            if let Some(id) = frame.get("thread_id").and_then(Value::as_str) {
                *thread_id.lock().await = Some(id.to_string());
            }
        }

        for event in normalize(&frame, announce_ready) {
            if matches!(event, AgentEvent::TurnEnd { .. }) {
                ended = true;
            }
            if tx.send(event).await.is_err() {
                return;
            }
        }
    }

    if cancelled.load(Ordering::SeqCst) {
        return;
    }

    // The process exits at the end of every turn, so a missing turn.completed
    // means it died rather than finished — say so instead of leaving the chat
    // waiting forever.
    if !ended {
        // stdout has closed, so the process is exiting and stderr closes with
        // it; the cap only guards against a grandchild holding the pipe open.
        let last = tokio::time::timeout(Duration::from_secs(2), stderr)
            .await
            .ok()
            .and_then(Result::ok)
            .flatten();
        let _ = tx
            .send(AgentEvent::TurnEnd {
                ok: false,
                detail: Some(exit_detail(last.as_deref())),
            })
            .await;
    }

    if let Some((_child, job)) = child.lock().await.take() {
        // A turn that finished leaves what it started in the background
        // alone; one that died takes its tree with it when `job` drops.
        if ended {
            job.release();
        }
    }
    busy.store(false, Ordering::SeqCst);
}

/// Probe Codex's active model, active reasoning effort, and catalogs without
/// starting a turn. Reads `<cwd>/.codex/config.toml` / `$CODEX_HOME/config.toml`
/// / `~/.codex/config.toml`, falling back to `codex debug models`.
pub async fn probe_models(
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> Result<ModelCatalog> {
    let parsed = debug_models(cwd, Duration::from_secs(20)).await?;
    let active_model = requested_model
        .map(String::from)
        .or_else(|| configured_model(cwd))
        .or_else(|| parsed.default_model.clone());
    let entry = active_model
        .as_deref()
        .and_then(|m| parsed.find(m))
        .or_else(|| parsed.entries.first());
    let current_effort = requested_effort
        .map(String::from)
        .or_else(|| configured_effort(cwd))
        .or_else(|| entry.and_then(|e| e.default_effort.clone()));
    let efforts = entry.map(|e| e.efforts.clone()).unwrap_or_default();
    Ok(ModelCatalog {
        current: active_model,
        models: parsed.visible_models(),
        current_effort,
        efforts,
    })
}

/// Fast active model & effort lookup for `/new` and `/status`: checks
/// config.toml first (<1ms) and only invokes `codex debug models` when either
/// value is missing from config.
pub async fn probe_defaults(
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> ActiveDefaults {
    let model = requested_model
        .map(String::from)
        .or_else(|| configured_model(cwd));
    let effort = requested_effort
        .map(String::from)
        .or_else(|| configured_effort(cwd));
    if model.is_some() && effort.is_some() {
        return ActiveDefaults { model, effort };
    }
    let parsed = debug_models(cwd, Duration::from_secs(5)).await.ok();
    let final_model = model.or_else(|| parsed.as_ref().and_then(|p| p.default_model.clone()));
    let final_effort = effort.or_else(|| {
        let p = parsed.as_ref()?;
        let entry = final_model
            .as_deref()
            .and_then(|m| p.find(m))
            .or_else(|| p.entries.first())?;
        entry.default_effort.clone()
    });
    ActiveDefaults {
        model: final_model,
        effort: final_effort,
    }
}

/// Validate a requested effort level against `codex debug models` for the
/// active model when that catalog names supported levels.
pub async fn validate_effort(cwd: &Path, model: Option<&str>, level: &str) -> Result<String> {
    let target = model.map(String::from).or_else(|| configured_model(cwd));
    if let Ok(parsed) = debug_models(cwd, Duration::from_secs(10)).await {
        let entry = target
            .as_deref()
            .and_then(|m| parsed.find(m))
            .or_else(|| {
                parsed
                    .default_model
                    .as_deref()
                    .and_then(|m| parsed.find(m))
            });
        if let Some(entry) = entry {
            if !entry.efforts.is_empty() {
                if let Some(matched) = entry
                    .efforts
                    .iter()
                    .find(|e| e.eq_ignore_ascii_case(level))
                {
                    return Ok(matched.clone());
                }
                bail!(
                    "codex model {} does not accept effort '{level}' — try one of: {}",
                    entry.slug,
                    entry.efforts.join(", ")
                );
            }
        }
    }
    Ok(level.to_string())
}

#[derive(Debug, Clone)]
struct CodexModelEntry {
    slug: String,
    visible: bool,
    default_effort: Option<String>,
    efforts: Vec<String>,
}

#[derive(Debug, Clone)]
struct ParsedCodexModels {
    default_model: Option<String>,
    entries: Vec<CodexModelEntry>,
}

impl ParsedCodexModels {
    fn find(&self, slug: &str) -> Option<&CodexModelEntry> {
        self.entries
            .iter()
            .find(|e| e.slug.eq_ignore_ascii_case(slug))
    }

    fn visible_models(&self) -> Vec<String> {
        let listed: Vec<String> = self
            .entries
            .iter()
            .filter(|e| e.visible)
            .map(|e| e.slug.clone())
            .collect();
        if listed.is_empty() {
            self.entries.iter().map(|e| e.slug.clone()).collect()
        } else {
            listed
        }
    }
}

async fn debug_models(cwd: &Path, timeout: Duration) -> Result<ParsedCodexModels> {
    let mut command = crate::platform::tokio_command("codex");
    command
        .arg("debug")
        .arg("models")
        .current_dir(cwd)
        .kill_on_drop(true);

    let output = match tokio::time::timeout(timeout, command.output()).await {
        Ok(output) => output.context("running `codex debug models`")?,
        Err(_) => bail!(
            "`codex debug models` did not answer within {}s",
            timeout.as_secs()
        ),
    };
    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr);
        bail!("`codex debug models` exited {}: {err}", output.status);
    }

    parse_codex_models(&String::from_utf8_lossy(&output.stdout))
}

fn codex_home_dir() -> Option<PathBuf> {
    std::env::var_os("CODEX_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| crate::platform::home_dir().map(|h| h.join(".codex")))
}

/// Read top-level `model = "..."` from Codex's config.toml files.
pub fn configured_model(cwd: &Path) -> Option<String> {
    configured_key_from_paths(cwd, codex_home_dir().as_deref(), "model")
}

/// Read top-level `model_reasoning_effort = "..."` from Codex's config.toml files.
pub fn configured_effort(cwd: &Path) -> Option<String> {
    configured_key_from_paths(cwd, codex_home_dir().as_deref(), "model_reasoning_effort")
}

fn configured_key_from_paths(
    cwd: &Path,
    codex_home: Option<&Path>,
    key: &str,
) -> Option<String> {
    let mut candidates = vec![cwd.join(".codex").join("config.toml")];
    if let Some(dir) = codex_home {
        candidates.push(dir.join("config.toml"));
    }
    for path in candidates {
        if let Ok(raw) = std::fs::read_to_string(&path) {
            if let Some(val) = parse_toml_top_level_key(&raw, key) {
                return Some(val);
            }
        }
    }
    None
}

/// Extract a top-level `model = "..."` (or `'...'`) from a TOML file, stopping
/// before the first `[table]` header.
#[cfg(test)]
pub fn parse_toml_top_level_model(raw: &str) -> Option<String> {
    parse_toml_top_level_key(raw, "model")
}

/// Extract a top-level `<target_key> = "..."` (or `'...'`) from a TOML file,
/// stopping before the first `[table]` header.
pub fn parse_toml_top_level_key(raw: &str, target_key: &str) -> Option<String> {
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with('[') {
            break;
        }
        let Some((key, val)) = trimmed.split_once('=') else {
            continue;
        };
        if key.trim() != target_key {
            continue;
        }
        let val = val.trim();
        if let Some(rest) = val.strip_prefix('"') {
            let end = rest.find('"')?;
            let parsed = rest[..end].trim();
            if !parsed.is_empty() {
                return Some(parsed.to_string());
            }
        } else if let Some(rest) = val.strip_prefix('\'') {
            let end = rest.find('\'')?;
            let parsed = rest[..end].trim();
            if !parsed.is_empty() {
                return Some(parsed.to_string());
            }
        }
    }
    None
}

/// Arguments for one `codex exec` turn.
///
/// `--approve-for-me` and `-m` go before `exec`. Codex copies those root
/// flags into the exec session. `exec resume` does not take them: on 0.169
/// its usage is `codex exec resume --config <key=value> --json <SESSION_ID>
/// [PROMPT]`, and `--approve-for-me` after `resume` exits before a turn
/// starts. `--config` and `--json` are the two flags that usage still allows
/// there, so the effort override, the brief and the JSON stream stay after
/// `resume`.
fn exec_args(
    resume: Option<&str>,
    model: Option<&str>,
    effort: Option<&str>,
    brief: Option<&str>,
    text: &str,
) -> Vec<String> {
    let mut args = vec!["--approve-for-me".to_string()];
    if let Some(model) = model {
        args.push("-m".into());
        args.push(model.into());
    }
    args.push("exec".into());
    // `resume <id> <prompt>` continues the conversation; a bare `exec
    // <prompt>` starts one.
    if let Some(id) = resume {
        args.push("resume".into());
        args.push(id.into());
    }
    // `codex exec` runs only inside a git repo without this: it refuses
    // anything else with "Not inside a trusted directory", and a trusted
    // directory does not count. Trust is honored by the interactive TUI, not
    // by `exec`. On 0.174, neither a `[projects."<dir>"] trust_level =
    // "trusted"` entry nor `exec --trust` got past it outside a repo. Both
    // `exec` and `exec resume` take the flag.
    args.push("--skip-git-repo-check".into());
    if let Some(effort) = effort {
        args.push("-c".into());
        args.push(reasoning_effort_override(effort));
    }
    // Every turn is its own process, so every turn is told.
    if let Some(brief) = brief {
        args.push("-c".into());
        args.push(developer_instructions(brief));
    }
    args.push("--json".into());
    args.push("--".into());
    args.push(text.into());
    args
}

fn reasoning_effort_override(effort: &str) -> String {
    let quoted = serde_json::to_string(effort).expect("a string always serializes");
    format!("model_reasoning_effort={quoted}")
}

/// The `-c` override that tells codex something on top of its own prompt.
///
/// `developer_instructions` is a top-level config key (read out of the 0.154
/// binary; `--help` does not list config keys). `-c` parses its value as TOML
/// and falls back to the raw string when that fails — so an unquoted sentence
/// works until one happens to parse as something else. Quoted, it is always a
/// string. A JSON string literal is a valid TOML basic string: same escapes.
fn developer_instructions(brief: &str) -> String {
    let quoted = serde_json::to_string(brief).expect("a string always serializes");
    format!("developer_instructions={quoted}")
}

fn parse_codex_models(out: &str) -> Result<ParsedCodexModels> {
    let line = out
        .lines()
        .find(|line| line.trim_start().starts_with('{'))
        .context("`codex debug models` printed no JSON")?;
    let frame: Value =
        serde_json::from_str(line.trim()).context("parsing the codex model catalog")?;
    let models = frame
        .get("models")
        .and_then(Value::as_array)
        .context("the codex model catalog named no models")?;

    let mut entries = Vec::new();
    let mut default_model: Option<String> = None;
    for model in models {
        let slug = match model.get("slug").and_then(Value::as_str) {
            Some(slug) if !slug.is_empty() => slug.to_string(),
            _ => continue,
        };
        if default_model.is_none() && model.get("is_default").and_then(Value::as_bool) == Some(true)
        {
            default_model = Some(slug.clone());
        }
        let visible = model.get("visibility").and_then(Value::as_str) == Some("list");
        let default_effort = model
            .get("default_reasoning_level")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let efforts = model
            .get("supported_reasoning_levels")
            .and_then(Value::as_array)
            .map(|levels| {
                levels
                    .iter()
                    .filter_map(|lvl| {
                        lvl.get("effort")
                            .and_then(Value::as_str)
                            .or_else(|| lvl.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from)
                    })
                    .collect()
            })
            .unwrap_or_default();
        entries.push(CodexModelEntry {
            slug,
            visible,
            default_effort,
            efforts,
        });
    }
    Ok(ParsedCodexModels {
        default_model,
        entries,
    })
}

/// Parse both the visible slugs, default model, and reasoning effort info from
/// `codex debug models` JSON output.
#[cfg(test)]
pub fn parse_model_catalog_info(out: &str) -> Result<ModelCatalog> {
    let parsed = parse_codex_models(out)?;
    let entry = parsed
        .default_model
        .as_deref()
        .and_then(|m| parsed.find(m))
        .or_else(|| parsed.entries.first());
    Ok(ModelCatalog {
        current: parsed.default_model.clone(),
        models: parsed.visible_models(),
        current_effort: entry.and_then(|e| e.default_effort.clone()),
        efforts: entry.map(|e| e.efforts.clone()).unwrap_or_default(),
    })
}

/// The slugs the catalog lists. `visibility: "hide"` are the ones codex keeps
/// out of its own model picker, and a slug nobody would pick from chat is the
/// kind of thing that belongs there. If the field ever goes away, the whole
/// catalog is the honest fallback rather than nothing.
#[cfg(test)]
pub fn parse_model_catalog(out: &str) -> Result<Vec<String>> {
    parse_model_catalog_info(out).map(|c| c.models)
}

/// Turn one Codex frame into zero or more normalized events.
pub fn normalize(frame: &Value, announce_ready: bool) -> Vec<AgentEvent> {
    let kind = frame
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();

    match kind {
        "thread.started" => {
            if !announce_ready {
                return Vec::new();
            }
            vec![AgentEvent::Ready {
                session_id: frame
                    .get("thread_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                model: None,
                cwd: None,
                tools: Vec::new(),
            }]
        }

        // Turn framing carries nothing a chat channel renders.
        "turn.started" => Vec::new(),

        "turn.completed" => vec![AgentEvent::TurnEnd {
            ok: true,
            detail: None,
        }],

        "turn.failed" => vec![AgentEvent::TurnEnd {
            ok: false,
            detail: frame
                .get("error")
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .map(String::from),
        }],

        // Codex reports an item once it is done rather than streaming its
        // innards, so only the completed form carries content.
        "item.completed" => match frame.get("item") {
            Some(item) => item_events(item),
            None => vec![AgentEvent::Unknown { raw: frame.clone() }],
        },

        // Transport-level retries and warnings. Real, but not a turn outcome.
        "error" => vec![AgentEvent::Error {
            message: frame
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("codex error")
                .to_string(),
        }],

        "item.started" | "item.updated" => Vec::new(),

        _ => vec![AgentEvent::Unknown { raw: frame.clone() }],
    }
}

fn item_events(item: &Value) -> Vec<AgentEvent> {
    let text_at = |key: &str| item.get(key).and_then(Value::as_str).map(String::from);
    let id = text_at("id").unwrap_or_default();

    match item.get("type").and_then(Value::as_str).unwrap_or_default() {
        "agent_message" => {
            // The field is `text`; fall back to `message` rather than dropping
            // the reply if that ever changes.
            let text = text_at("text").or_else(|| text_at("message"));
            match text {
                Some(text) => vec![AgentEvent::Text { text }],
                None => vec![AgentEvent::Unknown { raw: item.clone() }],
            }
        }

        "reasoning" => vec![AgentEvent::Thinking {
            text: text_at("text").unwrap_or_default(),
        }],

        "command_execution" => vec![AgentEvent::ToolCall {
            id,
            name: "Bash".to_string(),
            input: serde_json::json!({ "command": text_at("command").unwrap_or_default() }),
        }],

        "file_change" => vec![AgentEvent::ToolCall {
            id,
            name: "Edit".to_string(),
            input: item.get("changes").cloned().unwrap_or(Value::Null),
        }],

        "mcp_tool_call" => vec![AgentEvent::ToolCall {
            id,
            name: text_at("server").unwrap_or_else(|| "mcp".to_string()),
            input: item.get("arguments").cloned().unwrap_or(Value::Null),
        }],

        "web_search" => vec![AgentEvent::ToolCall {
            id,
            name: "WebSearch".to_string(),
            input: serde_json::json!({ "query": text_at("query").unwrap_or_default() }),
        }],

        "error" => vec![AgentEvent::Error {
            message: text_at("message").unwrap_or_else(|| "codex item error".into()),
        }],

        // todo_list and anything newer.
        _ => vec![AgentEvent::Unknown { raw: item.clone() }],
    }
}

/// Logs codex's stderr and returns its last non-empty line: when codex exits
/// before a turn, that line is the reason ("Not inside a trusted directory …"),
/// and the chat should quote it rather than point at a log.
async fn log_stderr(stderr: tokio::process::ChildStderr) -> Option<String> {
    let mut lines = BufReader::new(stderr).lines();
    let mut last = None;
    while let Ok(Some(line)) = lines.next_line().await {
        tracing::info!(target: "omatether::codex", "{line}");
        if !line.trim().is_empty() {
            last = Some(line);
        }
    }
    last
}

fn exit_detail(last_stderr: Option<&str>) -> String {
    match last_stderr.map(str::trim) {
        Some(reason) => {
            let reason: String = reason.chars().take(500).collect();
            format!("codex exited without completing the turn: {reason}")
        }
        None => "codex exited without completing the turn".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approve_for_me_stays_in_front_of_resume() {
        let args = exec_args(
            Some("thread-1"),
            Some("gpt"),
            Some("high"),
            Some("be brief"),
            "hi",
        );
        let at = |flag: &str| args.iter().position(|arg| arg == flag).unwrap();
        assert!(at("--approve-for-me") < at("exec"));
        assert!(at("-m") < at("exec"));
        assert!(at("exec") < at("resume"));
        assert_eq!(args[at("resume") + 1], "thread-1");
        assert!(at("resume") < at("-c"));
        assert!(at("-c") < at("--json"));
        assert!(args.iter().any(|arg| arg == r#"model_reasoning_effort="high""#));
        assert_eq!(args.last().map(String::as_str), Some("hi"));
    }

    #[test]
    fn a_new_turn_has_no_resume() {
        let args = exec_args(None, None, None, None, "hi");
        assert!(!args.iter().any(|arg| arg == "resume"));
        assert!(args.starts_with(&["--approve-for-me".into(), "exec".into()]));
    }

    #[test]
    fn every_turn_runs_outside_a_git_repo() {
        for resume in [None, Some("thread-1")] {
            let args = exec_args(resume, None, None, None, "hi");
            let at = |flag: &str| args.iter().position(|arg| arg == flag).unwrap();
            assert!(at("exec") < at("--skip-git-repo-check"));
            assert!(at("--skip-git-repo-check") < at("--"));
        }
    }

    #[test]
    fn an_early_exit_quotes_codex() {
        assert_eq!(
            exit_detail(Some("Not inside a trusted directory and --skip-git-repo-check was not specified.")),
            "codex exited without completing the turn: Not inside a trusted directory and --skip-git-repo-check was not specified."
        );
        assert_eq!(exit_detail(None), "codex exited without completing the turn");
    }

    #[test]
    fn instructions_are_passed_as_a_quoted_toml_string() {
        assert_eq!(
            developer_instructions(r#"say "hi"\nthen stop"#),
            r#"developer_instructions="say \"hi\"\\nthen stop""#
        );
    }
    use serde_json::json;

    // Frames below are verbatim from a real `codex exec --json` run
    // (codex-cli 0.152.1).

    #[test]
    fn thread_started_carries_the_resumable_id() {
        let frame = json!({
            "type": "thread.started",
            "thread_id": "01a07410-3987-7630-9fee-53881cc51d72"
        });
        match normalize(&frame, true).as_slice() {
            [AgentEvent::Ready { session_id, .. }] => {
                assert_eq!(session_id, "01a07410-3987-7630-9fee-53881cc51d72");
            }
            other => panic!("expected Ready, got {other:?}"),
        }
        // On a resumed turn it is not news.
        assert!(normalize(&frame, false).is_empty());
    }

    #[test]
    fn turn_failed_reports_the_reason() {
        let frame = json!({
            "type": "turn.failed",
            "error": { "message": "unexpected status 401 Unauthorized" }
        });
        match normalize(&frame, false).as_slice() {
            [AgentEvent::TurnEnd { ok, detail }] => {
                assert!(!ok);
                assert!(detail.as_deref().unwrap().contains("401"));
            }
            other => panic!("expected TurnEnd, got {other:?}"),
        }
    }

    #[test]
    fn error_items_surface_as_errors() {
        let frame = json!({
            "type": "item.completed",
            "item": {
                "id": "item_0",
                "type": "error",
                "message": "Falling back from WebSockets to HTTPS transport."
            }
        });
        assert!(matches!(
            normalize(&frame, false).as_slice(),
            [AgentEvent::Error { .. }]
        ));
    }

    #[test]
    fn agent_message_becomes_text() {
        let frame = json!({
            "type": "item.completed",
            "item": { "id": "item_1", "type": "agent_message", "text": "pong" }
        });
        match normalize(&frame, false).as_slice() {
            [AgentEvent::Text { text }] => assert_eq!(text, "pong"),
            other => panic!("expected Text, got {other:?}"),
        }
    }

    #[test]
    fn command_execution_maps_onto_the_shared_tool_vocabulary() {
        let frame = json!({
            "type": "item.completed",
            "item": {
                "id": "item_2", "type": "command_execution",
                "command": "ls -la", "exit_code": 0
            }
        });
        match normalize(&frame, false).as_slice() {
            [AgentEvent::ToolCall { name, input, .. }] => {
                // Normalized to the same name Claude uses, so the renderer and
                // the gate list do not need per-agent knowledge.
                assert_eq!(name, "Bash");
                assert_eq!(input["command"], "ls -la");
            }
            other => panic!("expected ToolCall, got {other:?}"),
        }
    }

    #[test]
    fn turn_framing_is_not_rendered() {
        assert!(normalize(&json!({ "type": "turn.started" }), false).is_empty());
        assert!(normalize(&json!({ "type": "item.started" }), false).is_empty());
    }

    #[test]
    fn unmodelled_frames_survive_as_unknown() {
        let frame = json!({ "type": "something.new", "payload": 1 });
        assert!(matches!(
            normalize(&frame, false).as_slice(),
            [AgentEvent::Unknown { .. }]
        ));
    }

    // The catalog below is shaped on a real `codex debug models` against
    // 0.153.4, including the mise activation line the shim prints to stdout.

    #[test]
    fn the_catalog_names_the_slugs_codex_lists() {
        let out = "mise ~/.config/mise/config.toml tools: codex@0.153.4\n\
                   {\"models\":[\
                   {\"slug\":\"gpt-6-astra\",\"display_name\":\"GPT-6-Astra\",\"visibility\":\"list\"},\
                   {\"slug\":\"gpt-5.4\",\"display_name\":\"GPT-5.4\",\"visibility\":\"hide\"}\
                   ]}\n";
        assert_eq!(parse_model_catalog(out).unwrap(), vec!["gpt-6-astra"]);
    }

    #[test]
    fn a_catalog_with_no_visibility_is_whole() {
        let out = "{\"models\":[{\"slug\":\"a\"},{\"slug\":\"b\"}]}";
        assert_eq!(parse_model_catalog(out).unwrap(), vec!["a", "b"]);
    }

    #[test]
    fn a_stream_with_no_catalog_says_so() {
        let e = parse_model_catalog("mise … tools: codex@0.153.4\n").unwrap_err();
        assert!(e.to_string().contains("no JSON"), "{e}");
    }

    #[test]
    fn top_level_toml_model_is_read_and_table_keys_are_ignored() {
        let raw = r#"
# comment
model_provider = "local"
model = "strata-qwen4-35b-a3b"

[profiles.fast]
model = "should-not-override"
"#;
        assert_eq!(
            parse_toml_top_level_model(raw).as_deref(),
            Some("strata-qwen4-35b-a3b")
        );

        let under_table = "[profiles.fast]\nmodel = \"nested\"\n";
        assert_eq!(parse_toml_top_level_model(under_table), None);
    }

    #[test]
    fn catalog_default_model_is_extracted_when_marked() {
        let out = "{\"models\":[\
            {\"slug\":\"gpt-5\",\"visibility\":\"list\",\"is_default\":false},\
            {\"slug\":\"gpt-6\",\"visibility\":\"list\",\"is_default\":true,\
             \"default_reasoning_level\":\"medium\",\
             \"supported_reasoning_levels\":[{\"effort\":\"low\"},{\"effort\":\"medium\"},{\"effort\":\"high\"}]}\
        ]}";
        let info = parse_model_catalog_info(out).unwrap();
        assert_eq!(info.current.as_deref(), Some("gpt-6"));
        assert_eq!(info.models, vec!["gpt-5", "gpt-6"]);
        assert_eq!(info.current_effort.as_deref(), Some("medium"));
        assert_eq!(info.efforts, vec!["low", "medium", "high"]);
    }

    #[test]
    fn top_level_toml_reasoning_effort_is_read() {
        let raw = "model = \"x\"\nmodel_reasoning_effort = \"high\"\n[profiles.p]\nmodel_reasoning_effort = \"low\"\n";
        assert_eq!(
            parse_toml_top_level_key(raw, "model_reasoning_effort").as_deref(),
            Some("high")
        );
    }
}
