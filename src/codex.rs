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
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::sync::Mutex;

use crate::agent::{Agent, ModelCatalog};
use crate::event::AgentEvent;

const EVENT_BUFFER: usize = 256;

pub struct Config {
    pub cwd: PathBuf,
    /// Codex's own thread id, when resuming.
    pub thread_id: Option<String>,
    /// `-m`, or `None` to let Codex pick.
    pub model: Option<String>,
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
    brief: Option<String>,
    env: Vec<(String, String)>,
    events: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    /// The running turn's process, so `cancel` has something to kill.
    child: Arc<Mutex<Option<tokio::process::Child>>>,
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

    fn streams(&self) -> bool {
        true
    }

    fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    async fn prompt(&mut self, text: &str) -> Result<()> {
        if self.busy.swap(true, Ordering::SeqCst) {
            bail!("a turn is already running — cancel it first");
        }

        let resume = self.thread_id.lock().await.clone();

        let mut command = Command::new("codex");
        command
            .args(exec_args(
                resume.as_deref(),
                self.model.as_deref(),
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
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(e) => {
                self.busy.store(false, Ordering::SeqCst);
                return Err(e).context("spawning `codex` — is it on PATH?");
            }
        };

        let stdout = child.stdout.take().expect("stdout was piped");
        let stderr = child.stderr.take().expect("stderr was piped");
        *self.child.lock().await = Some(child);
        let cancelled = Arc::new(AtomicBool::new(false));
        self.cancelled = Some(cancelled.clone());

        tokio::spawn(read_events(
            stdout,
            self.events.clone(),
            self.busy.clone(),
            cancelled,
            self.thread_id.clone(),
            self.child.clone(),
            resume.is_none(),
        ));
        tokio::spawn(log_stderr(stderr));

        Ok(())
    }

    /// Nothing to tell: the model is a flag on the next turn's process, and
    /// there is no process between turns to reject a bad name. Codex will,
    /// when it runs.
    async fn set_model(&mut self, model: Option<&str>) -> Result<Option<String>> {
        self.model = model.map(String::from);
        Ok(None)
    }

    async fn cancel(&mut self) -> Result<()> {
        if let Some(flag) = self.cancelled.take() {
            flag.store(true, Ordering::SeqCst);
        }
        if let Some(mut child) = self.child.lock().await.take() {
            child.kill().await.ok();
        }
        self.busy.store(false, Ordering::SeqCst);
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.cancel().await
    }
}

async fn read_events(
    stdout: tokio::process::ChildStdout,
    tx: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    thread_id: Arc<Mutex<Option<String>>>,
    child: Arc<Mutex<Option<tokio::process::Child>>>,
    announce_ready: bool,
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
        let _ = tx
            .send(AgentEvent::TurnEnd {
                ok: false,
                detail: Some("codex exited without completing the turn".into()),
            })
            .await;
    }

    *child.lock().await = None;
    busy.store(false, Ordering::SeqCst);
}

/// Probe both Codex's active default model and its model catalog without
/// starting a turn. Reads `<cwd>/.codex/config.toml` / `$CODEX_HOME/config.toml`
/// / `~/.codex/config.toml` for the configured `model`, falling back to any
/// `is_default` entry in `codex debug models`.
pub async fn probe_models(cwd: &Path, requested: Option<&str>) -> Result<ModelCatalog> {
    let mut catalog = debug_models(cwd, Duration::from_secs(20)).await?;
    catalog.current = requested
        .map(String::from)
        .or_else(|| configured_model(cwd))
        .or(catalog.current);
    Ok(catalog)
}

/// Fast default-model lookup for `/new`: checks config.toml first (<1ms) and
/// only invokes `codex debug models` if no model is configured.
pub async fn probe_default_model(cwd: &Path, requested: Option<&str>) -> Option<String> {
    if let Some(req) = requested {
        return Some(req.to_string());
    }
    if let Some(model) = configured_model(cwd) {
        return Some(model);
    }
    debug_models(cwd, Duration::from_secs(5))
        .await
        .ok()
        .and_then(|c| c.current)
}

async fn debug_models(cwd: &Path, timeout: Duration) -> Result<ModelCatalog> {
    let mut command = Command::new("codex");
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

    parse_model_catalog_info(&String::from_utf8_lossy(&output.stdout))
}

/// Read top-level `model = "..."` from Codex's config.toml files.
pub fn configured_model(cwd: &Path) -> Option<String> {
    let codex_home = std::env::var_os("CODEX_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".codex")));
    configured_model_from_paths(cwd, codex_home.as_deref())
}

fn configured_model_from_paths(cwd: &Path, codex_home: Option<&Path>) -> Option<String> {
    let mut candidates = vec![cwd.join(".codex").join("config.toml")];
    if let Some(dir) = codex_home {
        candidates.push(dir.join("config.toml"));
    }
    for path in candidates {
        if let Ok(raw) = std::fs::read_to_string(&path) {
            if let Some(model) = parse_toml_top_level_model(&raw) {
                return Some(model);
            }
        }
    }
    None
}

/// Extract a top-level `model = "..."` (or `'...'`) from a TOML file, stopping
/// before the first `[table]` header.
pub fn parse_toml_top_level_model(raw: &str) -> Option<String> {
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
        if key.trim() != "model" {
            continue;
        }
        let val = val.trim();
        if let Some(rest) = val.strip_prefix('"') {
            let end = rest.find('"')?;
            let model = rest[..end].trim();
            if !model.is_empty() {
                return Some(model.to_string());
            }
        } else if let Some(rest) = val.strip_prefix('\'') {
            let end = rest.find('\'')?;
            let model = rest[..end].trim();
            if !model.is_empty() {
                return Some(model.to_string());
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
/// there, so the brief and the JSON stream stay after `resume`.
fn exec_args(
    resume: Option<&str>,
    model: Option<&str>,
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

/// Parse both the visible slugs and any `is_default: true` entry from
/// `codex debug models` JSON output.
pub fn parse_model_catalog_info(out: &str) -> Result<ModelCatalog> {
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

    let mut listed: Vec<String> = Vec::new();
    let mut all: Vec<String> = Vec::new();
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
        all.push(slug.clone());
        if model.get("visibility").and_then(Value::as_str) == Some("list") {
            listed.push(slug);
        }
    }
    Ok(ModelCatalog {
        current: default_model,
        models: if listed.is_empty() { all } else { listed },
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

async fn log_stderr(stderr: tokio::process::ChildStderr) {
    let mut lines = BufReader::new(stderr).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        tracing::info!(target: "omatether::codex", "{line}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approve_for_me_stays_in_front_of_resume() {
        let args = exec_args(Some("thread-1"), Some("gpt"), Some("be brief"), "hi");
        let at = |flag: &str| args.iter().position(|arg| arg == flag).unwrap();
        assert!(at("--approve-for-me") < at("exec"));
        assert!(at("-m") < at("exec"));
        assert!(at("exec") < at("resume"));
        assert_eq!(args[at("resume") + 1], "thread-1");
        assert!(at("resume") < at("-c"));
        assert!(at("-c") < at("--json"));
        assert_eq!(args.last().map(String::as_str), Some("hi"));
    }

    #[test]
    fn a_new_turn_has_no_resume() {
        let args = exec_args(None, None, None, "hi");
        assert!(!args.iter().any(|arg| arg == "resume"));
        assert!(args.starts_with(&["--approve-for-me".into(), "exec".into()]));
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
            {\"slug\":\"gpt-6\",\"visibility\":\"list\",\"is_default\":true}\
        ]}";
        let info = parse_model_catalog_info(out).unwrap();
        assert_eq!(info.current.as_deref(), Some("gpt-6"));
        assert_eq!(info.models, vec!["gpt-5", "gpt-6"]);
    }
}
