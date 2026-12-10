//! Pi adapter.
//!
//! `pi -p --mode json` is the same shape as Codex: one process per turn,
//! emitting JSONL on stdout and exiting. Pi assigns its own session id, reported
//! in the first frame (`{"type":"session","id":…}`), and a later turn continues
//! the conversation with `--session <id>` — which is why [`AgentEvent::Ready`]
//! carries a session id the core persists.
//!
//! Pi cannot gate tools in this mode. `-p` runs its tools as it decides on
//! them; there is no approval callback to route to a human.
//! [`Agent::gates_tools`] reports false so the core says so up front, the same
//! deal as the Codex tier.
//!
//! Event vocabulary confirmed against a live `pi -p --mode json` run and
//! against pi's own `docs/json.md` (pi 0.84.4): `session`,
//! `agent_start`/`agent_end`, `turn_start`/`turn_end`,
//! `message_start`/`message_update`/`message_end`,
//! `tool_execution_start`/`_update`/`_end`, `agent_settled`, with
//! `message_update` carrying `assistantMessageEvent` deltas (`thinking_delta`,
//! `text_delta`, …). Completed tool calls appear in `message_end`'s content
//! array as `toolCall` entries.
//!
//! **`turn_end` is not the end of the exchange — `agent_end` is.** Pi documents
//! two nested lifecycles, and a *turn* is one model round-trip: a prompt
//! answered with a tool call emits `turn_end` twice. Treating it as the end
//! closes the turn while the agent is still working, and since the core flushes
//! and resets the renderer there, one reply arrives as several chat messages
//! with the first marked finished.
//!
//! A failed turn is quiet: pi exits 0 and still emits `agent_end`, with the
//! only sign in the last message's `stopReason` (`"error"`) and the reason
//! beside it in `errorMessage`. Both are surfaced, or the chat renders an empty
//! answer and calls it success.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::sync::Mutex;

use crate::agent::{ActiveDefaults, Agent, ModelCatalog};
use crate::event::AgentEvent;

const EVENT_BUFFER: usize = 256;

/// Valid `--thinking` values accepted by Pi (`pi --help`). Pi only logs a
/// stderr warning on unknown levels rather than exiting non-zero, so we check
/// against this list up front.
pub const VALID_THINKING_LEVELS: &[&str] =
    &["off", "minimal", "low", "medium", "high", "xhigh", "max"];

pub fn validate_thinking_level(level: &str) -> Result<String> {
    let trimmed = level.trim();
    if let Some(&canonical) = VALID_THINKING_LEVELS
        .iter()
        .find(|candidate| candidate.eq_ignore_ascii_case(trimmed))
    {
        return Ok(canonical.to_string());
    }
    bail!(
        "pi does not accept effort '{trimmed}' — valid values: {}",
        VALID_THINKING_LEVELS.join(", ")
    )
}

pub struct Config {
    pub cwd: PathBuf,
    /// Pi's own session id, when resuming a conversation.
    pub session_id: Option<String>,
    /// `--model`, or `None` to let Pi pick. Pi's own vocabulary: a pattern, a
    /// `provider/id`, or either with a `:<thinking>` suffix.
    pub model: Option<String>,
    /// `--thinking`, or `None` to let Pi pick.
    pub effort: Option<String>,
    /// `--append-system-prompt`: see [`crate::agent::SpawnConfig::brief`].
    pub brief: Option<String>,
    /// Set on the agent's process: `OMATETHER_THREAD` and `OMATETHER_CTL`,
    /// so `omatether task …` run by the agent knows which thread it is for.
    pub env: Vec<(String, String)>,
}

pub struct PiSession {
    cwd: PathBuf,
    /// Assigned by Pi in the first `session` frame; used to resume every turn
    /// after.
    session_id: Arc<Mutex<Option<String>>>,
    /// Passed to every turn's process; see the Codex adapter's note on why it
    /// is a plain field.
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

impl PiSession {
    pub fn new(config: Config) -> (Self, mpsc::Receiver<AgentEvent>) {
        let (tx, rx) = mpsc::channel(EVENT_BUFFER);
        (
            Self {
                cwd: config.cwd,
                session_id: Arc::new(Mutex::new(config.session_id)),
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
impl Agent for PiSession {
    fn name(&self) -> &'static str {
        "pi"
    }

    /// `-p` runs tools as Pi decides on them; there is no approval callback to
    /// route to a human.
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

        let resume = self.session_id.lock().await.clone();

        let mut command = crate::platform::tokio_command("pi");
        command.arg("-p").arg("--mode").arg("json");
        // `--session <id>` continues the conversation; omitting it starts one.
        if let Some(id) = &resume {
            command.arg("--session").arg(id);
        }
        if let Some(model) = &self.model {
            command.arg("--model").arg(model);
        }
        if let Some(effort) = &self.effort {
            command.arg("--thinking").arg(effort);
        }
        // Every turn is its own process, so every turn is told.
        if let Some(brief) = &self.brief {
            command.arg("--append-system-prompt").arg(brief);
        }
        command
            // The prompt goes after `--` so a leading `-` in the text is not
            // read as a pi flag. One caveat, pi's own: `@file` tokens in a
            // message are expanded as file references, and `--` does not
            // disable that — a chat message that starts with `@` attaches the
            // file. Accepted for now; a phone prompt starting with `@` is rare
            // and the attachment is visible in the transcript.
            .arg("--")
            .arg(text)
            .current_dir(&self.cwd)
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        // Leave the busy flag honest if the spawn fails — same lesson as the
        // Codex adapter: nothing else clears it when there is no reader task.
        let (mut child, job) = match crate::platform::spawn_tree(&mut command) {
            Ok(spawned) => spawned,
            Err(e) => {
                self.busy.store(false, Ordering::SeqCst);
                return Err(e).context("spawning `pi` — is it on PATH?");
            }
        };

        let stdout = child.stdout.take().expect("stdout was piped");
        let stderr = child.stderr.take().expect("stderr was piped");
        *self.child.lock().await = Some((child, job));
        let cancelled = Arc::new(AtomicBool::new(false));
        self.cancelled = Some(cancelled.clone());

        tokio::spawn(read_events(
            stdout,
            self.events.clone(),
            self.busy.clone(),
            cancelled,
            self.session_id.clone(),
            self.child.clone(),
            resume.is_none(),
        ));
        tokio::spawn(log_stderr(stderr));

        Ok(())
    }

    /// Recorded for the next turn's process; nothing is running to ask.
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
                let canonical = validate_thinking_level(level)?;
                self.effort = Some(canonical.clone());
                Ok(Some(canonical))
            }
        }
    }

    fn current_effort(&self) -> Option<String> {
        self.effort.clone().or_else(configured_effort)
    }

    fn efforts(&self) -> Vec<String> {
        VALID_THINKING_LEVELS.iter().map(|s| (*s).into()).collect()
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

async fn read_events(
    stdout: tokio::process::ChildStdout,
    tx: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    session_id: Arc<Mutex<Option<String>>>,
    child: Arc<Mutex<Option<(tokio::process::Child, crate::platform::ProcessJob)>>>,
    announce_ready: bool,
) {
    let mut lines = BufReader::new(stdout).lines();
    let mut ended = false;
    let mut reported_model: Option<String> = None;

    while let Ok(Some(line)) = lines.next_line().await {
        if cancelled.load(Ordering::SeqCst) {
            return;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // The mise shim that resolves `pi` on this machine prints its
        // activation line ("mise … tools: pi@…") to *stdout* before exec, and
        // any wrapper noise would break serde the same way. Only braces can
        // open a JSON frame; everything else is logged, never surfaced.
        if !trimmed.starts_with('{') {
            tracing::info!(target: "omatether::pi", "non-json line: {trimmed}");
            continue;
        }

        let frame: Value = match serde_json::from_str(trimmed) {
            Ok(value) => value,
            Err(e) => {
                let _ = tx
                    .send(AgentEvent::Error {
                        message: format!("unparseable pi frame: {e}: {trimmed}"),
                    })
                    .await;
                continue;
            }
        };

        // Capture the session id before normalizing, so the core can persist it
        // and resume this conversation after a restart.
        if frame.get("type").and_then(Value::as_str) == Some("session") {
            if let Some(id) = frame.get("id").and_then(Value::as_str) {
                *session_id.lock().await = Some(id.to_string());
            }
        }

        // Pi's `session` frame carries no model, while its assistant
        // `message_start` / `message_end` frames carry `provider` and `model`.
        // Report it once per turn (or if it changes) so `/model` and `/status`
        // know what actually ran.
        if let Some(model) = assistant_message_model(&frame) {
            if reported_model.as_deref() != Some(model.as_str()) {
                if let Some(id) = session_id.lock().await.clone() {
                    reported_model = Some(model.clone());
                    if tx
                        .send(AgentEvent::Ready {
                            session_id: id,
                            model: Some(model),
                            cwd: None,
                            tools: Vec::new(),
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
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

    // The process exits at the end of every turn, so a missing turn_end means
    // it died rather than finished — say so instead of leaving the chat
    // waiting forever.
    if !ended {
        let _ = tx
            .send(AgentEvent::TurnEnd {
                ok: false,
                detail: Some("pi exited without finishing the turn".into()),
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

/// Turn one Pi frame into zero or more normalized events.
pub fn normalize(frame: &Value, announce_ready: bool) -> Vec<AgentEvent> {
    let kind = frame
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();

    match kind {
        "session" => {
            if !announce_ready {
                return Vec::new();
            }
            vec![AgentEvent::Ready {
                session_id: frame
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                model: None,
                cwd: frame.get("cwd").and_then(Value::as_str).map(String::from),
                tools: Vec::new(),
            }]
        }

        // Framing that carries nothing a chat channel renders. `message_start`
        // echoes what `message_update` streams and `message_end` completes, and
        // `tool_execution_*` re-reports a tool call already announced by the
        // `message_end` that precedes it.
        "agent_start"
        | "turn_start"
        | "message_start"
        | "agent_settled"
        | "tool_execution_start"
        | "tool_execution_update"
        | "tool_execution_end" => Vec::new(),

        // NOT the end of the exchange. In Pi's vocabulary a *turn* is one model
        // round-trip, so a prompt answered with a tool call emits `turn_end`
        // twice: once when the model stops to call the tool, and again when it
        // has read the result and replied. Closing the turn here flushes and
        // resets the renderer mid-answer, which splits one reply across several
        // chat messages and calls the first of them finished. `agent_end` is
        // the boundary that means what this needs.
        "turn_end" => Vec::new(),

        // The end of the exchange. `willRetry` means Pi is going around again,
        // so the turn is not over yet.
        "agent_end" => {
            if frame.get("willRetry").and_then(Value::as_bool) == Some(true) {
                return Vec::new();
            }
            // A turn that failed still exits 0 and still ends cleanly; the only
            // sign is the last message's `stopReason`, with the reason beside
            // it. Reported rather than dropped, or the chat shows an empty
            // answer and calls it success.
            let failure = frame
                .get("messages")
                .and_then(Value::as_array)
                .and_then(|messages| messages.last())
                .filter(|last| last.get("stopReason").and_then(Value::as_str) == Some("error"))
                .map(|last| {
                    last.get("errorMessage")
                        .and_then(Value::as_str)
                        .unwrap_or("pi reported an error with no message")
                        .to_string()
                });
            vec![AgentEvent::TurnEnd {
                ok: failure.is_none(),
                detail: failure,
            }]
        }

        // Incremental message content. Text streams as deltas; thinking deltas
        // are dropped deliberately — the same call the Codex adapter makes,
        // where a chat channel wants to see the agent working, not its
        // reasoning verbatim.
        "message_update" => match frame
            .get("assistantMessageEvent")
            .and_then(|e| e.get("type"))
            .and_then(Value::as_str)
        {
            Some("text_delta") => vec![AgentEvent::TextDelta {
                text: frame
                    .get("assistantMessageEvent")
                    .and_then(|e| e.get("delta"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
            }],
            _ => Vec::new(),
        },

        // The completed assistant message. Its text was already streamed as
        // deltas; what only exists here is the tool call list.
        "message_end" => frame
            .get("message")
            .and_then(|m| m.get("content"))
            .and_then(Value::as_array)
            .map(|content| {
                content
                    .iter()
                    .filter(|part| part.get("type").and_then(Value::as_str) == Some("toolCall"))
                    .map(|part| AgentEvent::ToolCall {
                        id: part
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        name: normalize_tool_name(
                            part.get("name").and_then(Value::as_str).unwrap_or_default(),
                        ),
                        input: tool_input(part),
                    })
                    .collect()
            })
            .unwrap_or_default(),

        _ => vec![AgentEvent::Unknown { raw: frame.clone() }],
    }
}

/// Map Pi's lowercase tool names onto the shared vocabulary Claude uses, so
/// the renderer and the gate list do not need per-agent knowledge. Unknown
/// names pass through as-is.
fn normalize_tool_name(name: &str) -> String {
    match name {
        "bash" => "Bash".to_string(),
        "read" => "Read".to_string(),
        "edit" => "Edit".to_string(),
        "write" => "Write".to_string(),
        other => other.to_string(),
    }
}

/// Extract `provider/model` (or `model`) from an assistant `message_start` or
/// `message_end` frame, when present.
pub fn assistant_message_model(frame: &Value) -> Option<String> {
    let kind = frame.get("type").and_then(Value::as_str)?;
    if !matches!(kind, "message_start" | "message_end") {
        return None;
    }
    let msg = frame.get("message")?;
    if msg.get("role").and_then(Value::as_str) != Some("assistant") {
        return None;
    }
    let id = msg
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let provider = msg
        .get("provider")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    Some(match provider {
        Some(p) if !id.contains('/') => format!("{p}/{id}"),
        _ => id.to_string(),
    })
}

/// Ask `pi --mode rpc --no-session` for both the active model/thinking level
/// (`get_state`) and available models (`get_available_models`) in one fast
/// local process, with no LLM call and no session file created. Falls back to
/// `pi --list-models` if RPC does not return a list.
pub async fn probe_models(
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> Result<ModelCatalog> {
    let rpc = run_rpc_probe(
        cwd,
        requested_model,
        requested_effort,
        "{\"type\":\"get_state\"}\n{\"type\":\"get_available_models\"}\n",
        Duration::from_secs(20),
    )
    .await;

    if let Ok(mut catalog) = rpc {
        if catalog.current.is_none() {
            catalog.current = requested_model.map(String::from);
        }
        if catalog.current_effort.is_none() {
            catalog.current_effort = requested_effort
                .map(String::from)
                .or_else(configured_effort);
        }
        if !catalog.models.is_empty() {
            return Ok(catalog);
        }
        let models = list_models(cwd).await?;
        catalog.models = models;
        return Ok(catalog);
    }

    let models = list_models(cwd).await?;
    Ok(ModelCatalog {
        current: requested_model.map(String::from),
        models,
        current_effort: requested_effort
            .map(String::from)
            .or_else(configured_effort),
        efforts: VALID_THINKING_LEVELS.iter().map(|s| (*s).into()).collect(),
    })
}

/// Fast active-model and effort lookup for `/new` and `/status` via
/// `pi --mode rpc --no-session` (`get_state` only, no LLM call, no session
/// saved).
pub async fn probe_defaults(
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> ActiveDefaults {
    if let Ok(catalog) = run_rpc_probe(
        cwd,
        requested_model,
        requested_effort,
        "{\"type\":\"get_state\"}\n",
        Duration::from_secs(5),
    )
    .await
    {
        return ActiveDefaults {
            model: catalog
                .current
                .or_else(|| requested_model.map(String::from)),
            effort: catalog
                .current_effort
                .or_else(|| requested_effort.map(String::from))
                .or_else(configured_effort),
        };
    }
    ActiveDefaults {
        model: requested_model.map(String::from),
        effort: requested_effort
            .map(String::from)
            .or_else(configured_effort),
    }
}

/// Fallback reading `defaultThinkingLevel` from Pi's `settings.json`.
pub fn configured_effort() -> Option<String> {
    let dir = std::env::var_os("PI_CODING_AGENT_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| crate::platform::home_dir().map(|h| h.join(".pi").join("agent")))?;
    let raw = std::fs::read_to_string(dir.join("settings.json")).ok()?;
    let parsed: Value = serde_json::from_str(&raw).ok()?;
    parsed
        .get("defaultThinkingLevel")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

async fn run_rpc_probe(
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
    requests: &str,
    timeout: Duration,
) -> Result<ModelCatalog> {
    let mut command = crate::platform::tokio_command("pi");
    command
        .args(["--mode", "rpc", "--no-session"])
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(model) = requested_model {
        command.args(["--model", model]);
    }
    if let Some(effort) = requested_effort {
        command.args(["--thinking", effort]);
    }

    let mut child = command
        .spawn()
        .context("spawning `pi --mode rpc --no-session`")?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(requests.as_bytes()).await.ok();
        stdin.shutdown().await.ok();
    }

    let output = match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(output) => output.context("running `pi --mode rpc --no-session`")?,
        Err(_) => bail!(
            "`pi --mode rpc --no-session` did not answer within {}s",
            timeout.as_secs()
        ),
    };
    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr);
        bail!(
            "`pi --mode rpc --no-session` exited {}: {err}",
            output.status
        );
    }

    Ok(parse_rpc_probe(&String::from_utf8_lossy(&output.stdout)))
}

/// Parse `get_state` and `get_available_models` response frames from
/// `pi --mode rpc --no-session` stdout (ignoring non-JSON shim lines).
pub fn parse_rpc_probe(out: &str) -> ModelCatalog {
    let format_entry = |obj: &Value| -> Option<String> {
        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        let provider = obj
            .get("provider")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        Some(match provider {
            Some(p) if !id.contains('/') => format!("{p}/{id}"),
            _ => id.to_string(),
        })
    };

    let mut current = None;
    let mut models = Vec::new();
    let mut current_effort = None;
    let mut reasoning_supported = true;
    for raw in out.lines() {
        let line = raw.trim();
        if !line.starts_with('{') {
            continue;
        }
        let Ok(frame) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if frame.get("type").and_then(Value::as_str) != Some("response")
            || frame.get("success").and_then(Value::as_bool) != Some(true)
        {
            continue;
        }
        match frame.get("command").and_then(Value::as_str) {
            Some("get_state") => {
                if let Some(model) = frame.pointer("/data/model").and_then(format_entry) {
                    current = Some(model);
                }
                if let Some(level) = frame
                    .pointer("/data/thinkingLevel")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    current_effort = Some(level.to_string());
                }
                if let Some(supports) = frame
                    .pointer("/data/model/reasoning")
                    .and_then(Value::as_bool)
                {
                    reasoning_supported = supports;
                }
            }
            Some("get_available_models") => {
                if let Some(list) = frame.pointer("/data/models").and_then(Value::as_array) {
                    models = list.iter().filter_map(format_entry).collect();
                }
            }
            _ => {}
        }
    }
    let efforts = if reasoning_supported {
        VALID_THINKING_LEVELS.iter().map(|s| (*s).into()).collect()
    } else {
        Vec::new()
    };
    ModelCatalog {
        current,
        models,
        current_effort,
        efforts,
    }
}

/// The models `pi --list-models` says it will take, from the CLI itself
/// rather than a copy kept here — the very command pi's own "Model … not
/// found" error points at. Local, no API call, works before the first turn.
/// The mise shim that resolves `pi` prints its activation line to stdout
/// first, and a transient mise network warning can be a long line, so the
/// table is the only place exactly six fields meet the header's shape.
pub async fn list_models(cwd: &Path) -> Result<Vec<String>> {
    let mut command = crate::platform::tokio_command("pi");
    command
        .arg("--list-models")
        .current_dir(cwd)
        .kill_on_drop(true);

    let output = match tokio::time::timeout(Duration::from_secs(20), command.output()).await {
        Ok(output) => output.context("running `pi --list-models`")?,
        Err(_) => bail!("`pi --list-models` did not answer within 20s"),
    };
    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr);
        bail!("`pi --list-models` exited {}: {err}", output.status);
    }

    let list = parse_model_list(&String::from_utf8_lossy(&output.stdout));
    if list.is_empty() {
        bail!("`pi --list-models` named no models");
    }
    Ok(list)
}

/// The table is `provider  model  context  max-out  thinking  images`, and
/// the name `--model` takes is `provider/id`, so the two columns are joined.
/// Everything that is not a model row — the header, the mise activation line,
/// a mise warning — is skipped rather than guessed at.
pub fn parse_model_list(out: &str) -> Vec<String> {
    out.lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            (fields.len() == 6
                && !fields[0].starts_with("provider")
                && !fields[0].starts_with("mise"))
            .then(|| format!("{}/{}", fields[0], fields[1]))
        })
        .collect()
}

/// Pi's tool call arguments arrive as a flat object (`{"command": "ls"}` for
/// bash); pass them through unchanged.
fn tool_input(part: &Value) -> Value {
    part.get("arguments").cloned().unwrap_or(Value::Null)
}

async fn log_stderr(stderr: tokio::process::ChildStderr) {
    let mut lines = BufReader::new(stderr).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        tracing::info!(target: "omatether::pi", "{line}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Frames below are verbatim from a real `pi -p --mode json` run
    // (pi 0.84.4, provider kimi-coding).

    #[test]
    fn session_frame_carries_the_resumable_id() {
        let frame = json!({
            "type": "session",
            "version": 3,
            "id": "01a074d0-4a3a-7dc5-958a-f6c240d26081",
            "timestamp": "2026-09-06T03:43:22.682Z",
            "cwd": "/tmp/pi-probe"
        });
        match normalize(&frame, true).as_slice() {
            [AgentEvent::Ready {
                session_id, cwd, ..
            }] => {
                assert_eq!(session_id, "01a074d0-4a3a-7dc5-958a-f6c240d26081");
                assert_eq!(cwd.as_deref(), Some("/tmp/pi-probe"));
            }
            other => panic!("expected Ready, got {other:?}"),
        }
        // On a resumed turn the id is not news.
        assert!(normalize(&frame, false).is_empty());
    }

    #[test]
    fn text_delta_streams() {
        let frame = json!({
            "type": "message_update",
            "assistantMessageEvent": { "type": "text_delta", "contentIndex": 1, "delta": "p" }
        });
        match normalize(&frame, false).as_slice() {
            [AgentEvent::TextDelta { text }] => assert_eq!(text, "p"),
            other => panic!("expected TextDelta, got {other:?}"),
        }
    }

    #[test]
    fn thinking_deltas_are_dropped() {
        let frame = json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "thinking_delta",
                "contentIndex": 0,
                "delta": "The user wants"
            }
        });
        assert!(normalize(&frame, false).is_empty());
    }

    #[test]
    fn completed_tool_calls_map_onto_the_shared_vocabulary() {
        let frame = json!({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [
                    { "type": "toolCall",
                      "id": "tool_Vdbl8KqhUYdA0z4Sq2WXXD1t",
                      "name": "bash",
                      "arguments": { "command": "ls /tmp/pi-probe" } }
                ]
            }
        });
        match normalize(&frame, false).as_slice() {
            [AgentEvent::ToolCall { name, input, .. }] => {
                assert_eq!(name, "Bash");
                assert_eq!(input["command"], "ls /tmp/pi-probe");
            }
            other => panic!("expected ToolCall, got {other:?}"),
        }
    }

    #[test]
    fn text_in_message_end_is_not_duplicated() {
        // The text was already streamed as deltas; only tool calls are news
        // in message_end.
        let frame = json!({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [
                    { "type": "text", "text": "Just one item." }
                ]
            }
        });
        assert!(normalize(&frame, false).is_empty());
    }

    #[test]
    fn agent_end_closes_the_turn() {
        let frame = json!({
            "type": "agent_end",
            "willRetry": false,
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "hi" }] },
                { "role": "assistant", "content": [{ "type": "text", "text": "hello" }],
                  "stopReason": "stop" }
            ]
        });
        match normalize(&frame, false).as_slice() {
            [AgentEvent::TurnEnd { ok, detail }] => {
                assert!(ok);
                assert!(detail.is_none());
            }
            other => panic!("expected TurnEnd, got {other:?}"),
        }
    }

    #[test]
    fn turn_end_does_not_close_the_turn() {
        // The bug this guards: a prompt answered with a tool call emits
        // `turn_end` once when the model stops to call the tool and again when
        // it has replied. Closing the turn on the first one resets the renderer
        // mid-answer and splits one reply across several chat messages.
        let frame = json!({
            "type": "turn_end",
            "message": {
                "role": "assistant",
                "content": [{ "type": "toolCall", "id": "t1", "name": "bash",
                              "arguments": { "command": "ls" } }],
                "stopReason": "toolUse"
            },
            "toolResults": [{ "role": "toolResult", "toolCallId": "t1" }]
        });
        assert!(normalize(&frame, false).is_empty());
    }

    #[test]
    fn a_failed_turn_reports_its_reason_rather_than_looking_empty() {
        // Verbatim from `pi -p --mode json` against a bad API key: pi exits 0,
        // ends cleanly, and the only sign of failure is on the last message.
        let frame = json!({
            "type": "agent_end",
            "willRetry": false,
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "hi" }] },
                { "role": "assistant", "content": [], "stopReason": "error",
                  "errorMessage": "401 {\"type\":\"error\",\"error\":{\"type\":\"authentication_error\",\"message\":\"API key is invalid.\"}}" }
            ]
        });
        match normalize(&frame, false).as_slice() {
            [AgentEvent::TurnEnd { ok, detail }] => {
                assert!(!ok);
                assert!(detail.as_deref().unwrap().contains("API key is invalid."));
            }
            other => panic!("expected a failed TurnEnd, got {other:?}"),
        }
    }

    #[test]
    fn a_retrying_agent_has_not_finished() {
        let frame = json!({ "type": "agent_end", "willRetry": true, "messages": [] });
        assert!(normalize(&frame, false).is_empty());
    }

    #[test]
    fn turn_framing_is_not_rendered() {
        for frame in [
            json!({ "type": "agent_start" }),
            json!({ "type": "turn_start" }),
            json!({ "type": "message_start" }),
            json!({ "type": "agent_settled" }),
            // Re-reports a tool call the preceding `message_end` already named.
            json!({ "type": "tool_execution_start", "toolCallId": "t1", "toolName": "bash" }),
            json!({ "type": "tool_execution_update", "toolCallId": "t1", "toolName": "bash" }),
            json!({ "type": "tool_execution_end", "toolCallId": "t1", "toolName": "bash",
                    "isError": false }),
        ] {
            assert!(normalize(&frame, false).is_empty(), "{frame}");
        }
    }

    #[test]
    fn unmodelled_frames_survive_as_unknown() {
        let frame = json!({ "type": "something.new", "payload": 1 });
        assert!(matches!(
            normalize(&frame, false).as_slice(),
            [AgentEvent::Unknown { .. }]
        ));
    }

    // Shaped on a real `pi --list-models` against 0.85.1, including the mise
    // activation line the shim prints to stdout before the table.

    #[test]
    fn the_listing_reads_provider_and_model() {
        let out = "mise ~/.config/mise/config.toml tools: pi@0.85.1\n\
                   provider     model                      context  max-out  thinking  images\n\
                   kimi-coding  k3                         1.0M     131.1K   yes       yes   \n\
                   llama.cpp    qwen-3.8-27b               128K     128K     no        no    \n";
        assert_eq!(
            parse_model_list(out),
            vec!["kimi-coding/k3", "llama.cpp/qwen-3.8-27b"]
        );
    }

    #[test]
    fn a_stream_with_no_rows_is_empty() {
        let out = "mise ~/.config/mise/config.toml tools: pi@0.85.1\n\
                   provider     model\n";
        assert!(parse_model_list(out).is_empty());
    }

    #[test]
    fn rpc_probe_reads_current_and_available_models() {
        let out = "mise ~/.config/mise/config.toml tools: pi@1.8.0\n\
            {\"type\":\"response\",\"command\":\"get_state\",\"success\":true,\"data\":{\"model\":{\"id\":\"strata-qwen4-35b-a3b\",\"provider\":\"llama-swap\",\"reasoning\":true},\"thinkingLevel\":\"high\"}}\n\
            {\"type\":\"response\",\"command\":\"get_available_models\",\"success\":true,\"data\":{\"models\":[{\"id\":\"gemma-4-26b\",\"provider\":\"llama-swap\"},{\"id\":\"strata-qwen4-35b-a3b\",\"provider\":\"llama-swap\"}]}}\n";
        let catalog = parse_rpc_probe(out);
        assert_eq!(
            catalog.current.as_deref(),
            Some("llama-swap/strata-qwen4-35b-a3b")
        );
        assert_eq!(
            catalog.models,
            vec!["llama-swap/gemma-4-26b", "llama-swap/strata-qwen4-35b-a3b"]
        );
        assert_eq!(catalog.current_effort.as_deref(), Some("high"));
        assert!(catalog.efforts.contains(&"max".to_string()));
    }

    #[test]
    fn thinking_level_validation_rejects_unknown_values() {
        assert_eq!(validate_thinking_level("HIGH").unwrap(), "high");
        assert!(validate_thinking_level("bogus").is_err());
    }

    #[test]
    fn assistant_message_reports_active_model() {
        let assistant = json!({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "provider": "llama-swap",
                "model": "strata-qwen4-35b-a3b",
                "content": []
            }
        });
        assert_eq!(
            assistant_message_model(&assistant).as_deref(),
            Some("llama-swap/strata-qwen4-35b-a3b")
        );

        let user = json!({
            "type": "message_end",
            "message": { "role": "user", "model": "ignored", "content": [] }
        });
        assert_eq!(assistant_message_model(&user), None);
    }
}
