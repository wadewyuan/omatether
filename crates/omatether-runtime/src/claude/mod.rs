//! Claude Code adapter.
//!
//! Runs `claude` in bidirectional `stream-json` mode: one long-lived process
//! per session, prompts written to its stdin as they arrive, events read off
//! its stdout. Permission questions arrive on the same pipe as
//! `control_request` frames, which is why this needs no MCP server and no
//! `--permission-prompt-tool`.

pub mod wire;

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::agent::{Agent, Prompt};
use crate::claude::wire::PermissionKind;
use crate::event::{AgentEvent, Decision};

/// Permission questions awaiting an answer, and which dialect each was asked
/// in. Shared with the reader task, which is where the questions arrive.
type PendingMap = Arc<std::sync::Mutex<HashMap<String, PermissionKind>>>;

/// Control requests we sent and are waiting on, by request id.
///
/// Shared with the reader task for the same reason as [`PendingMap`]: the
/// answers arrive on stdout, and the caller that asked is somewhere else.
type RepliesMap =
    Arc<std::sync::Mutex<HashMap<String, tokio::sync::oneshot::Sender<Result<(), String>>>>>;

/// Waiter for a local 0-turn slash command (currently `/effort`) whose
/// synthetic frames must be swallowed rather than emitted to the chat.
type InternalTurnSlot =
    Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<Result<String, String>>>>>;

/// How many events may queue before the reader task applies backpressure to
/// the agent's stdout. Generous: a tool-heavy turn is bursty.
const EVENT_BUFFER: usize = 256;

/// Session-identity variables Claude Code exports to its own children.
///
/// If omatether is itself launched from inside a Claude Code session, the
/// agent we spawn inherits these, decides it is a nested session, and resolves
/// its permission mode from the parent instead of from our `--permission-mode`
/// flag — silently, reporting `default` in the init frame. Scrubbing them also
/// makes a service's agent environment deterministic rather than a function of
/// whatever happened to start it.
///
/// Deliberately a fixed list, not a `CLAUDE*` prefix sweep: variables like
/// `CLAUDE_CODE_USE_BEDROCK` are legitimate operator configuration.
pub(crate) const INHERITED_SESSION_VARS: &[&str] = &[
    "CLAUDECODE",
    "CLAUDE_CODE_ENTRYPOINT",
    "CLAUDE_CODE_EXECPATH",
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_CHILD_SESSION",
    "CLAUDE_CODE_BRIDGE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CLAUDE_CODE_MESSAGING_TOKEN",
    "CLAUDE_PID",
    "CLAUDE_EFFORT",
];

/// Our handle for the PreToolUse hook registered during the handshake.
const PRE_TOOL_USE_CALLBACK: &str = "omatether-pretooluse";

/// Request id for the handshake.
///
/// Fixed rather than taken from the counter because the reader task has to be
/// watching for the answer before the question is written.
const INIT_REQUEST_ID: &str = "omatether-init";

/// How long to wait for the agent to confirm the gate is installed.
///
/// Measured against the installed CLI: the answer arrives in about 900ms,
/// almost all of it node starting up. This is fifteen times that, so a loaded
/// machine is not mistaken for a missing gate.
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// How long to wait for the answer to a control request sent mid-session.
///
/// Shorter than the handshake's: the process is up and answering by now, and
/// someone is waiting on a chat message rather than on a service starting.
const CONTROL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The reader task's half of the handshake: it watches for the answer to
/// [`INIT_REQUEST_ID`] and reports it back to `spawn`, along with anything in
/// the answer worth keeping.
struct Handshake {
    reply: tokio::sync::oneshot::Sender<Result<Vec<ModelChoice>, String>>,
}

/// One entry from the model list the CLI volunteers in its handshake reply.
///
/// Kept because it is the only catalog anywhere in reach: `claude` has no
/// "list models" command, so a hard-coded list here would be a copy that rots
/// against a CLI that already knows the answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelChoice {
    /// What to pass back — an alias like `opus`, or a full id.
    pub value: String,
    /// What that turns into, when the CLI says. This is what actually runs,
    /// and so what `/status` should print.
    pub resolved: Option<String>,
    /// Whether this model explicitly supports effort levels (`None` when the
    /// CLI omitted the field).
    pub supports_effort: Option<bool>,
    /// Effort levels accepted by this model, when reported in the handshake.
    pub supported_effort_levels: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct Config {
    /// Working directory for the session. This is the "which repo" answer,
    /// and it is explicit state — never inferred.
    pub cwd: PathBuf,
    /// `Some` to pick up a conversation from an earlier turn or an earlier
    /// process (e.g. after a service restart); `None` to start a fresh one.
    ///
    /// These are not interchangeable flags on the CLI: `--session-id` names a
    /// *new* conversation and errors with "already in use" if that id already
    /// has a transcript, while resuming an existing one needs `--resume`.
    /// Conflating them is what broke every returning thread the first time
    /// this adapter tried to resume one.
    pub session_id: Option<Uuid>,
    /// Which model to start on, or `None` for the CLI's own choice.
    ///
    /// Unvalidated by the CLI at this end: `--model no-such-thing` starts
    /// anyway, reports the name back verbatim in its init frame, and only
    /// falls over when a turn is asked of it. Verified against 2.1.235. So
    /// this is where a *remembered* model goes, and [`Agent::set_model`] —
    /// which the CLI does check — is where a newly typed one goes.
    pub model: Option<String>,
    /// Which effort level to start on (`--effort`), or `None` for the CLI's default.
    pub effort: Option<String>,
    /// `--append-system-prompt`: see [`crate::agent::SpawnConfig::brief`].
    pub brief: Option<String>,
    /// `manual` makes the agent ask before every tool, which is what exercises
    /// the permission round-trip. `auto` approves most things itself.
    pub permission_mode: String,
    /// Print every raw frame to stderr as it arrives.
    pub raw: bool,
    /// Set on the agent's process: `OMATETHER_THREAD` and `OMATETHER_CTL`,
    /// so `omatether task …` run by the agent knows which thread it is for.
    pub env: Vec<(String, String)>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            cwd: PathBuf::from("."),
            session_id: None,
            model: None,
            effort: None,
            brief: None,
            permission_mode: "manual".to_string(),
            raw: false,
            env: Vec::new(),
        }
    }
}

pub struct ClaudeSession {
    child: Child,
    _job: crate::platform::ProcessJob,
    stdin: ChildStdin,
    session_id: String,
    /// Shared with the reader task, which clears it when a turn ends.
    busy: Arc<AtomicBool>,
    /// Shared with the reader task, which clears it when stdout closes.
    alive: Arc<AtomicBool>,
    /// Interrupted turns whose trailing `result` frame has not arrived yet,
    /// so a `cancel()` followed immediately by a new `prompt()` does not let
    /// the cancelled turn's `TurnEnd` cut off the new turn.
    silenced_ends: Arc<AtomicUsize>,
    pending: PendingMap,
    replies: RepliesMap,
    internal_turn: InternalTurnSlot,
    /// What the CLI said it would accept, captured from the handshake reply.
    models: Vec<ModelChoice>,
    /// What this session is running, resolved from the handshake or `set_model`.
    current_model: Option<String>,
    /// Active effort level, from startup config/flag or live `/effort` switch.
    current_effort: Option<String>,
    next_request: u64,
}

impl ClaudeSession {
    /// Spawn the agent and start pumping its output.
    ///
    /// The receiver is the only way events leave this session; dropping it
    /// stops the reader task at its next send.
    pub async fn spawn(config: Config) -> Result<(Self, mpsc::Receiver<AgentEvent>)> {
        // `--session-id` claims a new id; `--resume` picks up an existing one.
        // Passing a previously-used id to `--session-id` is rejected with
        // "already in use", so which flag to use depends on whether this is a
        // conversation's first turn or a later one.
        let session_id = config.session_id.unwrap_or_else(Uuid::new_v4);

        let mut command = crate::platform::tokio_command("claude");
        command
            .arg("--print")
            .arg("--verbose")
            .args(["--output-format", "stream-json"])
            .args(["--input-format", "stream-json"])
            .arg("--include-partial-messages");
        if config.session_id.is_some() {
            command.args(["--resume", &session_id.to_string()]);
        } else {
            command.args(["--session-id", &session_id.to_string()]);
        }
        if let Some(model) = &config.model {
            command.args(["--model", model]);
        }
        if let Some(effort) = &config.effort {
            command.args(["--effort", effort]);
        }
        // On every spawn, resumed or not: a system prompt is not part of the
        // transcript, so a resumed session does not carry it forward.
        if let Some(brief) = &config.brief {
            command.args(["--append-system-prompt", brief]);
        }
        command
            .args(["--permission-mode", &config.permission_mode])
            .current_dir(&config.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Answers "what happens to a running turn when the service
            // restarts": the child dies with us, and --session-id resumes the
            // conversation on the way back up.
            .kill_on_drop(true);

        for var in INHERITED_SESSION_VARS {
            command.env_remove(var);
        }
        command.envs(config.env.iter().map(|(k, v)| (k, v)));

        let (mut child, job) = crate::platform::spawn_tree(&mut command)
            .context("failed to spawn `claude` — is it on PATH?")?;

        let stdin = child.stdin.take().expect("stdin was piped");
        let stdout = child.stdout.take().expect("stdout was piped");
        let stderr = child.stderr.take().expect("stderr was piped");

        let (tx, rx) = mpsc::channel(EVENT_BUFFER);
        let busy = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(true));
        let silenced_ends = Arc::new(AtomicUsize::new(0));
        let pending: PendingMap = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let replies: RepliesMap = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let internal_turn: InternalTurnSlot = Arc::new(std::sync::Mutex::new(None));

        // Started before the handshake is written, so the answer cannot arrive
        // before there is anything listening for it.
        let (handshake_tx, handshake_rx) = tokio::sync::oneshot::channel();

        tokio::spawn(read_events(
            stdout,
            ReaderState {
                tx: tx.clone(),
                busy: busy.clone(),
                alive: alive.clone(),
                silenced_ends: silenced_ends.clone(),
                pending: pending.clone(),
                replies: replies.clone(),
                internal_turn: internal_turn.clone(),
                raw: config.raw,
            },
            Some(Handshake {
                reply: handshake_tx,
            }),
        ));
        tokio::spawn(log_stderr(stderr));

        let default_effort = config
            .effort
            .clone()
            .or_else(|| configured_effort(&config.cwd));
        let mut session = Self {
            child,
            _job: job,
            stdin,
            session_id: session_id.to_string(),
            busy,
            alive,
            silenced_ends,
            pending,
            replies,
            internal_turn,
            models: Vec::new(),
            current_model: None,
            current_effort: default_effort,
            next_request: 0,
        };

        session.initialize().await?;

        // Block on the answer. A session whose gate failed to install is a
        // session that runs every tool without asking, and it looks exactly
        // like a well-behaved one until the moment it matters: no
        // PermissionRequest ever arrives, which reads as "the agent didn't need
        // permission for that" rather than "there is no gate". The whole pitch
        // is a shell you approve from your phone, so this is a startup
        // assertion, not a hope.
        //
        // Dropping `session` on the way out kills the child: it was spawned
        // with kill_on_drop.
        let confirmed = tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake_rx)
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "`claude` did not answer omatether's handshake within {}s, so \
                     there is no confirmed tool gate — refusing to start a session \
                     that would run tools unasked",
                    HANDSHAKE_TIMEOUT.as_secs()
                )
            })?
            .map_err(|_| {
                anyhow::anyhow!(
                    "`claude` exited during omatether's handshake — see the \
                     omatether::claude log for what it said"
                )
            })?;

        match confirmed {
            Ok(models) => {
                let target = config.model.as_deref().unwrap_or("default");
                session.current_model =
                    resolve_model(&models, target).or_else(|| config.model.clone());
                session.models = models;
                if !session.active_model_supports_effort() {
                    session.current_effort = None;
                }
            }
            Err(reason) => bail!(
                "`claude` refused omatether's PreToolUse hook, so no tool call \
                 would ever be routed here for a decision: {reason}"
            ),
        }

        Ok((session, rx))
    }

    /// The handshake, which is also where the tool gate is installed.
    ///
    /// `--permission-mode manual` does not survive `--print`: the CLI reports
    /// `default` in its init frame and approves tools itself. Registering a
    /// `PreToolUse` hook here is the gate that does fire — the CLI says as
    /// much in its own diagnostics ("To gate every tool call, use a PreToolUse
    /// hook"). Each tool call then arrives as a `hook_callback` control
    /// request, which we answer as a permission decision.
    async fn initialize(&mut self) -> Result<()> {
        let frame = json!({
            "type": "control_request",
            "request_id": INIT_REQUEST_ID,
            "request": {
                "subtype": "initialize",
                // Shape per the CLI's own validation error: hook events map to
                // arrays of matchers, each a string matcher plus an array of
                // callback ids.
                "hooks": {
                    "PreToolUse": [{
                        "matcher": "*",
                        "hookCallbackIds": [PRE_TOOL_USE_CALLBACK],
                    }]
                },
            }
        });
        self.write_frame(&frame).await
    }

    async fn write_frame(&mut self, frame: &Value) -> Result<()> {
        let mut line = serde_json::to_vec(frame)?;
        line.push(b'\n');
        if let Err(e) = self.stdin.write_all(&line).await {
            self.alive.store(false, Ordering::SeqCst);
            return Err(e).context("agent stdin closed");
        }
        if let Err(e) = self.stdin.flush().await {
            self.alive.store(false, Ordering::SeqCst);
            return Err(e.into());
        }
        Ok(())
    }

    fn request_id(&mut self) -> String {
        self.next_request += 1;
        format!("omatether-{}", self.next_request)
    }

    /// Send a control request and wait for the CLI's verdict on it.
    ///
    /// Unlike `prompt` and `decide`, which write and move on, this is for the
    /// requests whose answer is the whole point — where "did that work?" has to
    /// be answered to whoever asked rather than left to show up later as an
    /// unattributed error in the middle of somebody's turn.
    async fn ask(&mut self, request: Value) -> Result<()> {
        let id = self.request_id();
        let (tx, rx) = tokio::sync::oneshot::channel();

        // Registered before the write, so the answer cannot arrive before
        // there is anything listening for it.
        self.replies
            .lock()
            .expect("replies map poisoned")
            .insert(id.clone(), tx);

        let frame = json!({
            "type": "control_request",
            "request_id": id,
            "request": request,
        });

        let forget = |session: &Self| {
            session
                .replies
                .lock()
                .expect("replies map poisoned")
                .remove(&id);
        };

        if let Err(e) = self.write_frame(&frame).await {
            forget(self);
            return Err(e);
        }

        match tokio::time::timeout(CONTROL_TIMEOUT, rx).await {
            Ok(Ok(Ok(()))) => Ok(()),
            // The CLI's own words. It knows what it rejected and why, and
            // rewording it here would only make it vaguer.
            Ok(Ok(Err(reason))) => bail!("{reason}"),
            Ok(Err(_)) => bail!("`claude` exited before answering"),
            Err(_) => {
                forget(self);
                bail!(
                    "`claude` did not answer within {}s",
                    CONTROL_TIMEOUT.as_secs()
                )
            }
        }
    }

    fn active_model_choice(&self) -> Option<&ModelChoice> {
        if let Some(current) = self.current_model.as_deref()
            && let Some(choice) = self.models.iter().find(|m| {
                m.resolved.as_deref() == Some(current) || m.value.eq_ignore_ascii_case(current)
            })
        {
            return Some(choice);
        }
        self.models.iter().find(|m| m.value == "default")
    }

    fn active_model_supports_effort(&self) -> bool {
        match self.active_model_choice() {
            Some(choice) => {
                choice
                    .supports_effort
                    .unwrap_or(!choice.supported_effort_levels.is_empty())
                    || (choice.supports_effort.is_none()
                        && self.models.iter().all(|m| m.supports_effort.is_none()))
            }
            None => true,
        }
    }

    /// Run a local 0-turn Claude slash command (such as `/effort low` or
    /// `/effort auto`) and swallow its synthetic output frames so nothing leaks
    /// to the chat channel.
    async fn run_local_command(&mut self, command: &str) -> Result<String> {
        if self.busy.swap(true, Ordering::SeqCst) {
            bail!("a turn is already running — cancel it first");
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self
            .internal_turn
            .lock()
            .expect("internal_turn lock poisoned") = Some(tx);

        let frame = json!({
            "type": "user",
            "message": { "role": "user", "content": [{ "type": "text", "text": command }] },
            "parent_tool_use_id": null,
            "session_id": self.session_id,
        });

        let cleanup = |session: &Self| {
            *session
                .internal_turn
                .lock()
                .expect("internal_turn lock poisoned") = None;
            session.busy.store(false, Ordering::SeqCst);
        };

        if let Err(e) = self.write_frame(&frame).await {
            cleanup(self);
            return Err(e);
        }

        match tokio::time::timeout(CONTROL_TIMEOUT, rx).await {
            Ok(Ok(Ok(text))) => Ok(text),
            Ok(Ok(Err(reason))) => bail!("{reason}"),
            Ok(Err(_)) => {
                cleanup(self);
                bail!("`claude` exited before answering")
            }
            Err(_) => {
                cleanup(self);
                bail!(
                    "`claude` did not answer within {}s",
                    CONTROL_TIMEOUT.as_secs()
                )
            }
        }
    }
}

#[async_trait]
impl Agent for ClaudeSession {
    fn name(&self) -> &'static str {
        "claude"
    }

    /// The PreToolUse hook installed during the handshake routes every tool
    /// call out for a decision.
    fn gates_tools(&self) -> bool {
        true
    }

    fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn prompt(&mut self, prompt: &Prompt) -> Result<()> {
        // Text only: the files are paths in it.
        let text = prompt.as_text();
        let text = text.as_str();
        if self.busy.swap(true, Ordering::SeqCst) {
            bail!("a turn is already running — cancel it first");
        }

        let frame = json!({
            "type": "user",
            "message": { "role": "user", "content": [{ "type": "text", "text": text }] },
            "parent_tool_use_id": null,
            "session_id": self.session_id,
        });

        // Leave the busy flag honest if the write fails.
        if let Err(e) = self.write_frame(&frame).await {
            self.busy.store(false, Ordering::SeqCst);
            return Err(e);
        }
        Ok(())
    }

    async fn decide(&mut self, request_id: &str, decision: Decision) -> Result<()> {
        // Answer in the dialect the question was asked in.
        let kind = self
            .pending
            .lock()
            .expect("pending map poisoned")
            .remove(request_id)
            .unwrap_or(PermissionKind::PreToolUseHook);

        let payload = match kind {
            PermissionKind::CanUseTool => decision.to_can_use_tool_payload(),
            PermissionKind::PreToolUseHook => decision.to_hook_payload(),
        };

        let frame = json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": request_id,
                "response": payload,
            }
        });
        self.write_frame(&frame).await
    }

    /// Switch models on the live session, and wait to be told it took.
    ///
    /// The CLI checks the name here — `Model "x" is not a recognized model id`
    /// comes back as an error response — which is the only check anywhere in
    /// reach: `--model` at spawn accepts anything and fails a turn later.
    async fn set_model(&mut self, model: Option<&str>) -> Result<Option<String>> {
        // A null model is the CLI's own spelling of "back to the default", and
        // `serde_json` writes `None` as exactly that.
        self.ask(json!({ "subtype": "set_model", "model": model }))
            .await?;

        // Say what will actually run rather than what was typed. The catalog
        // came from this session's own handshake, so `opus` resolves to the id
        // this CLI would have resolved it to, not one assumed here.
        let resolved = resolve_model(&self.models, model.unwrap_or("default"));
        self.current_model = resolved.clone().or_else(|| model.map(String::from));
        if !self.active_model_supports_effort() {
            self.current_effort = None;
        }
        Ok(resolved)
    }

    fn current_model(&self) -> Option<String> {
        self.current_model.clone()
    }

    fn models(&self) -> Vec<String> {
        self.models.iter().map(|m| m.value.clone()).collect()
    }

    /// Hot-switch effort level on the live Claude session without restarting.
    ///
    /// Claude's `stream-json` control protocol has no `set_effort` subtype,
    /// and `apply_flag_settings` neither validates nor overrides a spawn-time
    /// `--effort` flag. Sending the built-in `/effort <level>` (or `/effort
    /// auto` to reset) executes locally (0 turns, 0 API tokens) and takes
    /// effect immediately from the next turn.
    async fn set_effort(&mut self, effort: Option<&str>) -> Result<Option<String>> {
        let (canonical, cmd) = match effort {
            None => (None, "/effort auto".to_string()),
            Some(level) => {
                if !self.active_model_supports_effort() {
                    let model = self.current_model.as_deref().unwrap_or("the active model");
                    bail!("claude model {model} does not support effort levels");
                }
                let supported = self.efforts();
                let resolved = if !supported.is_empty() {
                    match supported.iter().find(|s| s.eq_ignore_ascii_case(level)) {
                        Some(matched) => matched.clone(),
                        None => bail!(
                            "claude does not accept effort '{level}' — try one of: {}",
                            supported.join(", ")
                        ),
                    }
                } else {
                    level.to_ascii_lowercase()
                };
                let cmd = format!("/effort {resolved}");
                (Some(resolved), cmd)
            }
        };

        let reply = self.run_local_command(&cmd).await?;
        let trimmed = reply.trim();
        if trimmed.starts_with("Unknown option:") || trimmed.starts_with("Usage:") {
            bail!("{trimmed}");
        }
        self.current_effort = canonical.clone();
        Ok(canonical)
    }

    fn current_effort(&self) -> Option<String> {
        self.current_effort.clone()
    }

    fn efforts(&self) -> Vec<String> {
        self.active_model_choice()
            .map(|m| m.supported_effort_levels.clone())
            .unwrap_or_default()
    }

    async fn cancel(&mut self) -> Result<()> {
        let was_busy = self.busy.swap(false, Ordering::SeqCst);
        if was_busy {
            self.silenced_ends.fetch_add(1, Ordering::SeqCst);
        }
        let id = self.request_id();
        let frame = json!({
            "type": "control_request",
            "request_id": id,
            "request": { "subtype": "interrupt" }
        });
        self.write_frame(&frame).await?;
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        // Closing stdin is the polite exit; kill_on_drop is the backstop.
        self.stdin.shutdown().await.ok();
        match tokio::time::timeout(std::time::Duration::from_secs(5), self.child.wait()).await {
            Ok(status) => {
                status?;
            }
            Err(_) => {
                tracing::warn!(target: "omatether::claude", "agent did not exit in 5s, killing");
                self.child.kill().await.ok();
            }
        }
        Ok(())
    }
}

/// What the stdout reader shares with its [`ClaudeSession`].
struct ReaderState {
    tx: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
    silenced_ends: Arc<AtomicUsize>,
    pending: PendingMap,
    replies: RepliesMap,
    internal_turn: InternalTurnSlot,
    raw: bool,
}

async fn read_events(
    stdout: tokio::process::ChildStdout,
    state: ReaderState,
    mut handshake: Option<Handshake>,
) {
    let ReaderState {
        tx,
        busy,
        alive,
        silenced_ends,
        pending,
        replies,
        internal_turn,
        raw,
    } = state;
    let mut lines = crate::lines::Lines::new(stdout);
    let mut ended = false;
    let mut exit_reason = "agent exited".to_string();

    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(e) => {
                exit_reason = format!("reading agent stdout: {e}");
                break;
            }
        };

        if line.trim().is_empty() {
            continue;
        }

        let frame: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                let _ = tx
                    .send(AgentEvent::Error {
                        message: format!("unparseable frame: {e}: {line}"),
                    })
                    .await;
                continue;
            }
        };

        if raw {
            eprintln!("<<< {}", serde_json::to_string(&frame).unwrap_or(line));
        }

        // The handshake's answer is the first frame the CLI sends, before even
        // system/init. Hand it to whoever is waiting on it, once.
        if let Some(waiting) = handshake.take() {
            match handshake_outcome(&frame, INIT_REQUEST_ID) {
                Some(outcome) => {
                    let _ = waiting.reply.send(outcome.map(|_| models_offered(&frame)));
                }
                None => handshake = Some(waiting),
            }
        }

        // An answer somebody is waiting on belongs to them, not to the chat:
        // `wire::normalize` turns a rejection into an `Error` event, and a
        // `/model` that already reported the reason should not also drop a
        // second copy of it into whatever turn happens to be on screen.
        if let Some(answered) = answered_request(&frame) {
            let waiting = replies
                .lock()
                .expect("replies map poisoned")
                .remove(&answered.0);
            if let Some(waiting) = waiting {
                let _ = waiting.send(answered.1);
                continue;
            }
        }

        // While an internal local command (such as `/effort`) is in flight,
        // swallow its synthetic frames until `result` arrives so nothing leaks
        // into the chat stream.
        if internal_turn
            .lock()
            .expect("internal_turn lock poisoned")
            .is_some()
        {
            if frame.get("type").and_then(Value::as_str) == Some("result") {
                busy.store(false, Ordering::SeqCst);
                let waiter = internal_turn
                    .lock()
                    .expect("internal_turn lock poisoned")
                    .take();
                if let Some(waiter) = waiter {
                    let text = frame
                        .get("result")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let outcome = if frame.get("is_error").and_then(Value::as_bool) == Some(true) {
                        Err(if text.is_empty() {
                            "claude rejected /effort".to_string()
                        } else {
                            text
                        })
                    } else {
                        Ok(text)
                    };
                    let _ = waiter.send(outcome);
                }
            }
            continue;
        }

        for event in wire::normalize(&frame) {
            if matches!(event, AgentEvent::TurnEnd { .. }) {
                // Renamed to `try_update` in 1.95 and deprecated in 1.99.
                // The old name still compiles on the 1.88 MSRV.
                #[allow(deprecated)]
                let swallowed = silenced_ends
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok();
                if swallowed {
                    continue;
                }
                busy.store(false, Ordering::SeqCst);
                ended = true;
            }
            if let AgentEvent::PermissionRequest { request_id, .. } = &event
                && let Some(kind) = wire::permission_kind(&frame)
            {
                pending
                    .lock()
                    .expect("pending map poisoned")
                    .insert(request_id.clone(), kind);
            }
            if tx.send(event).await.is_err() {
                return;
            }
        }
    }

    alive.store(false, Ordering::SeqCst);
    busy.store(false, Ordering::SeqCst);
    *internal_turn.lock().expect("internal_turn lock poisoned") = None;

    // The process is long-lived across turns, so its stdout closing mid-turn
    // is a crash, not a normal end — say so as a failed turn rather than a
    // bare `Error`, which a non-editable channel (nothing to append text to
    // once the turn is already "finished") would otherwise never flush.
    if !ended {
        let _ = tx
            .send(AgentEvent::TurnEnd {
                ok: false,
                detail: Some(exit_reason),
            })
            .await;
    }
}

/// Which control request this frame answers, and what it said.
///
/// `None` for anything that is not an answer, or one that names no request —
/// unlike the handshake, which claims unattributed errors because it is the
/// only thing outstanding that early, a mid-session request has no such claim.
fn answered_request(frame: &Value) -> Option<(String, Result<(), String>)> {
    if frame.get("type").and_then(Value::as_str) != Some("control_response") {
        return None;
    }

    let response = frame.get("response")?;
    let id = response.get("request_id").and_then(Value::as_str)?;

    let outcome = match response.get("subtype").and_then(Value::as_str) {
        Some("success") => Ok(()),
        _ => Err(error_text(response)),
    };
    Some((id.to_string(), outcome))
}

/// The `error` field as a person should read it.
///
/// A JSON string rendered with `to_string` keeps its quotes and escapes, and
/// this text goes to a phone.
fn error_text(response: &Value) -> String {
    match response.get("error") {
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
        None => "unspecified".to_string(),
    }
}

/// Read Claude Code's configured model from env or settings files without
/// spawning a session: `ANTHROPIC_MODEL`, then `<cwd>/.claude/settings.local.json`,
/// `<cwd>/.claude/settings.json`, `~/.claude/settings.json`.
pub fn configured_model(cwd: &std::path::Path) -> Option<String> {
    if let Ok(model) = std::env::var("ANTHROPIC_MODEL") {
        let model = model.trim();
        if !model.is_empty() {
            return Some(model.to_string());
        }
    }
    let home = crate::platform::home_dir();
    configured_setting_from_paths(cwd, home.as_deref(), "model")
}

/// Read Claude Code's configured effort level from env or settings files
/// without spawning a session: `CLAUDE_CODE_EFFORT_LEVEL`, then
/// `<cwd>/.claude/settings.local.json`, `<cwd>/.claude/settings.json`,
/// `~/.claude/settings.json` (`effortLevel`).
pub fn configured_effort(cwd: &std::path::Path) -> Option<String> {
    if let Ok(effort) = std::env::var("CLAUDE_CODE_EFFORT_LEVEL") {
        let effort = effort.trim();
        if !effort.is_empty() {
            return Some(effort.to_string());
        }
    }
    let home = crate::platform::home_dir();
    configured_setting_from_paths(cwd, home.as_deref(), "effortLevel")
}

#[cfg(test)]
fn configured_model_from_paths(
    cwd: &std::path::Path,
    home: Option<&std::path::Path>,
) -> Option<String> {
    configured_setting_from_paths(cwd, home, "model")
}

fn configured_setting_from_paths(
    cwd: &std::path::Path,
    home: Option<&std::path::Path>,
    key: &str,
) -> Option<String> {
    let mut candidates = vec![
        cwd.join(".claude").join("settings.local.json"),
        cwd.join(".claude").join("settings.json"),
    ];
    if let Some(home) = home {
        candidates.push(home.join(".claude").join("settings.json"));
    }
    for path in candidates {
        let Ok(raw) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Ok(parsed) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        if let Some(value) = parsed
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            return Some(value.to_string());
        }
    }
    None
}

/// The model list the CLI volunteers in its handshake reply, if it does.
///
/// Tolerant like everything else here: a CLI that stops sending this leaves
/// `/model` unable to list, not broken.
fn models_offered(frame: &Value) -> Vec<ModelChoice> {
    frame
        .get("response")
        .and_then(|r| r.get("response"))
        .and_then(|r| r.get("models"))
        .and_then(Value::as_array)
        .map(|models| {
            models
                .iter()
                .filter_map(|model| {
                    Some(ModelChoice {
                        value: model.get("value").and_then(Value::as_str)?.to_string(),
                        resolved: model
                            .get("resolvedModel")
                            .and_then(Value::as_str)
                            .map(String::from),
                        supports_effort: model.get("supportsEffort").and_then(Value::as_bool),
                        supported_effort_levels: model
                            .get("supportedEffortLevels")
                            .and_then(Value::as_array)
                            .map(|levels| {
                                levels
                                    .iter()
                                    .filter_map(Value::as_str)
                                    .map(String::from)
                                    .collect()
                            })
                            .unwrap_or_default(),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// What an alias runs as, according to the catalog this session was given.
///
/// `None` when the name is not in it — which is not an error: full model ids
/// are accepted by the CLI and never appear in the list.
fn resolve_model(models: &[ModelChoice], name: &str) -> Option<String> {
    models
        .iter()
        .find(|model| model.value == name)
        .and_then(|model| model.resolved.clone())
}

/// Whether this frame answers the handshake, and what it said.
///
/// `None` means "not the answer — keep waiting".
fn handshake_outcome(frame: &Value, request_id: &str) -> Option<Result<(), String>> {
    if frame.get("type").and_then(Value::as_str) != Some("control_response") {
        return None;
    }

    let response = frame.get("response")?;
    let answered = response.get("request_id").and_then(Value::as_str);

    // An error-shaped response that names no request is still ours: the
    // handshake is the only thing outstanding this early, and failing closed on
    // an unattributed error beats waiting out the timeout to reach the same
    // conclusion with a vaguer message.
    let is_error = response.get("subtype").and_then(Value::as_str) == Some("error");
    if answered != Some(request_id) && !(answered.is_none() && is_error) {
        return None;
    }

    match response.get("subtype").and_then(Value::as_str) {
        Some("success") => Some(Ok(())),
        Some("error") => Some(Err(response
            .get("error")
            .map(|e| e.to_string())
            .unwrap_or_else(|| "unspecified".into()))),
        other => Some(Err(format!(
            "unexpected answer to the handshake: subtype {}",
            other.unwrap_or("(none)")
        ))),
    }
}

async fn log_stderr(stderr: tokio::process::ChildStderr) {
    let mut lines = crate::lines::Lines::new(stderr);
    while let Ok(Some(line)) = lines.next_line().await {
        tracing::info!(target: "omatether::claude", "{line}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verbatim from the installed CLI, answering the handshake this adapter
    /// sends. It is the first frame out, ahead of system/init, and arrives in
    /// about 900ms. The real `response` object carries the full command and
    /// agent inventory; it is elided here because nothing reads it.
    fn success() -> Value {
        json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "omatether-init",
                "response": { "commands": [], "roots": [] }
            }
        })
    }

    #[test]
    fn a_successful_handshake_confirms_the_gate() {
        assert_eq!(handshake_outcome(&success(), INIT_REQUEST_ID), Some(Ok(())));
    }

    #[test]
    fn a_refused_hook_registration_is_reported_not_ignored() {
        // The shape the CLI returned when the hook schema was wrong — the error
        // that taught us the schema in the first place. Before this, it was
        // parsed into an event nothing acted on, and the session carried on
        // with no gate at all.
        let frame = json!({
            "type": "control_response",
            "response": {
                "subtype": "error",
                "request_id": "omatether-init",
                "error": "hooks.PreToolUse must be an array of matchers"
            }
        });
        match handshake_outcome(&frame, INIT_REQUEST_ID) {
            Some(Err(reason)) => assert!(reason.contains("PreToolUse")),
            other => panic!("expected the reason to survive, got {other:?}"),
        }
    }

    #[test]
    fn an_unattributed_error_still_fails_closed() {
        // No request_id to match on. The handshake is the only thing
        // outstanding this early, so this is ours and the answer is "no gate".
        let frame = json!({
            "type": "control_response",
            "response": { "subtype": "error", "error": "unsupported" }
        });
        assert!(matches!(
            handshake_outcome(&frame, INIT_REQUEST_ID),
            Some(Err(_))
        ));
    }

    /// The handshake reply's model list, verbatim from 2.1.235 (trimmed to
    /// three entries). This is the only catalog `claude` offers anywhere: the
    /// CLI has no "list models" command, so what it volunteers here is it.
    fn handshake_with_models() -> Value {
        json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": "omatether-init",
                "response": {
                    "commands": [],
                    "models": [
                        {"value": "default", "resolvedModel": "claude-sonnet-5",
                         "displayName": "Default (recommended)",
                         "supportsEffort": true,
                         "supportedEffortLevels": ["low", "medium", "high", "max"]},
                        {"value": "opus", "resolvedModel": "claude-opus-5",
                         "displayName": "Opus",
                         "supportsEffort": true,
                         "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]},
                        {"value": "haiku", "resolvedModel": "claude-haiku-4-5-20251001",
                         "displayName": "Haiku",
                         "supportsEffort": false}
                    ]
                }
            }
        })
    }

    #[test]
    fn the_handshake_hands_back_the_models_it_offers() {
        let models = models_offered(&handshake_with_models());
        assert_eq!(models.len(), 3);
        assert_eq!(models[1].value, "opus");
        assert_eq!(models[1].resolved.as_deref(), Some("claude-opus-5"));
        assert_eq!(models[1].supports_effort, Some(true));
        assert_eq!(
            models[1].supported_effort_levels,
            vec!["low", "medium", "high", "xhigh", "max"]
        );
        assert_eq!(models[2].supports_effort, Some(false));
        assert!(models[2].supported_effort_levels.is_empty());
    }

    #[test]
    fn a_cli_that_offers_no_list_leaves_one_empty_rather_than_failing() {
        // The list is a convenience; the switch is not. A CLI version that
        // stops sending it must not take the session down with it.
        assert!(models_offered(&success()).is_empty());
    }

    #[test]
    fn an_alias_is_reported_as_what_it_actually_runs() {
        // `/status` should say claude-opus-5, not the `opus` that was typed.
        let models = models_offered(&handshake_with_models());
        assert_eq!(
            resolve_model(&models, "opus").as_deref(),
            Some("claude-opus-5")
        );
        // Including the default, which is a name for something rather than an
        // absence of one.
        assert_eq!(
            resolve_model(&models, "default").as_deref(),
            Some("claude-sonnet-5")
        );
        // A full id is accepted by the CLI and never appears in the list.
        // Unresolvable is not unknown.
        assert_eq!(resolve_model(&models, "claude-opus-5"), None);
    }

    #[test]
    fn a_rejected_control_request_comes_back_with_the_clis_reason() {
        // Verbatim from 2.1.235, answering a set_model for a name it does not
        // know. The reason is what reaches the phone, so it must arrive
        // unquoted and unescaped rather than as a JSON blob.
        let frame = json!({
            "type": "control_response",
            "response": {
                "subtype": "error",
                "request_id": "omatether-4",
                "error": "Model \"definitely-not-a-model\" is not a recognized model id. \
                          Run /model to see available models."
            }
        });

        match answered_request(&frame) {
            Some((id, Err(reason))) => {
                assert_eq!(id, "omatether-4");
                assert!(reason.starts_with("Model \"definitely-not-a-model\""));
                assert!(!reason.starts_with('"'), "not a quoted JSON string");
            }
            other => panic!("expected a named refusal, got {other:?}"),
        }
    }

    #[test]
    fn an_accepted_control_request_is_attributed_to_the_one_that_asked() {
        let frame = json!({
            "type": "control_response",
            "response": { "subtype": "success", "request_id": "omatether-2" }
        });
        assert_eq!(
            answered_request(&frame),
            Some(("omatether-2".to_string(), Ok(())))
        );

        // Nothing else is an answer to anything, least of all a turn's frames.
        let text = json!({ "type": "assistant", "message": { "content": [] } });
        assert_eq!(answered_request(&text), None);

        // An error naming no request belongs to the handshake's special case,
        // not to whoever happens to be waiting.
        let unattributed = json!({
            "type": "control_response",
            "response": { "subtype": "error", "error": "unsupported" }
        });
        assert_eq!(answered_request(&unattributed), None);
    }

    #[test]
    fn other_traffic_is_not_mistaken_for_the_answer() {
        // Frames that arrive around the handshake, none of which answer it.
        let init = json!({ "type": "system", "subtype": "init", "session_id": "abc" });
        assert_eq!(handshake_outcome(&init, INIT_REQUEST_ID), None);

        // The reply to a later interrupt, which must not be read as the
        // handshake's — the wait would otherwise end on the wrong frame.
        let interrupt = json!({
            "type": "control_response",
            "response": { "subtype": "success", "request_id": "omatether-1" }
        });
        assert_eq!(handshake_outcome(&interrupt, INIT_REQUEST_ID), None);
    }

    #[test]
    fn configured_model_prefers_project_over_user_settings() {
        let root = std::env::temp_dir().join(format!("om-claude-cfg-{}", std::process::id()));
        let cwd = root.join("proj");
        let home = root.join("home");
        std::fs::create_dir_all(cwd.join(".claude")).unwrap();
        std::fs::create_dir_all(home.join(".claude")).unwrap();
        std::fs::write(
            home.join(".claude/settings.json"),
            r#"{"model":"claude-user"}"#,
        )
        .unwrap();
        assert_eq!(
            configured_model_from_paths(&cwd, Some(&home)).as_deref(),
            Some("claude-user")
        );

        std::fs::write(
            cwd.join(".claude/settings.json"),
            r#"{"model":"claude-proj"}"#,
        )
        .unwrap();
        assert_eq!(
            configured_model_from_paths(&cwd, Some(&home)).as_deref(),
            Some("claude-proj")
        );

        std::fs::write(
            cwd.join(".claude/settings.local.json"),
            r#"{"model":"claude-local","effortLevel":"xhigh"}"#,
        )
        .unwrap();
        assert_eq!(
            configured_model_from_paths(&cwd, Some(&home)).as_deref(),
            Some("claude-local")
        );
        assert_eq!(
            configured_setting_from_paths(&cwd, Some(&home), "effortLevel").as_deref(),
            Some("xhigh")
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
