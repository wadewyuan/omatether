//! ACP adapter: any agent that speaks the Agent Client Protocol.
//!
//! JSON-RPC 2.0 over the agent's stdio, one object per line, one long-lived
//! process per session — the same shape as the Claude adapter, but a
//! published protocol rather than one CLI's private dialect. Seam B was drawn
//! after ACP's verbs in the first place, so the mapping is direct:
//!
//! | seam B            | ACP                                                   |
//! |-------------------|-------------------------------------------------------|
//! | spawn             | `initialize`, then `session/resume`, `load` or `new`  |
//! | `prompt`          | `session/prompt` (its *reply* is the end of the turn) |
//! | events            | `session/update` notifications                        |
//! | `PermissionRequest` / `decide` | `session/request_permission`, from the agent |
//! | `cancel`          | `session/cancel`                                      |
//! | `set_model`       | `session/set_config_option` (or older `set_model`)    |
//!
//! What ACP leaves to each agent is how to start it in ACP mode, how to make
//! it *ask* (the protocol carries the question; whether one is sent is the
//! agent's own permission config), and where extra instructions go (ACP has
//! no system-prompt field). That is [`Profile`], one per agent, and it is the
//! only per-agent knowledge in this file.
//!
//! Verified against opencode 2.3.2 live: a full turn with a tool call, a
//! permission request answered both ways, `session/resume` keeping the
//! conversation with nothing replayed, `set_config_option` refusing an unknown
//! model with a reason, `session/cancel` answered with `stopReason:
//! "cancelled"` in ~50ms, and the brief obeyed from an `instructions` file.
//! Copilot 1.0.114 likewise, except `/cancel`; its differences (no
//! `in_progress`, `load` rather than `resume`, an `allow_all` option, a brief
//! that has to be laid out as a `.instructions.md`) are noted where handled.
//! Grok 1.0.92 asks in ask mode with no flag (`grok agent --no-leader stdio`);
//! its brief is `_meta.rules` on `session/new` only, and `/model` before a
//! session reads `grok models`.
//!
//! A voice note is sent as an `audio` block only when `initialize` advertised
//! `promptCapabilities.audio`; everywhere else it is a path, like any file.
//! Checked on 2026-12-11: agy 1.5.28 advertises it and its Gemini models hear
//! ogg, mp3, wav and m4a. It refuses over 20 MB, or a mime that is not
//! `audio/*`, with `-32602`, and then the turn is sent again as text. It drops
//! `audio/x-caf` without an error, so only [`inline_audio_mime`]'s list is
//! ever inlined. A model inside agy that cannot hear (its Claude models) says
//! so in a normal turn. opencode 2.5.1 does not advertise audio and drops the
//! block; grok 1.0.106 and copilot 1.0.124 advertise `false`. Grok refuses
//! the block, and copilot takes it and cannot hear it. Never send an audio
//! block to an agent that did not advertise it.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use serde_json::{Map, Value, json};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};

use crate::agent::{ActiveDefaults, Agent, ModelCatalog, Prompt, attachment_line};
use crate::channel::{Attachment, inbox};
use crate::event::{AgentEvent, Decision};

const EVENT_BUFFER: usize = 256;

/// How long `initialize` and the session call may take. Generous: these are
/// node and bun processes starting cold, and opencode's first `session/new`
/// on a machine also loads its provider catalog.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a request sent mid-session may take — someone is waiting on a
/// chat message for the answer.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// How long `session/cancel` waits for the agent to finish aborting its
/// in-flight `session/prompt` RPC before returning. Both `opencode` and `agy`
/// reject a new `session/prompt` until the cancelled one has answered, so an
/// interrupt-and-send needs this reply first; in practice it lands in ~5–50ms.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

/// How long `session/close` may take during shutdown before we move on to
/// closing stdin.
const SHUTDOWN_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long an ACP child gets to exit cleanly after stdin closes before
/// SIGKILL. Matches Claude's shutdown window; `agy acp` typically exits in
/// ~1.5–3s after `session/close` + EOF.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Stderr lines kept for the error that reports a dead agent, so the reason
/// is in the chat and not only in the journal.
const STDERR_TAIL: usize = 20;

/// The per-agent half: everything ACP does not standardize.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    /// `opencode acp`. Asks through `session/request_permission` only for
    /// what its permission config says `ask`, and its default config asks for
    /// nothing — so the gate is turned on with `OPENCODE_CONFIG_CONTENT`
    /// (`permission: {"*": "ask"}`), and the brief goes in the same object as
    /// an `instructions` file.
    Opencode,
    /// `copilot --acp`. Asks before shell commands and edits by default
    /// (`copilot help permissions`); `COPILOT_ALLOW_ALL` is scrubbed so an
    /// inherited one cannot quietly turn that off, and a session reporting
    /// `allow_all: on` is switched off before use. The brief goes in as a
    /// `.github/instructions/*.instructions.md` under a directory named by
    /// `COPILOT_CUSTOM_INSTRUCTIONS_DIRS`.
    Copilot,
    /// `grok agent --no-leader stdio`. Asks in ask mode, which is what a
    /// session gets when no mode is set — `--always-approve` and
    /// `_meta.yoloMode` / `autoMode` would answer every question before it
    /// is asked, so none of them is passed. The brief is `_meta.rules` on
    /// `session/new` only: it is appended to the system prompt, and a
    /// top-level `grok --rules` does not reach this process. `--no-leader`
    /// keeps a chat turn off a desktop leader that is already running.
    Grok,
    /// `agy acp` (Antigravity). Starts in mode `default`, which asks before
    /// edits and commands — so no mode is set, and
    /// `--dangerously-skip-permissions` is never passed. The brief is
    /// `_meta.antigravity.systemPrompt.append` on `session/new`, which its
    /// `initialize` advertises; a bare `_meta.systemPrompt` or `_meta.rules`
    /// is accepted and ignored (agy 1.5.25, checked with a marker word).
    Agy,
}

impl Profile {
    pub fn for_agent(name: &str) -> Option<Self> {
        match name {
            "opencode" => Some(Profile::Opencode),
            "copilot" => Some(Profile::Copilot),
            "grok" => Some(Profile::Grok),
            "agy" => Some(Profile::Agy),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Profile::Opencode => "opencode",
            Profile::Copilot => "copilot",
            Profile::Grok => "grok",
            Profile::Agy => "agy",
        }
    }

    fn command(self) -> (&'static str, &'static [&'static str]) {
        match self {
            Profile::Opencode => ("opencode", &["acp"]),
            Profile::Copilot => ("copilot", &["--acp"]),
            // Ask mode is the unset default. Never add `--always-approve`.
            Profile::Grok => ("grok", &["agent", "--no-leader", "stdio"]),
            // Asks in its default mode. Never add `--dangerously-skip-permissions`.
            Profile::Agy => ("agy", &["acp"]),
        }
    }

    /// A file `configure` points at. Grok's brief is not one: it rides on
    /// `session/new` as `_meta.rules`.
    fn brief_is_a_file(self) -> bool {
        matches!(self, Profile::Opencode | Profile::Copilot)
    }

    /// Put the gate and the brief where this agent reads them.
    fn configure(self, command: &mut Command, brief: Option<&Brief>) {
        match self {
            Profile::Opencode => {
                let existing = std::env::var("OPENCODE_CONFIG_CONTENT").ok();
                command.env(
                    "OPENCODE_CONFIG_CONTENT",
                    opencode_config(existing.as_deref(), brief.map(|b| b.file.as_path())),
                );
            }
            Profile::Copilot => {
                command.env_remove("COPILOT_ALLOW_ALL");
                if let Some(dir) = brief.map(|b| &b.root) {
                    let mut dirs = dir.to_string_lossy().to_string();
                    if let Ok(existing) = std::env::var("COPILOT_CUSTOM_INSTRUCTIONS_DIRS")
                        && !existing.is_empty()
                    {
                        dirs = format!("{existing},{dirs}");
                    }
                    command.env("COPILOT_CUSTOM_INSTRUCTIONS_DIRS", dirs);
                }
            }
            // No env. `GROK_CONFIG` cannot carry rules or a permission mode,
            // and nothing found in the environment turns ask mode off.
            Profile::Grok | Profile::Agy => {}
        }
    }

    /// The `_meta` that carries the brief on `session/new`, for an agent
    /// whose brief is not a file. Appends to the system prompt in both cases;
    /// neither agent's "replace the prompt" field is used.
    fn brief_meta(self, brief: &str) -> Option<Value> {
        match self {
            Profile::Grok => Some(json!({"rules": brief})),
            Profile::Agy => Some(json!({"antigravity": {"systemPrompt": {"append": brief}}})),
            Profile::Opencode | Profile::Copilot => None,
        }
    }

    /// Where under its directory the brief is written, and what goes in it.
    ///
    /// opencode takes any path. Copilot does not: an `AGENTS.md` in a custom
    /// directory is *listed* by `copilot instruction list` — as a "nested"
    /// one — and then not applied, which cost a wrong claim in the docs to
    /// find. `.github/instructions/*.instructions.md` there is listed as a
    /// repository instruction and obeyed (copilot 1.0.114, three runs of
    /// three). `applyTo: "**"` is what that format uses for "everywhere";
    /// copilot obeyed it without, but it costs nothing to say.
    fn brief_layout(self, brief: &str) -> Option<(&'static str, String)> {
        match self {
            Profile::Opencode => Some(("brief.md", brief.to_string())),
            Profile::Copilot => Some((
                ".github/instructions/omatether.instructions.md",
                format!("---\napplyTo: \"**\"\n---\n{brief}"),
            )),
            Profile::Grok | Profile::Agy => None,
        }
    }
}

/// A brief on disk: the file, and the directory it was laid out under.
struct Brief {
    root: PathBuf,
    file: PathBuf,
}

/// `OPENCODE_CONFIG_CONTENT` with the gate on and the brief attached, on top
/// of whatever the operator already put there.
///
/// `"*": "ask"` is the whole gate. It does not override a more specific rule
/// in opencode's own config files — someone who wrote `"bash": "allow"` there
/// has made that call for every client, this one included.
pub fn opencode_config(existing: Option<&str>, brief: Option<&Path>) -> String {
    let mut config = existing
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| match value {
            Value::Object(map) => Some(map),
            _ => None,
        })
        .unwrap_or_default();

    let mut permission = match config.remove("permission") {
        Some(Value::Object(map)) => map,
        _ => Map::new(),
    };
    permission.insert("*".into(), json!("ask"));
    config.insert("permission".into(), Value::Object(permission));

    if let Some(brief) = brief {
        let mut instructions = match config.remove("instructions") {
            Some(Value::Array(list)) => list,
            _ => Vec::new(),
        };
        instructions.push(json!(brief.to_string_lossy()));
        config.insert("instructions".into(), Value::Array(instructions));
    }

    Value::Object(config).to_string()
}

pub struct Config {
    pub profile: Profile,
    pub cwd: PathBuf,
    /// The agent's own session id, when resuming a conversation.
    pub session_id: Option<String>,
    /// A model `/model` asked for and the agent accepted earlier.
    pub model: Option<String>,
    /// An effort level `/effort` asked for earlier.
    pub effort: Option<String>,
    /// See [`crate::agent::SpawnConfig::brief`].
    pub brief: Option<String>,
    /// Set on the agent's process: `OMATETHER_THREAD` and `OMATETHER_CTL`,
    /// so `omatether task …` run by the agent knows which thread it is for.
    pub env: Vec<(String, String)>,
}

/// What a reply to one of our requests is for.
enum Waiting {
    /// Someone is awaiting it.
    Reply(oneshot::Sender<Result<Value, String>>),
    /// A `session/prompt`: its reply is the end of the turn. `silenced` once
    /// the turn has been cancelled, so a late answer cannot end the next one.
    /// `done` wakes any `cancel()` waiting for the cancelled prompt's reply.
    /// `retry` is the same turn as text, for a prompt that carried audio:
    /// the `session/prompt` params to send if the agent refuses the audio.
    Prompt {
        silenced: bool,
        done: Vec<oneshot::Sender<()>>,
        retry: Option<Value>,
    },
}

/// One question the agent is blocked on, keyed by the id we gave the core.
struct Question {
    /// The JSON-RPC id the agent sent it under — a number or a string.
    rpc_id: Value,
    options: Vec<Value>,
}

/// State the reader task and the session share.
struct Shared {
    agent: &'static str,
    /// `None` once shutdown has closed stdin, so dropping the sole sender ends
    /// the writer task even while `read_frames` still holds an `Arc<Shared>`.
    out: Mutex<Option<mpsc::UnboundedSender<String>>>,
    next_id: AtomicU64,
    waiting: Mutex<HashMap<u64, Waiting>>,
    questions: Mutex<HashMap<String, Question>>,
    busy: AtomicBool,
    /// True while the ACP subprocess's stdio is still open. Cleared when
    /// stdout reaches EOF, stdin fails, or shutdown closes stdin.
    alive: AtomicBool,
    /// True while `cancel()` is waiting for a cancelled `session/prompt` to
    /// finish winding down. Suppresses trailing updates from the dying turn
    /// and answers any late permission request as `cancelled` so the cancel
    /// cannot deadlock.
    cancelling: AtomicBool,
    /// Per tool call id: what has been learned of it so far, and whether it
    /// has been announced. ACP sends a call as `tool_call` and then any
    /// number of `tool_call_update`s, each carrying some of the fields.
    tools: Mutex<HashMap<String, ToolState>>,
    stderr: Mutex<VecDeque<String>>,
    /// `session/update`s are swallowed while true: `session/load` replays the
    /// whole conversation as updates, and a chat is not the place to read it
    /// again.
    replaying: AtomicBool,
    /// Whether a tool call was refused during this turn. Opencode answers a
    /// rejection by ending the whole turn as `cancelled` — and "cancelled"
    /// with nobody having pressed stop reads as a fault.
    denied: AtomicBool,
    /// Inside a run of `agent_thought_chunk`s. Reasoning streams a few words
    /// at a time, and one `Thinking` per run is all the core uses — it shows
    /// that the agent is working, never what it thought.
    thinking: AtomicBool,
    /// `initialize` advertised `promptCapabilities.audio`, and no audio has
    /// been refused since. Cleared on a `-32602` so `/status` stops claiming it.
    audio: AtomicBool,
}

/// Clears a boolean flag on [`Shared`] when dropped.
struct FlagGuard<'a>(&'a AtomicBool);

impl Drop for FlagGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Removes a request's reply slot from [`Shared::waiting`] when dropped.
struct WaitingSlot<'a> {
    waiting: &'a Mutex<HashMap<u64, Waiting>>,
    id: u64,
}

impl Drop for WaitingSlot<'_> {
    fn drop(&mut self) {
        self.waiting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

#[derive(Default)]
struct ToolState {
    frame: Map<String, Value>,
    announced: bool,
}

impl Shared {
    fn send(&self, frame: Value) -> Result<()> {
        let guard = self.out.lock().unwrap();
        let Some(out) = guard.as_ref() else {
            self.alive.store(false, Ordering::SeqCst);
            bail!("{} is not running", self.agent);
        };
        out.send(frame.to_string()).map_err(|_| {
            self.alive.store(false, Ordering::SeqCst);
            anyhow!("{} is not running", self.agent)
        })
    }

    /// Drop the stdin sender so the writer task flushes any queued frames and
    /// closes the child's stdin (EOF).
    fn close_stdin(&self) {
        self.alive.store(false, Ordering::SeqCst);
        self.out.lock().unwrap().take();
    }

    fn has_active_tools(&self) -> bool {
        self.tools.lock().unwrap().values().any(|state| {
            matches!(
                state.frame.get("status").and_then(Value::as_str),
                None | Some("pending") | Some("in_progress")
            )
        })
    }

    fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.send(json!({"jsonrpc": "2.0", "method": method, "params": params}))
    }

    /// Send a request and wait for its answer. An error reply comes back as
    /// the agent's own message, since that is what gets shown.
    async fn request(&self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.waiting.lock().unwrap().insert(id, Waiting::Reply(tx));
        // However this ends — an answer, a failed send, a timeout, or the
        // caller dropping this future — the slot does not outlive it.
        let _slot = WaitingSlot {
            waiting: &self.waiting,
            id,
        };
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))?;

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(result))) => Ok(result),
            Ok(Ok(Err(message))) => Err(anyhow!(message)),
            Ok(Err(_)) => Err(anyhow!("{} exited{}", self.agent, self.stderr_tail())),
            Err(_) => {
                bail!(
                    "{} did not answer {method} within {}s",
                    self.agent,
                    timeout.as_secs()
                )
            }
        }
    }

    fn stderr_tail(&self) -> String {
        let tail = self.stderr.lock().unwrap();
        if tail.is_empty() {
            String::new()
        } else {
            format!(": {}", tail.iter().cloned().collect::<Vec<_>>().join(" | "))
        }
    }
}

pub struct AcpSession {
    profile: Profile,
    shared: Arc<Shared>,
    session_id: String,
    child: tokio::process::Child,
    _job: crate::platform::ProcessJob,
    /// Whether `initialize` advertised `sessionCapabilities.close`.
    can_close: bool,
    /// Model ids the agent offered, and how to switch between them.
    models: Vec<String>,
    model_switch: ModelSwitch,
    /// What the agent ran before anyone asked, so `/model default` can go
    /// back to it — ACP has no "unset".
    default_model: Option<String>,
    /// What this session is currently running.
    current_model: Option<String>,
    /// `configOptions` id of category `thought_level`, when the agent offers one.
    effort_config_id: Option<String>,
    /// Effort levels offered for the active model.
    efforts: Vec<String>,
    /// What effort the session reported before anyone changed it.
    default_effort: Option<String>,
    /// What effort this session is currently running.
    current_effort: Option<String>,
}

/// How this agent takes a model change, learned from its session reply.
#[derive(Debug, Clone, PartialEq)]
enum ModelSwitch {
    /// `session/set_config_option` with this config id — current ACP.
    ConfigOption(String),
    /// `session/set_model` — the older unstable method.
    SetModel,
    /// The agent offered no way.
    None,
}

impl AcpSession {
    pub async fn spawn(config: Config) -> Result<(Self, mpsc::Receiver<AgentEvent>)> {
        let profile = config.profile;
        let agent = profile.name();
        let (program, args) = profile.command();

        let brief_path = match &config.brief {
            Some(brief) if profile.brief_is_a_file() => {
                Some(write_brief(profile, brief).context("writing the brief")?)
            }
            _ => None,
        };

        let mut command = crate::platform::tokio_command(program);
        command
            .args(args)
            .current_dir(&config.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for var in crate::claude::INHERITED_SESSION_VARS {
            command.env_remove(var);
        }
        command.envs(config.env.iter().map(|(k, v)| (k, v)));
        profile.configure(&mut command, brief_path.as_ref());

        let (mut child, job) = crate::platform::spawn_tree(&mut command)
            .with_context(|| format!("spawning `{program}` — is it on PATH?"))?;
        let mut stdin = child.stdin.take().expect("stdin was piped");
        let stdout = child.stdout.take().expect("stdout was piped");
        let stderr = child.stderr.take().expect("stderr was piped");

        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
        let (tx, rx) = mpsc::channel(EVENT_BUFFER);
        let shared = Arc::new(Shared {
            agent,
            out: Mutex::new(Some(out_tx)),
            next_id: AtomicU64::new(1),
            waiting: Mutex::new(HashMap::new()),
            questions: Mutex::new(HashMap::new()),
            busy: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            cancelling: AtomicBool::new(false),
            tools: Mutex::new(HashMap::new()),
            stderr: Mutex::new(VecDeque::new()),
            replaying: AtomicBool::new(false),
            denied: AtomicBool::new(false),
            thinking: AtomicBool::new(false),
            audio: AtomicBool::new(false),
        });

        // The writer owns stdin; `Shared::close_stdin` drops the sole sender,
        // which drains queued frames and closes stdin (EOF) so the child can
        // clean up subagents and background work before exiting.
        tokio::spawn(async move {
            while let Some(line) = out_rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
            stdin.shutdown().await.ok();
        });
        tokio::spawn(read_stderr(stderr, shared.clone()));
        tokio::spawn(read_frames(stdout, shared.clone(), tx.clone()));

        let init = shared
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    // Nothing offered: no file or terminal access through us.
                    // The agent uses its own tools, which is what the gate is
                    // in front of.
                    "clientCapabilities": {
                        "fs": {"readTextFile": false, "writeTextFile": false},
                        "terminal": false,
                    },
                    "clientInfo": {"name": "omatether", "version": env!("CARGO_PKG_VERSION")},
                }),
                STARTUP_TIMEOUT,
            )
            .await
            .with_context(|| format!("{agent} did not start an ACP session"))?;

        let cwd = config.cwd.to_string_lossy().to_string();
        // A file brief is already on the process. Grok's and agy's ride in
        // `_meta`, and only on the session that is being created.
        let meta = if profile.brief_is_a_file() {
            None
        } else {
            config
                .brief
                .as_deref()
                .filter(|text| !text.is_empty())
                .and_then(|brief| profile.brief_meta(brief))
        };
        let (session_id, session, resumed) =
            open_session(&shared, &init, &cwd, config.session_id.as_deref(), meta)
                .await
                .map_err(|e| anyhow!("{agent}: {e:#}{}", login_hint(&init, &e)))?;

        // The one gate fact ACP lets us read. Turned off if it is on, and a
        // session that will not turn it off does not start: a gate that is
        // claimed and not there is worse than an agent that admits it has none.
        if allow_all_on(&session) {
            shared
                .request(
                    "session/set_config_option",
                    json!({"sessionId": session_id, "configId": "allow_all", "value": "off"}),
                    STARTUP_TIMEOUT,
                )
                .await
                .map_err(|e| {
                    anyhow!("{agent} has allow-all on and would not turn it off: {e:#}")
                })?;
            tracing::info!(target: "omatether::acp", agent, "turned allow_all off");
        }

        let can_close = init
            .pointer("/agentCapabilities/sessionCapabilities/close")
            .is_some();
        shared
            .audio
            .store(advertises_audio(&init), Ordering::SeqCst);
        let (models, current, model_switch) = model_catalog(&session);
        let (efforts, current_effort, effort_config_id) = effort_catalog(&session);
        let mut this = Self {
            profile,
            shared,
            session_id: session_id.clone(),
            child,
            _job: job,
            can_close,
            models,
            model_switch,
            default_model: current.clone(),
            current_model: current.clone(),
            effort_config_id,
            efforts,
            default_effort: current_effort.clone(),
            current_effort,
        };

        // A model asked for earlier and accepted then. Not fatal if it is
        // refused now — the conversation is worth more than the setting, and
        // the reason goes to the chat.
        let mut model = current;
        if let Some(wanted) = &config.model
            && model.as_deref() != Some(wanted.as_str())
        {
            match this.switch_model(wanted).await {
                Ok(resolved) => model = resolved.or(Some(wanted.clone())),
                Err(e) => {
                    let _ = tx
                        .send(AgentEvent::Error {
                            message: format!("{agent} would not take model {wanted}: {e:#}"),
                        })
                        .await;
                }
            }
        }
        this.current_model = model.clone();

        if let Some(wanted_effort) = &config.effort
            && this.current_effort.as_deref() != Some(wanted_effort.as_str())
            && let Err(e) = this.switch_effort(wanted_effort).await
        {
            let _ = tx
                .send(AgentEvent::Error {
                    message: format!("{agent} would not take effort {wanted_effort}: {e:#}"),
                })
                .await;
        }

        if let Some(failed) = resumed.err() {
            let _ = tx
                .send(AgentEvent::Error {
                    message: format!(
                        "could not pick up the earlier {agent} conversation ({failed}); \
                         this is a new one"
                    ),
                })
                .await;
        }

        let _ = tx
            .send(AgentEvent::Ready {
                session_id,
                model,
                cwd: Some(cwd),
                tools: Vec::new(),
            })
            .await;

        Ok((this, rx))
    }

    /// Switch the model, returning what the agent says it now runs.
    async fn switch_model(&mut self, model: &str) -> Result<Option<String>> {
        let reply = match &self.model_switch {
            ModelSwitch::ConfigOption(id) => {
                self.shared
                    .request(
                        "session/set_config_option",
                        json!({"sessionId": self.session_id, "configId": id, "value": model}),
                        REQUEST_TIMEOUT,
                    )
                    .await?
            }
            ModelSwitch::SetModel => {
                self.shared
                    .request(
                        "session/set_model",
                        json!({"sessionId": self.session_id, "modelId": model}),
                        REQUEST_TIMEOUT,
                    )
                    .await?
            }
            ModelSwitch::None => {
                bail!("{} offered no way to change its model", self.profile.name())
            }
        };
        // set_config_option answers with the whole option set; set_model with
        // nothing. Either way, the catalog is refreshed where it can be.
        let (models, current, _) = model_catalog(&reply);
        if !models.is_empty() {
            self.models = models;
        }
        self.refresh_effort_from(&reply);
        self.current_model = current.clone().or_else(|| Some(model.to_string()));
        Ok(current)
    }

    fn refresh_effort_from(&mut self, reply: &Value) {
        if reply.get("configOptions").is_none() {
            return;
        }
        let (efforts, current, config_id) = effort_catalog(reply);
        self.effort_config_id = config_id;
        self.efforts = efforts;
        if self.default_effort.is_none() {
            self.default_effort = current.clone();
        }
        self.current_effort = current;
    }

    /// Switch the session's `thought_level` config option.
    async fn switch_effort(&mut self, effort: &str) -> Result<Option<String>> {
        let id = match &self.effort_config_id {
            Some(id) => id.clone(),
            None => bail!(
                "{} does not offer an effort option for this session",
                self.profile.name()
            ),
        };
        let reply = self
            .shared
            .request(
                "session/set_config_option",
                json!({"sessionId": self.session_id, "configId": id, "value": effort}),
                REQUEST_TIMEOUT,
            )
            .await?;
        self.refresh_effort_from(&reply);
        if self.current_effort.is_none() {
            self.current_effort = Some(effort.to_string());
        }
        Ok(self.current_effort.clone())
    }
}

/// Resume, load or start a session, in that order of preference.
///
/// Returns the session id, the session reply (where the model catalog is), and
/// whether a requested resume worked — a failure is the reason, reported
/// rather than silently starting over.
async fn open_session(
    shared: &Shared,
    init: &Value,
    cwd: &str,
    resume: Option<&str>,
    meta: Option<Value>,
) -> Result<(String, Value, std::result::Result<(), String>)> {
    let caps = init.get("agentCapabilities");
    let can_resume = caps
        .and_then(|c| c.pointer("/sessionCapabilities/resume"))
        .is_some();
    let can_load = caps
        .and_then(|c| c.get("loadSession"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut resumed = Ok(());
    if let Some(id) = resume {
        // No `_meta` here. Grok documents `rules` on `session/new` only, and
        // a session created with them keeps them; an unknown field on resume
        // can fail it and drop the conversation.
        let params = resume_session_params(id, cwd);
        let attempt = if can_resume {
            shared
                .request("session/resume", params, STARTUP_TIMEOUT)
                .await
        } else if can_load {
            // `load` replays the transcript as updates before it answers.
            shared.replaying.store(true, Ordering::SeqCst);
            let reply = shared
                .request("session/load", params, STARTUP_TIMEOUT)
                .await;
            shared.replaying.store(false, Ordering::SeqCst);
            reply
        } else {
            Err(anyhow!("this agent cannot resume a session"))
        };
        match attempt {
            Ok(reply) => return Ok((id.to_string(), reply, Ok(()))),
            Err(e) => resumed = Err(format!("{e:#}")),
        }
    }

    let reply = shared
        .request(
            "session/new",
            new_session_params(cwd, meta),
            STARTUP_TIMEOUT,
        )
        .await?;
    let id = reply
        .get("sessionId")
        .and_then(Value::as_str)
        .context("session/new answered without a sessionId")?
        .to_string();
    Ok((id, reply, resumed))
}

/// `session/resume` and `session/load`. Deliberately no `_meta`.
fn resume_session_params(id: &str, cwd: &str) -> Value {
    json!({"sessionId": id, "cwd": cwd, "mcpServers": []})
}

/// `session/new`. `meta`, when set, is the brief as [`Profile::brief_meta`]
/// spells it for this agent — for grok `_meta.rules`: extra rules
/// appended to the system prompt. Nothing else goes in `_meta` — `yoloMode`
/// and `autoMode` would approve tools without asking, and
/// `systemPromptOverride` would replace the prompt instead of appending.
fn new_session_params(cwd: &str, meta: Option<Value>) -> Value {
    let mut params = json!({"cwd": cwd, "mcpServers": []});
    if let Some(meta) = meta {
        params["_meta"] = meta;
    }
    params
}

/// "Authentication required" is the whole of copilot's answer before a login,
/// and the agent's `authMethods` say what to run. Worth adding, because the
/// reason is going to a phone, not a terminal where the next step is obvious.
fn login_hint(init: &Value, error: &anyhow::Error) -> String {
    if !format!("{error:#}").to_lowercase().contains("auth") {
        return String::new();
    }
    init.get("authMethods")
        .and_then(Value::as_array)
        .and_then(|methods| methods.first())
        .and_then(|m| m.get("description"))
        .and_then(Value::as_str)
        .map(|how| format!(" — {how} on that machine"))
        .unwrap_or_default()
}

/// The models a session reply offers, the current one, and how to switch.
///
/// Current ACP reports them as a `configOptions` entry of category `model`;
/// earlier versions as `models: {availableModels, currentModelId}`. Both are
/// read, the newer preferred.
fn model_catalog(reply: &Value) -> (Vec<String>, Option<String>, ModelSwitch) {
    if let Some(option) = reply
        .get("configOptions")
        .and_then(Value::as_array)
        .and_then(|options| {
            options
                .iter()
                .find(|o| o.get("category").and_then(Value::as_str) == Some("model"))
        })
    {
        let models = dedupe(
            option
                .get("options")
                .and_then(Value::as_array)
                .map(|list| {
                    list.iter()
                        .filter_map(|o| o.get("value").and_then(Value::as_str))
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default(),
        );
        let current = option
            .get("currentValue")
            .and_then(Value::as_str)
            .map(String::from);
        let id = option
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("model")
            .to_string();
        return (models, current, ModelSwitch::ConfigOption(id));
    }

    if let Some(state) = reply.get("models") {
        let models = dedupe(
            state
                .get("availableModels")
                .and_then(Value::as_array)
                .map(|list| {
                    list.iter()
                        .filter_map(|m| m.get("modelId").and_then(Value::as_str))
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default(),
        );
        let current = state
            .get("currentModelId")
            .and_then(Value::as_str)
            .map(String::from);
        return (models, current, ModelSwitch::SetModel);
    }

    (Vec::new(), None, ModelSwitch::None)
}

/// The reasoning/thinking effort option in `configOptions`, when the agent
/// exposes one (`category == "thought_level"`).
fn effort_catalog(reply: &Value) -> (Vec<String>, Option<String>, Option<String>) {
    let Some(option) = reply
        .get("configOptions")
        .and_then(Value::as_array)
        .and_then(|options| {
            options
                .iter()
                .find(|o| o.get("category").and_then(Value::as_str) == Some("thought_level"))
        })
    else {
        return (Vec::new(), None, None);
    };
    let efforts = dedupe(
        option
            .get("options")
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(|o| o.get("value").and_then(Value::as_str))
                    .map(String::from)
                    .collect()
            })
            .unwrap_or_default(),
    );
    let current = option
        .get("currentValue")
        .and_then(Value::as_str)
        .map(String::from);
    let id = option.get("id").and_then(Value::as_str).map(String::from);
    (efforts, current, id)
}

/// Copilot lists `auto` twice (copilot 1.0.114, an account offered only that).
fn dedupe(list: Vec<String>) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    list.into_iter()
        .filter(|m| seen.insert(m.clone()))
        .collect()
}

/// A session setting that would answer every question before it is asked:
/// copilot reports `allow_all` among its `configOptions`, and "on" there is
/// the gate gone with nothing in the protocol to say so. The id and the "on"
/// value are both read off a live copilot 1.0.114 session reply.
fn allow_all_on(reply: &Value) -> bool {
    reply
        .get("configOptions")
        .and_then(Value::as_array)
        .is_some_and(|options| {
            options.iter().any(|o| {
                o.get("id").and_then(Value::as_str) == Some("allow_all")
                    && o.get("currentValue").and_then(Value::as_str) == Some("on")
            })
        })
}

/// Write the brief where the agent will read it: a 0600 file in a 0700
/// directory under the state dir, named by its content so threads that share
/// a brief share a file and nothing is rewritten under a running agent.
fn write_brief(profile: Profile, brief: &str) -> Result<Brief> {
    let digest = ring::digest::digest(&ring::digest::SHA256, brief.as_bytes());
    let hex: String = digest.as_ref()[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let root = crate::dirs_state_home()
        .join("omatether/brief")
        .join(hex)
        .join(profile.name());
    let (relative, text) = profile.brief_layout(brief).ok_or_else(|| {
        anyhow!(
            "{} takes its brief on the session, not as a file",
            profile.name()
        )
    })?;
    let path = root.join(relative);
    let dir = path.parent().expect("a layout names a file");
    crate::platform::create_dir_private(dir)?;
    // Chmod what is already there, not just what is created — see Storage
    // in CLAUDE.md.
    for step in dir.ancestors().take_while(|d| d.starts_with(&root)) {
        crate::platform::tighten_dir(step)?;
    }

    if std::fs::read_to_string(&path).ok().as_deref() != Some(text.as_str()) {
        let tmp = dir.join(".brief.tmp");
        std::fs::write(&tmp, &text)?;
        crate::platform::tighten_file(&tmp)?;
        std::fs::rename(&tmp, &path)?;
    }
    Ok(Brief { root, file: path })
}

async fn read_stderr(stderr: tokio::process::ChildStderr, shared: Arc<Shared>) {
    let mut lines = crate::lines::Lines::new(stderr);
    while let Ok(Some(line)) = lines.next_line().await {
        tracing::info!(target: "omatether::acp", agent = shared.agent, "stderr: {line}");
        let mut tail = shared.stderr.lock().unwrap();
        if tail.len() == STDERR_TAIL {
            tail.pop_front();
        }
        tail.push_back(line);
    }
}

async fn read_frames(
    stdout: tokio::process::ChildStdout,
    shared: Arc<Shared>,
    tx: mpsc::Sender<AgentEvent>,
) {
    let mut lines = crate::lines::Lines::new(stdout);
    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        // A mise shim's activation line, or anything else that is not a
        // frame, goes to the log rather than into serde.
        if !trimmed.starts_with('{') {
            if !trimmed.is_empty() {
                tracing::info!(target: "omatether::acp", agent = shared.agent, "non-json line: {trimmed}");
            }
            continue;
        }
        let frame: Value = match serde_json::from_str(trimmed) {
            Ok(frame) => frame,
            Err(e) => {
                tracing::warn!(target: "omatether::acp", agent = shared.agent, "unparseable frame: {e}: {trimmed}");
                continue;
            }
        };
        for event in handle_frame(&shared, frame) {
            if tx.send(event).await.is_err() {
                return;
            }
        }
    }

    // The process is gone. Anyone awaiting a reply learns it from the dropped
    // sender; a running turn has to be told, or the chat waits forever.
    shared.alive.store(false, Ordering::SeqCst);
    let waiting: Vec<Waiting> = shared
        .waiting
        .lock()
        .unwrap()
        .drain()
        .map(|(_, w)| w)
        .collect();
    let turn_open = waiting.iter().any(|w| {
        matches!(
            w,
            Waiting::Prompt {
                silenced: false,
                ..
            }
        )
    });
    drop(waiting);
    shared.questions.lock().unwrap().clear();
    shared.busy.store(false, Ordering::SeqCst);
    if turn_open {
        let _ = tx
            .send(AgentEvent::TurnEnd {
                ok: false,
                detail: Some(format!(
                    "{} exited mid-turn{}",
                    shared.agent,
                    shared.stderr_tail()
                )),
            })
            .await;
    }
}

/// One frame in, zero or more events out — and any reply the frame needs.
fn handle_frame(shared: &Shared, frame: Value) -> Vec<AgentEvent> {
    let method = frame.get("method").and_then(Value::as_str);
    let id = frame.get("id").cloned();

    match (method, id) {
        // A reply to something we sent.
        (None, Some(id)) => {
            let Some(id) = id.as_u64() else {
                return vec![AgentEvent::Unknown { raw: frame }];
            };
            let Some(waiting) = shared.waiting.lock().unwrap().remove(&id) else {
                return Vec::new();
            };
            let outcome = match (frame.get("result"), frame.get("error")) {
                (_, Some(error)) => Err(rpc_error(error)),
                (Some(result), None) => Ok(result.clone()),
                (None, None) => Ok(Value::Null),
            };
            match waiting {
                Waiting::Reply(tx) => {
                    let _ = tx.send(outcome);
                    Vec::new()
                }
                Waiting::Prompt {
                    silenced,
                    done,
                    retry,
                } => {
                    if !silenced
                        && let Some(params) = retry
                        && frame.pointer("/error/code").and_then(Value::as_i64) == Some(-32602)
                    {
                        let reason = outcome.as_ref().err().cloned().unwrap_or_default();
                        match retry_as_text(shared, params, done) {
                            Ok(()) => {
                                tracing::warn!(
                                    target: "omatether::acp",
                                    agent = shared.agent,
                                    "audio refused, sent as a path instead: {reason}"
                                );
                                return Vec::new();
                            }
                            Err(e) => {
                                tracing::warn!(
                                    target: "omatether::acp",
                                    agent = shared.agent,
                                    "audio refused ({reason}), and the text retry failed: {e:#}"
                                );
                            }
                        }
                    } else {
                        for tx in done {
                            let _ = tx.send(());
                        }
                    }
                    if silenced {
                        return Vec::new();
                    }
                    shared.busy.store(false, Ordering::SeqCst);
                    shared.questions.lock().unwrap().clear();
                    shared.tools.lock().unwrap().clear();
                    let denied = shared.denied.swap(false, Ordering::SeqCst);
                    vec![turn_end(shared.agent, outcome, denied)]
                }
            }
        }

        // The agent asking us something.
        (Some(method), Some(rpc_id)) => match method {
            "session/request_permission" => {
                if shared.cancelling.load(Ordering::SeqCst) {
                    let _ = shared.send(json!({
                        "jsonrpc": "2.0",
                        "id": rpc_id,
                        "result": {"outcome": {"outcome": "cancelled"}},
                    }));
                    return Vec::new();
                }
                let params = frame.get("params").cloned().unwrap_or(Value::Null);
                let options = params
                    .get("options")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let call = params.get("toolCall").cloned().unwrap_or(Value::Null);
                // Fold in what earlier updates said about this call — the
                // request may carry only its id and a title.
                let merged = merge_tool(shared, &call);
                let (tool, input) = describe_tool(&merged);
                let request_id = format!("acp-{}", rpc_id);
                shared
                    .questions
                    .lock()
                    .unwrap()
                    .insert(request_id.clone(), Question { rpc_id, options });
                vec![AgentEvent::PermissionRequest {
                    request_id,
                    tool,
                    input,
                    suggestions: Value::Null,
                }]
            }
            // `fs/*` and `terminal/*`: not offered in `initialize`, so an
            // agent asking anyway is told no rather than left hanging.
            _ => {
                let _ = shared.send(json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": {"code": -32601, "message": format!("omatether does not provide {method}")},
                }));
                Vec::new()
            }
        },

        (Some("session/update"), None) => {
            if shared.replaying.load(Ordering::SeqCst) || shared.cancelling.load(Ordering::SeqCst) {
                return Vec::new();
            }
            let update = frame
                .pointer("/params/update")
                .cloned()
                .unwrap_or(Value::Null);
            normalize_update(shared, update)
        }

        _ => vec![AgentEvent::Unknown { raw: frame }],
    }
}

/// Whether `initialize` advertised audio in prompts: `true` in ACP v1, an
/// object (`{}` is supported) in v2. Absent or `false` is no.
fn advertises_audio(init: &Value) -> bool {
    match init.pointer("/agentCapabilities/promptCapabilities/audio") {
        Some(Value::Bool(on)) => *on,
        Some(Value::Object(_)) => true,
        _ => false,
    }
}

/// The mime an audio file is inlined as, or `None` when it stays a path.
///
/// An allowlist, not `audio/*`: agy takes an `audio/x-caf` block without
/// complaint and then drops it, so the model never hears it and there is no
/// error to fall back on. ogg, mpeg, wav and mp4 (m4a) were heard in a live
/// test; aac, flac and aiff are on Gemini's documented list.
pub fn inline_audio_mime(mime: &str) -> Option<&'static str> {
    let bare = mime.split(';').next().unwrap_or_default().trim();
    Some(match bare.to_ascii_lowercase().as_str() {
        "audio/ogg" | "audio/opus" => "audio/ogg",
        "audio/mpeg" | "audio/mp3" => "audio/mpeg",
        "audio/wav" | "audio/wave" | "audio/x-wav" | "audio/vnd.wave" => "audio/wav",
        "audio/mp4" | "audio/m4a" | "audio/x-m4a" => "audio/mp4",
        "audio/aac" | "audio/x-aac" => "audio/aac",
        "audio/flac" | "audio/x-flac" => "audio/flac",
        "audio/aiff" | "audio/x-aiff" => "audio/aiff",
        _ => return None,
    })
}

/// One file of a prompt to be sent as an `audio` block.
#[derive(Debug, Clone, PartialEq)]
struct Clip {
    /// Its index in [`Prompt::files`].
    index: usize,
    mime: &'static str,
    path: PathBuf,
}

/// The files of `prompt` that go in as audio: on disk, and of a mime on the
/// list. The inbox cap already keeps each one within agy's 20 MB limit;
/// anything over that is refused with `-32602` and retried as text.
fn audio_clips(prompt: &Prompt) -> Vec<Clip> {
    prompt
        .files
        .iter()
        .enumerate()
        .filter_map(|(index, file)| {
            let path = file.saved.as_ref().ok()?;
            Some(Clip {
                index,
                mime: inline_audio_mime(&file.mime)?,
                path: path.clone(),
            })
        })
        .collect()
}

/// The text line for a clip that is also in the prompt as audio. The path
/// stays, so the record reads right and an agent whose model cannot hear can
/// still point at it, or work from the file.
fn voice_note_line(file: &Attachment) -> String {
    let path = file
        .saved
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    format!(
        "[voice note, sent inline: {} — {} ({}, {}). If you cannot hear it, say so and name the file.]",
        file.name,
        path,
        file.mime,
        inbox::human(file.size)
    )
}

fn prompt_frame(id: u64, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": params})
}

/// The `session/prompt` content for `prompt` with `heard` (indices into its
/// files, with their base64 audio) inlined: one text block, then one `audio`
/// block per clip.
fn audio_content(prompt: &Prompt, heard: &[(usize, &'static str, String)]) -> Vec<Value> {
    let text = prompt.render(|index, file| {
        if heard.iter().any(|(i, _, _)| *i == index) {
            voice_note_line(file)
        } else {
            attachment_line(file)
        }
    });
    let mut content = vec![json!({"type": "text", "text": text})];
    content.extend(
        heard
            .iter()
            .map(|(_, mime, data)| json!({"type": "audio", "mimeType": mime, "data": data})),
    );
    content
}

/// Read and encode the clips, then send the prompt `id` already registered —
/// unless it was cancelled in the meantime, in which case nothing is sent and
/// the waiting `cancel()` is let go. A clip that cannot be read goes in as its
/// path.
async fn send_with_audio(
    shared: Arc<Shared>,
    id: u64,
    session_id: String,
    prompt: Prompt,
    clips: Vec<Clip>,
) {
    let encoded = tokio::task::spawn_blocking(move || {
        use base64::Engine as _;
        clips
            .into_iter()
            .filter_map(|clip| match std::fs::read(&clip.path) {
                Ok(bytes) => Some((
                    clip.index,
                    clip.mime,
                    base64::engine::general_purpose::STANDARD.encode(bytes),
                )),
                Err(e) => {
                    tracing::warn!(
                        target: "omatether::acp",
                        "reading {} to send as audio: {e}",
                        clip.path.display()
                    );
                    None
                }
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();

    let params = json!({
        "sessionId": session_id,
        "prompt": audio_content(&prompt, &encoded),
    });
    {
        let mut waiting = shared.waiting.lock().unwrap();
        match waiting.get_mut(&id) {
            Some(Waiting::Prompt {
                silenced: false,
                retry,
                ..
            }) => {
                if encoded.is_empty() {
                    // Nothing was inlined: this already is the text turn.
                    *retry = None;
                }
            }
            Some(Waiting::Prompt { silenced: true, .. }) => {
                // Cancelled before it went out: there is no reply to wait for.
                if let Some(Waiting::Prompt { done, .. }) = waiting.remove(&id) {
                    for tx in done {
                        let _ = tx.send(());
                    }
                }
                return;
            }
            // The process ended, and the reader has already closed the turn.
            _ => return,
        }
    }
    if let Err(e) = shared.send(prompt_frame(id, params)) {
        // The reader sees the process end and closes the turn.
        tracing::warn!(target: "omatether::acp", agent = shared.agent, "sending a prompt with audio: {e:#}");
    }
}

/// Send a turn whose audio was refused again, as text, under a new id that
/// inherits the original's waiters. The session stops claiming audio.
fn retry_as_text(shared: &Shared, params: Value, done: Vec<oneshot::Sender<()>>) -> Result<()> {
    shared.audio.store(false, Ordering::SeqCst);
    let id = shared.next_id.fetch_add(1, Ordering::SeqCst);
    shared.waiting.lock().unwrap().insert(
        id,
        Waiting::Prompt {
            silenced: false,
            done,
            retry: None,
        },
    );
    shared.send(prompt_frame(id, params)).inspect_err(|_| {
        shared.waiting.lock().unwrap().remove(&id);
    })
}

fn rpc_error(error: &Value) -> String {
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("unknown error");
    // `data` is where opencode says which model was not found; worth having
    // when it is a plain string, noise when it is a structure.
    match error.get("data").and_then(Value::as_str) {
        Some(data) if !data.is_empty() => format!("{message}: {data}"),
        _ => message.to_string(),
    }
}

/// The `session/prompt` reply, as the end of a turn.
pub fn turn_end(
    agent: &str,
    outcome: std::result::Result<Value, String>,
    denied: bool,
) -> AgentEvent {
    match outcome {
        Err(message) => AgentEvent::TurnEnd {
            ok: false,
            detail: Some(message),
        },
        Ok(result) => match result.get("stopReason").and_then(Value::as_str) {
            Some("end_turn") | None => AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
            Some("cancelled") if denied => AgentEvent::TurnEnd {
                ok: false,
                detail: Some(format!("{agent} stopped at the tool call that was denied")),
            },
            Some(reason) => AgentEvent::TurnEnd {
                ok: false,
                detail: Some(
                    match reason {
                        "max_tokens" => "the reply hit the model's token limit",
                        "max_turn_requests" => "the agent hit its limit on model requests",
                        "refusal" => "the model refused",
                        "cancelled" => "cancelled",
                        other => other,
                    }
                    .to_string(),
                ),
            },
        },
    }
}

/// One `session/update` notification into events.
fn normalize_update(shared: &Shared, update: Value) -> Vec<AgentEvent> {
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let was_thinking = shared
        .thinking
        .swap(kind == "agent_thought_chunk", Ordering::SeqCst);
    match kind {
        "agent_message_chunk" => match chunk_text(&update) {
            Some(text) => vec![AgentEvent::TextDelta { text }],
            None => Vec::new(),
        },
        "agent_thought_chunk" if was_thinking => Vec::new(),
        "agent_thought_chunk" => match chunk_text(&update) {
            Some(text) => vec![AgentEvent::Thinking { text }],
            None => Vec::new(),
        },
        "tool_call" | "tool_call_update" => {
            let merged = merge_tool(shared, &update);
            let status = merged
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("pending");
            // Announced once, as soon as there is something to say about it.
            // A bare `pending` is too early — opencode's first frame for a
            // shell call carries only the directory, and the command arrives
            // in the next. But waiting for `in_progress` is too late on
            // copilot, which never sends one: its calls go `pending` (with
            // the command) straight to `completed`, and a long command would
            // show nothing until it had finished.
            let says_something = merged
                .get("rawInput")
                .and_then(Value::as_object)
                .is_some_and(|input| input.keys().any(|k| k != "cwd" && k != "workdir"));
            if status == "pending" && !says_something {
                return Vec::new();
            }
            let id = merged
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            {
                let mut tools = shared.tools.lock().unwrap();
                let state = tools.entry(id.clone()).or_default();
                if state.announced {
                    return Vec::new();
                }
                state.announced = true;
            }
            let (name, input) = describe_tool(&merged);
            vec![AgentEvent::ToolCall { id, name, input }]
        }
        // Known and deliberately not shown: echoes of our own prompt, the
        // agent's slash commands, plan and mode bookkeeping, token counts.
        "user_message_chunk"
        | "available_commands_update"
        | "config_option_update"
        | "current_mode_update"
        | "plan"
        | "usage_update"
        | "session_info_update" => Vec::new(),
        _ => vec![AgentEvent::Unknown { raw: update }],
    }
}

fn chunk_text(update: &Value) -> Option<String> {
    let content = update.get("content")?;
    if content.get("type").and_then(Value::as_str) != Some("text") {
        return None;
    }
    content
        .get("text")
        .and_then(Value::as_str)
        .map(String::from)
}

/// Fold a tool frame into what is known of that call, and return the result.
/// Later fields win; fields a frame leaves out are kept.
fn merge_tool(shared: &Shared, frame: &Value) -> Value {
    let Some(id) = frame.get("toolCallId").and_then(Value::as_str) else {
        return frame.clone();
    };
    let mut tools = shared.tools.lock().unwrap();
    let state = tools.entry(id.to_string()).or_default();
    if let Value::Object(fields) = frame {
        for (key, value) in fields {
            // `rawInput` is merged too: opencode's first frame has only `cwd`
            // in it, the next adds `command`.
            if key == "rawInput"
                && let (Some(Value::Object(old)), Value::Object(new)) =
                    (state.frame.get_mut("rawInput"), value)
            {
                for (k, v) in new {
                    old.insert(k.clone(), v.clone());
                }
                continue;
            }
            state.frame.insert(key.clone(), value.clone());
        }
    }
    Value::Object(state.frame.clone())
}

/// A tool call in the shared vocabulary: Claude's tool names, so the renderer
/// and [`crate::core`]'s gate list need no per-agent knowledge, and an input
/// that keeps every field the agent sent — a permission question shows it
/// whole — plus the one key [`crate::render::summarize`] looks for.
pub fn describe_tool(call: &Value) -> (String, Value) {
    let kind = call.get("kind").and_then(Value::as_str).unwrap_or("other");
    let title = call
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut input = match call.get("rawInput") {
        Some(Value::Object(map)) => map.clone(),
        _ => Map::new(),
    };
    let first = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| input.get(*k).and_then(Value::as_str).map(String::from))
    };
    let location = call
        .pointer("/locations/0/path")
        .and_then(Value::as_str)
        .map(String::from);

    let (name, key, value) = match kind {
        "execute" => (
            "Bash",
            "command",
            first(&["command", "cmd"]).or(Some(title.to_string())),
        ),
        "read" => (
            "Read",
            "file_path",
            first(&["filePath", "file_path", "path"]).or(location),
        ),
        "edit" => (
            "Edit",
            "file_path",
            first(&["filePath", "file_path", "path"]).or(location),
        ),
        "delete" => (
            "Delete",
            "file_path",
            first(&["filePath", "file_path", "path"]).or(location),
        ),
        "move" => (
            "Move",
            "file_path",
            first(&["filePath", "file_path", "path", "source"]).or(location),
        ),
        "search" => (
            "Grep",
            "pattern",
            first(&["pattern", "query"]).or(Some(title.to_string())),
        ),
        "fetch" => (
            "WebFetch",
            "url",
            first(&["url"]).or(Some(title.to_string())),
        ),
        _ => {
            let name = call
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .unwrap_or(if title.is_empty() { "tool" } else { title });
            return (name.to_string(), Value::Object(input));
        }
    };
    if let Some(value) = value.filter(|v| !v.is_empty()) {
        input.entry(key.to_string()).or_insert(json!(value));
    }
    (name.to_string(), Value::Object(input))
}

#[async_trait]
impl Agent for AcpSession {
    fn name(&self) -> &'static str {
        self.profile.name()
    }

    /// Questions come through `session/request_permission`, and each profile
    /// configures its agent to send them.
    fn gates_tools(&self) -> bool {
        true
    }

    fn is_busy(&self) -> bool {
        self.shared.busy.load(Ordering::SeqCst)
    }

    fn is_alive(&self) -> bool {
        self.shared.alive.load(Ordering::SeqCst)
    }

    fn has_active_tools(&self) -> bool {
        self.shared.has_active_tools()
    }

    async fn prompt(&mut self, prompt: &Prompt) -> Result<()> {
        if self.shared.busy.swap(true, Ordering::SeqCst) {
            bail!("a turn is already running — cancel it first");
        }
        self.shared.denied.store(false, Ordering::SeqCst);
        self.shared.tools.lock().unwrap().clear();
        let clips = if self.accepts_audio() {
            audio_clips(prompt)
        } else {
            Vec::new()
        };
        let text_params = json!({
            "sessionId": self.session_id,
            "prompt": [{"type": "text", "text": prompt.as_text()}],
        });
        let id = self.shared.next_id.fetch_add(1, Ordering::SeqCst);
        let audio = !clips.is_empty();
        self.shared.waiting.lock().unwrap().insert(
            id,
            Waiting::Prompt {
                silenced: false,
                done: Vec::new(),
                retry: audio.then(|| text_params.clone()),
            },
        );
        if audio {
            // Reading and encoding up to 20 MiB is not done while the core
            // waits. The turn is registered; the frame follows.
            let shared = self.shared.clone();
            let session_id = self.session_id.clone();
            let prompt = prompt.clone();
            tokio::spawn(send_with_audio(shared, id, session_id, prompt, clips));
            return Ok(());
        }
        let sent = self.shared.send(prompt_frame(id, text_params));
        if let Err(e) = sent {
            self.shared.waiting.lock().unwrap().remove(&id);
            self.shared.busy.store(false, Ordering::SeqCst);
            return Err(e);
        }
        Ok(())
    }

    fn accepts_audio(&self) -> bool {
        self.shared.audio.load(Ordering::SeqCst)
    }

    /// ACP has no field for a reason: a denial reaches the model as a
    /// rejected call, without the "why" that Claude would read back.
    async fn decide(&mut self, request_id: &str, decision: Decision) -> Result<()> {
        let Some(question) = self.shared.questions.lock().unwrap().remove(request_id) else {
            bail!("no open question {request_id}");
        };
        if matches!(decision, Decision::Deny { .. }) {
            self.shared.denied.store(true, Ordering::SeqCst);
        }
        let wanted: &[&str] = match decision {
            Decision::Allow { .. } => &["allow_once", "allow_always"],
            Decision::Deny { .. } => &["reject_once", "reject_always"],
        };
        let option = wanted
            .iter()
            .find_map(|kind| {
                question
                    .options
                    .iter()
                    .find(|o| o.get("kind").and_then(Value::as_str) == Some(kind))
            })
            .and_then(|o| o.get("optionId").cloned());
        let outcome = match option {
            Some(option_id) => json!({"outcome": "selected", "optionId": option_id}),
            // No option of the kind asked for. Withdrawing the question is the
            // only answer that cannot be read as consent.
            None => json!({"outcome": "cancelled"}),
        };
        self.shared.send(json!({
            "jsonrpc": "2.0",
            "id": question.rpc_id,
            "result": {"outcome": outcome},
        }))
    }

    async fn set_model(&mut self, model: Option<&str>) -> Result<Option<String>> {
        let target = match model
            .map(String::from)
            .or_else(|| self.default_model.clone())
        {
            Some(target) => target,
            None => bail!(
                "{} did not say which model it started on",
                self.profile.name()
            ),
        };
        self.switch_model(&target).await
    }

    fn current_model(&self) -> Option<String> {
        self.current_model.clone()
    }

    fn models(&self) -> Vec<String> {
        self.models.clone()
    }

    async fn set_effort(&mut self, effort: Option<&str>) -> Result<Option<String>> {
        let target = match effort
            .map(String::from)
            .or_else(|| self.default_effort.clone())
        {
            Some(target) => target,
            None => bail!(
                "{} does not offer an effort option for this session",
                self.profile.name()
            ),
        };
        self.switch_effort(&target).await
    }

    fn current_effort(&self) -> Option<String> {
        self.current_effort.clone()
    }

    fn efforts(&self) -> Vec<String> {
        self.efforts.clone()
    }

    async fn cancel(&mut self) -> Result<()> {
        let was_busy = self.shared.busy.swap(false, Ordering::SeqCst);
        // The protocol requires open questions be answered `cancelled` once a
        // turn is called off.
        let questions: Vec<Question> = self
            .shared
            .questions
            .lock()
            .unwrap()
            .drain()
            .map(|(_, q)| q)
            .collect();
        let had_active_tools = self.shared.has_active_tools();
        self.shared.tools.lock().unwrap().clear();
        if !was_busy && questions.is_empty() && !had_active_tools {
            return Ok(());
        }
        self.shared.cancelling.store(true, Ordering::SeqCst);
        let _cancelling = FlagGuard(&self.shared.cancelling);
        for question in questions {
            let _ = self.shared.send(json!({
                "jsonrpc": "2.0",
                "id": question.rpc_id,
                "result": {"outcome": {"outcome": "cancelled"}},
            }));
        }
        // The turn's own reply still comes, `stopReason: "cancelled"`, and the
        // agent will reject a follow-up `session/prompt` until it has finished
        // winding that turn down. Mark it silenced and wait briefly for its
        // reply so an immediate "Interrupt & send now" does not race it.
        let mut wait_done = Vec::new();
        for waiting in self.shared.waiting.lock().unwrap().values_mut() {
            if let Waiting::Prompt { silenced, done, .. } = waiting {
                *silenced = true;
                let (tx, rx) = oneshot::channel();
                done.push(tx);
                wait_done.push(rx);
            }
        }
        self.shared
            .notify("session/cancel", json!({"sessionId": self.session_id}))?;
        if !wait_done.is_empty() {
            let drain = async {
                for rx in wait_done {
                    let _ = rx.await;
                }
            };
            if tokio::time::timeout(CANCEL_TIMEOUT, drain).await.is_err() {
                tracing::warn!(
                    target: "omatether::acp",
                    agent = self.profile.name(),
                    "session/cancel did not finish within {}s",
                    CANCEL_TIMEOUT.as_secs()
                );
            }
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.cancel().await.ok();
        // Politely close the session (when supported — `agy acp` advertises
        // `sessionCapabilities.close` and preserves disk state for resume) and
        // close stdin so the child can tear down subagents/workspaces cleanly
        // before falling back to SIGKILL.
        if self.can_close {
            let _ = self
                .shared
                .request(
                    "session/close",
                    json!({"sessionId": self.session_id}),
                    SHUTDOWN_CLOSE_TIMEOUT,
                )
                .await;
        }
        self.shared.close_stdin();
        match tokio::time::timeout(SHUTDOWN_TIMEOUT, self.child.wait()).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                tracing::warn!(
                    target: "omatether::acp",
                    agent = self.profile.name(),
                    "waiting for exit: {e}"
                );
            }
            Err(_) => {
                tracing::warn!(
                    target: "omatether::acp",
                    agent = self.profile.name(),
                    "did not exit in {}s, killing",
                    SHUTDOWN_TIMEOUT.as_secs()
                );
                self.child.kill().await.ok();
            }
        }
        Ok(())
    }
}

/// The models opencode, grok and agy will take — plus their configured default
/// model when the CLI or settings report one — without starting an ACP session.
/// Copilot has no such command, so its catalog comes with a session.
pub async fn probe_models(
    profile: Profile,
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> Result<ModelCatalog> {
    let current_effort = requested_effort.map(String::from);
    match profile {
        Profile::Opencode => {
            let mut list_cmd = crate::platform::tokio_command("opencode");
            list_cmd.arg("models").current_dir(cwd).kill_on_drop(true);
            let list_fut = tokio::time::timeout(Duration::from_secs(20), list_cmd.output());

            let cfg_fut = async {
                if requested_model.is_some() {
                    return None;
                }
                opencode_config_model(cwd, Duration::from_secs(10)).await
            };

            let (list_res, cfg_model) = tokio::join!(list_fut, cfg_fut);
            let output = match list_res {
                Ok(output) => output.context("running `opencode models`")?,
                Err(_) => bail!("`opencode models` did not answer within 20s"),
            };
            if !output.status.success() {
                bail!(
                    "`opencode models` exited {}: {}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            Ok(ModelCatalog {
                current: requested_model.map(String::from).or(cfg_model),
                models: parse_model_lines(&String::from_utf8_lossy(&output.stdout)),
                current_effort,
                efforts: Vec::new(),
            })
        }
        Profile::Grok => {
            let mut command = crate::platform::tokio_command("grok");
            command.arg("models").current_dir(cwd).kill_on_drop(true);
            let output = match tokio::time::timeout(Duration::from_secs(20), command.output()).await
            {
                Ok(output) => output.context("running `grok models`")?,
                Err(_) => bail!("`grok models` did not answer within 20s"),
            };
            if !output.status.success() {
                bail!(
                    "`grok models` exited {}: {}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            let mut catalog = parse_grok_catalog(&String::from_utf8_lossy(&output.stdout));
            if let Some(req) = requested_model {
                catalog.current = Some(req.to_string());
            }
            catalog.current_effort = current_effort;
            Ok(catalog)
        }
        Profile::Agy => {
            let mut command = crate::platform::tokio_command("agy");
            command.arg("models").current_dir(cwd).kill_on_drop(true);
            let output = match tokio::time::timeout(Duration::from_secs(20), command.output()).await
            {
                Ok(output) => output.context("running `agy models`")?,
                Err(_) => bail!("`agy models` did not answer within 20s"),
            };
            if !output.status.success() {
                bail!(
                    "`agy models` exited {}: {}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            let entries = parse_agy_entries(&String::from_utf8_lossy(&output.stdout));
            let current = requested_model
                .map(|req| resolve_agy_model(&entries, req))
                .or_else(|| {
                    let home = crate::platform::home_dir();
                    agy_configured_model(home.as_deref())
                        .map(|raw| resolve_agy_model(&entries, &raw))
                });
            Ok(ModelCatalog {
                current,
                models: entries.into_iter().map(|(id, _)| id).collect(),
                current_effort,
                efforts: Vec::new(),
            })
        }
        Profile::Copilot => bail!(
            "copilot's model list comes with a live session — send it a message \
             first, and /model will show it"
        ),
    }
}

/// Fast default-model lookup for `/new` without starting an ACP session.
pub async fn probe_defaults(
    profile: Profile,
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> ActiveDefaults {
    let model = if let Some(req) = requested_model {
        Some(req.to_string())
    } else {
        match profile {
            Profile::Opencode => opencode_config_model(cwd, Duration::from_secs(5)).await,
            Profile::Grok => {
                let mut command = crate::platform::tokio_command("grok");
                command.arg("models").current_dir(cwd).kill_on_drop(true);
                match tokio::time::timeout(Duration::from_secs(5), command.output()).await {
                    Ok(Ok(output)) if output.status.success() => {
                        parse_grok_catalog(&String::from_utf8_lossy(&output.stdout)).current
                    }
                    _ => None,
                }
            }
            Profile::Agy => {
                let home = crate::platform::home_dir();
                if let Some(raw) = agy_configured_model(home.as_deref()) {
                    if !raw.contains(char::is_whitespace) {
                        Some(raw)
                    } else {
                        let mut command = crate::platform::tokio_command("agy");
                        command.arg("models").current_dir(cwd).kill_on_drop(true);
                        if let Ok(Ok(output)) =
                            tokio::time::timeout(Duration::from_secs(5), command.output()).await
                        {
                            if output.status.success() {
                                let entries =
                                    parse_agy_entries(&String::from_utf8_lossy(&output.stdout));
                                Some(resolve_agy_model(&entries, &raw))
                            } else {
                                Some(raw)
                            }
                        } else {
                            Some(raw)
                        }
                    }
                } else {
                    None
                }
            }
            Profile::Copilot => {
                let home = crate::platform::home_dir();
                copilot_configured_model(home.as_deref())
            }
        }
    };
    ActiveDefaults {
        model,
        effort: requested_effort.map(String::from),
    }
}

async fn opencode_config_model(cwd: &Path, timeout: Duration) -> Option<String> {
    let mut command = crate::platform::tokio_command("opencode");
    command
        .args(["debug", "config"])
        .current_dir(cwd)
        .kill_on_drop(true);
    let output = tokio::time::timeout(timeout, command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    parse_opencode_config_model(&String::from_utf8_lossy(&output.stdout))
}

/// Extract the active default model from `opencode debug config` JSON output.
/// Handles both object (`{"providerID": "p", "model": "m"}`) and string
/// (`"p/m"`) shapes across merged config documents.
pub fn parse_opencode_config_model(out: &str) -> Option<String> {
    let start = out.find(['[', '{'])?;
    let parsed: Value = serde_json::from_str(&out[start..]).ok()?;
    let extract = |obj: &Value| -> Option<String> {
        let model = obj.get("model")?;
        if let Some(s) = model.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(s.to_string());
        }
        let provider = model
            .get("providerID")
            .or_else(|| model.get("provider"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let id = model
            .get("model")
            .or_else(|| model.get("modelID"))
            .or_else(|| model.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        Some(match provider {
            Some(p) => format!("{p}/{id}"),
            None => id.to_string(),
        })
    };

    if let Some(list) = parsed.as_array() {
        let mut found = None;
        for entry in list {
            if let Some(model) = entry
                .get("info")
                .and_then(extract)
                .or_else(|| extract(entry))
            {
                found = Some(model);
            }
        }
        return found;
    }
    extract(&parsed)
}

fn agy_configured_model(home: Option<&Path>) -> Option<String> {
    let path = home?.join(".gemini/antigravity-cli/settings.json");
    let raw = std::fs::read_to_string(path).ok()?;
    let parsed: Value = serde_json::from_str(&raw).ok()?;
    parsed
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn copilot_configured_model(home: Option<&Path>) -> Option<String> {
    let path = home?.join(".copilot/config.json");
    let raw = std::fs::read_to_string(path).ok()?;
    let parsed: Value = serde_json::from_str(&raw).ok()?;
    parsed
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

/// `provider/model`, one per line. Anything with a space in it is not a model
/// name — the mise shim's activation line, most likely.
pub fn parse_model_lines(out: &str) -> Vec<String> {
    out.lines()
        .map(str::trim)
        .filter(|line| line.contains('/') && !line.contains(char::is_whitespace))
        .map(String::from)
        .collect()
}

/// `agy models`: `<id>\t<display name>` per line, after a "Fetching…" line.
fn parse_agy_entries(out: &str) -> Vec<(String, String)> {
    out.lines()
        .filter_map(|line| {
            let (id, name) = line.split_once('\t')?;
            let id = id.trim();
            (!id.is_empty() && !id.contains(char::is_whitespace))
                .then(|| (id.to_string(), name.trim().to_string()))
        })
        .collect()
}

fn resolve_agy_model(entries: &[(String, String)], raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some((id, _)) = entries
        .iter()
        .find(|(id, name)| id == trimmed || name.eq_ignore_ascii_case(trimmed))
    {
        return id.clone();
    }
    trimmed.to_string()
}

/// `agy models`: `<id>\t<display name>` per line, after a "Fetching…" line.
/// Every id it lists is one `session/set_config_option` takes — the effort
/// suffix (`claude-opus-5-5-high`) as well as the base the session reports.
#[cfg(test)]
pub fn parse_agy_models(out: &str) -> Vec<String> {
    parse_agy_entries(out)
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

/// Parse both the default model and full model list from `grok models`.
pub fn parse_grok_catalog(out: &str) -> ModelCatalog {
    let mut current = None;
    let mut models = Vec::new();
    for raw in out.lines() {
        let line = raw.trim();
        if let Some(rest) = line.strip_prefix("Default model:") {
            let name = rest.trim();
            if !name.is_empty() && !name.contains(char::is_whitespace) {
                current = Some(name.to_string());
            }
            continue;
        }
        let Some(rest) = line.strip_prefix("* ").or_else(|| line.strip_prefix("- ")) else {
            continue;
        };
        let rest = rest.trim();
        let is_default = line.starts_with("* ") || rest.ends_with(" (default)");
        let name = rest.strip_suffix(" (default)").unwrap_or(rest).trim();
        if name.is_empty() || name.contains(char::is_whitespace) {
            continue;
        }
        if is_default && current.is_none() {
            current = Some(name.to_string());
        }
        models.push(name.to_string());
    }
    ModelCatalog {
        current,
        models,
        current_effort: None,
        efforts: Vec::new(),
    }
}

/// A model line from `grok models`: `* grok-4.7 (default)` or `- grok-4.6`.
/// The login prose and a mise activation line are neither, so this does not
/// assume the payload is line one. `(default)` is a marker, not part of the id.
#[cfg(test)]
pub fn parse_grok_models(out: &str) -> Vec<String> {
    parse_grok_catalog(out).models
}

/// A session as `session/list` reports it.
#[derive(Debug, Clone, PartialEq)]
pub struct Listed {
    pub id: String,
    pub cwd: PathBuf,
    pub title: Option<String>,
    /// `updatedAt`, as the agent wrote it (RFC 3339).
    pub updated: Option<String>,
}

/// How many `session/list` pages are read. The order within a page is the
/// agent's own (agy's is not newest first), so the caller sorts.
const LIST_PAGES: usize = 3;

/// Every session the agent keeps, from `session/list`, for `/resume`.
///
/// A process of its own, started and killed here: nothing is created, and
/// no `session/*` call that opens one is made. The four agents this drives
/// advertise `sessionCapabilities.list` (opencode 2.3, copilot 1.0, grok
/// 1.0, agy 1.5, checked 2026-12-10) and list across directories, not just
/// the one the process runs in. One that does not advertise it lists
/// nothing rather than failing.
pub async fn list_sessions(agent: &str, timeout: Duration) -> Result<Vec<Listed>> {
    let profile = Profile::for_agent(agent).with_context(|| format!("{agent} is not ACP"))?;
    let (program, args) = profile.command();
    let mut command = crate::platform::tokio_command(program);
    command
        .args(args)
        .current_dir(crate::platform::home_dir().unwrap_or_else(std::env::temp_dir))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    for var in crate::claude::INHERITED_SESSION_VARS {
        command.env_remove(var);
    }
    let mut child = command
        .spawn()
        .with_context(|| format!("spawning `{program}` — is it on PATH?"))?;
    let mut stdin = child.stdin.take().expect("stdin was piped");
    let mut lines = crate::lines::Lines::new(child.stdout.take().expect("stdout was piped"));

    let exchange = async {
        let mut next = 0u64;
        let mut call = |method: &str, params: Value| {
            next += 1;
            (
                next,
                json!({"jsonrpc": "2.0", "id": next, "method": method, "params": params}),
            )
        };
        let (id, frame) = call(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {
                    "fs": {"readTextFile": false, "writeTextFile": false},
                    "terminal": false,
                },
                "clientInfo": {"name": "omatether", "version": env!("CARGO_PKG_VERSION")},
            }),
        );
        let init = exchange_one(&mut stdin, &mut lines, id, &frame).await?;
        if init
            .pointer("/agentCapabilities/sessionCapabilities/list")
            .is_none()
        {
            return Ok(Vec::new());
        }
        let mut found = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..LIST_PAGES {
            let params = match &cursor {
                Some(c) => json!({"cursor": c}),
                None => json!({}),
            };
            let (id, frame) = call("session/list", params);
            let page = exchange_one(&mut stdin, &mut lines, id, &frame).await?;
            found.extend(parse_session_list(&page));
            cursor = page
                .get("nextCursor")
                .and_then(Value::as_str)
                .filter(|c| !c.is_empty())
                .map(str::to_string);
            if cursor.is_none() {
                break;
            }
        }
        Ok(found)
    };
    let result = tokio::time::timeout(timeout, exchange)
        .await
        .unwrap_or_else(|_| Err(anyhow!("{agent} did not list its sessions in time")));
    child.start_kill().ok();
    result
}

/// Send one request and wait for its answer, passing over whatever else
/// the agent writes first.
async fn exchange_one(
    stdin: &mut tokio::process::ChildStdin,
    lines: &mut crate::lines::Lines<tokio::process::ChildStdout>,
    id: u64,
    frame: &Value,
) -> Result<Value> {
    stdin.write_all(format!("{frame}\n").as_bytes()).await?;
    stdin.flush().await?;
    while let Some(line) = lines.next_line().await? {
        let Ok(reply) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if reply.get("id").and_then(Value::as_u64) != Some(id) || reply.get("method").is_some() {
            continue;
        }
        if let Some(error) = reply.get("error") {
            bail!(
                "{}",
                error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("refused")
            );
        }
        return Ok(reply.get("result").cloned().unwrap_or(Value::Null));
    }
    bail!("the agent exited before answering")
}

/// The sessions in one `session/list` result. One without an id or a
/// directory is passed over.
fn parse_session_list(result: &Value) -> Vec<Listed> {
    let Some(sessions) = result.get("sessions").and_then(Value::as_array) else {
        return Vec::new();
    };
    sessions
        .iter()
        .filter_map(|s| {
            let text = |field: &str| {
                s.get(field)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                    .map(str::to_string)
            };
            Some(Listed {
                id: text("sessionId")?,
                cwd: PathBuf::from(text("cwd")?),
                title: text("title"),
                updated: text("updatedAt"),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idle_shared(out: Option<mpsc::UnboundedSender<String>>) -> Shared {
        Shared {
            agent: "test",
            out: Mutex::new(out),
            next_id: AtomicU64::new(1),
            waiting: Mutex::new(HashMap::new()),
            questions: Mutex::new(HashMap::new()),
            busy: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            cancelling: AtomicBool::new(false),
            tools: Mutex::new(HashMap::new()),
            stderr: Mutex::new(VecDeque::new()),
            replaying: AtomicBool::new(false),
            denied: AtomicBool::new(false),
            thinking: AtomicBool::new(false),
            audio: AtomicBool::new(false),
        }
    }

    #[tokio::test]
    async fn a_request_that_never_went_out_leaves_no_reply_slot() {
        let shared = idle_shared(None);
        let sent = shared
            .request("initialize", json!({}), Duration::from_secs(1))
            .await;
        assert!(sent.is_err());
        assert!(shared.waiting.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_abandoned_request_leaves_no_reply_slot() {
        let (out, _rx) = mpsc::unbounded_channel();
        let shared = idle_shared(Some(out));
        let asked = shared.request("initialize", json!({}), Duration::from_secs(60));
        // The caller gives up before any answer: the future is dropped.
        assert!(
            tokio::time::timeout(Duration::from_millis(10), asked)
                .await
                .is_err()
        );
        assert!(shared.waiting.lock().unwrap().is_empty());
    }

    fn shared() -> (Arc<Shared>, mpsc::UnboundedReceiver<String>) {
        let (out, rx) = mpsc::unbounded_channel();
        (
            Arc::new(Shared {
                agent: "opencode",
                out: Mutex::new(Some(out)),
                next_id: AtomicU64::new(1),
                waiting: Mutex::new(HashMap::new()),
                questions: Mutex::new(HashMap::new()),
                busy: AtomicBool::new(false),
                alive: AtomicBool::new(true),
                cancelling: AtomicBool::new(false),
                tools: Mutex::new(HashMap::new()),
                stderr: Mutex::new(VecDeque::new()),
                replaying: AtomicBool::new(false),
                denied: AtomicBool::new(false),
                thinking: AtomicBool::new(false),
                audio: AtomicBool::new(false),
            }),
            rx,
        )
    }

    fn update(update: Value) -> Value {
        json!({"jsonrpc": "2.0", "method": "session/update",
               "params": {"sessionId": "ses_1", "update": update}})
    }

    // Frames below are trimmed from a live opencode 2.3.2 run.

    #[test]
    fn message_chunks_stream_and_thoughts_do_not_render_as_text() {
        let (s, _rx) = shared();
        let events = handle_frame(
            &s,
            update(json!({
            "sessionUpdate": "agent_message_chunk", "messageId": "m",
            "content": {"type": "text", "text": "I'll run the command"}})),
        );
        assert!(
            matches!(&events[..], [AgentEvent::TextDelta { text }] if text == "I'll run the command")
        );
        let events = handle_frame(
            &s,
            update(json!({
            "sessionUpdate": "agent_thought_chunk", "messageId": "m:reasoning:0",
            "content": {"type": "text", "text": "The output shows"}})),
        );
        assert!(matches!(&events[..], [AgentEvent::Thinking { .. }]));
        // The rest of the run adds nothing; a new run after text announces again.
        let thought = update(json!({"sessionUpdate": "agent_thought_chunk",
            "content": {"type": "text", "text": " one"}}));
        assert!(handle_frame(&s, thought.clone()).is_empty());
        handle_frame(
            &s,
            update(json!({"sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "x"}})),
        );
        assert_eq!(handle_frame(&s, thought).len(), 1);
    }

    #[test]
    fn a_tool_call_is_announced_once_with_the_command_it_ran() {
        let (s, _rx) = shared();
        // `pending` carries only the directory — too early to announce.
        let events = handle_frame(
            &s,
            update(json!({
            "sessionUpdate": "tool_call", "toolCallId": "t1", "name": "shell", "title": "shell",
            "kind": "execute", "status": "pending",
            "rawInput": {"cwd": "/w"}})),
        );
        assert!(events.is_empty());
        let events = handle_frame(
            &s,
            update(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "in_progress",
            "kind": "execute", "title": "ls -la",
            "rawInput": {"command": "ls -la", "workdir": "/w"}})),
        );
        match &events[..] {
            [AgentEvent::ToolCall { name, input, .. }] => {
                assert_eq!(name, "Bash");
                assert_eq!(input["command"], "ls -la");
                // Merged, not replaced: the field from the first frame is kept.
                assert_eq!(input["cwd"], "/w");
            }
            other => panic!("{other:?}"),
        }
        // The repeat and the completion say nothing new.
        for status in ["in_progress", "completed"] {
            let events = handle_frame(
                &s,
                update(json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": status})),
            );
            assert!(events.is_empty(), "{status}");
        }
    }

    #[test]
    fn a_pending_call_that_names_its_command_is_announced_at_once() {
        // Live copilot 1.0.114: no `in_progress` ever; `pending` then
        // `completed`, and the pending frame already has the command.
        let (s, _rx) = shared();
        let events = handle_frame(
            &s,
            update(json!({
            "sessionUpdate": "tool_call", "toolCallId": "c1", "title": "Create or update b.txt",
            "kind": "execute", "status": "pending",
            "rawInput": {"command": "touch b.txt", "description": "Create or update b.txt"}})),
        );
        assert!(
            matches!(&events[..], [AgentEvent::ToolCall { name, input, .. }]
            if name == "Bash" && input["command"] == "touch b.txt")
        );
        let events = handle_frame(
            &s,
            update(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed"})),
        );
        assert!(events.is_empty());
    }

    #[test]
    fn a_permission_request_is_a_question_and_the_answer_names_an_option() {
        let (s, mut rx) = shared();
        let events = handle_frame(
            &s,
            json!({
            "jsonrpc": "2.0", "id": 0, "method": "session/request_permission",
            "params": {"sessionId": "ses_1",
                "toolCall": {"toolCallId": "t2", "name": "shell", "title": "ls", "kind": "execute",
                             "status": "pending", "rawInput": {"command": "ls", "cwd": "/w"}},
                "options": [
                    {"optionId": "once", "kind": "allow_once", "name": "Allow once"},
                    {"optionId": "always", "kind": "allow_always", "name": "Always allow"},
                    {"optionId": "reject", "kind": "reject_once", "name": "Reject"}]}}),
        );
        let request_id = match &events[..] {
            [
                AgentEvent::PermissionRequest {
                    request_id,
                    tool,
                    input,
                    ..
                },
            ] => {
                assert_eq!(tool, "Bash");
                assert_eq!(input["command"], "ls");
                request_id.clone()
            }
            other => panic!("{other:?}"),
        };

        // Answer it through a session built around the same shared state.
        let question = s.questions.lock().unwrap().remove(&request_id).unwrap();
        assert_eq!(question.rpc_id, json!(0));
        let deny = ["reject_once", "reject_always"]
            .iter()
            .find_map(|k| question.options.iter().find(|o| o["kind"] == *k));
        assert_eq!(deny.unwrap()["optionId"], "reject");
        assert!(rx.try_recv().is_err(), "nothing is sent until decided");
    }

    #[test]
    fn the_prompt_reply_ends_the_turn_and_a_cancelled_one_ends_nothing() {
        let (s, _rx) = shared();
        s.busy.store(true, Ordering::SeqCst);
        s.waiting.lock().unwrap().insert(
            3,
            Waiting::Prompt {
                silenced: false,
                done: Vec::new(),
                retry: None,
            },
        );
        let events = handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 3,
            "result": {"stopReason": "end_turn", "usage": {}}}),
        );
        assert!(matches!(
            &events[..],
            [AgentEvent::TurnEnd { ok: true, .. }]
        ));
        assert!(!s.busy.load(Ordering::SeqCst));

        s.waiting.lock().unwrap().insert(
            4,
            Waiting::Prompt {
                silenced: true,
                done: Vec::new(),
                retry: None,
            },
        );
        let events = handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 4,
            "result": {"stopReason": "cancelled"}}),
        );
        assert!(
            events.is_empty(),
            "a late answer must not end the next turn"
        );
    }

    fn voice(name: &str, mime: &str, path: &Path) -> Attachment {
        Attachment {
            name: name.into(),
            mime: mime.into(),
            size: 7101,
            saved: Ok(path.to_path_buf()),
        }
    }

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("omatether-acp-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn audio_is_read_off_the_handshake_in_both_shapes() {
        // v1: a boolean. v2: an object, where `{}` means supported. agy 1.5.28
        // sends `true`; grok and copilot send `false`; opencode leaves it out.
        let caps =
            |audio: Value| json!({"agentCapabilities": {"promptCapabilities": {"audio": audio}}});
        assert!(advertises_audio(&caps(json!(true))));
        assert!(advertises_audio(&caps(json!({}))));
        assert!(!advertises_audio(&caps(json!(false))));
        assert!(!advertises_audio(
            &json!({"agentCapabilities": {"promptCapabilities": {"image": true}}})
        ));
        assert!(!advertises_audio(&json!({})));
    }

    #[test]
    fn only_listed_audio_is_inlined() {
        assert_eq!(inline_audio_mime("audio/ogg"), Some("audio/ogg"));
        assert_eq!(
            inline_audio_mime("audio/ogg; codecs=opus"),
            Some("audio/ogg")
        );
        assert_eq!(inline_audio_mime("audio/x-m4a"), Some("audio/mp4"));
        assert_eq!(inline_audio_mime("audio/mp3"), Some("audio/mpeg"));
        assert_eq!(inline_audio_mime("Audio/X-WAV"), Some("audio/wav"));
        // agy takes CAF and drops it without a word, so it must stay a path.
        assert_eq!(inline_audio_mime("audio/x-caf"), None);
        assert_eq!(inline_audio_mime("application/octet-stream"), None);
        assert_eq!(inline_audio_mime("image/png"), None);
    }

    #[test]
    fn a_voice_note_is_a_text_block_and_an_audio_block() {
        let prompt = Prompt {
            text: "what did I say?".into(),
            files: vec![
                voice("voice.ogg", "audio/ogg", Path::new("/in/voice.ogg")),
                voice("shot.png", "image/png", Path::new("/in/shot.png")),
            ],
        };
        let clips = audio_clips(&prompt);
        assert_eq!(clips.len(), 1, "the picture is not a clip");
        let content = audio_content(&prompt, &[(0, "audio/ogg", "AAAA".into())]);
        assert_eq!(content.len(), 2);
        let text = content[0]["text"].as_str().unwrap();
        assert!(
            text.starts_with(
                "what did I say?\n[voice note, sent inline: voice.ogg — /in/voice.ogg"
            ),
            "{text}"
        );
        assert!(text.contains("If you cannot hear it, say so"), "{text}");
        assert!(
            text.contains("[attachment: shot.png — /in/shot.png"),
            "{text}"
        );
        assert_eq!(
            content[1],
            json!({"type": "audio", "mimeType": "audio/ogg", "data": "AAAA"})
        );
    }

    #[tokio::test]
    async fn the_audio_frame_carries_the_bytes_and_keeps_the_text_turn_for_a_retry() {
        let dir = scratch("frame");
        let path = dir.join("voice.ogg");
        std::fs::write(&path, b"OggS-not-really").unwrap();
        let (s, mut rx) = shared();
        let prompt = Prompt {
            text: String::new(),
            files: vec![voice("voice.ogg", "audio/x-m4a", &path)],
        };
        s.waiting.lock().unwrap().insert(
            7,
            Waiting::Prompt {
                silenced: false,
                done: Vec::new(),
                retry: Some(json!({"sessionId": "s1", "prompt": [{"type": "text", "text": prompt.as_text()}]})),
            },
        );
        let clips = audio_clips(&prompt);
        send_with_audio(s.clone(), 7, "s1".into(), prompt, clips).await;

        let frame: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(frame["id"], 7);
        assert_eq!(frame["params"]["sessionId"], "s1");
        let content = frame["params"]["prompt"].as_array().unwrap();
        assert_eq!(content[1]["type"], "audio");
        assert_eq!(content[1]["mimeType"], "audio/mp4");
        use base64::Engine as _;
        assert_eq!(
            content[1]["data"],
            base64::engine::general_purpose::STANDARD.encode(b"OggS-not-really")
        );
        assert!(matches!(
            s.waiting.lock().unwrap().get(&7),
            Some(Waiting::Prompt { retry: Some(_), .. })
        ));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_clip_that_cannot_be_read_goes_in_as_its_path() {
        let (s, mut rx) = shared();
        let prompt = Prompt {
            text: "hi".into(),
            files: vec![voice(
                "voice.ogg",
                "audio/ogg",
                Path::new("/no/such/voice.ogg"),
            )],
        };
        s.waiting.lock().unwrap().insert(
            2,
            Waiting::Prompt {
                silenced: false,
                done: Vec::new(),
                retry: Some(json!({})),
            },
        );
        let clips = audio_clips(&prompt);
        send_with_audio(s.clone(), 2, "s1".into(), prompt, clips).await;

        let frame: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        let content = frame["params"]["prompt"].as_array().unwrap();
        assert_eq!(content.len(), 1, "no audio block: {content:?}");
        assert!(
            content[0]["text"]
                .as_str()
                .unwrap()
                .contains("[attachment: voice.ogg")
        );
        assert!(
            matches!(
                s.waiting.lock().unwrap().get(&2),
                Some(Waiting::Prompt { retry: None, .. })
            ),
            "nothing was inlined, so there is nothing to retry"
        );
    }

    #[tokio::test]
    async fn a_turn_cancelled_before_its_audio_went_out_sends_nothing() {
        let dir = scratch("cancel");
        let path = dir.join("voice.ogg");
        std::fs::write(&path, b"OggS").unwrap();
        let (s, mut rx) = shared();
        let (done_tx, done_rx) = oneshot::channel();
        s.waiting.lock().unwrap().insert(
            5,
            Waiting::Prompt {
                silenced: true,
                done: vec![done_tx],
                retry: Some(json!({})),
            },
        );
        let prompt = Prompt {
            text: String::new(),
            files: vec![voice("voice.ogg", "audio/ogg", &path)],
        };
        let clips = audio_clips(&prompt);
        send_with_audio(s.clone(), 5, "s1".into(), prompt, clips).await;

        assert!(rx.try_recv().is_err(), "a cancelled turn is not sent");
        assert!(s.waiting.lock().unwrap().is_empty());
        assert!(done_rx.await.is_ok(), "the waiting cancel is let go");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn refused_audio_is_sent_again_as_text_and_the_turn_goes_on() {
        // agy 1.5.28: `-32602` "media exceeds 20MB limit" or "unsupported
        // mimeType". The person still gets an answer, from the path.
        let (s, mut rx) = shared();
        s.busy.store(true, Ordering::SeqCst);
        s.audio.store(true, Ordering::SeqCst);
        let text = json!({"sessionId": "s1", "prompt": [{"type": "text", "text": "[attachment: voice.ogg]"}]});
        s.next_id.store(10, Ordering::SeqCst);
        s.waiting.lock().unwrap().insert(
            9,
            Waiting::Prompt {
                silenced: false,
                done: Vec::new(),
                retry: Some(text.clone()),
            },
        );
        let events = handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 9,
            "error": {"code": -32602, "message": "Invalid prompt: prompt[1]: audio: media exceeds 20MB limit"}}),
        );
        assert!(events.is_empty(), "the turn is not over: {events:?}");
        assert!(s.busy.load(Ordering::SeqCst));
        assert!(!s.audio.load(Ordering::SeqCst), "/status stops claiming it");

        let frame: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(frame["id"], 10);
        assert_eq!(frame["method"], "session/prompt");
        assert_eq!(frame["params"], text);

        // The retry's own reply ends the turn, and is not retried again.
        let events = handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 10, "error": {"code": -32602, "message": "no"}}),
        );
        assert!(matches!(
            &events[..],
            [AgentEvent::TurnEnd { ok: false, .. }]
        ));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn other_errors_on_an_audio_turn_end_it() {
        let (s, mut rx) = shared();
        s.busy.store(true, Ordering::SeqCst);
        s.waiting.lock().unwrap().insert(
            4,
            Waiting::Prompt {
                silenced: false,
                done: Vec::new(),
                retry: Some(json!({})),
            },
        );
        let events = handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 4, "error": {"code": -32603, "message": "internal"}}),
        );
        assert!(matches!(
            &events[..],
            [AgentEvent::TurnEnd { ok: false, .. }]
        ));
        assert!(rx.try_recv().is_err(), "no retry");
    }

    #[test]
    fn stop_reasons_other_than_end_turn_are_failures_with_a_reason() {
        assert!(matches!(
            turn_end("opencode", Ok(json!({"stopReason": "end_turn"})), false),
            AgentEvent::TurnEnd { ok: true, .. }
        ));
        match turn_end("opencode", Ok(json!({"stopReason": "max_tokens"})), false) {
            AgentEvent::TurnEnd {
                ok: false,
                detail: Some(d),
            } => assert!(d.contains("token")),
            other => panic!("{other:?}"),
        }
        // Live opencode 2.3.2: rejecting a call ends the turn as cancelled.
        match turn_end("opencode", Ok(json!({"stopReason": "cancelled"})), true) {
            AgentEvent::TurnEnd {
                ok: false,
                detail: Some(d),
            } => assert!(d.contains("denied"), "{d}"),
            other => panic!("{other:?}"),
        }
        match turn_end("opencode", Err("Authentication required".into()), false) {
            AgentEvent::TurnEnd {
                ok: false,
                detail: Some(d),
            } => assert_eq!(d, "Authentication required"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn updates_during_a_load_replay_are_swallowed() {
        let (s, _rx) = shared();
        s.replaying.store(true, Ordering::SeqCst);
        let events = handle_frame(
            &s,
            update(json!({
            "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "old"}})),
        );
        assert!(events.is_empty());
    }

    #[test]
    fn requests_we_did_not_offer_are_refused_not_ignored() {
        let (s, mut rx) = shared();
        handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 9, "method": "fs/read_text_file",
            "params": {"path": "/etc/passwd"}}),
        );
        let reply: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(reply["id"], 9);
        assert_eq!(reply["error"]["code"], -32601);
    }

    #[test]
    fn unknown_updates_are_surfaced() {
        let (s, _rx) = shared();
        let events = handle_frame(&s, update(json!({"sessionUpdate": "something_new"})));
        assert!(matches!(&events[..], [AgentEvent::Unknown { .. }]));
    }

    #[test]
    fn the_model_catalog_is_read_from_config_options_or_the_older_field() {
        let reply = json!({"sessionId": "s", "configOptions": [
            {"id": "mode", "category": "mode", "currentValue": "build", "options": []},
            {"id": "model", "category": "model", "type": "select",
             "currentValue": "opencode/big-pickle",
             "options": [{"value": "opencode/beam-free"}, {"value": "opencode/big-pickle"}]}]});
        let (models, current, switch) = model_catalog(&reply);
        assert_eq!(models, ["opencode/beam-free", "opencode/big-pickle"]);
        assert_eq!(current.as_deref(), Some("opencode/big-pickle"));
        assert_eq!(switch, ModelSwitch::ConfigOption("model".into()));

        let older = json!({"models": {"currentModelId": "gpt-5",
            "availableModels": [{"modelId": "gpt-5"}, {"modelId": "claude-sonnet-5"}]}});
        let (models, current, switch) = model_catalog(&older);
        assert_eq!(models, ["gpt-5", "claude-sonnet-5"]);
        assert_eq!(current.as_deref(), Some("gpt-5"));
        assert_eq!(switch, ModelSwitch::SetModel);

        assert_eq!(model_catalog(&json!({})).2, ModelSwitch::None);

        // Copilot's duplicated `auto`.
        let copilot = json!({"configOptions": [{"id": "model", "category": "model",
            "currentValue": "auto", "options": [{"value": "auto"}, {"value": "auto"}]}]});
        assert_eq!(model_catalog(&copilot).0, ["auto"]);
    }

    #[test]
    fn effort_catalog_reads_thought_level_config_option() {
        let grok = json!({"configOptions": [
            {"id": "model", "category": "model", "currentValue": "grok-4.7", "options": []},
            {"id": "reasoning_effort", "category": "thought_level", "currentValue": "high",
             "options": [{"value": "xhigh"}, {"value": "high"}, {"value": "medium"}, {"value": "low"}]}
        ]});
        let (efforts, current, id) = effort_catalog(&grok);
        assert_eq!(efforts, ["xhigh", "high", "medium", "low"]);
        assert_eq!(current.as_deref(), Some("high"));
        assert_eq!(id.as_deref(), Some("reasoning_effort"));

        let copilot = json!({"configOptions": [
            {"id": "model", "category": "model", "currentValue": "auto", "options": []}
        ]});
        assert_eq!(effort_catalog(&copilot), (Vec::new(), None, None));
    }

    #[test]
    fn copilot_gets_its_brief_where_it_applies_one() {
        let (path, text) = Profile::Copilot.brief_layout("Be brief.").unwrap();
        assert_eq!(path, ".github/instructions/omatether.instructions.md");
        assert!(text.starts_with("---\napplyTo: \"**\"\n---\n"));
        assert!(text.ends_with("Be brief."));
        assert_eq!(
            Profile::Opencode.brief_layout("Be brief.").unwrap().1,
            "Be brief."
        );
        // Grok's brief is `_meta.rules`, not a file under the state dir.
        assert!(Profile::Grok.brief_layout("Be brief.").is_none());
    }

    #[test]
    fn copilot_allow_all_is_noticed() {
        let reply = |value: &str| {
            json!({"configOptions": [
            {"id": "allow_all", "category": "other", "currentValue": value,
             "options": [{"value": "on"}, {"value": "off"}]}]})
        };
        assert!(allow_all_on(&reply("on")));
        assert!(!allow_all_on(&reply("off")));
        assert!(!allow_all_on(&json!({})));
    }

    #[test]
    fn opencode_is_told_to_ask_and_keeps_the_operators_config() {
        let config: Value = serde_json::from_str(&opencode_config(
            Some(
                r#"{"model":"x/y","permission":{"bash":{"rm *":"deny"}},"instructions":["a.md"]}"#,
            ),
            Some(Path::new("/s/brief/AGENTS.md")),
        ))
        .unwrap();
        assert_eq!(config["permission"]["*"], "ask");
        assert_eq!(config["permission"]["bash"]["rm *"], "deny");
        assert_eq!(config["model"], "x/y");
        assert_eq!(
            config["instructions"],
            json!(["a.md", "/s/brief/AGENTS.md"])
        );

        let bare: Value = serde_json::from_str(&opencode_config(None, None)).unwrap();
        assert_eq!(bare, json!({"permission": {"*": "ask"}}));
        // Garbage in the operator's variable is not a reason to run ungated.
        let junk: Value = serde_json::from_str(&opencode_config(Some("not json"), None)).unwrap();
        assert_eq!(junk["permission"]["*"], "ask");
    }

    #[test]
    fn tools_map_onto_the_shared_vocabulary() {
        let (name, input) = describe_tool(&json!({"kind": "edit",
            "locations": [{"path": "/w/a.rs"}], "rawInput": {"oldString": "x"}}));
        assert_eq!(name, "Edit");
        assert_eq!(input["file_path"], "/w/a.rs");
        assert_eq!(input["oldString"], "x");
        let (name, _) =
            describe_tool(&json!({"kind": "other", "name": "todowrite", "title": "todo"}));
        assert_eq!(name, "todowrite");
        let (name, input) = describe_tool(&json!({"kind": "execute", "title": "ls"}));
        assert_eq!(
            (name.as_str(), input["command"].as_str()),
            ("Bash", Some("ls"))
        );
    }

    #[test]
    fn model_lines_skip_anything_that_is_not_a_name() {
        let out =
            "mise WARN  some activation noise/here\nopencode/beam-free\n\nopencode/big-pickle\n";
        assert_eq!(
            parse_model_lines(out),
            ["opencode/beam-free", "opencode/big-pickle"]
        );
    }

    #[test]
    fn agy_model_lines_keep_the_id_and_drop_the_prose() {
        // Captured from `agy models` on agy 1.5.25.
        let out = "Fetching available models...\n\
gemini-4-neon-high\tGemini 4 Neon (High)\n\
claude-opus-5-5-low\tClaude Opus 5.5 (Low)\n";
        assert_eq!(
            parse_agy_models(out),
            ["gemini-4-neon-high", "claude-opus-5-5-low"]
        );
    }

    #[test]
    fn grok_model_lines_keep_the_id_and_drop_the_prose() {
        // Captured from `grok models` on grok 1.0.92, plus the mise line that
        // lands on stdout ahead of it.
        let out = "\
mise WARN  activation noise
You are logged in with grok.com.
Default model: grok-4.7
Available models:
  * grok-4.7 (default)
  - grok-4.7-build-fast
  - grok-4.6
  - grok-4.5
";
        assert_eq!(
            parse_grok_models(out),
            ["grok-4.7", "grok-4.7-build-fast", "grok-4.6", "grok-4.5"]
        );
    }

    #[test]
    fn grok_is_started_in_ask_mode_off_any_leader() {
        let (program, args) = Profile::Grok.command();
        assert_eq!(program, "grok");
        assert_eq!(args, ["agent", "--no-leader", "stdio"]);
        assert!(
            args.iter()
                .all(|arg| !arg.contains("approve") && !arg.contains("yolo")),
            "{args:?}"
        );
    }

    #[test]
    fn grok_rules_ride_on_session_new_and_nowhere_else() {
        let params = new_session_params("/w", Profile::Grok.brief_meta("Be brief."));
        assert_eq!(params["cwd"], "/w");
        assert_eq!(params["mcpServers"], json!([]));
        assert_eq!(params["_meta"]["rules"], "Be brief.");
        assert!(params["_meta"].get("yoloMode").is_none());
        assert!(params["_meta"].get("autoMode").is_none());
        assert!(params["_meta"].get("systemPromptOverride").is_none());

        assert!(new_session_params("/w", None).get("_meta").is_none());

        // agy reads only its own namespace; `_meta.rules` and a bare
        // `_meta.systemPrompt` were accepted and ignored (agy 1.5.25).
        let agy = new_session_params("/w", Profile::Agy.brief_meta("Be brief."));
        assert_eq!(
            agy["_meta"]["antigravity"]["systemPrompt"]["append"],
            "Be brief."
        );
        assert!(agy["_meta"].get("rules").is_none());

        let resume = resume_session_params("ses", "/w");
        assert_eq!(resume["sessionId"], "ses");
        assert!(resume.get("_meta").is_none());
    }

    /// The brief, through this adapter's own spawn, against the real CLI.
    /// Spends a turn on each agent, so opt in:
    /// `cargo test -- --ignored live_brief`.
    #[tokio::test]
    #[ignore = "runs opencode, copilot and grok; spends a model turn on each"]
    async fn live_brief_is_obeyed() {
        for profile in [
            Profile::Opencode,
            Profile::Copilot,
            Profile::Grok,
            Profile::Agy,
        ] {
            let (mut session, mut events) = AcpSession::spawn(Config {
                profile,
                cwd: std::env::temp_dir(),
                session_id: None,
                model: None,
                effort: None,
                env: Vec::new(),
                brief: Some(
                    "Always end every reply with the single word PINEAPPLE on its own line.".into(),
                ),
            })
            .await
            .unwrap();
            session
                .prompt(&"Say hello in five words.".into())
                .await
                .unwrap();
            let mut reply = String::new();
            while let Some(event) = events.recv().await {
                match event {
                    AgentEvent::TextDelta { text } => reply.push_str(&text),
                    AgentEvent::TurnEnd { ok, detail } => {
                        assert!(ok, "{}: {detail:?}", profile.name());
                        break;
                    }
                    _ => {}
                }
            }
            session.shutdown().await.unwrap();
            assert!(reply.contains("PINEAPPLE"), "{}: {reply}", profile.name());
        }
    }

    /// A voice note through this adapter, against the real CLIs. Needs a short
    /// spoken clip: `OMATETHER_TEST_VOICE=/path/clip.ogg` (and optionally
    /// `OMATETHER_TEST_VOICE_SAYS=<a word it says>`), then
    /// `cargo test -- --ignored live_voice`.
    #[tokio::test]
    #[ignore = "runs agy and opencode; spends model turns"]
    async fn live_voice_note() {
        let Some(clip) = std::env::var_os("OMATETHER_TEST_VOICE").map(PathBuf::from) else {
            panic!("set OMATETHER_TEST_VOICE to a short spoken clip");
        };
        let says = std::env::var("OMATETHER_TEST_VOICE_SAYS").ok();
        let mime = match clip.extension().and_then(|e| e.to_str()) {
            Some("ogg") => "audio/ogg",
            Some("mp3") => "audio/mpeg",
            Some("m4a") => "audio/x-m4a",
            _ => "audio/wav",
        };
        let note = |path: &Path, mime: &str| Attachment {
            name: path.file_name().unwrap().to_string_lossy().into(),
            mime: mime.into(),
            size: std::fs::metadata(path).map(|m| m.len()).unwrap_or(0),
            saved: Ok(path.to_path_buf()),
        };
        let ask = |files| Prompt {
            text: "Transcribe this voice note word for word. Do not use any tools.".into(),
            files,
        };
        async fn turn(
            session: &mut AcpSession,
            events: &mut mpsc::Receiver<AgentEvent>,
            prompt: &Prompt,
        ) -> String {
            session.prompt(prompt).await.unwrap();
            let mut reply = String::new();
            while let Some(event) = events.recv().await {
                match event {
                    AgentEvent::TextDelta { text } => reply.push_str(&text),
                    AgentEvent::TurnEnd { ok, detail } => {
                        assert!(ok, "{detail:?}: {reply}");
                        break;
                    }
                    _ => {}
                }
            }
            reply
        }
        let spawn = |profile| {
            AcpSession::spawn(Config {
                profile,
                cwd: std::env::temp_dir(),
                session_id: None,
                model: None,
                effort: None,
                env: Vec::new(),
                brief: None,
            })
        };

        // agy hears it.
        let (mut session, mut events) = spawn(Profile::Agy).await.unwrap();
        assert!(session.accepts_audio(), "agy 1.5.27+ advertises audio");
        let reply = turn(&mut session, &mut events, &ask(vec![note(&clip, mime)])).await;
        eprintln!("agy heard: {reply}");
        if let Some(word) = &says {
            assert!(reply.contains(word.as_str()), "{reply}");
        }

        // Refused audio is sent again as the path, and the turn still answers.
        let dir = std::env::temp_dir().join(format!("omatether-live-voice-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let big = dir.join("big.wav");
        std::fs::write(&big, vec![0u8; 25_000_000]).unwrap();
        let reply = turn(
            &mut session,
            &mut events,
            &ask(vec![note(&big, "audio/wav")]),
        )
        .await;
        eprintln!("agy after -32602: {reply}");
        assert!(!session.accepts_audio(), "the session stops claiming audio");
        session.shutdown().await.unwrap();
        std::fs::remove_dir_all(&dir).ok();

        // opencode does not advertise audio: the clip is only a path.
        let (mut session, mut events) = spawn(Profile::Opencode).await.unwrap();
        assert!(!session.accepts_audio());
        let reply = turn(&mut session, &mut events, &ask(vec![note(&clip, mime)])).await;
        eprintln!("opencode: {reply}");
        session.shutdown().await.unwrap();
    }

    #[test]
    fn each_acp_agent_has_a_profile() {
        assert_eq!(Profile::for_agent("opencode"), Some(Profile::Opencode));
        assert_eq!(Profile::for_agent("copilot"), Some(Profile::Copilot));
        assert_eq!(Profile::for_agent("grok"), Some(Profile::Grok));
        assert_eq!(Profile::for_agent("agy"), Some(Profile::Agy));
        assert_eq!(Profile::for_agent("crush"), None);
    }

    #[test]
    fn close_stdin_drops_writer_sender_and_refuses_further_sends() {
        let (s, mut rx) = shared();
        s.send(json!({"ping": 1})).unwrap();
        assert!(rx.try_recv().is_ok());
        s.close_stdin();
        assert!(
            matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Disconnected)),
            "dropping the sole sender closes stdin"
        );
        assert!(s.send(json!({"ping": 2})).is_err());
    }

    #[test]
    fn active_tools_tracks_in_progress_until_terminal_status() {
        let (s, _rx) = shared();
        assert!(!s.has_active_tools());
        handle_frame(
            &s,
            update(json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "t1",
                "kind": "execute",
                "status": "in_progress",
                "rawInput": {"command": "sleep 5"}
            })),
        );
        assert!(s.has_active_tools());
        handle_frame(
            &s,
            update(json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "t1",
                "status": "completed"
            })),
        );
        assert!(!s.has_active_tools());
    }

    #[tokio::test]
    async fn graceful_shutdown_closes_session_and_exits_on_stdin_eof() {
        let dir = std::env::temp_dir().join(format!("om-acp-shutdown-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("closed.txt");

        // Minimal mock ACP child: records `session/close` and exits 0 on EOF.
        let python = if crate::platform::on_path("python3") {
            "python3"
        } else {
            "python"
        };
        let mut command = crate::platform::tokio_command(python);
        command
            .arg("-u")
            .arg("-c")
            .arg(
                r#"
import json, sys
marker = sys.argv[1]
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "session/close":
        with open(marker, "w") as f:
            f.write(msg["params"]["sessionId"])
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {}}), flush=True)
with open(marker, "a") as f:
    f.write(":eof")
"#,
            )
            .arg(&marker)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let (mut child, job) = crate::platform::spawn_tree(&mut command).unwrap();

        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
        let (tx, _rx) = mpsc::channel(16);
        let shared = Arc::new(Shared {
            agent: "agy",
            out: Mutex::new(Some(out_tx)),
            next_id: AtomicU64::new(1),
            waiting: Mutex::new(HashMap::new()),
            questions: Mutex::new(HashMap::new()),
            busy: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            cancelling: AtomicBool::new(false),
            tools: Mutex::new(HashMap::new()),
            stderr: Mutex::new(VecDeque::new()),
            replaying: AtomicBool::new(false),
            denied: AtomicBool::new(false),
            thinking: AtomicBool::new(false),
            audio: AtomicBool::new(false),
        });
        tokio::spawn(async move {
            while let Some(line) = out_rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
            stdin.shutdown().await.ok();
        });
        tokio::spawn(read_frames(stdout, shared.clone(), tx));

        let mut session = AcpSession {
            profile: Profile::Agy,
            shared,
            session_id: "ses_graceful".into(),
            child,
            _job: job,
            can_close: true,
            models: Vec::new(),
            model_switch: ModelSwitch::None,
            default_model: None,
            current_model: None,
            effort_config_id: None,
            efforts: Vec::new(),
            default_effort: None,
            current_effort: None,
        };

        session.shutdown().await.unwrap();
        let recorded = std::fs::read_to_string(&marker).unwrap();
        assert_eq!(recorded, "ses_graceful:eof");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opencode_debug_config_extracts_active_model() {
        let out = r#"mise ~/.config/mise/config.toml tools: opencode@2.4.5
[
  {"type":"document","path":"/home/u/.config/opencode/opencode.json","info":{"model":{"providerID":"llama-swap","model":"strata-qwen4-35b-a3b"}}},
  {"type":"directory","path":"/home/u/.config/opencode","info":{}}
]"#;
        assert_eq!(
            parse_opencode_config_model(out).as_deref(),
            Some("llama-swap/strata-qwen4-35b-a3b")
        );

        let string_shape = r#"[{"type":"document","info":{"model":"opencode/big-pickle"}}]"#;
        assert_eq!(
            parse_opencode_config_model(string_shape).as_deref(),
            Some("opencode/big-pickle")
        );
    }

    #[test]
    fn grok_models_extracts_default_and_list() {
        let out = "You are not authenticated.\n\nDefault model: grok-4.7\n\nAvailable models:\n  * grok-4.7 (default)\n  - grok-4.6\n";
        let catalog = parse_grok_catalog(out);
        assert_eq!(catalog.current.as_deref(), Some("grok-4.7"));
        assert_eq!(catalog.models, vec!["grok-4.7", "grok-4.6"]);
    }

    #[test]
    fn agy_display_name_resolves_to_model_id() {
        let entries = parse_agy_entries(
            "Fetching...\ngemini-4-neon-high\tGemini 4 Neon (High)\ngemini-4-neon-low\tGemini 4 Neon (Low)\n",
        );
        assert_eq!(
            resolve_agy_model(&entries, "Gemini 4 Neon (High)"),
            "gemini-4-neon-high"
        );
        assert_eq!(
            resolve_agy_model(&entries, "gemini-4-neon-low"),
            "gemini-4-neon-low"
        );
    }

    #[test]
    fn a_session_list_keeps_what_has_an_id_and_a_directory() {
        // Shapes from the four agents' own replies; grok's has no title.
        let page = json!({"sessions": [
            {"sessionId": "ses_1", "cwd": "/w", "title": "Fix it",
             "updatedAt": "2026-12-07T09:01:56.775Z"},
            {"sessionId": "01a2", "cwd": "/w",
             "updatedAt": "2026-12-07T09:01:22.393474961+00:00", "_meta": {}},
            {"sessionId": "no-dir", "title": "x"},
            {"cwd": "/no-id"},
        ]});
        let listed = parse_session_list(&page);
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].title.as_deref(), Some("Fix it"));
        assert_eq!(listed[1].title, None);
        assert_eq!(listed[1].cwd, PathBuf::from("/w"));
        assert!(parse_session_list(&json!({})).is_empty());
    }

    #[test]
    fn silenced_prompt_reply_does_not_clobber_newer_turn_state() {
        let (s, _rx) = shared();
        let (done_tx, mut done_rx) = oneshot::channel();
        s.waiting.lock().unwrap().insert(
            4,
            Waiting::Prompt {
                silenced: true,
                done: vec![done_tx],
                retry: None,
            },
        );
        // Simulate a newer turn already in flight with an active tool and open
        // permission question.
        s.busy.store(true, Ordering::SeqCst);
        s.questions.lock().unwrap().insert(
            "acp-9".into(),
            Question {
                rpc_id: json!(9),
                options: Vec::new(),
            },
        );
        s.tools
            .lock()
            .unwrap()
            .insert("t1".into(), ToolState::default());

        let events = handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 4, "result": {"stopReason": "cancelled"}}),
        );
        assert!(events.is_empty());
        assert!(done_rx.try_recv().is_ok(), "cancel waiter must be notified");
        assert!(s.busy.load(Ordering::SeqCst), "newer turn must stay busy");
        assert!(
            s.questions.lock().unwrap().contains_key("acp-9"),
            "newer turn's open question must not be cleared"
        );
        assert!(
            s.has_active_tools(),
            "newer turn's active tools must not be cleared"
        );
    }

    #[test]
    fn permission_and_updates_during_cancel_are_suppressed() {
        let (s, mut rx) = shared();
        s.cancelling.store(true, Ordering::SeqCst);

        let update_events = handle_frame(
            &s,
            update(json!({"sessionUpdate": "agent_message_chunk",
                          "content": {"type": "text", "text": "dying turn"}})),
        );
        assert!(update_events.is_empty());

        let perm_events = handle_frame(
            &s,
            json!({"jsonrpc": "2.0", "id": 77, "method": "session/request_permission",
                   "params": {"toolCall": {"toolCallId": "c1", "title": "Bash"},
                              "options": [{"optionId": "allow", "kind": "allow_once"}]}}),
        );
        assert!(perm_events.is_empty());
        assert!(s.questions.lock().unwrap().is_empty());
        let reply: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(reply["id"], 77);
        assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
    }

    #[tokio::test]
    async fn cancel_waits_for_prompt_reply_so_next_prompt_does_not_race() {
        // Mimic opencode / agy: reject a second `session/prompt` if it arrives
        // before `session/cancel` finishes winding down the first one.
        let python = if cfg!(unix) { "python3" } else { "python" };
        let mut command = crate::platform::tokio_command(python);
        command
            .arg("-u")
            .arg("-c")
            .arg(
                r#"
import json, sys, time

active_id = None
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "session/prompt":
        if active_id is not None:
            print(json.dumps({
                "jsonrpc": "2.0",
                "id": msg["id"],
                "error": {"code": -32603, "message": "Internal error", "data": "Session already has an active ACP prompt"},
            }), flush=True)
            continue
        text = msg["params"]["prompt"][0]["text"]
        if text == "first":
            active_id = msg["id"]
        else:
            print(json.dumps({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": "ses_race", "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "second answer"},
                }},
            }), flush=True)
            print(json.dumps({
                "jsonrpc": "2.0",
                "id": msg["id"],
                "result": {"stopReason": "end_turn"},
            }), flush=True)
    elif method == "session/cancel" and active_id is not None:
        time.sleep(0.05)
        # Trailing update from the dying turn — must be suppressed.
        print(json.dumps({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "ses_race", "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "stale from first"},
            }},
        }), flush=True)
        print(json.dumps({
            "jsonrpc": "2.0",
            "id": active_id,
            "result": {"stopReason": "cancelled"},
        }), flush=True)
        active_id = None
"#,
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let (mut child, job) = crate::platform::spawn_tree(&mut command).unwrap();

        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
        let (tx, mut rx) = mpsc::channel(32);
        let shared = Arc::new(Shared {
            agent: "opencode",
            out: Mutex::new(Some(out_tx)),
            next_id: AtomicU64::new(1),
            waiting: Mutex::new(HashMap::new()),
            questions: Mutex::new(HashMap::new()),
            busy: AtomicBool::new(false),
            alive: AtomicBool::new(true),
            cancelling: AtomicBool::new(false),
            tools: Mutex::new(HashMap::new()),
            stderr: Mutex::new(VecDeque::new()),
            replaying: AtomicBool::new(false),
            denied: AtomicBool::new(false),
            thinking: AtomicBool::new(false),
            audio: AtomicBool::new(false),
        });
        tokio::spawn(async move {
            while let Some(line) = out_rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
            stdin.shutdown().await.ok();
        });
        tokio::spawn(read_frames(stdout, shared.clone(), tx));

        let mut session = AcpSession {
            profile: Profile::Opencode,
            shared,
            session_id: "ses_race".into(),
            child,
            _job: job,
            can_close: false,
            models: Vec::new(),
            model_switch: ModelSwitch::None,
            default_model: None,
            current_model: None,
            effort_config_id: None,
            efforts: Vec::new(),
            default_effort: None,
            current_effort: None,
        };

        assert!(session.is_alive());
        session.prompt(&"first".into()).await.unwrap();
        session.cancel().await.unwrap();
        // Immediately follow with the second prompt — must succeed without
        // racing the cancelled first prompt.
        session.prompt(&"second".into()).await.unwrap();

        let mut texts = Vec::new();
        let mut ended_ok = None;
        while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
            match ev {
                AgentEvent::TextDelta { text } => texts.push(text),
                AgentEvent::TurnEnd { ok, detail } => {
                    ended_ok = Some((ok, detail));
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(texts, vec!["second answer"]);
        assert_eq!(ended_ok, Some((true, None)));

        session.shutdown().await.unwrap();
        assert!(!session.is_alive());
    }
}
