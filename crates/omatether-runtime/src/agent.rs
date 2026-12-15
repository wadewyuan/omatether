//! Seam B: the interface every agent adapter implements.
//!
//! Shaped after ACP's four verbs — prompt, streamed update, permission
//! request, cancel — so a real ACP adapter can slot in beside the hand-written
//! ones without the core noticing.
//!
//! Updates do not appear here: a session hands back an
//! [`mpsc::Receiver<AgentEvent>`] when it is spawned, which keeps the read side
//! independent of the write side and lets the core `select!` over it.
//!
//! Agents differ in ways the core has to know about but must not hard-code, so
//! those differences are capabilities on the trait rather than checks against a
//! name — the same shape as `Channel::can_edit` on the chat side.

use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::event::{AgentEvent, Decision};

// What a caller needs from one adapter before any session exists. The adapters
// themselves stay private.
pub use crate::acp::{Listed, list_sessions};
pub use crate::codex::validate_effort as validate_codex_effort;
pub use crate::pi::validate_thinking_level as validate_pi_thinking_level;

/// A file someone sent, already on disk.
///
/// The channel adapter fetches the bytes, because that is where the platform's
/// credentials are — the same reason the allowlist is enforced there. By the
/// time the core sees one, the only question left is what to say about it in
/// the prompt.
///
/// `saved` is a `Result` rather than an `Option` because a file that could not
/// be fetched still has to be *said*: a 30 MB video the Bot API refuses to
/// serve must reach the person as "too big for Telegram to send me", not as a
/// message that looks delivered and never mentions their attachment again.
#[derive(Debug, Clone)]
pub struct Attachment {
    pub name: String,
    pub mime: String,
    /// Bytes, or zero where the platform did not say.
    pub size: u64,
    pub saved: Result<PathBuf, String>,
}

/// What one turn asks: the words, and the files that came with them.
///
/// The files travel with the words as far as the adapter, so an agent that
/// can take a file's bytes (see [`Agent::accepts_audio`]) can be handed them,
/// and every other agent gets [`Prompt::as_text`] — the words, then where each
/// file is on disk. Anything that holds a prompt for later (the busy choice,
/// the queue, a respawn) holds this, not the text, so the files are not lost
/// on the way.
#[derive(Debug, Clone, Default)]
pub struct Prompt {
    pub text: String,
    pub files: Vec<Attachment>,
}

impl Prompt {
    /// The prompt one message becomes, or `None` when there is nothing to
    /// send at all — no words, and not one file that made it to disk.
    pub fn new(text: String, files: Vec<Attachment>) -> Option<Self> {
        let words = !text.trim().is_empty();
        if !words && files.iter().all(|f| f.saved.is_err()) {
            return None;
        }
        Some(Self { text, files })
    }

    /// The prompt as text: what they typed, then where their files are.
    ///
    /// A path rather than the bytes, because every agent here is a CLI with
    /// filesystem tools and a path is the one thing all of them understand —
    /// claude opens an image with `Read`, and codex, pi and the rest read
    /// files. The bytes are the exception an agent has to advertise.
    ///
    /// Files that failed to arrive are named too, with the reason. The person
    /// attached them; an answer that never mentions them reads as a reply to a
    /// different message, which is the exact shape of the bug this replaced.
    pub fn as_text(&self) -> String {
        self.render(|_, file| attachment_line(file))
    }

    /// The text with each file's line chosen by `line`, given the file's
    /// index in [`Prompt::files`]. Plain text with no files comes back exactly
    /// as typed.
    pub fn render(&self, mut line: impl FnMut(usize, &Attachment) -> String) -> String {
        if self.files.is_empty() {
            return self.text.clone();
        }
        let mut prompt = self.text.trim().to_string();
        for (index, file) in self.files.iter().enumerate() {
            if !prompt.is_empty() {
                prompt.push('\n');
            }
            prompt.push_str(&line(index, file));
        }
        prompt
    }
}

impl From<&str> for Prompt {
    fn from(text: &str) -> Self {
        Self {
            text: text.to_string(),
            files: Vec::new(),
        }
    }
}

impl From<String> for Prompt {
    fn from(text: String) -> Self {
        Self {
            text,
            files: Vec::new(),
        }
    }
}

impl From<&String> for Prompt {
    fn from(text: &String) -> Self {
        Self::from(text.as_str())
    }
}

impl From<&Prompt> for Prompt {
    fn from(prompt: &Prompt) -> Self {
        prompt.clone()
    }
}

/// `[attachment: name — path (mime, size)]`, or why it did not arrive.
pub fn attachment_line(file: &Attachment) -> String {
    match &file.saved {
        Ok(path) => format!(
            "[attachment: {} — {} ({}, {})]",
            file.name,
            path.display(),
            file.mime,
            human(file.size)
        ),
        Err(why) => format!("[attachment {} could not be received: {why}]", file.name),
    }
}

/// A size a person can read at a glance, for the line the agent is shown.
pub fn human(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    match bytes {
        0 => "unknown size".to_string(),
        b if b < KB => format!("{b} B"),
        b if b < MB => format!("{:.0} kB", b as f64 / KB as f64),
        b => format!("{:.1} MB", b as f64 / MB as f64),
    }
}

#[async_trait]
pub trait Agent: Send {
    /// The agent's name, as its CLI is called (and as `omarchy default
    /// agent` spells it, on Omarchy).
    fn name(&self) -> &'static str;

    /// Whether tool calls are routed out for a decision.
    ///
    /// False means the agent approves its own tools and no
    /// [`AgentEvent::PermissionRequest`] will ever arrive — true of `codex
    /// exec`, whose only approval mode is automatic. Worth saying out loud when
    /// someone switches to it from a chat thread.
    fn gates_tools(&self) -> bool;

    /// Send a prompt to the agent.
    ///
    /// Errors if a turn is already running. One turn at a time per session is
    /// deliberate: from a phone, rejecting a second message is more predictable
    /// than queuing it, and far simpler than interleaving.
    async fn prompt(&mut self, prompt: &Prompt) -> Result<()>;

    /// Whether this session takes an audio clip's bytes in the prompt, so a
    /// voice note can be heard rather than handed over as a path.
    ///
    /// Read from the process's own handshake, never from its name: an older
    /// CLI that does not advertise it stays on the path. It is a property of
    /// the agent, not a promise about the model — a session can be switched to
    /// a model that cannot hear, and that model then says so.
    fn accepts_audio(&self) -> bool {
        false
    }

    /// Answer an outstanding [`AgentEvent::PermissionRequest`]. A no-op on
    /// agents that do not gate tools.
    async fn decide(&mut self, _request_id: &str, _decision: Decision) -> Result<()> {
        Ok(())
    }

    /// Run a different model from the next turn on. `None` means "whatever you
    /// would have picked yourself".
    ///
    /// Returns the name the agent resolved it to, when it says: `opus` is not
    /// what `/status` should print if `claude-opus-5` is what will run. `None`
    /// means the switch was accepted but unnamed, which is the honest answer
    /// from an agent that takes the flag and never reports back.
    ///
    /// The error is shown to whoever asked, so it has to read as a reason —
    /// this is the one place a bad model name can be caught before a turn is
    /// spent on it.
    async fn set_model(&mut self, _model: Option<&str>) -> Result<Option<String>> {
        bail!("{} cannot be told which model to run", self.name())
    }

    /// The model this live session is running, when it has reported one.
    fn current_model(&self) -> Option<String> {
        None
    }

    /// Model names this agent has said it accepts, if it ever said.
    ///
    /// Empty is "it did not say", not "there are none". Claude Code
    /// volunteers its catalog in the handshake; codex and pi volunteer
    /// nothing, and the way to ask their CLIs is [`probe_models`].
    fn models(&self) -> Vec<String> {
        Vec::new()
    }

    /// Run at a different reasoning/thinking effort level from the next turn
    /// on. `None` means "back to whatever the agent defaults to".
    ///
    /// Returns the active effort level when known (`None` on reset or when the
    /// agent does not report back).
    async fn set_effort(&mut self, _effort: Option<&str>) -> Result<Option<String>> {
        bail!("{} cannot be told which effort level to run", self.name())
    }

    /// The reasoning/thinking effort level this live session is running, when
    /// it has reported one.
    fn current_effort(&self) -> Option<String> {
        None
    }

    /// Effort levels this agent accepts for the current model, when known.
    fn efforts(&self) -> Vec<String> {
        Vec::new()
    }

    /// Interrupt the running turn. Harmless when nothing is running.
    async fn cancel(&mut self) -> Result<()>;

    /// True while a turn is in flight.
    fn is_busy(&self) -> bool;

    /// True while the underlying session can still accept prompts.
    ///
    /// Long-lived adapters (`claude`, ACP) return `false` once their child
    /// process exits so the core drops the dead handle and respawns (resuming
    /// the saved session) instead of treating every follow-up as a busy error.
    fn is_alive(&self) -> bool {
        true
    }

    /// True while a tool call reported by the agent has not reached a terminal
    /// state (`completed`, `failed`, `cancelled`). Used so an unsolicited
    /// async wakeup does not settle mid-tool.
    fn has_active_tools(&self) -> bool {
        false
    }

    /// Ask the agent to exit, and wait for it briefly.
    async fn shutdown(&mut self) -> Result<()>;
}

/// Which adapter drives an agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// Bidirectional `stream-json` over one long-lived process.
    Claude,
    /// `codex exec --json`: one process per turn, continuity via `resume`.
    Codex,
    /// `pi -p --mode json`: one process per turn, continuity via `--session`.
    Pi,
    /// `crush run`: one process per turn, plain text out, continuity via
    /// `--session`.
    Crush,
    /// The Agent Client Protocol over one long-lived process: streaming,
    /// gated, and a model that can be changed mid-conversation.
    Acp,
}

/// Every agent omatether knows how to drive, and how.
///
/// Every one is driven through a structured mode of its own CLI, so every
/// one replies in the chat. omp, which Omarchy also offers, has none we
/// drive, and is left out rather than launched with no way to answer.
pub const AGENTS: &[(&str, Backend)] = &[
    ("claude", Backend::Claude),
    ("codex", Backend::Codex),
    ("pi", Backend::Pi),
    ("opencode", Backend::Acp),
    ("crush", Backend::Crush),
    ("grok", Backend::Acp),
    ("copilot", Backend::Acp),
    ("agy", Backend::Acp),
];

/// Whether `name` is an executable file in a `$PATH` directory.
pub fn on_path(name: &str) -> bool {
    crate::platform::on_path(name)
}

/// Whether omatether knows how to drive `name`.
///
/// Not whether its CLI is installed: an agent that is missing fails at the
/// spawn with its own "is it on PATH?", which names the one that is missing
/// rather than hiding it behind a shorter list.
pub fn available(name: &str) -> bool {
    backend_for(name).is_some()
}

/// The agents [`available`] on this machine, in [`AGENTS`] order.
pub fn available_agents() -> Vec<&'static str> {
    AGENTS
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| available(name))
        .collect()
}

/// Why `name` cannot be used here, worded for whoever asked for it, or
/// `None` when it can.
pub fn unavailable_reason(name: &str) -> Option<String> {
    match backend_for(name) {
        None => Some(format!(
            "unknown agent '{name}' — try one of: {}",
            available_agents().join(", ")
        )),
        Some(_) => None,
    }
}

/// The agent a thread starts on when nothing named one.
///
/// In order: `OMATETHER_AGENT`; on Omarchy, whatever `omarchy default agent`
/// says, so the bridge and the keybinding agree about what "the agent" means;
/// else the first of the streaming agents installed on this machine; else
/// claude, whose spawn error says what is missing.
pub fn default_agent() -> String {
    if let Some(name) = std::env::var("OMATETHER_AGENT")
        .ok()
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
    {
        return name;
    }
    #[cfg(unix)]
    if let Some(name) = crate::platform::std_command("omarchy-default-agent")
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .map(|name| name.trim().to_string())
        .filter(|name| available(name))
    {
        return name;
    }
    first_installed(on_path).unwrap_or("claude").to_string()
}

/// The first agent omatether drives itself whose CLI `installed` reports.
/// Every one of them is a CLI of the agent's own name.
fn first_installed(installed: impl Fn(&str) -> bool) -> Option<&'static str> {
    AGENTS
        .iter()
        .map(|(name, _)| *name)
        .find(|name| installed(name))
}

pub fn backend_for(name: &str) -> Option<Backend> {
    AGENTS
        .iter()
        .find(|(agent, _)| *agent == name)
        .map(|(_, backend)| *backend)
}

/// Resolve the agent name to a `&'static str` from [`AGENTS`], so adapters can
/// report a name without leaking an owned string through the trait.
pub fn canonical_name(name: &str) -> Option<&'static str> {
    AGENTS
        .iter()
        .find(|(agent, _)| *agent == name)
        .map(|(agent, _)| *agent)
}

pub struct SpawnConfig {
    /// Which agent to run.
    pub agent: String,
    /// Working directory. The "which repo" answer, always explicit.
    pub cwd: PathBuf,
    /// The agent's own handle for this conversation, when there is one to
    /// resume. Claude accepts one we choose; Codex assigns its own and reports
    /// it back through [`AgentEvent::Ready`].
    pub session_id: Option<String>,
    /// The model `/model` asked for, or `None` to let the agent choose.
    pub model: Option<String>,
    /// The effort level `/effort` asked for, or `None` to let the agent choose.
    pub effort: Option<String>,
    /// Said to the agent on top of its own system prompt: where its replies
    /// are read, and what reaches the reader. `None` for the repl, which is a
    /// terminal and needs no telling.
    ///
    /// Each adapter puts it where its CLI keeps instructions rather than in
    /// the prompt, so it is not part of the transcript and cannot be
    /// compacted away.
    pub brief: Option<String>,
    /// Extra environment for the agent's process. The core sets
    /// `OMATETHER_THREAD` and `OMATETHER_CTL` here, which is how `omatether
    /// task …` run by the agent reaches the thread that ran it.
    pub env: Vec<(String, String)>,
}

/// Whether this agent's tool calls can be put to a person — the static answer
/// to [`Agent::gates_tools`], for the places that have to say so before any
/// session exists (`/auto`, `/status`).
pub fn gates(agent: &str) -> bool {
    matches!(
        backend_for(agent),
        Some(Backend::Claude) | Some(Backend::Acp)
    )
}

/// Agents that can put a tool call to a person, in [`AGENTS`] order.
///
/// `/auto off` names them. A hardcoded subset would claim the gate for the
/// wrong set the moment another profile arrives.
pub fn gating_agents() -> Vec<&'static str> {
    AGENTS
        .iter()
        .filter(|(name, _)| gates(name))
        .map(|(name, _)| *name)
        .collect()
}

/// What an agent's CLI or handshake reported about its models and effort
/// levels without spending a turn.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelCatalog {
    /// The model the agent would run right now (its default, or the resolved
    /// form of the model `/model` asked for), when known.
    pub current: Option<String>,
    /// Model names the agent offers.
    pub models: Vec<String>,
    /// The reasoning/thinking effort the agent would run right now, when known.
    pub current_effort: Option<String>,
    /// Effort levels the agent offers for the active model, when known.
    pub efforts: Vec<String>,
}

/// Best-effort active model and effort returned without starting a session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActiveDefaults {
    pub model: Option<String>,
    pub effort: Option<String>,
}

/// Whether this agent keeps a long-lived session that reports its model
/// catalog during startup handshake (no prompt / no token spend).
pub fn supports_session_prewarm(agent: &str) -> bool {
    matches!(
        backend_for(agent),
        Some(Backend::Claude) | Some(Backend::Acp)
    )
}

/// Whether this agent's CLI has no standalone "list models" command, so a live
/// session handshake is the only way to obtain its model list.
pub fn needs_session_for_models(agent: &str) -> bool {
    matches!(backend_for(agent), Some(Backend::Claude))
        || matches!(
            crate::acp::Profile::for_agent(agent),
            Some(crate::acp::Profile::Copilot)
        )
}

/// Ask the agent's CLI for its current model/effort and catalogs,
/// without starting a conversation session.
pub async fn probe_models(
    agent: &str,
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> Result<ModelCatalog> {
    match backend_for(agent) {
        Some(Backend::Codex) => {
            crate::codex::probe_models(cwd, requested_model, requested_effort).await
        }
        Some(Backend::Pi) => crate::pi::probe_models(cwd, requested_model, requested_effort).await,
        Some(Backend::Crush) => {
            crate::crush::probe_models(cwd, requested_model, requested_effort).await
        }
        Some(Backend::Claude) => bail!(
            "claude's model list comes with a live session — send it a message \
             first, and /model will show it"
        ),
        Some(Backend::Acp) => match crate::acp::Profile::for_agent(agent) {
            Some(profile) => {
                crate::acp::probe_models(profile, cwd, requested_model, requested_effort).await
            }
            None => bail!("{agent} has no ACP profile"),
        },
        None => bail!("unknown agent '{agent}'"),
    }
}

/// Best-effort lightweight lookup of the model and effort `agent` would run in
/// `cwd` without starting a conversation session (used by `/new`, `/model`,
/// `/effort`, and `/status`).
pub async fn probe_defaults(
    agent: &str,
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> ActiveDefaults {
    if !cwd.is_dir() {
        return ActiveDefaults::default();
    }
    match backend_for(agent) {
        Some(Backend::Codex) => {
            crate::codex::probe_defaults(cwd, requested_model, requested_effort).await
        }
        Some(Backend::Pi) => {
            crate::pi::probe_defaults(cwd, requested_model, requested_effort).await
        }
        Some(Backend::Crush) => {
            crate::crush::probe_defaults(cwd, requested_model, requested_effort).await
        }
        Some(Backend::Claude) => ActiveDefaults {
            model: requested_model
                .map(String::from)
                .or_else(|| crate::claude::configured_model(cwd)),
            effort: requested_effort
                .map(String::from)
                .or_else(|| crate::claude::configured_effort(cwd)),
        },
        Some(Backend::Acp) => match crate::acp::Profile::for_agent(agent) {
            Some(profile) => {
                crate::acp::probe_defaults(profile, cwd, requested_model, requested_effort).await
            }
            None => ActiveDefaults::default(),
        },
        None => ActiveDefaults::default(),
    }
}

#[cfg(test)]
pub async fn list_models(agent: &str, cwd: &Path) -> Result<Vec<String>> {
    probe_models(agent, cwd, None, None).await.map(|c| c.models)
}

/// Start an agent, whichever backend drives it.
pub async fn spawn(config: SpawnConfig) -> Result<(Box<dyn Agent>, mpsc::Receiver<AgentEvent>)> {
    // A thread saved under an agent that is no longer driven (omp, once):
    // say which ones are, not "not found".
    if let Some(reason) = unavailable_reason(&config.agent) {
        bail!("{reason}");
    }
    // A missing directory fails the spawn with ENOENT, which every adapter
    // reports as "is it on PATH?" — on a Mac with `claude` sitting right
    // there in ~/.local/bin. Name the directory instead.
    if !config.cwd.is_dir() {
        bail!(
            "the working directory {} does not exist — create it, or `/cd` to one that does",
            crate::platform::display_path(&config.cwd)
        );
    }
    let backend = backend_for(&config.agent).expect("checked just above");

    match backend {
        Backend::Claude => {
            let (session, events) = crate::claude::ClaudeSession::spawn(crate::claude::Config {
                cwd: config.cwd,
                // `None` here means a fresh conversation; `Some` means resume
                // one from an earlier turn or an earlier process.
                session_id: config
                    .session_id
                    .and_then(|id| uuid::Uuid::parse_str(&id).ok()),
                model: config.model,
                effort: config.effort,
                brief: config.brief,
                permission_mode: "default".to_string(),
                raw: false,
                env: config.env,
            })
            .await?;
            Ok((Box::new(session), events))
        }

        Backend::Codex => {
            let (session, events) = crate::codex::CodexSession::new(crate::codex::Config {
                cwd: config.cwd,
                thread_id: config.session_id,
                model: config.model,
                effort: config.effort,
                brief: config.brief,
                env: config.env,
            });
            Ok((Box::new(session), events))
        }

        Backend::Pi => {
            let (session, events) = crate::pi::PiSession::new(crate::pi::Config {
                cwd: config.cwd,
                session_id: config.session_id,
                model: config.model,
                effort: config.effort,
                brief: config.brief,
                env: config.env,
            });
            Ok((Box::new(session), events))
        }

        Backend::Crush => {
            let (session, events) = crate::crush::CrushSession::new(crate::crush::Config {
                cwd: config.cwd,
                session_id: config.session_id,
                model: config.model,
                effort: config.effort,
                brief: config.brief,
                env: config.env,
            });
            Ok((Box::new(session), events))
        }

        Backend::Acp => {
            let profile = crate::acp::Profile::for_agent(&config.agent)
                .ok_or_else(|| anyhow::anyhow!("{} has no ACP profile", config.agent))?;
            let (session, events) = crate::acp::AcpSession::spawn(crate::acp::Config {
                profile,
                cwd: config.cwd,
                session_id: config.session_id,
                model: config.model,
                effort: config.effort,
                brief: config.brief,
                env: config.env,
            })
            .await?;
            Ok((Box::new(session), events))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_omarchy_agent_but_omp_has_a_backend() {
        // From `omarchy default agent`'s list, minus gemini: Google refuses
        // the Gemini CLI to individual accounts now ("no longer supported for
        // Gemini Code Assist for individuals", gemini 0.68.0 over ACP), and
        // Omarchy itself maps the name to Antigravity. And minus omp, which
        // has no structured mode driven here, so nothing could reply.
        for name in [
            "pi", "opencode", "claude", "codex", "crush", "grok", "copilot", "agy",
        ] {
            assert!(backend_for(name).is_some(), "{name} has no backend");
            assert!(available(name), "{name}");
            assert!(unavailable_reason(name).is_none(), "{name}");
        }
        assert_eq!(available_agents().len(), AGENTS.len());
    }

    #[test]
    fn unknown_agents_are_rejected() {
        // omp included: a thread saved under it before it was dropped is
        // told what to use instead.
        for name in ["emacs", "omp"] {
            assert!(backend_for(name).is_none());
            assert!(!available(name));
            let why = unavailable_reason(name).unwrap();
            assert!(
                why.contains("unknown agent") && why.contains("claude"),
                "{why}"
            );
        }
    }

    #[test]
    fn the_fallback_default_is_an_installed_agent() {
        assert_eq!(first_installed(|_| true), Some("claude"));
        assert_eq!(
            first_installed(|name| name == "codex" || name == "pi"),
            Some("codex")
        );
        assert_eq!(first_installed(|name| name == "copilot"), Some("copilot"));
        assert_eq!(first_installed(|name| name == "grok"), Some("grok"));
        assert_eq!(first_installed(|name| name == "omp"), None);
        assert_eq!(first_installed(|_| false), None);
    }

    #[tokio::test]
    async fn a_missing_working_directory_is_named_not_blamed_on_path() {
        let cwd = std::env::temp_dir().join(format!("omatether-gone-{}", std::process::id()));
        let config = SpawnConfig {
            agent: "claude".into(),
            cwd: cwd.clone(),
            session_id: None,
            model: None,
            effort: None,
            brief: None,
            env: Vec::new(),
        };
        let e = spawn(config).await.err().expect("no such directory");
        assert!(e.to_string().contains(&cwd.display().to_string()), "{e}");
        assert!(!e.to_string().contains("PATH"), "{e}");
    }

    #[tokio::test]
    async fn asking_an_agent_that_cannot_be_asked_fails_with_a_reason() {
        let dir = std::env::temp_dir();
        let e = list_models("claude", &dir).await.unwrap_err();
        assert!(
            e.to_string().contains("live session"),
            "the claude answer has to say how to get a list: {e}"
        );
        assert!(list_models("emacs", &dir).await.is_err());
    }

    #[test]
    fn claude_and_the_acp_agents_gate_tools() {
        assert_eq!(backend_for("claude"), Some(Backend::Claude));
        assert_eq!(backend_for("opencode"), Some(Backend::Acp));
        assert_eq!(backend_for("copilot"), Some(Backend::Acp));
        assert_eq!(backend_for("grok"), Some(Backend::Acp));
        assert_eq!(backend_for("agy"), Some(Backend::Acp));
        assert_eq!(
            gating_agents(),
            ["claude", "opencode", "grok", "copilot", "agy"]
        );
        for name in gating_agents() {
            assert!(gates(name), "{name}");
        }
        for name in ["codex", "pi", "crush", "emacs"] {
            assert!(!gates(name), "{name}");
        }
        // codex exec's only approval mode is automatic; pi -p runs its tools
        // as it decides on them. Neither has a callback to route to a human.
        assert_eq!(backend_for("codex"), Some(Backend::Codex));
        assert_eq!(backend_for("pi"), Some(Backend::Pi));
        // crush run approves its own tools, --normal included.
        assert_eq!(backend_for("crush"), Some(Backend::Crush));
    }

    #[tokio::test]
    #[ignore = "runs local CLIs (pi, opencode, codex, grok, agy) without spending a turn"]
    async fn live_probe_models_reports_current_and_list() {
        let cwd = std::env::current_dir().unwrap();
        for agent in ["pi", "opencode", "codex", "grok", "agy"] {
            if !on_path(agent) {
                continue;
            }
            let catalog = probe_models(agent, &cwd, None, None)
                .await
                .unwrap_or_else(|e| panic!("{agent} probe_models failed: {e:#}"));
            let default = probe_defaults(agent, &cwd, None, None).await;
            eprintln!(
                "[{agent}] current={:?} effort={:?} default={:?} count={} efforts={:?}",
                catalog.current,
                catalog.current_effort,
                default,
                catalog.models.len(),
                catalog.efforts,
            );
            assert!(
                catalog.current.is_some(),
                "{agent} should report current model"
            );
            assert!(
                !catalog.models.is_empty(),
                "{agent} should report model list"
            );
            assert_eq!(catalog.current, default.model, "{agent} current vs default");
        }
    }
}
