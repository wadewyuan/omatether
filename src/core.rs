//! The router: chat threads on one side, agent sessions on the other.
//!
//! One thread maps to one agent session, and one turn runs at a time within it.
//! A chat can hold several threads. The one a plain reply goes to is the task
//! in focus; `/task` and `/tasks` are how a phone starts another and switches.
//! Everything vendor-specific stays behind the two seams — this module talks
//! only in [`Inbound`] and [`AgentEvent`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::{mpsc, oneshot};

use crate::agent::{self, Agent, Prompt};
use crate::channel::{Attachment, Audience, Channel, Inbound, InboundKind, TaskPick, ThreadKey};
use crate::command::{self, Command, EffortRequest, ModelRequest};
use crate::control::{self, Op, Reply};
use crate::event::{AgentEvent, Decision};
use crate::journal::{self, Journal};
use crate::outbox::{OutJob, Outbox};
use crate::render::{self, TurnRenderer};
use crate::schedule;
use crate::sendfile;
use crate::store::{NewSchedule, ScheduledJob, Store};
use crate::takeover;

mod control_ops;
mod model;
mod scheduling;
mod tasks;
#[cfg(test)]
mod tests;

/// How often a streaming turn is pushed to the chat. Comfortably inside
/// Telegram's roughly-one-per-second-per-chat budget, and slow enough that a
/// reader is not watching text reflow constantly.
const FLUSH_INTERVAL: Duration = Duration::from_millis(1500);

/// How often the "working" indicator is refreshed while a turn runs.
///
/// Telegram's chat action expires after about five seconds and cannot be
/// extended, so anything slower leaves the chat looking idle mid-turn. Well
/// inside the per-chat budget even alongside the flushes, and typing is the
/// one job the outbox drops rather than retries.
const TYPING_INTERVAL: Duration = Duration::from_secs(4);

/// How long a message waits for the rest of itself before becoming a turn.
///
/// **One send is not one message.** iMessage delivers a photo with a caption as
/// two: the attachment arrived here 35 microseconds ahead of the words, took
/// the turn, and the words came back "Busy — a turn is already running". The
/// agent got a picture with no question attached. Telegram albums split the
/// same way, one update per photo.
///
/// So a prompt is held briefly and anything else from that thread joins it.
/// The window is sized against what actually happens — a platform splitting one
/// send delivers the halves microseconds apart, not seconds — and it is invisible
/// next to a turn that takes seconds, because the working indicator goes up the
/// moment the first half lands rather than when the window closes.
const COALESCE: Duration = Duration::from_millis(600);

/// The longest a thread will hold anything, however fast the messages keep
/// coming. Without it, a run of messages arriving inside the window each
/// extends it and the turn never starts.
const COALESCE_MAX: Duration = Duration::from_secs(3);

/// How long an unsolicited async wakeup (events arriving with no active
/// `session/prompt` turn, e.g. a daemon timer or background subagent waking
/// the session) stays quiet before settling as a finished message.
const WAKEUP_SETTLE: Duration = Duration::from_secs(4);

/// Tools that require a human decision. Everything else is approved by
/// omatether without bothering anyone.
///
/// A gate on every tool is unusable from a phone — the agent reads a dozen
/// files before it does anything consequential. Gating what writes or executes
/// keeps the prompts meaningful.
const GATED_TOOLS: &[&str] = &["Bash", "Write", "Edit", "NotebookEdit", "Delete", "Move"];

/// The most one message holds when text is delivered whole — a turn on a
/// channel that cannot edit, or `/log` — before the rest goes in the next.
///
/// Under Photon's clip at 3000, which measures the markdown rather than what
/// iMessage shows, so this is a safe bound on both. It used to be a threshold
/// past which the turn went to a file and the chat got an ssh pointer: an
/// answer at a desk and a non-answer from a phone. Now a long answer is more
/// messages, not a shorter one.
const WHOLE_PAGE_BUDGET: usize = 2800;

/// The most a turn puts in one message on a channel that can edit, before it
/// carries on in the next.
///
/// Under Telegram's 4096 — and under the adapter's own clip at 3900, which
/// measures the markdown rather than what Telegram counts, so this is a safe
/// bound on both. The pages are markdown too, and rendering only ever removes
/// characters (fences, `**`, `#`), never adds them.
const PAGE_BUDGET: usize = 3500;

/// How much of a tool's input a permission question will show inline.
///
/// Deliberately well under the smallest channel's limit (Photon clips at 3000,
/// Telegram at 3900) so that the question, the input and the pointer to the
/// rest all survive whole. A gate that clips is a gate that gets approved
/// blind.
const PERMISSION_DETAIL_BUDGET: usize = 1500;

struct Thread {
    session: Box<dyn Agent>,
    renderer: TurnRenderer,
    /// The permission question waiting on a human, if any. At most one: the
    /// turn is blocked on it anyway.
    pending: Option<PendingPermission>,
    /// Approve tool calls without asking. Mirrored from the store when the
    /// session starts and kept in step by `/auto`, so the hot path — every
    /// tool call the agent makes — never touches the database. The store stays
    /// the source of truth across restarts.
    auto: bool,
    /// Whether a turn is running, as the *chat* sees it: set when a prompt is
    /// accepted, cleared by the event that ends the turn.
    ///
    /// Not a duplicate of `session.is_busy()`, which is the adapter's view of
    /// its own process and clears on its own schedule — Claude's before the
    /// end of the turn goes out, Codex's and pi's a moment after. The working
    /// indicator comes down on whichever of the two says the turn is over
    /// first, so neither a late flag nor a missed event can leave it up.
    turn_running: bool,
    /// This turn failed in a way that reads like a usage or rate limit, so
    /// the end of it suggests `/handoff`. Read off the failure text, which is
    /// the only place any of the agents say so.
    limited: bool,
}

/// One thread's messages, collected but not yet sent as a turn.
///
/// Exists because one send is not one message — see [`COALESCE`]. Held beside
/// `threads` rather than inside a [`Thread`], for the same reason `outboxes` and
/// `typing` are: a message can be waiting for a thread that has no session yet,
/// and starting one to have somewhere to put it would spawn an agent for a
/// message that might turn out to be nothing but a failed download.
struct Held {
    /// The words of each message, in the order they arrived.
    parts: Vec<String>,
    files: Vec<Attachment>,
    /// Platform message ids of the coalesced inbound messages, so if this
    /// prompt is turned into a new subtask on busy, swipe-replies to those
    /// bubbles can point to the subtask.
    message_ids: Vec<String>,
    /// Released once nothing new has arrived for [`COALESCE`]…
    due: tokio::time::Instant,
    /// …or once this passes, whichever comes first.
    limit: tokio::time::Instant,
}

/// A prompt that arrived while its task was mid-turn, waiting for the person
/// to choose between queueing it on that task or running it as a new subtask.
#[derive(Clone)]
struct PendingBusy {
    task: ThreadKey,
    token: String,
    prompt: Prompt,
    title: String,
    message_ids: Vec<String>,
}

/// A prompt queued to run on a task as soon as its current turn finishes.
/// What to do with a prompt that arrived while its task was busy.
#[derive(Clone, Copy)]
enum BusyChoice {
    Queue,
    SendNow,
    Subtask,
}

impl BusyChoice {
    /// The numbered reply that picks it, as the busy message lists them.
    fn from_index(n: usize) -> Option<Self> {
        match n {
            1 => Some(Self::Queue),
            2 => Some(Self::SendNow),
            3 => Some(Self::Subtask),
            _ => None,
        }
    }

    /// What a button tap is acknowledged with.
    fn ack(self) -> &'static str {
        match self {
            Self::Queue => "Queued",
            Self::SendNow => "Sending now",
            Self::Subtask => "Started subtask",
        }
    }
}

struct QueuedPrompt {
    prompt: Prompt,
    record: String,
    /// The scheduled job this is, if it is one. Its row is `queued` until
    /// the prompt actually starts, so a restart in between does not lose it.
    schedule: Option<i64>,
}

struct PendingPermission {
    request_id: String,
    tool: String,
    /// Identifies this question to the channel, so a tap can be matched to the
    /// question it was asked under rather than to whatever is pending now.
    ///
    /// Which *message* carries it is the outbox's business: settling the
    /// question is a job, not something the core waits for an id to be able to
    /// do.
    question: String,
}

/// How [`Core`] probes an agent for its default model and model catalog before
/// a session has run a turn.
#[derive(Clone)]
enum ModelProbe {
    /// Production: ask the agent's CLI/config and prewarm a live session when
    /// an agent has no standalone model-list command (`claude`, `copilot`).
    Live,
    /// Unit tests: never invoke external CLIs or read real home configs.
    #[cfg(test)]
    Disabled,
    /// Unit tests: deterministic probe response.
    #[cfg(test)]
    Stub(ProbeStub),
}

/// A test's stand-in for [`agent::probe_models`]: agent, directory and
/// requested model in, catalog out.
#[cfg(test)]
type ProbeStub =
    Arc<dyn Fn(&str, &std::path::Path, Option<&str>) -> Result<agent::ModelCatalog> + Send + Sync>;

impl ModelProbe {
    fn is_live(&self) -> bool {
        matches!(self, Self::Live)
    }

    /// `agent`'s model catalog in `cwd`, from its CLI or config — or, in
    /// tests, from the stub.
    async fn catalog(
        &self,
        agent: &str,
        cwd: &std::path::Path,
        requested_model: Option<&str>,
        requested_effort: Option<&str>,
    ) -> Result<agent::ModelCatalog> {
        match self {
            Self::Live => agent::probe_models(agent, cwd, requested_model, requested_effort).await,
            #[cfg(test)]
            Self::Disabled if agent::needs_session_for_models(agent) => Err(anyhow::anyhow!(
                "{agent}'s model list comes with a live session — send it a message \
                 first, and /model will show it"
            )),
            #[cfg(test)]
            Self::Disabled => Err(anyhow::anyhow!("model probing disabled in test")),
            #[cfg(test)]
            Self::Stub(probe) => probe(agent, cwd, requested_model),
        }
    }
}

pub struct Core {
    store: Store,
    /// Where a permission question's tool input goes when it is too long to
    /// show inline.
    spill_dir: PathBuf,
    /// The directory the state lives in: `out` for spills, `in` for received
    /// files. Asked for separately from `spill_dir` because it is a policy input
    /// — one of the places a file may be sent from — and a scratch spill directory
    /// in a test should not quietly widen what that policy allows.
    state_dir: PathBuf,
    /// What a thread talks to before anyone says otherwise.
    default_agent: String,
    /// Every channel this instance serves, keyed by the name it puts in a
    /// [`ThreadKey`]. The core never names a concrete channel.
    channels: HashMap<&'static str, Arc<dyn Channel>>,
    /// One outbound task per thread. Kept separately from `threads` because
    /// they outlive sessions: `/new` and `/cd` end a session and still have
    /// something to say about it.
    outboxes: HashMap<ThreadKey, Outbox>,
    default_cwd: PathBuf,
    /// Where `/new` sends a thread, whatever it was doing before. Held rather
    /// than recomputed per call so a test can point it at a directory that
    /// exists; see [`work_dir`] for why it defaults to `~/Work`.
    fresh_cwd: Option<PathBuf>,
    threads: HashMap<ThreadKey, Thread>,
    /// When each thread's "working" indicator was last sent, and by its
    /// presence, that one is showing at all.
    ///
    /// Kept beside `threads` rather than inside a [`Thread`] for the same
    /// reason `outboxes` is: an indicator has to be turned off after the
    /// session it belonged to is gone, and `/new` and `/cd` drop sessions
    /// mid-turn.
    typing: HashMap<ThreadKey, std::time::Instant>,
    /// Threads that have been told they are idle since they were last busy,
    /// so [`Channel::idle`] goes out once per stretch of work and not after
    /// every event. See [`Core::announce_idle`].
    idle: std::collections::HashSet<ThreadKey>,
    /// Messages collected but not yet sent as a turn. See [`COALESCE`].
    held: HashMap<ThreadKey, Held>,
    /// Unsolicited async wakeups currently streaming outside any user-initiated
    /// turn, mapped to when they will settle if no further activity arrives.
    wakeups: HashMap<ThreadKey, tokio::time::Instant>,
    /// Each thread's last finished turn in full, every tool call included, for
    /// `/log`. Memory only: it is a look back at what just happened, not a
    /// record, and it outlives the session for the same reason `outboxes` do.
    transcripts: HashMap<ThreadKey, String>,
    /// Each thread's record of requests and turns, for `/handoff`. See
    /// [`crate::journal`].
    journal: Journal,
    /// The progress last handed to each thread's channel, so an unchanged
    /// turn is not re-sent every tick. See [`Channel::progress`].
    progress_sent: HashMap<ThreadKey, String>,
    /// Chats whose next plain message starts a new task, keyed by the
    /// platform thread's display. Memory only: a restart drops it, and
    /// `/task` arms it again.
    armed: HashSet<String>,
    /// An open `/tasks` list, in the order it was shown. `None` is the
    /// original conversation. A reply that is not one of these numbers closes
    /// it. Memory only, same as [`Core::armed`].
    picks: HashMap<String, Vec<(u32, Option<String>)>>,
    /// A prompt rejected as busy, waiting for 1 (queue) or 2 (new subtask), or
    /// the matching button tap. Keyed by chat (`platform.to_string()`).
    busy_pending: HashMap<String, PendingBusy>,
    /// Prompts queued to run on a task when its current turn finishes.
    queued: HashMap<ThreadKey, VecDeque<QueuedPrompt>>,
    /// Whether a chat has more than one task. Remembered so a flush, which
    /// happens on a timer, does not read sqlite to find out.
    labeled: HashMap<String, bool>,
    /// Task titles, for the same reason: a label on every page must not be a
    /// query on every page.
    titles: HashMap<ThreadKey, String>,
    /// The control socket agents reach through `omatether task …`. `None` in
    /// tests and wherever it could not be bound.
    control: Option<PathBuf>,
    /// Its requests, until `run` takes them for its select.
    calls: Option<mpsc::Receiver<control::Call>>,
    /// Every thread an agent has been spawned for, by the name it was given
    /// in `OMATETHER_THREAD`. A key cannot be parsed back from its spelling
    /// (`mcp:a:b` is ambiguous), and only a spawned agent has the variable.
    spawned: HashMap<String, ThreadKey>,
    /// A switch, handoff or directory change an agent asked for during its own
    /// turn, run when that turn ends: carrying it out at once would kill the
    /// process that is still asking.
    deferred: HashMap<ThreadKey, Vec<control::Op>>,
    agent_tx: mpsc::Sender<(ThreadKey, AgentEvent)>,
    agent_rx: mpsc::Receiver<(ThreadKey, AgentEvent)>,
    /// Background `/model` and `/effort` probes report discovered defaults back
    /// here so `/status` sees them without waiting for the first turn.
    model_probe_tx: mpsc::UnboundedSender<(ThreadKey, String, Option<String>, Option<String>)>,
    model_probe_rx: mpsc::UnboundedReceiver<(ThreadKey, String, Option<String>, Option<String>)>,
    model_probe: ModelProbe,
    /// Where `/resume` looks for sessions: `None` for the real places, which
    /// are resolved off this task. A field so tests can point it at scratch
    /// directories, and ask no ACP agent.
    resume_sources: Option<takeover::Sources>,
    /// `/resume` lookups, done off this task because an ACP agent takes
    /// seconds to list its sessions, come back here.
    resume_tx: mpsc::UnboundedSender<(ThreadKey, ResumeLookup, Vec<takeover::Found>)>,
    resume_rx: mpsc::UnboundedReceiver<(ThreadKey, ResumeLookup, Vec<takeover::Found>)>,
    /// Earliest upcoming `next_run_at` (UTC seconds) across active schedules
    /// for enabled channels, refreshed only when schedules change. The flush
    /// tick compares it with the wall clock — one integer comparison, no
    /// SQLite — and `None` skips even that.
    next_schedule_at: Option<i64>,
    /// `(chat, agent)` pairs already told that the agent takes voice/audio
    /// input (or already found in `store::audio_hints`), so turns after the
    /// first do not touch SQLite.
    audio_announced: HashSet<(String, String)>,
}

impl Core {
    pub fn new(
        store: Store,
        channels: Vec<Arc<dyn Channel>>,
        default_cwd: PathBuf,
        default_agent: String,
        spill_dir: PathBuf,
        state_dir: PathBuf,
    ) -> Self {
        let (agent_tx, agent_rx) = mpsc::channel(256);
        let (model_probe_tx, model_probe_rx) = mpsc::unbounded_channel();
        let (resume_tx, resume_rx) = mpsc::unbounded_channel();
        // Pay for the lookup now, not inside the first message that needs it.
        hostname();
        let journal = Journal::new(state_dir.join("journal"));
        let channels: HashMap<&'static str, Arc<dyn Channel>> =
            channels.into_iter().map(|c| (c.name(), c)).collect();
        let enabled: Vec<&str> = channels.keys().copied().collect();
        match store.requeue_schedules() {
            Ok(0) => {}
            Ok(n) => tracing::info!("{n} scheduled job(s) were waiting behind a turn; due again"),
            Err(e) => tracing::error!("requeueing scheduled jobs: {e:#}"),
        }
        let next_schedule_at = store
            .next_active_schedule_time_for_channels(&enabled)
            .unwrap_or(None);
        Self {
            store,
            spill_dir,
            state_dir,
            default_agent,
            channels,
            outboxes: HashMap::new(),
            default_cwd,
            fresh_cwd: work_dir(),
            threads: HashMap::new(),
            typing: HashMap::new(),
            idle: std::collections::HashSet::new(),
            held: HashMap::new(),
            wakeups: HashMap::new(),
            transcripts: HashMap::new(),
            journal,
            progress_sent: HashMap::new(),
            armed: HashSet::new(),
            picks: HashMap::new(),
            busy_pending: HashMap::new(),
            queued: HashMap::new(),
            labeled: HashMap::new(),
            titles: HashMap::new(),
            control: None,
            calls: None,
            spawned: HashMap::new(),
            deferred: HashMap::new(),
            agent_tx,
            agent_rx,
            model_probe_tx,
            model_probe_rx,
            model_probe: ModelProbe::Live,
            resume_sources: None,
            resume_tx,
            resume_rx,
            next_schedule_at,
            audio_announced: HashSet::new(),
        }
    }

    /// Answer `omatether task …` from the agents this core spawns.
    pub fn with_control(mut self, socket: PathBuf, calls: mpsc::Receiver<control::Call>) -> Self {
        self.control = Some(socket);
        self.calls = Some(calls);
        self
    }

    pub async fn run(mut self, mut inbound: mpsc::Receiver<Inbound>) -> Result<()> {
        // Out of `self`, so the select below can wait on it while a branch
        // has `self` mutably.
        let mut calls = self.calls.take();
        let mut ticker = tokio::time::interval(FLUSH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            // Recomputed each time round: a message arriving during the window
            // moves the deadline out, and the next pass through here is what
            // notices. `sleep_until` on a far-off instant when nothing is held,
            // rather than an Option, so the branch is always well-formed.
            let release_at = self.next_release();
            let settle_at = self.next_wakeup();

            tokio::select! {
                Some(message) = inbound.recv() => self.handle_inbound(message).await,

                Some((request, answer)) = async {
                    match calls.as_mut() {
                        Some(calls) => calls.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some((request, answer)) = self.start_control_resume(request, answer) {
                        let reply = self.on_control(request).await;
                        answer.send(reply).ok();
                    }
                }

                Some((key, lookup, found)) = self.resume_rx.recv() => {
                    if let Err(e) = self.on_resume_found(&key, lookup, found).await {
                        tracing::error!("finishing /resume: {e:#}");
                    }
                }

                Some((key, event)) = self.agent_rx.recv() => {
                    if let Err(e) = self.on_agent_event(&key, event).await {
                        tracing::error!("handling agent event: {e:#}");
                    }
                    self.announce_idle(&key);
                }

                Some((key, agent_name, model, effort)) = self.model_probe_rx.recv() => {
                    if let Ok(mut state) = self.state(&key)
                        && state.agent == agent_name {
                            let mut dirty = false;
                            if state.model.is_none() && model.is_some() {
                                state.model = model;
                                dirty = true;
                            }
                            if state.effort.is_none() && effort.is_some() {
                                state.effort = effort;
                                dirty = true;
                            }
                            if dirty {
                                let _ = self.store.put(&state);
                            }
                        }
                }

                _ = tokio::time::sleep_until(release_at) => {
                    if let Err(e) = self.release_due().await {
                        tracing::error!("releasing a held message: {e:#}");
                    }
                }

                _ = tokio::time::sleep_until(settle_at) => {
                    if let Err(e) = self.settle_due_wakeups().await {
                        tracing::error!("settling an async wakeup: {e:#}");
                    }
                }

                _ = ticker.tick() => {
                    // Scheduled jobs ride the flush tick rather than a timer
                    // of their own. The wall clock is read each time, so a
                    // machine waking from sleep (when tokio's monotonic clock
                    // stood still) notices within one tick.
                    if self
                        .next_schedule_at
                        .is_some_and(|due| schedule::unix_now() >= due)
                        && let Err(e) = self.fire_due_schedules(schedule::unix_now()).await {
                            tracing::error!("firing scheduled jobs: {e:#}");
                        }
                    self.flush_all();
                    // After the flush, so that the first text of a turn to
                    // reach the chat retires the indicator in the same tick.
                    self.refresh_typing_all();
                    self.drain_queued_all().await;
                }

                else => break,
            }
        }
        Ok(())
    }

    /// This thread's stored state, created against the defaults on first sight.
    fn state(&self, key: &ThreadKey) -> Result<crate::store::ThreadState> {
        self.store.get_or_create(
            &key.to_string(),
            &self.default_cwd.to_string_lossy(),
            &self.default_agent,
        )
    }

    // ---- inbound -------------------------------------------------------

    /// One inbound, start to finish, and the idle that ends it if it started
    /// nothing that runs on.
    async fn handle_inbound(&mut self, message: Inbound) {
        let platform = message.thread.platform();
        // A new request starts a new stretch of work. Without this a command
        // answered on the spot, on a thread already announced idle, would
        // never be announced again, and its caller would wait forever.
        //
        // The request lands on whichever task is in focus, or on a new one,
        // which is not known until it has been handled. Forget idle for the
        // whole chat first. Only the task it actually landed on is announced:
        // announcing a sibling would tell a caller who was not part of this
        // request that something happened.
        for key in self.chat_thread_keys(&platform) {
            self.idle.remove(&key);
        }
        self.idle.remove(&platform);

        let acted = match self.on_inbound(message).await {
            Ok(key) => key,
            Err(e) => {
                tracing::error!("handling inbound: {e:#}");
                self.focused_key(&platform).unwrap_or(platform)
            }
        };
        self.announce_idle(&acted);
    }

    async fn on_inbound(&mut self, message: Inbound) -> Result<ThreadKey> {
        // The audit line for a service that can run shell commands on request.
        tracing::info!(
            thread = %message.thread,
            user = %message.user_id,
            "inbound"
        );

        // Channels never set a task. The chat, and which task inside it is in
        // focus, is decided here.
        let platform = message.thread.platform();

        let message_id = message.message_id.clone();

        // A reply to one of a task's messages is the person pointing at that
        // task, which is quicker than `/tasks` and a number, and the only
        // switch that needs nothing typed. It becomes the focus, so the next
        // plain message goes there too, as it would after a switch from the
        // list. Said nowhere: the answer comes back under that task's label.
        //
        // Words only. A tap already names what it answers, and a pending
        // `/task` is called off — replying to an old message is a clear sign
        // the next one was not meant to start something new.
        if let (Some(target), InboundKind::Text { .. }) = (&message.replying_to, &message.kind) {
            self.follow_reply(&platform, target)?;
        }

        let acted = match message.kind {
            InboundKind::Decision {
                allow,
                ack,
                question,
            } => self.on_decision(&platform, allow, &ack, &question).await,
            InboundKind::Pick { pick, ack } => self.on_pick(&platform, pick, &ack).await,
            InboundKind::Unsupported(note) => {
                let key = self.focused_key(&platform)?;
                self.say(&key, &note)?;
                Ok(key)
            }
            InboundKind::Text { text, files } => {
                self.on_text(&platform, text, files, message_id.clone())
                    .await
            }
        }?;

        if let Some(id) = message_id
            && let Err(e) =
                self.store
                    .record_message_thread(platform.channel, &id, &acted.to_string())
        {
            tracing::warn!("recording inbound message id {id}: {e:#}");
        }
        Ok(acted)
    }

    /// Words, and where they go: the task in focus, a new task, or a number
    /// picking one from the list just shown.
    async fn on_text(
        &mut self,
        platform: &ThreadKey,
        text: String,
        files: Vec<Attachment>,
        message_id: Option<String>,
    ) -> Result<ThreadKey> {
        let command = command::parse(&text);
        let chat = platform.to_string();

        let carries_files = matches!(&command, Command::Prompt(_))
            || matches!(&command, Command::Task(body) if !body.is_empty());
        // A file sent with a *command* is not a prompt — a photo captioned
        // `/status` is still `/status` — so files reach the agent on the
        // `Prompt` and `/task <prompt>` arms alone. Logged rather than silent,
        // because a file that went nowhere without a word said is the failure
        // this whole path exists to stop.
        if !files.is_empty() && !carries_files {
            tracing::info!(
                thread = %platform,
                "{} file(s) sent with a command, not passed on",
                files.len()
            );
        }

        // `/task <prompt>` starts a new task immediately in one message.
        if let Command::Task(body) = command {
            if !body.is_empty() {
                self.picks.remove(&chat);
                self.busy_pending.remove(&chat);
                let key = self.begin_task(platform, &body, &files)?;
                self.hold(&key, body, files, message_id);
                return Ok(key);
            }
            self.picks.remove(&chat);
            self.busy_pending.remove(&chat);
            let key = self.focused_key(platform)?;
            self.release(&key).await?;
            self.on_task(&key)?;
            return Ok(key);
        }

        if let Command::Prompt(body) = command {
            if let Some(pending) = self.busy_pending.get(&chat).cloned() {
                if files.is_empty()
                    && let Some(choice) = bare_index(&body).and_then(BusyChoice::from_index)
                {
                    self.busy_pending.remove(&chat);
                    return self.run_busy_choice(pending, choice).await;
                }
                self.busy_pending.remove(&chat);
            }

            if let Some(listed) = self.picks.get(&chat).cloned() {
                if let Some(n) = bare_index(&body) {
                    self.picks.remove(&chat);
                    if let Some((_, task_id)) =
                        listed.iter().find(|(shown, _)| *shown as usize == n)
                    {
                        return self.focus_task(platform, task_id.clone());
                    }
                    let key = self.focused_key(platform)?;
                    self.say(&key, &format!("There is no {n}."))?;
                    return Ok(key);
                }
                // Any other reply closes the list and is handled as itself.
                // A number is only a switch for as long as the list is the
                // last thing this chat was asked.
                self.picks.remove(&chat);
            }

            let key = if self.armed.contains(&chat) && message_has_content(&body, &files) {
                self.begin_task(platform, &body, &files)?
            } else {
                self.focused_key(platform)?
            };
            // Held, not sent. The other half of one send — a caption behind
            // its photo — joins this same key, which is why a new task is
            // focused before the window closes and why a second plain message
            // does not become a second task.
            self.hold(&key, body, files, message_id);
            return Ok(key);
        }

        self.picks.remove(&chat);
        self.busy_pending.remove(&chat);

        let key = self.focused_key(platform)?;
        // A command about what is happening *now* must not wait behind a
        // message that is still collecting itself, and must not release it
        // either: `/stop` ends the running turn, `/new` resets the chat, and
        // `/allow` answers the question on screen. Everything else runs in the
        // order it was sent, which means after whatever was already waiting.
        if !answers_the_moment(&command) {
            self.release(&key).await?;
        }
        self.on_command(&key, command).await
    }

    /// Add a message to what this thread is collecting, and move the deadline.
    ///
    /// The indicator goes up here rather than when the turn starts, so the
    /// window costs nothing anyone can see.
    fn hold(
        &mut self,
        key: &ThreadKey,
        text: String,
        files: Vec<Attachment>,
        message_id: Option<String>,
    ) {
        let now = tokio::time::Instant::now();
        let held = self.held.entry(key.clone()).or_insert_with(|| Held {
            parts: Vec::new(),
            files: Vec::new(),
            message_ids: Vec::new(),
            due: now,
            limit: now + COALESCE_MAX,
        });

        if !text.trim().is_empty() {
            held.parts.push(text);
        }
        held.files.extend(files);
        if let Some(id) = message_id
            && !id.is_empty()
        {
            held.message_ids.push(id);
        }
        held.due = (now + COALESCE).min(held.limit);

        self.refresh_typing(key);
    }

    /// When the earliest waiting message is due, or far enough away to mean
    /// "never" while nothing is waiting.
    fn next_release(&self) -> tokio::time::Instant {
        self.held
            .values()
            .map(|held| held.due)
            .min()
            .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(3600))
    }

    /// When the earliest unsolicited async wakeup is due to settle, or far
    /// enough away to mean "never" while none is open.
    fn next_wakeup(&self) -> tokio::time::Instant {
        self.wakeups
            .values()
            .copied()
            .min()
            .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(3600))
    }

    fn begin_wakeup(&mut self, key: &ThreadKey) {
        if let Some(thread) = self.threads.get_mut(key) {
            thread.renderer.reset();
        }
        self.progress_sent.remove(key);
        self.idle.remove(key);
        self.wakeups
            .insert(key.clone(), tokio::time::Instant::now() + WAKEUP_SETTLE);
        // Start a fresh message so an async wakeup never edits over the
        // previous finished turn.
        self.queue(key, OutJob::NewTurn);
        self.refresh_typing(key);
    }

    fn touch_wakeup(&mut self, key: &ThreadKey) {
        if let Some(due) = self.wakeups.get_mut(key) {
            *due = tokio::time::Instant::now() + WAKEUP_SETTLE;
        }
    }

    async fn settle_due_wakeups(&mut self) -> Result<()> {
        let now = tokio::time::Instant::now();
        let due: Vec<ThreadKey> = self
            .wakeups
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(key, _)| key.clone())
            .collect();

        for key in due {
            let Some(thread) = self.threads.get(&key) else {
                self.wakeups.remove(&key);
                continue;
            };
            if thread.turn_running {
                self.wakeups.remove(&key);
                continue;
            }
            // Do not settle while waiting on a human approval or an in-flight
            // tool call (e.g. a long shell command or subagent inside a wakeup).
            if thread.pending.is_some() || thread.session.has_active_tools() {
                self.wakeups.insert(key, now + WAKEUP_SETTLE);
                continue;
            }
            self.settle_wakeup(&key).await?;
            self.announce_idle(&key);
        }
        Ok(())
    }

    async fn settle_wakeup(&mut self, key: &ThreadKey) -> Result<()> {
        if self.flush_open_wakeup(key)? {
            self.run_deferred(key).await?;
            self.drain_queued(key).await?;
        }
        Ok(())
    }

    /// Synchronously flush, journal, and clear an open async wakeup (if any).
    /// Returns `true` if there was content to finalize.
    fn flush_open_wakeup(&mut self, key: &ThreadKey) -> Result<bool> {
        self.wakeups.remove(key);
        let has_content = match self.threads.get_mut(key) {
            Some(thread) => {
                let has = thread.renderer.has_content();
                if has {
                    thread.renderer.apply(&AgentEvent::TurnEnd {
                        ok: true,
                        detail: None,
                    });
                } else {
                    thread.renderer.reset();
                }
                has
            }
            None => return Ok(false),
        };
        if has_content {
            self.finalize_turn(key)?;
        } else {
            self.stop_typing(key);
        }
        Ok(has_content)
    }

    async fn release_due(&mut self) -> Result<()> {
        let now = tokio::time::Instant::now();
        let ready: Vec<ThreadKey> = self
            .held
            .iter()
            .filter(|(_, held)| held.due <= now)
            .map(|(key, _)| key.clone())
            .collect();

        for key in ready {
            self.release(&key).await?;
        }
        Ok(())
    }

    /// Send what this thread was collecting as one prompt. A no-op when there
    /// is nothing waiting, which is what makes it safe to call before a
    /// command.
    async fn release(&mut self, key: &ThreadKey) -> Result<()> {
        let Some(held) = self.held.remove(key) else {
            return Ok(());
        };

        // Newline rather than a space: the parts were separate messages, and
        // two sentences run together read as one badly-punctuated sentence.
        let text = held.parts.join("\n");
        let title = task_title_from(&text, &held.files);
        let released = match compose(&text, &held.files) {
            Some(prompt) => {
                self.on_prompt_with_meta(key, prompt, title, held.message_ids)
                    .await
            }
            // Nothing to send: no words, and not one file arrived. Say why
            // instead of starting a turn about nothing.
            None => self.say(key, &nothing_arrived(&held.files)),
        };
        self.announce_idle(key);
        released
    }

    async fn on_command(&mut self, key: &ThreadKey, command: Command) -> Result<ThreadKey> {
        match command {
            Command::New => return self.on_new(key).await,
            Command::Close(args) => return self.on_close(key, &args).await,
            Command::Help => self.say(key, command::HELP)?,
            Command::Stop => self.on_stop(key).await?,
            Command::Task(_) => self.on_task(key)?,
            Command::Tasks => self.on_tasks(key)?,
            Command::Status => self.on_status(key).await?,
            Command::Cd(path) => self.on_cd(key, &path).await?,
            Command::Agent(name) => self.on_agent(key, &name).await?,
            Command::Resume(which) => self.on_resume(key, &which).await?,
            Command::Handoff { agent, words } => self.on_handoff(key, &agent, &words).await?,
            Command::Model(want) => self.on_model(key, want).await?,
            Command::Effort(want) => self.on_effort(key, want).await?,
            Command::Send(path) => self.on_send(key, &path).await?,
            Command::Schedules(arg) => self.on_schedules(key, &arg)?,
            Command::Log => self.on_log(key)?,
            Command::Auto(want) => self.on_auto(key, want).await?,
            Command::Allow => self.decide(key, Decision::allow(), None).await?,
            Command::Deny(why) => self.decide(key, Decision::deny(why), None).await?,
            // Held and released as a turn by `hold`/`release`; a prompt does
            // not reach here from a chat.
            Command::Prompt(text) => self.on_prompt(key, &text).await?,
        }
        Ok(key.clone())
    }

    async fn on_prompt(&mut self, key: &ThreadKey, text: &str) -> Result<()> {
        self.on_prompt_with_meta(key, text.into(), task_title_from(text, &[]), Vec::new())
            .await
    }

    async fn on_prompt_with_meta(
        &mut self,
        key: &ThreadKey,
        prompt: Prompt,
        title: String,
        message_ids: Vec<String>,
    ) -> Result<()> {
        let record = prompt.as_text();
        self.start_turn_inner(key, &prompt, &record, Some((title, message_ids)))
            .await
            .map(|_| ())
    }

    /// Hand the agent a prompt. `record` is what the journal says was asked,
    /// which for a handoff is the person's words rather than the whole
    /// preamble. `Ok(false)` is a turn refused as busy, already said.
    async fn start_turn(
        &mut self,
        key: &ThreadKey,
        prompt: impl Into<Prompt>,
        record: &str,
    ) -> Result<bool> {
        self.start_turn_inner(key, &prompt.into(), record, None)
            .await
    }

    async fn start_turn_inner(
        &mut self,
        key: &ThreadKey,
        prompt: &Prompt,
        record: &str,
        busy_meta: Option<(String, Vec<String>)>,
    ) -> Result<bool> {
        self.ensure_thread(key).await?;
        self.maybe_announce_audio(key)?;
        // One turn at a time, per task. When busy, hold the message briefly so
        // the user can choose to queue it for this task or run it immediately
        // as a new subtask — without having to retype it.
        let mut accepted = self
            .threads
            .get_mut(key)
            .expect("just ensured")
            .session
            .prompt(prompt)
            .await;
        if accepted.is_err()
            && self
                .threads
                .get(key)
                .is_some_and(|thread| !thread.session.is_alive())
        {
            // The subprocess died before we could write the prompt; drop the
            // dead handle, respawn (resuming the saved session_id), and retry
            // once instead of presenting a dead pipe as "Busy".
            if let Some(mut dead) = self.threads.remove(key) {
                let _ = dead.session.shutdown().await;
            }
            self.ensure_thread(key).await?;
            self.maybe_announce_audio(key)?;
            accepted = self
                .threads
                .get_mut(key)
                .expect("just ensured")
                .session
                .prompt(prompt)
                .await;
        }
        if let Err(e) = accepted {
            if let Some((title, message_ids)) = busy_meta {
                let chat = key.platform().to_string();
                let token = question_token();
                self.picks.remove(&chat);
                self.busy_pending.insert(
                    chat,
                    PendingBusy {
                        task: key.clone(),
                        token: token.clone(),
                        prompt: prompt.clone(),
                        title,
                        message_ids,
                    },
                );
                let buttons = self
                    .channel(key)
                    .is_some_and(|channel| channel.offers_choices());
                if buttons {
                    let note = format!(
                        "Busy — {e}.\n\nQueue it, interrupt and send now, or start a new subtask? \
                         (Or /stop to interrupt.)"
                    );
                    self.offer(
                        key,
                        &note,
                        vec![
                            ("Queue for this task".into(), format!("queue:{token}")),
                            ("Interrupt & send now".into(), format!("sendnow:{token}")),
                            ("New subtask".into(), format!("subtask:{token}")),
                        ],
                    )?;
                } else {
                    let note = format!(
                        "Busy — {e}.\n\n1. Queue for this task\n2. Interrupt & send now\n3. Start a new subtask with it\n\n\
                         Reply 1, 2 or 3 (or /stop to interrupt)."
                    );
                    self.say(key, &note)?;
                }
            } else {
                self.say(key, &format!("Busy — {e}."))?;
            }
            return Ok(false);
        }

        let agent = self.state(key)?.agent;
        // If an unsolicited async wakeup was still open in its quiet window,
        // flush and settle it before clearing the renderer for the new turn so
        // none of it is lost.
        if self.wakeups.contains_key(key) {
            self.flush_open_wakeup(key)?;
        }
        self.journal.request(key, &agent, record);

        let thread = self.threads.get_mut(key).expect("just ensured");
        thread.renderer.reset();
        thread.turn_running = true;
        thread.limited = false;
        self.progress_sent.remove(key);

        // A new turn grows a new message rather than continuing the last one's.
        self.queue(key, OutJob::NewTurn);

        // Straight away rather than on the next tick: the gap between sending
        // a prompt and seeing anything at all is exactly what this is for.
        self.refresh_typing(key);
        Ok(true)
    }

    /// The last finished turn in full: every tool call on a line of its own,
    /// and the narration between them that the chat was spared.
    ///
    /// What replaced the ssh pointer. The detail is there for whoever wants
    /// it, in the chat they are already in, and only when they ask.
    fn on_log(&mut self, key: &ThreadKey) -> Result<()> {
        let Some(log) = self.transcripts.get(key).cloned() else {
            return self.say(key, "No finished turn to show yet.");
        };
        for page in render::split(&log, WHOLE_PAGE_BUDGET) {
            if !self.queue(key, OutJob::Say(page)) {
                break;
            }
        }
        Ok(())
    }

    async fn on_new(&mut self, key: &ThreadKey) -> Result<ThreadKey> {
        let platform = key.platform();
        let chat = platform.to_string();

        // `/new` starts completely fresh: stop and remove every subtask in
        // this chat so nothing from the previous conversation lingers.
        let subtasks: Vec<ThreadKey> = self
            .tasks_of(&platform)?
            .into_iter()
            .filter(|task| task.task_id.is_some())
            .collect();
        let closed_count = subtasks.len();
        for subtask in subtasks {
            self.remove_task(&subtask).await?;
        }

        self.armed.remove(&chat);
        self.picks.remove(&chat);
        self.busy_pending.remove(&chat);
        self.held.remove(&platform);
        self.queued.remove(&platform);
        self.store.set_focus(&chat, None)?;

        self.drop_session(&platform, "dropped by /new").await;
        self.stop_typing(&platform);

        // Something else begins: no agent's old conversation is resumed by a
        // later switch, and no handoff carries the last task's history.
        self.store.forget_parked(&chat)?;
        let cancelled_schedules = self.store.cancel_schedules_for_chat(&chat)?;
        self.refresh_next_schedule();
        self.journal.reset(&platform);

        let mut state = self.state(&platform)?;
        // Forget the agent's handle rather than inventing one: the next turn
        // starts a conversation and the agent tells us what to call it.
        state.session_id = None;
        state.effort = None;
        state.requested_effort = None;
        // And start where an agent launched from Omarchy starts (or wherever
        // OMATETHER_WORK_DIR says), rather than
        // wherever the last session happened to leave this thread. `/new` is
        // the "begin something else" command, and the directory the previous
        // task ran in is a worse guess at the next task's than the one place
        // work is kept. /cd is still one message away.
        //
        // Checked here rather than at startup so that creating the directory
        // takes effect without a restart — and a machine that has no ~/Work
        // keeps the thread where it was, because sending a session somewhere
        // that is not there fails later, at the spawn, where the reason is
        // much harder to see.
        match self.fresh_cwd.as_ref().filter(|dir| dir.is_dir()) {
            Some(dir) => state.cwd = dir.to_string_lossy().to_string(),
            None => tracing::debug!(
                "no fresh-session directory; staying in {}",
                shown_cwd(&state.cwd)
            ),
        }
        self.store.put(&state)?;
        self.labeled.insert(chat, false);

        {
            let defaults = self.resolve_defaults(&platform, &state).await;
            let mut dirty = false;
            if let Some(model) = defaults.model
                && state.model.as_deref() != Some(model.as_str())
            {
                state.model = Some(model);
                dirty = true;
            }
            if let Some(effort) = defaults.effort
                && state.effort.as_deref() != Some(effort.as_str())
            {
                state.effort = Some(effort);
                dirty = true;
            }
            if dirty {
                self.store.put(&state)?;
            }
        }

        let mut prefix = match closed_count {
            0 => String::new(),
            1 => "Closed 1 subtask. ".to_string(),
            n => format!("Closed {n} subtasks. "),
        };
        if cancelled_schedules > 0 {
            let noun = if cancelled_schedules == 1 {
                "schedule"
            } else {
                "schedules"
            };
            prefix.push_str(&format!("Cancelled {cancelled_schedules} {noun}. "));
        }
        self.say(
            &platform,
            &format!(
                "{prefix}New {} session in {}.\nmodel {}",
                state.agent,
                shown_cwd(&state.cwd),
                model_label(&state)
            ),
        )?;
        Ok(platform)
    }

    /// Best-effort lookup of the model and effort this thread's agent will run,
    /// so `/new`, `/agent` and `/status` report them right away rather than
    /// deferring until the first turn.
    async fn resolve_defaults(
        &mut self,
        key: &ThreadKey,
        state: &crate::store::ThreadState,
    ) -> agent::ActiveDefaults {
        if let Some(thread) = self.threads.get(key) {
            let model = thread.session.current_model();
            let effort = thread.session.current_effort();
            if model.is_some() || effort.is_some() {
                return agent::ActiveDefaults { model, effort };
            }
        }
        let cwd = PathBuf::from(&state.cwd);
        match &self.model_probe {
            ModelProbe::Live => {
                let mut defaults = agent::probe_defaults(
                    &state.agent,
                    &cwd,
                    state.requested_model.as_deref(),
                    state.requested_effort.as_deref(),
                )
                .await;
                if defaults.model.is_some() {
                    return defaults;
                }
                // Only fall back to prewarming a live handshake when neither
                // settings nor a prior turn named a model and the directory
                // exists — e.g. Claude/Copilot with no configured `model`.
                if state.model.is_none()
                    && state.requested_model.is_none()
                    && agent::supports_session_prewarm(&state.agent)
                    && cwd.is_dir()
                    && self.ensure_thread(key).await.is_ok()
                    && let Some(thread) = self.threads.get(key)
                {
                    defaults.model = thread.session.current_model();
                    if defaults.effort.is_none() {
                        defaults.effort = thread.session.current_effort();
                    }
                }
                defaults
            }
            #[cfg(test)]
            ModelProbe::Disabled | ModelProbe::Stub(_) => self
                .model_probe
                .catalog(&state.agent, &cwd, state.requested_model.as_deref(), None)
                .await
                .map(|c| agent::ActiveDefaults {
                    model: c.current,
                    effort: c.current_effort,
                })
                .unwrap_or_default(),
        }
    }

    async fn on_stop(&mut self, key: &ThreadKey) -> Result<()> {
        // A message still inside its coalescing window has not become a turn
        // yet, and "stop" plainly means don't. Dropped here, rather than left
        // to start a turn half a second after being called off — the person
        // can see what they just sent, and the interrupt has to cover it.
        let dropped = self.held.remove(key).is_some();
        let cleared = self.queued.remove(key).unwrap_or_default();
        let cleared_queue = cleared.len();
        // A scheduled job called off this way counts as its run: a one-shot
        // is done, a cron waits for its next time.
        for id in cleared.iter().filter_map(|q| q.schedule) {
            self.consume_queued_schedule(id);
        }
        // A switch the agent queued for the end of this turn goes with it:
        // stop means stop, not "stop, and then hand over".
        self.deferred.remove(key);

        self.journal_unfinished(key, "stopped by /stop");
        self.wakeups.remove(key);
        match self.threads.get_mut(key) {
            Some(thread) => {
                thread.session.cancel().await?;
                thread.renderer.reset();
                thread.turn_running = false;
                thread.pending = None;
                self.stop_typing(key);
                if cleared_queue > 0 {
                    self.say(key, &format!("Stopped (cleared {cleared_queue} queued)."))
                } else {
                    self.say(key, "Stopped.")
                }
            }
            None if dropped || cleared_queue > 0 => {
                self.say(key, "Dropped that — nothing had started yet.")
            }
            None => self.say(key, "Nothing running."),
        }
    }

    async fn on_status(&mut self, key: &ThreadKey) -> Result<()> {
        let mut state = self.state(key)?;

        if state.model.is_none() || state.effort.is_none() {
            let defaults = self.resolve_defaults(key, &state).await;
            let mut dirty = false;
            if state.model.is_none() && defaults.model.is_some() {
                state.model = defaults.model;
                dirty = true;
            }
            if state.effort.is_none() && defaults.effort.is_some() {
                state.effort = defaults.effort;
                dirty = true;
            }
            if dirty {
                self.store.put(&state)?;
            }
        }

        let (running, awaiting, live_agent, hears) = match self.threads.get(key) {
            Some(thread) => (
                thread.session.is_busy(),
                thread.pending.as_ref().map(|p| p.tool.clone()),
                Some(thread.session.name()),
                Some(thread.session.accepts_audio()),
            ),
            None => (false, None, None, None),
        };

        let mut note = format!(
            "agent    {}\nmodel    {}\ndir      {}\nsession  {}\nstate    {}\ntools    {}",
            live_agent.unwrap_or(&state.agent),
            model_label(&state),
            shown_cwd(&state.cwd),
            state.session_id.as_deref().unwrap_or("(new)"),
            if running { "turn running" } else { "idle" },
            approvals(&state.agent, state.auto)
        );
        // Only once a session is live: it is the process's handshake that
        // says so, and it depends on the installed CLI's version.
        if let Some(hears) = hears {
            note.push_str(&format!("\nvoice    {}", voice_label(hears)));
        }
        if let Some(tool) = awaiting {
            note.push_str(&format!("\nwaiting  decision on {tool}"));
        }
        let queued = self.queued.get(key).map_or(0, VecDeque::len);
        if queued > 0 {
            note.push_str(&format!("\nqueued   {queued}"));
        }
        let schedules = self
            .store
            .list_active_schedules_for_chat(&key.platform().to_string())
            .map(|list| list.len())
            .unwrap_or(0);
        if schedules > 0 {
            note.push_str(&format!("\nschedules {schedules}"));
        }
        if self.chat_is_labeled(key) {
            note.push_str(&format!(
                "\ntask     [{}] {}",
                task_number(key),
                self.task_title(key)
            ));
        }
        self.say(key, &note)
    }

    /// Arm the next message as a new task, or cancel that if it is already armed.
    fn on_task(&mut self, key: &ThreadKey) -> Result<()> {
        let platform = key.platform();
        let chat = platform.to_string();
        if self.armed.remove(&chat) {
            return self.say(
                key,
                "Cancelled. The next message stays in this conversation.",
            );
        }
        self.arm(&platform)
    }

    /// The numbered list. On a channel with buttons each row is one, and so is
    /// "New task". On one without, the reply is the number.
    fn on_tasks(&mut self, key: &ThreadKey) -> Result<()> {
        let platform = key.platform();
        let chat = platform.to_string();
        let tasks = self.tasks_of(&platform)?;
        let focus = self.focused_key(&platform)?;

        let mut lines = Vec::with_capacity(tasks.len());
        let mut ids = Vec::with_capacity(tasks.len());
        let mut choices = Vec::with_capacity(tasks.len() + 1);
        for task in &tasks {
            let number = task_number(task);
            let title = self.task_title(task);
            let here = if task == &focus { " · this one" } else { "" };
            let line = format!("{number}. {title} — {}{here}", self.task_phase(task));
            ids.push((number, task.task_id.clone()));
            let data = match &task.task_id {
                Some(id) => format!("use:{id}"),
                None => "use:".to_string(),
            };
            choices.push((line.clone(), data));
            lines.push(line);
        }
        self.picks.insert(chat, ids);

        let mut text = lines.join("\n");
        text.push_str("\n\nReply with a number to switch");
        if self
            .channel(&focus)
            .is_some_and(|channel| channel.routes_replies())
        {
            text.push_str(", or reply to any message from a task to go back to it");
        }
        text.push_str(". /task, then your next message, starts another.");
        if self
            .channel(&focus)
            .is_some_and(|channel| channel.offers_choices())
        {
            choices.push(("New task".into(), "new".into()));
        }
        self.offer(&focus, &text, choices)
    }

    /// Close one or more subtasks by number, `all` subtasks, or the current
    /// task if none are named. Main (task 1) is never closed: `/new` resets it.
    async fn on_close(&mut self, key: &ThreadKey, args: &str) -> Result<ThreadKey> {
        let platform = key.platform();
        let trimmed = args.trim();
        let numbers = if trimmed.is_empty() {
            vec![task_number(key)]
        } else if trimmed.eq_ignore_ascii_case("all") {
            let all: Vec<u32> = self
                .tasks_of(&platform)?
                .into_iter()
                .filter(|task| task.task_id.is_some())
                .map(|task| task_number(&task))
                .collect();
            if all.is_empty() {
                self.say(key, "No subtasks to close.")?;
                return Ok(key.clone());
            }
            all
        } else {
            let mut parsed = Vec::new();
            for part in trimmed.split(|c: char| c.is_whitespace() || c == ',') {
                if part.is_empty() {
                    continue;
                }
                match part.parse::<u32>() {
                    Ok(n) => {
                        if !parsed.contains(&n) {
                            parsed.push(n);
                        }
                    }
                    Err(_) => {
                        self.say(
                            key,
                            &format!(
                                "Usage: /close [number ... | all]\n\n'{part}' is not a task number. \
                                 Send /tasks to list them."
                            ),
                        )?;
                        return Ok(key.clone());
                    }
                }
            }
            parsed
        };

        match self.close_tasks(&platform, &numbers).await {
            Ok((closed, returned_to_main)) => {
                let target = if returned_to_main {
                    platform
                } else {
                    key.clone()
                };
                let mut msg = format!("Closed {}.", closed.join(", "));
                if returned_to_main {
                    msg.push_str(" Back on [1] main.");
                }
                self.say(&target, &msg)?;
                Ok(target)
            }
            Err(reason) => {
                self.say(key, &reason)?;
                Ok(key.clone())
            }
        }
    }

    /// Validate and remove the named subtasks from `platform`.
    /// Returns the human-readable labels of closed tasks and whether focus
    /// moved back to main because the focused task was among those closed.
    async fn close_tasks(
        &mut self,
        platform: &ThreadKey,
        numbers: &[u32],
    ) -> std::result::Result<(Vec<String>, bool), String> {
        if numbers.is_empty() {
            return Err("Say which task number to close; /tasks lists them.".into());
        }
        let existing = self
            .tasks_of(platform)
            .map_err(|e| format!("reading tasks: {e:#}"))?;
        let mut targets = Vec::with_capacity(numbers.len());
        for &number in numbers {
            if number == 1 {
                return Err("Cannot close task 1 (main). Send /new to reset it instead.".into());
            }
            let Some(task) = existing
                .iter()
                .find(|task| task_number(task) == number)
                .cloned()
            else {
                return Err(format!(
                    "There is no task {number}. Send /tasks to list them."
                ));
            };
            if !targets.contains(&task) {
                targets.push(task);
            }
        }

        let chat = platform.to_string();
        let focus = self
            .focused_key(platform)
            .map_err(|e| format!("reading focus: {e:#}"))?;
        let mut returned_to_main = false;
        let mut labels = Vec::with_capacity(targets.len());

        for target in targets {
            let label = format!("[{}] {}", task_number(&target), self.task_title(&target));
            if focus == target {
                self.store
                    .set_focus(&chat, None)
                    .map_err(|e| format!("updating focus: {e:#}"))?;
                returned_to_main = true;
            }
            self.remove_task(&target)
                .await
                .map_err(|e| format!("closing {label}: {e:#}"))?;
            labels.push(label);
        }

        Ok((labels, returned_to_main))
    }

    /// Shut down a subtask's live session and erase every trace of it from
    /// memory, journal and SQLite.
    async fn remove_task(&mut self, target: &ThreadKey) -> Result<()> {
        let platform = target.platform();
        let chat = platform.to_string();

        self.drop_session(target, "closed").await;
        if self
            .busy_pending
            .get(&chat)
            .is_some_and(|pending| pending.task == *target)
        {
            self.busy_pending.remove(&chat);
        }
        if self.typing.remove(target).is_some() && !self.chat_still_working(target) {
            self.queue(&platform, OutJob::Typing { on: false });
        }
        self.picks.remove(&chat);
        self.forget_task(target);
        self.store.delete_thread(&target.to_string())?;
        self.refresh_next_schedule();

        let many = self.store.thread_keys(&chat)?.len() > 1;
        self.labeled.insert(chat, many);
        tracing::info!(thread = %target, "closed task");
        Ok(())
    }

    /// Drop everything held in memory for `target` alone.
    ///
    /// `Core` is destructured without `..` on purpose: a field added later
    /// does not compile until it is placed in one list or the other here, so
    /// a closed task cannot leave state behind in a map nobody remembered.
    fn forget_task(&mut self, target: &ThreadKey) {
        let Core {
            // Keyed by thread: forgotten with it.
            outboxes,
            threads,
            typing,
            idle,
            held,
            wakeups,
            transcripts,
            journal,
            progress_sent,
            queued,
            titles,
            spawned,
            deferred,
            // Keyed by chat, or not per thread at all. The chat-keyed ones are
            // cleared by whoever closes the task, which knows whether the
            // chat's entry belonged to it.
            store: _,
            spill_dir: _,
            state_dir: _,
            default_agent: _,
            channels: _,
            default_cwd: _,
            fresh_cwd: _,
            armed: _,
            picks: _,
            busy_pending: _,
            labeled: _,
            control: _,
            calls: _,
            agent_tx: _,
            agent_rx: _,
            model_probe_tx: _,
            model_probe_rx: _,
            model_probe: _,
            resume_sources: _,
            resume_tx: _,
            resume_rx: _,
            next_schedule_at: _,
            audio_announced: _,
        } = self;
        outboxes.remove(target);
        threads.remove(target);
        typing.remove(target);
        idle.remove(target);
        held.remove(target);
        wakeups.remove(target);
        transcripts.remove(target);
        journal.reset(target);
        progress_sent.remove(target);
        queued.remove(target);
        titles.remove(target);
        spawned.remove(&target.to_string());
        deferred.remove(target);
    }

    /// Read or change this thread's approval mode.
    ///
    /// Per thread rather than global: the phone that runs errands against a
    /// scratch directory and the one pointed at a repo you care about are the
    /// same product, and only the person holding it knows which is which.
    async fn on_auto(&mut self, key: &ThreadKey, want: Option<bool>) -> Result<()> {
        let mut state = self.state(key)?;

        let want = match want {
            Some(want) => want,
            None => {
                let note = format!(
                    "Tool calls: {}.\n\n/auto on approves them without asking; \
                     /auto off asks first, for commands, edits and deletes.",
                    approvals(&state.agent, state.auto)
                );
                return self.say(key, &note);
            }
        };

        if state.auto != want {
            state.auto = want;
            self.store.put(&state)?;
            if let Some(thread) = self.threads.get_mut(key) {
                thread.auto = want;
            }
        }

        // Say what it means, not just which way the switch went. This is the
        // one setting that decides whether a message can run a shell command
        // with nobody looking.
        let note = if want {
            "Auto mode on. Tool calls run without asking — you will see each \
             one in the reply as it happens, after it has run. /auto off to be \
             asked first."
                .to_string()
        } else {
            let detail = if agent::gates(&state.agent) {
                "Commands, edits and deletes will wait for Allow or Deny.".to_string()
            } else {
                format!(
                    "This agent approves its own tools, though — the gate \
                     only applies to {}. /agent \
                     claude to get it back.",
                    agent::gating_agents().join(", ")
                )
            };
            format!("Auto mode off. {detail}")
        };
        self.say(key, &note)
    }

    async fn on_cd(&mut self, key: &ThreadKey, path: &str) -> Result<()> {
        if path.is_empty() {
            return self.say(key, "Usage: /cd <path>");
        }

        let expanded = expand_home(path);
        if !expanded.is_dir() {
            let note = format!(
                "Not a directory: {}",
                crate::platform::display_path(&expanded)
            );
            return self.say(key, &note);
        }

        // The working directory is fixed when the agent process starts, so
        // changing it means a new session. Simpler than trying to move a live
        // conversation, and the old one is still resumable by its id.
        self.drop_session(key, "dropped by /cd").await;

        let mut state = self.state(key)?;
        state.cwd = expanded.to_string_lossy().to_string();
        state.session_id = None;
        self.store.put(&state)?;
        // A conversation another agent began in the old directory is not one
        // to wake up in this one. The journal stays: the task may well have
        // moved with the directory, and a handoff should still know it.
        self.store.forget_parked(&key.to_string())?;
        self.journal.note(
            key,
            &format!("working directory is now {}", shown_cwd(&state.cwd)),
        );

        let note = format!("Working in {}. New session.", shown_cwd(&state.cwd));
        self.say(key, &note)
    }

    /// Switch agents. Each has its own conversation: the one being left is
    /// parked, and one this thread had with the new agent before is resumed.
    /// Nothing is carried across — that is `/handoff`.
    async fn on_agent(&mut self, key: &ThreadKey, name: &str) -> Result<()> {
        if name.is_empty() {
            let state = self.state(key)?;
            let known = agent::available_agents();
            let note = format!("Using {}. Available: {}", state.agent, known.join(", "));
            return self.say(key, &note);
        }

        let Some(switch) = self.switch_agent(key, name).await? else {
            return Ok(());
        };
        let state = self.state(key)?;
        let mut note = format!("Now using {name} in {}.", shown_cwd(&state.cwd));
        if switch.resumed {
            note.push_str(&format!(
                " Back in its earlier conversation — it has not seen what {} did \
                 since; /handoff {name} would tell it.",
                switch.from
            ));
        }
        note.push_str(&format!("\nmodel {}", model_label(&state)));
        note.push_str(&switch_warning(name));
        self.say(key, &note)
    }

    /// `/resume [agent] [last|n|id]`: list the sessions started outside this
    /// service, or take one over. Looked up off this task; the rest happens
    /// in [`Core::on_resume_found`].
    async fn on_resume(&mut self, key: &ThreadKey, words: &str) -> Result<()> {
        let (only, which) = takeover::parse_request(words);
        let held = self.store.held_session_ids()?;
        self.start_resume_lookup(
            key,
            held,
            ResumeLookup {
                only,
                list: which.is_empty(),
                which,
                answer: None,
            },
        );
        Ok(())
    }

    fn start_resume_lookup(&self, key: &ThreadKey, held: HashSet<String>, lookup: ResumeLookup) {
        let sources = self.resume_sources.clone();
        let tx = self.resume_tx.clone();
        let key = key.clone();
        tokio::spawn(async move {
            let found = takeover::gather(sources, lookup.only, held, takeover::LIST).await;
            tx.send((key, lookup, found)).ok();
        });
    }

    /// `omatether resume …` from an agent: looked up off this task like
    /// `/resume`, and answered when the lookup is back. Anything else is
    /// handed back for [`Core::on_control`].
    fn start_control_resume(
        &mut self,
        request: control::Request,
        answer: oneshot::Sender<control::Reply>,
    ) -> Option<(control::Request, oneshot::Sender<control::Reply>)> {
        let (only, which, list) = match &request.op {
            control::Op::ResumeList { agent } => {
                let agent = agent.trim();
                let (only, _) = takeover::parse_request(agent);
                if !agent.is_empty() && only.is_none() {
                    answer
                        .send(control::Reply::err(format!(
                            "unknown agent '{agent}' — try one of: {}",
                            agent::available_agents().join(", ")
                        )))
                        .ok();
                    return None;
                }
                (only, String::new(), true)
            }
            control::Op::Resume { session } => {
                let (only, which) = takeover::parse_request(session);
                (only, which, false)
            }
            _ => return Some((request, answer)),
        };
        // An unknown thread is on_control's to report.
        let Some(key) = self.spawned.get(&request.thread).cloned() else {
            return Some((request, answer));
        };
        match self.store.held_session_ids() {
            Ok(held) => self.start_resume_lookup(
                &key,
                held,
                ResumeLookup {
                    only,
                    which,
                    list,
                    answer: Some(answer),
                },
            ),
            Err(e) => {
                answer.send(control::Reply::err(format!("{e:#}"))).ok();
            }
        }
        None
    }

    /// A `/resume` lookup is back: list, take over, or, for an agent asking
    /// mid-turn, queue the takeover for when its turn ends.
    async fn on_resume_found(
        &mut self,
        key: &ThreadKey,
        lookup: ResumeLookup,
        found: Vec<takeover::Found>,
    ) -> Result<()> {
        let ResumeLookup {
            only,
            which,
            list,
            answer,
        } = lookup;
        let now = std::time::SystemTime::now();

        let Some(answer) = answer else {
            if list {
                let mut note = takeover::format_list(&found, only, now);
                if !found.is_empty() {
                    let command = takeover::command_for(only);
                    note.push_str(&format!(
                        "\n\n{command} last, or {command} <n>, to carry one on here."
                    ));
                }
                return self.say(key, &note);
            }
            return match takeover::pick(&found, &which, only) {
                Ok(target) => {
                    let target = target.clone();
                    self.take_over(key, &target).await
                }
                Err(why) => self.say(key, &why),
            };
        };

        if list {
            answer
                .send(Reply::ok(takeover::format_list(&found, only, now)))
                .ok();
            return Ok(());
        }
        let target = match takeover::pick(&found, &which, only) {
            Ok(target) => target.clone(),
            Err(why) => {
                answer.send(Reply::err(why)).ok();
                return Ok(());
            }
        };
        if let Some(reason) = agent::unavailable_reason(target.agent) {
            answer.send(Reply::err(reason)).ok();
            return Ok(());
        }
        let what = format!(
            "taking over “{}” ({} in {})",
            target.title,
            target.agent,
            takeover::tilde(&target.cwd)
        );
        let warning = still_open_warning(&target);
        if self.threads.get(key).is_some_and(|t| t.turn_running) || self.wakeups.contains_key(key) {
            // Queued as found: by the time this turn ends, "last" may name
            // something else.
            self.deferred
                .entry(key.clone())
                .or_default()
                .push(control::Op::TakeOver {
                    agent: target.agent.to_string(),
                    id: target.id.clone(),
                    cwd: target.cwd.to_string_lossy().to_string(),
                    title: target.title.clone(),
                });
            answer
                .send(Reply::ok(format!(
                    "Queued: {what} when this turn ends. Finish your reply now; \
                     this session ends after it, and the person's next message \
                     goes to the one taken over. /stop calls it off.{warning}"
                )))
                .ok();
            return Ok(());
        }
        let reply = match self.take_over(key, &target).await {
            Ok(()) => Reply::ok(format!("Done: {what}.{warning}")),
            Err(e) => Reply::err(format!("{e:#}")),
        };
        answer.send(reply).ok();
        Ok(())
    }

    /// Point this thread at a session someone started in a terminal: its
    /// agent, its directory, its id. The next message resumes it.
    ///
    /// Shaped like `/cd` rather than `/agent`: the directory changes, so what
    /// is parked here belongs to the old one and is let go. The model is let
    /// go too, so the session runs on its agent's default — the terminal's
    /// choice of model is not recorded anywhere this can read.
    async fn take_over(&mut self, key: &ThreadKey, target: &takeover::Found) -> Result<()> {
        if let Some(reason) = agent::unavailable_reason(target.agent) {
            return self.say(key, &reason);
        }
        self.drop_session(key, "cut off by taking over another session")
            .await;

        let mut state = self.state(key)?;
        let before = state.session_id.take();
        state.agent = target.agent.to_string();
        state.cwd = target.cwd.to_string_lossy().to_string();
        state.session_id = Some(target.id.clone());
        state.model = None;
        state.requested_model = None;
        state.effort = None;
        state.requested_effort = None;
        self.store.put(&state)?;
        self.store.forget_parked(&key.to_string())?;
        self.journal.note(
            key,
            &format!(
                "took over {} session {}, started outside this service, in {}{}",
                target.agent,
                target.id,
                shown_cwd(&state.cwd),
                before
                    .map(|id| format!(" (this thread's session {id} was let go)"))
                    .unwrap_or_default()
            ),
        );

        let note = format!(
            "Took over “{}” — {} in {}. Your next message carries it on.{}",
            target.title,
            target.agent,
            takeover::tilde(&target.cwd),
            still_open_warning(target)
        );
        self.say(key, &note)
    }

    /// Pass the thread to another agent and start it on the work at once,
    /// pointed at a file of what happened so far.
    ///
    /// The motivating case is the agent in charge hitting its usage limit
    /// mid-task: it cannot be asked for a summary, so the summary is what this
    /// side saw — requests, the agent's words, which tools ran — and the
    /// working tree, which is where the real state of the work is.
    async fn on_handoff(&mut self, key: &ThreadKey, name: &str, words: &str) -> Result<()> {
        if name.is_empty() {
            let state = self.state(key)?;
            let others: Vec<&str> = agent::available_agents()
                .into_iter()
                .filter(|agent| *agent != state.agent)
                .collect();
            let note = format!(
                "Usage: /handoff <agent> [what to do]\n\nPasses this task from {} to \
                 another agent with what has happened so far, and starts it \
                 working. Available: {}",
                state.agent,
                others.join(", ")
            );
            return self.say(key, &note);
        }
        let current = self.state(key)?.agent;
        if agent::canonical_name(name).unwrap_or(name) == current {
            return self.say(key, &format!("{current} already has this thread."));
        }

        let Some(switch) = self.switch_agent(key, name).await? else {
            return Ok(());
        };
        self.hand_over(key, name, switch, words).await
    }

    /// The half of `/handoff` after the switch: write the file, say so, and
    /// start the new agent on it.
    async fn hand_over(
        &mut self,
        key: &ThreadKey,
        name: &str,
        switch: Switch,
        words: &str,
    ) -> Result<()> {
        let state = self.state(key)?;
        let slice = self
            .journal
            .since(key, switch.seen.unwrap_or(0), journal::HANDOFF_BUDGET);
        let Some(slice) = slice else {
            // Nothing recorded to pass on: a thread that never ran a turn
            // here, or one the new agent has already seen all of.
            let mut note = format!(
                "Now using {name} in {}. There is nothing recorded that it has not seen.",
                shown_cwd(&state.cwd)
            );
            note.push_str(&switch_warning(name));
            self.say(key, &note)?;
            if !words.is_empty() {
                self.start_turn(key, words, words).await?;
            }
            return Ok(());
        };

        let inbox = self.state_dir.join("in");
        let file = match journal::write_handoff(
            &inbox,
            key,
            &switch.from,
            &slice,
            &self.journal.path(key),
        ) {
            Ok(file) => file,
            Err(e) => {
                let note = format!(
                    "Now using {name}, but the handoff file could not be written ({e}), \
                     so it starts without the history."
                );
                return self.say(key, &note);
            }
        };

        let prompt = handoff_prompt(&switch, &file, words);
        let record = if words.is_empty() {
            format!("(handoff from {}: carry on)", switch.from)
        } else {
            format!("(handoff from {}) {words}", switch.from)
        };

        let mut note = format!(
            "Handing over to {name} in {}{}.",
            shown_cwd(&state.cwd),
            if switch.resumed {
                ", in its earlier conversation, with what happened since it left"
            } else {
                " with what has happened so far"
            }
        );
        note.push_str(&switch_warning(name));
        self.say(key, &note)?;
        self.start_turn(key, &prompt, &record).await?;
        Ok(())
    }

    /// Move the thread to another agent: park the one in charge, resume this
    /// thread's earlier conversation with the new one if there was one.
    /// `None` means it could not happen, and the reason has been said.
    async fn switch_agent(&mut self, key: &ThreadKey, name: &str) -> Result<Option<Switch>> {
        // Before the running session is touched: a switch that cannot happen
        // must not cost the conversation it would have replaced.
        if let Some(reason) = agent::unavailable_reason(name) {
            let mut chars = reason.chars();
            let note = match chars.next() {
                Some(first) => first.to_uppercase().chain(chars).collect(),
                None => reason,
            };
            self.say(key, &note)?;
            return Ok(None);
        }

        self.drop_session(key, &format!("cut off by a switch to {name}"))
            .await;

        let mut state = self.state(key)?;
        let from = std::mem::replace(&mut state.agent, name.to_string());
        let thread = key.to_string();

        // Only a conversation worth resuming is parked. One that never got a
        // session id never ran a turn, and parking it would make the next
        // switch back announce a resume of nothing.
        if state.session_id.is_some() {
            self.store.park(
                &thread,
                &from,
                &crate::store::Parked {
                    session_id: state.session_id.clone(),
                    model: state.model.clone(),
                    requested_model: state.requested_model.clone(),
                    effort: state.effort.clone(),
                    requested_effort: state.requested_effort.clone(),
                    seen: self.journal.len(key),
                },
            )?;
        }

        // A model name is one agent's vocabulary — `opus` means nothing to
        // codex — so what comes back is the new agent's own, or nothing.
        let parked = self.store.parked(&thread, name)?;
        let resumed = parked.as_ref().is_some_and(|p| p.session_id.is_some());
        state.session_id = parked.as_ref().and_then(|p| p.session_id.clone());
        state.model = parked.as_ref().and_then(|p| p.model.clone());
        state.requested_model = parked.as_ref().and_then(|p| p.requested_model.clone());
        state.effort = parked.as_ref().and_then(|p| p.effort.clone());
        state.requested_effort = parked.as_ref().and_then(|p| p.requested_effort.clone());
        self.store.put(&state)?;

        if state.model.is_none() || state.effort.is_none() {
            let defaults = self.resolve_defaults(key, &state).await;
            let mut dirty = false;
            if state.model.is_none() && defaults.model.is_some() {
                state.model = defaults.model;
                dirty = true;
            }
            if state.effort.is_none() && defaults.effort.is_some() {
                state.effort = defaults.effort;
                dirty = true;
            }
            if dirty {
                self.store.put(&state)?;
            }
        }

        self.journal
            .note(key, &format!("switched from {from} to {name}"));

        Ok(Some(Switch {
            from,
            resumed,
            seen: parked.filter(|_| resumed).map(|p| p.seen),
        }))
    }

    /// End this thread's session, if it has one, recording a turn it cut off.
    async fn drop_session(&mut self, key: &ThreadKey, why: &str) {
        // Whatever ended this session decided what comes next instead.
        self.deferred.remove(key);
        self.journal_unfinished(key, why);
        self.wakeups.remove(key);
        if let Some(mut thread) = self.threads.remove(key) {
            thread.session.shutdown().await.ok();
        }
    }

    /// Write down a turn that is ending before the agent finished it, so a
    /// handoff knows the work may be half done.
    fn journal_unfinished(&mut self, key: &ThreadKey, why: &str) {
        let Some(thread) = self.threads.get(key) else {
            return;
        };
        if !thread.turn_running && !self.wakeups.contains_key(key) {
            return;
        }
        let log = thread.renderer.compose_log();
        let agent = thread.session.name();
        self.journal.outcome(key, agent, &log, why);
    }

    /// A button tap. Unlike `/allow` typed as text, this names the question it
    /// was asked under, because the buttons under an old question stay tappable
    /// for as long as the message exists.
    async fn on_decision(
        &mut self,
        platform: &ThreadKey,
        allow: bool,
        ack: &str,
        question: &str,
    ) -> Result<ThreadKey> {
        // The tap arrives on the chat, not on the task: Telegram has one
        // callback stream per message, and the message is not a topic. The
        // question token says which task asked it.
        let target = self
            .threads
            .iter()
            .find(|(key, thread)| {
                key.same_chat(platform)
                    && thread
                        .pending
                        .as_ref()
                        .is_some_and(|pending| pending.question == question)
            })
            .map(|(key, _)| key.clone());

        // Check before consuming anything: a tap that does not name the
        // question we are waiting on must leave that question waiting.
        let Some(target) = target else {
            let key = self.focused_key(platform)?;
            self.queue(
                &key,
                OutJob::Ack {
                    ack: ack.to_string(),
                    note: "That question has moved on".to_string(),
                },
            );
            // Say which way it went, because from the chat it looks like the
            // tap did nothing: the buttons are still there under a question
            // that is no longer the one being asked.
            self.say(
                &key,
                "That was a button from an earlier question — it was not \
                 applied. Scroll down for the current one, if there is one.",
            )?;
            return Ok(key);
        };

        let decision = if allow {
            Decision::allow()
        } else {
            Decision::deny("denied from chat")
        };
        self.decide(&target, decision, Some(ack)).await?;
        Ok(target)
    }

    /// A tap on the task list, on "New task", or on a Busy choice button.
    async fn on_pick(
        &mut self,
        platform: &ThreadKey,
        pick: TaskPick,
        ack: &str,
    ) -> Result<ThreadKey> {
        let chat = platform.to_string();
        let current = self.focused_key(platform)?;
        let ack_tap = |core: &mut Self, note: &str| {
            core.queue(
                &current,
                OutJob::Ack {
                    ack: ack.to_string(),
                    note: note.to_string(),
                },
            );
        };
        match pick {
            TaskPick::New => {
                ack_tap(self, "Send the next message");
                self.arm(platform)?;
                Ok(current)
            }
            TaskPick::Use(id) => {
                ack_tap(self, "Switched");
                self.focus_task(platform, id)
            }
            TaskPick::BusyQueue(token) => {
                self.on_busy_choice(&chat, &current, &token, BusyChoice::Queue, ack_tap)
                    .await
            }
            TaskPick::BusySendNow(token) => {
                self.on_busy_choice(&chat, &current, &token, BusyChoice::SendNow, ack_tap)
                    .await
            }
            TaskPick::BusyNew(token) => {
                self.on_busy_choice(&chat, &current, &token, BusyChoice::Subtask, ack_tap)
                    .await
            }
        }
    }

    /// One of the three answers to "that task is busy", by button or by
    /// number. A token that no longer matches the pending prompt is a stale
    /// button, answered as such.
    async fn on_busy_choice(
        &mut self,
        chat: &str,
        current: &ThreadKey,
        token: &str,
        choice: BusyChoice,
        ack_tap: impl Fn(&mut Self, &str),
    ) -> Result<ThreadKey> {
        let pending = match self.busy_pending.get(chat) {
            Some(pending) if pending.token == token => self.busy_pending.remove(chat),
            _ => None,
        };
        let Some(pending) = pending else {
            ack_tap(self, "Already handled");
            self.say(current, "That prompt has moved on.")?;
            return Ok(current.clone());
        };
        ack_tap(self, choice.ack());
        self.run_busy_choice(pending, choice).await
    }

    async fn run_busy_choice(
        &mut self,
        pending: PendingBusy,
        choice: BusyChoice,
    ) -> Result<ThreadKey> {
        match choice {
            BusyChoice::Queue => self.queue_busy_prompt(pending).await,
            BusyChoice::SendNow => self.send_now_busy_prompt(pending).await,
            BusyChoice::Subtask => self.subtask_busy_prompt(pending).await,
        }
    }

    /// Queue a busy-rejected prompt to run on its original task when the
    /// current turn finishes — or start it right away if that turn has already
    /// ended by the time the user answered.
    async fn queue_busy_prompt(&mut self, pending: PendingBusy) -> Result<ThreadKey> {
        let platform = pending.task.platform();
        if pending.task.task_id.is_some() && self.store.get(&pending.task.to_string())?.is_none() {
            self.say(&platform, "That task is gone.")?;
            return Ok(platform);
        }

        let still_busy = self.is_busy(&pending.task)
            || self
                .threads
                .get(&pending.task)
                .is_some_and(|thread| thread.session.is_busy());
        let has_queue = self
            .queued
            .get(&pending.task)
            .is_some_and(|q| !q.is_empty());

        if !still_busy && !has_queue {
            let record = pending.prompt.as_text();
            self.start_turn_inner(
                &pending.task,
                &pending.prompt,
                &record,
                Some((pending.title, pending.message_ids)),
            )
            .await?;
            return Ok(pending.task);
        }

        let queue = self.queued.entry(pending.task.clone()).or_default();
        queue.push_back(QueuedPrompt {
            record: pending.prompt.as_text(),
            prompt: pending.prompt,
            schedule: None,
        });
        let pos = queue.len();
        let note = if pos == 1 {
            "Queued — will send as soon as this turn finishes.".to_string()
        } else {
            format!("Queued (#{pos}) — will send when earlier turns finish.")
        };
        self.say(&pending.task, &note)?;
        Ok(pending.task)
    }

    /// Interrupt the running turn on `pending.task` (keeping the conversation
    /// and everything done so far) and send the urgent prompt right away.
    async fn send_now_busy_prompt(&mut self, pending: PendingBusy) -> Result<ThreadKey> {
        let platform = pending.task.platform();
        if pending.task.task_id.is_some() && self.store.get(&pending.task.to_string())?.is_none() {
            self.say(&platform, "That task is gone.")?;
            return Ok(platform);
        }

        let was_busy = self.is_busy(&pending.task)
            || self
                .threads
                .get(&pending.task)
                .is_some_and(|thread| thread.session.is_busy() || thread.pending.is_some());

        if was_busy {
            self.held.remove(&pending.task);
            self.deferred.remove(&pending.task);
            self.journal_unfinished(&pending.task, "interrupted to send a newer message");
            self.wakeups.remove(&pending.task);
            if let Some(thread) = self.threads.get_mut(&pending.task) {
                thread.session.cancel().await?;
                thread.renderer.reset();
                thread.turn_running = false;
                thread.pending = None;
            }
            self.say(&pending.task, "Interrupted — sending now.")?;
        }

        if let Err(e) = self
            .start_turn(&pending.task, &pending.prompt, &pending.prompt.as_text())
            .await
        {
            self.say(&pending.task, &format!("Could not send now: {e:#}"))?;
        }
        Ok(pending.task)
    }

    /// Start a new subtask immediately from a busy-rejected prompt, focusing it
    /// so subsequent messages go to it.
    async fn subtask_busy_prompt(&mut self, pending: PendingBusy) -> Result<ThreadKey> {
        let platform = pending.task.platform();
        let parent = if pending.task.task_id.is_none()
            || self.store.get(&pending.task.to_string())?.is_some()
        {
            pending.task.clone()
        } else {
            platform.clone()
        };
        let key = self.create_task(&parent, pending.title)?;
        self.store
            .set_focus(&platform.to_string(), key.task_id.as_deref())?;
        self.armed.remove(&platform.to_string());
        for id in &pending.message_ids {
            if let Err(e) = self
                .store
                .record_message_thread(platform.channel, id, &key.to_string())
            {
                tracing::warn!("updating inbound message id {id}: {e:#}");
            }
        }
        self.say(&key, "Started as a new subtask.")?;
        if let Err(e) = self
            .start_turn(&key, &pending.prompt, &pending.prompt.as_text())
            .await
        {
            self.say(&key, &format!("Could not start: {e:#}"))?;
        }
        Ok(key)
    }

    /// Run the next queued prompt for `key`, if any and if the task is ready.
    async fn drain_queued(&mut self, key: &ThreadKey) -> Result<()> {
        if key.task_id.is_some() && self.store.get(&key.to_string())?.is_none() {
            self.queued.remove(key);
            return Ok(());
        }
        if self.is_busy(key)
            || self
                .threads
                .get(key)
                .is_some_and(|thread| thread.session.is_busy() || thread.pending.is_some())
        {
            return Ok(());
        }
        let next = match self.queued.get_mut(key) {
            Some(queue) => {
                let item = queue.pop_front();
                if queue.is_empty() {
                    self.queued.remove(key);
                }
                item
            }
            None => None,
        };
        if let Some(next) = next {
            // A scheduled job cancelled while it waited is skipped.
            if let Some(id) = next.schedule
                && !self
                    .store
                    .schedule(id)?
                    .is_some_and(|job| job.status == "queued")
            {
                return Box::pin(self.drain_queued(key)).await;
            }
            match self.start_turn(key, &next.prompt, &next.record).await {
                Ok(true) => {
                    if let Some(id) = next.schedule {
                        self.consume_queued_schedule(id);
                    }
                }
                Ok(false) => {
                    // Raced with an adapter that cleared its busy flag after TurnEnd.
                    self.queued.entry(key.clone()).or_default().push_front(next);
                }
                Err(e) => {
                    if let Some(id) = next.schedule {
                        self.consume_queued_schedule(id);
                    }
                    self.say(key, &format!("Could not run queued message: {e:#}"))?;
                }
            }
        }
        Ok(())
    }

    /// Retry draining any threads whose adapter cleared `is_busy()` shortly
    /// after emitting `TurnEnd` (e.g. one-process-per-turn Codex/Pi).
    async fn drain_queued_all(&mut self) {
        let keys: Vec<ThreadKey> = self.queued.keys().cloned().collect();
        for key in keys {
            if let Err(e) = self.drain_queued(&key).await {
                tracing::error!(thread = %key, "draining queued prompt: {e:#}");
            }
        }
    }

    /// Answer the thread's outstanding permission question.
    async fn decide(
        &mut self,
        key: &ThreadKey,
        decision: Decision,
        token: Option<&str>,
    ) -> Result<()> {
        let pending = match self.threads.get_mut(key).and_then(|t| t.pending.take()) {
            Some(pending) => pending,
            None => {
                if let Some(token) = token {
                    self.queue(
                        key,
                        OutJob::Ack {
                            ack: token.to_string(),
                            note: "Nothing pending".to_string(),
                        },
                    );
                }
                return self.say(key, "Nothing waiting for a decision.");
            }
        };

        let allowed = matches!(decision, Decision::Allow { .. });

        let thread = self.threads.get_mut(key).expect("pending implies a thread");
        thread.session.decide(&pending.request_id, decision).await?;

        // What was decided, on what, by whom, and when — the audit line for a
        // service whose whole purpose is running shell commands from a chat.
        let verdict = if allowed { "Allowed" } else { "Denied" };
        tracing::info!(
            thread = %key,
            tool = %pending.tool,
            by = if token.is_some() { "button" } else { "command" },
            "{verdict}"
        );

        self.queue(
            key,
            OutJob::Settle {
                verdict: format!("{} {}", verdict, pending.tool),
                ack: token.map(str::to_string),
            },
        );

        // The agent has the answer and is working again.
        self.touch_wakeup(key);
        self.refresh_typing(key);
        Ok(())
    }

    // ---- agent events --------------------------------------------------

    async fn on_agent_event(&mut self, key: &ThreadKey, event: AgentEvent) -> Result<()> {
        match &event {
            AgentEvent::PermissionRequest {
                request_id,
                tool,
                input,
                ..
            } => {
                return self
                    .on_permission(key, request_id.clone(), tool.clone(), input.clone())
                    .await;
            }

            AgentEvent::RateLimit {
                five_hour,
                seven_day,
            } => {
                // Only worth an interruption once it could plausibly cut a
                // reply short.
                let worst = five_hour.unwrap_or(0.0).max(seven_day.unwrap_or(0.0));
                if worst > 0.9 {
                    let note = format!("Heads up: {:.0}% of a usage window used.", worst * 100.0);
                    return self.say(key, &note);
                }
                return Ok(());
            }

            // The agent names its own conversation — Codex assigns a thread id
            // on the first turn — so record whatever it reports.
            AgentEvent::Ready {
                session_id, model, ..
            } if !session_id.is_empty() => {
                let mut state = self.state(key)?;
                let live_effort = self
                    .threads
                    .get(key)
                    .and_then(|t| t.session.current_effort());
                let changed = state.session_id.as_deref() != Some(session_id.as_str())
                    // Only when the agent said something. A `None` here means
                    // "this adapter does not report a model", not "the model
                    // went away", and must not erase what a claude session
                    // already told us.
                    || (model.is_some() && state.model != *model)
                    || (live_effort.is_some() && state.effort != live_effort);
                if changed {
                    state.session_id = Some(session_id.clone());
                    if model.is_some() {
                        state.model = model.clone();
                    }
                    if live_effort.is_some() {
                        state.effort = live_effort;
                    }
                    self.store.put(&state)?;
                }
                return Ok(());
            }

            AgentEvent::Unknown { raw } => {
                tracing::debug!("unmodelled frame: {raw}");
                return Ok(());
            }

            AgentEvent::TurnEnd {
                ok: false,
                detail: Some(text),
            }
            | AgentEvent::Error { message: text }
                if looks_like_a_limit(text) =>
            {
                if let Some(thread) = self.threads.get_mut(key) {
                    thread.limited = true;
                }
            }

            _ => {}
        }

        // Unsolicited activity outside a prompt turn (e.g. a daemon timer or
        // background subagent waking the session) opens its own message and
        // settles after `WAKEUP_SETTLE` of quiet.
        if is_wakeup_activity(&event) {
            let in_turn = self
                .threads
                .get(key)
                .is_some_and(|thread| thread.turn_running);
            if !in_turn && self.threads.contains_key(key) {
                if self.wakeups.contains_key(key) {
                    self.touch_wakeup(key);
                } else {
                    self.begin_wakeup(key);
                }
            }
        }

        let finished = match self.threads.get_mut(key) {
            Some(thread) => {
                thread.renderer.apply(&event);
                thread.renderer.is_finished()
            }
            None => return Ok(()),
        };

        // A finished turn is flushed immediately rather than waiting out the
        // debounce — the last word should not arrive a second and a half late.
        if finished {
            self.finish_turn(key).await?;
        }
        Ok(())
    }

    /// Flush, journal, and clean up a finished turn (or settled async wakeup),
    /// run any control op deferred to the end of it, then start the next queued
    /// prompt if one is waiting.
    async fn finish_turn(&mut self, key: &ThreadKey) -> Result<()> {
        self.finalize_turn(key)?;
        if self
            .threads
            .get(key)
            .is_some_and(|thread| !thread.session.is_alive())
            && let Some(mut dead) = self.threads.remove(key)
        {
            let _ = dead.session.shutdown().await;
        }
        self.run_deferred(key).await?;
        self.drain_queued(key).await?;
        Ok(())
    }

    fn finalize_turn(&mut self, key: &ThreadKey) -> Result<()> {
        self.flush(key);
        self.wakeups.remove(key);
        let mut limited = false;
        if let Some(thread) = self.threads.get_mut(key) {
            let log = thread.renderer.compose_log();
            let how = if thread.renderer.failed() {
                "failed"
            } else {
                "finished"
            };
            self.journal.outcome(key, thread.session.name(), &log, how);
            if thread.renderer.has_content() {
                self.transcripts.insert(key.clone(), log);
            }
            thread.renderer.reset();
            thread.turn_running = false;
            thread.pending = None;
            limited = std::mem::take(&mut thread.limited);
        }
        if limited {
            self.suggest_handoff(key)?;
        }
        // Queued behind the last flush, so the indicator comes down as the
        // reply lands rather than a tick later.
        self.stop_typing(key);
        Ok(())
    }

    /// The turn died on what reads like a usage limit. Say what to do about
    /// it while the person is looking, rather than leave them to remember a
    /// command they may never have used.
    fn suggest_handoff(&mut self, key: &ThreadKey) -> Result<()> {
        let current = self.state(key)?.agent;
        let others: Vec<&str> = agent::available_agents()
            .into_iter()
            .filter(|agent| *agent != current)
            .collect();
        let Some(first) = others.first() else {
            return Ok(());
        };
        let note = format!(
            "That looks like {current} hitting a usage limit. /handoff {first} passes              this task on with what has happened so far (or any of: {}). Switching              back later resumes {current}'s conversation.",
            others.join(", ")
        );
        self.say(key, &note)
    }

    async fn on_permission(
        &mut self,
        key: &ThreadKey,
        request_id: String,
        tool: String,
        input: serde_json::Value,
    ) -> Result<()> {
        self.touch_wakeup(key);

        // Auto mode: approve everything, and leave the audit line behind. The
        // tool call still shows up in the reply as it happens, so the thread
        // reads as a log of what ran rather than a series of questions.
        if self.threads.get(key).is_some_and(|thread| thread.auto) {
            tracing::info!(thread = %key, tool = %tool, by = "auto", "Allowed");
            if let Some(thread) = self.threads.get_mut(key) {
                thread
                    .session
                    .decide(&request_id, Decision::allow())
                    .await?;
            }
            return Ok(());
        }

        // Auto-approve anything that only reads. Asking about every file the
        // agent opens trains you to tap Allow without reading it.
        if !GATED_TOOLS.iter().any(|t| *t == tool) {
            if let Some(thread) = self.threads.get_mut(key) {
                thread
                    .session
                    .decide(&request_id, Decision::allow())
                    .await?;
            }
            return Ok(());
        }

        // Show the pending work before asking, so the question has context.
        // Queued ahead of the question, and the outbox keeps that order.
        self.flush(key);

        let text = self.permission_question(key, &tool, &input);
        let question = question_token();
        if !self.queue(
            key,
            OutJob::Ask {
                text,
                question: question.clone(),
            },
        ) {
            // The question could not even be queued, so nobody will ever be
            // asked. Denying is the only honest answer: the alternative is a
            // turn blocked forever on a prompt that was never posted.
            if let Some(thread) = self.threads.get_mut(key) {
                thread
                    .session
                    .decide(
                        &request_id,
                        Decision::deny("omatether could not deliver the question to the chat"),
                    )
                    .await?;
            }
            return Ok(());
        }

        if let Some(thread) = self.threads.get_mut(key) {
            thread.pending = Some(PendingPermission {
                request_id,
                tool,
                question,
            });
        }
        // What the exchange is waiting on is now a person. Dots under the
        // question would say the opposite.
        self.stop_typing(key);
        Ok(())
    }

    /// The text of a permission question.
    ///
    /// This is the one message in the system that must never be silently cut
    /// off. Both channels clip, and an `Edit` input is the whole old file plus
    /// the whole new one — comfortably past every limit — so the naive
    /// "pretty-print the input" produced exactly the wrong thing: a prompt
    /// showing the first few thousand characters of the *old* file, with the
    /// change being approved somewhere below the cut. Approving what you cannot
    /// read is the failure the gate exists to prevent.
    ///
    /// So: show the whole input when the whole input fits, and otherwise say
    /// what the tool is doing in one line and put the complete text in a file.
    /// Never a silent truncation.
    fn permission_question(
        &self,
        key: &ThreadKey,
        tool: &str,
        input: &serde_json::Value,
    ) -> String {
        let detail = serde_json::to_string_pretty(input).unwrap_or_default();

        if detail.chars().count() <= PERMISSION_DETAIL_BUDGET {
            return format!("Run {tool}?\n\n{detail}");
        }

        let headline = crate::render::summarize(input);
        let mut question = format!("Run {tool}?");
        if !headline.is_empty() {
            question.push_str(&format!("\n\n{headline}"));
        }

        match self.spill(key, &detail) {
            Some(path) => question.push_str(&format!(
                "\n\nThe full input is {} characters — too long to show here \
                 without cutting it off, and this is not a message to read half \
                 of. All of it is in:\n\n  ssh {} -t 'cat {}'",
                detail.chars().count(),
                hostname(),
                crate::platform::display_path(&path)
            )),
            // Saying so is the point: the alternative is a prompt that looks
            // complete and is not.
            None => question.push_str(&format!(
                "\n\nThe full input is {} characters and could not be written to \
                 a file to show you. Deny unless you know what this is.",
                detail.chars().count()
            )),
        }
        question
    }

    // ---- output --------------------------------------------------------

    /// The channel a thread belongs to. Absent only if a thread outlives the
    /// channel that created it, which would be a configuration change.
    fn channel(&self, key: &ThreadKey) -> Option<&Arc<dyn Channel>> {
        self.channels.get(key.channel)
    }

    /// This thread's outbound task, started on first use.
    ///
    /// Everything the core says goes through here rather than being awaited
    /// inline, so no chat's latency or rate limit is any other chat's problem.
    fn outbox(&mut self, key: &ThreadKey) -> Option<&Outbox> {
        if !self.outboxes.contains_key(key) {
            let channel = self.channels.get(key.channel)?.clone();
            self.outboxes
                .insert(key.clone(), Outbox::spawn(key.clone(), channel));
        }
        self.outboxes.get(key)
    }

    /// Queue one piece of outbound work, if the thread's channel still exists.
    fn queue(&mut self, key: &ThreadKey, job: OutJob) -> bool {
        let job = self.label(key, job);
        match self.outbox(key) {
            Some(outbox) => outbox.queue(job),
            None => false,
        }
    }

    /// When a chat has more than one task, say which one a message belongs to.
    ///
    /// Both tasks post into the same chat — a task is not a Telegram topic —
    /// so the name is the only thing that keeps their replies apart. A chat
    /// with one task is unlabeled, which is what every chat was before tasks.
    ///
    /// So is main, while it is where you are and nothing else is going on.
    /// Tasks are never closed, so a side task from a fortnight ago would
    /// otherwise put "[1] main" over every reply for good, in a chat that to
    /// the person holding the phone has one conversation in it. The heading
    /// earns its line when replies can interleave — another task running or
    /// waiting on a question — or when focus is elsewhere; a side task keeps
    /// its own heading always, since that is what says you are not in main.
    fn label(&mut self, key: &ThreadKey, job: OutJob) -> OutJob {
        let bare = match &job {
            OutJob::Turn(text) | OutJob::Seal(text) | OutJob::Say(text) => text.clone(),
            OutJob::Ask { text, .. } | OutJob::Offer { text, .. } => text.clone(),
            OutJob::Settle { verdict, .. } => verdict.clone(),
            _ => return job,
        };
        if !self.chat_is_labeled(key) || self.main_needs_no_heading(key) {
            return job;
        }
        let titled = prefix_title(&self.task_heading(key), &bare);
        if titled == bare {
            return job;
        }
        match job {
            OutJob::Turn(_) => OutJob::Turn(titled),
            OutJob::Seal(_) => OutJob::Seal(titled),
            OutJob::Say(_) => OutJob::Say(titled),
            OutJob::Ask { question, .. } => OutJob::Ask {
                text: titled,
                question,
            },
            OutJob::Offer { choices, .. } => OutJob::Offer {
                text: titled,
                choices,
            },
            OutJob::Settle { ack, .. } => OutJob::Settle {
                verdict: titled,
                ack,
            },
            other => other,
        }
    }

    /// Whether this thread has something an indicator would be telling the
    /// truth about.
    ///
    /// Three ways it does not. The turn is over, so there is nothing to wait
    /// for. A permission question is outstanding, so what the exchange is
    /// waiting on is a person, not the agent — leaving the dots up there says
    /// the opposite. Or the turn's own message is already on screen and
    /// growing, which on a channel that can edit *is* the indicator; a second
    /// one costs rate limit to say what the first is already saying.
    ///
    /// Note the last one does not fire for an agent that does not stream, or a
    /// channel that cannot edit: those hold the whole turn back until it is
    /// finished, so the indicator is all there is for as long as it runs.
    fn is_working(&self, key: &ThreadKey) -> bool {
        // A message still collecting itself is work about to happen. Without
        // this the coalescing window is dead air on the phone — which is
        // exactly what it was meant not to cost.
        if self.held.contains_key(key) {
            return true;
        }

        let Some(thread) = self.threads.get(key) else {
            return false;
        };
        let active =
            (thread.turn_running && thread.session.is_busy()) || self.wakeups.contains_key(key);
        if !active || thread.pending.is_some() {
            return false;
        }
        match self.channel(key) {
            Some(channel) => !(channel.can_edit() && thread.renderer.has_sent()),
            None => false,
        }
    }

    /// Whether the core still owes this thread something: a message being
    /// collected, or a turn running that is not stopped on a question.
    ///
    /// Not [`Core::is_working`], which is about the indicator: that one goes
    /// quiet once a streaming turn is on screen, while the turn is still very
    /// much running.
    fn is_busy(&self, key: &ThreadKey) -> bool {
        if self.held.contains_key(key) {
            return true;
        }
        // `turn_running` and not the session's busy flag: some adapters clear
        // that a few events before the turn's last one arrives, and an idle
        // sent then would land ahead of the answer.
        self.threads.get(key).is_some_and(|thread| {
            (thread.turn_running || self.wakeups.contains_key(key)) && thread.pending.is_none()
        })
    }

    /// Tell the thread's channel it is idle, once per stretch of work.
    ///
    /// Called after everything that can end one — an inbound handled, an agent
    /// event, a held message released — rather than at each place a turn
    /// can finish, because there are more of those than anyone will remember
    /// to keep in step: a command answered at once, a prompt rejected as busy,
    /// a turn finished, stopped or waiting on a permission question.
    fn announce_idle(&mut self, key: &ThreadKey) {
        if self.is_busy(key) {
            self.idle.remove(key);
        } else if self.idle.insert(key.clone()) {
            self.queue(key, OutJob::Idle);
        }
    }

    /// Bring one thread's indicator in line with whether it is working.
    ///
    /// Idempotent and cheap to call often: it re-sends only once the platform
    /// would have expired the last one, and turns the indicator off exactly
    /// once, when it was on.
    fn refresh_typing(&mut self, key: &ThreadKey) {
        match (self.is_working(key), self.typing.get(key).copied()) {
            // Still showing and not stale yet.
            (true, Some(sent)) if sent.elapsed() < TYPING_INTERVAL => {}
            (true, _) => {
                if self.queue(key, OutJob::Typing { on: true }) {
                    self.typing.insert(key.clone(), std::time::Instant::now());
                }
            }
            (false, _) => self.stop_typing(key),
        }
    }

    /// Take the indicator down, if one is up.
    ///
    /// Forgotten before it is queued: an indicator nobody can turn off is a
    /// worse outcome than one turned off twice.
    ///
    /// iMessage has one indicator per space, shared by every task in the chat.
    /// Taking it down because this task finished would clear the dots on a
    /// sibling that is still running. Telegram's expires on its own and
    /// ignores the off, so the extra care is free there.
    fn stop_typing(&mut self, key: &ThreadKey) {
        if self.typing.remove(key).is_none() {
            return;
        }
        if self.chat_still_working(key) {
            return;
        }
        self.queue(key, OutJob::Typing { on: false });
    }

    /// Some other task in this chat still has an honest reason to show dots.
    fn chat_still_working(&self, key: &ThreadKey) -> bool {
        let mut others: Vec<ThreadKey> = self.threads.keys().cloned().collect();
        others.extend(self.held.keys().cloned());
        others
            .into_iter()
            .any(|other| other != *key && other.same_chat(key) && self.is_working(&other))
    }

    /// Every thread showing an indicator, plus every thread that might need
    /// one. The two sets differ: a session dropped mid-turn by `/new` or `/cd`
    /// leaves an indicator behind and no thread to notice it.
    fn refresh_typing_all(&mut self) {
        let mut keys: Vec<ThreadKey> = self.threads.keys().cloned().collect();
        keys.extend(
            self.typing
                .keys()
                .filter(|key| !self.threads.contains_key(*key))
                .cloned(),
        );
        for key in keys {
            self.refresh_typing(&key);
        }
    }

    fn flush_all(&mut self) {
        // A completed turn is flushed immediately from `on_agent_event`, then
        // its renderer is reset. Do not let the next debounce tick flush that
        // fresh renderer, or it would edit the Telegram message back to
        // `working…`. The final flush itself is still unaffected: it happens
        // before `turn_running` is cleared.
        let keys: Vec<ThreadKey> = self
            .threads
            .iter()
            .filter_map(|(key, thread)| {
                (thread.turn_running || self.wakeups.contains_key(key)).then_some(key.clone())
            })
            .collect();

        for key in keys {
            self.flush(&key);
        }
    }

    /// Push a thread's pending text.
    ///
    /// On a channel that can edit, this grows the turn's message as it runs,
    /// and carries on in a new one when that fills up. On one that cannot —
    /// iMessage — mid-turn flushes are skipped entirely and the turn arrives as
    /// a single finished message, because the alternative is a stream of
    /// fragments nobody wants to read on a phone.
    /// Handing the text over cannot fail slowly: the outbox takes it or says it
    /// is full, and either way the core moves on to the next thread.
    fn flush(&mut self, key: &ThreadKey) {
        // First, because a file the agent asked for should not wait behind a
        // debounce tick, and because every branch below can return early.
        self.deliver_files(key);

        let can_edit = match self.channel(key) {
            Some(channel) => channel.can_edit(),
            None => return,
        };

        // A turn that is over settles to its answer alone — see
        // `TurnRenderer::settles` for why, and for the turns it does not apply
        // to. Asked ahead of `pending`, because a turn whose last event changed
        // no text has nothing pending and still has to settle.
        if can_edit && self.threads.get(key).is_some_and(|t| t.renderer.settles()) {
            if let Some(text) = self.threads.get(key).and_then(|t| t.renderer.settled()) {
                self.flush_settled(key, text);
            }
            return;
        }

        self.send_progress(key);

        let text = match self.threads.get(key) {
            Some(thread) => {
                // A channel that cannot rewrite a message gets the turn once,
                // when it is done: a mid-turn flush there is a wasted message.
                let deliver_whole = !can_edit;
                if deliver_whole && !thread.renderer.is_finished() {
                    return;
                }
                // Telegram has a typing action for the pre-answer gap. Do not
                // turn the renderer's fallback placeholder into a real
                // message; otherwise the first flush posts `working…` and the
                // answer has to edit over it. The typing action remains active
                // until actual content reaches the chat.
                if can_edit && !thread.renderer.has_content() {
                    return;
                }
                match thread.renderer.pending() {
                    Some(text) => (text, thread.renderer.compose_answer()),
                    None => return,
                }
            }
            None => return,
        };
        let (text, answer) = text;

        if can_edit {
            self.flush_pages(key, text);
            return;
        }

        // Delivered whole, so only the answer: the tool calls and the
        // narration around them were the agent's working, and on a phone they
        // are what stands between the reader and what it concluded. `/log` has
        // them. A turn that said nothing at all still says what it did.
        let answer = if answer.is_empty() {
            text.clone()
        } else {
            answer
        };

        // What the renderer remembers is the turn it composed, not the pages
        // cut from its answer: comparing against those would make every tick
        // look like a change and re-send the whole thing.
        //
        // Each page is a message of its own — `Seal` rather than `Turn`, which
        // on a channel that cannot edit would try to grow the first one.
        for page in render::split(&answer, WHOLE_PAGE_BUDGET) {
            if !self.queue(key, OutJob::Seal(page)) {
                return;
            }
        }
        if let Some(thread) = self.threads.get_mut(key) {
            thread.renderer.mark_sent(text);
        }
    }

    /// The running turn so far, to a channel that asked for it and only when it
    /// has changed.
    ///
    /// Never for a finished turn: the answer is what goes then, and progress
    /// arriving after it would read as the turn carrying on.
    fn send_progress(&mut self, key: &ThreadKey) {
        if !self
            .channel(key)
            .is_some_and(|channel| channel.wants_progress())
        {
            return;
        }
        let Some(log) = self
            .threads
            .get(key)
            .filter(|thread| {
                (thread.turn_running || self.wakeups.contains_key(key))
                    && !thread.renderer.is_finished()
            })
            .map(|thread| thread.renderer.compose_log())
        else {
            return;
        };
        if log.is_empty() || self.progress_sent.get(key) == Some(&log) {
            return;
        }
        if self.queue(key, OutJob::Progress(log.clone())) {
            self.progress_sent.insert(key.clone(), log);
        }
    }

    /// A finished turn's answer, replacing the message the turn was written in.
    ///
    /// The last page stays the turn's message rather than being sealed, so that
    /// the renderer's record of what the chat shows keeps matching it — a
    /// second flush of the same finished turn must find nothing to do.
    fn flush_settled(&mut self, key: &ThreadKey, text: String) {
        let mut pages = render::split(&text, PAGE_BUDGET);
        let Some(last) = pages.pop() else { return };
        for page in pages {
            if !self.queue(key, OutJob::Seal(page)) {
                return;
            }
        }
        if self.queue(key, OutJob::Turn(last))
            && let Some(thread) = self.threads.get_mut(key)
        {
            thread.renderer.mark_sent(text);
        }
    }

    /// A turn on a channel that can edit, as however many messages it takes.
    ///
    /// This replaced spilling there. The ssh pointer is an answer at a desk and
    /// a non-answer from a phone, and on a channel that streams it was worse
    /// than that: every tick of a long turn wrote another file, and the moment
    /// the turn passed the threshold its progress was replaced by the pointer.
    /// Now a message that fills up is finished and the turn carries on below
    /// it, so nothing is cut and nothing leaves the chat.
    ///
    /// `text` is the whole turn as composed, which is what the renderer compares
    /// against next time — not the current page, which would look unchanged
    /// while a new page was owed.
    fn flush_pages(&mut self, key: &ThreadKey, text: String) {
        let Some(pages) = self
            .threads
            .get(key)
            .map(|thread| thread.renderer.paginate(PAGE_BUDGET))
        else {
            return;
        };

        // One page at a time, and each is remembered only once accepted, so a
        // full queue leaves the rest owed rather than skipped.
        for (page, next) in pages.sealed {
            if !self.queue(key, OutJob::Seal(page)) {
                return;
            }
            if let Some(thread) = self.threads.get_mut(key) {
                thread.renderer.begin_page(next);
            }
        }

        if self.queue(key, OutJob::Turn(pages.current))
            && let Some(thread) = self.threads.get_mut(key)
        {
            thread.renderer.mark_sent(text);
        }
    }

    /// Hand over every file the agent has asked for since the last flush.
    ///
    /// The agent asks by writing `[send-file: /path]` on a line of its own. The
    /// renderer lifts that line out of the prose — it is an instruction, not
    /// something to read from a phone — and the core decides whether this service
    /// sends the file at all: see [`sendfile`].
    ///
    /// Drained once, which is what makes "one request, one send" hold across a
    /// turn's many flushes. Every flush re-composes the whole message, so a marker
    /// still sitting in the text would be sent again on the next tick.
    ///
    /// Both refusals are said out loud. A file that went nowhere with nothing said
    /// about it is the shape of every bug this codebase has been written against.
    ///
    /// Reads the thread's directory from the store, which the rest of this file
    /// avoids: a file request is rare, and paying a sqlite read on every flush — or
    /// every tool call — to serve it would be the wrong trade.
    fn deliver_files(&mut self, key: &ThreadKey) {
        let requests = match self.threads.get_mut(key) {
            Some(thread) => thread.renderer.take_files(),
            None => return,
        };
        if requests.is_empty() {
            return;
        }

        let can_send = self
            .channel(key)
            .is_some_and(|channel| channel.can_send_files());
        let roots = self.send_roots(key);

        for request in requests {
            if !can_send {
                tracing::warn!(
                    thread = %key,
                    "file requested on a channel that cannot carry one: {}",
                    request.path
                );
                self.queue(
                    key,
                    OutJob::Say(format!(
                        "This chat cannot carry a file, so {} stayed on the machine.",
                        request.path
                    )),
                );
                continue;
            }

            match sendfile::resolve(&request.path, &roots) {
                Ok(path) => {
                    tracing::info!(thread = %key, "sending {}", crate::platform::display_path(&path));
                    let caption = request.caption.unwrap_or_default();
                    if !self.queue(key, OutJob::SendFile { path, caption }) {
                        tracing::warn!(thread = %key, "no room to queue {}", request.path);
                    }
                }
                Err(why) => {
                    tracing::warn!(thread = %key, "refusing to send {}: {why}", request.path);
                    self.queue(
                        key,
                        OutJob::Say(format!("I won't send {}: {why}.", request.path)),
                    );
                }
            }
        }
    }

    /// Where a file may be sent from, for this thread; [`sendfile`] has the why.
    ///
    /// `in/` and `out/` rather than the state directory itself, which also holds
    /// `state.db` — every thread key, and so on Photon every phone number.
    fn send_roots(&self, key: &ThreadKey) -> [PathBuf; 4] {
        let cwd = self
            .state(key)
            .map(|state| PathBuf::from(state.cwd))
            .unwrap_or_else(|_| self.default_cwd.clone());
        [
            cwd,
            self.state_dir.join("in"),
            self.state_dir.join("out"),
            std::env::temp_dir(),
        ]
    }

    /// A file someone asked for from the chat itself: `/send <path>`.
    ///
    /// The same policy as an agent's request, checked the same way — the person on
    /// the phone is allowed to talk to this machine, not to read any file off it
    /// through it.
    async fn on_send(&mut self, key: &ThreadKey, written: &str) -> Result<()> {
        let can_send = self
            .channel(key)
            .is_some_and(|channel| channel.can_send_files());
        if !can_send {
            return self.say(
                key,
                "This chat cannot carry a file — open it on the machine itself.",
            );
        }
        if written.trim().is_empty() {
            return self.say(key, "Usage: /send <path>");
        }

        let roots = self.send_roots(key);
        match sendfile::resolve(written, &roots) {
            Ok(path) => {
                tracing::info!(thread = %key, "sending {}", crate::platform::display_path(&path));
                self.queue(
                    key,
                    OutJob::SendFile {
                        path,
                        caption: String::new(),
                    },
                );
                Ok(())
            }
            Err(why) => self.say(key, &format!("I won't send {written}: {why}.")),
        }
    }

    /// Write text to a file in the spill directory and report where it went.
    ///
    /// Mode 0600, because what lands here is whatever the agent was about to
    /// say or about to do: file contents, diffs, and whatever secrets those
    /// happen to carry. The process umask would otherwise decide, and the usual
    /// answer is world-readable.
    ///
    /// The name carries nanoseconds as well as seconds: two spills in the same
    /// second are no longer hypothetical now that a permission question can
    /// spill alongside a flush of the same turn, and the loser of that race
    /// would have its pointer left naming someone else's content.
    fn spill(&self, key: &ThreadKey, text: &str) -> Option<PathBuf> {
        use std::io::Write as _;

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let name = format!(
            "{}-{}-{:09}.txt",
            key.to_string().replace([':', '/'], "-"),
            now.as_secs(),
            now.subsec_nanos()
        );
        let path = self.spill_dir.join(name);

        // 0700, and chmod even when it is already there. The files are 0600,
        // but the *names* are the thread keys — so a 0755 directory let anyone
        // on the machine list the phone numbers and Telegram ids that talk to
        // this bridge, which was never the intent: `inbox::save` already says
        // it uses 0700 "for the same reason the spill directory is". The
        // existing-directory case is not hypothetical — `create_dir_all` made
        // every live one 0755.
        if let Err(e) = crate::platform::create_dir_private(&self.spill_dir)
            .and_then(|()| crate::platform::tighten_dir(&self.spill_dir))
        {
            tracing::warn!("could not create {}: {e}", self.spill_dir.display());
            return None;
        }

        let written = crate::platform::open_private_new(&path)
            .and_then(|mut file| file.write_all(text.as_bytes()));

        match written {
            Ok(()) => Some(path),
            Err(e) => {
                tracing::warn!(
                    "could not spill to {}: {e}",
                    crate::platform::display_path(&path)
                );
                None
            }
        }
    }

    /// Post a standalone note, outside any turn's message.
    fn say(&mut self, key: &ThreadKey, text: &str) -> Result<()> {
        self.queue(key, OutJob::Say(text.to_string()));
        Ok(())
    }

    /// A note with choices under it, where the channel has buttons.
    fn offer(&mut self, key: &ThreadKey, text: &str, choices: Vec<(String, String)>) -> Result<()> {
        self.queue(
            key,
            OutJob::Offer {
                text: text.to_string(),
                choices,
            },
        );
        Ok(())
    }

    async fn ensure_thread(&mut self, key: &ThreadKey) -> Result<()> {
        if let Some(thread) = self.threads.get(key) {
            if thread.session.is_alive() {
                return Ok(());
            }
            // The subprocess exited; drop the dead handle so a fresh one
            // resumes the saved session below.
            if let Some(mut dead) = self.threads.remove(key) {
                let _ = dead.session.shutdown().await;
            }
        }

        let state = self.state(key)?;
        let brief = self.channel(key).map(|channel| {
            brief(
                channel.audience(),
                channel.can_edit(),
                channel.can_send_files(),
            )
        });

        // How `omatether task …` run by this agent finds its way back here.
        let mut env = Vec::new();
        if let Some(socket) = &self.control {
            env.push((control::THREAD_VAR.to_string(), key.to_string()));
            env.push((
                control::SOCKET_VAR.to_string(),
                socket.to_string_lossy().to_string(),
            ));
            self.spawned.insert(key.to_string(), key.clone());
        }

        let (session, events) = agent::spawn(agent::SpawnConfig {
            agent: state.agent.clone(),
            cwd: PathBuf::from(&state.cwd),
            session_id: state.session_id.clone(),
            // What was asked for, not what was reported: a thread that never
            // ran /model has to keep letting the agent choose, rather than
            // pinning itself to whatever it happened to default to once.
            model: state.requested_model.clone(),
            effort: state.requested_effort.clone(),
            brief,
            env,
        })
        .await
        .with_context(|| format!("starting {} for {key}", state.agent))?;

        forward(key.clone(), events, self.agent_tx.clone());

        self.threads.insert(
            key.clone(),
            Thread {
                session,
                renderer: TurnRenderer::new(),
                pending: None,
                auto: state.auto,
                turn_running: false,
                limited: false,
            },
        );
        Ok(())
    }

    /// The first time a human chat completes a handshake with an agent that
    /// accepts audio, send a short hint so the person knows voice input works.
    ///
    /// Persisted per `(chat, agent)` so subtasks, `/new`, respawns and
    /// restarts do not repeat it, while a fresh chat or another audio-capable
    /// agent still gets the hint once.
    fn maybe_announce_audio(&mut self, key: &ThreadKey) -> Result<()> {
        let Some(agent) = self
            .threads
            .get(key)
            .filter(|t| t.session.accepts_audio())
            .map(|t| t.session.name())
        else {
            return Ok(());
        };
        if !self
            .channel(key)
            .is_some_and(|channel| channel.audience() == Audience::Person)
        {
            return Ok(());
        }
        let chat = key.platform().to_string();
        let entry = (chat.clone(), agent.to_string());
        if self.audio_announced.contains(&entry) {
            return Ok(());
        }
        let first = self.store.mark_audio_announced(&chat, agent)?;
        self.audio_announced.insert(entry);
        if first {
            let note = format!("{agent} supports audio — you can try voice or audio input here.");
            self.say(key, &note)?;
        }
        Ok(())
    }
}

/// What an agent is told about where its replies are read.
///
/// Nothing else can stop a reply that is right for a terminal and wrong for a
/// phone — a pasted log, a wide table — because the rendering is not where it
/// goes wrong: the agent wrote it. And on a channel that delivers only the
/// answer, the agent has to know that it is only the answer that arrives, or
/// it leaves the substance in narration nobody will see.
/// Whether an agent event represents live output that should open or extend an
/// unsolicited async wakeup when no user-initiated turn is running.
fn is_wakeup_activity(event: &AgentEvent) -> bool {
    matches!(
        event,
        AgentEvent::TextDelta { .. }
            | AgentEvent::Text { .. }
            | AgentEvent::Thinking { .. }
            | AgentEvent::ToolCall { .. }
            | AgentEvent::Error { .. }
    )
}

/// Whether this command is about what is happening right now.
///
/// These three answer the live turn — the interrupt, and the two halves of a
/// permission decision — so they run the moment they arrive, ahead of anything
/// still being collected. The rest are ordinary instructions and take their
/// turn in the order they were sent.
fn answers_the_moment(command: &Command) -> bool {
    matches!(
        command,
        Command::New | Command::Stop | Command::Allow | Command::Deny(_)
    )
}

/// A reply of just a number, which is how a list is picked on a channel with
/// no buttons. `None` is anything else, including a number with words around
/// it — that one is a prompt, and it closes the list.
fn bare_index(text: &str) -> Option<usize> {
    let text = text.trim();
    if text.is_empty() || text.len() > 4 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if text.len() > 1 && text.starts_with('0') {
        return None;
    }
    text.parse().ok()
}

fn message_has_content(text: &str, files: &[Attachment]) -> bool {
    !text.trim().is_empty() || files.iter().any(|file| file.saved.is_ok())
}

/// The name of a task, from the first line of the message that started it.
/// Short enough to sit on a button and at the top of a reply.
fn task_title_from(text: &str, files: &[Attachment]) -> String {
    const MAX: usize = 42;
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let source = if !collapsed.is_empty() {
        collapsed
    } else {
        files
            .iter()
            .map(|file| file.name.trim())
            .find(|name| !name.is_empty())
            .unwrap_or("new task")
            .to_string()
    };
    if source.chars().count() <= MAX {
        return source;
    }
    let mut cut: String = source.chars().take(MAX - 1).collect();
    cut.push('…');
    cut
}

fn prefix_title(title: &str, text: &str) -> String {
    let head = format!("{title}\n");
    if text.starts_with(&head) {
        text.to_string()
    } else {
        format!("{head}{text}")
    }
}

/// What a task is called in a label and in `/tasks`: main is 1, `t1` is 2.
///
/// Read off the id rather than off the list, so a label costs no query. The
/// two agree because ids are handed out in order and a task is never deleted.
fn task_number(key: &ThreadKey) -> u32 {
    task_ord(key).saturating_add(1)
}

fn task_ord(key: &ThreadKey) -> u32 {
    match &key.task_id {
        None => 0,
        Some(id) => id
            .strip_prefix('t')
            .and_then(|n| n.parse().ok())
            .unwrap_or(u32::MAX),
    }
}

fn key_from_stored(platform: &ThreadKey, stored: &str) -> ThreadKey {
    let chat = platform.to_string();
    match stored.strip_prefix(&format!("{chat}#")) {
        Some(id) if !id.is_empty() => platform.with_task(Some(id.to_string())),
        _ => platform.clone(),
    }
}

/// The prompt one message becomes: what they typed, and their files. See
/// [`Prompt::as_text`] for how it reads to an agent that takes only text.
///
/// `None` means there is nothing to send at all — no words, and nothing that
/// made it to disk.
fn compose(text: &str, files: &[Attachment]) -> Option<Prompt> {
    Prompt::new(text.to_string(), files.to_vec())
}

/// The `/status` line on voice notes. Worded as the agent, not the model: a
/// session can be switched to a model that cannot hear, and it then says so.
fn voice_label(hears: bool) -> &'static str {
    if hears {
        "this agent takes voice notes as audio; whether they are heard depends on the model"
    } else {
        "saved as a file; this agent gets the path"
    }
}

/// What to say when someone sent only files and not one of them arrived.
fn nothing_arrived(files: &[Attachment]) -> String {
    let reasons: Vec<String> = files
        .iter()
        .filter_map(|file| match &file.saved {
            Err(why) => Some(format!("{}: {why}", file.name)),
            Ok(_) => None,
        })
        .collect();

    match reasons.len() {
        0 => "There was nothing in that message for me to pass on.".to_string(),
        _ => format!("I could not get {}.", reasons.join("; ")),
    }
}

fn brief(audience: Audience, can_edit: bool, can_send_files: bool) -> String {
    if audience == Audience::Agent {
        return brief_for_agent(can_send_files);
    }
    let mut brief = String::from(
        "You are being driven from a chat app on the user's phone, not a terminal. \
         Lead with the answer and keep replies short. Do not paste logs, command \
         output or long code unless asked; say in a sentence what they showed. \
         Prefer short paragraphs and lists to tables and wide code blocks. \
         A file they send in the chat is saved to disk and appears in their \
         message as an `[attachment: name — /path (type, size)]` line: open \
         that path to see it, and say so if you cannot read that kind of file. \
         To schedule a delayed or recurring task, use `omatether schedule` (see \
         the `omatether` skill) instead of any built-in timer or automation \
         tool — built-in timers cannot reach this chat or get tool approval.",
    );
    if !can_edit {
        brief.push_str(
            " Only your final message of each turn, the text after your last tool \
             call, reaches the user; anything written before or between tool calls \
             is never shown. Make that final message stand on its own: what you \
             did, what you found, and anything you need them to decide.",
        );
    }
    if can_send_files {
        brief.push_str(
            " To hand a file you made to the user, put `[send-file: /absolute/path]` \
             on a line of its own — add ` — a caption` inside the brackets if the \
             file needs one. That line is an instruction, not text: it is removed \
             from your reply and the file is sent instead. Only files inside the \
             working directory or the system temp directory will be sent, nothing \
             hidden (no dot-named file or directory), and a refusal is reported to \
             the chat.",
        );
    }
    brief
}

/// The brief for a thread another AI agent is driving over MCP.
///
/// Different enough from the phone's to be its own text: the reader is a
/// program that will act on the answer, so precision beats brevity, and
/// nothing is read until the turn is over.
fn brief_for_agent(can_send_files: bool) -> String {
    let mut brief = String::from(
        "You are being driven by another AI agent, calling from a machine on the \
         user's private network through omatether's MCP server, not by a person at \
         a terminal. Its prompt is a task delegated to you on this machine. Only \
         your final message of each turn, the text after your last tool call, is \
         returned to it; anything before or between tool calls is not. Make that \
         final message complete and self-contained: what you did, the result, \
         exact paths, commands and values it may need, and anything that failed \
         or is left undone. It cannot see your screen or ask you follow-up \
         questions mid-turn, so do not stop to ask for confirmation of routine \
         steps; if you genuinely cannot proceed, say exactly what you need. \
         A file it sends is saved on this machine and appears in its prompt as \
         an `[attachment: name — /path (type, size)]` line: open that path to \
         see it.",
    );
    if can_send_files {
        brief.push_str(
            " To return a file you made, put `[send-file: /absolute/path]` on a \
             line of its own; the caller receives its contents. Only files inside \
             the working directory or the system temp directory are sent, nothing \
             hidden (no dot-named file or directory).",
        );
    }
    brief
}

/// How this thread's tool calls are approved, in a phrase.
///
/// An agent that cannot be gated says so regardless of the switch: "gate on"
/// would otherwise read as a promise nothing is keeping.
fn approvals(agent: &str, auto: bool) -> &'static str {
    match agent::backend_for(agent) {
        Some(agent::Backend::Claude | agent::Backend::Acp) if auto => {
            "run without asking (/auto off to be asked)"
        }
        Some(agent::Backend::Claude | agent::Backend::Acp) => {
            "commands, edits and deletes ask first"
        }
        _ => "run without asking — this agent cannot be gated",
    }
}

/// What a switch did, for whoever has to describe it.
struct Switch {
    /// The agent that had the thread.
    from: String,
    /// The new agent is back in a conversation it had here before, rather
    /// than starting one.
    resumed: bool,
    /// Where the journal stood when the new agent last had the thread, if it
    /// is being resumed.
    seen: Option<u64>,
}

/// A `/resume` lookup on its way: what it is for, and who to answer.
struct ResumeLookup {
    /// The agent the list is kept to, if one was named.
    only: Option<&'static str>,
    /// `last`, a number, or the start of an id.
    which: String,
    /// List, rather than take one over.
    list: bool,
    /// An agent's `omatether resume`, waiting on its reply; `None` when the
    /// chat asked, and the answer goes to the chat.
    answer: Option<oneshot::Sender<control::Reply>>,
}

/// Two processes on one session fork it, and nothing here can tell whether
/// a terminal (or an editor) still has it open. A recent write is the only
/// hint there is.
fn still_open_warning(target: &takeover::Found) -> String {
    let age = std::time::SystemTime::now()
        .duration_since(target.modified)
        .unwrap_or_default();
    if age >= takeover::STILL_OPEN {
        return String::new();
    }
    format!(
        "\n\nIt was active {} ago. If it is still open in a terminal or an editor, \
         quit it there first — two programs writing one session split the \
         conversation.",
        takeover::ago(target.modified, std::time::SystemTime::now())
    )
}

/// What changes about the experience on a switch, past the name. Waiting for
/// an approval prompt that will never arrive is a bad way to find out.
fn switch_warning(name: &str) -> String {
    match agent::backend_for(name) {
        Some(agent::Backend::Codex) => {
            "\n\nCodex approves its own tools inside a sandbox — no Allow/Deny here.".into()
        }
        Some(agent::Backend::Pi) => {
            "\n\nPi runs and approves its own tools — no Allow/Deny here.".into()
        }
        Some(agent::Backend::Crush) => {
            "\n\nCrush runs and approves its own tools — no Allow/Deny here, and its \
             tool calls do not show in /log."
                .into()
        }
        // The gate is this product's one safety feature, and this tier does
        // not have it. Someone who just approved a Bash call on claude is one
        // command away from an agent that approves its own — that difference
        // has to be visible at the moment it changes, not discovered when a
        // prompt never arrives.
        // Claude and the ACP agents are gated, so nothing to warn about.
        _ => String::new(),
    }
}

/// The first message a handed-off agent gets.
///
/// The file is what this side saw; the working tree is what the last agent
/// actually did, and may hold work it never mentioned. Both have to be read
/// before anything is changed, or the new agent redoes — or undoes — the
/// half-finished edit the old one was killed in the middle of.
fn handoff_prompt(switch: &Switch, file: &std::path::Path, words: &str) -> String {
    let history = if switch.resumed {
        format!(
            "You worked on this thread earlier. Since then {} has had it; what it was \
             asked and what it did is in {}.",
            switch.from,
            file.display()
        )
    } else {
        format!(
            "You are taking over this thread from another coding agent, {}, which \
             stopped (often because it ran out of usage). What it was asked and what \
             it did is in {} — its words and which tools it ran, not their output.",
            switch.from,
            file.display()
        )
    };
    let task = if words.trim().is_empty() {
        "Then carry on with the task from where it stopped. If it had already \
         finished, say so and sum up what was done."
            .to_string()
    } else {
        format!("Then do this:\n\n{}", words.trim())
    };
    format!(
        "[handoff] {history} Read that file first. Then look at the working tree \
         (for example `git status` and `git diff`) for changes it made and did not \
         mention, or left half done, before changing anything. {task}"
    )
}

/// Whether a failure reads like a usage or rate limit. Loose on purpose: each
/// agent words it its own way, and a false positive costs one suggestion.
fn looks_like_a_limit(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    [
        "usage limit",
        "rate limit",
        "rate_limit",
        "limit reached",
        "limit exceeded",
        "quota",
        "too many requests",
        "429",
        "out of credits",
        "insufficient credit",
    ]
    .iter()
    .any(|needle| text.contains(needle))
}

/// Tag one session's events with its thread and merge them into the core's
/// single stream, so the run loop selects over one receiver rather than N.
fn forward(
    key: ThreadKey,
    mut events: mpsc::Receiver<AgentEvent>,
    tx: mpsc::Sender<(ThreadKey, AgentEvent)>,
) {
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if tx.send((key.clone(), event)).await.is_err() {
                break;
            }
        }
    });
}

/// A short handle for one permission question.
///
/// Only ever compared against the one question a thread has outstanding, so it
/// needs to be unpredictable across restarts rather than globally unique — a
/// counter would let a button from before a restart match a question after it.
/// Eight hex characters leave plenty of room inside Telegram's 64-byte
/// callback_data.
fn question_token() -> String {
    uuid::Uuid::new_v4()
        .simple()
        .to_string()
        .chars()
        .take(8)
        .collect()
}

/// This machine's name, for the `ssh <host> …` lines the chat is given.
///
/// `/etc/hostname` where there is one; macOS has none, and there `uname -n`
/// answers (`name.local`, which resolves on the LAN). Worked out once and
/// kept: it is asked for on the core's task, where a process spawn per
/// message is exactly the kind of wait that must not happen — so
/// [`Core::new`] asks first, before any message is being handled.
pub fn hostname() -> String {
    static NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    NAME.get_or_init(|| {
        let from_file = std::fs::read_to_string("/etc/hostname")
            .ok()
            .map(|name| name.trim().to_string());
        let from_uname = || {
            std::process::Command::new("uname")
                .arg("-n")
                .output()
                .ok()
                .filter(|out| out.status.success())
                .and_then(|out| String::from_utf8(out.stdout).ok())
                .map(|name| name.trim().to_string())
        };
        from_file
            .filter(|name| !name.is_empty())
            .or_else(from_uname)
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "localhost".to_string())
    })
    .clone()
}

/// Where `/new` starts a thread, before checking that it is there.
///
/// `OMATETHER_WORK_DIR` when set (a leading `~/` is the home directory, since
/// an env file does no expansion). Otherwise `~/Work`: the same place
/// `omarchy-agent` steps into before launching an agent from the keybinding or
/// the menu, because agents refuse to remember trust for a home directory and
/// re-ask on every session. Spelt the way Omarchy spells it, capital included,
/// so that on Omarchy a chat session lands where a terminal agent would. Off
/// Omarchy there is usually no `~/Work`, and `/new` keeps the thread where it
/// was — see [`Core::on_new`].
fn work_dir() -> Option<PathBuf> {
    match std::env::var("OMATETHER_WORK_DIR") {
        Ok(dir) if !dir.trim().is_empty() => Some(expand_home(dir.trim())),
        _ => crate::platform::home_dir().map(|home| home.join("Work")),
    }
}

/// Compact `model (effort)` display when an effort level is known.
fn format_model_and_effort(model: &str, effort: Option<&str>) -> String {
    match effort.filter(|e| !e.is_empty()) {
        Some(effort) => format!("{model} ({effort})"),
        None => model.to_string(),
    }
}

/// First line of a `/model` report: what is running (with compact effort when
/// known), plus `Asked for:` when what `/model` asked for differs from what the
/// agent resolved it to.
fn format_model_header(
    agent: &str,
    model: Option<&str>,
    requested: Option<&str>,
    effort: Option<&str>,
) -> String {
    let mut note = match model.or(requested) {
        Some(model) => format!(
            "{agent} is running {}.",
            format_model_and_effort(model, effort)
        ),
        None => format!(
            "{agent} has not said which model it runs; it reports one on the \
             first turn."
        ),
    };
    match requested {
        Some(asked) if Some(asked) != model => {
            note.push_str(&format!(" Asked for: {asked}."));
        }
        _ => {}
    }
    note
}

/// First line of an `/effort` report.
fn format_effort_header(
    agent: &str,
    model: Option<&str>,
    effort: Option<&str>,
    requested_effort: Option<&str>,
) -> String {
    let effective = effort.or(requested_effort);
    let mut note = match (model, effective) {
        (Some(m), Some(e)) => format!(
            "{agent} is running {}.",
            format_model_and_effort(m, Some(e))
        ),
        (None, Some(e)) => format!("{agent} effort is {e}."),
        (Some(m), None) => format!("{agent} is running {m} (default effort)."),
        (None, None) => format!("{agent} is using its default effort level."),
    };
    match requested_effort {
        Some(asked) if effort.is_some() && Some(asked) != effort => {
            note.push_str(&format!(" Asked for: {asked}."));
        }
        _ => {}
    }
    note
}

/// What to call this thread's model (and effort, when known) in a message sent
/// when no agent process exists to ask — `/new`, `/agent`, and `/status`.
fn model_label(state: &crate::store::ThreadState) -> String {
    let model = state.model.as_deref().or(state.requested_model.as_deref());
    let effort = state
        .effort
        .as_deref()
        .or(state.requested_effort.as_deref());
    match model {
        Some(model) => format_model_and_effort(model, effort),
        None => match effort {
            Some(effort) => format!("(reported on the first turn) ({effort})"),
            None => "(reported on the first turn)".to_string(),
        },
    }
}

fn expand_home(path: &str) -> PathBuf {
    crate::platform::expand_tilde(path).unwrap_or_else(|| PathBuf::from(path))
}

/// `threads.cwd` as a person should read it. The stored string is what the
/// next process is started in.
fn shown_cwd(cwd: &str) -> String {
    crate::platform::display_path_str(cwd)
}
