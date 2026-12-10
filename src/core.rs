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

use crate::agent::{self, Agent};
use crate::channel::{
    inbox, Attachment, Audience, Channel, Inbound, InboundKind, TaskPick, ThreadKey,
};
use crate::command::{self, Command, EffortRequest, ModelRequest};
use crate::control;
use crate::event::{AgentEvent, Decision};
use crate::journal::{self, Journal};
use crate::outbox::{OutJob, Outbox};
use crate::render::{self, TurnRenderer};
use crate::schedule;
use crate::sendfile;
use crate::store::{NewSchedule, ScheduledJob, Store};
use crate::takeover;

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
    prompt: String,
    title: String,
    message_ids: Vec<String>,
}

/// A prompt queued to run on a task as soon as its current turn finishes.
struct QueuedPrompt {
    prompt: String,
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
    Stub(
        Arc<
            dyn Fn(&str, &std::path::Path, Option<&str>) -> Result<agent::ModelCatalog>
                + Send
                + Sync,
        >,
    ),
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
                    if let Ok(mut state) = self.state(&key) {
                        if state.agent == agent_name {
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
                    {
                        if let Err(e) = self.fire_due_schedules(schedule::unix_now()).await {
                            tracing::error!("firing scheduled jobs: {e:#}");
                        }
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

        if let Some(id) = message_id {
            if let Err(e) =
                self.store
                    .record_message_thread(platform.channel, &id, &acted.to_string())
            {
                tracing::warn!("recording inbound message id {id}: {e:#}");
            }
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
                if files.is_empty() {
                    match bare_index(&body) {
                        Some(1) => {
                            self.busy_pending.remove(&chat);
                            return self.queue_busy_prompt(pending).await;
                        }
                        Some(2) => {
                            self.busy_pending.remove(&chat);
                            return self.send_now_busy_prompt(pending).await;
                        }
                        Some(3) => {
                            self.busy_pending.remove(&chat);
                            return self.subtask_busy_prompt(pending).await;
                        }
                        _ => {}
                    }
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
        if let Some(id) = message_id {
            if !id.is_empty() {
                held.message_ids.push(id);
            }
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
                self.on_prompt_with_meta(key, &prompt, title, held.message_ids)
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
        self.on_prompt_with_meta(key, text, task_title_from(text, &[]), Vec::new())
            .await
    }

    async fn on_prompt_with_meta(
        &mut self,
        key: &ThreadKey,
        text: &str,
        title: String,
        message_ids: Vec<String>,
    ) -> Result<()> {
        self.start_turn_inner(key, text, text, Some((title, message_ids)))
            .await
            .map(|_| ())
    }

    /// Hand the agent a prompt. `record` is what the journal says was asked,
    /// which for a handoff is the person's words rather than the whole
    /// preamble. `Ok(false)` is a turn refused as busy, already said.
    async fn start_turn(&mut self, key: &ThreadKey, text: &str, record: &str) -> Result<bool> {
        self.start_turn_inner(key, text, record, None).await
    }

    async fn start_turn_inner(
        &mut self,
        key: &ThreadKey,
        text: &str,
        record: &str,
        busy_meta: Option<(String, Vec<String>)>,
    ) -> Result<bool> {
        self.ensure_thread(key).await?;
        // One turn at a time, per task. When busy, hold the message briefly so
        // the user can choose to queue it for this task or run it immediately
        // as a new subtask — without having to retype it.
        let accepted = self
            .threads
            .get_mut(key)
            .expect("just ensured")
            .session
            .prompt(text)
            .await;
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
                        prompt: text.to_string(),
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
            None => tracing::debug!("no fresh-session directory; staying in {}", state.cwd),
        }
        self.store.put(&state)?;
        self.labeled.insert(chat, false);

        {
            let defaults = self.resolve_defaults(&platform, &state).await;
            let mut dirty = false;
            if let Some(model) = defaults.model {
                if state.model.as_deref() != Some(model.as_str()) {
                    state.model = Some(model);
                    dirty = true;
                }
            }
            if let Some(effort) = defaults.effort {
                if state.effort.as_deref() != Some(effort.as_str()) {
                    state.effort = Some(effort);
                    dirty = true;
                }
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
                state.cwd,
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
                {
                    if let Some(thread) = self.threads.get(key) {
                        defaults.model = thread.session.current_model();
                        if defaults.effort.is_none() {
                            defaults.effort = thread.session.current_effort();
                        }
                    }
                }
                defaults
            }
            #[cfg(test)]
            ModelProbe::Disabled => agent::ActiveDefaults::default(),
            #[cfg(test)]
            ModelProbe::Stub(probe) => probe(&state.agent, &cwd, state.requested_model.as_deref())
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

        let (running, awaiting, live_agent) = match self.threads.get(key) {
            Some(thread) => (
                thread.session.is_busy(),
                thread.pending.as_ref().map(|p| p.tool.clone()),
                Some(thread.session.name()),
            ),
            None => (false, None, None),
        };

        let mut note = format!(
            "agent    {}\nmodel    {}\ndir      {}\nsession  {}\nstate    {}\ntools    {}",
            live_agent.unwrap_or(&state.agent),
            model_label(&state),
            state.cwd,
            state.session_id.as_deref().unwrap_or("(new)"),
            if running { "turn running" } else { "idle" },
            approvals(&state.agent, state.auto)
        );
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
        self.held.remove(target);
        self.queued.remove(target);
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
        self.idle.remove(target);
        self.transcripts.remove(target);
        self.progress_sent.remove(target);
        self.titles.remove(target);
        self.spawned.remove(&target.to_string());
        self.outboxes.remove(target);
        self.picks.remove(&chat);
        self.journal.reset(target);
        self.store.delete_thread(&target.to_string())?;
        self.refresh_next_schedule();

        let many = self.store.thread_keys(&chat)?.len() > 1;
        self.labeled.insert(chat, many);
        tracing::info!(thread = %target, "closed task");
        Ok(())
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
            let note = format!("Not a directory: {}", expanded.display());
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
        self.journal
            .note(key, &format!("working directory is now {}", state.cwd));

        let note = format!("Working in {}. New session.", state.cwd);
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
        let mut note = format!("Now using {name} in {}.", state.cwd);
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
        use control::Reply;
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
                state.cwd,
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
                state.cwd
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
            state.cwd,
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

    /// Read or change the model this thread's agent runs.
    ///
    /// The one switch here that keeps the conversation. `/cd` and `/agent`
    /// start a fresh session because a directory is fixed when a process
    /// starts and a transcript cannot move between agents; a model is neither.
    /// A long-lived session (Claude Code, ACP) changes it in place, and an
    /// agent that runs a process per turn passes a different flag to the next.
    async fn on_model(&mut self, key: &ThreadKey, want: ModelRequest) -> Result<()> {
        let state = self.state(key)?;
        if matches!(want, ModelRequest::Report) {
            return self.report_model(key, state).await;
        }
        match self.apply_model_change(key, want).await? {
            Ok(note) | Err(note) => self.say(key, &note),
        }
    }

    async fn apply_model_change(
        &mut self,
        key: &ThreadKey,
        want: ModelRequest,
    ) -> Result<std::result::Result<String, String>> {
        let mut state = self.state(key)?;

        let wanted = match want {
            ModelRequest::Report => unreachable!("handled by caller"),
            ModelRequest::Reset => None,
            // Never a valid name in any of the vocabularies, and the
            // shape of a sentence typed at a command: "/model use opus please".
            ModelRequest::Set(name) if name.split_whitespace().count() > 1 => {
                return Ok(Err(format!(
                    "Usage: /model <name>\n\nNo model is called '{name}'. \
                     /model on its own says what is running."
                )));
            }
            ModelRequest::Set(name) => Some(name),
        };

        // Tell the session, when one is up. This is also the only place a name
        // is checked: Claude Code answers a bad one with a reason, while
        // `--model` at spawn takes anything and fails a turn later instead.
        let (confirmed, live_effort) = match self.threads.get_mut(key) {
            Some(thread) => match thread.session.set_model(wanted.as_deref()).await {
                Ok(resolved) => (Some(resolved), Some(thread.session.current_effort())),
                Err(e) => {
                    return Ok(Err(format!("{} would not take that: {e}", state.agent)));
                }
            },
            None => (None, None),
        };

        // What the agent resolved it to, else what was typed, else nothing —
        // and nothing is the right answer after a reset nobody confirmed,
        // because the default is the agent's to know, not ours to guess.
        let checked = confirmed.is_some();
        state.model = confirmed.flatten().or_else(|| wanted.clone());
        state.requested_model = wanted.clone();
        if let Some(effort) = live_effort {
            state.effort = effort;
        }
        self.store.put(&state)?;

        let effort_display = state
            .effort
            .as_deref()
            .or(state.requested_effort.as_deref());
        let mut note = match (&wanted, &state.model) {
            (Some(_), Some(model)) => format!(
                "From the next turn, {} runs {}.",
                state.agent,
                format_model_and_effort(model, effort_display)
            ),
            (None, Some(model)) => format!(
                "{} picks its own model again ({}).",
                state.agent,
                format_model_and_effort(model, effort_display)
            ),
            (_, None) => format!("{} picks its own model again.", state.agent),
        };

        // Said only when it is true. A name nobody checked is a turn that fails
        // later for a reason nothing here will have mentioned.
        if !checked && wanted.is_some() {
            note.push_str(
                "\n\nNothing is running to check the name against — if the agent \
                 does not know it, the next turn is where that shows up.",
            );
        }
        Ok(Ok(note))
    }

    /// Read or change the reasoning/thinking effort level for this thread.
    async fn on_effort(&mut self, key: &ThreadKey, want: EffortRequest) -> Result<()> {
        let state = self.state(key)?;
        if matches!(want, EffortRequest::Report) {
            return self.report_effort(key, state).await;
        }
        match self.apply_effort_change(key, want).await? {
            Ok(note) | Err(note) => self.say(key, &note),
        }
    }

    async fn apply_effort_change(
        &mut self,
        key: &ThreadKey,
        want: EffortRequest,
    ) -> Result<std::result::Result<String, String>> {
        let mut state = self.state(key)?;

        let wanted = match want {
            EffortRequest::Report => unreachable!("handled by caller"),
            EffortRequest::Reset => None,
            EffortRequest::Set(level) if level.split_whitespace().count() > 1 => {
                return Ok(Err(format!(
                    "Usage: /effort <level>\n\nNo effort level is called '{level}'. \
                     /effort on its own says what is running."
                )));
            }
            EffortRequest::Set(level) => Some(level),
        };

        // For long-lived sessions (Claude, ACP) in live mode, prewarm so the
        // agent validates and applies the effort level immediately rather than
        // accepting an unverified string.
        if !self.threads.contains_key(key)
            && matches!(self.model_probe, ModelProbe::Live)
            && agent::supports_session_prewarm(&state.agent)
            && PathBuf::from(&state.cwd).is_dir()
        {
            if let Err(e) = self.ensure_thread(key).await {
                return Ok(Err(format!("could not start {}: {e:#}", state.agent)));
            }
        }

        let resolved = match self.threads.get_mut(key) {
            Some(thread) => match thread.session.set_effort(wanted.as_deref()).await {
                Ok(resolved) => {
                    if let Some(model) = thread.session.current_model() {
                        state.model = Some(model);
                    }
                    resolved
                }
                Err(e) => {
                    return Ok(Err(format!("{} would not take that: {e}", state.agent)));
                }
            },
            None => match wanted.as_deref() {
                Some(level) => match agent::backend_for(&state.agent) {
                    Some(agent::Backend::Pi) => match crate::pi::validate_thinking_level(level) {
                        Ok(canonical) => Some(canonical),
                        Err(e) => {
                            return Ok(Err(format!("{} would not take that: {e}", state.agent)));
                        }
                    },
                    Some(agent::Backend::Codex) if matches!(self.model_probe, ModelProbe::Live) => {
                        let cwd = PathBuf::from(&state.cwd);
                        let active_model =
                            state.model.as_deref().or(state.requested_model.as_deref());
                        match crate::codex::validate_effort(&cwd, active_model, level).await {
                            Ok(canonical) => Some(canonical),
                            Err(e) => {
                                return Ok(Err(format!(
                                    "{} would not take that: {e}",
                                    state.agent
                                )));
                            }
                        }
                    }
                    _ => Some(level.to_string()),
                },
                None => {
                    let cwd = PathBuf::from(&state.cwd);
                    if matches!(self.model_probe, ModelProbe::Live) && cwd.is_dir() {
                        agent::probe_defaults(
                            &state.agent,
                            &cwd,
                            state.requested_model.as_deref(),
                            None,
                        )
                        .await
                        .effort
                    } else {
                        None
                    }
                }
            },
        };

        state.requested_effort = wanted.as_ref().map(|_| {
            resolved
                .clone()
                .unwrap_or_else(|| wanted.clone().unwrap_or_default())
        });
        state.effort = resolved.clone();
        self.store.put(&state)?;

        let model_name = state.model.as_deref().or(state.requested_model.as_deref());
        let note = match (&wanted, &state.effort) {
            (Some(_), Some(effort)) => match model_name {
                Some(m) => format!(
                    "From the next turn, {} runs {}.",
                    state.agent,
                    format_model_and_effort(m, Some(effort))
                ),
                None => format!("From the next turn, {} effort is {effort}.", state.agent),
            },
            (None, Some(effort)) => match model_name {
                Some(m) => format!(
                    "{} is back on its default effort ({}).",
                    state.agent,
                    format_model_and_effort(m, Some(effort))
                ),
                None => format!("{} is back on its default effort ({effort}).", state.agent),
            },
            (_, None) => format!("{} is back on its default effort.", state.agent),
        };
        Ok(Ok(note))
    }

    async fn report_effort(
        &mut self,
        key: &ThreadKey,
        mut state: crate::store::ThreadState,
    ) -> Result<()> {
        if !self.threads.contains_key(key)
            && matches!(self.model_probe, ModelProbe::Live)
            && agent::supports_session_prewarm(&state.agent)
            && PathBuf::from(&state.cwd).is_dir()
        {
            if let Err(e) = self.ensure_thread(key).await {
                let mut note = format_effort_header(
                    &state.agent,
                    state.model.as_deref().or(state.requested_model.as_deref()),
                    state.effort.as_deref(),
                    state.requested_effort.as_deref(),
                );
                note.push_str(
                    "\n\n/effort <level> switches; /effort default hands the choice back.",
                );
                note.push_str(&format!("\n{e:#}"));
                return self.say(key, &note);
            }
        }

        if let Some(thread) = self.threads.get(key) {
            let live_model = thread.session.current_model();
            let live_effort = thread.session.current_effort();
            let offered = thread.session.efforts();
            let mut dirty = false;
            if let Some(model) = live_model {
                if state.model.as_deref() != Some(model.as_str()) {
                    state.model = Some(model);
                    dirty = true;
                }
            }
            if let Some(effort) = live_effort {
                if state.effort.as_deref() != Some(effort.as_str()) {
                    state.effort = Some(effort);
                    dirty = true;
                }
            }
            if dirty {
                self.store.put(&state)?;
            }
            if !offered.is_empty() || agent::supports_session_prewarm(&state.agent) {
                let mut note = format_effort_header(
                    &state.agent,
                    state.model.as_deref().or(state.requested_model.as_deref()),
                    state.effort.as_deref(),
                    state.requested_effort.as_deref(),
                );
                if offered.is_empty() {
                    note.push_str("\n\nThis model does not expose configurable effort levels.");
                } else {
                    note.push_str(
                        "\n\n/effort <level> switches; /effort default hands the choice back.",
                    );
                    note.push_str(&format!("\nIt offers: {}", offered.join(", ")));
                }
                return self.say(key, &note);
            }
        }

        let heading = (self.chat_is_labeled(key) && !self.main_needs_no_heading(key))
            .then(|| self.task_heading(key));
        let Some(outbox) = self.outbox(key).cloned() else {
            return Ok(());
        };
        let key_clone = key.clone();
        let name = state.agent.clone();
        let cwd = PathBuf::from(&state.cwd);
        let stored_model = state.model.clone();
        let requested_model = state.requested_model.clone();
        let stored_effort = state.effort.clone();
        let requested_effort = state.requested_effort.clone();
        let probe_mode = self.model_probe.clone();
        let probe_tx = self.model_probe_tx.clone();

        tokio::spawn(async move {
            let probed = match probe_mode {
                ModelProbe::Live => {
                    agent::probe_models(
                        &name,
                        &cwd,
                        requested_model.as_deref(),
                        requested_effort.as_deref(),
                    )
                    .await
                }
                #[cfg(test)]
                ModelProbe::Disabled => Err(anyhow::anyhow!("effort probing disabled in test")),
                #[cfg(test)]
                ModelProbe::Stub(probe) => probe(&name, &cwd, requested_model.as_deref()),
            };

            let (discovered_model, discovered_effort, tail) = match probed {
                Ok(catalog) => {
                    if (stored_model.is_none() && catalog.current.is_some())
                        || (stored_effort.is_none() && catalog.current_effort.is_some())
                    {
                        let _ = probe_tx.send((
                            key_clone,
                            name.clone(),
                            catalog.current.clone(),
                            catalog.current_effort.clone(),
                        ));
                    }
                    let tail = if catalog.efforts.is_empty() {
                        String::new()
                    } else {
                        format!("\nIt offers: {}", catalog.efforts.join(", "))
                    };
                    (catalog.current, catalog.current_effort, tail)
                }
                Err(e) => (None, None, format!("\n{e:#}")),
            };

            let effective_model = stored_model
                .as_deref()
                .or(discovered_model.as_deref())
                .or(requested_model.as_deref());
            let effective_effort = stored_effort.as_deref().or(discovered_effort.as_deref());
            let mut note = format_effort_header(
                &name,
                effective_model,
                effective_effort,
                requested_effort.as_deref(),
            );
            note.push_str("\n\n/effort <level> switches; /effort default hands the choice back.");
            note.push_str(&tail);
            let note = match heading {
                Some(h) => prefix_title(&h, &note),
                None => note,
            };
            outbox.queue(OutJob::Say(note));
        });
        Ok(())
    }

    /// What `/model` says when asked nothing: what is running, and what else
    /// this agent has said it will take.
    async fn report_model(
        &mut self,
        key: &ThreadKey,
        mut state: crate::store::ThreadState,
    ) -> Result<()> {
        // Agents whose CLIs have no standalone model-list command (Claude Code,
        // Copilot) report both their current model and full catalog during the
        // session handshake (no prompt / no token spend). Prewarm the live
        // session on first `/model` so the first check answers completely.
        if !self.threads.contains_key(key)
            && matches!(self.model_probe, ModelProbe::Live)
            && agent::needs_session_for_models(&state.agent)
        {
            match self.ensure_thread(key).await {
                Ok(()) => {}
                Err(e) => {
                    let cwd = PathBuf::from(&state.cwd);
                    if state.model.is_none() || state.effort.is_none() {
                        let defaults = agent::probe_defaults(
                            &state.agent,
                            &cwd,
                            state.requested_model.as_deref(),
                            state.requested_effort.as_deref(),
                        )
                        .await;
                        if state.model.is_none() {
                            state.model = defaults.model;
                        }
                        if state.effort.is_none() {
                            state.effort = defaults.effort;
                        }
                    }
                    let mut note = format_model_header(
                        &state.agent,
                        state.model.as_deref(),
                        state.requested_model.as_deref(),
                        state
                            .effort
                            .as_deref()
                            .or(state.requested_effort.as_deref()),
                    );
                    note.push_str(
                        "\n\n/model <name> switches; /model default hands the choice back.",
                    );
                    note.push_str(&format!("\n{e:#}"));
                    return self.say(key, &note);
                }
            }
        }

        // A live session that volunteered its catalog (Claude, ACP) already has
        // both what is running and what else it accepts.
        if let Some(thread) = self.threads.get(key) {
            let live_model = thread.session.current_model();
            let live_effort = thread.session.current_effort();
            let offered = thread.session.models();
            let mut dirty = false;
            if let Some(model) = live_model {
                if state.model.as_deref() != Some(model.as_str()) {
                    state.model = Some(model);
                    dirty = true;
                }
            }
            if let Some(effort) = live_effort {
                if state.effort.as_deref() != Some(effort.as_str()) {
                    state.effort = Some(effort);
                    dirty = true;
                }
            }
            if dirty {
                self.store.put(&state)?;
            }
            if !offered.is_empty() {
                let mut note = format_model_header(
                    &state.agent,
                    state.model.as_deref(),
                    state.requested_model.as_deref(),
                    state
                        .effort
                        .as_deref()
                        .or(state.requested_effort.as_deref()),
                );
                note.push_str("\n\n/model <name> switches; /model default hands the choice back.");
                note.push_str(&format!("\nIt offers: {}", offered.join(", ")));
                return self.say(key, &note);
            }
        }

        // Nothing volunteered from a live session, so probe the CLI — on a task
        // of its own so a slow process never stalls other threads. Probing gets
        // both the active default model and the offered list before formatting
        // the single reply.
        let heading = (self.chat_is_labeled(key) && !self.main_needs_no_heading(key))
            .then(|| self.task_heading(key));
        let Some(outbox) = self.outbox(key).cloned() else {
            return Ok(());
        };
        let key_clone = key.clone();
        let name = state.agent.clone();
        let cwd = PathBuf::from(&state.cwd);
        let stored_model = state.model.clone();
        let requested_model = state.requested_model.clone();
        let stored_effort = state.effort.clone();
        let requested_effort = state.requested_effort.clone();
        let probe_mode = self.model_probe.clone();
        let probe_tx = self.model_probe_tx.clone();

        tokio::spawn(async move {
            let probed = match probe_mode {
                ModelProbe::Live => {
                    agent::probe_models(
                        &name,
                        &cwd,
                        requested_model.as_deref(),
                        requested_effort.as_deref(),
                    )
                    .await
                }
                #[cfg(test)]
                ModelProbe::Disabled => {
                    if agent::needs_session_for_models(&name) {
                        Err(anyhow::anyhow!(
                            "{name}'s model list comes with a live session — send it a message \
                             first, and /model will show it"
                        ))
                    } else {
                        Err(anyhow::anyhow!("model probing disabled in test"))
                    }
                }
                #[cfg(test)]
                ModelProbe::Stub(probe) => probe(&name, &cwd, requested_model.as_deref()),
            };

            let (discovered_model, discovered_effort, tail) = match probed {
                Ok(catalog) => {
                    if (stored_model.is_none() && catalog.current.is_some())
                        || (stored_effort.is_none() && catalog.current_effort.is_some())
                    {
                        let _ = probe_tx.send((
                            key_clone,
                            name.clone(),
                            catalog.current.clone(),
                            catalog.current_effort.clone(),
                        ));
                    }
                    let tail = if catalog.models.is_empty() {
                        String::new()
                    } else {
                        format!("\nIt offers: {}", catalog.models.join(", "))
                    };
                    (catalog.current, catalog.current_effort, tail)
                }
                // `{e:#}` and not `{e}`: the outermost context is the command
                // that was run, and the reason it failed is behind it.
                Err(e) => (None, None, format!("\n{e:#}")),
            };

            let effective = stored_model.as_deref().or(discovered_model.as_deref());
            let effective_effort = stored_effort
                .as_deref()
                .or(discovered_effort.as_deref())
                .or(requested_effort.as_deref());
            let mut note = format_model_header(
                &name,
                effective,
                requested_model.as_deref(),
                effective_effort,
            );
            note.push_str("\n\n/model <name> switches; /model default hands the choice back.");
            note.push_str(&tail);
            let note = match heading {
                Some(h) => prefix_title(&h, &note),
                None => note,
            };
            outbox.queue(OutJob::Say(note));
        });
        Ok(())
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
                let matches = self
                    .busy_pending
                    .get(&chat)
                    .is_some_and(|pending| pending.token == token);
                if !matches {
                    ack_tap(self, "Already handled");
                    self.say(&current, "That prompt has moved on.")?;
                    return Ok(current);
                }
                let pending = self.busy_pending.remove(&chat).expect("just matched");
                ack_tap(self, "Queued");
                self.queue_busy_prompt(pending).await
            }
            TaskPick::BusySendNow(token) => {
                let matches = self
                    .busy_pending
                    .get(&chat)
                    .is_some_and(|pending| pending.token == token);
                if !matches {
                    ack_tap(self, "Already handled");
                    self.say(&current, "That prompt has moved on.")?;
                    return Ok(current);
                }
                let pending = self.busy_pending.remove(&chat).expect("just matched");
                ack_tap(self, "Sending now");
                self.send_now_busy_prompt(pending).await
            }
            TaskPick::BusyNew(token) => {
                let matches = self
                    .busy_pending
                    .get(&chat)
                    .is_some_and(|pending| pending.token == token);
                if !matches {
                    ack_tap(self, "Already handled");
                    self.say(&current, "That prompt has moved on.")?;
                    return Ok(current);
                }
                let pending = self.busy_pending.remove(&chat).expect("just matched");
                ack_tap(self, "Started subtask");
                self.subtask_busy_prompt(pending).await
            }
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
            self.start_turn_inner(
                &pending.task,
                &pending.prompt,
                &pending.prompt,
                Some((pending.title, pending.message_ids)),
            )
            .await?;
            return Ok(pending.task);
        }

        let queue = self.queued.entry(pending.task.clone()).or_default();
        queue.push_back(QueuedPrompt {
            prompt: pending.prompt.clone(),
            record: pending.prompt,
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
            .start_turn(&pending.task, &pending.prompt, &pending.prompt)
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
            .start_turn(&key, &pending.prompt, &pending.prompt)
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
            if let Some(id) = next.schedule {
                if !self
                    .store
                    .schedule(id)?
                    .is_some_and(|job| job.status == "queued")
                {
                    return Box::pin(self.drain_queued(key)).await;
                }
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
                path.display()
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
        if self.queue(key, OutJob::Turn(last)) {
            if let Some(thread) = self.threads.get_mut(key) {
                thread.renderer.mark_sent(text);
            }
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

        if self.queue(key, OutJob::Turn(pages.current)) {
            if let Some(thread) = self.threads.get_mut(key) {
                thread.renderer.mark_sent(text);
            }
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
                    tracing::info!(thread = %key, "sending {}", path.display());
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
                tracing::info!(thread = %key, "sending {}", path.display());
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
                tracing::warn!("could not spill to {}: {e}", path.display());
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

    /// The task a plain reply goes to. Absent in the store means the original
    /// conversation, which is also what a chat has before anyone starts a second.
    fn focused_key(&self, platform: &ThreadKey) -> Result<ThreadKey> {
        match self.store.focus(&platform.to_string())? {
            Some(id) if !id.is_empty() => Ok(platform.with_task(Some(id))),
            _ => Ok(platform.clone()),
        }
    }

    fn arm(&mut self, platform: &ThreadKey) -> Result<()> {
        let chat = platform.to_string();
        self.armed.insert(chat.clone());
        self.picks.remove(&chat);
        let key = self.focused_key(platform)?;
        self.say(
            &key,
            "Send the next message and it starts a new task. /task again cancels.",
        )
    }

    /// Focus the task a reply points at, if it is one of this chat's.
    fn follow_reply(&mut self, platform: &ThreadKey, target: &ThreadKey) -> Result<()> {
        if !target.same_chat(platform) {
            return Ok(());
        }
        if target.task_id.is_some() && self.store.get(&target.to_string())?.is_none() {
            return Ok(());
        }
        let chat = platform.to_string();
        self.armed.remove(&chat);
        if self.focused_key(platform)? != *target {
            tracing::info!(thread = %target, "reply switched task");
            self.store.set_focus(&chat, target.task_id.as_deref())?;
        }
        Ok(())
    }

    /// Point the chat at this task. `None` is the original conversation.
    fn focus_task(&mut self, platform: &ThreadKey, task_id: Option<String>) -> Result<ThreadKey> {
        let key = platform.with_task(task_id.clone());
        if task_id.is_some() && self.store.get(&key.to_string())?.is_none() {
            let current = self.focused_key(platform)?;
            self.say(&current, "That task is gone. Send /tasks again.")?;
            return Ok(current);
        }
        self.store
            .set_focus(&platform.to_string(), task_id.as_deref())?;
        let title = self.task_title(&key);
        let number = task_number(&key);
        self.say(&key, &format!("Now on [{number}] {title}."))?;
        Ok(key)
    }

    /// Open a task, copy the conversation it was started from, and focus it.
    ///
    /// The copy is the directory, the agent, the model that was asked for and
    /// whether tool calls ask first. Not the session: this is a new
    /// conversation, and the agent assigns its own id on the first turn.
    fn begin_task(
        &mut self,
        platform: &ThreadKey,
        text: &str,
        files: &[Attachment],
    ) -> Result<ThreadKey> {
        let parent = self.focused_key(platform)?;
        let key = self.create_task(&parent, task_title_from(text, files))?;
        self.store
            .set_focus(&platform.to_string(), key.task_id.as_deref())?;
        self.armed.remove(&platform.to_string());
        Ok(key)
    }

    /// A new task copied from `parent`, as [`Core::begin_task`] describes,
    /// without moving the chat's focus to it.
    fn create_task(&mut self, parent_key: &ThreadKey, title: String) -> Result<ThreadKey> {
        let platform = parent_key.platform();
        let parent = self.state(parent_key)?;
        let id = self.next_task_id(&platform)?;
        let key = platform.with_task(Some(id));
        self.store.put(&crate::store::ThreadState {
            key: key.to_string(),
            session_id: None,
            cwd: parent.cwd,
            agent: parent.agent,
            model: None,
            requested_model: parent.requested_model,
            effort: None,
            requested_effort: parent.requested_effort,
            auto: parent.auto,
            title: Some(title.clone()),
        })?;
        self.titles.insert(key.clone(), title.clone());
        self.labeled.insert(platform.to_string(), true);
        tracing::info!(thread = %key, %title, "new task");
        Ok(key)
    }

    fn next_task_id(&self, platform: &ThreadKey) -> Result<String> {
        let chat = platform.to_string();
        let prefix = format!("{chat}#t");
        let max = self
            .store
            .thread_keys(&chat)?
            .iter()
            .filter_map(|key| key.strip_prefix(&prefix))
            .filter_map(|n| n.parse::<u32>().ok())
            .max()
            .unwrap_or(0);
        Ok(format!("t{}", max + 1))
    }

    fn tasks_of(&self, platform: &ThreadKey) -> Result<Vec<ThreadKey>> {
        let mut keys = self.chat_thread_keys(platform);
        if !keys.iter().any(|key| key.task_id.is_none()) {
            keys.push(platform.clone());
        }
        keys.sort_by_key(task_ord);
        Ok(keys)
    }

    fn chat_thread_keys(&self, platform: &ThreadKey) -> Vec<ThreadKey> {
        self.store
            .thread_keys(&platform.to_string())
            .unwrap_or_default()
            .into_iter()
            .map(|stored| key_from_stored(platform, &stored))
            .collect()
    }

    /// Main, in focus, with every other task in the chat quiet.
    fn main_needs_no_heading(&self, key: &ThreadKey) -> bool {
        if key.task_id.is_some() {
            return false;
        }
        if self.focused_key(&key.platform()).ok().as_ref() != Some(key) {
            return false;
        }
        !self
            .chat_thread_keys(&key.platform())
            .iter()
            .filter(|other| *other != key)
            .any(|other| {
                self.held.contains_key(other)
                    || self.wakeups.contains_key(other)
                    || self
                        .threads
                        .get(other)
                        .is_some_and(|t| t.turn_running || t.pending.is_some())
            })
    }

    fn chat_is_labeled(&mut self, key: &ThreadKey) -> bool {
        let chat = key.platform().to_string();
        if let Some(known) = self.labeled.get(&chat) {
            return *known;
        }
        let many = self
            .store
            .thread_keys(&chat)
            .map(|keys| keys.len() > 1)
            .unwrap_or(false);
        self.labeled.insert(chat, many);
        many
    }

    /// The first line of a labeled message: the task's number, the same one
    /// `/tasks` lists it under, and its name.
    ///
    /// The number is what makes two tasks' replies tell apart at a glance in a
    /// chat where they interleave, and it is what you type to switch. A task
    /// you are not in also says how to get back to it, where replying works —
    /// otherwise its question or answer reads as though a plain message would
    /// reach it, and a plain message goes to the task in focus.
    fn task_heading(&mut self, key: &ThreadKey) -> String {
        let mut heading = format!("[{}] {}", task_number(key), self.task_title(key));
        let routes = self
            .channel(key)
            .is_some_and(|channel| channel.routes_replies());
        if routes && self.focused_key(&key.platform()).ok().as_ref() != Some(key) {
            heading.push_str(" · reply to this to continue it");
        }
        heading
    }

    fn task_title(&mut self, key: &ThreadKey) -> String {
        if let Some(title) = self.titles.get(key) {
            return title.clone();
        }
        let title = self
            .store
            .get(&key.to_string())
            .ok()
            .flatten()
            .and_then(|state| state.title)
            .filter(|title| !title.is_empty())
            .unwrap_or_else(|| match &key.task_id {
                Some(id) => id.clone(),
                None => "main".to_string(),
            });
        self.titles.insert(key.clone(), title.clone());
        title
    }

    fn task_phase(&self, key: &ThreadKey) -> &'static str {
        if self.held.contains_key(key) {
            return "running";
        }
        match self.threads.get(key) {
            Some(thread)
                if (thread.turn_running || self.wakeups.contains_key(key))
                    && thread.pending.is_none() =>
            {
                "running"
            }
            _ => "waiting",
        }
    }

    // ---- schedules -----------------------------------------------------

    /// Recompute the earliest active schedule time across enabled channels.
    ///
    /// Called only when schedules change (startup, add, cancel, fire, task
    /// close, `/new`) — never on a timer. When `None`, the event loop's
    /// schedule branch awaits `std::future::pending()` with zero wakeups.
    fn refresh_next_schedule(&mut self) {
        let enabled: Vec<&str> = self.channels.keys().copied().collect();
        self.next_schedule_at = self
            .store
            .next_active_schedule_time_for_channels(&enabled)
            .unwrap_or(None);
    }

    /// `/schedules` [cancel <id ...|all>] from chat.
    fn on_schedules(&mut self, key: &ThreadKey, arg: &str) -> Result<()> {
        let platform = key.platform();
        let arg = arg.trim();
        if arg.is_empty() || arg.eq_ignore_ascii_case("list") {
            let text = self.format_schedule_list(&platform, schedule::unix_now())?;
            return self.say(key, &text);
        }

        let (sub, rest) = match arg.split_once(char::is_whitespace) {
            Some((s, r)) => (s, r.trim()),
            None => (arg, ""),
        };
        if matches!(
            sub.to_ascii_lowercase().as_str(),
            "cancel" | "del" | "delete" | "rm" | "remove"
        ) {
            if rest.is_empty() {
                return self.say(
                    key,
                    "Say which schedule id to cancel, e.g. `/schedules cancel 1` or `/schedules cancel all`.",
                );
            }
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            let all = tokens.iter().any(|t| t.eq_ignore_ascii_case("all"));
            let mut ids = Vec::new();
            if !all {
                for tok in tokens {
                    match tok.trim_start_matches('#').parse::<i64>() {
                        Ok(id) => ids.push(id),
                        Err(_) => {
                            return self.say(
                                key,
                                &format!(
                                    "'{tok}' is not a schedule id. Run `/schedules` to see active ids."
                                ),
                            );
                        }
                    }
                }
            }
            match self.schedule_cancel(&platform, &ids, all) {
                Ok(text) => self.say(key, &text),
                Err(e) => self.say(key, &format!("{e:#}")),
            }
        } else {
            self.say(
                key,
                "Usage: `/schedules` to list, or `/schedules cancel <id|all>` to cancel.",
            )
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn schedule_add(
        &mut self,
        key: &ThreadKey,
        after: Option<&str>,
        at: Option<&str>,
        cron: Option<&str>,
        max_runs: Option<u32>,
        misfire_secs: Option<i64>,
        prompt: &str,
        now_utc: i64,
        zone: &schedule::Zone,
    ) -> Result<String> {
        let prompt = prompt.trim();
        if prompt.is_empty() {
            anyhow::bail!("say what prompt should run when the schedule fires");
        }
        let chosen = after.is_some() as u8 + at.is_some() as u8 + cron.is_some() as u8;
        if chosen != 1 {
            anyhow::bail!("specify exactly one of --in, --at, or --cron");
        }
        if max_runs.is_some() && cron.is_none() {
            anyhow::bail!("--max-runs only applies to --cron schedules");
        }
        let misfire = misfire_secs.unwrap_or(schedule::DEFAULT_MISFIRE_SECS);
        if misfire < 0 {
            anyhow::bail!("--misfire-secs must be >= 0");
        }

        let parsed = if let Some(delay) = after {
            schedule::parse_in(delay, now_utc, zone)?
        } else if let Some(when) = at {
            schedule::parse_at(when, now_utc, zone)?
        } else if let Some(expr) = cron {
            schedule::parse_cron_spec(expr, now_utc, zone, max_runs)?
        } else {
            unreachable!()
        };

        let job = self.store.add_schedule(&NewSchedule {
            thread_key: key.to_string(),
            channel: key.channel.to_string(),
            chat_id: key.chat_id.clone(),
            topic_id: key.topic_id.clone(),
            task_id: key.task_id.clone(),
            kind: parsed.kind.as_str().to_string(),
            spec: parsed.spec,
            tz: parsed.tz,
            prompt: prompt.to_string(),
            remaining_runs: parsed.remaining_runs,
            next_run_at: parsed.next_run_at,
            misfire_secs: misfire,
            created_at: now_utc,
        })?;
        self.refresh_next_schedule();

        let when = schedule::format_timestamp(job.next_run_at, &schedule::Zone::named(&job.tz));
        let delta = schedule::format_duration(job.next_run_at.saturating_sub(now_utc));
        let kind_note = match parsed.kind {
            schedule::Kind::Once => "one-shot".to_string(),
            schedule::Kind::Cron => match job.remaining_runs {
                Some(1) => format!("cron `{}` (1 run)", job.spec),
                Some(n) => format!("cron `{}` ({n} runs)", job.spec),
                None => format!("cron `{}` (recurring)", job.spec),
            },
        };
        Ok(format!(
            "Scheduled #{id} ({kind_note}) for {when} (in {delta}).",
            id = job.id
        ))
    }

    fn schedule_cancel(&mut self, platform: &ThreadKey, ids: &[i64], all: bool) -> Result<String> {
        let chat = platform.to_string();
        if all {
            let count = self.store.cancel_schedules_for_chat(&chat)?;
            self.refresh_next_schedule();
            self.prune_queued_schedules();
            return if count == 0 {
                Ok("No active schedules to cancel.".to_string())
            } else if count == 1 {
                Ok("Cancelled 1 schedule.".to_string())
            } else {
                Ok(format!("Cancelled {count} schedules."))
            };
        }
        if ids.is_empty() {
            anyhow::bail!("say which schedule id to cancel (or 'all')");
        }
        let mut cancelled = Vec::new();
        let mut missing = Vec::new();
        for &id in ids {
            if self.store.cancel_schedule(id, &chat)?.is_some() {
                cancelled.push(format!("#{id}"));
            } else {
                missing.push(format!("#{id}"));
            }
        }
        self.refresh_next_schedule();
        self.prune_queued_schedules();
        if cancelled.is_empty() {
            anyhow::bail!("no active schedule {} in this chat", missing.join(", "));
        }
        let mut msg = format!("Cancelled {}.", cancelled.join(", "));
        if !missing.is_empty() {
            msg.push_str(&format!(" Not found: {}.", missing.join(", ")));
        }
        Ok(msg)
    }

    fn format_schedule_list(&mut self, platform: &ThreadKey, now_utc: i64) -> Result<String> {
        let chat = platform.to_string();
        let jobs = self.store.list_active_schedules_for_chat(&chat)?;
        if jobs.is_empty() {
            return Ok("No active schedules in this chat.".to_string());
        }
        let many_tasks = self.store.thread_keys(&chat)?.len() > 1;
        let mut lines = Vec::with_capacity(jobs.len() + 1);
        for job in &jobs {
            let when = schedule::format_timestamp(job.next_run_at, &schedule::Zone::named(&job.tz));
            let rel = if job.status == "queued" {
                "queued behind a turn".to_string()
            } else if job.next_run_at > now_utc {
                format!(
                    "in {}",
                    schedule::format_duration(job.next_run_at - now_utc)
                )
            } else {
                "due now".to_string()
            };
            let kind = if job.kind == "cron" {
                match job.remaining_runs {
                    Some(n) => format!("cron `{}` ({n} left)", job.spec),
                    None => format!("cron `{}`", job.spec),
                }
            } else {
                "once".to_string()
            };
            let task_tag = if many_tasks {
                let target = ThreadKey {
                    channel: platform.channel,
                    chat_id: job.chat_id.clone(),
                    topic_id: job.topic_id.clone(),
                    task_id: job.task_id.clone(),
                };
                format!(" [{}] {}", task_number(&target), self.task_title(&target))
            } else {
                String::new()
            };
            let preview = task_title_from(&job.prompt, &[]);
            lines.push(format!(
                "#{id}{task_tag} · {when} ({rel}) · {kind} — {preview}",
                id = job.id
            ));
        }
        lines.push("Cancel with `/schedules cancel <id|all>`.".to_string());
        Ok(lines.join("\n"))
    }

    /// Fire every due scheduled job whose channel is enabled in this process.
    ///
    /// Persists the schedule's next state *before* invoking the agent so a
    /// crash mid-turn never causes an infinite replay loop. If the target task
    /// has no live session (e.g. after a service restart), [`Self::start_turn`]
    /// spawns and resumes it automatically; if the task is busy, the prompt is
    /// queued behind the active turn.
    async fn fire_due_schedules(&mut self, now_utc: i64) -> Result<()> {
        let due = self.store.due_schedules(now_utc)?;
        for job in due {
            let Some(&channel) = self
                .channels
                .keys()
                .find(|&&name| name == job.channel.as_str())
            else {
                // Channel not enabled in this `serve` run; keep the row intact.
                continue;
            };

            let key = ThreadKey {
                channel,
                chat_id: job.chat_id.clone(),
                topic_id: job.topic_id.clone(),
                task_id: job.task_id.clone(),
            };

            // If this job targeted a subtask that was deleted, retire it quietly.
            if key.task_id.is_some() && self.store.get(&job.thread_key)?.is_none() {
                self.store.update_schedule_state(
                    job.id,
                    job.last_run_at,
                    job.next_run_at,
                    job.remaining_runs,
                    "cancelled",
                )?;
                continue;
            }

            let kind = schedule::Kind::parse(&job.kind).unwrap_or(schedule::Kind::Once);
            let late_secs = now_utc.saturating_sub(job.next_run_at);

            if job.misfire_secs > 0 && late_secs > job.misfire_secs {
                self.handle_misfired_schedule(&key, &job, kind, now_utc, late_secs)?;
                continue;
            }

            let zone = schedule::Zone::named(&job.tz);
            let prompt = if late_secs >= 60 {
                format!(
                    "[Scheduled job #{} — scheduled for {}, running {} late after restart/sleep]\n{}",
                    job.id,
                    schedule::format_timestamp(job.next_run_at, &zone),
                    schedule::format_duration(late_secs),
                    job.prompt
                )
            } else {
                format!("[Scheduled job #{}]\n{}", job.id, job.prompt)
            };
            let record = format!("[scheduled #{}] {}", job.id, job.prompt);

            let busy = self.is_busy(&key)
                || self
                    .threads
                    .get(&key)
                    .is_some_and(|t| t.session.is_busy() || t.pending.is_some());
            if busy {
                tracing::info!(
                    thread = %key,
                    schedule_id = job.id,
                    "task busy; queueing due scheduled job"
                );
                self.queue_schedule(&key, job.id, prompt, record)?;
                continue;
            }

            tracing::info!(thread = %key, schedule_id = job.id, "firing scheduled job");
            // The row advances as soon as the prompt is handed over, not
            // before: a job that could not start yet stays recoverable, and a
            // crash later in the turn does not run it again.
            match self.start_turn(&key, &prompt, &record).await {
                Ok(true) => self.advance_fired_schedule(&job, kind, schedule::unix_now())?,
                Ok(false) => self.queue_schedule(&key, job.id, prompt, record)?,
                Err(e) => {
                    self.advance_fired_schedule(&job, kind, schedule::unix_now())?;
                    tracing::error!(
                        thread = %key,
                        schedule_id = job.id,
                        "starting scheduled job: {e:#}"
                    );
                    let _ = self.say(
                        &key,
                        &format!("Scheduled job #{} failed to start: {e:#}", job.id),
                    );
                }
            }
        }

        self.refresh_next_schedule();
        Ok(())
    }

    /// Park a due job behind the task's running turn: its row becomes
    /// `queued`, so it is neither fired twice nor lost by a restart.
    fn queue_schedule(
        &mut self,
        key: &ThreadKey,
        id: i64,
        prompt: String,
        record: String,
    ) -> Result<()> {
        self.store.mark_schedule_queued(id)?;
        self.queued
            .entry(key.clone())
            .or_default()
            .push_back(QueuedPrompt {
                prompt,
                record,
                schedule: Some(id),
            });
        Ok(())
    }

    /// A queued job has run, failed to start or been stopped: its row moves
    /// on (done, or a cron's next time) and the scheduler is re-armed.
    fn consume_queued_schedule(&mut self, id: i64) {
        let result = self.store.schedule(id).and_then(|job| match job {
            Some(job) if job.status == "queued" => {
                let kind = schedule::Kind::parse(&job.kind).unwrap_or(schedule::Kind::Once);
                self.advance_fired_schedule(&job, kind, schedule::unix_now())
            }
            _ => Ok(()),
        });
        if let Err(e) = result {
            tracing::error!(schedule_id = id, "advancing a queued scheduled job: {e:#}");
        }
        self.refresh_next_schedule();
    }

    /// Drop queued prompts whose scheduled job is no longer waiting
    /// (cancelled), so a cancel also reaches one already in the queue.
    fn prune_queued_schedules(&mut self) {
        let store = &self.store;
        for queue in self.queued.values_mut() {
            queue.retain(|item| match item.schedule {
                None => true,
                Some(id) => store
                    .schedule(id)
                    .ok()
                    .flatten()
                    .is_some_and(|job| job.status == "queued"),
            });
        }
        self.queued.retain(|_, queue| !queue.is_empty());
    }

    fn advance_fired_schedule(
        &self,
        job: &ScheduledJob,
        kind: schedule::Kind,
        now_utc: i64,
    ) -> Result<()> {
        if kind == schedule::Kind::Once || job.remaining_runs == Some(1) {
            self.store.update_schedule_state(
                job.id,
                Some(now_utc),
                job.next_run_at,
                Some(0),
                "done",
            )?;
            return Ok(());
        }

        let next_rem = job.remaining_runs.map(|n| n.saturating_sub(1));
        let next_ts = schedule::CronExpr::parse(&job.spec)
            .ok()
            .and_then(|c| c.next_after(now_utc, &schedule::Zone::named(&job.tz)));
        match next_ts {
            Some(ts) => {
                self.store
                    .update_schedule_state(job.id, Some(now_utc), ts, next_rem, "active")?;
            }
            None => {
                self.store.update_schedule_state(
                    job.id,
                    Some(now_utc),
                    job.next_run_at,
                    next_rem,
                    "done",
                )?;
            }
        }
        Ok(())
    }

    fn handle_misfired_schedule(
        &mut self,
        key: &ThreadKey,
        job: &ScheduledJob,
        kind: schedule::Kind,
        now_utc: i64,
        late_secs: i64,
    ) -> Result<()> {
        if kind == schedule::Kind::Once || job.remaining_runs == Some(1) {
            self.store.update_schedule_state(
                job.id,
                job.last_run_at,
                job.next_run_at,
                job.remaining_runs,
                "expired",
            )?;
            let preview = task_title_from(&job.prompt, &[]);
            let _ = self.say(
                key,
                &format!(
                    "Scheduled job #{} expired (missed by {} while offline): {}",
                    job.id,
                    schedule::format_duration(late_secs),
                    preview
                ),
            );
            return Ok(());
        }

        // Recurring cron: skip missed ticks and jump straight to the next future run.
        let next_ts = schedule::CronExpr::parse(&job.spec)
            .ok()
            .and_then(|c| c.next_after(now_utc, &schedule::Zone::named(&job.tz)));
        match next_ts {
            Some(ts) => {
                self.store.update_schedule_state(
                    job.id,
                    job.last_run_at,
                    ts,
                    job.remaining_runs,
                    "active",
                )?;
                tracing::info!(
                    thread = %key,
                    schedule_id = job.id,
                    late_secs,
                    next_run_at = ts,
                    "skipped missed cron run(s) beyond misfire window"
                );
            }
            None => {
                self.store.update_schedule_state(
                    job.id,
                    job.last_run_at,
                    job.next_run_at,
                    job.remaining_runs,
                    "done",
                )?;
            }
        }
        Ok(())
    }

    // ---- control -------------------------------------------------------

    /// One `omatether task …` from an agent this core spawned.
    async fn on_control(&mut self, request: control::Request) -> control::Reply {
        let Some(key) = self.spawned.get(&request.thread).cloned() else {
            return control::Reply::err(format!(
                "omatether has no thread '{}'. This works from an agent omatether \
                 started, while omatether is still running.",
                request.thread
            ));
        };
        match self.control_op(&key, request.op).await {
            Ok(reply) => reply,
            Err(e) => control::Reply::err(format!("{e:#}")),
        }
    }

    async fn control_op(&mut self, key: &ThreadKey, op: control::Op) -> Result<control::Reply> {
        use control::{Op, Reply};
        let platform = key.platform();
        match op {
            Op::TaskList => {
                let focus = self.focused_key(&platform)?;
                let mut lines = Vec::new();
                for task in self.tasks_of(&platform)? {
                    let mut line = format!(
                        "{}. {} — {}",
                        task_number(&task),
                        self.task_title(&task),
                        self.task_phase(&task)
                    );
                    if task == *key {
                        line.push_str(" · you");
                    }
                    if task == focus {
                        line.push_str(" · the chat is here");
                    }
                    lines.push(line);
                }
                Ok(Reply::ok(lines.join("\n")))
            }

            Op::TaskNew { prompt, title } => {
                let prompt = prompt.trim();
                if prompt.is_empty() {
                    return Ok(Reply::err("say what the task is for"));
                }
                let title = task_title_from(title.as_deref().unwrap_or(prompt), &[]);
                let task = self.create_task(key, title)?;
                let (number, title) = (task_number(&task), self.task_title(&task));
                let from = format!("[{}] {}", task_number(key), self.task_title(key));
                self.say(&task, &format!("Started from {from}."))?;
                if let Err(e) = self.start_turn(&task, prompt, prompt).await {
                    self.say(&task, &format!("Could not start: {e:#}"))?;
                    return Ok(Reply::err(format!(
                        "task [{number}] was made but its agent did not start: {e:#}"
                    )));
                }
                Ok(Reply::ok(format!(
                    "Started task [{number}] {title}. It runs alongside this one, and \
                     its replies reach the chat under that heading. The person's next \
                     message still comes to you unless they switch, or you run \
                     `omatether task switch {number}`."
                )))
            }

            Op::TaskSwitch { number } => {
                let Some(target) = self
                    .tasks_of(&platform)?
                    .into_iter()
                    .find(|task| task_number(task) == number)
                else {
                    return Ok(Reply::err(format!(
                        "there is no task {number}; `omatether task list` shows them"
                    )));
                };
                self.armed.remove(&platform.to_string());
                self.focus_task(&platform, target.task_id.clone())?;
                Ok(Reply::ok(format!(
                    "The chat is on [{number}] {} now: the person's next message goes there.",
                    self.task_title(&target)
                )))
            }

            Op::TaskClose { numbers } => {
                let mut unique = Vec::new();
                for n in numbers {
                    if !unique.contains(&n) {
                        unique.push(n);
                    }
                }
                if unique.is_empty() {
                    return Ok(Reply::err(
                        "say which task number to close; `omatether task list` shows them",
                    ));
                }
                let self_number = task_number(key);
                let self_busy = self.threads.get(key).is_some_and(|t| t.turn_running)
                    || self.wakeups.contains_key(key);
                let mut now = Vec::new();
                let mut close_self = false;
                for &n in &unique {
                    if n == 1 {
                        return Ok(Reply::err(
                            "cannot close task 1 (main); use /new to reset it instead",
                        ));
                    }
                    if n == self_number && self_busy {
                        close_self = true;
                    } else {
                        now.push(n);
                    }
                }

                let mut parts = Vec::new();
                if !now.is_empty() {
                    match self.close_tasks(&platform, &now).await {
                        Ok((closed, returned_to_main)) => {
                            let mut line = format!("Closed {}.", closed.join(", "));
                            if returned_to_main {
                                line.push_str(" The chat is back on [1] main.");
                            }
                            parts.push(line);
                        }
                        Err(reason) => return Ok(Reply::err(reason)),
                    }
                }
                if close_self {
                    self.deferred
                        .entry(key.clone())
                        .or_default()
                        .push(Op::TaskClose {
                            numbers: vec![self_number],
                        });
                    parts.push(format!(
                        "Queued closing [{self_number}] {} for when this turn ends.",
                        self.task_title(key)
                    ));
                }
                Ok(Reply::ok(parts.join(" ")))
            }

            Op::Cd { path } => {
                let path = path.trim();
                if path.is_empty() {
                    return Ok(Reply::err("say which directory to change to"));
                }
                let current_cwd = PathBuf::from(&self.state(key)?.cwd);
                let mut expanded = expand_home(path);
                if expanded.is_relative() {
                    expanded = current_cwd.join(expanded);
                }
                expanded = std::path::absolute(&expanded).unwrap_or(expanded);
                if !expanded.is_dir() {
                    return Ok(Reply::err(format!(
                        "not a directory: {}",
                        expanded.display()
                    )));
                }
                let same = expanded == current_cwd
                    || expanded
                        .canonicalize()
                        .ok()
                        .zip(current_cwd.canonicalize().ok())
                        .is_some_and(|(a, b)| a == b);
                if same {
                    return Ok(Reply::err(format!(
                        "already working in {}",
                        current_cwd.display()
                    )));
                }
                let target = expanded.to_string_lossy().to_string();
                let what = format!("changing directory to {target}");
                let op = Op::Cd { path: target };
                if self.threads.get(key).is_some_and(|t| t.turn_running)
                    || self.wakeups.contains_key(key)
                {
                    self.deferred.entry(key.clone()).or_default().push(op);
                    return Ok(Reply::ok(format!(
                        "Queued: {what} when this turn ends (new session). Finish your \
                         reply now; this session ends after it. /stop calls it off."
                    )));
                }
                self.control_switch(key, op).await?;
                Ok(Reply::ok(format!("Done: {what}.")))
            }

            // Looked up off this task: see `start_control_resume`. Here only
            // if something calls `on_control` around it.
            Op::ResumeList { .. } | Op::Resume { .. } | Op::TakeOver { .. } => Ok(Reply::err(
                "resume is answered when its lookup is back, not here",
            )),

            Op::AgentList => {
                let current = self.state(key)?.agent;
                let lines: Vec<String> = agent::available_agents()
                    .into_iter()
                    .map(|name| {
                        let mut line = format!(
                            "{name} — {}",
                            if agent::gates(name) {
                                "can ask before running tools"
                            } else {
                                "runs its tools without asking"
                            }
                        );
                        if name == current {
                            line.push_str(" · this task's agent");
                        }
                        line
                    })
                    .collect();
                Ok(Reply::ok(lines.join("\n")))
            }

            Op::Send { text, file } => {
                let text = text.trim();
                let Some(file) = file else {
                    if text.is_empty() {
                        return Ok(Reply::err("nothing to send"));
                    }
                    self.say(key, text)?;
                    return Ok(Reply::ok("Sent."));
                };
                if !self
                    .channel(key)
                    .is_some_and(|channel| channel.can_send_files())
                {
                    return Ok(Reply::err("this chat cannot carry a file"));
                }
                // Refused here, not in the chat: the agent asked, so the
                // agent hears why and can say it in its own words.
                let path = match sendfile::resolve(&file, &self.send_roots(key)) {
                    Ok(path) => path,
                    Err(why) => return Ok(Reply::err(format!("won't send {file}: {why}"))),
                };
                tracing::info!(thread = %key, "sending {} on request", path.display());
                self.queue(
                    key,
                    OutJob::SendFile {
                        path: path.clone(),
                        caption: text.to_string(),
                    },
                );
                Ok(Reply::ok(format!("Sending {}.", path.display())))
            }

            Op::ScheduleAdd {
                after,
                at,
                cron,
                max_runs,
                misfire_secs,
                prompt,
            } => {
                let text = self.schedule_add(
                    key,
                    after.as_deref(),
                    at.as_deref(),
                    cron.as_deref(),
                    max_runs,
                    misfire_secs,
                    &prompt,
                    schedule::unix_now(),
                    &schedule::Zone::system(),
                )?;
                Ok(Reply::ok(text))
            }

            Op::ScheduleList => {
                let text = self.format_schedule_list(&platform, schedule::unix_now())?;
                Ok(Reply::ok(text))
            }

            Op::ScheduleCancel { ids, all } => {
                let text = self.schedule_cancel(&platform, &ids, all)?;
                Ok(Reply::ok(text))
            }

            Op::Agent { ref name }
            | Op::Handoff {
                agent: ref name, ..
            } => {
                let name = agent::canonical_name(name).unwrap_or(name).to_string();
                if let Some(reason) = agent::unavailable_reason(&name) {
                    return Ok(Reply::err(reason));
                }
                let current = self.state(key)?.agent;
                if name == current {
                    return Ok(Reply::err(format!("{current} already has this task")));
                }
                let what = match &op {
                    Op::Handoff { .. } => format!("handing this task to {name}"),
                    _ => format!("switching this task to {name}"),
                };
                // The agent asking is in the middle of a turn, almost always:
                // it ran this command. Switching now would kill it before it
                // has finished its reply, so the switch waits for the end.
                if self.threads.get(key).is_some_and(|t| t.turn_running)
                    || self.wakeups.contains_key(key)
                {
                    self.deferred.entry(key.clone()).or_default().push(op);
                    return Ok(Reply::ok(format!(
                        "Queued: {what} when this turn ends. Finish your reply now; \
                         it is the last thing you say in this task. /stop calls it off."
                    )));
                }
                self.control_switch(key, op).await?;
                Ok(Reply::ok(format!("Done: {what}.")))
            }

            Op::ModelReport => {
                let state = self.state(key)?;
                let (mut active_model, mut active_effort, mut offered) = match self.threads.get(key)
                {
                    Some(thread) => (
                        thread.session.current_model().or(state.model.clone()),
                        thread.session.current_effort().or(state.effort.clone()),
                        thread.session.models(),
                    ),
                    None => (state.model.clone(), state.effort.clone(), Vec::new()),
                };
                if offered.is_empty() {
                    let cwd = PathBuf::from(&state.cwd);
                    let probed = match &self.model_probe {
                        ModelProbe::Live => agent::probe_models(
                            &state.agent,
                            &cwd,
                            state.requested_model.as_deref(),
                            state.requested_effort.as_deref(),
                        )
                        .await
                        .ok(),
                        #[cfg(test)]
                        ModelProbe::Disabled => None,
                        #[cfg(test)]
                        ModelProbe::Stub(probe) => {
                            probe(&state.agent, &cwd, state.requested_model.as_deref()).ok()
                        }
                    };
                    if let Some(catalog) = probed {
                        if active_model.is_none() {
                            active_model = catalog.current;
                        }
                        if active_effort.is_none() {
                            active_effort = catalog.current_effort;
                        }
                        offered = catalog.models;
                    }
                }
                let mut note = format_model_header(
                    &state.agent,
                    active_model.as_deref(),
                    state.requested_model.as_deref(),
                    active_effort
                        .as_deref()
                        .or(state.requested_effort.as_deref()),
                );
                if !offered.is_empty() {
                    note.push_str(&format!("\nAvailable: {}", offered.join(", ")));
                }
                Ok(Reply::ok(note))
            }

            Op::Model { name } => {
                let state = self.state(key)?;
                let want = match name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    None => ModelRequest::Reset,
                    Some(s)
                        if s.eq_ignore_ascii_case("default") || s.eq_ignore_ascii_case("reset") =>
                    {
                        ModelRequest::Reset
                    }
                    Some(s) if s.split_whitespace().count() > 1 => {
                        return Ok(Reply::err(format!("no model is called '{s}'")));
                    }
                    Some(s) => ModelRequest::Set(s.to_string()),
                };
                let normalized = match &want {
                    ModelRequest::Reset => None,
                    ModelRequest::Set(s) => Some(s.clone()),
                    ModelRequest::Report => unreachable!(),
                };
                if self.threads.get(key).is_some_and(|t| t.turn_running)
                    || self.wakeups.contains_key(key)
                {
                    let what = match &normalized {
                        Some(m) => format!("switching {} model to {m}", state.agent),
                        None => format!("resetting {} model to default", state.agent),
                    };
                    self.deferred
                        .entry(key.clone())
                        .or_default()
                        .push(Op::Model { name: normalized });
                    return Ok(Reply::ok(format!(
                        "Queued: {what} when this turn ends. Your session stays open and \
                         uses it from the next turn. /stop calls it off."
                    )));
                }
                match self.apply_model_change(key, want).await? {
                    Ok(note) => {
                        self.say(key, &note)?;
                        Ok(Reply::ok(note))
                    }
                    Err(err) => Ok(Reply::err(err)),
                }
            }

            Op::EffortReport => {
                let state = self.state(key)?;
                let (mut active_model, mut active_effort, mut offered) = match self.threads.get(key)
                {
                    Some(thread) => (
                        thread.session.current_model().or(state.model.clone()),
                        thread.session.current_effort().or(state.effort.clone()),
                        thread.session.efforts(),
                    ),
                    None => (state.model.clone(), state.effort.clone(), Vec::new()),
                };
                if offered.is_empty() && !self.threads.contains_key(key) {
                    let cwd = PathBuf::from(&state.cwd);
                    let probed = match &self.model_probe {
                        ModelProbe::Live => agent::probe_models(
                            &state.agent,
                            &cwd,
                            state.requested_model.as_deref(),
                            state.requested_effort.as_deref(),
                        )
                        .await
                        .ok(),
                        #[cfg(test)]
                        ModelProbe::Disabled => None,
                        #[cfg(test)]
                        ModelProbe::Stub(probe) => {
                            probe(&state.agent, &cwd, state.requested_model.as_deref()).ok()
                        }
                    };
                    if let Some(catalog) = probed {
                        if active_model.is_none() {
                            active_model = catalog.current;
                        }
                        if active_effort.is_none() {
                            active_effort = catalog.current_effort;
                        }
                        offered = catalog.efforts;
                    }
                }
                let mut note = format_effort_header(
                    &state.agent,
                    active_model.as_deref().or(state.requested_model.as_deref()),
                    active_effort.as_deref(),
                    state.requested_effort.as_deref(),
                );
                if !offered.is_empty() {
                    note.push_str(&format!("\nAvailable: {}", offered.join(", ")));
                }
                Ok(Reply::ok(note))
            }

            Op::Effort { level } => {
                let state = self.state(key)?;
                let want = match level.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    None => EffortRequest::Reset,
                    Some(s)
                        if s.eq_ignore_ascii_case("default")
                            || s.eq_ignore_ascii_case("reset")
                            || s.eq_ignore_ascii_case("auto") =>
                    {
                        EffortRequest::Reset
                    }
                    Some(s) if s.split_whitespace().count() > 1 => {
                        return Ok(Reply::err(format!("no effort level is called '{s}'")));
                    }
                    Some(s) => EffortRequest::Set(s.to_string()),
                };
                let normalized = match &want {
                    EffortRequest::Reset => None,
                    EffortRequest::Set(s) => {
                        // Validate upfront against any known catalog so typos
                        // fail immediately even when queued mid-turn.
                        if let Some(thread) = self.threads.get(key) {
                            let offered = thread.session.efforts();
                            if !offered.is_empty() {
                                match offered.iter().find(|e| e.eq_ignore_ascii_case(s)) {
                                    Some(matched) => Some(matched.clone()),
                                    None => {
                                        return Ok(Reply::err(format!(
                                            "{} does not accept effort '{s}' — available: {}",
                                            state.agent,
                                            offered.join(", ")
                                        )));
                                    }
                                }
                            } else {
                                Some(s.clone())
                            }
                        } else if matches!(
                            agent::backend_for(&state.agent),
                            Some(agent::Backend::Pi)
                        ) {
                            match crate::pi::validate_thinking_level(s) {
                                Ok(canonical) => Some(canonical),
                                Err(e) => return Ok(Reply::err(e.to_string())),
                            }
                        } else {
                            Some(s.clone())
                        }
                    }
                    EffortRequest::Report => unreachable!(),
                };
                if self.threads.get(key).is_some_and(|t| t.turn_running)
                    || self.wakeups.contains_key(key)
                {
                    let what = match &normalized {
                        Some(lvl) => format!("setting {} effort to {lvl}", state.agent),
                        None => format!("resetting {} effort to default", state.agent),
                    };
                    self.deferred
                        .entry(key.clone())
                        .or_default()
                        .push(Op::Effort { level: normalized });
                    return Ok(Reply::ok(format!(
                        "Queued: {what} when this turn ends. Your session stays open and \
                         uses it from the next turn. /stop calls it off."
                    )));
                }
                let final_want = match normalized {
                    Some(lvl) => EffortRequest::Set(lvl),
                    None => EffortRequest::Reset,
                };
                match self.apply_effort_change(key, final_want).await? {
                    Ok(note) => {
                        self.say(key, &note)?;
                        Ok(Reply::ok(note))
                    }
                    Err(err) => Ok(Reply::err(err)),
                }
            }
        }
    }

    /// What an agent queued for the end of its turn.
    async fn run_deferred(&mut self, key: &ThreadKey) -> Result<()> {
        for op in self.deferred.remove(key).unwrap_or_default() {
            self.control_switch(key, op).await?;
        }
        Ok(())
    }

    async fn control_switch(&mut self, key: &ThreadKey, op: control::Op) -> Result<()> {
        match op {
            control::Op::Agent { name } => self.on_agent(key, &name).await,
            control::Op::Handoff { agent, words } => self.on_handoff(key, &agent, &words).await,
            control::Op::Cd { path } => self.on_cd(key, &path).await,
            control::Op::TakeOver {
                agent,
                id,
                cwd,
                title,
            } => {
                let target = agent::canonical_name(&agent)
                    .filter(|_| Path::new(&cwd).is_dir())
                    .map(|agent| takeover::Found {
                        agent,
                        id,
                        cwd: PathBuf::from(&cwd),
                        title,
                        // Warned when it was queued; not again.
                        modified: std::time::UNIX_EPOCH,
                    });
                match target {
                    Some(target) => self.take_over(key, &target).await,
                    None => self.say(
                        key,
                        "The session that was to be taken over has gone (its folder \
                         is not there any more); staying where we are.",
                    ),
                }
            }
            control::Op::ResumeList { .. } | control::Op::Resume { .. } => Ok(()),
            control::Op::Model { name } => {
                let want = match name {
                    Some(n) => ModelRequest::Set(n),
                    None => ModelRequest::Reset,
                };
                self.on_model(key, want).await
            }
            control::Op::Effort { level } => {
                let want = match level {
                    Some(l) => EffortRequest::Set(l),
                    None => EffortRequest::Reset,
                };
                self.on_effort(key, want).await
            }
            control::Op::TaskClose { numbers } => {
                let platform = key.platform();
                if let Ok((closed, returned_to_main)) = self.close_tasks(&platform, &numbers).await
                {
                    let mut msg = format!("Closed {}.", closed.join(", "));
                    if returned_to_main {
                        msg.push_str(" Back on [1] main.");
                    }
                    self.say(&platform, &msg)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    // ---- sessions ------------------------------------------------------

    async fn ensure_thread(&mut self, key: &ThreadKey) -> Result<()> {
        if self.threads.contains_key(key) {
            return Ok(());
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

/// The prompt one message becomes: what they typed, then where their files are.
///
/// A path rather than the bytes, because every agent here is a CLI with
/// filesystem tools and a path is the one thing all of them understand — claude
/// opens an image with `Read`, and codex, pi and the rest read files. It is
/// also why nothing about this is per-agent.
///
/// Files that failed to arrive are named too, with the reason. The person
/// attached them; an answer that never mentions them reads as a reply to a
/// different message, which is the exact shape of the bug this replaced.
///
/// `None` means there is nothing to send at all — no words, and nothing that
/// made it to disk.
fn compose(text: &str, files: &[Attachment]) -> Option<String> {
    if files.is_empty() {
        return (!text.trim().is_empty()).then(|| text.to_string());
    }
    if text.trim().is_empty() && files.iter().all(|f| f.saved.is_err()) {
        return None;
    }

    let mut prompt = text.trim().to_string();
    for file in files {
        if !prompt.is_empty() {
            prompt.push('\n');
        }
        prompt.push_str(&match &file.saved {
            Ok(path) => format!(
                "[attachment: {} — {} ({}, {})]",
                file.name,
                path.display(),
                file.mime,
                inbox::human(file.size)
            ),
            Err(why) => format!("[attachment {} could not be received: {why}]", file.name),
        });
    }
    Some(prompt)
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
         that path to see it, and say so if you cannot read that kind of file.",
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Run a finished turn through the core the way an agent's events would.
    async fn finish_turn(core: &mut Core, key: &ThreadKey, events: Vec<AgentEvent>) {
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );
        for event in events {
            core.on_agent_event(key, event).await.unwrap();
        }
        core.on_agent_event(
            key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        settle().await;
    }

    fn bash(command: &str) -> AgentEvent {
        AgentEvent::ToolCall {
            id: command.into(),
            name: "Bash".into(),
            input: serde_json::json!({ "command": command }),
        }
    }

    const IDLE: &str = "<idle>";

    /// What an MCP caller waits on: one idle, after the answer, not before it
    /// and not again on every later event.
    #[tokio::test]
    async fn a_finished_turn_goes_idle_once_and_after_its_answer() {
        let dir = std::env::temp_dir().join(format!("sb-idle-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );
        core.announce_idle(&key);
        core.on_agent_event(
            &key,
            AgentEvent::TextDelta {
                text: "Done.".into(),
            },
        )
        .await
        .unwrap();
        core.announce_idle(&key);
        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        core.announce_idle(&key);
        core.on_agent_event(
            &key,
            AgentEvent::RateLimit {
                five_hour: Some(0.1),
                seven_day: None,
            },
        )
        .await
        .unwrap();
        core.announce_idle(&key);
        settle().await;

        assert_eq!(
            *channel.sent.lock().unwrap(),
            vec!["Done.".to_string(), IDLE.to_string()]
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A command answered on the spot never makes the thread busy, and the
    /// caller still has to be released — including after an earlier idle.
    #[tokio::test]
    async fn a_command_on_an_idle_thread_still_goes_idle() {
        let dir = std::env::temp_dir().join(format!("sb-idle-cmd-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        for _ in 0..2 {
            core.handle_inbound(Inbound {
                message_id: None,
                replying_to: None,
                thread: key.clone(),
                user_id: "t".into(),
                kind: InboundKind::Text {
                    text: "/help".into(),
                    files: Vec::new(),
                },
            })
            .await;
        }
        settle().await;

        let sent = channel.sent.lock().unwrap().clone();
        assert_eq!(sent.iter().filter(|s| *s == IDLE).count(), 2, "{sent:?}");
        assert_eq!(sent.last().unwrap(), IDLE);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_phone_that_cannot_edit_gets_the_answer_and_not_the_working() {
        // The screenshots this came from: a 2,504-character answer lost its
        // first four characters to a cut, arrived glued to the narration
        // around nine tool calls nobody could see, and ended in an ssh
        // pointer. What should arrive is the answer, whole, however many
        // messages that takes — and nothing else.
        let dir = std::env::temp_dir().join(format!("sb-answer-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        let answer: Vec<String> = (0..30)
            .map(|i| format!("Finding {i}: {}", "the node registered fine. ".repeat(6)))
            .collect();
        finish_turn(
            &mut core,
            &key,
            vec![
                AgentEvent::TextDelta {
                    text: "Restarting, then waiting rather than polling:".into(),
                },
                bash("systemctl --user restart comfyui"),
                AgentEvent::TextDelta {
                    text: "Server's up. Checking the nodes:".into(),
                },
                bash("curl localhost:8188/object_info"),
                bash("grep SAM2 log"),
                AgentEvent::TextDelta {
                    text: answer.join("\n\n"),
                },
            ],
        )
        .await;

        let sent = channel.messages();
        assert!(sent.len() > 1, "a long answer is more messages: {sent:?}");
        let all = sent.join("\n");
        for finding in &answer {
            assert!(all.contains(finding.trim_end()), "lost: {finding}");
        }
        for message in &sent {
            assert!(message.chars().count() <= WHOLE_PAGE_BUDGET);
        }
        assert!(!all.contains('▸'), "no tool calls: {all}");
        assert!(!all.contains("polling"), "no narration: {all}");
        assert!(!all.contains("ssh "), "no pointer: {all}");
        assert!(!all.contains("omitted"), "nothing cut: {all}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_finished_turn_on_an_editing_channel_settles_to_its_answer() {
        // The screenshot this came from: an answer read from a phone with
        // `▸ 2 tools · Bash curl -s --max-time 25 "https://…` wrapped across
        // four lines through the middle of it. While the turn runs those lines
        // are the only sign of what it is doing — the typing indicator stops
        // the moment any text reaches the chat — so they stay until it ends,
        // and the last edit takes them out.
        let dir = std::env::temp_dir().join(format!("sb-settle-{}", std::process::id()));
        let channel = CountingChannel::editing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        for event in [
            AgentEvent::TextDelta {
                text: "Checking the log:".into(),
            },
            bash("journalctl --user -u omatether"),
        ] {
            core.threads.get_mut(&key).unwrap().renderer.apply(&event);
            core.flush(&key);
        }
        settle().await;
        let running = channel.messages();
        assert!(
            running[0].contains('▸'),
            "progress while it runs: {running:?}"
        );

        core.on_agent_event(
            &key,
            AgentEvent::TextDelta {
                text: "\n\nThe service is up.".into(),
            },
        )
        .await
        .unwrap();
        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        settle().await;

        // The same message, edited: the answer alone, in the one place the
        // reader scrolls back to. `/log` still has the working.
        assert_eq!(channel.messages(), vec!["The service is up.".to_string()]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_turn_that_ended_on_a_tool_call_keeps_what_it_showed() {
        // Stopped, or failed before it could reply. There is no answer to
        // settle to, and an empty message would lose the only record of what
        // ran.
        let dir = std::env::temp_dir().join(format!("sb-settle-cut-{}", std::process::id()));
        let channel = CountingChannel::editing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        finish_turn(
            &mut core,
            &key,
            vec![
                AgentEvent::TextDelta {
                    text: "Checking the log:".into(),
                },
                bash("journalctl --user -u omatether"),
            ],
        )
        .await;

        let messages = channel.messages();
        assert!(messages[0].contains('▸'), "{messages:?}");
        assert!(messages[0].contains("Checking the log"), "{messages:?}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn log_shows_the_last_turn_with_every_tool_call() {
        let dir = std::env::temp_dir().join(format!("sb-log-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.on_log(&key).unwrap();
        settle().await;
        assert_eq!(channel.messages(), vec!["No finished turn to show yet."]);
        channel.messages.lock().unwrap().clear();

        finish_turn(
            &mut core,
            &key,
            vec![
                AgentEvent::TextDelta {
                    text: "checking:".into(),
                },
                bash("ls"),
                bash("pwd"),
                AgentEvent::TextDelta {
                    text: "all good".into(),
                },
            ],
        )
        .await;
        assert_eq!(channel.messages(), vec!["all good"]);
        channel.messages.lock().unwrap().clear();

        core.on_log(&key).unwrap();
        settle().await;
        let log = channel.messages().join("\n");
        assert!(log.contains("checking:"), "{log}");
        assert!(log.contains("▸ Bash  `ls`"), "{log}");
        assert!(log.contains("▸ Bash  `pwd`"), "{log}");
        assert!(log.contains("all good"), "{log}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_brief_says_only_the_last_message_arrives_where_that_is_true() {
        // On a channel that edits, the narration streams in as it is written
        // and is not lost, so telling the agent otherwise would be a lie that
        // changes how it writes.
        assert!(brief(Audience::Person, false, false).contains("final message"));
        assert!(!brief(Audience::Person, true, false).contains("final message"));
        assert!(brief(Audience::Person, true, false).contains("phone"));
    }

    #[test]
    fn the_brief_only_offers_the_file_marker_to_a_channel_that_can_carry_a_file() {
        // Telling the agent to ask for a file the chat cannot receive is how it
        // spends a turn making a chart that then goes nowhere.
        assert!(!brief(Audience::Person, true, false).contains("send-file"));
        assert!(brief(Audience::Person, false, true).contains("send-file"));
        // Including the directories it will be accepted from, because a refusal
        // the agent could have avoided is a wasted turn too.
        assert!(brief(Audience::Person, true, true).contains("temp directory"));
    }

    #[tokio::test]
    async fn a_file_the_agent_asks_for_is_sent_and_its_marker_is_not() {
        let dir = std::env::temp_dir().join(format!("omatether-send-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // What goes out is the canonical path, and on macOS the temp
        // directory is not one: /var is a link to /private/var.
        let dir = dir.canonicalize().unwrap();
        let file = dir.join("chart.png");
        std::fs::write(&file, "a png").unwrap();

        let channel = CountingChannel::editing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        finish_turn(
            &mut core,
            &key,
            vec![AgentEvent::TextDelta {
                text: format!(
                    "Here is the chart.\n\n[send-file: {}]\n\nQueue is clear.",
                    file.display()
                ),
            }],
        )
        .await;

        assert_eq!(
            channel.files(),
            vec![(file.display().to_string(), String::new())]
        );
        let all = channel.messages().join("\n");
        assert!(!all.contains("send-file"), "the instruction leaked: {all}");
        assert!(all.contains("Here is the chart"), "{all}");
        assert!(all.contains("Queue is clear"), "{all}");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_file_that_is_not_there_is_refused_out_loud() {
        let dir = std::env::temp_dir().join(format!("omatether-missing-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        let channel = CountingChannel::editing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        finish_turn(
            &mut core,
            &key,
            vec![AgentEvent::TextDelta {
                text: "Made it.\n[send-file: /tmp/omatether-definitely-not-here.png]".into(),
            }],
        )
        .await;

        assert!(channel.files().is_empty(), "{:?}", channel.files());
        let all = channel.messages().join("\n");
        assert!(all.contains("won't send"), "{all}");
        assert!(!all.contains("send-file"), "{all}");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_file_asked_for_on_a_channel_that_cannot_carry_one_is_said_so() {
        // Silence here would look like the file was sent. The agent made it; the
        // person has to be told it stayed on the machine.
        let dir = std::env::temp_dir().join(format!("omatether-nowrite-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("chart.png");
        std::fs::write(&file, "a png").unwrap();

        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        finish_turn(
            &mut core,
            &key,
            vec![AgentEvent::TextDelta {
                text: format!("Here is the chart.\n[send-file: {}]", file.display()),
            }],
        )
        .await;

        assert!(channel.files().is_empty(), "{:?}", channel.files());
        let all = channel.messages().join("\n");
        assert!(all.contains("cannot carry a file"), "{all}");
        assert!(!all.contains("send-file"), "{all}");

        std::fs::remove_dir_all(&dir).ok();
    }

    /// A `Core` with a scratch spill directory, for the tests that write one.
    fn core_with_spill_dir(dir: &std::path::Path) -> Core {
        Core::new(
            Store::in_memory().unwrap(),
            Vec::new(),
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.to_path_buf(),
            dir.join("state"),
        )
    }

    fn test_key() -> ThreadKey {
        ThreadKey {
            channel: "telegram",
            chat_id: "5".into(),
            topic_id: None,
            task_id: None,
        }
    }

    #[test]
    fn a_short_tool_input_is_shown_whole() {
        let dir = std::env::temp_dir().join(format!("sb-q1-{}", std::process::id()));
        let core = core_with_spill_dir(&dir);

        let question = core.permission_question(
            &test_key(),
            "Bash",
            &serde_json::json!({ "command": "rm -rf ./build" }),
        );

        assert!(question.starts_with("Run Bash?"));
        assert!(question.contains("rm -rf ./build"), "the command itself");
        assert!(
            !question.contains("ssh "),
            "no pointer needed for a short one"
        );
        assert!(!dir.exists(), "nothing spilled for an input that fits");
    }

    #[test]
    fn a_huge_tool_input_is_summarized_and_spilled_never_clipped() {
        let dir = std::env::temp_dir().join(format!("sb-q2-{}", std::process::id()));
        let core = core_with_spill_dir(&dir);

        // The case that motivated this: an Edit carrying a whole file, which
        // every channel would clip — leaving the change being approved below
        // the cut.
        let input = serde_json::json!({
            "file_path": "/home/wy/src/omatether/src/core.rs",
            "old_string": "x".repeat(9000),
            "new_string": "y".repeat(9000),
        });
        let question = core.permission_question(&test_key(), "Edit", &input);

        // Short enough that no channel will clip it.
        assert!(
            question.chars().count() < 3000,
            "must fit the smallest channel, got {}",
            question.chars().count()
        );
        // And it still says what is being touched, and where to read the rest.
        assert!(question.contains("core.rs"), "the file being edited");
        assert!(question.contains("ssh "), "how to read all of it");

        // The whole input really is on disk, not just the part that fit.
        let written: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().collect();
        assert_eq!(written.len(), 1);
        let spilled = std::fs::read_to_string(written[0].path()).unwrap();
        assert!(spilled.contains(&"x".repeat(9000)));
        assert!(spilled.contains(&"y".repeat(9000)));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn spilled_files_are_not_readable_by_anyone_else() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = std::env::temp_dir().join(format!("sb-q3-{}", std::process::id()));
        let core = core_with_spill_dir(&dir);

        // Agent output and tool inputs carry file contents and whatever secrets
        // those contain; the process umask should not be what decides who can
        // read them.
        let path = core.spill(&test_key(), "sk-secret-token").unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "group and other must have no access");

        // And the directory, because the file *names* are the thread keys —
        // a listable directory is the phone numbers that talk to this bridge.
        let dir_mode = std::fs::metadata(&dir).unwrap().permissions().mode();
        assert_eq!(
            dir_mode & 0o077,
            0,
            "the spill directory must not be listable"
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    /// The live spill directories were all made 0755 by the previous
    /// `create_dir_all`, so tightening only on creation would fix nothing on
    /// any machine that has already run.
    #[cfg(unix)]
    #[test]
    fn an_already_loose_spill_directory_is_tightened() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = std::env::temp_dir().join(format!("sb-q3b-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        let core = core_with_spill_dir(&dir);
        core.spill(&test_key(), "sk-secret-token").unwrap();

        let mode = std::fs::metadata(&dir).unwrap().permissions().mode();
        assert_eq!(
            mode & 0o077,
            0,
            "an existing directory must be chmodded too"
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn two_spills_in_the_same_second_do_not_overwrite_each_other() {
        let dir = std::env::temp_dir().join(format!("sb-q4-{}", std::process::id()));
        let core = core_with_spill_dir(&dir);
        let key = test_key();

        // A permission question and a flush of the same turn can land together.
        let first = core.spill(&key, "the first").unwrap();
        let second = core.spill(&key, "the second").unwrap();

        assert_ne!(first, second);
        assert_eq!(std::fs::read_to_string(&first).unwrap(), "the first");
        assert_eq!(std::fs::read_to_string(&second).unwrap(), "the second");

        std::fs::remove_dir_all(&dir).ok();
    }

    /// Counts what reached the chat, so a test can tell one message from ten.
    struct CountingChannel {
        /// Every send and edit, in order.
        sent: std::sync::Mutex<Vec<String>>,
        /// Each message as it reads now, by position: what scrolling back
        /// through the chat would show.
        messages: std::sync::Mutex<Vec<String>>,
        /// Every `typing` call, in order, as `on`.
        typing: std::sync::Mutex<Vec<bool>>,
        /// Every file handed over, as (path, caption).
        files: std::sync::Mutex<Vec<(String, String)>>,
        /// Choices handed to [`Channel::offer`], one list per message.
        choices: std::sync::Mutex<Vec<Vec<(String, String)>>>,
        can_edit: bool,
        can_send_files: bool,
        offers_choices: bool,
        routes_replies: bool,
    }

    impl CountingChannel {
        /// Telegram's shape: a turn grows one message.
        fn editing() -> Arc<Self> {
            Arc::new(Self {
                sent: std::sync::Mutex::new(Vec::new()),
                messages: std::sync::Mutex::new(Vec::new()),
                typing: std::sync::Mutex::new(Vec::new()),
                files: std::sync::Mutex::new(Vec::new()),
                choices: std::sync::Mutex::new(Vec::new()),
                can_edit: true,
                can_send_files: true,
                offers_choices: false,
                routes_replies: false,
            })
        }

        /// Telegram's shape, including the buttons under a list.
        fn choosing() -> Arc<Self> {
            Arc::new(Self {
                sent: std::sync::Mutex::new(Vec::new()),
                messages: std::sync::Mutex::new(Vec::new()),
                typing: std::sync::Mutex::new(Vec::new()),
                files: std::sync::Mutex::new(Vec::new()),
                choices: std::sync::Mutex::new(Vec::new()),
                can_edit: true,
                can_send_files: true,
                offers_choices: true,
                routes_replies: false,
            })
        }

        /// iMessage's shape: nothing arrives until the turn is done.
        fn write_only() -> Arc<Self> {
            Arc::new(Self {
                sent: std::sync::Mutex::new(Vec::new()),
                messages: std::sync::Mutex::new(Vec::new()),
                typing: std::sync::Mutex::new(Vec::new()),
                files: std::sync::Mutex::new(Vec::new()),
                choices: std::sync::Mutex::new(Vec::new()),
                can_edit: false,
                can_send_files: false,
                offers_choices: false,
                routes_replies: false,
            })
        }

        /// iMessage's shape, with a reply finding its way to the task that
        /// sent the message it answers.
        fn replying() -> Arc<Self> {
            Arc::new(Self {
                sent: std::sync::Mutex::new(Vec::new()),
                messages: std::sync::Mutex::new(Vec::new()),
                typing: std::sync::Mutex::new(Vec::new()),
                files: std::sync::Mutex::new(Vec::new()),
                choices: std::sync::Mutex::new(Vec::new()),
                can_edit: false,
                can_send_files: false,
                offers_choices: false,
                routes_replies: true,
            })
        }

        fn choices(&self) -> Vec<Vec<(String, String)>> {
            self.choices.lock().unwrap().clone()
        }

        fn typing(&self) -> Vec<bool> {
            self.typing.lock().unwrap().clone()
        }

        fn messages(&self) -> Vec<String> {
            self.messages.lock().unwrap().clone()
        }

        fn files(&self) -> Vec<(String, String)> {
            self.files.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl Channel for CountingChannel {
        fn name(&self) -> &'static str {
            "fake"
        }
        fn can_edit(&self) -> bool {
            self.can_edit
        }
        fn offers_choices(&self) -> bool {
            self.offers_choices
        }
        fn routes_replies(&self) -> bool {
            self.routes_replies
        }
        async fn offer(
            &self,
            thread: &ThreadKey,
            text: &str,
            choices: &[(String, String)],
        ) -> Result<String> {
            self.choices.lock().unwrap().push(choices.to_vec());
            self.send(thread, text).await
        }
        async fn typing(&self, _t: &ThreadKey, on: bool) -> Result<()> {
            self.typing.lock().unwrap().push(on);
            Ok(())
        }
        async fn send(&self, _t: &ThreadKey, text: &str) -> Result<String> {
            self.sent.lock().unwrap().push(text.to_string());
            let mut messages = self.messages.lock().unwrap();
            messages.push(text.to_string());
            Ok((messages.len() - 1).to_string())
        }
        async fn edit(&self, _t: &ThreadKey, id: &String, text: &str) -> Result<()> {
            self.sent.lock().unwrap().push(text.to_string());
            let index: usize = id.parse()?;
            self.messages.lock().unwrap()[index] = text.to_string();
            Ok(())
        }
        fn can_send_files(&self) -> bool {
            self.can_send_files
        }
        async fn send_file(
            &self,
            _t: &ThreadKey,
            path: &std::path::Path,
            caption: &str,
        ) -> Result<String> {
            let mut files = self.files.lock().unwrap();
            files.push((path.display().to_string(), caption.to_string()));
            Ok(format!("f{}", files.len()))
        }
        async fn ask_permission(&self, t: &ThreadKey, text: &str, _q: &str) -> Result<String> {
            self.send(t, text).await
        }
        /// Into `sent`, so a test can see where it fell among the messages.
        async fn idle(&self, _t: &ThreadKey) {
            self.sent.lock().unwrap().push(IDLE.to_string());
        }
    }

    /// An agent that runs no process. Enough for the core to have a session.
    struct StubAgent {
        busy: bool,
        /// What `set_model` resolves the name to, when it resolves one.
        resolves: Option<String>,
        /// Set to refuse the way a real CLI refuses a name it does not know.
        refuses: Option<String>,
        /// What it offers, and what it was last told, for asserting on both.
        offers: Vec<String>,
        told: Arc<std::sync::Mutex<Option<Option<String>>>>,
        /// Effort simulation for `/effort` tests.
        current_effort: Option<String>,
        effort_offers: Vec<String>,
        effort_refuses: Option<String>,
        told_effort: Arc<std::sync::Mutex<Option<Option<String>>>>,
        /// Every prompt it was given, which is the only place the composed
        /// text of a turn can be read back.
        prompts: Arc<std::sync::Mutex<Vec<String>>>,
        /// Refuse `prompt` the way a session with a turn in flight does.
        refuse_prompt: bool,
        /// Simulate an in-flight tool call during an unsolicited wakeup.
        active_tools: Arc<std::sync::atomic::AtomicBool>,
    }

    impl StubAgent {
        fn idle() -> Self {
            Self {
                busy: false,
                resolves: None,
                refuses: None,
                offers: Vec::new(),
                told: Arc::new(std::sync::Mutex::new(None)),
                current_effort: None,
                effort_offers: Vec::new(),
                effort_refuses: None,
                told_effort: Arc::new(std::sync::Mutex::new(None)),
                prompts: Arc::new(std::sync::Mutex::new(Vec::new())),
                refuse_prompt: false,
                active_tools: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }

        /// A turn in flight that will not take another prompt.
        fn busy_turn() -> Self {
            Self {
                busy: true,
                refuse_prompt: true,
                ..Self::idle()
            }
        }

        /// A turn in flight, which is the state the working indicator is about.
        fn busy() -> Self {
            Self {
                busy: true,
                ..Self::idle()
            }
        }

        /// Answers `/model` the way Claude Code does: with the id the alias it
        /// was given actually resolves to.
        fn resolving(to: &str) -> Self {
            Self {
                resolves: Some(to.to_string()),
                ..Self::idle()
            }
        }

        /// Refuses it, the way the CLI refuses a name it does not know.
        fn refusing(why: &str) -> Self {
            Self {
                refuses: Some(why.to_string()),
                ..Self::idle()
            }
        }

        fn offering(models: &[&str]) -> Self {
            Self {
                offers: models.iter().map(|m| m.to_string()).collect(),
                ..Self::idle()
            }
        }
    }

    #[async_trait::async_trait]
    impl Agent for StubAgent {
        fn name(&self) -> &'static str {
            "stub"
        }
        fn gates_tools(&self) -> bool {
            true
        }
        fn is_busy(&self) -> bool {
            self.busy
        }
        fn has_active_tools(&self) -> bool {
            self.active_tools.load(std::sync::atomic::Ordering::SeqCst)
        }
        async fn prompt(&mut self, text: &str) -> Result<()> {
            if self.refuse_prompt {
                anyhow::bail!("a turn is already running — cancel it first");
            }
            self.prompts.lock().unwrap().push(text.to_string());
            Ok(())
        }
        async fn set_model(&mut self, model: Option<&str>) -> Result<Option<String>> {
            *self.told.lock().unwrap() = Some(model.map(String::from));
            match &self.refuses {
                Some(why) => anyhow::bail!("{why}"),
                None => Ok(self.resolves.clone()),
            }
        }
        fn models(&self) -> Vec<String> {
            self.offers.clone()
        }
        async fn set_effort(&mut self, effort: Option<&str>) -> Result<Option<String>> {
            *self.told_effort.lock().unwrap() = Some(effort.map(String::from));
            if let Some(why) = &self.effort_refuses {
                anyhow::bail!("{why}");
            }
            self.current_effort = effort.map(String::from);
            Ok(self.current_effort.clone())
        }
        fn current_effort(&self) -> Option<String> {
            self.current_effort.clone()
        }
        fn efforts(&self) -> Vec<String> {
            self.effort_offers.clone()
        }
        async fn cancel(&mut self) -> Result<()> {
            self.busy = false;
            self.refuse_prompt = false;
            Ok(())
        }
        async fn shutdown(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn an_unchanged_turn_is_not_re_sent_on_every_tick() {
        // A channel that cannot edit gets the turn's answer, cut into pages,
        // not the turn itself. If what the renderer remembers is those pages
        // rather than the text it composed, every tick compares unequal, and
        // the thread gets the whole turn again every 1.5 seconds — on
        // someone's phone. The same trap the ssh pointer set when it was the
        // thing sent; that version was verified to fail when reintroduced.
        let dir = std::env::temp_dir().join(format!("sb-tick-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };

        let mut core = Core::new(
            Store::in_memory().unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );

        let mut renderer = TurnRenderer::new();
        renderer.apply(&AgentEvent::Text {
            text: "x".repeat(WHOLE_PAGE_BUDGET + 500),
        });
        renderer.apply(&AgentEvent::TurnEnd {
            ok: true,
            detail: None,
        });
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::idle()),
                renderer,
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );

        // The flush the turn earns, then four ticks that changed nothing.
        for _ in 0..5 {
            core.flush(&key);
        }

        // Let the outbox drain.
        for _ in 0..100 {
            if !channel.sent.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert_eq!(
            channel.sent.lock().unwrap().len(),
            2,
            "an unchanged turn must cost exactly its own pages"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn auto_mode_approves_without_asking_and_the_gate_comes_back() {
        // The default a chat thread starts in, and the one it can go back to.
        // Both halves matter: auto mode that cannot be turned off is a product
        // with no gate at all, which is not what the flag was for.
        let dir = std::env::temp_dir().join(format!("sb-auto-{}", std::process::id()));
        let channel = CountingChannel::editing();
        let key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };

        let mut core = Core::new(
            Store::in_memory().unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::idle()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );

        let input = serde_json::json!({ "command": "rm -rf ./build" });
        core.on_permission(&key, "r1".into(), "Bash".into(), input.clone())
            .await
            .unwrap();

        assert!(
            core.threads[&key].pending.is_none(),
            "auto mode leaves nothing waiting on a human"
        );

        // Now with the gate back on, the same call has to be asked about.
        core.threads.get_mut(&key).unwrap().auto = false;
        core.on_permission(&key, "r2".into(), "Bash".into(), input)
            .await
            .unwrap();

        assert_eq!(
            core.threads[&key].pending.as_ref().map(|p| p.tool.as_str()),
            Some("Bash"),
        );

        // Let the outbox drain, then look at what the chat actually saw.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let sent = channel.sent.lock().unwrap().clone();
        let questions = sent.iter().filter(|m| m.starts_with("Run Bash?")).count();
        assert_eq!(questions, 1, "exactly one of the two calls was asked about");

        std::fs::remove_dir_all(&dir).ok();
    }

    /// Poll until the outbox has drained what the core queued.
    async fn settle() {
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    }

    fn core_with(channel: Arc<CountingChannel>, dir: &std::path::Path) -> Core {
        let mut core = Core::new(
            Store::in_memory().unwrap(),
            vec![channel],
            std::env::temp_dir(),
            "claude".into(),
            dir.to_path_buf(),
            dir.join("state"),
        );
        core.model_probe = ModelProbe::Disabled;
        core
    }

    fn fake_key() -> ThreadKey {
        ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        }
    }

    #[tokio::test]
    async fn the_working_indicator_stops_once_the_turn_itself_is_on_screen() {
        // On a channel that can edit, the gap the indicator exists to cover is
        // only the one before the first flush: after that the turn's own
        // message is growing, and a second signal costs rate limit to repeat
        // what the first is already saying.
        let dir = std::env::temp_dir().join(format!("sb-typ1-{}", std::process::id()));
        let channel = CountingChannel::editing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        core.refresh_typing(&key);
        settle().await;
        assert_eq!(channel.typing(), vec![true], "nothing shown yet, so say so");

        // The agent says something and it reaches the chat.
        core.threads
            .get_mut(&key)
            .unwrap()
            .renderer
            .apply(&AgentEvent::Text {
                text: "working on it".into(),
            });
        core.flush(&key);
        core.refresh_typing_all();
        settle().await;

        assert_eq!(
            channel.typing(),
            vec![true, false],
            "the growing message took over"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_long_turn_on_an_editing_channel_pages_instead_of_spilling() {
        // What a working turn looked like from a phone: its progress replaced
        // by an ssh line the moment it passed 2,500 characters, a new file
        // written on every tick after that, and the answer behind the pointer.
        let dir = std::env::temp_dir().join(format!("sb-pages-{}", std::process::id()));
        let channel = CountingChannel::editing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        let paragraphs: Vec<String> = (0..40)
            .map(|i| format!("Finding {i}: {}", "detail ".repeat(30).trim_end()))
            .collect();
        for paragraph in &paragraphs {
            let thread = core.threads.get_mut(&key).unwrap();
            thread.renderer.apply(&AgentEvent::TextDelta {
                text: format!("{paragraph}\n\n"),
            });
            core.flush(&key);
        }
        let thread = core.threads.get_mut(&key).unwrap();
        thread.renderer.apply(&AgentEvent::TurnEnd {
            ok: true,
            detail: None,
        });
        core.flush(&key);
        settle().await;

        let messages = channel.messages();
        assert!(messages.len() >= 3, "{} messages", messages.len());
        for message in &messages {
            assert!(message.chars().count() <= PAGE_BUDGET, "{message:?}");
            assert!(!message.contains("ssh "), "no pointer: {message:?}");
        }
        for paragraph in &paragraphs {
            assert_eq!(
                messages
                    .iter()
                    .filter(|m| m.contains(paragraph.as_str()))
                    .count(),
                1,
                "{paragraph:?} arrives whole, once"
            );
        }
        assert!(!dir.exists(), "nothing spilled");

        // And ticks with nothing new cost nothing, pages or not.
        let before = channel.sent.lock().unwrap().len();
        core.flush(&key);
        core.flush(&key);
        settle().await;
        assert_eq!(channel.sent.lock().unwrap().len(), before);
    }

    #[tokio::test]
    async fn a_completed_editing_turn_is_not_flushed_again_on_the_next_tick() {
        let dir = std::env::temp_dir().join(format!("sb-flush-after-end-{}", std::process::id()));
        let channel = CountingChannel::editing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        let thread = core.threads.get_mut(&key).unwrap();
        thread.renderer.apply(&AgentEvent::Text {
            text: "the complete answer".into(),
        });
        thread.renderer.apply(&AgentEvent::TurnEnd {
            ok: true,
            detail: None,
        });
        core.flush(&key);
        let thread = core.threads.get_mut(&key).unwrap();
        thread.renderer.reset();
        thread.turn_running = false;

        // The next debounce tick must not edit the answer back to `working…`.
        core.flush_all();
        settle().await;

        assert_eq!(
            channel.sent.lock().unwrap().clone(),
            vec!["the complete answer"]
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_completed_non_editing_turn_still_flushes_its_complete_answer() {
        let dir = std::env::temp_dir().join(format!("sb-flush-imessage-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        let thread = core.threads.get_mut(&key).unwrap();
        thread.renderer.apply(&AgentEvent::Text {
            text: "the complete iMessage answer".into(),
        });
        thread.renderer.apply(&AgentEvent::TurnEnd {
            ok: true,
            detail: None,
        });
        core.flush(&key);
        let thread = core.threads.get_mut(&key).unwrap();
        thread.renderer.reset();
        thread.turn_running = false;
        core.flush_all();
        settle().await;

        assert_eq!(
            channel.sent.lock().unwrap().clone(),
            vec!["the complete iMessage answer"]
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_channel_that_cannot_edit_keeps_the_indicator_for_the_whole_turn() {
        // iMessage: nothing arrives until the turn is finished, so the
        // indicator is the only sign of life there is, and it has to be
        // refreshed rather than sent once — Telegram's expires in about five
        // seconds, and a turn takes longer than that.
        let dir = std::env::temp_dir().join(format!("sb-typ2-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        core.refresh_typing(&key);
        // Mid-turn text changes nothing here: it is held back until the end.
        core.threads
            .get_mut(&key)
            .unwrap()
            .renderer
            .apply(&AgentEvent::Text {
                text: "working on it".into(),
            });
        core.flush(&key);
        core.refresh_typing_all();
        settle().await;
        assert_eq!(channel.typing(), vec![true], "still the only sign of life");

        // Ticks inside the refresh interval do not re-send it either.
        core.refresh_typing_all();
        core.refresh_typing_all();
        settle().await;
        assert_eq!(channel.typing(), vec![true]);

        // Once it is stale, it is renewed.
        *core.typing.get_mut(&key).unwrap() =
            std::time::Instant::now() - TYPING_INTERVAL - Duration::from_millis(1);
        core.refresh_typing_all();
        settle().await;
        assert_eq!(channel.typing(), vec![true, true], "renewed before expiry");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn the_indicator_comes_down_with_the_turn_and_while_a_question_waits() {
        // Both are the same mistake: dots that say the agent is working when
        // it is finished, or when what it is waiting for is a person. On
        // iMessage the indicator does not expire on its own, so nothing else
        // takes it down.
        let dir = std::env::temp_dir().join(format!("sb-typ3-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: false,
                turn_running: true,
                limited: false,
            },
        );

        core.refresh_typing(&key);
        settle().await;
        assert_eq!(channel.typing(), vec![true]);

        // A gated tool call: the turn is now blocked on someone reading it.
        core.on_permission(
            &key,
            "r1".into(),
            "Bash".into(),
            serde_json::json!({ "command": "ls" }),
        )
        .await
        .unwrap();
        settle().await;
        assert_eq!(
            channel.typing(),
            vec![true, false],
            "a question is waiting on a person, not on the agent"
        );

        // Answering it puts the agent back to work.
        core.decide(&key, Decision::allow(), None).await.unwrap();
        settle().await;
        assert_eq!(channel.typing(), vec![true, false, true]);

        // And the end of the turn takes it down for good, even though this
        // agent has not got round to clearing its busy flag.
        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        settle().await;
        assert_eq!(channel.typing(), vec![true, false, true, false]);

        // Nothing left to turn off, so no second one.
        core.refresh_typing_all();
        settle().await;
        assert_eq!(channel.typing().len(), 4);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_session_dropped_mid_turn_does_not_leave_the_dots_up() {
        // `/new` and `/cd` end a session while a turn is running. The thread
        // is gone, so anything that looks for the indicator through `threads`
        // will never find this one to turn it off — which on iMessage means a
        // chat left showing three dots indefinitely.
        let dir = std::env::temp_dir().join(format!("sb-typ4-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );
        core.refresh_typing(&key);
        settle().await;
        assert_eq!(channel.typing(), vec![true]);

        core.on_new(&key).await.unwrap();
        core.refresh_typing_all();
        settle().await;

        assert_eq!(channel.typing(), vec![true, false]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn an_ungatable_agent_says_so_whichever_way_the_switch_is_set() {
        // "gate on" would be a promise nothing is keeping: codex, pi and the
        // crush approve their own tools no matter what /auto says.
        assert!(approvals("claude", false).contains("ask"));
        assert!(!approvals("claude", true).contains("cannot"));
        for agent in ["codex", "pi", "crush"] {
            assert!(
                approvals(agent, false).contains("cannot be gated"),
                "{agent}"
            );
            assert!(
                approvals(agent, true).contains("cannot be gated"),
                "{agent}"
            );
        }
    }

    #[test]
    fn only_writing_and_executing_tools_are_gated() {
        assert!(GATED_TOOLS.contains(&"Bash"));
        assert!(GATED_TOOLS.contains(&"Edit"));
        assert!(!GATED_TOOLS.contains(&"Read"));
        assert!(!GATED_TOOLS.contains(&"Grep"));
    }

    #[tokio::test]
    async fn a_fresh_session_goes_back_to_the_work_directory() {
        // The point of /new is "begin something else", so it starts where a
        // terminal agent would rather than in whatever directory the last task
        // left behind.
        let dir = std::env::temp_dir().join(format!("sb-new1-{}", std::process::id()));
        let work = dir.join("Work");
        std::fs::create_dir_all(&work).unwrap();

        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.fresh_cwd = Some(work.clone());

        let mut state = core.state(&key).unwrap();
        state.cwd = "/somewhere/else".into();
        state.session_id = Some("old-session".into());
        state.model = Some("claude-opus-5".into());
        core.store.put(&state).unwrap();

        core.on_new(&key).await.unwrap();
        settle().await;

        let after = core.state(&key).unwrap();
        assert_eq!(after.cwd, work.to_string_lossy());
        assert_eq!(after.session_id, None, "the old conversation is let go");

        let sent = channel.sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("claude"), "which agent: {}", sent[0]);
        assert!(
            sent[0].contains("claude-opus-5"),
            "which model: {}",
            sent[0]
        );
        assert!(sent[0].contains(&*work.to_string_lossy()), "where");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_missing_work_directory_leaves_the_thread_where_it_was() {
        // Sending a session to a directory that is not there would fail at the
        // spawn, several messages later, where the reason is much less clear.
        let dir = std::env::temp_dir().join(format!("sb-new2-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.fresh_cwd = Some(dir.join("no-such-Work"));

        let mut state = core.state(&key).unwrap();
        state.cwd = "/somewhere/else".into();
        core.store.put(&state).unwrap();

        core.on_new(&key).await.unwrap();
        settle().await;

        assert_eq!(core.state(&key).unwrap().cwd, "/somewhere/else");

        // And with no session ever run, the model is admitted as unknown
        // rather than guessed at.
        let sent = channel.sent.lock().unwrap().clone();
        assert!(sent[0].contains("first turn"), "{}", sent[0]);
    }

    #[tokio::test]
    async fn an_agent_that_cannot_run_here_does_not_cost_the_thread_its_agent() {
        let dir = std::env::temp_dir().join(format!("sb-agent-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        let before = core.state(&key).unwrap().agent;

        core.on_agent(&key, "emacs").await.unwrap();
        settle().await;

        assert_eq!(core.state(&key).unwrap().agent, before);
        let sent = channel.sent.lock().unwrap().clone();
        assert!(sent[0].starts_with("Unknown agent 'emacs'"), "{}", sent[0]);
        assert!(
            sent[0].contains("claude"),
            "say what would work: {}",
            sent[0]
        );
    }

    #[tokio::test]
    async fn the_model_is_remembered_from_the_session_that_reported_it() {
        // It is wanted when no agent process exists to ask — /new answers
        // before anything has spawned — so it has to survive the session.
        let dir = std::env::temp_dir().join(format!("sb-model-{}", std::process::id()));
        let key = fake_key();
        let mut core = core_with(CountingChannel::write_only(), &dir);

        core.on_agent_event(
            &key,
            AgentEvent::Ready {
                session_id: "s1".into(),
                model: Some("claude-opus-5".into()),
                cwd: None,
                tools: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            core.state(&key).unwrap().model.as_deref(),
            Some("claude-opus-5")
        );

        // An adapter that reports no model is saying it does not know, not
        // that the model went away.
        core.on_agent_event(
            &key,
            AgentEvent::Ready {
                session_id: "s2".into(),
                model: None,
                cwd: None,
                tools: Vec::new(),
            },
        )
        .await
        .unwrap();
        let after = core.state(&key).unwrap();
        assert_eq!(after.session_id.as_deref(), Some("s2"));
        assert_eq!(after.model.as_deref(), Some("claude-opus-5"));

        // But it belongs to the agent that said it. Switching agents must not
        // report claude's model under codex's name.
        core.on_agent(&key, "codex").await.unwrap();
        assert_eq!(core.state(&key).unwrap().model, None);
    }

    #[tokio::test]
    async fn a_live_session_is_told_and_answers_with_what_will_run() {
        // The alias is what was typed; the resolved id is what runs. /status
        // should say the second, and the next spawn should ask for the first.
        let dir = std::env::temp_dir().join(format!("sb-model1-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        let agent = StubAgent::resolving("claude-opus-5");
        let told = agent.told.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(agent),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );

        core.on_model(&key, ModelRequest::Set("opus".into()))
            .await
            .unwrap();
        settle().await;

        assert_eq!(
            told.lock().unwrap().clone(),
            Some(Some("opus".to_string())),
            "the session is told, not just the database"
        );

        let after = core.state(&key).unwrap();
        assert_eq!(after.model.as_deref(), Some("claude-opus-5"), "what runs");
        assert_eq!(
            after.requested_model.as_deref(),
            Some("opus"),
            "what to ask"
        );

        let sent = channel.sent.lock().unwrap().clone();
        assert!(sent[0].contains("claude-opus-5"), "{}", sent[0]);
        assert!(
            !sent[0].contains("Nothing is running"),
            "it was checked: {}",
            sent[0]
        );
    }

    #[tokio::test]
    async fn a_refused_model_changes_nothing() {
        // The one place a bad name can be caught before a turn is spent on it,
        // so the agent's own reason has to survive to the phone — and nothing
        // may be remembered, or the next spawn would ask for it again.
        let dir = std::env::temp_dir().join(format!("sb-model2-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::refusing(
                    "Model \"opus-9\" is not a recognized model id",
                )),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );

        core.on_model(&key, ModelRequest::Set("opus-9".into()))
            .await
            .unwrap();
        settle().await;

        let after = core.state(&key).unwrap();
        assert_eq!(after.requested_model, None, "nothing is remembered");
        assert_eq!(after.model, None);

        let sent = channel.sent.lock().unwrap().clone();
        assert!(
            sent[0].contains("not a recognized model id"),
            "the agent's own reason: {}",
            sent[0]
        );
    }

    #[tokio::test]
    async fn without_a_session_the_name_is_remembered_but_said_to_be_unchecked() {
        // Nothing is running to reject a typo, and a model the agent does not
        // know fails at the next turn instead — where the reason is much
        // harder to connect to the message that caused it.
        let dir = std::env::temp_dir().join(format!("sb-model3-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.on_model(&key, ModelRequest::Set("haiku".into()))
            .await
            .unwrap();
        settle().await;

        let after = core.state(&key).unwrap();
        assert_eq!(after.requested_model.as_deref(), Some("haiku"));
        assert_eq!(
            after.model.as_deref(),
            Some("haiku"),
            "the best answer there is until something reports one"
        );

        let sent = channel.sent.lock().unwrap().clone();
        assert!(sent[0].contains("Nothing is running"), "{}", sent[0]);
    }

    #[tokio::test]
    async fn resetting_hands_the_choice_back_to_the_agent() {
        // Not the same as setting the model the agent happens to default to:
        // this thread has to keep asking for nothing, so that a later default
        // is picked up rather than frozen out.
        let dir = std::env::temp_dir().join(format!("sb-model4-{}", std::process::id()));
        let key = fake_key();
        let mut core = core_with(CountingChannel::write_only(), &dir);

        let agent = StubAgent::resolving("claude-sonnet-5");
        let told = agent.told.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(agent),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );

        core.on_model(&key, ModelRequest::Set("opus".into()))
            .await
            .unwrap();
        core.on_model(&key, ModelRequest::Reset).await.unwrap();
        settle().await;

        assert_eq!(
            told.lock().unwrap().clone(),
            Some(None),
            "the agent is told to choose for itself"
        );
        let after = core.state(&key).unwrap();
        assert_eq!(after.requested_model, None, "and nothing is asked for");
        assert_eq!(
            after.model.as_deref(),
            Some("claude-sonnet-5"),
            "what the default resolved to is still worth reporting"
        );
    }

    #[tokio::test]
    async fn asking_for_nothing_reports_what_is_running_and_what_is_on_offer() {
        let dir = std::env::temp_dir().join(format!("sb-model6-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::offering(&["default", "opus", "haiku"])),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );

        let mut state = core.state(&key).unwrap();
        state.model = Some("claude-opus-5".into());
        state.requested_model = Some("opus".into());
        core.store.put(&state).unwrap();

        core.on_model(&key, ModelRequest::Report).await.unwrap();
        settle().await;

        let sent = channel.sent.lock().unwrap().clone();
        assert!(sent[0].contains("claude-opus-5"), "{}", sent[0]);
        assert!(sent[0].contains("Asked for: opus"), "{}", sent[0]);
        // The list is the agent's, not a copy kept here.
        assert!(sent[0].contains("default, opus, haiku"), "{}", sent[0]);
    }

    #[tokio::test]
    async fn a_listless_agent_is_asked_and_a_listless_answer_said() {
        // No session, so nothing has volunteered a list; the answer is the
        // one the CLI gives when asked, or the reason it does not. Claude
        // has no such command, and its reason says how to get one rather
        // than leaving the question hanging.
        let dir = std::env::temp_dir().join(format!("sb-model9-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.on_model(&key, ModelRequest::Report).await.unwrap();
        settle().await;

        let sent = channel.sent.lock().unwrap().clone();
        let last = sent.last().unwrap();
        assert!(last.contains("live session"), "how to get the list: {last}");
        assert!(!last.contains("It offers"), "nothing was offered: {last}");
    }

    #[tokio::test]
    async fn first_model_check_reports_probed_current_model_and_catalog() {
        let dir = std::env::temp_dir().join(format!("sb-model-probe-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.model_probe = ModelProbe::Stub(Arc::new(|agent, _cwd, _req| {
            assert_eq!(agent, "pi");
            Ok(agent::ModelCatalog {
                current: Some("llama-swap/strata-qwen4-35b-a3b".into()),
                models: vec![
                    "llama-swap/gemma-4-26b".into(),
                    "llama-swap/strata-qwen4-35b-a3b".into(),
                ],
                ..Default::default()
            })
        }));

        let mut state = core.state(&key).unwrap();
        state.agent = "pi".into();
        state.model = None;
        core.store.put(&state).unwrap();

        core.on_model(&key, ModelRequest::Report).await.unwrap();
        settle().await;

        let sent = channel.sent.lock().unwrap().clone();
        let last = sent.last().unwrap();
        assert!(
            last.contains("pi is running llama-swap/strata-qwen4-35b-a3b."),
            "current model reported on first /model: {last}"
        );
        assert!(
            last.contains("It offers: llama-swap/gemma-4-26b, llama-swap/strata-qwen4-35b-a3b"),
            "offered list reported on first /model: {last}"
        );
        assert!(!last.contains("first turn"), "should not defer: {last}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn new_session_reports_probed_model_agent_and_directory() {
        let dir = std::env::temp_dir().join(format!("sb-new-probe-{}", std::process::id()));
        let work = dir.join("Work");
        std::fs::create_dir_all(&work).unwrap();

        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.fresh_cwd = Some(work.clone());
        core.model_probe = ModelProbe::Stub(Arc::new(|agent, _cwd, _req| {
            assert_eq!(agent, "opencode");
            Ok(agent::ModelCatalog {
                current: Some("llama-swap/strata-qwen4-35b-a3b".into()),
                models: vec!["llama-swap/strata-qwen4-35b-a3b".into()],
                ..Default::default()
            })
        }));

        let mut state = core.state(&key).unwrap();
        state.agent = "opencode".into();
        state.model = None;
        core.store.put(&state).unwrap();

        core.on_new(&key).await.unwrap();
        settle().await;

        let after = core.state(&key).unwrap();
        assert_eq!(
            after.model.as_deref(),
            Some("llama-swap/strata-qwen4-35b-a3b"),
            "probed model persisted for /status"
        );
        let sent = channel.sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("opencode"), "agent: {}", sent[0]);
        assert!(
            sent[0].contains(&*work.to_string_lossy()),
            "dir: {}",
            sent[0]
        );
        assert!(
            sent[0].contains("llama-swap/strata-qwen4-35b-a3b"),
            "model: {}",
            sent[0]
        );
        assert!(!sent[0].contains("first turn"), "{}", sent[0]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn agent_switch_reports_probed_model_and_status_sees_it() {
        let dir = std::env::temp_dir().join(format!("sb-agent-probe-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.model_probe = ModelProbe::Stub(Arc::new(|agent, _cwd, _req| {
            assert_eq!(agent, "codex");
            Ok(agent::ModelCatalog {
                current: Some("gpt-5.4".into()),
                models: vec!["gpt-5.4".into()],
                ..Default::default()
            })
        }));

        let mut state = core.state(&key).unwrap();
        state.model = Some("claude-opus-5".into());
        core.store.put(&state).unwrap();

        core.on_agent(&key, "codex").await.unwrap();
        settle().await;

        assert_eq!(core.state(&key).unwrap().model.as_deref(), Some("gpt-5.4"));
        let sent = channel.sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("Now using codex"), "{}", sent[0]);
        assert!(sent[0].contains("model gpt-5.4"), "{}", sent[0]);
        assert!(!sent[0].contains("first turn"), "{}", sent[0]);

        core.on_status(&key).await.unwrap();
        settle().await;

        let sent = channel.sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 2);
        assert!(sent[1].contains("agent    codex"), "{}", sent[1]);
        assert!(sent[1].contains("model    gpt-5.4"), "{}", sent[1]);
        assert!(!sent[1].contains("first turn"), "{}", sent[1]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn status_probes_model_when_unset() {
        let dir = std::env::temp_dir().join(format!("sb-status-probe-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        core.model_probe = ModelProbe::Stub(Arc::new(|agent, _cwd, _req| {
            assert_eq!(agent, "pi");
            Ok(agent::ModelCatalog {
                current: Some("llama-swap/strata-qwen4-35b-a3b".into()),
                models: vec!["llama-swap/strata-qwen4-35b-a3b".into()],
                ..Default::default()
            })
        }));

        let mut state = core.state(&key).unwrap();
        state.agent = "pi".into();
        state.model = None;
        state.requested_model = None;
        core.store.put(&state).unwrap();

        core.on_status(&key).await.unwrap();
        settle().await;

        assert_eq!(
            core.state(&key).unwrap().model.as_deref(),
            Some("llama-swap/strata-qwen4-35b-a3b")
        );
        let sent = channel.sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(
            sent[0].contains("model    llama-swap/strata-qwen4-35b-a3b"),
            "{}",
            sent[0]
        );
        assert!(!sent[0].contains("first turn"), "{}", sent[0]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_sentence_is_not_a_model_name() {
        let dir = std::env::temp_dir().join(format!("sb-model7-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.on_model(&key, ModelRequest::Set("use opus please".into()))
            .await
            .unwrap();
        settle().await;

        assert_eq!(core.state(&key).unwrap().requested_model, None);
        assert!(channel.sent.lock().unwrap()[0].contains("Usage:"));
    }

    #[tokio::test]
    async fn switching_agents_forgets_the_model_that_was_asked_for() {
        // A model name is one agent's vocabulary: `opus` means nothing to
        // codex, and carrying it across would spawn a process with a flag its
        // agent rejects.
        let dir = std::env::temp_dir().join(format!("sb-model8-{}", std::process::id()));
        let key = fake_key();
        let mut core = core_with(CountingChannel::write_only(), &dir);

        core.on_model(&key, ModelRequest::Set("opus".into()))
            .await
            .unwrap();
        assert_eq!(
            core.state(&key).unwrap().requested_model.as_deref(),
            Some("opus")
        );

        core.on_agent(&key, "codex").await.unwrap();
        assert_eq!(core.state(&key).unwrap().requested_model, None);
    }

    /// The case the feature exists for: claude dies on its usage limit
    /// mid-task, codex is handed the work with what happened, and when the
    /// limit resets claude is resumed in its own conversation and told only
    /// what codex did meanwhile.
    #[tokio::test]
    async fn a_handoff_carries_the_work_and_switching_back_resumes() {
        let dir = std::env::temp_dir().join(format!("om-handoff-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let key = fake_key();
        let channel = CountingChannel::write_only();
        let mut core = core_with(channel.clone(), &dir);

        let mut state = core.state(&key).unwrap();
        state.session_id = Some("claude-1".into());
        state.requested_model = Some("opus".into());
        core.store.put(&state).unwrap();

        // Claude's turn: a request, some work, and the limit.
        stub_session(&mut core, &key);
        core.on_prompt(&key, "fix the login timeout").await.unwrap();
        for event in [
            AgentEvent::TextDelta {
                text: "Found it in auth.rs.".into(),
            },
            bash("cargo test auth"),
            AgentEvent::TurnEnd {
                ok: false,
                detail: Some("Claude AI usage limit reached|1796050000".into()),
            },
        ] {
            core.on_agent_event(&key, event).await.unwrap();
        }
        settle().await;
        let said = channel.messages().join("\n");
        assert!(said.contains("/handoff codex"), "{said}");

        // Over to codex: fresh, since it never had this thread.
        let switch = core.switch_agent(&key, "codex").await.unwrap().unwrap();
        assert_eq!(switch.from, "claude");
        assert!(!switch.resumed);
        let state = core.state(&key).unwrap();
        assert_eq!(state.agent, "codex");
        assert_eq!(state.session_id, None);
        assert_eq!(state.requested_model, None, "opus is claude's word");

        let prompts = stub_session(&mut core, &key);
        core.hand_over(&key, "codex", switch, "").await.unwrap();
        let prompt = prompts.lock().unwrap()[0].clone();
        assert!(prompt.starts_with("[handoff]"), "{prompt}");
        assert!(prompt.contains("git status"), "{prompt}");
        let file = handoff_file(&prompt);
        let handed = std::fs::read_to_string(&file).unwrap();
        assert!(handed.contains("> fix the login timeout"), "{handed}");
        assert!(handed.contains("Found it in auth.rs."), "{handed}");
        assert!(handed.contains("cargo test auth"), "{handed}");
        assert!(handed.contains("usage limit reached"), "{handed}");

        // Codex gets a session and does some work.
        core.on_agent_event(
            &key,
            AgentEvent::Ready {
                session_id: "codex-1".into(),
                model: None,
                cwd: None,
                tools: vec![],
            },
        )
        .await
        .unwrap();
        for event in [
            AgentEvent::TextDelta {
                text: "Raised the timeout to 30s.".into(),
            },
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        ] {
            core.on_agent_event(&key, event).await.unwrap();
        }

        // Back to claude: its own conversation and model, and only what is new.
        let switch = core.switch_agent(&key, "claude").await.unwrap().unwrap();
        assert!(switch.resumed);
        let state = core.state(&key).unwrap();
        assert_eq!(state.session_id.as_deref(), Some("claude-1"));
        assert_eq!(state.requested_model.as_deref(), Some("opus"));

        let prompts = stub_session(&mut core, &key);
        core.hand_over(&key, "claude", switch, "now commit it")
            .await
            .unwrap();
        let prompt = prompts.lock().unwrap()[0].clone();
        assert!(
            prompt.contains("You worked on this thread earlier"),
            "{prompt}"
        );
        assert!(prompt.ends_with("now commit it"), "{prompt}");
        let handed = std::fs::read_to_string(handoff_file(&prompt)).unwrap();
        assert!(handed.contains("Raised the timeout to 30s."), "{handed}");
        assert!(
            !handed.contains("fix the login timeout"),
            "claude already saw its own turn: {handed}"
        );

        // And codex's conversation is parked for next time.
        let parked = core.store.parked(&key.to_string(), "codex").unwrap();
        assert_eq!(parked.unwrap().session_id.as_deref(), Some("codex-1"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn new_forgets_every_agents_conversation_and_the_history() {
        let dir = std::env::temp_dir().join(format!("om-handoff-new-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let key = fake_key();
        let mut core = core_with(CountingChannel::write_only(), &dir);

        let mut state = core.state(&key).unwrap();
        state.session_id = Some("claude-1".into());
        core.store.put(&state).unwrap();
        stub_session(&mut core, &key);
        core.on_prompt(&key, "old task").await.unwrap();
        core.switch_agent(&key, "codex").await.unwrap().unwrap();

        core.on_new(&key).await.unwrap();
        assert_eq!(core.store.parked(&key.to_string(), "claude").unwrap(), None);
        assert_eq!(core.journal.len(&key), 0);

        let switch = core.switch_agent(&key, "claude").await.unwrap().unwrap();
        assert!(!switch.resumed, "/new began something else");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_handoff_to_the_agent_in_charge_changes_nothing() {
        let dir = std::env::temp_dir().join(format!("om-handoff-same-{}", std::process::id()));
        let key = fake_key();
        let channel = CountingChannel::write_only();
        let mut core = core_with(channel.clone(), &dir);
        let prompts = stub_session(&mut core, &key);

        core.on_handoff(&key, "claude", "").await.unwrap();
        settle().await;
        assert!(core.threads.contains_key(&key), "session kept");
        assert!(prompts.lock().unwrap().is_empty());
        assert!(channel.messages().join("\n").contains("already has"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_limit_is_recognised_in_each_agents_words() {
        for text in [
            "Claude AI usage limit reached|1796050000",
            "You've hit your usage limit. Upgrade to Pro",
            "429 Too Many Requests",
            "rate_limit_error: This request would exceed the rate limit",
            "You exceeded your current quota",
        ] {
            assert!(looks_like_a_limit(text), "{text}");
        }
        assert!(!looks_like_a_limit("401 API key is invalid"));
    }

    /// The handoff file named in a handoff prompt.
    fn handoff_file(prompt: &str) -> PathBuf {
        let end = prompt.find(".md").unwrap() + 3;
        let before = &prompt[..end];
        let start = before.rfind(char::is_whitespace).map_or(0, |i| i + 1);
        PathBuf::from(&before[start..])
    }

    fn saved(name: &str, mime: &str, size: u64, path: &str) -> Attachment {
        Attachment {
            name: name.into(),
            mime: mime.into(),
            size,
            saved: Ok(PathBuf::from(path)),
        }
    }

    fn lost(name: &str, why: &str) -> Attachment {
        Attachment {
            name: name.into(),
            mime: "image/jpeg".into(),
            size: 0,
            saved: Err(why.into()),
        }
    }

    /// A message as a channel hands it over.
    fn said(key: &ThreadKey, text: &str, files: Vec<Attachment>) -> Inbound {
        Inbound {
            message_id: None,
            replying_to: None,
            thread: key.clone(),
            user_id: "42".into(),
            kind: InboundKind::Text {
                text: text.to_string(),
                files,
            },
        }
    }

    /// Give the thread a session that records what it is asked, so the text a
    /// turn actually started with can be read back.
    fn stub_session(core: &mut Core, key: &ThreadKey) -> Arc<std::sync::Mutex<Vec<String>>> {
        let agent = StubAgent::idle();
        let prompts = agent.prompts.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(agent),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );
        prompts
    }

    #[tokio::test]
    async fn one_send_split_into_two_messages_is_one_turn() {
        // What iMessage actually did with a photo and a caption: two messages,
        // the attachment 35 microseconds ahead of the words. The image took the
        // turn, the words came back "Busy — a turn is already running", and the
        // agent answered a picture with no question attached.
        let dir = std::env::temp_dir().join(format!("sb-coalesce-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        let prompts = stub_session(&mut core, &key);

        core.on_inbound(said(
            &key,
            "",
            vec![saved(
                "IMG_1705.heic",
                "image/heic",
                1_800_000,
                "/in/IMG_1705.heic",
            )],
        ))
        .await
        .unwrap();
        core.on_inbound(said(&key, "what is on this board?", vec![]))
            .await
            .unwrap();

        assert!(
            prompts.lock().unwrap().is_empty(),
            "nothing starts while the message is still arriving"
        );

        core.release(&key).await.unwrap();
        settle().await;

        let started = prompts.lock().unwrap().clone();
        assert_eq!(started.len(), 1, "one turn, not two: {started:?}");
        assert!(started[0].contains("what is on this board?"));
        assert!(started[0].contains("/in/IMG_1705.heic"));
        assert!(
            !channel.messages().iter().any(|m| m.contains("Busy")),
            "nobody is told they are busy with their own message: {:?}",
            channel.messages()
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(start_paused = true)]
    async fn the_window_closes_on_its_own_and_not_before() {
        // The path the service actually runs: nothing calls `release`, the
        // deadline does. On a paused clock, so the test costs no wall time.
        let dir = std::env::temp_dir().join(format!("sb-window-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel, &dir);
        let prompts = stub_session(&mut core, &key);

        core.on_inbound(said(&key, "what changed today?", vec![]))
            .await
            .unwrap();

        core.release_due().await.unwrap();
        assert!(
            prompts.lock().unwrap().is_empty(),
            "a message still inside its window has not become a turn"
        );
        assert!(core.next_release() <= tokio::time::Instant::now() + COALESCE);

        tokio::time::sleep(COALESCE + Duration::from_millis(50)).await;
        core.release_due().await.unwrap();

        assert_eq!(prompts.lock().unwrap().len(), 1, "and then it does");
        assert!(core.held.is_empty(), "released once, not on every pass");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_run_of_messages_cannot_hold_a_thread_open_forever() {
        let dir = std::env::temp_dir().join(format!("sb-cap-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel, &dir);

        core.hold(&key, "one".into(), Vec::new(), None);
        let first = core.held[&key].due;
        let limit = core.held[&key].limit;

        core.hold(&key, "two".into(), Vec::new(), None);
        let second = core.held[&key].due;

        assert!(second >= first, "each message moves the deadline out");
        assert!(second <= limit, "but never past the cap");
        assert_eq!(limit, core.held[&key].limit, "which is fixed when it opens");
        assert_eq!(core.held[&key].parts, vec!["one", "two"]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn stop_calls_off_a_message_that_has_not_started_yet() {
        // `/stop` is one of the three that answer the live moment, so it does
        // not wait behind the window — and what it stops has to include the
        // message the person can see they just sent.
        let dir = std::env::temp_dir().join(format!("sb-stop-held-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.on_inbound(said(&key, "rm the build dir", vec![]))
            .await
            .unwrap();
        core.on_inbound(said(&key, "/stop", vec![])).await.unwrap();
        settle().await;

        assert!(
            !core.held.contains_key(&key),
            "called off, not merely delayed"
        );
        assert!(
            channel.messages().iter().any(|m| m.contains("Dropped")),
            "and said so: {:?}",
            channel.messages()
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_command_runs_after_what_was_sent_before_it() {
        // Chronological order, which is the only one that is not surprising:
        // the prompt was sent first, so it goes first.
        let dir = std::env::temp_dir().join(format!("sb-order-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        let prompts = stub_session(&mut core, &key);

        core.on_inbound(said(&key, "list the files", vec![]))
            .await
            .unwrap();
        core.on_inbound(said(&key, "/status", vec![]))
            .await
            .unwrap();
        settle().await;

        assert_eq!(prompts.lock().unwrap().len(), 1, "the prompt was released");
        assert!(!core.held.contains_key(&key));
        assert!(
            channel.messages().iter().any(|m| m.contains("agent")),
            "and /status still answered: {:?}",
            channel.messages()
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_file_reaches_the_agent_as_a_path_to_open() {
        // The whole design in one assertion: the bytes are on disk and the
        // prompt says where. Nothing here is per-agent, because a path is what
        // every one of them can act on.
        let prompt = compose(
            "what is wrong here?",
            &[saved(
                "shot.png",
                "image/png",
                204_800,
                "/state/in/telegram-5/1-2-shot.png",
            )],
        )
        .expect("words and a file are a prompt");

        assert!(prompt.starts_with("what is wrong here?\n"));
        assert!(prompt.contains("/state/in/telegram-5/1-2-shot.png"));
        assert!(prompt.contains("image/png"));
        assert!(prompt.contains("200 kB"));
    }

    #[test]
    fn a_bare_photo_is_a_prompt_with_no_words() {
        let prompt = compose(
            "",
            &[saved("shot.png", "image/png", 1024, "/state/in/x/shot.png")],
        )
        .expect("a photo on its own is worth a turn");
        assert!(prompt.starts_with("[attachment: shot.png"));
    }

    #[test]
    fn plain_text_is_left_exactly_as_it_was() {
        // The common path must not gain a trailing anything.
        assert_eq!(compose("run the tests", &[]).unwrap(), "run the tests");
        assert_eq!(compose("   ", &[]), None);
    }

    #[test]
    fn a_file_that_did_not_arrive_is_still_named_in_the_prompt() {
        // The person attached it. An answer that never mentions it reads as a
        // reply to a different message — the shape of the bug this replaced.
        let prompt = compose(
            "what is this?",
            &[lost("clip.mov", "it is 48.0 MB, over the limit")],
        )
        .expect("the words alone are still a prompt");
        assert!(prompt.contains("clip.mov"));
        assert!(prompt.contains("48.0 MB"));
    }

    #[test]
    fn a_message_that_was_only_a_file_that_failed_is_answered_not_asked() {
        // No words and nothing on disk: there is no turn to run, so the reason
        // goes back to the chat rather than to the agent.
        let files = [lost("clip.mov", "it is 48.0 MB, over the limit")];
        assert_eq!(compose("", &files), None);

        let note = nothing_arrived(&files);
        assert!(note.contains("clip.mov"), "{note}");
        assert!(note.contains("48.0 MB"), "{note}");
    }

    #[test]
    fn home_is_expanded_only_at_the_start() {
        std::env::set_var("HOME", "/home/test");
        assert_eq!(expand_home("~"), PathBuf::from("/home/test"));
        assert_eq!(expand_home("~/src/x"), PathBuf::from("/home/test/src/x"));
        assert_eq!(expand_home("/abs/path"), PathBuf::from("/abs/path"));
        assert_eq!(expand_home("a/~/b"), PathBuf::from("a/~/b"));
    }

    /// A session that is mid-turn and will not take another prompt.
    fn running(core: &mut Core, key: &ThreadKey) {
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent::busy_turn()),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );
    }

    #[tokio::test]
    async fn a_second_message_while_a_turn_runs_stays_busy() {
        // The rule that keeps a photo and its caption from becoming two tasks.
        // Another task is a command, not another plain message.
        let dir = std::env::temp_dir().join(format!("sb-busy-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        core.on_inbound(said(&key, "do the other thing", vec![]))
            .await
            .unwrap();
        core.release(&key).await.unwrap();
        settle().await;

        assert!(
            core.store.thread_keys(&key.to_string()).unwrap().len() <= 1,
            "a plain message does not start a task"
        );
        let messages = channel.messages();
        assert!(
            messages.iter().any(|m| m.contains("Busy")
                && m.contains("1.")
                && m.contains("2.")
                && m.contains("3.")),
            "{messages:?}"
        );
        assert!(channel.choices().is_empty(), "iMessage has no buttons");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_busy_telegram_chat_offers_queue_sendnow_and_subtask_buttons() {
        let dir = std::env::temp_dir().join(format!("sb-busy-btn-{}", std::process::id()));
        let channel = CountingChannel::choosing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        core.on_inbound(said(&key, "do the other thing", vec![]))
            .await
            .unwrap();
        core.release(&key).await.unwrap();
        settle().await;

        let flat: Vec<(String, String)> = channel.choices().into_iter().flatten().collect();
        assert_eq!(flat.len(), 3, "{flat:?}");
        assert!(
            flat[0].0.contains("Queue") && flat[0].1.starts_with("queue:"),
            "{flat:?}"
        );
        assert!(
            flat[1].0.contains("send now") && flat[1].1.starts_with("sendnow:"),
            "{flat:?}"
        );
        assert!(
            flat[2].0.contains("subtask") && flat[2].1.starts_with("subtask:"),
            "{flat:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn task_then_a_message_runs_beside_the_one_that_is_busy() {
        let dir = std::env::temp_dir().join(format!("sb-task-{}", std::process::id()));
        let channel = CountingChannel::choosing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        core.on_inbound(said(&key, "/task", vec![])).await.unwrap();
        settle().await;
        assert!(
            channel.messages().iter().any(|m| m.contains("new task")),
            "{:?}",
            channel.messages()
        );

        core.on_inbound(said(&key, "fix the login timeout", vec![]))
            .await
            .unwrap();
        let task = key.with_task(Some("t1".into()));
        assert!(
            core.held.contains_key(&task),
            "the new message is held on the new task, not the busy one"
        );
        assert!(!core.held.contains_key(&key));

        let prompts = stub_session(&mut core, &task);
        core.release(&task).await.unwrap();
        settle().await;

        let started = prompts.lock().unwrap().clone();
        assert_eq!(started.len(), 1, "{started:?}");
        assert!(started[0].contains("fix the login timeout"));
        assert_eq!(
            core.store.focus(&key.to_string()).unwrap().as_deref(),
            Some("t1")
        );
        assert_eq!(
            core.store
                .get(&task.to_string())
                .unwrap()
                .unwrap()
                .title
                .as_deref(),
            Some("fix the login timeout")
        );
        assert!(
            core.threads[&key].turn_running,
            "the first task was not interrupted"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_photo_and_its_caption_while_armed_are_one_task() {
        // Armed or not, one send is one message. The first half focuses the
        // new task; the caption, which arrives on the chat, joins it.
        let dir = std::env::temp_dir().join(format!("sb-task-photo-{}", std::process::id()));
        let key = fake_key();
        let mut core = core_with(CountingChannel::write_only(), &dir);
        running(&mut core, &key);

        core.on_inbound(said(&key, "/task", vec![])).await.unwrap();
        core.on_inbound(said(
            &key,
            "",
            vec![saved("board.heic", "image/heic", 20, "/in/board.heic")],
        ))
        .await
        .unwrap();
        core.on_inbound(said(&key, "what is on this board?", vec![]))
            .await
            .unwrap();

        let task = key.with_task(Some("t1".into()));
        assert_eq!(core.held.len(), 1);
        let held = &core.held[&task];
        assert_eq!(held.parts, vec!["what is on this board?".to_string()]);
        assert_eq!(held.files.len(), 1);
        assert_eq!(
            core.store
                .get(&task.to_string())
                .unwrap()
                .unwrap()
                .title
                .as_deref(),
            Some("board.heic"),
            "a photo with no words is named from the file"
        );
        let tasks = core
            .store
            .thread_keys(&key.to_string())
            .unwrap()
            .into_iter()
            .filter(|stored| stored.contains('#'))
            .count();
        assert_eq!(tasks, 1, "the caption did not start a second task");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn tasks_lists_and_a_number_switches_without_becoming_a_prompt() {
        let dir = std::env::temp_dir().join(format!("sb-tasks-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.on_inbound(said(&key, "/task", vec![])).await.unwrap();
        core.on_inbound(said(&key, "login timeout", vec![]))
            .await
            .unwrap();
        let first = key.with_task(Some("t1".into()));
        let first_prompts = stub_session(&mut core, &first);

        core.on_inbound(said(&key, "/task", vec![])).await.unwrap();
        core.on_inbound(said(&key, "readme", vec![])).await.unwrap();
        let second = key.with_task(Some("t2".into()));
        let second_prompts = stub_session(&mut core, &second);

        core.on_inbound(said(&key, "/tasks", vec![])).await.unwrap();
        settle().await;

        let list = channel.messages().join("\n");
        assert!(list.contains("1. main — waiting"), "{list}");
        assert!(list.contains("2. login timeout — running"), "{list}");
        assert!(list.contains("3. readme — running · this one"), "{list}");

        core.on_inbound(said(&key, "2", vec![])).await.unwrap();
        settle().await;
        assert_eq!(
            core.store.focus(&key.to_string()).unwrap().as_deref(),
            Some("t1"),
            "2 is the login task, not a prompt"
        );
        assert!(
            !second_prompts.lock().unwrap().iter().any(|p| p == "2"),
            "the number was not sent to the agent: {:?}",
            second_prompts.lock().unwrap()
        );
        assert!(channel
            .messages()
            .iter()
            .any(|m| m.contains("Now on [2] login timeout")));

        // The list is closed. The next words go to the task just chosen.
        core.on_inbound(said(&key, "look at the timeout", vec![]))
            .await
            .unwrap();
        assert!(core.held.contains_key(&first), "now in the login task");
        assert!(!core.held.contains_key(&second));
        assert!(
            core.picks.is_empty(),
            "the numbers stop working after one use"
        );

        // And a reply that is not a number, while a list is open, is a prompt.
        core.on_inbound(said(&key, "/tasks", vec![])).await.unwrap();
        core.on_inbound(said(&key, "not a number", vec![]))
            .await
            .unwrap();
        assert!(
            core.held[&first].parts.iter().any(|p| p == "not a number"),
            "closed the list and stayed on the task in focus"
        );
        let _ = first_prompts;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_label_appears_only_once_a_chat_has_two_tasks() {
        let dir = std::env::temp_dir().join(format!("sb-label-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        finish_turn(
            &mut core,
            &key,
            vec![AgentEvent::Text {
                text: "plain answer".into(),
            }],
        )
        .await;
        assert_eq!(channel.messages(), vec!["plain answer".to_string()]);

        let task = key.with_task(Some("t1".into()));
        core.state(&key).unwrap();
        let mut state = core.state(&task).unwrap();
        state.title = Some("login timeout".into());
        core.store.put(&state).unwrap();
        // The first turn looked, found one task, and remembered that. A second
        // task created underneath has to be noticed; `begin_task` does this
        // itself, and this test inserts the row the way a restarted process
        // would find it.
        core.labeled.remove(&key.to_string());

        finish_turn(
            &mut core,
            &task,
            vec![AgentEvent::Text {
                text: "second answer".into(),
            }],
        )
        .await;
        assert!(
            channel
                .messages()
                .iter()
                .any(|m| m.starts_with("[2] login timeout\nsecond answer")),
            "{:?}",
            channel.messages()
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn typing_stays_up_while_another_task_in_the_chat_is_working() {
        // iMessage has one indicator for the whole space. The task that
        // finished must not be the one that turns it off.
        let dir = std::env::temp_dir().join(format!("sb-dots-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let task = key.with_task(Some("t1".into()));
        let mut core = core_with(channel.clone(), &dir);
        for thread in [&key, &task] {
            core.threads.insert(
                thread.clone(),
                Thread {
                    session: Box::new(StubAgent::busy()),
                    renderer: TurnRenderer::new(),
                    pending: None,
                    auto: true,
                    turn_running: true,
                    limited: false,
                },
            );
        }

        core.refresh_typing(&key);
        core.refresh_typing(&task);
        settle().await;
        assert_eq!(channel.typing(), vec![true, true]);

        core.threads.get_mut(&key).unwrap().turn_running = false;
        core.refresh_typing(&key);
        settle().await;
        assert_eq!(
            channel.typing(),
            vec![true, true],
            "the other task is still running"
        );

        core.threads.get_mut(&task).unwrap().turn_running = false;
        core.refresh_typing(&task);
        settle().await;
        assert_eq!(channel.typing(), vec![true, true, false]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_permission_tap_finds_the_task_that_asked() {
        // The callback arrives on the chat. The question token is what says
        // which task it belongs to, and a stale one must not answer the other.
        let dir = std::env::temp_dir().join(format!("sb-tap-{}", std::process::id()));
        let channel = CountingChannel::choosing();
        let key = fake_key();
        let task = key.with_task(Some("t1".into()));
        let mut core = core_with(channel.clone(), &dir);
        core.threads.insert(
            task.clone(),
            Thread {
                session: Box::new(StubAgent::idle()),
                renderer: TurnRenderer::new(),
                pending: Some(PendingPermission {
                    request_id: "r1".into(),
                    tool: "Bash".into(),
                    question: "q1".into(),
                }),
                auto: false,
                turn_running: true,
                limited: false,
            },
        );

        core.handle_inbound(Inbound {
            message_id: None,
            replying_to: None,
            thread: key.clone(),
            user_id: "42".into(),
            kind: InboundKind::Decision {
                allow: true,
                ack: "cb".into(),
                question: "nope".into(),
            },
        })
        .await;
        assert!(
            core.threads[&task].pending.is_some(),
            "a tap from another question leaves this one waiting"
        );

        core.handle_inbound(Inbound {
            message_id: None,
            replying_to: None,
            thread: key,
            user_id: "42".into(),
            kind: InboundKind::Decision {
                allow: true,
                ack: "cb".into(),
                question: "q1".into(),
            },
        })
        .await;
        assert!(core.threads[&task].pending.is_none());
        settle().await;
        assert!(
            channel
                .messages()
                .iter()
                .any(|m| m.contains("Allowed Bash")),
            "{:?}",
            channel.messages()
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A chat with a second task, titled, with focus left on main.
    fn two_tasks(core: &mut Core, key: &ThreadKey) -> ThreadKey {
        let task = key.with_task(Some("t1".into()));
        core.state(key).unwrap();
        let mut state = core.state(&task).unwrap();
        state.title = Some("login timeout".into());
        core.store.put(&state).unwrap();
        core.labeled.remove(&key.to_string());
        task
    }

    #[tokio::test]
    async fn a_reply_answers_the_task_that_asked_and_moves_focus_there() {
        // On iMessage `/allow` is typed, and a plain one goes to the task in
        // focus. A question from the other task is answered by replying to it.
        let dir = std::env::temp_dir().join(format!("sb-reply-{}", std::process::id()));
        let channel = CountingChannel::replying();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        let task = two_tasks(&mut core, &key);
        core.threads.insert(
            task.clone(),
            Thread {
                session: Box::new(StubAgent::idle()),
                renderer: TurnRenderer::new(),
                pending: Some(PendingPermission {
                    request_id: "r1".into(),
                    tool: "Bash".into(),
                    question: "q1".into(),
                }),
                auto: false,
                turn_running: true,
                limited: false,
            },
        );

        // A reply pointing into another chat is not followed.
        let elsewhere = ThreadKey {
            chat_id: "someone-else".into(),
            ..task.clone()
        };
        let mut stray = said(&key, "/allow", Vec::new());
        stray.replying_to = Some(elsewhere);
        core.handle_inbound(stray).await;
        assert!(core.threads[&task].pending.is_some());
        assert_eq!(core.focused_key(&key).unwrap(), key);

        let mut reply = said(&key, "/allow", Vec::new());
        reply.replying_to = Some(task.clone());
        core.handle_inbound(reply).await;
        assert!(
            core.threads[&task].pending.is_none(),
            "the reply answered the task that asked"
        );
        assert_eq!(
            core.focused_key(&key).unwrap(),
            task,
            "and the next plain message goes there too"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_reply_calls_off_a_pending_new_task() {
        let dir = std::env::temp_dir().join(format!("sb-reply-arm-{}", std::process::id()));
        let channel = CountingChannel::replying();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        let task = two_tasks(&mut core, &key);
        core.store.set_focus(&key.to_string(), Some("t1")).unwrap();

        core.handle_inbound(said(&key, "/task", Vec::new())).await;
        assert!(core.armed.contains(&key.to_string()));

        let mut reply = said(&key, "/status", Vec::new());
        reply.replying_to = Some(key.clone());
        core.handle_inbound(reply).await;
        assert!(!core.armed.contains(&key.to_string()));
        assert_eq!(core.focused_key(&key).unwrap(), key, "back on main");
        assert!(core
            .store
            .get(&task.with_task(Some("t2".into())).to_string())
            .unwrap()
            .is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_task_you_are_not_in_says_how_to_get_back_to_it() {
        let dir = std::env::temp_dir().join(format!("sb-hint-{}", std::process::id()));
        let channel = CountingChannel::replying();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        let task = two_tasks(&mut core, &key);

        core.say(&task, "done over here").unwrap();
        core.say(&key, "and here").unwrap();
        settle().await;
        let messages = channel.messages();
        assert!(
            messages.contains(
                &"[2] login timeout · reply to this to continue it\ndone over here".to_string()
            ),
            "{messages:?}"
        );
        assert!(
            messages.contains(&"and here".to_string()),
            "main, in focus, with the other task quiet, needs no heading: {messages:?}"
        );

        // Once the other task has something going, main's replies can
        // interleave with its, and get their heading back.
        let now = tokio::time::Instant::now();
        core.held.insert(
            task.clone(),
            Held {
                parts: vec!["go".into()],
                files: Vec::new(),
                message_ids: Vec::new(),
                due: now + Duration::from_secs(60),
                limit: now + Duration::from_secs(60),
            },
        );
        core.say(&key, "busy elsewhere").unwrap();
        core.held.remove(&task);
        settle().await;
        assert!(
            channel
                .messages()
                .contains(&"[1] main\nbusy elsewhere".to_string()),
            "{:?}",
            channel.messages()
        );

        // A channel where replying does nothing is not told to reply.
        let plain = CountingChannel::write_only();
        let dir2 = std::env::temp_dir().join(format!("sb-hint2-{}", std::process::id()));
        let mut core = core_with(plain.clone(), &dir2);
        let task = two_tasks(&mut core, &key);
        core.say(&task, "done over here").unwrap();
        settle().await;
        assert_eq!(
            plain.messages(),
            vec!["[2] login timeout\ndone over here".to_string()]
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&dir2).ok();
    }

    #[test]
    fn a_long_first_line_is_cut_for_the_title() {
        let title = task_title_from(&format!("fix {}", "x".repeat(80)), &[]);
        assert_eq!(title.chars().count(), 42);
        assert!(title.ends_with('…'));
        assert_eq!(
            task_title_from("  fix   the\nlogin  ", &[]),
            "fix the login"
        );
        assert_eq!(
            task_title_from("", &[saved("shot.png", "image/png", 1, "/in/shot.png")]),
            "shot.png"
        );
    }

    fn control_core(channel: Arc<CountingChannel>, dir: &std::path::Path) -> (Core, ThreadKey) {
        let key = fake_key();
        let mut core = core_with(channel, dir);
        core.control = Some(dir.join("ctl.sock"));
        core.spawned.insert(key.to_string(), key.clone());
        (core, key)
    }

    /// A control call, as the run loop makes it: `omatether resume` is
    /// answered once its lookup is back, so that is waited for here.
    async fn ctl(core: &mut Core, key: &ThreadKey, op: control::Op) -> control::Reply {
        let (answer, answered) = oneshot::channel();
        let request = control::Request {
            thread: key.to_string(),
            op,
        };
        match core.start_control_resume(request, answer) {
            Some((request, _)) => core.on_control(request).await,
            None => {
                settle_resume(core).await;
                answered.await.expect("resume was answered")
            }
        }
    }

    /// Finish the `/resume` lookup in flight, as the run loop would.
    async fn settle_resume(core: &mut Core) {
        let (key, lookup, found) = core.resume_rx.recv().await.expect("a lookup");
        core.on_resume_found(&key, lookup, found).await.unwrap();
    }

    #[tokio::test]
    async fn an_agent_starts_a_task_without_moving_the_chat() {
        let dir = std::env::temp_dir().join(format!("om-ctl-new-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let (mut core, key) = control_core(channel.clone(), &dir);

        // The task the request will make, stubbed so no real agent starts.
        let task = key.with_task(Some("t1".into()));
        let prompts = stub_session(&mut core, &task);

        let reply = ctl(
            &mut core,
            &key,
            control::Op::TaskNew {
                prompt: "look into the flaky test".into(),
                title: None,
            },
        )
        .await;
        assert!(reply.ok, "{}", reply.text);
        assert!(reply.text.contains("[2]"), "{}", reply.text);
        assert_eq!(
            prompts.lock().unwrap().as_slice(),
            ["look into the flaky test"]
        );
        assert_eq!(
            core.focused_key(&key.platform()).unwrap(),
            key,
            "focus stays"
        );
        assert_eq!(core.state(&task).unwrap().agent, "claude");

        let list = ctl(&mut core, &key, control::Op::TaskList).await;
        assert!(list.text.contains("1. main"), "{}", list.text);
        assert!(
            list.text.contains("· you · the chat is here"),
            "{}",
            list.text
        );
        assert!(
            list.text.contains("2. look into the flaky test — running"),
            "{}",
            list.text
        );

        let switched = ctl(&mut core, &key, control::Op::TaskSwitch { number: 2 }).await;
        assert!(switched.ok, "{}", switched.text);
        assert_eq!(core.focused_key(&key.platform()).unwrap(), task);
        let missing = ctl(&mut core, &key, control::Op::TaskSwitch { number: 9 }).await;
        assert!(!missing.ok);

        // Cannot close main (task 1) or a nonexistent task.
        let nope_main = ctl(&mut core, &key, control::Op::TaskClose { numbers: vec![1] }).await;
        assert!(!nope_main.ok);
        let nope_missing = ctl(
            &mut core,
            &key,
            control::Op::TaskClose {
                numbers: vec![2, 9],
            },
        )
        .await;
        assert!(!nope_missing.ok, "bad number aborts batch atomically");
        assert!(core.store.get(&task.to_string()).unwrap().is_some());

        // Closing the focused subtask removes it, returns focus to main, and
        // clears the chat's multi-task label flag.
        let closed = ctl(&mut core, &key, control::Op::TaskClose { numbers: vec![2] }).await;
        assert!(closed.ok, "{}", closed.text);
        assert!(closed.text.contains("Closed [2]"), "{}", closed.text);
        assert!(closed.text.contains("back on [1] main"), "{}", closed.text);
        assert_eq!(core.focused_key(&key.platform()).unwrap(), key);
        assert!(core.store.get(&task.to_string()).unwrap().is_none());
        assert!(!core.chat_is_labeled(&key));
        assert_eq!(core.tasks_of(&key.platform()).unwrap().len(), 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn slash_close_closes_current_or_named_subtasks_and_refuses_main() {
        let dir = std::env::temp_dir().join(format!("om-close-cmd-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        let t2 = core.create_task(&key, "second".into()).unwrap();
        let t3 = core.create_task(&key, "third".into()).unwrap();
        core.journal.note(&t2, "did some work");
        assert!(core.journal.path(&t2).exists());

        // `/close` on main refuses.
        core.on_close(&key, "").await.unwrap();
        core.flush_all();
        settle().await;
        assert!(
            channel
                .messages()
                .last()
                .unwrap()
                .contains("Cannot close task 1"),
            "{:?}",
            channel.messages()
        );

        // `/close` with no args while focused on t2 closes t2 and returns to main.
        core.store
            .set_focus(&key.to_string(), t2.task_id.as_deref())
            .unwrap();
        core.on_close(&t2, "").await.unwrap();
        core.flush_all();
        settle().await;
        assert_eq!(core.focused_key(&key).unwrap(), key);
        assert!(core.store.get(&t2.to_string()).unwrap().is_none());
        assert!(!core.journal.path(&t2).exists());

        // `/close 3` from main closes t3 cleanly.
        core.on_close(&key, "3").await.unwrap();
        core.flush_all();
        settle().await;
        assert!(core.store.get(&t3.to_string()).unwrap().is_none());
        assert_eq!(core.tasks_of(&key).unwrap().len(), 1);
        assert!(!core.chat_is_labeled(&key));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_switch_asked_for_mid_turn_waits_for_the_turn_to_end() {
        let dir = std::env::temp_dir().join(format!("om-ctl-defer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (mut core, key) = control_core(CountingChannel::write_only(), &dir);
        stub_session(&mut core, &key);
        core.on_prompt(&key, "then give it to codex").await.unwrap();

        let reply = ctl(
            &mut core,
            &key,
            control::Op::Agent {
                name: "codex".into(),
            },
        )
        .await;
        assert!(
            reply.ok && reply.text.starts_with("Queued"),
            "{}",
            reply.text
        );
        assert_eq!(
            core.state(&key).unwrap().agent,
            "claude",
            "not while it runs"
        );

        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(core.state(&key).unwrap().agent, "codex");
        assert!(core.deferred.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn stop_calls_off_a_queued_switch() {
        let dir = std::env::temp_dir().join(format!("om-ctl-stop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (mut core, key) = control_core(CountingChannel::write_only(), &dir);
        stub_session(&mut core, &key);
        core.on_prompt(&key, "work").await.unwrap();
        let reply = ctl(
            &mut core,
            &key,
            control::Op::Handoff {
                agent: "codex".into(),
                words: String::new(),
            },
        )
        .await;
        assert!(reply.ok, "{}", reply.text);
        core.on_stop(&key).await.unwrap();
        assert!(core.deferred.is_empty());
        assert_eq!(core.state(&key).unwrap().agent, "claude");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn control_refuses_what_it_cannot_do() {
        let dir = std::env::temp_dir().join(format!("om-ctl-refuse-{}", std::process::id()));
        let (mut core, key) = control_core(CountingChannel::write_only(), &dir);
        let same = ctl(
            &mut core,
            &key,
            control::Op::Agent {
                name: "claude".into(),
            },
        )
        .await;
        assert!(!same.ok, "{}", same.text);
        let unknown = ctl(
            &mut core,
            &key,
            control::Op::Agent {
                name: "nope".into(),
            },
        )
        .await;
        assert!(
            !unknown.ok && unknown.text.contains("unknown agent"),
            "{}",
            unknown.text
        );
        let stranger = core
            .on_control(control::Request {
                thread: "fake:999".into(),
                op: control::Op::TaskList,
            })
            .await;
        assert!(!stranger.ok, "only threads this core spawned");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn an_agent_lists_agents_and_talks_to_the_chat_mid_turn() {
        let dir = std::env::temp_dir().join(format!("om-ctl-send-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let (mut core, key) = control_core(channel.clone(), &dir);

        let list = ctl(&mut core, &key, control::Op::AgentList).await;
        assert!(list.ok, "{}", list.text);
        assert!(
            list.text
                .contains("claude — can ask before running tools · this task's agent"),
            "{}",
            list.text
        );
        assert!(
            list.text.contains("codex — runs its tools without asking"),
            "{}",
            list.text
        );

        let sent = ctl(
            &mut core,
            &key,
            control::Op::Send {
                text: "tests are running, about ten minutes".into(),
                file: None,
            },
        )
        .await;
        assert!(sent.ok, "{}", sent.text);
        settle().await;
        assert!(channel
            .messages()
            .contains(&"tests are running, about ten minutes".to_string()));

        let empty = ctl(
            &mut core,
            &key,
            control::Op::Send {
                text: " ".into(),
                file: None,
            },
        )
        .await;
        assert!(!empty.ok);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_file_the_agent_may_not_send_is_refused_to_the_agent() {
        let dir = std::env::temp_dir().join(format!("om-ctl-file-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::editing();
        let (mut core, key) = control_core(channel.clone(), &dir);
        let refused = ctl(
            &mut core,
            &key,
            control::Op::Send {
                text: String::new(),
                file: Some("/etc/passwd".into()),
            },
        )
        .await;
        assert!(!refused.ok, "{}", refused.text);
        assert!(refused.text.starts_with("won't send"), "{}", refused.text);
        settle().await;
        assert!(channel.files().is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn an_agent_takes_over_a_terminal_session_when_its_turn_ends() {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("om-ctl-resume-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let work = dir.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let projects = dir.join("projects");
        let filed = projects.join("-work");
        std::fs::create_dir_all(&filed).unwrap();
        let id = "11111111-1111-4111-8111-111111111111";
        let record = serde_json::json!({"type":"user","entrypoint":"cli",
            "cwd": work.to_string_lossy(),
            "message":{"role":"user","content":"tidy the parser"}});
        let title = serde_json::json!({"type":"ai-title","aiTitle":"Tidying the parser"});
        std::fs::write(
            filed.join(format!("{id}.jsonl")),
            format!("{record}\n{title}\n"),
        )
        .unwrap();

        let channel = CountingChannel::write_only();
        let (mut core, key) = control_core(channel.clone(), &dir);
        core.resume_sources = Some(takeover::Sources {
            claude: Some(projects),
            ..Default::default()
        });
        let mut state = core.state(&key).unwrap();
        state.agent = "codex".into();
        state.session_id = Some("codex-thread".into());
        state.requested_model = Some("gpt-x".into());
        core.store.put(&state).unwrap();
        core.store
            .park(
                &key.to_string(),
                "pi",
                &crate::store::Parked {
                    session_id: Some("pi-1".into()),
                    model: None,
                    requested_model: None,
                    effort: None,
                    requested_effort: None,
                    seen: 0,
                },
            )
            .unwrap();

        let listed = ctl(
            &mut core,
            &key,
            control::Op::ResumeList {
                agent: String::new(),
            },
        )
        .await;
        assert!(
            listed.ok && listed.text.contains("Tidying the parser"),
            "{}",
            listed.text
        );
        let wrong = ctl(
            &mut core,
            &key,
            control::Op::Resume {
                session: "4".into(),
            },
        )
        .await;
        assert!(!wrong.ok, "{}", wrong.text);

        // Asked mid-turn, by the agent: queued, by full id.
        stub_session(&mut core, &key);
        core.on_prompt(&key, "take over my last terminal session")
            .await
            .unwrap();
        let queued = ctl(
            &mut core,
            &key,
            control::Op::Resume {
                session: "last".into(),
            },
        )
        .await;
        assert!(
            queued.ok && queued.text.starts_with("Queued"),
            "{}",
            queued.text
        );
        assert_eq!(
            core.state(&key).unwrap().agent,
            "codex",
            "not while it runs"
        );

        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        let after = core.state(&key).unwrap();
        assert_eq!(after.agent, "claude");
        assert_eq!(after.cwd, work.to_string_lossy());
        assert_eq!(after.session_id.as_deref(), Some(id));
        assert_eq!(
            after.requested_model, None,
            "codex's model means nothing to claude"
        );
        assert!(core.store.parked(&key.to_string(), "pi").unwrap().is_none());
        assert!(core.deferred.is_empty());

        // Now held here, so it is not offered again.
        let again = ctl(
            &mut core,
            &key,
            control::Op::ResumeList {
                agent: String::new(),
            },
        )
        .await;
        assert!(!again.text.contains("Tidying"), "{}", again.text);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn the_chat_takes_over_a_codex_session_from_the_terminal() {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("om-resume-codex-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let work = dir.join("work");
        let day = dir.join("codex/sessions/2026/12/10");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&day).unwrap();
        let id = "01a24bb9-8756-7fb1-a586-79d1a506d666";
        let meta = serde_json::json!({"type":"session_meta","payload":{"id":id,
            "cwd": work.to_string_lossy(),"source":"cli","originator":"codex-tui"}});
        let user = serde_json::json!({"type":"response_item","payload":{"type":"message",
            "role":"user","content":[{"type":"input_text","text":"speed up the build"}]}});
        std::fs::write(
            day.join(format!("rollout-2026-12-10T09-00-00-{id}.jsonl")),
            format!("{meta}\n{user}\n"),
        )
        .unwrap();

        let channel = CountingChannel::write_only();
        let mut core = core_with(channel.clone(), &dir);
        core.resume_sources = Some(takeover::Sources {
            codex: Some(dir.join("codex")),
            ..Default::default()
        });
        let key = fake_key();

        // Kept to claude, which has none: codex's is not offered.
        core.on_resume(&key, "claude").await.unwrap();
        settle_resume(&mut core).await;
        core.on_resume(&key, "codex").await.unwrap();
        settle_resume(&mut core).await;
        core.on_resume(&key, "codex last").await.unwrap();
        settle_resume(&mut core).await;
        settle().await;

        let said = channel.messages();
        assert!(said[0].starts_with("No claude session"), "{said:?}");
        assert!(
            said[1].contains("speed up the build") && said[1].contains("/resume codex last"),
            "{said:?}"
        );
        assert!(
            said[2].starts_with("Took over “speed up the build” — codex"),
            "{said:?}"
        );
        let state = core.state(&key).unwrap();
        assert_eq!(state.agent, "codex");
        assert_eq!(state.session_id.as_deref(), Some(id));
        assert_eq!(state.cwd, work.to_string_lossy());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Pi sessions of this service's are told from the terminal's by how the
    /// brief opens.
    #[test]
    fn every_brief_opens_the_way_takeover_looks_for() {
        use crate::channel::Audience;
        for brief in [
            brief(Audience::Person, true, true),
            brief(Audience::Agent, false, false),
            brief_for_agent(true),
        ] {
            assert!(brief.starts_with(takeover::BRIEF_MARK), "{brief}");
        }
    }

    #[tokio::test]
    async fn cd_mid_turn_waits_for_turn_end_and_stop_calls_it_off() {
        let dir = std::env::temp_dir().join(format!("om-ctl-cd-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let next = dir.join("other");
        let second = dir.join("second");
        std::fs::create_dir_all(&next).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        let file = dir.join("not-a-dir.txt");
        std::fs::write(&file, "hi").unwrap();

        let channel = CountingChannel::write_only();
        let (mut core, key) = control_core(channel.clone(), &dir);
        let initial_cwd = core.state(&key).unwrap().cwd;

        // Refusals: empty, missing, file, same directory.
        let empty = ctl(&mut core, &key, control::Op::Cd { path: "  ".into() }).await;
        assert!(!empty.ok, "{}", empty.text);
        let missing = ctl(
            &mut core,
            &key,
            control::Op::Cd {
                path: dir.join("nope").to_string_lossy().into(),
            },
        )
        .await;
        assert!(
            !missing.ok && missing.text.contains("not a directory"),
            "{}",
            missing.text
        );
        let not_dir = ctl(
            &mut core,
            &key,
            control::Op::Cd {
                path: file.to_string_lossy().into(),
            },
        )
        .await;
        assert!(
            !not_dir.ok && not_dir.text.contains("not a directory"),
            "{}",
            not_dir.text
        );
        let same = ctl(
            &mut core,
            &key,
            control::Op::Cd {
                path: initial_cwd.clone(),
            },
        )
        .await;
        assert!(
            !same.ok && same.text.contains("already working in"),
            "{}",
            same.text
        );

        // Mid-turn cd is queued until the turn ends.
        stub_session(&mut core, &key);
        core.on_prompt(&key, "switch to other").await.unwrap();
        let queued = ctl(
            &mut core,
            &key,
            control::Op::Cd {
                path: next.to_string_lossy().into(),
            },
        )
        .await;
        assert!(
            queued.ok && queued.text.starts_with("Queued"),
            "{}",
            queued.text
        );
        assert_eq!(
            core.state(&key).unwrap().cwd,
            initial_cwd,
            "not while it runs"
        );

        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(core.state(&key).unwrap().cwd, next.to_string_lossy());
        assert!(core.state(&key).unwrap().session_id.is_none());
        assert!(!core.threads.contains_key(&key), "old session dropped");
        assert!(core.deferred.is_empty());

        // /stop calls off a queued cd.
        stub_session(&mut core, &key);
        core.on_prompt(&key, "switch to second").await.unwrap();
        let queued = ctl(
            &mut core,
            &key,
            control::Op::Cd {
                path: second.to_string_lossy().into(),
            },
        )
        .await;
        assert!(
            queued.ok && queued.text.starts_with("Queued"),
            "{}",
            queued.text
        );
        core.on_stop(&key).await.unwrap();
        assert!(core.deferred.is_empty());
        assert_eq!(core.state(&key).unwrap().cwd, next.to_string_lossy());

        // Idle cd runs immediately.
        let done = ctl(
            &mut core,
            &key,
            control::Op::Cd {
                path: second.to_string_lossy().into(),
            },
        )
        .await;
        assert!(done.ok && done.text.starts_with("Done"), "{}", done.text);
        assert_eq!(core.state(&key).unwrap().cwd, second.to_string_lossy());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn async_wakeup_opens_a_fresh_message_flushes_and_settles() {
        let dir = std::env::temp_dir().join(format!("om-wakeup-edit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::editing();
        let (mut core, key) = control_core(channel.clone(), &dir);
        stub_session(&mut core, &key);

        // Previous turn finished and landed in message 0.
        core.start_turn(&key, "set a timer", "set a timer")
            .await
            .unwrap();
        core.on_agent_event(
            &key,
            AgentEvent::TextDelta {
                text: "Timer set.".into(),
            },
        )
        .await
        .unwrap();
        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        settle().await;
        assert_eq!(channel.messages(), vec!["Timer set."]);

        // Unsolicited async wakeup arrives while turn_running is false.
        core.on_agent_event(
            &key,
            AgentEvent::TextDelta {
                text: "Timer fired!".into(),
            },
        )
        .await
        .unwrap();
        assert!(core.wakeups.contains_key(&key));
        assert!(core.is_busy(&key));

        // Mid-wakeup flush streams into a NEW message instead of editing over "Timer set.".
        core.flush_all();
        settle().await;
        assert_eq!(channel.messages(), vec!["Timer set.", "Timer fired!"]);

        // Once quiet window passes, settle_due_wakeups finalizes and records /log.
        core.wakeups.insert(
            key.clone(),
            tokio::time::Instant::now() - Duration::from_secs(1),
        );
        core.settle_due_wakeups().await.unwrap();
        settle().await;
        assert!(!core.wakeups.contains_key(&key));
        assert!(!core.is_busy(&key));
        assert_eq!(channel.messages(), vec!["Timer set.", "Timer fired!"]);
        assert_eq!(
            core.transcripts.get(&key).map(String::as_str),
            Some("Timer fired!")
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn async_wakeup_delivers_on_write_only_channel_and_waits_for_active_tools() {
        let dir = std::env::temp_dir().join(format!("om-wakeup-wo-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let (mut core, key) = control_core(channel.clone(), &dir);
        stub_session(&mut core, &key);

        let active_tools = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut agent = StubAgent::idle();
        agent.active_tools = active_tools.clone();
        core.threads.get_mut(&key).unwrap().session = Box::new(agent);

        core.on_agent_event(
            &key,
            AgentEvent::ToolCall {
                id: "t1".into(),
                name: "Bash".into(),
                input: serde_json::json!({"command": "pytest"}),
            },
        )
        .await
        .unwrap();
        core.on_agent_event(
            &key,
            AgentEvent::TextDelta {
                text: "All tests passed.".into(),
            },
        )
        .await
        .unwrap();

        // Due time reached, but active tool still running -> must NOT settle yet.
        core.wakeups.insert(
            key.clone(),
            tokio::time::Instant::now() - Duration::from_secs(1),
        );
        core.settle_due_wakeups().await.unwrap();
        settle().await;
        assert!(core.wakeups.contains_key(&key));
        assert!(channel.messages().is_empty());

        // Tool finishes; next due settle delivers the whole answer on iMessage.
        active_tools.store(false, std::sync::atomic::Ordering::SeqCst);
        core.wakeups.insert(
            key.clone(),
            tokio::time::Instant::now() - Duration::from_secs(1),
        );
        core.settle_due_wakeups().await.unwrap();
        settle().await;
        assert!(!core.wakeups.contains_key(&key));
        assert_eq!(channel.messages(), vec!["All tests passed."]);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_new_prompt_flushes_an_unsettled_wakeup_before_starting() {
        let dir = std::env::temp_dir().join(format!("om-wakeup-prompt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let (mut core, key) = control_core(channel.clone(), &dir);
        stub_session(&mut core, &key);

        core.on_agent_event(
            &key,
            AgentEvent::TextDelta {
                text: "Subagent finished.".into(),
            },
        )
        .await
        .unwrap();
        assert!(core.wakeups.contains_key(&key));

        // User sends a new prompt before the settle timer fires.
        core.start_turn(&key, "thanks", "thanks").await.unwrap();
        settle().await;
        assert!(!core.wakeups.contains_key(&key));
        assert!(core.threads[&key].turn_running);
        assert_eq!(channel.messages(), vec!["Subagent finished."]);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn new_stops_and_removes_all_subtasks_and_returns_to_main() {
        let dir = std::env::temp_dir().join(format!("om-new-clean-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        let t2 = core.create_task(&key, "subtask two".into()).unwrap();
        let t3 = core.create_task(&key, "subtask three".into()).unwrap();
        running(&mut core, &key);
        running(&mut core, &t2);
        core.journal.note(&t2, "work");
        core.store
            .set_focus(&key.to_string(), t2.task_id.as_deref())
            .unwrap();
        core.queued
            .entry(key.clone())
            .or_default()
            .push_back(QueuedPrompt {
                prompt: "queued".into(),
                record: "queued".into(),
                schedule: None,
            });

        // Running `/new` while focused on a subtask resets the whole chat.
        core.handle_inbound(said(&key, "/new", vec![])).await;
        settle().await;

        assert_eq!(core.focused_key(&key).unwrap(), key);
        assert_eq!(core.tasks_of(&key).unwrap(), vec![key.clone()]);
        assert!(core.store.get(&t2.to_string()).unwrap().is_none());
        assert!(core.store.get(&t3.to_string()).unwrap().is_none());
        assert!(!core.journal.path(&t2).exists());
        assert!(core.threads.is_empty());
        assert!(core.queued.is_empty());
        assert!(
            !core.outboxes.contains_key(&t2),
            "no leaked outbox for deleted subtask"
        );
        assert!(!core.chat_is_labeled(&key));
        let last = channel.messages().last().cloned().unwrap();
        assert!(last.contains("Closed 2 subtasks."), "{last}");
        assert!(last.contains("New claude session"), "{last}");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn close_all_removes_every_subtask_and_handles_empty() {
        let dir = std::env::temp_dir().join(format!("om-close-all-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        core.handle_inbound(said(&key, "/close all", vec![])).await;
        settle().await;
        assert!(
            channel.messages().last().unwrap().contains("No subtasks"),
            "{:?}",
            channel.messages()
        );

        let t2 = core.create_task(&key, "two".into()).unwrap();
        let _t3 = core.create_task(&key, "three".into()).unwrap();
        core.store
            .set_focus(&key.to_string(), t2.task_id.as_deref())
            .unwrap();

        core.handle_inbound(said(&key, "/close all", vec![])).await;
        settle().await;
        assert_eq!(core.focused_key(&key).unwrap(), key);
        assert_eq!(core.tasks_of(&key).unwrap(), vec![key.clone()]);
        assert!(!core.chat_is_labeled(&key));
        assert!(!core.outboxes.contains_key(&t2));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn slash_task_with_prompt_starts_subtask_in_one_message() {
        let dir = std::env::temp_dir().join(format!("om-task-inline-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        let task = key.with_task(Some("t1".into()));
        let prompts = stub_session(&mut core, &task);

        core.on_inbound(said(&key, "/task fix the login timeout", vec![]))
            .await
            .unwrap();
        assert!(!core.armed.contains(&key.to_string()));
        assert_eq!(core.focused_key(&key).unwrap(), task);
        assert!(core.held.contains_key(&task));

        core.release(&task).await.unwrap();
        settle().await;
        assert_eq!(
            prompts.lock().unwrap().as_slice(),
            ["fix the login timeout"]
        );
        assert!(core.threads[&key].turn_running, "main stays untouched");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn busy_reply_1_queues_and_runs_when_turn_ends_and_stop_clears_queue() {
        let dir = std::env::temp_dir().join(format!("om-busy-q-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        // Prompt arrives while busy -> offers 1 (queue) / 2 (subtask).
        core.on_inbound(said(&key, "follow-up check", vec![]))
            .await
            .unwrap();
        core.release(&key).await.unwrap();
        settle().await;
        assert!(core.busy_pending.contains_key(&key.to_string()));

        // Reply "1" queues it.
        core.on_inbound(said(&key, "1", vec![])).await.unwrap();
        settle().await;
        assert!(!core.busy_pending.contains_key(&key.to_string()));
        assert_eq!(core.queued[&key].len(), 1);
        assert!(
            channel.messages().last().unwrap().contains("Queued"),
            "{:?}",
            channel.messages()
        );

        // Swap in a recording idle session (simulating the turn finishing) and fire TurnEnd.
        let prompts = stub_session(&mut core, &key);
        core.threads.get_mut(&key).unwrap().turn_running = true;
        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        settle().await;

        assert!(core.queued.is_empty());
        assert_eq!(prompts.lock().unwrap().as_slice(), ["follow-up check"]);
        assert!(core.threads[&key].turn_running);

        // Queue another message, then /stop clears it.
        core.queued
            .entry(key.clone())
            .or_default()
            .push_back(QueuedPrompt {
                prompt: "second".into(),
                record: "second".into(),
                schedule: None,
            });
        core.on_stop(&key).await.unwrap();
        settle().await;
        assert!(core.queued.is_empty());
        assert!(
            channel
                .messages()
                .last()
                .unwrap()
                .contains("cleared 1 queued"),
            "{:?}",
            channel.messages()
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn busy_reply_2_interrupts_and_sends_immediately_to_same_task() {
        let dir = std::env::temp_dir().join(format!("om-busy-now-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        let stub = StubAgent::busy_turn();
        let prompts = stub.prompts.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(stub),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        core.on_inbound(said(&key, "urgent: stop using port 8080", vec![]))
            .await
            .unwrap();
        core.release(&key).await.unwrap();
        settle().await;

        // Reply "2" interrupts the running turn and sends the urgent prompt now.
        core.on_inbound(said(&key, "2", vec![])).await.unwrap();
        settle().await;

        assert_eq!(core.focused_key(&key).unwrap(), key);
        assert_eq!(core.tasks_of(&key).unwrap(), vec![key.clone()]);
        assert_eq!(
            prompts.lock().unwrap().as_slice(),
            ["urgent: stop using port 8080"]
        );
        assert!(core.threads[&key].turn_running);
        assert!(
            channel
                .messages()
                .iter()
                .any(|m| m.contains("Interrupted — sending now")),
            "{:?}",
            channel.messages()
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn busy_reply_3_starts_new_subtask_and_updates_message_id_mapping() {
        let dir = std::env::temp_dir().join(format!("om-busy-sub-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        let task = key.with_task(Some("t1".into()));
        let prompts = stub_session(&mut core, &task);

        let mut msg = said(&key, "investigate cache miss", vec![]);
        msg.message_id = Some("spc-msg-user-1".into());
        core.on_inbound(msg).await.unwrap();
        core.release(&key).await.unwrap();
        settle().await;

        // Reply "3" starts a new subtask with the saved prompt.
        core.on_inbound(said(&key, "3", vec![])).await.unwrap();
        settle().await;

        assert_eq!(core.focused_key(&key).unwrap(), task);
        assert_eq!(
            prompts.lock().unwrap().as_slice(),
            ["investigate cache miss"]
        );
        assert_eq!(
            core.store
                .message_thread(key.channel, "spc-msg-user-1")
                .unwrap()
                .as_deref(),
            Some(task.to_string().as_str())
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn busy_buttons_work_and_stale_tokens_are_rejected() {
        let dir = std::env::temp_dir().join(format!("om-busy-btns-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::choosing();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        core.on_inbound(said(&key, "check logs", vec![]))
            .await
            .unwrap();
        core.release(&key).await.unwrap();
        settle().await;

        let token = core.busy_pending[&key.to_string()].token.clone();

        // Stale token does nothing and leaves the real pending prompt intact.
        core.handle_inbound(Inbound {
            message_id: None,
            replying_to: None,
            thread: key.clone(),
            user_id: "42".into(),
            kind: InboundKind::Pick {
                pick: TaskPick::BusyQueue("wrong".into()),
                ack: "cb1".into(),
            },
        })
        .await;
        assert!(core.busy_pending.contains_key(&key.to_string()));
        assert!(core.queued.is_empty());

        // Matching token queues it.
        core.handle_inbound(Inbound {
            message_id: None,
            replying_to: None,
            thread: key.clone(),
            user_id: "42".into(),
            kind: InboundKind::Pick {
                pick: TaskPick::BusyQueue(token),
                ack: "cb2".into(),
            },
        })
        .await;
        assert!(!core.busy_pending.contains_key(&key.to_string()));
        assert_eq!(core.queued[&key].len(), 1);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn busy_queue_starts_immediately_if_turn_already_finished() {
        let dir = std::env::temp_dir().join(format!("om-busy-imm-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);
        running(&mut core, &key);

        core.on_inbound(said(&key, "run tests", vec![]))
            .await
            .unwrap();
        core.release(&key).await.unwrap();

        // Turn finishes before the user replies "1".
        let prompts = stub_session(&mut core, &key);
        core.on_inbound(said(&key, "1", vec![])).await.unwrap();
        settle().await;

        assert!(core.queued.is_empty());
        assert_eq!(prompts.lock().unwrap().as_slice(), ["run tests"]);
        assert!(core.threads[&key].turn_running);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn effort_reports_switches_resets_and_renders_compactly_in_status() {
        let dir = std::env::temp_dir().join(format!("om-effort-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let key = fake_key();
        let mut core = core_with(channel.clone(), &dir);

        let mut stub = StubAgent::idle();
        stub.current_effort = Some("medium".into());
        stub.effort_offers = vec!["low".into(), "medium".into(), "high".into(), "max".into()];
        let told_effort = stub.told_effort.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(stub),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );
        let mut state = core.state(&key).unwrap();
        state.model = Some("claude-opus-5-5".into());
        core.store.put(&state).unwrap();

        // Report shows current effort and offered levels.
        core.on_effort(&key, EffortRequest::Report).await.unwrap();
        settle().await;
        let sent = channel.sent.lock().unwrap().clone();
        assert!(
            sent.last().unwrap().contains("claude-opus-5-5 (medium)"),
            "{}",
            sent.last().unwrap()
        );
        assert!(
            sent.last()
                .unwrap()
                .contains("It offers: low, medium, high, max"),
            "{}",
            sent.last().unwrap()
        );

        // Set effort updates state and compact /status output.
        core.on_effort(&key, EffortRequest::Set("high".into()))
            .await
            .unwrap();
        settle().await;
        assert_eq!(*told_effort.lock().unwrap(), Some(Some("high".to_string())));
        let after = core.state(&key).unwrap();
        assert_eq!(after.effort.as_deref(), Some("high"));
        assert_eq!(after.requested_effort.as_deref(), Some("high"));

        core.on_status(&key).await.unwrap();
        settle().await;
        let sent = channel.sent.lock().unwrap().clone();
        assert!(
            sent.last()
                .unwrap()
                .contains("model    claude-opus-5-5 (high)"),
            "compact status: {}",
            sent.last().unwrap()
        );

        // Reset clears requested_effort and removes parenthetical when None.
        core.on_effort(&key, EffortRequest::Reset).await.unwrap();
        settle().await;
        assert_eq!(*told_effort.lock().unwrap(), Some(None));
        let reset = core.state(&key).unwrap();
        assert_eq!(reset.requested_effort, None);
        assert_eq!(reset.effort, None);

        core.on_status(&key).await.unwrap();
        settle().await;
        let sent = channel.sent.lock().unwrap().clone();
        assert!(
            sent.last().unwrap().contains("model    claude-opus-5-5\n"),
            "no parenthetical without effort: {}",
            sent.last().unwrap()
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn control_model_and_effort_report_queue_mid_turn_and_apply_without_restarting() {
        let dir = std::env::temp_dir().join(format!("om-ctl-effort-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let channel = CountingChannel::write_only();
        let (mut core, key) = control_core(channel.clone(), &dir);

        let mut stub = StubAgent::idle();
        stub.resolves = Some("claude-sonnet-5-5".into());
        stub.offers = vec!["opus".into(), "sonnet".into()];
        stub.current_effort = Some("medium".into());
        stub.effort_offers = vec!["low".into(), "medium".into(), "high".into()];
        let told_model = stub.told.clone();
        let told_effort = stub.told_effort.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(stub),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );
        let mut state = core.state(&key).unwrap();
        state.model = Some("claude-opus-5-5".into());
        core.store.put(&state).unwrap();

        // Reports work immediately.
        let mr = ctl(&mut core, &key, control::Op::ModelReport).await;
        assert!(
            mr.ok
                && mr.text.contains("claude-opus-5-5 (medium)")
                && mr.text.contains("opus, sonnet"),
            "{}",
            mr.text
        );
        let er = ctl(&mut core, &key, control::Op::EffortReport).await;
        assert!(
            er.ok
                && er.text.contains("claude-opus-5-5 (medium)")
                && er.text.contains("low, medium, high"),
            "{}",
            er.text
        );

        // Start a turn, then verify bad effort is rejected immediately even mid-turn.
        core.on_prompt(&key, "hello").await.unwrap();
        let bad = ctl(
            &mut core,
            &key,
            control::Op::Effort {
                level: Some("bogus".into()),
            },
        )
        .await;
        assert!(
            !bad.ok && bad.text.contains("low, medium, high"),
            "{}",
            bad.text
        );

        // Valid effort + model mid-turn are queued and applied at TurnEnd without dropping the session.
        let q_model = ctl(
            &mut core,
            &key,
            control::Op::Model {
                name: Some("sonnet".into()),
            },
        )
        .await;
        assert!(
            q_model.ok && q_model.text.starts_with("Queued"),
            "{}",
            q_model.text
        );
        let q_effort = ctl(
            &mut core,
            &key,
            control::Op::Effort {
                level: Some("HIGH".into()),
            },
        )
        .await;
        assert!(
            q_effort.ok && q_effort.text.starts_with("Queued"),
            "{}",
            q_effort.text
        );

        // Nothing applied yet while turn runs.
        assert_eq!(*told_model.lock().unwrap(), None);
        assert_eq!(*told_effort.lock().unwrap(), None);

        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        settle().await;

        assert!(core.threads.contains_key(&key), "session stayed alive");
        assert_eq!(*told_model.lock().unwrap(), Some(Some("sonnet".into())));
        assert_eq!(*told_effort.lock().unwrap(), Some(Some("high".into())));
        let after = core.state(&key).unwrap();
        assert_eq!(after.model.as_deref(), Some("claude-sonnet-5-5"));
        assert_eq!(after.effort.as_deref(), Some("high"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn schedule_is_idle_when_empty_fires_when_due_and_disarms_after() {
        let dir = std::env::temp_dir().join(format!("sb-sched-idle-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };

        let mut core = Core::new(
            Store::in_memory().unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );
        // Zero-poll guarantee: no active schedules -> None.
        assert_eq!(core.next_schedule_at, None);

        let agent = StubAgent::idle();
        let prompts = agent.prompts.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(agent),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );
        core.spawned.insert(key.to_string(), key.clone());

        let base = 1_796_860_800; // 2026-12-10 00:00:00 UTC
        let reply = core
            .schedule_add(
                &key,
                Some("10m"),
                None,
                None,
                None,
                None,
                "re-test wifi",
                base,
                &schedule::Zone::utc(),
            )
            .unwrap();
        assert!(reply.contains("Scheduled #1"), "{reply}");
        assert_eq!(core.next_schedule_at, Some(base + 600));

        // Before due time: nothing fires.
        core.fire_due_schedules(base + 599).await.unwrap();
        assert!(prompts.lock().unwrap().is_empty());
        assert_eq!(core.next_schedule_at, Some(base + 600));

        // At due time: fires, delivers prompt, marks done, and disarms back to None.
        core.fire_due_schedules(base + 600).await.unwrap();
        let sent = prompts.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("re-test wifi"), "{}", sent[0]);
        assert_eq!(core.next_schedule_at, None);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn scheduled_job_queues_when_task_is_busy_and_runs_after_turn_end() {
        let dir = std::env::temp_dir().join(format!("sb-sched-busy-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };

        let mut core = Core::new(
            Store::in_memory().unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );

        let agent = StubAgent::idle();
        let prompts = agent.prompts.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(agent),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );

        let base = 1_796_860_800;
        core.schedule_add(
            &key,
            Some("5m"),
            None,
            None,
            None,
            None,
            "morning wifi check",
            base,
            &schedule::Zone::utc(),
        )
        .unwrap();

        // Due while a turn is running -> queued, not dropped.
        core.fire_due_schedules(base + 300).await.unwrap();
        assert!(prompts.lock().unwrap().is_empty());
        assert_eq!(core.queued.get(&key).map(VecDeque::len), Some(1));
        assert_eq!(core.next_schedule_at, None);

        // Once the active turn ends, draining the queue runs the scheduled job.
        core.on_agent_event(
            &key,
            AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            },
        )
        .await
        .unwrap();
        let sent = prompts.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("morning wifi check"), "{}", sent[0]);

        std::fs::remove_dir_all(&dir).ok();
    }

    /// A job queued behind a busy turn used to be marked done and held only
    /// in memory, so a restart before the turn ended lost it. Its row is now
    /// `queued`, and the next process runs it.
    #[tokio::test]
    async fn a_job_queued_behind_a_turn_survives_a_restart() {
        let dir = std::env::temp_dir().join(format!("sb-sched-qrestart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("state.db");
        let channel = CountingChannel::write_only();
        let key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };
        let base = 1_796_860_800;
        let busy_thread = |agent: StubAgent, running: bool| Thread {
            session: Box::new(agent),
            renderer: TurnRenderer::new(),
            pending: None,
            auto: true,
            turn_running: running,
            limited: false,
        };

        {
            let mut core = Core::new(
                Store::open(&db_path).unwrap(),
                vec![channel.clone()],
                PathBuf::from("/tmp"),
                "claude".into(),
                dir.clone(),
                dir.join("state"),
            );
            core.threads
                .insert(key.clone(), busy_thread(StubAgent::idle(), true));
            core.schedule_add(
                &key,
                Some("5m"),
                None,
                None,
                None,
                None,
                "night check",
                base,
                &schedule::Zone::utc(),
            )
            .unwrap();
            core.fire_due_schedules(base + 300).await.unwrap();
            assert_eq!(core.queued.get(&key).map(VecDeque::len), Some(1));
            assert_eq!(core.store.schedule(1).unwrap().unwrap().status, "queued");
            // The process ends here, the turn still running.
        }

        let mut core = Core::new(
            Store::open(&db_path).unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );
        assert_eq!(core.next_schedule_at, Some(base + 300));
        let agent = StubAgent::idle();
        let prompts = agent.prompts.clone();
        core.threads.insert(key.clone(), busy_thread(agent, false));
        core.fire_due_schedules(base + 400).await.unwrap();
        let sent = prompts.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("night check"), "{}", sent[0]);
        assert_eq!(core.store.schedule(1).unwrap().unwrap().status, "done");
        assert_eq!(core.next_schedule_at, None);

        std::fs::remove_dir_all(&dir).ok();
    }

    /// Cancelling a job reaches the copy already waiting in the queue, and
    /// `/stop` clearing the queue counts as the job's run.
    #[tokio::test]
    async fn cancel_and_stop_reach_a_queued_job() {
        let dir = std::env::temp_dir().join(format!("sb-sched-qcancel-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };
        let mut core = Core::new(
            Store::in_memory().unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );
        let agent = StubAgent::idle();
        let prompts = agent.prompts.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(agent),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: true,
                limited: false,
            },
        );
        let base = 1_796_860_800;
        let zone = schedule::Zone::utc();
        core.schedule_add(&key, Some("5m"), None, None, None, None, "a", base, &zone)
            .unwrap();
        core.schedule_add(
            &key,
            None,
            None,
            Some("*/10 * * * *"),
            None,
            None,
            "b",
            base,
            &zone,
        )
        .unwrap();
        core.fire_due_schedules(base + 600).await.unwrap();
        assert_eq!(core.queued.get(&key).map(VecDeque::len), Some(2));

        // Cancel #1: gone from the queue as well as the table.
        core.schedule_cancel(&key, &[1], false).unwrap();
        assert_eq!(core.queued.get(&key).map(VecDeque::len), Some(1));

        // /stop clears #2 from the queue; the cron moves to its next time
        // instead of being stuck as queued.
        core.on_stop(&key).await.unwrap();
        assert!(!core.queued.contains_key(&key));
        let cron = core.store.schedule(2).unwrap().unwrap();
        assert_eq!(cron.status, "active");
        assert!(cron.next_run_at > base + 600);
        assert_eq!(core.next_schedule_at, Some(cron.next_run_at));
        assert!(prompts.lock().unwrap().is_empty());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn scheduled_job_survives_restart_and_misfire_policy_works() {
        let dir = std::env::temp_dir().join(format!("sb-sched-restart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db_path = dir.join("state.db");
        let channel = CountingChannel::write_only();
        let key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };
        let base = 1_796_860_800; // 2026-12-10 00:00:00 UTC

        // Process 1: create one-shot (due +600s), late-expire one-shot (+600s, misfire 300s),
        // and recurring cron (0 2 * * *, misfire 300s), then drop Core ("restart").
        {
            let mut core = Core::new(
                Store::open(&db_path).unwrap(),
                vec![channel.clone()],
                PathBuf::from("/tmp"),
                "claude".into(),
                dir.clone(),
                dir.join("state"),
            );
            core.schedule_add(
                &key,
                Some("10m"),
                None,
                None,
                None,
                Some(1800),
                "grace-window job",
                base,
                &schedule::Zone::utc(),
            )
            .unwrap();
            core.schedule_add(
                &key,
                Some("10m"),
                None,
                None,
                None,
                Some(300),
                "too-late job",
                base,
                &schedule::Zone::utc(),
            )
            .unwrap();
            core.schedule_add(
                &key,
                None,
                None,
                Some("0 1 * * *"),
                None,
                Some(300),
                "daily cron",
                base,
                &schedule::Zone::utc(),
            )
            .unwrap();
        }

        // Process 2: fresh Core on the same SQLite database loads next_schedule_at automatically.
        let mut core = Core::new(
            Store::open(&db_path).unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );
        assert_eq!(core.next_schedule_at, Some(base + 600));

        let agent = StubAgent::idle();
        let prompts = agent.prompts.clone();
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(agent),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );

        // Simulate coming back 10 minutes late (base + 1200):
        // - #1 (misfire 1800s) is within grace window -> fires with delay note.
        // - #2 (misfire 300s) exceeded grace window -> expires and notifies chat.
        core.fire_due_schedules(base + 1200).await.unwrap();
        let sent = prompts.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("grace-window job"), "{}", sent[0]);
        assert!(sent[0].contains("late after restart/sleep"), "{}", sent[0]);

        // Next armed time should now be the daily cron at 01:00 UTC (base + 3600).
        assert_eq!(core.next_schedule_at, Some(base + 3600));

        // Simulate jumping way past the daily cron (base + 5000, >300s late):
        // cron skips missed run and advances to next day without bursting.
        core.fire_due_schedules(base + 5000).await.unwrap();
        assert_eq!(prompts.lock().unwrap().len(), 1);
        assert_eq!(core.next_schedule_at, Some(base + 3600 + 86_400));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn closing_subtask_and_new_cancel_schedules_and_disarm_loop() {
        let dir = std::env::temp_dir().join(format!("sb-sched-clean-{}", std::process::id()));
        let channel = CountingChannel::write_only();
        let main_key = ThreadKey {
            channel: "fake",
            chat_id: "1".into(),
            topic_id: None,
            task_id: None,
        };
        let sub_key = main_key.with_task(Some("2".into()));

        let mut core = Core::new(
            Store::in_memory().unwrap(),
            vec![channel.clone()],
            PathBuf::from("/tmp"),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );
        core.state(&main_key).unwrap();
        core.state(&sub_key).unwrap();

        let base = 1_796_860_800;
        core.schedule_add(
            &main_key,
            Some("2h"),
            None,
            None,
            None,
            None,
            "main job",
            base,
            &schedule::Zone::utc(),
        )
        .unwrap();
        core.schedule_add(
            &sub_key,
            Some("1h"),
            None,
            None,
            None,
            None,
            "subtask job",
            base,
            &schedule::Zone::utc(),
        )
        .unwrap();
        assert_eq!(core.next_schedule_at, Some(base + 3600));

        // Closing subtask #2 cancels only subtask's schedule; main's stays armed.
        core.remove_task(&sub_key).await.unwrap();
        assert_eq!(core.next_schedule_at, Some(base + 7200));

        // `/new` cancels remaining schedules in the chat and disarms the loop.
        core.on_new(&main_key).await.unwrap();
        assert_eq!(core.next_schedule_at, None);

        std::fs::remove_dir_all(&dir).ok();
    }
}
