//! Per-thread state that has to survive a restart.
//!
//! Only what cannot be recovered from anywhere else lives here: which agent
//! session a chat thread is bound to, and which directory it works in. The
//! conversation itself stays in the agent's own store — duplicating transcripts
//! would make this a second source of truth for something we do not own.

use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension};

/// Everything omatether remembers about one chat thread.
#[derive(Debug, Clone)]
pub struct ThreadState {
    pub key: String,
    /// The agent's handle for this conversation, so a restart resumes rather
    /// than starting cold.
    ///
    /// A string rather than a UUID because agents disagree about who owns it:
    /// Claude accepts one we choose, most others assign their own and report
    /// it back. Whoever decides, it round-trips through here.
    pub session_id: Option<String>,
    pub cwd: String,
    /// Which agent this thread talks to.
    pub agent: String,
    /// The best answer to "what is running", for saying so.
    ///
    /// Remembered rather than asked for, because it is wanted at moments when
    /// no agent process exists — `/new` answers before anything has spawned.
    /// Written by whoever last knew: the agent's own report at session start,
    /// or a `/model` the agent confirmed. Cleared whenever the answer could
    /// have changed underneath it, so it is never stale — only absent, which
    /// prints as unknown.
    pub model: Option<String>,
    /// The model `/model` asked for, spelt as it was typed.
    ///
    /// A different fact from `model`, and the reason both exist: this is what
    /// gets passed to the next process, while `model` is what came back. An
    /// alias asked for (`opus`) is not what is reported (`claude-opus-5`), and
    /// a thread that asked for nothing must keep asking for nothing rather
    /// than pinning itself to whatever the agent happened to default to on the
    /// day it was first told.
    pub requested_model: Option<String>,
    /// The reasoning/thinking effort level the agent last reported, when known.
    pub effort: Option<String>,
    /// The effort level `/effort` asked for, or `None` to let the agent default.
    pub requested_effort: Option<String>,
    /// Approve tool calls without asking.
    ///
    /// On by default, and that is a deliberate product decision rather than an
    /// oversight: a gate on every Bash call turns a phone into a tap-Allow
    /// machine, and a prompt nobody reads is worse than no prompt at all
    /// because it looks like review. `/auto off` puts the gate back, per
    /// thread, and `/status` always says which world this thread is in.
    pub auto: bool,
    /// The name shown for this task, taken from the first line of its first
    /// message. The original conversation has none and is called "main" once
    /// a chat has more than one.
    pub title: Option<String>,
}

/// One agent's conversation in a thread, put aside while another agent has
/// the thread, so switching back resumes it rather than starting cold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parked {
    pub session_id: Option<String>,
    pub model: Option<String>,
    pub requested_model: Option<String>,
    pub effort: Option<String>,
    pub requested_effort: Option<String>,
    /// How far the thread's journal had got when this agent left, so a
    /// handoff back to it carries only what happened since.
    pub seen: u64,
}

/// One persistent scheduled prompt stored in SQLite so it survives restarts
/// of `omatether` and its agent subprocesses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledJob {
    pub id: i64,
    pub thread_key: String,
    pub channel: String,
    pub chat_id: String,
    pub topic_id: Option<String>,
    pub task_id: Option<String>,
    pub kind: String,
    pub spec: String,
    /// Time zone the job is evaluated in; see [`crate::schedule::Zone`].
    pub tz: String,
    pub prompt: String,
    pub remaining_runs: Option<u32>,
    pub next_run_at: i64,
    pub misfire_secs: i64,
    pub status: String,
    pub last_run_at: Option<i64>,
    pub created_at: i64,
}

/// Fields needed to insert a new [`ScheduledJob`].
#[derive(Debug, Clone)]
pub struct NewSchedule {
    pub thread_key: String,
    pub channel: String,
    pub chat_id: String,
    pub topic_id: Option<String>,
    pub task_id: Option<String>,
    pub kind: String,
    pub spec: String,
    /// Time zone the job is evaluated in; see [`crate::schedule::Zone`].
    pub tz: String,
    pub prompt: String,
    pub remaining_runs: Option<u32>,
    pub next_run_at: i64,
    pub misfire_secs: i64,
    pub created_at: i64,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).ok();
        }

        Self::restrict(path);

        let conn = Connection::open(path)
            .with_context(|| format!("opening state database at {}", path.display()))?;

        // WAL + busy_timeout so concurrent handles (e.g. Photon's outbox tasks
        // recording sent message ids while Core writes thread state) never
        // collide with SQLITE_BUSY.
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA busy_timeout=5000;
             CREATE TABLE IF NOT EXISTS threads (
                 key        TEXT PRIMARY KEY,
                 session_id TEXT,
                 cwd        TEXT NOT NULL,
                 updated_at INTEGER NOT NULL
             );",
        )?;

        migrate(&conn)?;

        Ok(Self { conn })
    }

    /// Make the database 0600 *before* sqlite opens it, creating it empty if
    /// it is not there yet.
    ///
    /// Left to the umask it was 0644, and what it holds is who talks to this
    /// bridge and from where: the thread keys are phone numbers and Telegram
    /// user ids, next to each one's working directory. The same reasoning as
    /// the inbox and the spill directory, which were already 0600 — this file
    /// was the one left out, because sqlite creates it rather than us.
    ///
    /// Before, not after, and the `-wal`/`-shm` too: sqlite copies the main
    /// file's mode onto those when it creates them, so a chmod afterwards
    /// leaves a world-readable WAL holding the most recent writes.
    ///
    /// Best effort on purpose. A database that refuses to chmod — one on a
    /// filesystem with no unix modes — is still a database worth opening, and
    /// failing here would take the service down over a hardening step.
    fn restrict(path: &Path) {
        let fresh = crate::platform::open_private_new(path);

        if fresh.is_err() {
            // Already there — or unopenable, which `Connection::open` will
            // report far better than a permissions warning would.
            for suffix in ["", "-wal", "-shm"] {
                let mut p = path.as_os_str().to_owned();
                p.push(suffix);
                let _ = crate::platform::tighten_file(std::path::Path::new(&p));
            }
        }
    }

    /// Wrap an already-open connection. For tests that build an older schema.
    #[cfg(test)]
    fn from_conn(conn: Connection) -> Result<Self> {
        migrate(&conn)?;
        Ok(Self { conn })
    }

    /// An in-memory store, for tests.
    #[cfg(test)]
    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(
            "CREATE TABLE threads (
                 key        TEXT PRIMARY KEY,
                 session_id TEXT,
                 cwd        TEXT NOT NULL,
                 updated_at INTEGER NOT NULL,
                 agent      TEXT NOT NULL DEFAULT 'claude',
                 auto       INTEGER NOT NULL DEFAULT 1,
                 model      TEXT,
                 requested_model TEXT,
                 title      TEXT
             );
             CREATE TABLE focus (
                 chat    TEXT PRIMARY KEY,
                 task_id TEXT NOT NULL
             );",
        )?;
        migrate(&conn)?;
        Ok(Self { conn })
    }

    /// Fetch a thread's state, creating it against the defaults on first sight.
    pub fn get_or_create(
        &self,
        key: &str,
        default_cwd: &str,
        default_agent: &str,
    ) -> Result<ThreadState> {
        if let Some(state) = self.get(key)? {
            return Ok(state);
        }

        let state = ThreadState {
            key: key.to_string(),
            // Left for the agent to fill in on its first turn.
            session_id: None,
            cwd: default_cwd.to_string(),
            agent: default_agent.to_string(),
            // Left for the agent to report on its first turn, like the session.
            model: None,
            // Nothing asked for, so the agent picks — which is what someone who
            // has never run /model means by not having run it.
            requested_model: None,
            effort: None,
            requested_effort: None,
            auto: true,
            title: None,
        };
        self.put(&state)?;
        Ok(state)
    }

    pub fn get(&self, key: &str) -> Result<Option<ThreadState>> {
        let row = self
            .conn
            .query_row(
                "SELECT session_id, cwd, agent, auto, model, requested_model, effort, requested_effort, title
                 FROM threads WHERE key = ?1",
                [key],
                |row| {
                    let auto: i64 = row.get(3)?;
                    Ok(ThreadState {
                        key: key.to_string(),
                        session_id: row.get(0)?,
                        cwd: row.get(1)?,
                        agent: row.get(2)?,
                        auto: auto != 0,
                        model: row.get(4)?,
                        requested_model: row.get(5)?,
                        effort: row.get(6)?,
                        requested_effort: row.get(7)?,
                        title: row.get(8)?,
                    })
                },
            )
            .optional()?;

        Ok(row)
    }

    pub fn put(&self, state: &ThreadState) -> Result<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        self.conn.execute(
            "INSERT INTO threads
                 (key, session_id, cwd, updated_at, agent, auto, model, requested_model, effort, requested_effort, title)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(key) DO UPDATE SET
                 session_id       = excluded.session_id,
                 cwd              = excluded.cwd,
                 updated_at       = excluded.updated_at,
                 agent            = excluded.agent,
                 auto             = excluded.auto,
                 model            = excluded.model,
                 requested_model  = excluded.requested_model,
                 effort           = excluded.effort,
                 requested_effort = excluded.requested_effort,
                 title            = excluded.title",
            rusqlite::params![
                state.key,
                state.session_id,
                state.cwd,
                now,
                state.agent,
                state.auto as i64,
                state.model,
                state.requested_model,
                state.effort,
                state.requested_effort,
                state.title
            ],
        )?;
        Ok(())
    }

    /// Which task this chat is in. Absent means the original conversation.
    pub fn focus(&self, chat: &str) -> Result<Option<String>> {
        self.conn
            .query_row("SELECT task_id FROM focus WHERE chat = ?1", [chat], |row| {
                row.get(0)
            })
            .optional()
            .context("reading which task a chat is in")
    }

    /// Remember which task this chat is in. `None` returns it to the original
    /// conversation.
    pub fn set_focus(&self, chat: &str, task_id: Option<&str>) -> Result<()> {
        match task_id {
            Some(id) => {
                self.conn.execute(
                    "INSERT INTO focus (chat, task_id) VALUES (?1, ?2)
                     ON CONFLICT(chat) DO UPDATE SET task_id = excluded.task_id",
                    [chat, id],
                )?;
            }
            None => {
                self.conn
                    .execute("DELETE FROM focus WHERE chat = ?1", [chat])?;
            }
        }
        Ok(())
    }

    /// Put an agent's conversation aside, replacing whatever was parked for it.
    pub fn park(&self, key: &str, agent: &str, parked: &Parked) -> Result<()> {
        self.conn.execute(
            "INSERT INTO agent_sessions
                 (key, agent, session_id, model, requested_model, effort, requested_effort, seen)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(key, agent) DO UPDATE SET
                 session_id       = excluded.session_id,
                 model            = excluded.model,
                 requested_model  = excluded.requested_model,
                 effort           = excluded.effort,
                 requested_effort = excluded.requested_effort,
                 seen             = excluded.seen",
            rusqlite::params![
                key,
                agent,
                parked.session_id,
                parked.model,
                parked.requested_model,
                parked.effort,
                parked.requested_effort,
                parked.seen as i64
            ],
        )?;
        Ok(())
    }

    /// The conversation this agent left in this thread, if any.
    pub fn parked(&self, key: &str, agent: &str) -> Result<Option<Parked>> {
        self.conn
            .query_row(
                "SELECT session_id, model, requested_model, effort, requested_effort, seen
                 FROM agent_sessions WHERE key = ?1 AND agent = ?2",
                [key, agent],
                |row| {
                    let seen: i64 = row.get(5)?;
                    Ok(Parked {
                        session_id: row.get(0)?,
                        model: row.get(1)?,
                        requested_model: row.get(2)?,
                        effort: row.get(3)?,
                        requested_effort: row.get(4)?,
                        seen: seen.max(0) as u64,
                    })
                },
            )
            .optional()
            .context("reading a parked agent session")
    }

    /// Forget every agent's parked conversation in this thread. For `/new`,
    /// which begins something else, and `/cd`, after which a conversation
    /// begun in the old directory is not one to resume in the new one.
    pub fn forget_parked(&self, key: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM agent_sessions WHERE key = ?1", [key])?;
        Ok(())
    }

    /// Every session id a thread holds or has parked, on any agent. A terminal
    /// session taken over keeps reading as a terminal session in its own
    /// transcript, so this is how it is left out of the next list.
    pub fn held_session_ids(&self) -> Result<std::collections::HashSet<String>> {
        let mut ids = std::collections::HashSet::new();
        for sql in [
            "SELECT session_id FROM threads WHERE session_id IS NOT NULL",
            "SELECT session_id FROM agent_sessions WHERE session_id IS NOT NULL",
        ] {
            let mut statement = self.conn.prepare(sql)?;
            for id in statement.query_map([], |row| row.get::<_, String>(0))? {
                ids.insert(id?);
            }
        }
        Ok(ids)
    }

    /// Remove a subtask and its parked agent conversations. The caller is
    /// responsible for ensuring this is not a chat's main thread and for
    /// updating `focus` if the closed task was in focus.
    pub fn delete_thread(&self, key: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM agent_sessions WHERE key = ?1", [key])?;
        self.conn
            .execute("DELETE FROM message_threads WHERE thread_key = ?1", [key])?;
        self.conn.execute(
            "UPDATE schedules SET status = 'cancelled'
             WHERE thread_key = ?1 AND status IN ('active', 'queued')",
            [key],
        )?;
        self.conn
            .execute("DELETE FROM threads WHERE key = ?1", [key])?;
        Ok(())
    }

    /// Remember which task a platform message belonged to (sent or received),
    /// so swipe-replies continue routing to that task across restarts.
    pub fn record_message_thread(
        &self,
        channel: &str,
        message_id: &str,
        thread_key: &str,
    ) -> Result<()> {
        const MAX_REMEMBERED: i64 = 8192;
        if message_id.is_empty() {
            return Ok(());
        }
        self.conn.execute(
            "INSERT OR REPLACE INTO message_threads (channel, message_id, thread_key)
             VALUES (?1, ?2, ?3)",
            [channel, message_id, thread_key],
        )?;
        let last_seq = self.conn.last_insert_rowid();
        if last_seq > MAX_REMEMBERED && last_seq % 256 == 0 {
            self.conn.execute(
                "DELETE FROM message_threads WHERE seq <= ?1",
                [last_seq - MAX_REMEMBERED],
            )?;
        }
        Ok(())
    }

    /// Look up the task key a platform message belonged to.
    pub fn message_thread(&self, channel: &str, message_id: &str) -> Result<Option<String>> {
        if message_id.is_empty() {
            return Ok(None);
        }
        self.conn
            .query_row(
                "SELECT thread_key FROM message_threads WHERE channel = ?1 AND message_id = ?2",
                [channel, message_id],
                |row| row.get(0),
            )
            .optional()
            .context("looking up message thread")
    }

    /// Thread keys that belong to one chat: the chat itself, and its tasks.
    ///
    /// Matched exactly or on a `#` suffix. A prefix would treat `telegram:1`
    /// as the owner of `telegram:12`.
    pub fn thread_keys(&self, chat: &str) -> Result<Vec<String>> {
        let mut statement = self.conn.prepare("SELECT key FROM threads")?;
        let rows = statement.query_map([], |row| row.get(0))?;
        let prefix = format!("{chat}#");
        let mut keys = Vec::new();
        for row in rows {
            let key: String = row?;
            if key == chat || key.starts_with(&prefix) {
                keys.push(key);
            }
        }
        Ok(keys)
    }

    // ---- schedules ---------------------------------------------------------

    /// Persist a new scheduled job and return the inserted row with its id.
    pub fn add_schedule(&self, job: &NewSchedule) -> Result<ScheduledJob> {
        self.conn.execute(
            "INSERT INTO schedules (
                 thread_key, channel, chat_id, topic_id, task_id,
                 kind, spec, tz, prompt,
                 remaining_runs, next_run_at, misfire_secs, status, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'active', ?13)",
            rusqlite::params![
                job.thread_key,
                job.channel,
                job.chat_id,
                job.topic_id,
                job.task_id,
                job.kind,
                job.spec,
                job.tz,
                job.prompt,
                job.remaining_runs.map(i64::from),
                job.next_run_at,
                job.misfire_secs,
                job.created_at,
            ],
        )?;
        let id = self.conn.last_insert_rowid();
        Ok(ScheduledJob {
            id,
            thread_key: job.thread_key.clone(),
            channel: job.channel.clone(),
            chat_id: job.chat_id.clone(),
            topic_id: job.topic_id.clone(),
            task_id: job.task_id.clone(),
            kind: job.kind.clone(),
            spec: job.spec.clone(),
            tz: job.tz.clone(),
            prompt: job.prompt.clone(),
            remaining_runs: job.remaining_runs,
            next_run_at: job.next_run_at,
            misfire_secs: job.misfire_secs,
            status: "active".to_string(),
            last_run_at: None,
            created_at: job.created_at,
        })
    }

    /// Earliest `next_run_at` across active schedules whose channel is in
    /// `enabled_channels`. Returns `None` when empty so the scheduler stays
    /// completely idle without waking up or spinning on disabled channels.
    pub fn next_active_schedule_time_for_channels(
        &self,
        enabled_channels: &[&str],
    ) -> Result<Option<i64>> {
        if enabled_channels.is_empty() {
            return Ok(None);
        }
        let mut stmt = self.conn.prepare(
            "SELECT channel, MIN(next_run_at)
             FROM schedules
             WHERE status = 'active'
             GROUP BY channel",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        let mut earliest: Option<i64> = None;
        for row in rows {
            let (channel, ts) = row?;
            if enabled_channels.contains(&channel.as_str()) {
                earliest = Some(match earliest {
                    Some(cur) => cur.min(ts),
                    None => ts,
                });
            }
        }
        Ok(earliest)
    }

    /// All active schedules whose `next_run_at <= now_utc`, ordered earliest first.
    pub fn due_schedules(&self, now_utc: i64) -> Result<Vec<ScheduledJob>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, thread_key, channel, chat_id, topic_id, task_id,
                    kind, spec, tz, prompt,
                    remaining_runs, next_run_at, misfire_secs, status, last_run_at, created_at
             FROM schedules
             WHERE status = 'active' AND next_run_at <= ?1
             ORDER BY next_run_at ASC, id ASC",
        )?;
        let rows = stmt.query_map([now_utc], row_to_schedule)?;
        let mut jobs = Vec::new();
        for row in rows {
            jobs.push(row?);
        }
        Ok(jobs)
    }

    /// Update a schedule after firing, skipping or expiring.
    pub fn update_schedule_state(
        &self,
        id: i64,
        last_run_at: Option<i64>,
        next_run_at: i64,
        remaining_runs: Option<u32>,
        status: &str,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE schedules
             SET last_run_at = ?2, next_run_at = ?3, remaining_runs = ?4, status = ?5
             WHERE id = ?1",
            rusqlite::params![
                id,
                last_run_at,
                next_run_at,
                remaining_runs.map(i64::from),
                status,
            ],
        )?;
        Ok(())
    }

    /// Live schedules (active, or queued behind a busy turn) belonging to one
    /// chat — main thread and all subtasks — ordered by next fire time.
    pub fn list_active_schedules_for_chat(&self, chat: &str) -> Result<Vec<ScheduledJob>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, thread_key, channel, chat_id, topic_id, task_id,
                    kind, spec, tz, prompt,
                    remaining_runs, next_run_at, misfire_secs, status, last_run_at, created_at
             FROM schedules
             WHERE status IN ('active', 'queued')
             ORDER BY next_run_at ASC, id ASC",
        )?;
        let prefix = format!("{chat}#");
        let rows = stmt.query_map([], row_to_schedule)?;
        let mut jobs = Vec::new();
        for row in rows {
            let job = row?;
            if job.thread_key == chat || job.thread_key.starts_with(&prefix) {
                jobs.push(job);
            }
        }
        Ok(jobs)
    }

    /// Cancel one active schedule by id, scoped to `chat` so one chat cannot
    /// touch another's schedules.
    pub fn cancel_schedule(&self, id: i64, chat: &str) -> Result<Option<ScheduledJob>> {
        let found = self
            .conn
            .query_row(
                "SELECT id, thread_key, channel, chat_id, topic_id, task_id,
                        kind, spec, tz, prompt,
                        remaining_runs, next_run_at, misfire_secs, status, last_run_at, created_at
                 FROM schedules
                 WHERE id = ?1 AND status IN ('active', 'queued')",
                [id],
                row_to_schedule,
            )
            .optional()?;
        let Some(job) = found else {
            return Ok(None);
        };
        let prefix = format!("{chat}#");
        if job.thread_key != chat && !job.thread_key.starts_with(&prefix) {
            return Ok(None);
        }
        self.conn.execute(
            "UPDATE schedules SET status = 'cancelled' WHERE id = ?1",
            [id],
        )?;
        Ok(Some(job))
    }

    /// One schedule by id, whatever its status.
    pub fn schedule(&self, id: i64) -> Result<Option<ScheduledJob>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id, thread_key, channel, chat_id, topic_id, task_id,
                        kind, spec, tz, prompt,
                        remaining_runs, next_run_at, misfire_secs, status, last_run_at, created_at
                 FROM schedules WHERE id = ?1",
                [id],
                row_to_schedule,
            )
            .optional()?)
    }

    /// Mark a due schedule as waiting behind a busy turn. It leaves the due
    /// set (so it is not fired twice) but stays listed and cancellable, and
    /// [`Store::requeue_schedules`] brings it back after a restart.
    pub fn mark_schedule_queued(&self, id: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE schedules SET status = 'queued' WHERE id = ?1 AND status = 'active'",
            [id],
        )?;
        Ok(())
    }

    /// At startup: schedules that were waiting behind a turn when the last
    /// process ended go back to active. Their time has passed, so they are
    /// due at once, under the usual misfire window.
    pub fn requeue_schedules(&self) -> Result<usize> {
        Ok(self.conn.execute(
            "UPDATE schedules SET status = 'active' WHERE status = 'queued'",
            [],
        )?)
    }

    /// Cancel every active schedule belonging to a chat (main + all subtasks).
    pub fn cancel_schedules_for_chat(&self, chat: &str) -> Result<usize> {
        let active = self.list_active_schedules_for_chat(chat)?;
        let mut count = 0;
        for job in active {
            count += self.conn.execute(
                "UPDATE schedules SET status = 'cancelled'
                 WHERE id = ?1 AND status IN ('active', 'queued')",
                [job.id],
            )?;
        }
        Ok(count)
    }
}

fn row_to_schedule(row: &rusqlite::Row<'_>) -> rusqlite::Result<ScheduledJob> {
    let remaining: Option<i64> = row.get(10)?;
    Ok(ScheduledJob {
        id: row.get(0)?,
        thread_key: row.get(1)?,
        channel: row.get(2)?,
        chat_id: row.get(3)?,
        topic_id: row.get(4)?,
        task_id: row.get(5)?,
        kind: row.get(6)?,
        spec: row.get(7)?,
        tz: row.get(8)?,
        prompt: row.get(9)?,
        remaining_runs: remaining.and_then(|v| u32::try_from(v).ok()),
        next_run_at: row.get(11)?,
        misfire_secs: row.get(12)?,
        status: row.get(13)?,
        last_run_at: row.get(14)?,
        created_at: row.get(15)?,
    })
}

/// Bring an existing database up to the current schema.
///
/// Both steps are needed by databases created before the column they add, and
/// both are no-ops afterwards.
fn migrate(conn: &Connection) -> Result<()> {
    // Which agent a thread talks to. Added in the multi-agent release; the
    // error on an existing column is the common case and is not interesting.
    conn.execute(
        "ALTER TABLE threads ADD COLUMN agent TEXT NOT NULL DEFAULT 'claude'",
        [],
    )
    .ok();

    // Whether a thread approves tool calls itself. Defaulting to 1 back-fills
    // every existing thread into auto mode, which is the point: the prompts
    // were the complaint.
    conn.execute(
        "ALTER TABLE threads ADD COLUMN auto INTEGER NOT NULL DEFAULT 1",
        [],
    )
    .ok();

    // The model the agent last reported. Nullable with no default: a thread
    // that existed before this column has genuinely never been told, and
    // "unknown" is a different answer from a guess.
    conn.execute("ALTER TABLE threads ADD COLUMN model TEXT", [])
        .ok();

    // What `/model` asked for, which is not what the agent reported. Also
    // nullable with no default, and for the same reason: "asked for nothing"
    // is the answer for every thread that predates the command, and it is the
    // answer that keeps letting the agent choose.
    conn.execute("ALTER TABLE threads ADD COLUMN requested_model TEXT", [])
        .ok();

    // The reasoning/thinking effort the agent last reported, and what `/effort`
    // explicitly asked for. Nullable for the same reason as `model`.
    conn.execute("ALTER TABLE threads ADD COLUMN effort TEXT", [])
        .ok();
    conn.execute("ALTER TABLE threads ADD COLUMN requested_effort TEXT", [])
        .ok();

    // A task's display name. Nullable with no default: a thread that predates
    // tasks has no name of its own, and the chat calls that one "main".
    conn.execute("ALTER TABLE threads ADD COLUMN title TEXT", [])
        .ok();

    // Which task a chat is reading. One row per chat, absent for the original
    // conversation. Created rather than altered: nothing older has it.
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS focus (
             chat    TEXT PRIMARY KEY,
             task_id TEXT NOT NULL
         );",
    )?;

    // Each agent's conversation in a thread, while another agent has it.
    // Created rather than altered: nothing older has it.
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS agent_sessions (
             key              TEXT NOT NULL,
             agent            TEXT NOT NULL,
             session_id       TEXT,
             model            TEXT,
             requested_model  TEXT,
             effort           TEXT,
             requested_effort TEXT,
             seen             INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY (key, agent)
         );
         CREATE TABLE IF NOT EXISTS message_threads (
             seq        INTEGER PRIMARY KEY AUTOINCREMENT,
             channel    TEXT NOT NULL,
             message_id TEXT NOT NULL,
             thread_key TEXT NOT NULL
         );
         CREATE UNIQUE INDEX IF NOT EXISTS idx_message_threads_lookup
             ON message_threads (channel, message_id);
         CREATE TABLE IF NOT EXISTS schedules (
             id             INTEGER PRIMARY KEY AUTOINCREMENT,
             thread_key     TEXT NOT NULL,
             channel        TEXT NOT NULL,
             chat_id        TEXT NOT NULL,
             topic_id       TEXT,
             task_id        TEXT,
             kind           TEXT NOT NULL,
             spec           TEXT NOT NULL,
             tz             TEXT NOT NULL,
             prompt         TEXT NOT NULL,
             remaining_runs INTEGER,
             next_run_at    INTEGER NOT NULL,
             misfire_secs   INTEGER NOT NULL DEFAULT 1800,
             status         TEXT NOT NULL DEFAULT 'active',
             last_run_at    INTEGER,
             created_at     INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_schedules_active_next
             ON schedules (status, next_run_at);
         CREATE INDEX IF NOT EXISTS idx_schedules_thread
             ON schedules (thread_key, status);",
    )?;

    // Existing databases with `agent_sessions` created before effort support.
    conn.execute("ALTER TABLE agent_sessions ADD COLUMN effort TEXT", [])
        .ok();
    conn.execute(
        "ALTER TABLE agent_sessions ADD COLUMN requested_effort TEXT",
        [],
    )
    .ok();

    // `session_id` began as NOT NULL, back when omatether chose the id
    // itself. Codex assigns its own on the first turn, so a thread now starts
    // without one — and SQLite cannot drop a NOT NULL in place, which means a
    // table rebuild rather than an ALTER. It runs last on purpose: it copies
    // every column by name, so each `ADD COLUMN` above has to have happened
    // before the SELECT can name it.
    if !session_id_is_nullable(conn)? {
        conn.execute_batch(
            "BEGIN;
             CREATE TABLE threads_migrated (
                 key              TEXT PRIMARY KEY,
                 session_id       TEXT,
                 cwd              TEXT NOT NULL,
                 updated_at       INTEGER NOT NULL,
                 agent            TEXT NOT NULL DEFAULT 'claude',
                 auto             INTEGER NOT NULL DEFAULT 1,
                 model            TEXT,
                 requested_model  TEXT,
                 effort           TEXT,
                 requested_effort TEXT,
                 title            TEXT
             );
             INSERT INTO threads_migrated
                 (key, session_id, cwd, updated_at, agent, auto, model, requested_model, effort, requested_effort, title)
                 SELECT key, NULLIF(session_id, ''), cwd, updated_at, agent, auto,
                        model, requested_model, effort, requested_effort, title FROM threads;
             DROP TABLE threads;
             ALTER TABLE threads_migrated RENAME TO threads;
             COMMIT;",
        )
        .context("migrating threads.session_id to nullable")?;

        tracing::info!("migrated thread store: session_id is now optional");
    }

    Ok(())
}

fn session_id_is_nullable(conn: &Connection) -> Result<bool> {
    let mut statement = conn.prepare("PRAGMA table_info(threads)")?;
    let mut rows = statement.query([])?;

    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == "session_id" {
            let not_null: i64 = row.get(3)?;
            return Ok(not_null == 0);
        }
    }
    // No such column: a fresh database, created correctly.
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The thread keys in here are phone numbers and Telegram user ids. Both
    /// the fresh-file path and the chmod-what-is-there path are covered: every
    /// database that already exists was created 0644 by the umask.
    #[cfg(unix)]
    #[test]
    fn the_database_is_not_readable_by_anyone_else() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = std::env::temp_dir().join(format!("om-store-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        for (name, pre_create) in [("fresh.db", false), ("existing.db", true)] {
            let path = dir.join(name);
            if pre_create {
                std::fs::write(&path, b"").unwrap();
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
            }

            let store = Store::open(&path).unwrap();
            // A write, so the -wal exists to be checked: sqlite takes the main
            // file's mode when it creates one, which is why the chmod happens
            // before the open and not after.
            store
                .get_or_create("photon:+15551234567", "/home/wy/Work", "claude")
                .unwrap();

            for suffix in ["", "-wal"] {
                let mut p = path.as_os_str().to_owned();
                p.push(suffix);
                let p = std::path::PathBuf::from(p);
                if !p.exists() {
                    continue;
                }
                let mode = std::fs::metadata(&p).unwrap().permissions().mode();
                assert_eq!(mode & 0o077, 0, "{} is readable by others", p.display());
            }
        }

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn first_sight_creates_a_session_and_it_sticks() {
        let store = Store::in_memory().unwrap();

        let first = store
            .get_or_create("telegram:1", "/home/wy/Work", "claude")
            .unwrap();
        let again = store
            .get_or_create("telegram:1", "/somewhere/else", "codex")
            .unwrap();

        assert_eq!(first.session_id, again.session_id);
        assert_eq!(again.cwd, "/home/wy/Work", "default must not overwrite");
        assert_eq!(again.agent, "claude", "default must not overwrite");
        assert!(first.auto, "a new thread approves its own tools");
    }

    #[test]
    fn cwd_and_session_survive_a_rewrite() {
        let store = Store::in_memory().unwrap();
        let mut state = store.get_or_create("telegram:2", "/a", "claude").unwrap();
        assert_eq!(state.session_id, None, "no id until the agent assigns one");

        assert_eq!(state.model, None, "no model until the agent reports one");
        assert_eq!(state.requested_model, None, "and none asked for");

        state.cwd = "/b".into();
        state.session_id = Some("thread-from-codex".into());
        state.agent = "codex".into();
        state.model = Some("gpt-5-codex".into());
        state.requested_model = Some("gpt-5-codex-high".into());
        state.auto = false;
        store.put(&state).unwrap();

        let read = store.get("telegram:2").unwrap().unwrap();
        assert_eq!(read.cwd, "/b");
        assert_eq!(read.session_id.as_deref(), Some("thread-from-codex"));
        assert_eq!(read.agent, "codex");
        assert_eq!(read.model.as_deref(), Some("gpt-5-codex"));
        // Stored apart from what came back, because they are different facts:
        // one is passed to the next process, the other was reported by the last.
        assert_eq!(read.requested_model.as_deref(), Some("gpt-5-codex-high"));
        assert!(!read.auto, "a thread that asked for the gate keeps it");
    }

    /// The schema omatether shipped before agents chose their own session id.
    fn legacy_database() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE threads (
                 key        TEXT PRIMARY KEY,
                 session_id TEXT NOT NULL,
                 cwd        TEXT NOT NULL,
                 updated_at INTEGER NOT NULL
             );
             INSERT INTO threads (key, session_id, cwd, updated_at)
                 VALUES ('telegram:5', 'old-uuid', '/home/wy/Work', 1);",
        )
        .unwrap();
        conn
    }

    #[test]
    fn an_old_database_accepts_a_thread_with_no_session_id() {
        let store = Store::from_conn(legacy_database()).unwrap();

        // The row that was already there survives intact.
        let existing = store.get("telegram:5").unwrap().unwrap();
        assert_eq!(existing.session_id.as_deref(), Some("old-uuid"));
        assert_eq!(existing.cwd, "/home/wy/Work");
        assert_eq!(existing.agent, "claude", "back-filled by the migration");
        assert!(existing.auto, "back-filled by the migration");
        assert_eq!(
            existing.model, None,
            "never told, which is not the same as a default"
        );
        assert_eq!(
            existing.requested_model, None,
            "and never asked, which is what leaves the agent to choose"
        );
        assert_eq!(existing.title, None, "an old thread has no task name");

        // And a new thread, which has no id until its agent assigns one, no
        // longer trips a NOT NULL constraint.
        let fresh = store
            .get_or_create("photon:any;-;+15551234567", "/home/wy/src", "claude")
            .unwrap();
        assert_eq!(fresh.session_id, None);
    }

    #[test]
    fn a_database_from_the_last_release_gains_the_new_column() {
        // The upgrade path an installed omatether actually takes: session_id is
        // already nullable, so the rebuild is skipped and the bare ADD COLUMN
        // is the only thing standing between a live database and a query that
        // names `requested_model`.
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE threads (
                 key        TEXT PRIMARY KEY,
                 session_id TEXT,
                 cwd        TEXT NOT NULL,
                 updated_at INTEGER NOT NULL,
                 agent      TEXT NOT NULL DEFAULT 'claude',
                 auto       INTEGER NOT NULL DEFAULT 1,
                 model      TEXT
             );
             INSERT INTO threads (key, session_id, cwd, updated_at, agent, auto, model)
                 VALUES ('telegram:7', NULL, '/home/wy/Work', 1, 'claude', 1, 'claude-opus-5');",
        )
        .unwrap();

        let store = Store::from_conn(conn).unwrap();
        let existing = store.get("telegram:7").unwrap().unwrap();
        assert_eq!(existing.model.as_deref(), Some("claude-opus-5"));
        assert_eq!(existing.requested_model, None);
        assert_eq!(existing.effort, None);
        assert_eq!(existing.requested_effort, None);
        assert_eq!(existing.title, None);
    }

    #[test]
    fn a_task_title_and_which_task_is_in_use_round_trip() {
        let store = Store::in_memory().unwrap();
        let mut state = store
            .get_or_create("telegram:5", "/home/wy/Work", "claude")
            .unwrap();
        state.title = Some("login timeout".into());
        store.put(&state).unwrap();

        let read = store.get("telegram:5").unwrap().unwrap();
        assert_eq!(read.title.as_deref(), Some("login timeout"));

        assert_eq!(store.focus("telegram:5").unwrap(), None);
        store.set_focus("telegram:5", Some("t1")).unwrap();
        assert_eq!(store.focus("telegram:5").unwrap().as_deref(), Some("t1"));
        store.set_focus("telegram:5", None).unwrap();
        assert_eq!(store.focus("telegram:5").unwrap(), None);

        store
            .get_or_create("telegram:5#t1", "/home/wy/Work", "claude")
            .unwrap();
        store
            .get_or_create("telegram:50", "/home/wy/Work", "claude")
            .unwrap();
        let mut keys = store.thread_keys("telegram:5").unwrap();
        keys.sort();
        assert_eq!(
            keys,
            vec!["telegram:5".to_string(), "telegram:5#t1".to_string()],
            "the chat next door is not one of this chat's tasks"
        );
    }

    #[test]
    fn a_parked_session_is_kept_per_agent_until_forgotten() {
        let store = Store::from_conn(legacy_database()).unwrap();
        assert_eq!(store.parked("telegram:5", "claude").unwrap(), None);

        let claude = Parked {
            session_id: Some("c-1".into()),
            model: Some("claude-opus-5".into()),
            requested_model: Some("opus".into()),
            effort: Some("high".into()),
            requested_effort: Some("high".into()),
            seen: 120,
        };
        store.park("telegram:5", "claude", &claude).unwrap();
        store
            .park(
                "telegram:5",
                "codex",
                &Parked {
                    session_id: Some("x-1".into()),
                    model: None,
                    requested_model: None,
                    effort: None,
                    requested_effort: None,
                    seen: 300,
                },
            )
            .unwrap();
        assert_eq!(store.parked("telegram:5", "claude").unwrap(), Some(claude));
        assert_eq!(store.parked("telegram:6", "claude").unwrap(), None);

        // Parked again: replaced, not duplicated.
        let later = Parked {
            session_id: Some("c-1".into()),
            model: None,
            requested_model: None,
            effort: None,
            requested_effort: None,
            seen: 400,
        };
        store.park("telegram:5", "claude", &later).unwrap();
        assert_eq!(store.parked("telegram:5", "claude").unwrap(), Some(later));

        store.forget_parked("telegram:5").unwrap();
        assert_eq!(store.parked("telegram:5", "claude").unwrap(), None);
        assert_eq!(store.parked("telegram:5", "codex").unwrap(), None);
    }

    #[test]
    fn migrating_twice_is_harmless() {
        let conn = legacy_database();
        migrate(&conn).unwrap();
        migrate(&conn).unwrap();
        let store = Store::from_conn(conn).unwrap();
        assert!(store.get("telegram:5").unwrap().is_some());
    }

    #[test]
    fn unknown_thread_is_none() {
        let store = Store::in_memory().unwrap();
        assert!(store.get("telegram:missing").unwrap().is_none());
    }

    #[test]
    fn message_threads_persist_and_clean_up_on_delete() {
        let store = Store::in_memory().unwrap();
        store
            .record_message_thread("photon", "spc-msg-1", "photon:any;-;+1555#t1")
            .unwrap();
        assert_eq!(
            store
                .message_thread("photon", "spc-msg-1")
                .unwrap()
                .as_deref(),
            Some("photon:any;-;+1555#t1")
        );
        assert_eq!(store.message_thread("telegram", "spc-msg-1").unwrap(), None);

        // Replacing the same message id updates its target task.
        store
            .record_message_thread("photon", "spc-msg-1", "photon:any;-;+1555#t2")
            .unwrap();
        assert_eq!(
            store
                .message_thread("photon", "spc-msg-1")
                .unwrap()
                .as_deref(),
            Some("photon:any;-;+1555#t2")
        );

        // Deleting the thread cleans up its message mappings.
        store.delete_thread("photon:any;-;+1555#t2").unwrap();
        assert_eq!(store.message_thread("photon", "spc-msg-1").unwrap(), None);
    }

    #[test]
    fn schedules_persist_filter_by_channel_and_scope_cancellation_to_chat() {
        let store = Store::in_memory().unwrap();
        assert_eq!(
            store
                .next_active_schedule_time_for_channels(&["telegram"])
                .unwrap(),
            None
        );

        let a = store
            .add_schedule(&NewSchedule {
                thread_key: "telegram:1".into(),
                channel: "telegram".into(),
                chat_id: "1".into(),
                topic_id: None,
                task_id: None,
                kind: "once".into(),
                spec: "2026-12-10 08:30 +08:00".into(),
                tz: "Asia/Shanghai".into(),
                prompt: "check wifi".into(),
                remaining_runs: Some(1),
                next_run_at: 2000,
                misfire_secs: 1800,
                created_at: 1000,
            })
            .unwrap();
        let b = store
            .add_schedule(&NewSchedule {
                thread_key: "telegram:12".into(),
                channel: "telegram".into(),
                chat_id: "12".into(),
                topic_id: None,
                task_id: None,
                kind: "once".into(),
                spec: "2026-12-10 09:00 +08:00".into(),
                tz: "Asia/Shanghai".into(),
                prompt: "other chat".into(),
                remaining_runs: Some(1),
                next_run_at: 1500,
                misfire_secs: 1800,
                created_at: 1000,
            })
            .unwrap();
        let sub = store
            .add_schedule(&NewSchedule {
                thread_key: "telegram:1#2".into(),
                channel: "telegram".into(),
                chat_id: "1".into(),
                topic_id: None,
                task_id: Some("2".into()),
                kind: "cron".into(),
                spec: "30 8 * * *".into(),
                tz: "Asia/Shanghai".into(),
                prompt: "subtask check".into(),
                remaining_runs: None,
                next_run_at: 1800,
                misfire_secs: 1800,
                created_at: 1000,
            })
            .unwrap();

        assert_eq!(
            store
                .next_active_schedule_time_for_channels(&["web"])
                .unwrap(),
            None
        );
        assert_eq!(
            store
                .next_active_schedule_time_for_channels(&["telegram"])
                .unwrap(),
            Some(1500)
        );

        // Chat `telegram:1` sees main + `#2`, never `telegram:12`.
        let list = store.list_active_schedules_for_chat("telegram:1").unwrap();
        let ids: Vec<i64> = list.iter().map(|j| j.id).collect();
        assert_eq!(ids, vec![sub.id, a.id]);

        // Chat `telegram:1` cannot cancel `telegram:12`'s schedule.
        assert!(store.cancel_schedule(b.id, "telegram:1").unwrap().is_none());
        assert!(store.cancel_schedule(a.id, "telegram:1").unwrap().is_some());

        // Deleting a subtask cancels its active schedules.
        store.delete_thread("telegram:1#2").unwrap();
        assert!(
            store
                .list_active_schedules_for_chat("telegram:1")
                .unwrap()
                .is_empty()
        );

        // Cancelling the last remaining schedule returns next time to None.
        assert!(
            store
                .cancel_schedule(b.id, "telegram:12")
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store
                .next_active_schedule_time_for_channels(&["telegram"])
                .unwrap(),
            None
        );

        // A queued schedule leaves the due set, stays listed and cancellable,
        // and a restart makes it active again.
        let q = store
            .add_schedule(&NewSchedule {
                thread_key: "telegram:1".into(),
                channel: "telegram".into(),
                chat_id: "1".into(),
                topic_id: None,
                task_id: None,
                kind: "once".into(),
                spec: "x".into(),
                tz: "UTC".into(),
                prompt: "queued one".into(),
                remaining_runs: Some(1),
                next_run_at: 100,
                misfire_secs: 1800,
                created_at: 50,
            })
            .unwrap();
        store.mark_schedule_queued(q.id).unwrap();
        assert!(store.due_schedules(1000).unwrap().is_empty());
        assert_eq!(
            store
                .list_active_schedules_for_chat("telegram:1")
                .unwrap()
                .len(),
            1
        );
        assert_eq!(store.requeue_schedules().unwrap(), 1);
        assert_eq!(store.due_schedules(1000).unwrap().len(), 1);
        store.mark_schedule_queued(q.id).unwrap();
        assert!(store.cancel_schedule(q.id, "telegram:1").unwrap().is_some());
        assert_eq!(store.schedule(q.id).unwrap().unwrap().status, "cancelled");
    }
}
