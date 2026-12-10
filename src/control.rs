//! The control socket: how an agent running under `serve` asks for a task or a
//! handoff in words, without the person typing a slash command.
//!
//! The agent runs `omatether task new "…"` (taught by the skill in
//! `contrib/skill/`), and that CLI talks to the running `serve` over a Unix
//! socket beside the state database. It cannot write the database itself:
//! focus, labels and live sessions are held in the core's memory, so the
//! change has to go through the core like any other message.
//!
//! Which thread it is for comes from `OMATETHER_THREAD`, which the core sets
//! on every agent it spawns, so an agent never has to work out where it is.
//! The socket is 0600 inside a 0700 directory: anything that can reach it can
//! already run commands as this user.
//!
//! Deliberately missing: `/auto`, `/allow`, `/deny`. An agent that could
//! approve its own tool calls would remove the one gate a person has over it,
//! and a prompt-injected one would be glad of it. `/new` is out too, for
//! now: it wipes the conversation and journal of the session that is asking.
//!
//! One JSON object per line each way, one request per connection.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::sync::{mpsc, oneshot};

/// Set on every spawned agent: the thread it serves, as the core spells it.
pub const THREAD_VAR: &str = "OMATETHER_THREAD";
/// Set on every spawned agent: the socket of the `serve` that spawned it, so a
/// second `serve` with its own `--state` is never asked by mistake.
pub const SOCKET_VAR: &str = "OMATETHER_CTL";

/// A request is a line of JSON; nothing legitimate comes close to this.
const MAX_REQUEST: u64 = 64 * 1024;
/// How long the CLI waits on the core. Everything it asks is answered on the
/// spot; a handoff is queued, not run, before the reply.
const REPLY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    /// The chat's tasks, numbered as `/tasks` numbers them.
    TaskList,
    /// Open a task and start it on `prompt`. Focus stays where it is.
    TaskNew {
        prompt: String,
        #[serde(default)]
        title: Option<String>,
    },
    /// Point the chat at task `number`, so the person's next message goes there.
    TaskSwitch { number: u32 },
    /// Close and remove one or more subtasks by number (never task 1, main).
    TaskClose { numbers: Vec<u32> },
    /// Change this task's working directory (starts a fresh session), once
    /// the running turn ends.
    Cd { path: String },
    /// Sessions started outside this service that this task could take
    /// over: of every agent, or of the one `agent` names.
    ResumeList {
        #[serde(default)]
        agent: String,
    },
    /// Take one over — `[agent] last`, a number from the list, or the start
    /// of an id — in its own directory, once the running turn ends.
    Resume {
        #[serde(default)]
        session: String,
    },
    /// A takeover already looked up, waiting for the running turn to end.
    /// The service's own, never on the wire: by the time the turn ends,
    /// "last" may name another session.
    #[serde(skip)]
    TakeOver {
        agent: String,
        id: String,
        cwd: String,
        title: String,
    },
    /// The agents this machine can run, and which of them can ask first.
    AgentList,
    /// Switch this task's agent, once the running turn ends.
    Agent { name: String },
    /// Hand this task to another agent with its history, once the running
    /// turn ends.
    Handoff {
        agent: String,
        #[serde(default)]
        words: String,
    },
    /// Report the active model and available models for this task.
    ModelReport,
    /// Switch this task's model (`None` resets to default), once the running
    /// turn ends.
    Model {
        #[serde(default)]
        name: Option<String>,
    },
    /// Report the active effort level and available levels for this task.
    EffortReport,
    /// Switch this task's reasoning/thinking effort level (`None` resets to
    /// default), once the running turn ends.
    Effort {
        #[serde(default)]
        level: Option<String>,
    },
    /// Say something in this task's chat now, or send a file with `text` as
    /// its caption. For news mid-turn, or from a job that outlives the turn.
    Send {
        #[serde(default)]
        text: String,
        #[serde(default)]
        file: Option<String>,
    },
    /// Persist a scheduled prompt owned by `omatether` so it survives service
    /// and agent restarts (auto-resuming the session when due).
    ScheduleAdd {
        #[serde(default)]
        after: Option<String>,
        #[serde(default)]
        at: Option<String>,
        #[serde(default)]
        cron: Option<String>,
        #[serde(default)]
        max_runs: Option<u32>,
        #[serde(default)]
        misfire_secs: Option<i64>,
        prompt: String,
    },
    /// List active scheduled jobs for this chat.
    ScheduleList,
    /// Cancel one or more active scheduled jobs by id, or all of this chat's.
    ScheduleCancel {
        #[serde(default)]
        ids: Vec<i64>,
        #[serde(default)]
        all: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub thread: String,
    #[serde(flatten)]
    pub op: Op,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Reply {
    pub ok: bool,
    pub text: String,
}

impl Reply {
    pub fn ok(text: impl Into<String>) -> Self {
        Self {
            ok: true,
            text: text.into(),
        }
    }

    pub fn err(text: impl Into<String>) -> Self {
        Self {
            ok: false,
            text: text.into(),
        }
    }
}

/// What the core receives: the request, and where its answer goes.
pub type Call = (Request, oneshot::Sender<Reply>);

/// Where a `serve` using `state_dir` listens: a Unix domain socket on Unix,
/// or a deterministic local Named Pipe on Windows.
pub fn socket_path(state_dir: &Path) -> PathBuf {
    #[cfg(unix)]
    {
        state_dir.join("ctl.sock")
    }
    #[cfg(windows)]
    {
        let norm = state_dir
            .canonicalize()
            .unwrap_or_else(|_| state_dir.to_path_buf());
        let key = norm.to_string_lossy().to_ascii_lowercase();
        let digest = ring::digest::digest(&ring::digest::SHA256, key.as_bytes());
        let hex: String = digest.as_ref()[..12]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        PathBuf::from(format!(r"\\.\pipe\omatether-{hex}"))
    }
}

/// Bind the socket and hand each request to the core.
///
/// A socket file left by a `serve` that died is removed; one that still
/// answers means another `serve` owns this state directory, which is refused
/// rather than stolen.
#[cfg(unix)]
pub fn listen(path: &Path) -> Result<mpsc::Receiver<Call>> {
    use anyhow::bail;
    use std::os::unix::fs::PermissionsExt as _;

    if path.exists() {
        if std::os::unix::net::UnixStream::connect(path).is_ok() {
            bail!(
                "{} is in use — another omatether serve is running on this state",
                path.display()
            );
        }
        std::fs::remove_file(path).with_context(|| format!("removing stale {}", path.display()))?;
    }
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let listener = tokio::net::UnixListener::bind(path)
        .with_context(|| format!("binding {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;

    let (tx, rx) = mpsc::channel::<Call>(16);
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let tx = tx.clone();
                    tokio::spawn(async move {
                        if let Err(e) = serve_one(stream, tx).await {
                            tracing::warn!(target: "omatether::control", "{e:#}");
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!(target: "omatether::control", "accept: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });
    Ok(rx)
}

#[cfg(windows)]
pub fn listen(path: &Path) -> Result<mpsc::Receiver<Call>> {
    use tokio::net::windows::named_pipe::ServerOptions;

    let mut server = ServerOptions::new()
        .first_pipe_instance(true)
        .reject_remote_clients(true)
        .create(path)
        .with_context(|| {
            format!(
                "{} is in use — another omatether serve is running on this state",
                path.display()
            )
        })?;

    let pipe_name = path.to_path_buf();
    let (tx, rx) = mpsc::channel::<Call>(16);
    tokio::spawn(async move {
        loop {
            if let Err(e) = server.connect().await {
                tracing::warn!(target: "omatether::control", "accept: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            let next = match ServerOptions::new()
                .first_pipe_instance(false)
                .reject_remote_clients(true)
                .create(&pipe_name)
            {
                Ok(next) => next,
                Err(e) => {
                    tracing::warn!(target: "omatether::control", "next pipe: {e}");
                    break;
                }
            };
            let connected = std::mem::replace(&mut server, next);
            let tx = tx.clone();
            tokio::spawn(async move {
                if let Err(e) = serve_one(connected, tx).await {
                    tracing::warn!(target: "omatether::control", "{e:#}");
                }
            });
        }
    });
    Ok(rx)
}

async fn serve_one<S>(stream: S, core: mpsc::Sender<Call>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (read, mut write) = tokio::io::split(stream);
    let mut line = String::new();
    BufReader::new(read.take(MAX_REQUEST))
        .read_line(&mut line)
        .await?;
    let reply = match serde_json::from_str::<Request>(line.trim()) {
        Err(e) => Reply::err(format!("bad request: {e}")),
        Ok(request) => {
            tracing::info!(target: "omatether::control", thread = %request.thread, op = ?request.op, "control");
            let (answer, answered) = oneshot::channel();
            if core.send((request, answer)).await.is_err() {
                Reply::err("omatether is shutting down")
            } else {
                match tokio::time::timeout(REPLY_TIMEOUT, answered).await {
                    Ok(Ok(reply)) => reply,
                    Ok(Err(_)) => Reply::err("omatether dropped the request"),
                    Err(_) => Reply::err("omatether did not answer in time"),
                }
            }
        }
    };
    let mut out = serde_json::to_string(&reply)?;
    out.push('\n');
    write.write_all(out.as_bytes()).await?;
    write.flush().await?;
    Ok(())
}

/// Which thread and which `serve` the CLI is talking to: `--thread`, else
/// `OMATETHER_THREAD`; `OMATETHER_CTL`, else the default `serve`'s socket.
pub fn target(thread: Option<String>, default_socket: PathBuf) -> Result<(String, PathBuf)> {
    let thread = thread
        .or_else(|| std::env::var(THREAD_VAR).ok())
        .filter(|t| !t.is_empty())
        .with_context(|| {
            format!(
                "no thread: {THREAD_VAR} is not set. This command is for an agent that \
                 omatether started; from a terminal, pass --thread <key>."
            )
        })?;
    let socket = std::env::var_os(SOCKET_VAR)
        .map(PathBuf::from)
        .unwrap_or(default_socket);
    Ok((thread, socket))
}

/// The CLI side: one request, one answer.
#[cfg(unix)]
pub fn call(socket: &Path, thread: String, op: Op) -> Result<Reply> {
    use std::io::{BufRead as _, Write as _};

    let mut stream = std::os::unix::net::UnixStream::connect(socket).with_context(|| {
        format!(
            "cannot reach omatether at {} — is `omatether serve` running?",
            socket.display()
        )
    })?;
    stream.set_read_timeout(Some(REPLY_TIMEOUT + Duration::from_secs(5)))?;
    let mut line = serde_json::to_string(&Request { thread, op })?;
    line.push('\n');
    stream.write_all(line.as_bytes())?;

    let mut answer = String::new();
    std::io::BufReader::new(stream).read_line(&mut answer)?;
    serde_json::from_str(answer.trim()).context("omatether answered with something unreadable")
}

#[cfg(windows)]
pub fn call(socket: &Path, thread: String, op: Op) -> Result<Reply> {
    use std::io::{BufRead as _, Write as _};

    const ERROR_PIPE_BUSY: i32 = 231;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
        match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(socket)
        {
            Ok(file) => break file,
            Err(e)
                if e.raw_os_error() == Some(ERROR_PIPE_BUSY)
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!(
                        "cannot reach omatether at {} — is `omatether serve` running?",
                        socket.display()
                    )
                });
            }
        }
    };
    let mut line = serde_json::to_string(&Request { thread, op })?;
    line.push('\n');
    stream.write_all(line.as_bytes())?;
    stream.flush()?;

    let mut answer = String::new();
    std::io::BufReader::new(stream).read_line(&mut answer)?;
    serde_json::from_str(answer.trim()).context("omatether answered with something unreadable")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_are_flat_json() {
        let request: Request = serde_json::from_str(
            r#"{"thread":"telegram:1","op":"task_new","prompt":"fix the build"}"#,
        )
        .unwrap();
        assert_eq!(request.thread, "telegram:1");
        assert_eq!(
            request.op,
            Op::TaskNew {
                prompt: "fix the build".into(),
                title: None
            }
        );

        let cd: Request =
            serde_json::from_str(r#"{"thread":"telegram:1","op":"cd","path":"/tmp"}"#).unwrap();
        assert_eq!(
            cd.op,
            Op::Cd {
                path: "/tmp".into()
            }
        );

        let model: Request =
            serde_json::from_str(r#"{"thread":"telegram:1","op":"model","name":"opus"}"#).unwrap();
        assert_eq!(
            model.op,
            Op::Model {
                name: Some("opus".into())
            }
        );
        let model_reset: Request =
            serde_json::from_str(r#"{"thread":"telegram:1","op":"model"}"#).unwrap();
        assert_eq!(model_reset.op, Op::Model { name: None });
        let effort: Request =
            serde_json::from_str(r#"{"thread":"telegram:1","op":"effort","level":"high"}"#)
                .unwrap();
        assert_eq!(
            effort.op,
            Op::Effort {
                level: Some("high".into())
            }
        );
        let effort_report: Request =
            serde_json::from_str(r#"{"thread":"telegram:1","op":"effort_report"}"#).unwrap();
        assert_eq!(effort_report.op, Op::EffortReport);
    }

    #[test]
    fn nothing_that_approves_tools_parses() {
        for op in ["auto", "allow", "deny", "new"] {
            let line = format!(r#"{{"thread":"telegram:1","op":"{op}"}}"#);
            assert!(serde_json::from_str::<Request>(&line).is_err(), "{op}");
        }
    }

    #[tokio::test]
    async fn a_request_round_trips_through_the_socket() {
        let dir = std::env::temp_dir().join(format!("omatether-ctl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = socket_path(&dir);
        let mut calls = listen(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        tokio::spawn(async move {
            let (request, answer) = calls.recv().await.unwrap();
            assert_eq!(request.op, Op::TaskList);
            answer
                .send(Reply::ok(format!("for {}", request.thread)))
                .unwrap();
        });
        let socket = path.clone();
        let reply =
            tokio::task::spawn_blocking(move || call(&socket, "telegram:7".into(), Op::TaskList))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(reply, Reply::ok("for telegram:7"));

        // A second serve on the same state is refused while this one answers.
        assert!(listen(&path).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }
}
