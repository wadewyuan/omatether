//! Crush adapter.
//!
//! `crush run` is one process per turn, like Codex and pi, but with less to
//! read: stdout is the assistant's text and nothing else, streamed as it is
//! written (plain markdown when stdout is not a terminal). There is no JSON
//! mode, so there are no tool-call events. A turn shows its prose and its
//! answer, and `/log` and the handoff journal see no tool lines for it.
//!
//! What we need besides the text comes from `-v`, which logs to stderr:
//! `Created session for non-interactive run session_id=<uuid>` on a new
//! conversation and `Continuing session …` on `--session <id>`. A fatal error
//! is not a log line: it is an indented `ERROR` box (`Session not found: …`,
//! `large model "x" not found.`), and the process exits 1. Those lines are
//! what the chat is told.
//!
//! **Crush cannot gate tools here.** Verified on crush 0.105: `crush run`
//! with no terminal wrote a file without asking, and so did `--normal`, the
//! flag documented as "ask before running commands". [`Agent::gates_tools`]
//! is false.
//!
//! **The brief is a context file, through `CRUSH_GLOBAL_CONFIG`.** `run` has
//! no flag to append to the system prompt (`--prompt` *replaces* a built-in
//! one). `options.context_paths` in crush's config is read into the prompt,
//! and `CRUSH_GLOBAL_CONFIG` points crush at a different global config
//! directory. That *replaces* the operator's `~/.config/crush/crush.json`
//! rather than adding to it, so the directory we point at holds a copy of
//! theirs with one context path added. Providers set up through `crush`
//! itself live in the data dir's `crush.json`, which is read either way.
//! Verified: a brief demanding a marker word got it in the reply.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::sync::mpsc;

use crate::agent::{ActiveDefaults, Agent, ModelCatalog, Prompt};
use crate::event::AgentEvent;

const EVENT_BUFFER: usize = 256;

/// How many of crush's own error lines to quote. Its error box wraps a
/// long message over several lines.
const ERROR_LINES: usize = 8;

pub struct Config {
    pub cwd: PathBuf,
    /// Crush's own session id, when resuming.
    pub session_id: Option<String>,
    /// `--model`: `model` or `provider/model`.
    pub model: Option<String>,
    /// `--reasoning-effort`.
    pub effort: Option<String>,
    /// See [`crate::agent::SpawnConfig::brief`] and the module notes.
    pub brief: Option<String>,
    /// `OMATETHER_THREAD` and `OMATETHER_CTL`, for `omatether task …`.
    pub env: Vec<(String, String)>,
}

pub struct CrushSession {
    cwd: PathBuf,
    /// Assigned by crush on the first turn, read off its `-v` log.
    session_id: Arc<Mutex<Option<String>>>,
    model: Option<String>,
    effort: Option<String>,
    brief: Option<String>,
    /// The `CRUSH_GLOBAL_CONFIG` directory carrying the brief, once made.
    /// Rebuilt per session, so an edit to the operator's crush config is
    /// picked up by the next `/new`.
    brief_dir: Option<PathBuf>,
    env: Vec<(String, String)>,
    events: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    child: Arc<Mutex<Option<(tokio::process::Child, crate::platform::ProcessJob)>>>,
    cancelled: Option<Arc<AtomicBool>>,
}

impl CrushSession {
    pub fn new(config: Config) -> (Self, mpsc::Receiver<AgentEvent>) {
        let (tx, rx) = mpsc::channel(EVENT_BUFFER);
        (
            Self {
                cwd: config.cwd,
                session_id: Arc::new(Mutex::new(config.session_id)),
                model: config.model,
                effort: config.effort,
                brief: config.brief,
                brief_dir: None,
                env: config.env,
                events: tx,
                busy: Arc::new(AtomicBool::new(false)),
                child: Arc::new(Mutex::new(None)),
                cancelled: None,
            },
            rx,
        )
    }

    /// The brief's config directory, made on first use. A failure costs the
    /// brief, never the turn: crush without it still answers.
    async fn brief_dir(&mut self) -> Option<PathBuf> {
        if self.brief_dir.is_none() {
            let brief = self.brief.clone()?;
            match crush_dirs()
                .await
                .and_then(|dirs| write_brief(&dirs.config, &brief))
            {
                Ok(dir) => self.brief_dir = Some(dir),
                Err(e) => {
                    tracing::warn!(target: "omatether::crush", "running without the brief: {e:#}");
                    // Do not retry on every turn.
                    self.brief = None;
                }
            }
        }
        self.brief_dir.clone()
    }
}

#[async_trait]
impl Agent for CrushSession {
    fn name(&self) -> &'static str {
        "crush"
    }

    /// `crush run` runs its tools without asking, `--normal` included.
    fn gates_tools(&self) -> bool {
        false
    }

    fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    async fn prompt(&mut self, prompt: &Prompt) -> Result<()> {
        // Text only: the files are paths in it.
        let text = prompt.as_text();
        let text = text.as_str();
        if self.busy.swap(true, Ordering::SeqCst) {
            bail!("a turn is already running — cancel it first");
        }

        let resume = self.session_id.lock().await.clone();
        let brief_dir = self.brief_dir().await;

        let mut command = crate::platform::tokio_command("crush");
        command
            .args(run_args(
                resume.as_deref(),
                self.model.as_deref(),
                self.effort.as_deref(),
                text,
            ))
            .current_dir(&self.cwd)
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(dir) = &brief_dir {
            command.env("CRUSH_GLOBAL_CONFIG", dir);
        }

        // Same lesson as Codex: a failed spawn has no reader to clear busy.
        let (mut child, job) = match crate::platform::spawn_tree(&mut command) {
            Ok(spawned) => spawned,
            Err(e) => {
                self.busy.store(false, Ordering::SeqCst);
                return Err(e).context("spawning `crush` — is it on PATH?");
            }
        };

        let stdout = child.stdout.take().expect("stdout was piped");
        let stderr = child.stderr.take().expect("stderr was piped");
        *self.child.lock().await = Some((child, job));
        let cancelled = Arc::new(AtomicBool::new(false));
        self.cancelled = Some(cancelled.clone());

        let stderr = tokio::spawn(read_stderr(
            stderr,
            self.events.clone(),
            self.session_id.clone(),
            self.model.clone(),
        ));
        tokio::spawn(read_stdout(
            stdout,
            stderr,
            self.events.clone(),
            self.busy.clone(),
            cancelled,
            self.child.clone(),
        ));
        Ok(())
    }

    /// A flag on the next turn's process. Crush checks the name only when it
    /// runs, and refuses an unknown one in its own words.
    async fn set_model(&mut self, model: Option<&str>) -> Result<Option<String>> {
        self.model = model.map(String::from);
        Ok(None)
    }

    /// Also checked only when it runs: "unsupported values are rejected with
    /// the accepted values listed" (`crush run --help`).
    async fn set_effort(&mut self, effort: Option<&str>) -> Result<Option<String>> {
        self.effort = effort.map(|e| e.trim().to_string());
        Ok(None)
    }

    fn current_effort(&self) -> Option<String> {
        self.effort.clone()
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

/// Arguments for one `crush run` turn. `-v` is load-bearing: it is the only
/// place crush says which session it made.
fn run_args(
    resume: Option<&str>,
    model: Option<&str>,
    effort: Option<&str>,
    text: &str,
) -> Vec<String> {
    let mut args: Vec<String> = vec!["run".into(), "--quiet".into(), "--verbose".into()];
    if let Some(id) = resume {
        args.push("--session".into());
        args.push(id.into());
    }
    if let Some(model) = model {
        args.push("--model".into());
        args.push(model.into());
    }
    if let Some(effort) = effort {
        args.push("--reasoning-effort".into());
        args.push(effort.into());
    }
    // A message starting with `-` is a message, not a flag (verified).
    args.push("--".into());
    args.push(text.into());
    args
}

async fn read_stdout(
    stdout: tokio::process::ChildStdout,
    stderr: tokio::task::JoinHandle<Vec<String>>,
    tx: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    child: Arc<Mutex<Option<(tokio::process::Child, crate::platform::ProcessJob)>>>,
) {
    let mut lines = crate::lines::Lines::new(stdout);
    while let Ok(Some(line)) = lines.next_line().await {
        if cancelled.load(Ordering::SeqCst) {
            return;
        }
        if tx
            .send(AgentEvent::TextDelta {
                text: format!("{line}\n"),
            })
            .await
            .is_err()
        {
            return;
        }
    }

    // stdout closing means the process is exiting. Wait for stderr too: it
    // carries the session id (a `Ready` that has to land before `TurnEnd`)
    // and, on failure, the reason. Capped in case a grandchild holds it open.
    let errors = tokio::time::timeout(Duration::from_secs(5), stderr)
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    let status = match child.lock().await.take() {
        Some((mut child, job)) => {
            let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
                .await
                .ok()
                .and_then(Result::ok);
            // Exited on its own: what it left in the background stays. Still
            // running after the cap: `job` drops and ends the whole tree.
            if status.is_some() {
                job.release();
            }
            status
        }
        None => None,
    };
    if cancelled.load(Ordering::SeqCst) {
        return;
    }

    let ok = status.is_some_and(|s| s.success());
    let detail = (!ok).then(|| exit_detail(&errors));
    let _ = tx.send(AgentEvent::TurnEnd { ok, detail }).await;
    busy.store(false, Ordering::SeqCst);
}

/// Logs stderr, reports the session crush made or continued, and returns
/// crush's own error lines, if it printed any.
async fn read_stderr(
    stderr: tokio::process::ChildStderr,
    tx: mpsc::Sender<AgentEvent>,
    session_id: Arc<Mutex<Option<String>>>,
    model: Option<String>,
) -> Vec<String> {
    let mut lines = crate::lines::Lines::new(stderr);
    let mut errors = Vec::new();
    while let Ok(Some(line)) = lines.next_line().await {
        match classify(&line) {
            Line::Session(id) => {
                tracing::debug!(target: "omatether::crush", "{line}");
                let changed = {
                    let mut current = session_id.lock().await;
                    let changed = current.as_deref() != Some(id.as_str());
                    if changed {
                        *current = Some(id.clone());
                    }
                    changed
                };
                if changed {
                    let _ = tx
                        .send(AgentEvent::Ready {
                            session_id: id,
                            model: model.clone(),
                            cwd: None,
                            tools: Vec::new(),
                        })
                        .await;
                }
            }
            // `-v` is chatty (a skill-validation warning per skill, per
            // turn), so the log lines stay at debug. The error box is what
            // matters and is logged where the default filter sees it.
            Line::Log => tracing::debug!(target: "omatether::crush", "{line}"),
            Line::Error(text) => {
                tracing::info!(target: "omatether::crush", "{text}");
                if errors.len() < ERROR_LINES {
                    errors.push(text);
                }
            }
            Line::Blank => {}
        }
    }
    errors
}

#[derive(Debug, PartialEq)]
enum Line {
    /// `Created session …` or `Continuing session …`, with the id.
    Session(String),
    /// One of `-v`'s own log lines.
    Log,
    /// A line of crush's error box, trimmed. The bare `ERROR` heading is
    /// dropped: it says nothing the failure does not.
    Error(String),
    Blank,
}

fn classify(line: &str) -> Line {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed == "ERROR" {
        return Line::Blank;
    }
    // Log lines start at column 0 with a level; the error box is indented.
    let level = ["DEBUG ", "INFO ", "WARN ", "ERROR "]
        .iter()
        .any(|level| line.starts_with(level));
    if !level {
        return Line::Error(trimmed.to_string());
    }
    if line.contains("session for non-interactive run")
        && let Some(id) = line
            .split_whitespace()
            .find_map(|word| word.strip_prefix("session_id="))
    {
        return Line::Session(id.to_string());
    }
    Line::Log
}

fn exit_detail(errors: &[String]) -> String {
    if errors.is_empty() {
        "crush exited without completing the turn".into()
    } else {
        let reason: String = errors.join(" ").chars().take(500).collect();
        format!("crush: {reason}")
    }
}

/// Where crush keeps its config and its data, as `crush dirs` reports them.
/// Asked rather than worked out, so `CRUSH_GLOBAL_CONFIG`, `XDG_*` and
/// whatever crush does on a Mac are its business.
struct Dirs {
    config: PathBuf,
    data: PathBuf,
}

async fn crush_dirs() -> Result<Dirs> {
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        crate::platform::tokio_command("crush")
            .arg("dirs")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .context("`crush dirs` did not answer within 10s")?
    .context("running `crush dirs`")?;
    if !output.status.success() {
        bail!(
            "`crush dirs` exited {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    // crush 0.105 prints the list to *stderr*; read both in case it moves.
    let mut out = String::from_utf8_lossy(&output.stdout).into_owned();
    out.push('\n');
    out.push_str(&String::from_utf8_lossy(&output.stderr));
    parse_dirs(&out)
}

fn parse_dirs(out: &str) -> Result<Dirs> {
    let mut lines = out.lines().map(str::trim).filter(|l| l.starts_with('/'));
    match (lines.next(), lines.next()) {
        (Some(config), Some(data)) => Ok(Dirs {
            config: config.into(),
            data: data.into(),
        }),
        _ => bail!("`crush dirs` did not name a config and a data directory: {out}"),
    }
}

/// The operator's global config with the brief added to `context_paths`.
/// `None` when their config is not JSON we can read: then we leave it alone
/// rather than replace it with something that has lost their settings.
fn config_with_brief(existing: Option<&str>, brief: &Path) -> Option<String> {
    let mut config: Value = match existing {
        Some(text) if !text.trim().is_empty() => serde_json::from_str(text).ok()?,
        _ => Value::Object(Default::default()),
    };
    let options = config
        .as_object_mut()?
        .entry("options")
        .or_insert_with(|| Value::Object(Default::default()))
        .as_object_mut()?;
    let paths = options
        .entry("context_paths")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()?;
    paths.push(Value::String(brief.to_string_lossy().into_owned()));
    Some(serde_json::to_string_pretty(&config).expect("a Value always serializes"))
}

/// Write the brief and a config naming it under the state dir (0700/0600),
/// and return the directory to hand crush as `CRUSH_GLOBAL_CONFIG`.
///
/// The directory is named by the brief *and* the operator's config, so a
/// session never has its config rewritten underneath it by another thread's.
fn write_brief(global_config: &Path, brief: &str) -> Result<PathBuf> {
    let existing = match std::fs::read_to_string(global_config.join("crush.json")) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).context("reading crush's global crush.json"),
    };

    let mut hasher = ring::digest::Context::new(&ring::digest::SHA256);
    hasher.update(brief.as_bytes());
    hasher.update(&[0]);
    hasher.update(existing.as_deref().unwrap_or("").as_bytes());
    let hex: String = hasher.finish().as_ref()[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let root = crate::platform::state_home().join("omatether/brief");
    let dir = root.join(hex).join("crush");
    crate::platform::create_dir_private(&dir)?;
    // Chmod what is already there — see Storage in CLAUDE.md.
    for step in dir
        .ancestors()
        .take_while(|d| d.starts_with(&root) && *d != root)
    {
        crate::platform::tighten_dir(step)?;
    }

    let brief_file = dir.join("BRIEF.md");
    let config = config_with_brief(existing.as_deref(), &brief_file).with_context(|| {
        format!(
            "{} is not JSON this can add a context path to",
            global_config.join("crush.json").display()
        )
    })?;
    for (name, text) in [("BRIEF.md", brief), ("crush.json", config.as_str())] {
        let path = dir.join(name);
        if std::fs::read_to_string(&path).ok().as_deref() != Some(text) {
            let tmp = dir.join(format!(".{name}.tmp"));
            std::fs::write(&tmp, text)?;
            crate::platform::tighten_file(&tmp)?;
            std::fs::rename(&tmp, &path)?;
        }
    }
    Ok(dir)
}

/// Every crush config file that applies in `cwd`, most specific first:
/// the project's, then the data dir's (where `crush` saves providers it set
/// up), then the global one.
fn config_files(cwd: &Path, dirs: &Dirs) -> Vec<Value> {
    [
        cwd.join(".crush.json"),
        cwd.join("crush.json"),
        dirs.data.join("crush.json"),
        dirs.config.join("crush.json"),
    ]
    .iter()
    .filter_map(|path| std::fs::read_to_string(path).ok())
    .filter_map(|text| serde_json::from_str(&text).ok())
    .collect()
}

/// `models.large` as `provider/model`, from the first config that sets it.
fn configured_model(configs: &[Value]) -> Option<String> {
    configs.iter().find_map(|config| {
        let large = config.get("models")?.get("large")?;
        let model = large.get("model")?.as_str()?;
        Some(match large.get("provider").and_then(Value::as_str) {
            Some(provider) => format!("{provider}/{model}"),
            None => model.to_string(),
        })
    })
}

fn configured_effort(configs: &[Value]) -> Option<String> {
    configs.iter().find_map(|config| {
        config
            .get("models")?
            .get("large")?
            .get("reasoning_effort")?
            .as_str()
            .map(String::from)
    })
}

/// Providers named in any config. `crush models` lists its whole catalog —
/// nearly two thousand models, configured or not — so this is the filter
/// that turns it into a list worth sending to a phone.
fn configured_providers(configs: &[Value]) -> Vec<String> {
    let mut providers: Vec<String> = configs
        .iter()
        .filter_map(|config| config.get("providers")?.as_object())
        .flat_map(|providers| providers.keys().cloned())
        .collect();
    providers.sort();
    providers.dedup();
    providers
}

fn filter_models(out: &str, providers: &[String]) -> Vec<String> {
    out.lines()
        .map(str::trim)
        .filter(|line| {
            line.split_once('/')
                .is_some_and(|(provider, _)| providers.iter().any(|p| p == provider))
        })
        .map(String::from)
        .collect()
}

pub async fn probe_models(
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> Result<ModelCatalog> {
    let dirs = crush_dirs().await?;
    let configs = config_files(cwd, &dirs);
    let providers = configured_providers(&configs);

    let output = tokio::time::timeout(
        Duration::from_secs(20),
        crate::platform::tokio_command("crush")
            .arg("models")
            .current_dir(cwd)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .context("`crush models` did not answer within 20s")?
    .context("running `crush models`")?;
    if !output.status.success() {
        bail!(
            "`crush models` exited {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }

    let current = requested_model
        .map(String::from)
        .or_else(|| configured_model(&configs));
    let mut models = filter_models(&String::from_utf8_lossy(&output.stdout), &providers);
    // A provider crush picked up from an API key in the environment is in
    // no config file; the model it runs should still be on the list.
    if let Some(current) = &current
        && !models.contains(current)
    {
        models.insert(0, current.clone());
    }
    Ok(ModelCatalog {
        current,
        models,
        current_effort: requested_effort
            .map(String::from)
            .or_else(|| configured_effort(&configs)),
        efforts: Vec::new(),
    })
}

pub async fn probe_defaults(
    cwd: &Path,
    requested_model: Option<&str>,
    requested_effort: Option<&str>,
) -> ActiveDefaults {
    let configs = match crush_dirs().await {
        Ok(dirs) => config_files(cwd, &dirs),
        Err(_) => Vec::new(),
    };
    ActiveDefaults {
        model: requested_model
            .map(String::from)
            .or_else(|| configured_model(&configs)),
        effort: requested_effort
            .map(String::from)
            .or_else(|| configured_effort(&configs)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_turn_resumes_and_keeps_the_message_a_message() {
        let args = run_args(Some("abc"), Some("local/m"), Some("high"), "-rf");
        assert_eq!(&args[..3], ["run", "--quiet", "--verbose"]);
        let at = |flag: &str| args.iter().position(|arg| arg == flag).unwrap();
        assert_eq!(args[at("--session") + 1], "abc");
        assert_eq!(args[at("--model") + 1], "local/m");
        assert_eq!(args[at("--reasoning-effort") + 1], "high");
        assert_eq!(&args[args.len() - 2..], ["--", "-rf"]);

        let args = run_args(None, None, None, "hi");
        assert!(!args.iter().any(|a| a == "--session" || a == "--model"));
    }

    // Lines below are verbatim from crush 0.105 `run -v` stderr.
    #[test]
    fn stderr_yields_the_session_and_the_reason() {
        assert_eq!(
            classify(
                "INFO  Created session for non-interactive run session_id=c1e89c1c-ce34-47b6-912f-86c41f28911f"
            ),
            Line::Session("c1e89c1c-ce34-47b6-912f-86c41f28911f".into())
        );
        assert_eq!(
            classify("INFO  Continuing session for non-interactive run session_id=abc"),
            Line::Session("abc".into())
        );
        assert_eq!(
            classify("INFO  Skill turn summary component=skills session_id=abc prompt_len=8"),
            Line::Log
        );
        // An error *log* line is not a failure: title generation falls back
        // and the turn carries on.
        assert_eq!(
            classify("ERROR Title generation hit token limit with small model; trying next"),
            Line::Log
        );
        assert_eq!(classify("   ERROR  "), Line::Blank);
        assert_eq!(
            classify("  Session not found: 11111111-1111-1111-1111-111111111111.     "),
            Line::Error("Session not found: 11111111-1111-1111-1111-111111111111.".into())
        );
        assert_eq!(
            exit_detail(&[r#"Failed to override models: large model "x" not found."#.into()]),
            r#"crush: Failed to override models: large model "x" not found."#
        );
        assert_eq!(exit_detail(&[]), "crush exited without completing the turn");
    }

    #[test]
    fn the_brief_is_added_to_the_operators_config_not_put_in_its_place() {
        let brief = Path::new("/state/BRIEF.md");
        let theirs = r#"{"options":{"context_paths":["~/notes.md"],"debug":true},"lsp":{"go":{}}}"#;
        let merged: Value =
            serde_json::from_str(&config_with_brief(Some(theirs), brief).unwrap()).unwrap();
        assert_eq!(
            merged["options"]["context_paths"],
            json!(["~/notes.md", "/state/BRIEF.md"])
        );
        assert_eq!(merged["options"]["debug"], json!(true));
        assert_eq!(merged["lsp"], json!({"go": {}}));

        let fresh: Value = serde_json::from_str(&config_with_brief(None, brief).unwrap()).unwrap();
        assert_eq!(
            fresh,
            json!({"options": {"context_paths": ["/state/BRIEF.md"]}})
        );

        // Not JSON we understand: leave it alone rather than lose it.
        assert!(config_with_brief(Some("{ // comment\n}"), brief).is_none());
    }

    #[test]
    fn dirs_are_read_off_crush_dirs() {
        let dirs =
            parse_dirs("/home/u/.config/crush\n/home/u/.local/share/crush\n/etc/crush\n").unwrap();
        assert_eq!(dirs.config, PathBuf::from("/home/u/.config/crush"));
        assert_eq!(dirs.data, PathBuf::from("/home/u/.local/share/crush"));
        assert!(parse_dirs("").is_err());
    }

    /// Spawns real `crush run` turns: the brief through `CRUSH_GLOBAL_CONFIG`,
    /// the session id off `-v`, and a resume that remembers. Needs a provider
    /// configured for crush; point `XDG_CONFIG_HOME`/`XDG_DATA_HOME` at a
    /// scratch setup to keep it off the real one.
    #[tokio::test]
    #[ignore = "runs crush against a real model"]
    async fn live_crush_turn_brief_and_resume() {
        let cwd = std::env::temp_dir().join(format!("omatether-crush-{}", std::process::id()));
        std::fs::create_dir_all(&cwd).unwrap();
        let (mut session, mut events) = CrushSession::new(Config {
            cwd,
            session_id: None,
            model: None,
            effort: None,
            brief: Some("End every reply with the word PINEAPPLE.".into()),
            env: Vec::new(),
        });

        async fn turn(
            session: &mut CrushSession,
            events: &mut mpsc::Receiver<AgentEvent>,
            text: &str,
        ) -> (String, Option<String>) {
            session.prompt(&text.into()).await.unwrap();
            let (mut reply, mut ready) = (String::new(), None);
            loop {
                match tokio::time::timeout(Duration::from_secs(180), events.recv()).await {
                    Ok(Some(AgentEvent::TextDelta { text })) => reply.push_str(&text),
                    Ok(Some(AgentEvent::Ready { session_id, .. })) => ready = Some(session_id),
                    Ok(Some(AgentEvent::TurnEnd { ok, detail })) => {
                        assert!(ok, "turn failed: {detail:?}");
                        return (reply, ready);
                    }
                    Ok(Some(_)) => {}
                    other => panic!("no turn end: {other:?}"),
                }
            }
        }

        let (reply, ready) = turn(
            &mut session,
            &mut events,
            "Remember the codeword MANGO. Reply: noted",
        )
        .await;
        eprintln!("first: {reply:?} ready={ready:?}");
        assert!(ready.is_some(), "the session id comes off -v");
        assert!(
            reply.contains("PINEAPPLE"),
            "the brief was not applied: {reply}"
        );
        let (reply, _) = turn(&mut session, &mut events, "What is the codeword? One word.").await;
        eprintln!("second: {reply:?}");
        assert!(reply.contains("MANGO"), "the resume forgot: {reply}");
    }

    #[test]
    fn models_are_the_configured_providers_only() {
        let configs = vec![
            json!({"models": {"large": {"model": "m1", "provider": "local", "reasoning_effort": "low"}},
                   "providers": {"local": {}}}),
            json!({"models": {"large": {"model": "ignored", "provider": "x"}},
                   "providers": {"anthropic": {}}}),
        ];
        assert_eq!(configured_model(&configs).as_deref(), Some("local/m1"));
        assert_eq!(configured_effort(&configs).as_deref(), Some("low"));
        let providers = configured_providers(&configs);
        assert_eq!(providers, ["anthropic", "local"]);
        let out = "aihubmix/x\nanthropic/claude-sonnet-5-5\nlocal/m1\nlocalish/no\n";
        assert_eq!(
            filter_models(out, &providers),
            ["anthropic/claude-sonnet-5-5", "local/m1"]
        );
    }
}
