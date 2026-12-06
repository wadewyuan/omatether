//! The fallback tier: any agent, in a detached tmux session.
//!
//! Several of the agents Omarchy can launch have no structured output mode,
//! so there is nothing to stream and no way to gate a tool. What they do have
//! is a terminal interface, and `omarchy-agent --inline` execs the agent
//! directly rather than opening a window — so it runs fine under tmux with no
//! compositor in sight.
//!
//! This makes `/agent pi` mean something honest: the agent starts, works, and
//! you take over at a real terminal when you get back. The reply is the tmux
//! session, not a chat message.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use tokio::process::Command;
use tokio::sync::mpsc;

use crate::agent::Agent;
use crate::event::AgentEvent;

pub struct Config {
    pub agent: &'static str,
    pub cwd: PathBuf,
    /// Used to name the tmux session, so it can be found again.
    pub label: String,
    /// Set in the session with `new-session -e`: a tmux server's sessions
    /// take the server's environment, not the client's.
    pub env: Vec<(String, String)>,
}

pub struct TmuxSession {
    agent: &'static str,
    cwd: PathBuf,
    session: String,
    env: Vec<(String, String)>,
    events: mpsc::Sender<AgentEvent>,
    busy: Arc<AtomicBool>,
}

impl TmuxSession {
    pub fn new(config: Config) -> (Self, mpsc::Receiver<AgentEvent>) {
        let (tx, rx) = mpsc::channel(32);
        (
            Self {
                agent: config.agent,
                cwd: config.cwd,
                session: session_name(&config.label),
                env: config.env,
                events: tx,
                busy: Arc::new(AtomicBool::new(false)),
            },
            rx,
        )
    }

    /// The line to type at a terminal to take over.
    pub fn attach_command(&self) -> String {
        format!("tmux attach -t {}", self.session)
    }

    async fn tmux(&self, args: &[&str]) -> Result<std::process::Output> {
        Command::new("tmux")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .await
            .context("running tmux — is it installed?")
    }

    async fn session_exists(&self) -> bool {
        self.tmux(&["has-session", "-t", &self.session])
            .await
            .map(|output| output.status.success())
            .unwrap_or(false)
    }
}

#[async_trait]
impl Agent for TmuxSession {
    fn name(&self) -> &'static str {
        self.agent
    }

    /// Nothing to gate: the agent runs with its own auto-approval flags and
    /// never asks anyone.
    fn gates_tools(&self) -> bool {
        false
    }

    /// No structured output, so nothing arrives progressively.
    fn streams(&self) -> bool {
        false
    }

    fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }

    /// This tier launches through `omarchy-agent`, which takes `--inline`,
    /// `--pick` and `--prompt` and exits on anything else. Building the command
    /// line here instead would mean copying its table of per-agent
    /// auto-approve flags, which is exactly the knowledge worth not owning a
    /// second copy of.
    async fn set_model(&mut self, _model: Option<&str>) -> Result<Option<String>> {
        bail!(
            "{} runs through omarchy-agent, which takes no model — \
             set it in {}'s own config, or /attach and change it there",
            self.agent,
            self.agent
        )
    }

    async fn prompt(&mut self, text: &str) -> Result<()> {
        if self.session_exists().await {
            // Feed an existing session instead of starting a second one: the
            // agent is sitting at its prompt waiting for exactly this.
            //
            // `-l --` is what makes this type the message rather than perform
            // it. Without `-l`, tmux reads key *names*: a message of exactly
            // `C-c` interrupts the agent instead of asking it about `C-c`, and
            // `Enter`, `Space` and `BSpace` are all real messages someone might
            // send. Without `--`, a message starting with `-` is parsed as
            // flags. Verified against tmux 3.7c: all four arrive as text.
            //
            // The newline stays a separate call, because under `-l` the word
            // "Enter" would be typed rather than submit the line.
            self.tmux(&type_text_args(&self.session, text)).await?;
            self.tmux(&["send-keys", "-t", &self.session, "Enter"])
                .await?;

            let _ = self
                .events
                .send(AgentEvent::Text {
                    text: format!(
                        "Sent to the running {} session.\n\n{}",
                        self.agent,
                        self.attach_command()
                    ),
                })
                .await;
            let _ = self
                .events
                .send(AgentEvent::TurnEnd {
                    ok: true,
                    detail: None,
                })
                .await;
            return Ok(());
        }

        // `--inline` execs the agent rather than opening a terminal window, so
        // there is no compositor to find. Whichever agent is named, its
        // own auto-approve flags are applied by omarchy-agent.
        let mut command = Command::new("tmux");
        command.args(["new-session", "-d"]);
        for (k, v) in &self.env {
            command.arg("-e").arg(format!("{k}={v}"));
        }
        let status = command
            .args([
                "-s",
                &self.session,
                "-c",
                &self.cwd.to_string_lossy(),
                "omarchy-agent",
                "--inline",
                "--prompt",
                text,
            ])
            .stdin(Stdio::null())
            .status()
            .await
            .context("starting a tmux session — is tmux installed?")?;

        if !status.success() {
            bail!("tmux refused to start a session for {}", self.agent);
        }

        self.busy.store(false, Ordering::SeqCst);

        let _ = self
            .events
            .send(AgentEvent::Ready {
                session_id: self.session.clone(),
                model: None,
                cwd: Some(self.cwd.to_string_lossy().to_string()),
                tools: Vec::new(),
            })
            .await;

        // Be explicit that this tier is fire-and-forget. Promising a reply that
        // will never arrive is worse than saying there isn't one.
        let _ = self
            .events
            .send(AgentEvent::Text {
                text: format!(
                    "Started {} in a detached session. It does not stream back — \
                     take over with:\n\n{}",
                    self.agent,
                    self.attach_command()
                ),
            })
            .await;
        let _ = self
            .events
            .send(AgentEvent::TurnEnd {
                ok: true,
                detail: None,
            })
            .await;

        Ok(())
    }

    async fn cancel(&mut self) -> Result<()> {
        // Ctrl-C in the pane rather than killing the session: the agent gets to
        // clean up, and the session stays available to attach to.
        self.tmux(&["send-keys", "-t", &self.session, "C-c"])
            .await
            .ok();
        self.busy.store(false, Ordering::SeqCst);
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        // Deliberately left running. The whole point of this tier is that the
        // work survives to be picked up at a terminal.
        Ok(())
    }
}

/// The tmux invocation that types a message into a live pane as *text*.
///
/// Both flags are load-bearing and neither is obvious, which is why this is a
/// function with a test rather than an inline array.
fn type_text_args<'a>(session: &'a str, text: &'a str) -> [&'a str; 6] {
    ["send-keys", "-t", session, "-l", "--", text]
}

/// tmux session names take neither dots nor colons.
pub fn session_name(label: &str) -> String {
    let cleaned: String = label
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '-' })
        .collect();
    format!("sb-{cleaned}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_names_are_safe_for_tmux() {
        let name = session_name("telegram:-1001234:77");
        assert!(!name.contains(':'), "colons break tmux targets");
        assert!(!name.contains('.'), "dots break tmux targets");
        assert_eq!(name, "sb-telegram--1001234-77");
    }

    #[test]
    fn a_message_is_typed_as_text_not_performed_as_keys() {
        // Verified against tmux 3.7c: without `-l`, `C-c` is not typed but
        // *pressed* — it interrupts the agent the message was meant for, and
        // in the probe that found this it killed the session outright. `Enter`,
        // `Space` and `BSpace` are the same trap, and they are all things a
        // person might reasonably send.
        let args = type_text_args("sb-telegram-5", "C-c");
        assert!(args.contains(&"-l"), "without -l tmux performs key names");

        // A message starting with `-` must not be read as flags, so the text
        // has to come after `--` and stay last.
        let args = type_text_args("sb-telegram-5", "-H hello");
        let separator = args.iter().position(|a| *a == "--").expect("needs --");
        assert_eq!(args[separator + 1], "-H hello");
        assert_eq!(args.len(), separator + 2, "text must be the final argument");
    }

    #[test]
    fn attach_command_names_the_session() {
        let (session, _rx) = TmuxSession::new(Config {
            agent: "pi",
            cwd: PathBuf::from("/tmp"),
            label: "telegram:5".into(),
            env: Vec::new(),
        });
        assert_eq!(session.attach_command(), "tmux attach -t sb-telegram-5");
    }

    #[test]
    fn the_fallback_tier_admits_what_it_cannot_do() {
        let (session, _rx) = TmuxSession::new(Config {
            agent: "pi",
            cwd: PathBuf::from("/tmp"),
            label: "x".into(),
            env: Vec::new(),
        });
        assert!(!session.streams());
        assert!(!session.gates_tools());
        assert_eq!(session.name(), "pi");
    }
}
