//! Drive the coding agent CLIs installed on this machine through one interface.
//!
//! [`agent::spawn`] starts an agent and hands back two halves: an
//! [`agent::Agent`] to write to, and a channel of [`event::AgentEvent`] to
//! read from. The same code runs behind the `omatether` chat bridge, and
//! nothing here needs the bridge: no server, database or chat channel.
//!
//! ```no_run
//! use omatether_runtime::agent::{self, SpawnConfig};
//! use omatether_runtime::event::{AgentEvent, Decision};
//!
//! # async fn run() -> anyhow::Result<()> {
//! let (mut agent, mut events) = agent::spawn(SpawnConfig {
//!     agent: "claude".into(),
//!     cwd: std::env::current_dir()?,
//!     session_id: None,
//!     model: None,
//!     effort: None,
//!     brief: None,
//!     env: Vec::new(),
//! })
//! .await?;
//!
//! agent.prompt(&"What does this repo do?".into()).await?;
//! while let Some(event) = events.recv().await {
//!     match event {
//!         // Keep this: passing it as `session_id` resumes the conversation.
//!         AgentEvent::Ready { session_id, .. } => eprintln!("session {session_id}"),
//!         AgentEvent::TextDelta { text } => print!("{text}"),
//!         // The whole block, which is all some agents send.
//!         AgentEvent::Text { text } => println!("\n{text}"),
//!         // Nothing is approved on your behalf. The turn waits for this.
//!         AgentEvent::PermissionRequest { request_id, .. } => {
//!             agent.decide(&request_id, Decision::deny("not here")).await?;
//!         }
//!         AgentEvent::TurnEnd { .. } => break,
//!         _ => {}
//!     }
//! }
//! agent.shutdown().await?;
//! # Ok(())
//! # }
//! ```
//!
//! What the caller owns: storing session ids, rendering, and every permission
//! decision. What differs between agents is a question to ask
//! ([`agent::gates`], [`agent::Agent::gates_tools`]), not a name to match:
//! codex, pi and crush approve their own tools and never send a
//! [`event::AgentEvent::PermissionRequest`].
//!
//! Agents run in process groups of their own, so a Ctrl-C in the caller's
//! terminal does not reach them. Call [`agent::Agent::shutdown`], or drop the
//! agent, before exiting.
//!
//! `SpawnConfig::env` adds variables to the ones this process has. It does not
//! isolate the agent from them.

mod acp;
pub mod agent;
mod claude;
mod codex;
mod crush;
pub mod event;
mod pi;

// Shared with the `omatether` binary, which must not have its own copy: the
// process trees ended on a signal are registered in one static in `platform`.
// Not part of the interface for anyone else.
#[doc(hidden)]
pub mod lines;
#[doc(hidden)]
pub mod platform;
