//! The library as another application sees it: only its public paths, driving
//! a stub `codex` found on the agent's own `PATH`.

use std::path::{Path, PathBuf};

use omatether_runtime::agent::{self, SpawnConfig};
#[cfg(unix)]
use omatether_runtime::event::AgentEvent;

/// A scratch directory that goes away with the test, passed or failed.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "omatether-consumer-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

fn config(agent: &str, cwd: &Path) -> SpawnConfig {
    SpawnConfig {
        agent: agent.into(),
        cwd: cwd.into(),
        session_id: None,
        model: None,
        effort: None,
        brief: None,
        env: Vec::new(),
    }
}

/// One turn, from the prompt to its end: the id `Ready` gave, if it came, and
/// the text.
#[cfg(unix)]
async fn turn(config: SpawnConfig, prompt: &str) -> (Option<String>, String) {
    let (mut agent, mut events) = agent::spawn(config).await.expect("the stub spawns");
    agent.prompt(&prompt.into()).await.expect("the stub runs");

    let (mut id, mut said) = (None, String::new());
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(20), events.recv())
            .await
            .expect("the turn ends")
            .expect("the channel outlives the turn");
        match event {
            AgentEvent::Ready { session_id, .. } => id = Some(session_id),
            AgentEvent::Text { text } => said.push_str(&text),
            AgentEvent::TurnEnd { ok, detail } => {
                assert!(ok, "{detail:?}");
                break;
            }
            other => panic!("the stub never sends {other:?}"),
        }
    }
    agent.shutdown().await.unwrap();
    (id, said)
}

#[cfg(unix)]
#[tokio::test]
async fn a_conversation_is_resumed_by_the_id_it_reported() {
    use std::os::unix::fs::PermissionsExt as _;

    // Answers with how it was started: `fresh`, or `resumed <id>`; then the
    // prompt and a variable from `SpawnConfig::env`.
    const STUB: &str = r#"#!/bin/sh
said=fresh
while [ "$1" != "--" ]; do
  if [ "$1" = resume ]; then said="resumed $2"; shift; fi
  shift
done
echo '{"type":"thread.started","thread_id":"stub-thread-1"}'
echo '{"type":"item.completed","item":{"type":"agent_message","text":"'"$said: $2 ($STUB_EXTRA)"'"}}'
echo '{"type":"turn.completed"}'
"#;

    let scratch = Scratch::new("resume");
    let bin = scratch.0.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let stub = bin.join("codex");
    std::fs::write(&stub, STUB).unwrap();
    std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();

    let stubbed = || SpawnConfig {
        env: vec![
            ("PATH".into(), bin.display().to_string()),
            ("STUB_EXTRA".into(), "extra".into()),
        ],
        ..config("codex", &scratch.0)
    };

    let (id, said) = turn(stubbed(), "hello").await;
    assert_eq!(said, "fresh: hello (extra)");
    let id = id.expect("a new conversation reports its id");
    assert_eq!(id, "stub-thread-1");

    // A new session, as after a restart: the id is all that is carried over.
    let resumed = SpawnConfig {
        session_id: Some(id),
        ..stubbed()
    };
    let (_, said) = turn(resumed, "again").await;
    assert_eq!(said, "resumed stub-thread-1: again (extra)");
}

#[tokio::test]
async fn a_bad_working_directory_fails_before_anything_is_launched() {
    let scratch = Scratch::new("cwd");
    let gone = scratch.0.join("gone");
    let file = scratch.0.join("file");
    std::fs::write(&file, "").unwrap();

    // Every backend, whether or not its CLI is installed here: an error that
    // names the directory, rather than one about PATH, came before the launch.
    for (name, _) in agent::AGENTS {
        for bad in [&gone, &file] {
            let e = agent::spawn(config(name, bad))
                .await
                .err()
                .unwrap_or_else(|| panic!("{name} started in {}", bad.display()))
                .to_string();
            assert!(e.contains("working directory"), "{name}: {e}");
            assert!(e.contains(&bad.display().to_string()), "{name}: {e}");
        }
    }
}
