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
    assert!(brief(Audience::Person, true, false).contains("omatether schedule"));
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
    audience: Audience,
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
            audience: Audience::Person,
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
            audience: Audience::Person,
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
            audience: Audience::Person,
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
            audience: Audience::Person,
        })
    }

    /// MCP's shape: another AI agent calling in, not a person on a phone.
    fn for_agent() -> Arc<Self> {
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
            audience: Audience::Agent,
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
    fn audience(&self) -> Audience {
        self.audience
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
    agent_name: &'static str,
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
    /// The names of the files each prompt carried, so a test can tell the
    /// files reached the agent and not only their lines in the text.
    prompt_files: Arc<std::sync::Mutex<Vec<Vec<String>>>>,
    /// What `accepts_audio` reports.
    audio: bool,
    /// Refuse `prompt` the way a session with a turn in flight does.
    refuse_prompt: bool,
    /// Simulate an in-flight tool call during an unsolicited wakeup.
    active_tools: Arc<std::sync::atomic::AtomicBool>,
    /// Whether this stub session reports itself alive.
    alive: Arc<std::sync::atomic::AtomicBool>,
}

impl StubAgent {
    fn idle() -> Self {
        Self {
            agent_name: "stub",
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
            prompt_files: Arc::new(std::sync::Mutex::new(Vec::new())),
            audio: false,
            refuse_prompt: false,
            active_tools: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            alive: Arc::new(std::sync::atomic::AtomicBool::new(true)),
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
        self.agent_name
    }
    fn gates_tools(&self) -> bool {
        true
    }
    fn is_busy(&self) -> bool {
        self.busy
    }
    fn is_alive(&self) -> bool {
        self.alive.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn has_active_tools(&self) -> bool {
        self.active_tools.load(std::sync::atomic::Ordering::SeqCst)
    }
    async fn prompt(&mut self, prompt: &Prompt) -> Result<()> {
        if self.refuse_prompt {
            anyhow::bail!("a turn is already running — cancel it first");
        }
        self.prompts.lock().unwrap().push(prompt.as_text());
        self.prompt_files
            .lock()
            .unwrap()
            .push(prompt.files.iter().map(|f| f.name.clone()).collect());
        Ok(())
    }
    fn accepts_audio(&self) -> bool {
        self.audio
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
async fn status_shows_a_windows_directory_without_the_verbatim_prefix() {
    let dir = std::env::temp_dir().join(format!("sb-winpath-{}", std::process::id()));
    let channel = CountingChannel::write_only();
    let key = fake_key();
    let mut core = core_with(channel.clone(), &dir);

    let mut state = core.state(&key).unwrap();
    state.cwd = r"\\?\C:\Users\Administrator".into();
    state.model = Some("claude-opus-5".into());
    state.effort = Some("high".into());
    core.store.put(&state).unwrap();

    core.on_status(&key).await.unwrap();
    settle().await;

    let sent = channel.sent.lock().unwrap().clone();
    assert!(
        sent[0].contains(r"dir      C:\Users\Administrator"),
        "{}",
        sent[0]
    );
    assert!(
        !sent[0].contains(r"\\?\") && !sent[0].contains(r"\?\"),
        "prefix leaked: {}",
        sent[0]
    );
    // The stored directory is what the next process is started in.
    assert_eq!(core.state(&key).unwrap().cwd, r"\\?\C:\Users\Administrator");

    core.on_cd(&key, r"\\?\D:\missing").await.unwrap();
    settle().await;
    let sent = channel.sent.lock().unwrap().clone();
    assert!(
        sent.last()
            .unwrap()
            .contains(r"Not a directory: D:\missing"),
        "{}",
        sent.last().unwrap()
    );
    assert_eq!(
        core.state(&key).unwrap().cwd,
        r"\\?\C:\Users\Administrator",
        "a refused /cd must not rewrite the directory"
    );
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
    .expect("words and a file are a prompt")
    .as_text();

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
    .expect("a photo on its own is worth a turn")
    .as_text();
    assert!(prompt.starts_with("[attachment: shot.png"));
}

#[test]
fn plain_text_is_left_exactly_as_it_was() {
    // The common path must not gain a trailing anything.
    assert_eq!(
        compose("run the tests", &[]).unwrap().as_text(),
        "run the tests"
    );
    assert!(compose("   ", &[]).is_none());
}

#[test]
fn a_file_that_did_not_arrive_is_still_named_in_the_prompt() {
    // The person attached it. An answer that never mentions it reads as a
    // reply to a different message — the shape of the bug this replaced.
    let prompt = compose(
        "what is this?",
        &[lost("clip.mov", "it is 48.0 MB, over the limit")],
    )
    .expect("the words alone are still a prompt")
    .as_text();
    assert!(prompt.contains("clip.mov"));
    assert!(prompt.contains("48.0 MB"));
}

#[test]
fn a_message_that_was_only_a_file_that_failed_is_answered_not_asked() {
    // No words and nothing on disk: there is no turn to run, so the reason
    // goes back to the chat rather than to the agent.
    let files = [lost("clip.mov", "it is 48.0 MB, over the limit")];
    assert!(compose("", &files).is_none());

    let note = nothing_arrived(&files);
    assert!(note.contains("clip.mov"), "{note}");
    assert!(note.contains("48.0 MB"), "{note}");
}

#[test]
fn home_is_expanded_only_at_the_start() {
    // Against whatever home this machine has: setting HOME here would race
    // every other test reading the environment.
    let home = crate::platform::home_dir().expect("a home directory");
    assert_eq!(expand_home("~"), home);
    assert_eq!(expand_home("~/src/x"), home.join("src/x"));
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
    assert!(
        channel
            .messages()
            .iter()
            .any(|m| m.contains("Now on [2] login timeout"))
    );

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
    assert!(
        core.store
            .get(&task.with_task(Some("t2".into())).to_string())
            .unwrap()
            .is_none()
    );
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
async fn a_closed_task_leaves_nothing_behind_in_memory() {
    let dir = std::env::temp_dir().join(format!("om-close-forget-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let channel = CountingChannel::write_only();
    let key = fake_key();
    let mut core = core_with(channel.clone(), &dir);
    let task = core.create_task(&key, "second".into()).unwrap();

    // Something in every per-task map an ordinary task touches.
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
    core.queued
        .entry(task.clone())
        .or_default()
        .push_back(QueuedPrompt {
            prompt: "queued".into(),
            record: "queued".into(),
            schedule: None,
        });
    core.idle.insert(task.clone());
    core.wakeups.insert(task.clone(), now);
    core.transcripts.insert(task.clone(), "log".into());
    core.progress_sent.insert(task.clone(), "log".into());
    core.spawned.insert(task.to_string(), task.clone());
    core.deferred
        .entry(task.clone())
        .or_default()
        .push(Op::TaskList);
    core.say(&task, "hello").unwrap();
    assert!(core.titles.contains_key(&task));
    assert!(core.outboxes.contains_key(&task));

    core.remove_task(&task).await.unwrap();

    assert!(!core.held.contains_key(&task));
    assert!(!core.queued.contains_key(&task));
    assert!(!core.idle.contains(&task));
    assert!(!core.wakeups.contains_key(&task));
    assert!(!core.transcripts.contains_key(&task));
    assert!(!core.progress_sent.contains_key(&task));
    assert!(!core.spawned.contains_key(&task.to_string()));
    assert!(!core.deferred.contains_key(&task));
    assert!(!core.titles.contains_key(&task));
    assert!(!core.outboxes.contains_key(&task));
    assert!(!core.threads.contains_key(&task));
    assert!(!core.typing.contains_key(&task));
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
    assert!(
        channel
            .messages()
            .contains(&"tests are running, about ten minutes".to_string())
    );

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
        mr.ok && mr.text.contains("claude-opus-5-5 (medium)") && mr.text.contains("opus, sonnet"),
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

#[tokio::test]
async fn dead_session_is_dropped_when_turn_fails_so_chat_recovers() {
    let dir = std::env::temp_dir().join(format!("om-dead-session-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let channel = CountingChannel::write_only();
    let key = fake_key();
    let mut core = core_with(channel.clone(), &dir);

    let stub = StubAgent::idle();
    let alive = stub.alive.clone();
    core.threads.insert(
        key.clone(),
        Thread {
            session: Box::new(stub),
            renderer: TurnRenderer::new(),
            pending: Some(PendingPermission {
                request_id: "req-1".into(),
                question: "tok-1".into(),
                tool: "Bash".into(),
            }),
            auto: false,
            turn_running: true,
            limited: false,
        },
    );

    // Subprocess exits mid-turn: alive flips false and TurnEnd(ok: false) lands.
    alive.store(false, std::sync::atomic::Ordering::SeqCst);
    core.on_agent_event(
        &key,
        AgentEvent::TurnEnd {
            ok: false,
            detail: Some("opencode exited mid-turn".into()),
        },
    )
    .await
    .unwrap();

    // The dead handle must be evicted so the next message spawns a fresh
    // process instead of failing on a dead pipe.
    assert!(
        !core.threads.contains_key(&key),
        "dead session handle must be removed after failed TurnEnd"
    );

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn a_voice_note_queued_behind_a_turn_reaches_the_agent_with_its_file() {
    // The busy choice holds the prompt for later. Held as text, the file was
    // only a line, and an agent that can hear would never have got the clip.
    let dir = std::env::temp_dir().join(format!("om-busy-voice-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let channel = CountingChannel::write_only();
    let key = fake_key();
    let mut core = core_with(channel.clone(), &dir);
    running(&mut core, &key);

    let note = saved("voice.ogg", "audio/ogg", 7101, "/state/in/x/voice.ogg");
    core.on_inbound(said(&key, "", vec![note])).await.unwrap();
    core.release(&key).await.unwrap();
    settle().await;
    core.on_inbound(said(&key, "1", vec![])).await.unwrap();
    settle().await;
    assert_eq!(core.queued[&key].len(), 1);

    let agent = StubAgent::idle();
    let files = agent.prompt_files.clone();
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

    assert_eq!(
        files.lock().unwrap().as_slice(),
        [vec!["voice.ogg".to_string()]]
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn status_says_whether_a_live_session_takes_voice_notes() {
    let dir = std::env::temp_dir().join(format!("om-status-voice-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let channel = CountingChannel::write_only();
    let key = fake_key();
    let mut core = core_with(channel.clone(), &dir);

    // No session yet: there has been no handshake to quote.
    core.on_status(&key).await.unwrap();
    settle().await;
    assert!(!channel.messages().last().unwrap().contains("voice"));

    for (audio, said) in [
        (true, "takes voice notes as audio"),
        (false, "saved as a file"),
    ] {
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent {
                    audio,
                    ..StubAgent::idle()
                }),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );
        core.on_status(&key).await.unwrap();
        settle().await;
        let reply = channel.messages().last().unwrap().clone();
        let line = reply
            .lines()
            .find(|l| l.starts_with("voice    "))
            .unwrap_or_default();
        assert!(line.contains(said), "{reply}");
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn audio_capable_agent_announces_voice_input_once_per_chat_and_agent() {
    let dir = std::env::temp_dir().join(format!("om-audio-announce-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = dir.join("state.db");
    let open_core = |channel: Arc<CountingChannel>| {
        let mut core = Core::new(
            Store::open(&db).unwrap(),
            vec![channel],
            std::env::temp_dir(),
            "claude".into(),
            dir.clone(),
            dir.join("state"),
        );
        core.model_probe = ModelProbe::Disabled;
        core
    };
    let channel = CountingChannel::editing();
    let key = fake_key();
    let mut core = open_core(channel.clone());

    let insert = |core: &mut Core, key: &ThreadKey, agent_name: &'static str, audio: bool| {
        core.threads.insert(
            key.clone(),
            Thread {
                session: Box::new(StubAgent {
                    agent_name,
                    audio,
                    ..StubAgent::idle()
                }),
                renderer: TurnRenderer::new(),
                pending: None,
                auto: true,
                turn_running: false,
                limited: false,
            },
        );
    };

    // First handshake with an audio-capable agent announces once.
    insert(&mut core, &key, "agy", true);
    core.on_prompt(&key, "hi").await.unwrap();
    settle().await;
    assert_eq!(channel.messages().len(), 1);
    assert!(
        channel.messages()[0].contains("agy supports audio"),
        "{:?}",
        channel.messages()
    );
    assert!(
        channel.messages()[0].contains("voice or audio input"),
        "{:?}",
        channel.messages()
    );

    // A second turn and a subtask in the same chat do not repeat it.
    core.on_prompt(&key, "again").await.unwrap();
    let subtask = key.with_task(Some("t1".into()));
    insert(&mut core, &subtask, "agy", true);
    core.on_prompt(&subtask, "side work").await.unwrap();
    settle().await;
    assert_eq!(channel.messages().len(), 1);

    // Reopening Core against the same database (a restart) does not repeat it.
    drop(core);
    let mut restarted = open_core(channel.clone());
    insert(&mut restarted, &key, "agy", true);
    restarted.on_prompt(&key, "after restart").await.unwrap();
    settle().await;
    assert_eq!(channel.messages().len(), 1);

    // A different audio-capable agent in the same chat gets its own hint once.
    insert(&mut restarted, &key, "other", true);
    restarted.on_prompt(&key, "switched").await.unwrap();
    settle().await;
    assert_eq!(channel.messages().len(), 2);
    assert!(channel.messages()[1].contains("other supports audio"));

    // A different chat gets the hint once for agy.
    let other_chat = ThreadKey {
        channel: "fake",
        chat_id: "99".into(),
        topic_id: None,
        task_id: None,
    };
    insert(&mut restarted, &other_chat, "agy", true);
    restarted.on_prompt(&other_chat, "hello").await.unwrap();
    settle().await;
    assert_eq!(channel.messages().len(), 3);
    assert!(channel.messages()[2].contains("agy supports audio"));

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn non_audio_agent_and_agent_channel_skip_voice_hint() {
    let dir = std::env::temp_dir().join(format!("om-audio-skip-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    // Non-audio agent on a person channel: no hint.
    let person = CountingChannel::editing();
    let key = fake_key();
    let mut core = core_with(person.clone(), &dir);
    core.threads.insert(
        key.clone(),
        Thread {
            session: Box::new(StubAgent {
                agent_name: "claude",
                audio: false,
                ..StubAgent::idle()
            }),
            renderer: TurnRenderer::new(),
            pending: None,
            auto: true,
            turn_running: false,
            limited: false,
        },
    );
    core.on_prompt(&key, "hi").await.unwrap();
    settle().await;
    assert!(person.messages().is_empty(), "{:?}", person.messages());

    // Audio-capable agent on an MCP (Audience::Agent) channel: no hint.
    let mcp_dir = std::env::temp_dir().join(format!("om-audio-skip-mcp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&mcp_dir);
    let agent_ch = CountingChannel::for_agent();
    let mut mcp_core = core_with(agent_ch.clone(), &mcp_dir);
    mcp_core.threads.insert(
        key.clone(),
        Thread {
            session: Box::new(StubAgent {
                agent_name: "agy",
                audio: true,
                ..StubAgent::idle()
            }),
            renderer: TurnRenderer::new(),
            pending: None,
            auto: true,
            turn_running: false,
            limited: false,
        },
    );
    mcp_core.on_prompt(&key, "hi").await.unwrap();
    settle().await;
    assert!(agent_ch.messages().is_empty(), "{:?}", agent_ch.messages());

    std::fs::remove_dir_all(&dir).ok();
    std::fs::remove_dir_all(&mcp_dir).ok();
}
