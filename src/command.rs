//! Slash commands.
//!
//! Two kinds live in the same namespace: omatether's own commands, which the
//! agent could never provide, and everything else, which is passed through
//! untouched. Many Claude Code slash commands are prompt expansions, so
//! `/review` reaching the agent verbatim does the right thing.

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Abandon the session and all subtasks in this chat, starting a fresh
    /// main session back in the directory a fresh Omarchy agent starts in.
    New,
    /// Interrupt the running turn.
    Stop,
    /// Start another task in this chat: immediately with the given prompt when
    /// non-empty, or arm the next plain message (or cancel arming) when empty.
    Task(String),
    /// List this chat's tasks, so the next reply can switch to one by number.
    Tasks,
    /// Close one or more subtasks by number, `all`, or the current subtask when empty.
    Close(String),
    /// Set the working directory for this thread.
    Cd(String),
    /// Switch which agent this thread talks to.
    Agent(String),
    /// Take over a session started in a terminal: list them when empty,
    /// else `last`, a number from the list, or the start of an id.
    Resume(String),
    /// Pass the thread to another agent with what has happened so far, and
    /// start it on the work straight away. The words, if any, are what it is
    /// asked to do; otherwise it carries on where the last one stopped.
    Handoff {
        agent: String,
        words: String,
    },
    /// Read or change the model the agent runs.
    Model(ModelRequest),
    /// Read or change the reasoning/thinking effort level.
    Effort(EffortRequest),
    /// Hand a file on this machine to the chat.
    Send(String),
    /// List or cancel persistent scheduled jobs for this chat.
    Schedules(String),
    /// Report agent, directory, session and whether a turn is running.
    Status,
    /// Show the last finished turn in full, tool calls and all.
    Log,
    /// Answer a pending permission request without tapping a button.
    Allow,
    Deny(String),
    /// Turn the permission gate off (`on`) or back on (`off`), or report it.
    ///
    /// `None` means "just tell me": a mode that decides whether a phone can
    /// run `rm -rf` unattended is worth being able to read without changing.
    Auto(Option<bool>),
    Help,
    /// Anything else — hand it to the agent as typed.
    Prompt(String),
}

/// What `/model` was asked to do.
///
/// Three cases rather than an `Option`, because "tell me" and "let the agent
/// decide" are different instructions and both have to be sayable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelRequest {
    /// `/model` — what is running, and what else there is.
    Report,
    /// `/model <name>` — run this one from now on.
    Set(String),
    /// `/model default` — back to whatever the agent picks for itself.
    Reset,
}

/// What `/effort` was asked to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EffortRequest {
    /// `/effort` — what is running, and what levels are offered.
    Report,
    /// `/effort <level>` — run at this effort level from now on.
    Set(String),
    /// `/effort default` / `reset` / `auto` — back to the agent's default.
    Reset,
}

pub fn parse(text: &str) -> Command {
    let text = text.trim();
    let (head, rest) = match text.split_once(char::is_whitespace) {
        Some((head, rest)) => (head, rest.trim()),
        None => (text, ""),
    };

    match head {
        "/new" => Command::New,
        "/stop" | "/cancel" => Command::Stop,
        "/task" => Command::Task(rest.to_string()),
        "/tasks" => Command::Tasks,
        "/close" => Command::Close(rest.to_string()),
        "/status" => Command::Status,
        "/allow" | "/yes" => Command::Allow,
        "/deny" | "/no" => Command::Deny(if rest.is_empty() {
            "denied from chat".to_string()
        } else {
            rest.to_string()
        }),
        "/help" | "/start" => Command::Help,
        "/cd" => Command::Cd(rest.to_string()),
        "/agent" => Command::Agent(rest.to_string()),
        "/resume" | "/takeover" => Command::Resume(rest.to_string()),
        "/handoff" => {
            let (agent, words) = match rest.split_once(char::is_whitespace) {
                Some((agent, words)) => (agent, words.trim()),
                None => (rest, ""),
            };
            Command::Handoff {
                agent: agent.to_string(),
                words: words.to_string(),
            }
        }
        // `default` is the agent's own word for it — Claude Code's set_model
        // treats a null model as "back to the session default" — and `reset`
        // is what people type when they don't know that.
        "/model" => Command::Model(match rest.to_ascii_lowercase().as_str() {
            "" => ModelRequest::Report,
            "default" | "reset" => ModelRequest::Reset,
            // Not lowercased: a model id is the agent's to spell, not ours.
            _ => ModelRequest::Set(rest.to_string()),
        }),
        "/effort" => Command::Effort(match rest.to_ascii_lowercase().as_str() {
            "" => EffortRequest::Report,
            "default" | "reset" | "auto" => EffortRequest::Reset,
            _ => EffortRequest::Set(rest.to_string()),
        }),
        "/send" => Command::Send(rest.to_string()),
        "/schedules" => Command::Schedules(rest.to_string()),
        "/log" => Command::Log,
        "/auto" | "/yolo" => Command::Auto(match rest.to_ascii_lowercase().as_str() {
            "" => None,
            "on" | "yes" | "true" => Some(true),
            // Anything else is treated as "off" rather than guessed at: the
            // safe direction for a typo is more prompts, not fewer.
            _ => Some(false),
        }),
        _ => Command::Prompt(text.to_string()),
    }
}

pub const HELP: &str = "\
omatether — your coding agent, over chat

/new           stop all subtasks and start a fresh main session, back in
               ~/Work if there is one
/stop          interrupt the running turn (and clear queued messages)
/task [prompt] start another task alongside this one (with no prompt, the
               next message starts it; /task again cancels)
/tasks         list tasks; reply with the number to switch
/close [n ...|all]
               close the current subtask, numbered subtasks, or all subtasks
/cd <path>     set the working directory (starts a fresh session)
/agent <name>  switch agent (claude, codex, pi, ...); each agent's
               conversation is kept, so switching back resumes it
/resume [agent] [last|n|id]
               take over a session started in a terminal or an editor, in
               its directory (no argument lists the recent ones; an agent's
               name keeps the list to it)
/handoff <name> [what to do]
               pass this task to another agent with what has happened so
               far and start it working — for when one hits its usage limit
/model [name]  which model the agent runs (/model default to undo)
/effort [lvl]  reasoning effort level (/effort default to undo)
/send <path>   have the bridge send you a file it made
/schedules [cancel <id|all>]
               list or cancel scheduled jobs that survive restarts
/status        agent, model, directory, session, whether a turn is running
/log           the last turn in full, every tool call included
/allow         approve a pending tool call
/deny <why>    refuse it, and tell the agent why (claude hears the why)
/auto [on|off] approve tool calls without asking (on by default)

Anything else is sent to the agent as typed, including its own \
slash commands.

Send a photo, a screenshot or a file and it is saved where the agent \
can open it; anything you type with it comes through as the prompt. \
Received files are deleted after a week. A voice note is heard when \
/status says this agent takes voice notes; otherwise it is saved as a \
file like any other.

The agent can send a file back the same way, and so can you: ask it to \
hand one over, or type /send <path>. Only files inside the thread's \
working directory, this service's own inbox, or the temp directory are \
sent, and nothing hidden — the bridge is not a way to read any file off \
the machine.

Threads start in auto mode: tool calls run without asking, and you \
see each one in the reply as it happens. /auto off puts the gate \
back for this thread — Allow/Deny before every command, edit and delete.

Not every agent can be gated at all, even with /auto off:
  claude, opencode, grok, copilot, agy
               can ask you before commands, edits and deletes
  codex        approves its own tools inside a sandbox
  pi, crush    run and approve their own tools";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omatether_commands_are_recognized() {
        assert_eq!(parse("/new"), Command::New);
        assert_eq!(parse("  /stop  "), Command::Stop);
        assert_eq!(parse("/status"), Command::Status);
        assert_eq!(parse("/cd ~/src/foo"), Command::Cd("~/src/foo".into()));
        assert_eq!(parse("/task"), Command::Task(String::new()));
        assert_eq!(parse("/tasks"), Command::Tasks);
        assert_eq!(parse("/close"), Command::Close(String::new()));
        assert_eq!(parse("/close 2 3"), Command::Close("2 3".into()));
        assert_eq!(parse("/close all"), Command::Close("all".into()));
        assert_eq!(
            parse("/task fix the login"),
            Command::Task("fix the login".into())
        );
    }

    #[test]
    fn deny_carries_a_reason_and_has_a_default() {
        assert_eq!(parse("/deny too risky"), Command::Deny("too risky".into()));
        assert_eq!(parse("/deny"), Command::Deny("denied from chat".into()));
    }

    #[test]
    fn agent_and_log_are_omatether_commands() {
        assert_eq!(parse("/agent codex"), Command::Agent("codex".into()));
        assert_eq!(parse("/log"), Command::Log);
        assert_eq!(parse("/resume"), Command::Resume(String::new()));
        assert_eq!(parse("/resume last"), Command::Resume("last".into()));
        assert_eq!(parse("/resume codex 2"), Command::Resume("codex 2".into()));
        assert_eq!(parse("/agent"), Command::Agent(String::new()));
        assert_eq!(
            parse("/handoff codex"),
            Command::Handoff {
                agent: "codex".into(),
                words: String::new()
            }
        );
        assert_eq!(
            parse("/handoff  pi   finish the tests, then commit"),
            Command::Handoff {
                agent: "pi".into(),
                words: "finish the tests, then commit".into()
            }
        );
    }

    #[test]
    fn help_names_exactly_the_agents_that_can_ask() {
        let names: Vec<&str> = HELP
            .lines()
            .take_while(|line| !line.contains("can ask you"))
            .last()
            .expect("the ask line has a list above it")
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|word| !word.is_empty())
            .collect();
        for name in crate::agent::gating_agents() {
            assert!(names.contains(&name), "help omits {name}, which can ask");
        }
        for name in ["codex", "pi", "crush"] {
            assert!(!names.contains(&name), "{name} cannot ask");
        }
    }

    #[test]
    fn model_reads_sets_and_resets() {
        assert_eq!(parse("/model"), Command::Model(ModelRequest::Report));
        assert_eq!(
            parse("/model opus"),
            Command::Model(ModelRequest::Set("opus".into()))
        );
        assert_eq!(parse("/model default"), Command::Model(ModelRequest::Reset));
        assert_eq!(parse("/model RESET"), Command::Model(ModelRequest::Reset));
    }

    #[test]
    fn a_model_id_keeps_the_case_it_was_typed_in() {
        // Pi takes `provider/id` and a `:thinking` suffix, Codex takes whatever
        // its provider calls a model. Lower-casing on the way through would
        // quietly break names we have no business normalizing.
        assert_eq!(
            parse("/model anthropic/Claude-Opus-5:high"),
            Command::Model(ModelRequest::Set("anthropic/Claude-Opus-5:high".into()))
        );
    }

    #[test]
    fn model_is_omatethers_command_not_the_agents() {
        // Claude Code has a /model of its own, but it is an interactive picker
        // that does nothing in --print mode — so passing this through would
        // land a message that silently accomplishes nothing.
        assert!(matches!(parse("/model haiku"), Command::Model(_)));
    }

    #[test]
    fn effort_reads_sets_and_resets() {
        assert_eq!(parse("/effort"), Command::Effort(EffortRequest::Report));
        assert_eq!(
            parse("/effort high"),
            Command::Effort(EffortRequest::Set("high".into()))
        );
        assert_eq!(
            parse("/effort default"),
            Command::Effort(EffortRequest::Reset)
        );
        assert_eq!(
            parse("/effort RESET"),
            Command::Effort(EffortRequest::Reset)
        );
        assert_eq!(parse("/effort auto"), Command::Effort(EffortRequest::Reset));
        assert!(HELP.contains("/effort"));
    }

    #[test]
    fn unknown_slash_commands_go_to_the_agent() {
        assert_eq!(parse("/review"), Command::Prompt("/review".into()));
        assert_eq!(
            parse("/compact keep the plan"),
            Command::Prompt("/compact keep the plan".into())
        );
    }

    #[test]
    fn help_admits_which_tiers_have_no_gate() {
        // The gate is the one safety feature this product has. A tier without
        // it has to say so somewhere a person reads before switching, not only
        // in the reply to /agent after they already have.
        assert!(HELP.contains("sandbox"), "codex's terms");
        assert!(HELP.contains("pi, crush"), "and the two with no sandbox");
    }

    #[test]
    fn auto_reads_as_well_as_writes() {
        assert_eq!(parse("/auto"), Command::Auto(None));
        assert_eq!(parse("/auto on"), Command::Auto(Some(true)));
        assert_eq!(parse("/auto OFF"), Command::Auto(Some(false)));
        assert_eq!(parse("/yolo on"), Command::Auto(Some(true)));
        // A typo must not silently disarm the gate.
        assert_eq!(parse("/auto onn"), Command::Auto(Some(false)));
    }

    #[test]
    fn help_says_tool_calls_are_not_gated_by_default() {
        // Auto mode is the default, so /help is where someone finds out that
        // nothing is going to ask them before it runs.
        assert!(HELP.contains("auto mode"), "the default, stated");
        assert!(HELP.contains("/auto off"), "and how to undo it");
    }

    #[test]
    fn plain_text_is_a_prompt() {
        assert_eq!(
            parse("fix the flaky test"),
            Command::Prompt("fix the flaky test".into())
        );
    }

    #[test]
    fn cd_without_an_argument_is_still_cd() {
        assert_eq!(parse("/cd"), Command::Cd(String::new()));
    }

    #[test]
    fn schedules_command_is_parsed_with_and_without_args() {
        assert_eq!(parse("/schedules"), Command::Schedules(String::new()));
        assert_eq!(
            parse("/schedules cancel 2"),
            Command::Schedules("cancel 2".into())
        );
        assert_eq!(
            parse("/schedules cancel all"),
            Command::Schedules("cancel all".into())
        );
    }
}
