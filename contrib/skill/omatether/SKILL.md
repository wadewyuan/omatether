---
name: omatether
description: Manage the omatether chat you are being driven from — start a task that runs alongside this one, list or switch the chat's tasks, close finished subtasks, change this task's working directory, take over a session started in a terminal, list the agents on this machine, show or change the model or reasoning effort, hand this task to another coding agent (claude, codex, pi, crush, opencode, grok, copilot, agy), schedule persistent delayed or recurring prompts that survive restarts, or message the person right away. Use when the person asks in words for any of these, e.g. "spin this off as its own task", "switch to the other task", "close task 2", "cd to ~/src/foo", "take over my last Claude session", "which agents do you have", "switch to sonnet", "set effort to high", "give this to codex", "check again at 8:30am", "text me when the build finishes". Only works when OMATETHER_THREAD is set in your environment, which means omatether started you.
---

# omatether — acting on the chat you are in

omatether bridges a chat (Telegram, iMessage, MCP) to a coding agent — you.
A chat can hold several **tasks**, each its own conversation with its own
agent, numbered as the person sees them: main is 1, the next one 2, and so on.
The person's plain messages go to the task the chat is **on** (its focus).

**Check first:** if `OMATETHER_THREAD` is not set, you were not started by
omatether and none of this applies. Say so instead of running the commands.

Everything goes through the `omatether` CLI. It finds this chat and task from
the environment; do not pass `--thread`.

## Commands

```bash
omatether task list
```
Every task in this chat: number, title, whether it is running or waiting,
which one is you, and which one the chat is on.

```bash
omatether task new "<what the task is for, as a full prompt>"
omatether task new --title "flaky test" "<prompt>"
```
Starts a **separate** task in this chat, on the same agent and directory as
you, and starts it working on the prompt at once. It is a new conversation: it
has not seen yours, so the prompt must stand on its own — say what to do, where,
and anything you already found. The chat stays on your task; tell the person
the new task's number so they can switch to it. Its replies show in the chat
under its own heading.

```bash
omatether task switch <n>
```
Moves the chat to task `n`: the person's next message goes there instead of to
you. Only do this when they ask to switch.

```bash
omatether task close <n> [m ...]
```
Closes and removes one or more subtasks by number (never task 1, `main`).
If a closed task was focused, the chat moves back to `main`. Closing your own
task while a turn is running queues it for when your turn ends. Only do this
when the person asks to close or clean up tasks.

```bash
omatether cd <path>
```
Changes **this** task's working directory and starts a fresh session there.
Because the new session will not have this conversation, only do this when the
person asks to change directories. It waits until your current turn ends, so
when it answers "Queued", finish with a short reply confirming the move — this
session ends after that reply. The person can call it off with /stop.

```bash
omatether resume [agent]
omatether resume [agent] last
omatether resume [agent] <n | id>
```
Takes over a session the person started **outside the chat** on this machine
— in a terminal or an editor, with claude, codex, pi, opencode, copilot, grok
or agy — so they can carry it on from the chat. With no argument it lists the
recent ones of every agent, newest first: title, agent, directory, how long
ago, short id. `last` takes the newest; a number from that list or the start
of an id takes that one. Put the agent's name first when they name one ("my
last codex session" is `resume codex last`); a number then counts in that
agent's list. The task switches to that session's agent, moves to its own
directory, and resumes its conversation — so do not `cd` or switch agents
first. When the person says "the last session" or similar, `resume last` is
enough; list first only when they describe one ("the one about the parser")
and pick it by number. Like `cd`, it
waits until your turn ends: when it answers "Queued", finish with a short reply
naming the session taken over — this session ends after it, and their next
message goes to the resumed one. If the reply says it was active minutes ago,
pass that on: they should quit it in the terminal first.

```bash
omatether send "<message>"
omatether send --file <path> "<optional caption>"
```
Reaches the person in this chat **right away**, not at the end of your turn.
Use it for news worth having before you finish — "tests are running, about ten
minutes" — and from a background job that outlives your turn:
`make release && omatether send "release built"`. Don't use it to repeat what
your reply will say anyway. Files must be in the working directory or the
temp directory, and nothing hidden; a refusal says why.

```bash
omatether schedule add --in 2h "<prompt>"
omatether schedule add --at 08:30 "<prompt>"
omatether schedule add --cron "30 8 * * *" --max-runs 1 "<prompt>"
omatether schedule list
omatether schedule cancel <id | all>
```
Schedules a prompt to run on **this** task later, stored in omatether's
database rather than in your own process memory. Prefer this over an agent's
built-in in-memory timer whenever the wait could outlive a service or agent
restart: when the time arrives, omatether automatically resumes this task's
session if its process is no longer running, runs the prompt, and delivers the
reply to the chat. Pick exactly one of `--in <delay>` (`30s`, `15m`, `2h`,
`1h30m`, `2d`), `--at <time>` (`HH:MM` local or `YYYY-MM-DD HH:MM`), or
`--cron "<5-field>"` (optional `--max-runs <n>`). Times are this machine's
local time zone, daylight saving included. A run missed by more than 30
minutes (the machine was off) is skipped and the chat is told; change that with
`--misfire-secs <n>`, `0` meaning however late.

```bash
omatether agent list
```
The agents this machine can run, which can ask before running tools, and
which one has this task. Check it before a handoff if unsure of the name.

```bash
omatether model
omatether model <name>
omatether model default
```
Shows the active model and available models when called with no argument,
switches this task to `<name>`, or resets to the agent's default model. Check
`omatether model` first if unsure of the exact model name. When called
mid-turn, the switch is queued and applied as soon as your reply finishes —
your conversation stays open and uses the new model from the next turn. The
person can call it off with `/stop`.

```bash
omatether effort
omatether effort <level>
omatether effort default
```
Shows the active reasoning/thinking effort level and the levels supported by
the current model when called with no argument, sets the effort level (e.g.,
`low`, `medium`, `high`, `xhigh`, `max`), or resets it to default. Check
`omatether effort` first if unsure which levels the current agent and model
accept. When called mid-turn, the change is queued and applied as soon as your
reply finishes — your conversation stays open and uses the new effort level
from the next turn. The person can call it off with `/stop`.

```bash
omatether handoff <agent> "<what the next agent should do>"
omatether agent <agent>
```
`handoff` passes **this** task to another agent with a record of what happened
so far, and starts it working; the text is optional (default: carry on).
`agent` switches agents without starting anything. Both wait until your
current turn ends, so when one answers "Queued", finish with a short reply
saying who is taking over — that reply is the last thing you say in this task.
The person can call it off with /stop.

## What is not here, on purpose

There is no command to approve tool calls, change approval mode, or reset the
session. Those stay with the person (`/auto`, `/allow`, `/deny`, `/new` in the
chat). If asked, tell them which slash command to send.

## Errors

A refusal exits non-zero with the reason on stderr — an unknown agent, the
agent that already has the task, a task number that does not exist, a path
that is not a directory (or already the working directory), or omatether not
running. Report it in a sentence; do not retry blindly.
