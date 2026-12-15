# omatether — notes for whoever works on this next

A bridge between chat channels and the coding agent on this machine. What it
is and how to run it is in `README.md`. How it is built is in
`docs/internals.md`. Facts about one agent or channel are in that file's
module docs (`claude/`, `codex.rs`, `pi.rs`, `crush.rs` and `acp.rs` in
`crates/omatether-runtime/src/`, and `src/channel/`). This file is the rules
that apply across the repo.

The agent adapters are a library other programs use. Nothing in
`crates/omatether-runtime` may depend on the chat, the store or a server, and
its log lines name an `omatether::` target explicitly.

## Verify a change

`cargo test` covers parsers, the renderer, commands, the store and its
migration, and the outbox. `cargo clippy --all-targets -- -D warnings` and
`cargo fmt --check` should be clean.

The repl drives an agent with no channel:

```bash
omatether repl --dir .
omatether repl --agent claude --model haiku --dir . "say hi"
```

Do not run a second `omatether serve` while the user unit is active.
`getUpdates` is exclusive, so two pollers steal each other's Telegram
messages. A scratch `--state` keeps the databases apart and does not keep
the bot apart. Check `systemctl --user is-active omatether` first.

## Invariants

- Branch on capabilities (`Channel::can_edit`, `Agent::gates_tools`,
  `Channel::audience`), not on which channel or agent it is.
- Parse adapter frames loosely (`serde_json::Value`). Unrecognized frames
  become `AgentEvent::Unknown`. Do not drop them.
- The allowlist is enforced in the channel adapter, before the core sees a
  message. An empty allowlist refuses to start. An allowed sender always
  gets an answer, even when the answer is that the message could not be read.
- One turn per thread. A second message while one runs is rejected, not queued.
- A platform that splits one send (a photo and its caption, an album) delivers
  the halves microseconds apart. Hold the prompt in `Core::held` and join what
  else arrives. `/stop`, `/allow` and `/deny` skip that wait. `/stop` also
  drops what is held.
- Nothing slow runs on the core's task. Channel calls go through the thread's
  outbox (`src/outbox.rs`). A catalog lookup runs on its own task. Report a
  platform's retry hint; do not sleep inside a `Channel` method.
- An agent that gates tools has to prove the gate at startup. A handshake
  that failed means the question never arrives. Auto mode, the default
  (`threads.auto`), is a decision about a question that did arrive. Say the
  default in `/help`, `/status` and the README.
- The working indicator comes down on the first signal that the turn is over,
  and while a permission question is open.
- A permission question goes out whole, or to a file with a pointer. Never
  clip it.
- On a channel that cannot edit, deliver `compose_answer` (the text after the
  last tool call), paged with `render::split`. On a channel that can edit,
  settle the live message to that same answer when the turn ends, except when
  the turn has already paged, ended on a tool call, or failed.
- `threads.model` is what the agent reported, for saying out loud.
  `threads.requested_model` is what `/model` asked for, spelled as typed, and
  is the only name passed to the next process. A `Ready` with `model: None`
  must not erase a model already stored. `/agent` does not carry either
  across; each agent's pair is parked with its session.
- `/model` keeps the session. `/cd` and `/agent` do not.
- `/new` starts in `~/Work`, or `OMATETHER_WORK_DIR`, when that directory
  exists. The check is per call. Otherwise the thread stays where it was.
- Subprocess logs use an `omatether::` target so the default `omatether=info`
  filter shows them. A failure quotes the reason.
- On Unix, files this service writes are mode `0600` and directories `0700`.
  Chmod what is already there, not only what you create. Chmod the database
  before sqlite opens it, so `-wal` and `-shm` inherit the mode.
- Changing `CREATE TABLE` is not a migration. Add to `migrate()`. The table
  rebuild copies columns by name and stays last: every `ADD COLUMN` above it
  has to have run first.
- Windows `canonicalize` prefixes a local path with `\\?\` and a UNC path
  with `\\?\UNC\`. Text a person reads goes through `platform::display_path`
  (`C:\Users\…`). The path used to open a file, spawn an agent, or stored in
  `threads.cwd` stays as the OS returned it.
- The control-socket allowlist is the `Op` enum. `/auto`, `/allow`, `/deny`
  and `/new` are not on it. Agents reach the commands that are on it through
  the installed skill (`contrib/skill/omatether/SKILL.md`), including when
  asked in plain language.
- Never print a bot token, Photon secret, MCP key or pairing code into a
  chat or a log. `mcp-key add` prints the key; `mcp-key offer` does not.

## Sharp edges

These are the mistakes that look like a working session.

- Claude: `--permission-mode manual` does not survive `--print`. The gate is
  the `PreToolUse` hook registered in `initialize`
  (`hookCallbackIds`, not nested hook objects). A refused registration is a
  startup error. `set_model` is the only check of a model name; `--model` at
  spawn checks nothing. Scrub Claude's session-identity env vars by the fixed
  list, not a `CLAUDE*` sweep.
- Codex: pass `--skip-git-repo-check` on every turn. It cannot gate tools.
- Pi: the exchange ends at `agent_end`, not `turn_end`. A failed turn still
  exits 0; read `stopReason: "error"`.
- Crush: stdout is the reply. `CRUSH_GLOBAL_CONFIG` replaces the operator's
  config, so the brief is appended to a copy.
- ACP: whether a question is sent is the agent's own config. opencode needs
  `permission: {"*": "ask"}`. Do not pass grok `--always-approve` or set yolo
  or auto mode, and do not pass agy `--dangerously-skip-permissions`. The
  turn ends at the `session/prompt` reply; silence that reply on cancel.
  Grok's brief is `_meta.rules` on `session/new` only. agy's is
  `_meta.antigravity.systemPrompt.append`.
- ACP audio: send an `audio` block only when `initialize` advertised
  `promptCapabilities.audio`. opencode drops the block and copilot takes it
  unheard. agy drops `audio/x-caf` without an error, so only
  `inline_audio_mime`'s list is inlined. A model that cannot hear ends the
  turn normally; only `-32602` is retried as text.
- Telegram: scrub the token out of errors before they are logged. Render with
  HTML, not Markdown. A button's `callback_data` names that question's token.
- Photon: HTTP 200 with `succeed: false` is a failure. The allowlist runs
  before any reply.
- WeChat: a send needs the peer's latest `context_token`. `-14` is an expired
  session (`omatether weixin-setup`).
- On Windows, `schtasks /Create` during setup writes the system task store
  and needs an elevated terminal. The task itself is `LeastPrivilege`; the
  running service does not need an administrator.
