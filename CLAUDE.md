# omatether — notes for whoever works on this next

A bridge between chat channels and the coding agent installed in your repo.
Read `README.md` for what it is and how to run it. This file is only the things
you cannot work out from the code, and that cost real time to find.

Everything below was verified against the live tool or service, not inferred.
Where something is unverified, it says so.

## Running state

Deployed as a systemd **user** service: `systemctl --user {status,restart} omatether`,
`journalctl --user -fu omatether`. Config is `~/.config/omatether/env`
(mode 600), read by the unit as `EnvironmentFile` *and* by the binary itself
at startup (`src/config.rs`; the environment wins) — launchd has no
`EnvironmentFile`, see "macOS". Both channels are live and
working end to end. First-time setup on a fresh machine is `omatether setup`
(`src/setup.rs` asks the questions; the Bot API and Spectrum calls behind
them are `src/channel/{telegram,photon,weixin}_setup.rs`) — interactive, idempotent, validates credentials live,
detects the Telegram user id off the first message the bot receives, writes
the env file, and starts the service. On a packaged install it uses the
package's unit and offers to move aside a `~/.config/systemd/user` copy that
would shadow it; from a source checkout it generates one naming the binary
that ran it. It then waits a few seconds and checks the service *stayed* up —
`systemctl start` returns once a `Type=simple` unit forks, so a `serve` that
died on a bad credential used to be reported as running. Comparing a unit's
`ExecStart` expands `%h` first: the live unit on the dev machine uses it, and
a plain string match called it stale. **Unverified:** the packaged-unit
branch (needs the package installed) and the did-not-stay-up branch live.
Sharp edges in setup. Bot API method names are camelCase: `get_me` is a 404
"Not Found", and it once made setup reject every valid token and call the
working saved one dead. A saved token that no longer passes getMe stops the
flow with an offer to replace it rather than being kept. And **the detection
message has to be marked read**: `offset: -1` returns the newest update
without confirming it, and the service polls from 0, so without a follow-up
`getUpdates` past its id the "hi" sent to be detected becomes the agent's
first prompt. The env file is saved after each channel, so a Photon step that
fails does not lose a Telegram setup. **Unverified:** the back-off to a manual
id prompt on a 409 **Conflict** when a running service holds the poll, and the
mark-read step (it follows Telegram's documented offset rules) — both need
getUpdates against a live bot, which steals from the running service.

Two things about that unit are load-bearing. `PATH` is set explicitly, because
a user service does not source `.bashrc` and would otherwise find neither
`claude` nor the mise-installed agents nor `node`. **But that list is only the
fallback now: `serve` asks the login shell for its `PATH` at startup
(`config::adopt_login_path`, `$SHELL -l -i -c`, 10s cap) and puts it first.**
The fixed list went stale twice. The second time, the mise `claude` was
cleaned up and the unit's `~/.local/bin` (ahead of `/usr/bin`) held a native
installer's symlink pinned to 2.1.235, so every turn on a new model failed
with "version 2.1.280 or newer is required" while the shell ran 2.1.337. The
same list also skipped Omarchy's per-account wrappers in
`~/.local/state/omarchy/agent-accounts/bin` (claude, codex, grok), so the
service ran different binaries from the terminal for those three as well.
The shell is started from a bare `/usr/local/bin:/usr/bin:/bin` PATH, not the
unit's: Omarchy's login scripts keep whatever order a parent hands them, so
the first attempt asked under the unit's list and got that list back, stale
`~/.local/bin` first and still 2.1.235. The journal logs the adopted `PATH` at
startup. `OMATETHER_LOGIN_PATH=0` turns this off. And the log filter is
`omatether=info`, which is why every subprocess logs under an
`omatether::` target — see "diagnostics" below.

## Claude Code adapter

**`--permission-mode manual` does not survive `--print`.** Pass it and the CLI
reports `"permissionMode":"default"` in its `system/init` frame and approves
tools itself, silently. If permission requests stop arriving, read that frame
first — it reports what the CLI actually settled on. Setting
`CLAUDE_CODE_ENTRYPOINT=sdk-cli` does not change it.

**The gate that works is a `PreToolUse` hook registered in the `initialize`
control request.** Not `--permission-prompt-tool`, and no MCP server. Each tool
call then arrives as a `hook_callback` control request and blocks until
answered. The hook schema came from the CLI's own validation error, and the
shape is fussy — matchers carrying `hookCallbackIds` arrays, not nested hook
objects:

```jsonc
"hooks": {"PreToolUse": [{"matcher": "*", "hookCallbackIds": ["omatether-pretooluse"]}]}
```

Answer with `hookSpecificOutput.permissionDecision` (`allow`/`deny`) plus
`permissionDecisionReason`. The reason reaches the model, which explains it
back rather than retrying blindly.

**The handshake is answered, and `spawn` blocks on the answer.** The reply is
`{"type":"control_response","response":{"subtype":"success","request_id":…}}`,
it carries the request id we sent, and it is the *first* frame out — ahead of
`system/init` — about 900ms in, nearly all of it node starting. A session whose
hook registration is refused is a session with no gate that looks exactly like
a working one (no `PermissionRequest` ever arrives, which reads as "the agent
didn't need permission"), so registration failing is now a startup error
quoting the CLI's reason rather than something only the logs know.

The older `can_use_tool` control request is also accepted (`{behavior:
'allow'|'deny'}`), but it is not what arrives in practice. The adapter
remembers which dialect each question came in and answers in kind; that
bookkeeping stays inside the adapter so seam B stays vendor-neutral.

**`set_model` is a control request, and it is the only place a model name gets
checked.** `{"subtype":"set_model","model":"opus"}` on the live session's stdin
comes back `success`; an unknown name comes back
`{"subtype":"error","error":"Model \"x\" is not a recognized model id…"}`, and
`"model":null` resets to the session default. Verified against 2.1.235, all
three. **`--model` at spawn checks nothing**: `--model definitely-not-a-model`
starts fine, reports that name back in its own `system/init` frame, and only
falls over when a turn is asked of it. So a name typed at `/model` goes through
the control request when a session is up, and `--model` is for replaying a name
that was already accepted.

Two things fall out of that. `ClaudeSession::ask` waits for the answer through a
`RepliesMap` keyed by request id — and a frame claimed that way is *not* passed
to `wire::normalize`, or the rejection reported to whoever asked would also
arrive a second time as an `Error` event in the middle of somebody's turn. And
the handshake reply carries a **`models` array** (`value`, `resolvedModel`),
which is the only catalog anywhere in reach — `claude` has no "list models"
command — so `/model` lists what that array said and resolves `opus` to
`claude-opus-5` with it rather than with a table kept here.

**`/model` on its own shows a list, and each agent answers from a different
place.** Claude's is the handshake array, so it exists only while a session
is up — `/model` before the first message or after `/new` says "send it a
message first" rather than inventing one. Codex and pi volunteer nothing, so
the list comes from asking their CLI, both local and no API call: `codex
debug models` (JSON catalog, works **without** `codex login` on this
machine; `-m` takes the `slug`; entries with `visibility:"hide"` are the
ones codex keeps out of its own picker and are left off) and `pi
--list-models` (a table; `provider/model` is the name `--model` takes —
the very command pi's "Model … not found" error points at). Both CLIs
print the mise activation line to *stdout* first, which is why the parsers
find the payload rather than assume line one.

**Claude Code exports session-identity env vars to its children**
(`CLAUDECODE`, `CLAUDE_CODE_SESSION_ID`, `CLAUDE_CODE_CHILD_SESSION`, …). A
spawned agent inherits them, decides it is a nested session, and resolves
config from the parent. They are scrubbed by a fixed list, deliberately not a
`CLAUDE*` sweep — `CLAUDE_CODE_USE_BEDROCK` and friends are legitimate
operator config.

## Codex adapter

One process per turn, not a session: `codex exec --json`, with continuity
through `codex exec resume <thread_id>`. **Codex assigns the thread id itself**
on the first turn and reports it back through `AgentEvent::Ready`, which is why
`ThreadState::session_id` is an `Option<String>` the agent fills in rather than
a UUID we choose.

**`codex exec` refuses any directory that is not a git repo, trusted or
not**, with `Not inside a trusted directory and --skip-git-repo-check was not
specified.` on stderr, and exits before a turn. Trust is a TUI thing: on 0.174
neither a `[projects."<dir>"] trust_level = "trusted"` entry nor `exec --trust`
got past it outside a repo, so "it works in my terminal" proves nothing. Every
turn passes `--skip-git-repo-check` (both `exec` and `exec resume` take it). An
early exit now quotes codex's last stderr line in the chat instead of only
"codex exited without completing the turn".

**Codex cannot gate tools.** `--approve-for-me` is the only non-interactive
approval mode and reviews automatically inside a workspace-write sandbox. There
is no callback for a human, so `gates_tools()` is false and `/agent codex` says
so on switch.

Event vocabulary, read out of codex-cli 0.152.1 rather than guessed:
`thread.started`, `turn.{started,completed,failed}`,
`item.{started,updated,completed}`, with item types `agent_message`,
`reasoning`, `command_execution`, `file_change`, `mcp_tool_call`, `web_search`,
`todo_list`, `error`. `command_execution` is normalized onto the same tool name
Claude uses (`Bash`) so the renderer and the gate list need no per-agent
knowledge.

`-m <model>` is accepted by both `codex exec` and `codex exec resume <id>`
(checked against 0.153.4's own `--help`), so the flag goes on every turn's
process and a `/model` needs no session restart. Nothing validates the name
here — there is no process between turns to ask — so a bad one surfaces as a
failed turn.

**Unverified:** a successful Codex turn. `codex login` has never been run on
this machine, so every request 401s. Everything up to the model call is
exercised, including a real captured thread id. Run `codex login` and then
`omatether repl --agent codex --dir . "say hi"` to close this.

## Pi adapter

Same shape as Codex: `pi -p --mode json`, one process per turn, continuity
through `--session <id>`. **Pi assigns the session id itself** and reports it in
the first frame (`{"type":"session","id":…}`), so like Codex it fills in
`ThreadState::session_id` rather than taking one we choose. Verified: a second
process started with `--session <id>` still knows what the first one was told.

**Pi cannot gate tools.** `-p` runs its tools as it decides on them; there is no
approval callback, so `gates_tools()` is false and `/agent pi` says so.

**`turn_end` is not the end of the exchange — `agent_end` is.** This one cost
real time and looks like nothing in the frame log. Pi has two nested
lifecycles, `agent_*` around `turn_*`, and a *turn* is one model round-trip: a
prompt answered with a tool call emits `turn_end` twice, once when the model
stops to call the tool and again when it has read the result and replied.
Reading the first as the end is not a cosmetic error — the core flushes and
*resets the renderer* on `TurnEnd`, so the answer that comes after it is
discarded and the user gets the tool call alone, reported as a completed turn.
The A/B is worth keeping in mind: with `turn_end` closing the turn, `omatether
repl --agent pi` prints the `[tool]` line and `[turn end] ok` and never prints
the reply at all.

**Pi checks the model itself, and says so outside the JSON.** `--model
definitely-not-a-model` exits before any turn with `Error: Model "…" not found.
Use --list-models to see available models.` on a plain line — which this adapter
logs as non-JSON and drops, so what reaches the chat is the generic "pi exited
without completing the turn". The reason is in the `omatether::pi` log. Worth
fixing by carrying the last non-JSON line into that detail; it would improve
every pi startup failure, not just this one.

**A failed turn is quiet.** Pi exits 0 and still emits a well-formed `agent_end`
on an API error; the only sign is the last message's `stopReason` of `"error"`,
with the reason next to it in `errorMessage` (`401 … "API key is invalid."`).
Read the status alone and a failure renders as an empty successful answer —
the same trap as Spectrum's `succeed:false` below.

`tool_execution_{start,update,end}` re-report a tool call that the preceding
`message_end` already announced, so they are dropped rather than rendered
twice. Vocabulary is confirmed against both a live run and pi's own
`docs/json.md` (pi 0.84.4) — note there is **no** `turn_aborted` frame, despite
it being an obvious guess.

## Crush adapter

`crush run`, one process per turn, verified against crush 0.105 with a local
OpenAI-compatible provider (no cloud key was set up for crush on this machine).
It used to sit on the tmux tier (now removed), which from a phone meant a
launch with no reply. **stdout is the reply and nothing else**, plain markdown, streamed by
line. There is no JSON mode, so no tool events: `/log` and the handoff journal
see crush's prose only. Everything else comes off `-v` on stderr. `Created
session for non-interactive run session_id=<uuid>` (or `Continuing …` on
`--session`) is the only place the session id appears. Fatal errors are an
indented `ERROR` box, not a log line. `ERROR Title generation …` *log* lines
are routine and not failures. `--session` takes the uuid or the short id. A
stale one exits 1 with `Session not found`.

**It cannot gate.** With no terminal, `crush run` wrote a file without asking,
and so did `--normal`, the flag documented as "ask before running commands".

**The brief goes through `CRUSH_GLOBAL_CONFIG`, which replaces, not adds.**
Pointing it at a directory drops `~/.config/crush/crush.json`. Providers that
`crush` itself set up live in the *data* dir's `crush.json` and still load. So
the directory we hand it holds a copy of the operator's global config with the
brief appended to `options.context_paths`. A config that is not plain JSON is
left alone and the session runs without the brief. `--prompt` replaces a
built-in prompt and is not an append. **`crush dirs` prints to stderr**, which
cost a silent brief-less first attempt. `crush models` lists its whole
catalog (~1,900), so `/model` filters it to providers named in a config file.
`cargo test -- --ignored live_crush` checks brief, session id and resume
against a real model (point `XDG_CONFIG_HOME`/`XDG_DATA_HOME` at a scratch
crush setup). **Unverified:** crush from a real chat thread, and on a Mac.
crush also makes a `.crush/` directory in the working tree, as it does when
run by hand.

## ACP adapter (opencode, copilot, grok)

`src/acp.rs` is one generic Agent Client Protocol client — JSON-RPC 2.0, one
object per line, over the stdio of one long-lived `opencode acp`, `copilot
--acp`, or `grok agent --no-leader stdio`. Everything ACP leaves to the agent
(how to launch it, how to make it ask, where the brief goes) is in `Profile`,
and nothing else in that file knows which agent it is talking to. Another ACP
agent is a `Profile` arm and a row in `AGENTS`.

**ACP carries the question; whether one is ever sent is the agent's own
config.** opencode's default config allows everything, so out of the box no
`session/request_permission` arrives and an "ungated" agent looks exactly like
one with nothing to ask — the same trap as Claude's failed hook registration.
The gate is `OPENCODE_CONFIG_CONTENT` with `permission: {"*": "ask"}`, merged
into whatever the operator already set there. A more specific rule in
opencode's own config files still wins, deliberately. Copilot asks by default,
except for commands it judges read-only — **`ls` runs without a question on
copilot**, so test its gate with something that writes (`touch b.txt`).
`COPILOT_ALLOW_ALL` is scrubbed so an inherited one cannot turn that off, and
copilot's session reply carries an `allow_all` config option: one reported
`on` is set `off` before the session is used, and a session that refuses does
not start. Grok asks by default: with no mode set, `grok agent` starts in ask
mode. Do not pass `--always-approve`, and do not set `_meta.yoloMode` or
`autoMode` — either one answers the questions itself, and a session that never
asks looks exactly like one with nothing to ask. Client fs and terminal
capabilities stay off, so grok runs its own tools and the gate sees them.
`configOptions` has no `allow_all`, so the copilot turn-off does not fire.
`--no-leader` keeps the process off a desktop leader socket. Verified on grok
1.0.92: a write raised `session/request_permission` with `kind: "edit"` and
options `allow_once`, `allow_always`, `reject_once`. Beyond that, **there is
no handshake that confirms the gate** — ACP has no "you will ask me" in
`initialize` — so it is confirmed by a live turn, not per spawn. Re-check it
whenever any of these CLIs moves. `STARTUP_TIMEOUT` is 30s. A warm
`session/new` on that grok finished inside it; a cold one took about 50s once.
If spawn fails with "did not answer session/new within 30s", that is the
number to revisit.

**Reject ends opencode's turn; copilot's carries on.** Answering a permission
request with the `reject_once` option makes opencode stop and reply to
`session/prompt` with `stopReason: "cancelled"`, not carry on without the
tool. Copilot reports the call refused and finishes the turn normally. The adapter remembers
a denial happened during the turn and says "stopped at the tool call that was
denied" rather than a bare "cancelled", which reads as a fault. ACP also has no
field for a reason, so `/deny <why>` loses the why.

**The turn ends at the `session/prompt` *reply*, not at any notification.**
Updates stream as `session/update`; the reply carries `stopReason`. A cancel
is a `session/cancel` notification, answered by that reply as
`"cancelled"` (~50ms in practice) — by which time the core has moved on. The
pending prompt is therefore marked *silenced* on cancel, or its late reply
would end whatever turn started next.

**A tool call arrives in pieces.** `tool_call` at `pending` carries only
`cwd`; the command arrives in the first `tool_call_update`. Updates are merged
per `toolCallId` (including `rawInput`, key by key) and the call is announced
once, as soon as its input says more than a working directory — at
`pending` on copilot, which never sends `in_progress` at all (its calls go
`pending` → `completed`, so waiting for a running status would show a long
command only after it had finished). `kind` maps onto Claude's names
(`execute`→`Bash`, `edit`→`Edit`, `delete`→`Delete`, …) so the renderer and
`GATED_TOOLS` need no ACP knowledge; `Delete` and `Move` were added to the
gate list for this.

**Resume is `session/resume`, preferred over `session/load`.** opencode
advertises both; copilot only `load`, which *replays the whole transcript* as
`session/update`s before it answers. Those are swallowed (`replaying`) —
verified on copilot: a resumed session answered from the earlier turn and
none of that turn reached the output. A resume that fails starts a new session and says
so in the chat, rather than leaving the thread unable to start.

**Model is a config option, not a flag.** Current ACP reports it as a
`configOptions` entry of category `model` in the session reply; changing it is
`session/set_config_option`, which refuses an unknown id with a reason
(`model not found: opencode/nope`; copilot: `not one of this session's
models`). The older `models` / `session/set_model` shape is also read; copilot
sends both shapes, and lists `auto` twice, hence the dedupe. The copilot
account on this machine is offered only `auto`. Grok sends both shapes; the
catalog prefers `configOptions` id `model`, and `session/set_config_option`
takes the id as a string (`value: "grok-4.6"`), not `{"value": …}` — that
object is Invalid params (`SessionConfigOptionValue`). Before a session
exists, `/model` runs `grok models` and reads the `* ` / `- ` lines
(`grok-4.7 (default)` loses the suffix). An unknown id comes back Invalid
params, data `unknown model id`. `/model default` sets back the value
the session reported before anyone asked — ACP has no unset. opencode remembers
the model per session, so a resumed one starts on what it last ran. Grok's
resume (`session/resume` with `sessionId`, `cwd`, `mcpServers`, no `_meta`)
succeeded on 1.0.92 and did not replay the transcript; the reply carried
`models` and `configOptions` again.

**agy (Antigravity) is `agy acp`**, verified on 1.5.25 by speaking ACP to it
directly and through `omatether repl --agent agy`. Its default mode asks:
a shell write raised `session/request_permission` with options `allow` /
`deny`, and a deny left the file unwritten and finished the turn normally,
as on copilot. Do not pass `--dangerously-skip-permissions` or set a mode.
The brief goes in `_meta.antigravity.systemPrompt.append` on `session/new`
(advertised in `initialize`'s `_meta.antigravity.systemPrompt.append: true`).
A bare `_meta.systemPrompt` (string or `{append}`) and `_meta.rules` are
accepted and silently ignored, and only the namespaced one made the reply
carry the marker word. The model is `configOptions` id `model`. Base ids
(`claude-opus-5-5`) and the effort-suffixed ids from `agy models`
(`claude-opus-5-5-high`) are both accepted, and an unknown id is `-32602
Unknown model ID`. `session/resume` works. **Unverified:** agy from a real
chat thread.

**The brief is a file for opencode and copilot.** ACP has no system-prompt
field. It is written under
`$XDG_STATE_HOME/omatether/brief/<sha256 prefix>/<agent>/` (0700/0600), and
handed to opencode as an `instructions` entry and to copilot through
`COPILOT_CUSTOM_INSTRUCTIONS_DIRS`. **For copilot the layout is the whole
trick, and listing is not loading.** An `AGENTS.md` in a custom dir shows up in
`copilot instruction list` — as a "nested" instruction — and is then not
applied; this file once said it worked on the strength of that listing. What
copilot obeys is `.github/instructions/*.instructions.md` there, listed as a
repository instruction. `cargo test -- --ignored live_brief` spawns opencode,
copilot and grok through this adapter with a brief that demands a marker word
and checks the reply carries it; run it when any of those CLIs moves.

**Grok's brief is `_meta.rules` on `session/new` only.** It appends to the
system prompt; `systemPromptOverride` replaces the prompt, so it is not used.
Top-level `grok --rules` is accepted by clap and does not reach `grok agent
stdio` (`grok agent --rules` and `grok agent stdio --rules` are unexpected
arguments). `GROK_CONFIG` cannot carry rules or a permission mode, and writing
`~/.grok/rules` or a `.grok/rules/` in the working tree would change every grok
on the machine, including the desktop one. The field is not sent on
`session/resume` or `session/load`: a session created with the rules keeps
them, and the docs do not say `rules` applies on resume. Verified on grok
1.0.92: a new session whose rules demanded the marker replied `PINEAPPLE`.

Verified against opencode 2.3.2 and copilot 1.0.114 through `omatether repl`:
a turn, a tool call allowed and denied, `/model`, resume across two processes;
on opencode also `/model` switch and default, and `/cancel` then a fresh
turn. The brief through `serve` from Telegram: opencode's own reasoning for
the reply cites "the phone chat instructions" (read back from its store,
`~/.local/share/opencode/opencode.db`, table `session_message` — opencode
2.3.2 has no `export`). **Unverified:** copilot from a real chat thread, and
`/model` switching on copilot (an account with more than `auto` is needed to
see one succeed). Grok's protocol (ask-mode write, `_meta.rules`,
`session/set_config_option` with a string model id, resume without replay)
was checked by speaking ACP to grok 1.0.92 directly, and a one-shot
`omatether repl --agent grok` completed a turn on that version (ready as
`grok-4.7`, the reply was the word asked for, and the repl reported the
gate). Grok also emits a run of `_x.ai/*` notifications during setup; they
are `AgentEvent::Unknown`, which the core only `tracing::debug`s, so a chat
stays quiet while the repl prints each one. **Unverified:** grok from a real
chat thread, and the brief through this adapter's spawn — the repl passes no
brief, so `_meta.rules` on that path is what `cargo test -- --ignored
live_brief` checks.

## No tmux tier (removed 2026-12-08)

omp and crush used to run through `omarchy-agent --inline` in a detached tmux
session. It was removed because from a phone it was launch-and-forget. The
chat got a `tmux attach` line and never a reply. Nothing could gate it, since
`omarchy-agent` applies each agent's own auto-approve flags. A follow-up was
typed blind into a TUI that might be showing a menu or a y/n prompt, and
`/model`, `/effort` and the handoff journal had nothing to work with. crush
moved to `crush run` (above). omp has no adapter: a thread saved under it gets
"unknown agent" at its next spawn. **The rule that came out of it: an agent is
added only through a structured mode of its own CLI, one that can answer in
the chat.** If a terminal tier ever comes back, the hard-won detail was that
`send-keys` needs `-l --` (without `-l` a message of `C-c` interrupts the agent
instead of being typed). It is in git history with `src/tmux.rs`.

## Omarchy is optional

The project started on Omarchy and keeps the name, but nothing requires it.
Two things key off it, both by detection, never by a flag: the default agent
(`OMATETHER_AGENT`, then `omarchy-default-agent`, then the first installed CLI
of the agents we drive — `agent::default_agent`), and `/new`'s `~/Work`, which
is simply absent on most other machines, and then `/new` keeps the thread
where it was. `cargo test` is green with Omarchy off `PATH` as well as on it.

## macOS

Built for, type-checked and tested in CI, and **never run on a Mac by
anyone yet**. Everything below that touches `launchctl` is unverified; the
plist was checked with Python's `plistlib`, which reads the same format.

**launchd has no `EnvironmentFile`, so `serve` reads the env file itself.**
The alternative was putting credentials into the plist's
`EnvironmentVariables`, in `~/Library/LaunchAgents`, which is not where a bot
token belongs. `main` loads it before the tokio runtime is built, because
`set_var` is only sound while nothing else is reading the environment. Values
already in the environment win, so systemd's copy and a hand-exported test
value both behave as before.

**A loaded LaunchAgent does not re-read its plist.** `kickstart -k` restarts
the process with the plist launchd already holds; a rewritten plist needs
`bootout` then `bootstrap`, and `bootstrap` straight after `bootout` is known
to fail with "Input/output error" while the old job is torn down, hence the
retry. A job someone `launchctl disable`d refuses to bootstrap with an error
that does not say why, hence the `enable` first.

**The plist names the binary as invoked, not canonicalized**, unlike the
systemd path: through Homebrew that is the `bin/` symlink, which survives
`brew upgrade`; the Cellar path behind it is versioned and does not.

**No `/etc/hostname` on macOS** — `core::hostname` falls back to `uname -n`
(`name.local`), once, cached, and warmed in `Core::new` so the spawn never
happens on the core's task. **The Tailscale CLI is inside the app bundle**
(`/Applications/Tailscale.app/Contents/MacOS/Tailscale`) unless the user
installed it onto `PATH`; `mcp::tailscale()` falls back to it.

**macOS's temp directory is behind a symlink** (`/var` → `/private/var`), and
the send-file check answers with canonical paths, so a test that compares
against `temp_dir().join(…)` passes on Linux and fails on a Mac. Canonicalize
the scratch directory first. `TMPDIR=<a symlink to a real dir> cargo test`
reproduces it on Linux.

Type-checking for macOS from Linux needs no Mac: the only obstacle is the C
in sqlite and ring, and `cargo check` never links, so a stub `clang` that
writes empty objects is enough (`CC_aarch64_apple_darwin=<stub>
AR_aarch64_apple_darwin=ar cargo check --target aarch64-apple-darwin`). It
must be *named* `clang`, or cc-rs falls back to MSVC flags and writes with
`-Fo`.

## Windows

Native `x86_64-pc-windows-msvc` support is isolated in `src/platform.rs`,
`src/windows_task.rs`, and `#[cfg(windows)]` blocks in `src/control.rs` and
`src/channel/listen.rs`:

- **Target-scoped dependencies:** `windows-sys` lives under
  `[target.'cfg(windows)'.dependencies]` and `libc` under
  `[target.'cfg(unix)'.dependencies]`, so Linux and macOS never compile or link
  any Windows crate.
- **Control IPC:** `src/control.rs` uses a local Named Pipe
  (`\\.\pipe\omatether-<hash>`) with `first_pipe_instance(true)` and
  `reject_remote_clients(true)` instead of a Unix domain socket.
- **Spawning & cancelling agents:** `platform::tokio_command` resolves
  `PATHEXT`, unwraps npm `.cmd` shims to `node <script>` directly (avoiding
  `cmd.exe` quoting and its 8 KB limit), sets `CREATE_NO_WINDOW`, and attaches
  each session's child to a `ProcessJob` (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`)
  so `/stop` terminates the whole process tree.
- **Background runner:** `omatether setup` registers a least-privilege per-user
  Task Scheduler job (`Omatether`, `ExecutionTimeLimit = PT0S`, starts at logon)
  invoking `omatether.exe serve --dir <home> --log-file <log>`. `init_logging`
  detaches the console (`FreeConsole`) when `--log-file` is set.
- **Directories & skills:** Falls back to `%APPDATA%` (config) and
  `%LOCALAPPDATA%` (state/data); `omatether skill install` copies `SKILL.md`
  directly instead of requiring Developer Mode symlinks.
- **Verified on CI (`windows-latest`)**; live end-to-end check on a Windows
  machine with real agent CLIs and Task Scheduler is still pending.

## WeChat

`src/channel/weixin.rs` speaks Tencent's iLink bot API
(`ilinkai.weixin.qq.com`), the protocol of the ClawBot plugin; the reference
client is `@tencent-weixin/openclaw-weixin` 2.4.10, whose version we send as
`channel_version`. There is no other official API for a personal account
(Official Accounts and WeCom are different products). Login is a QR code
(`weixin_setup.rs`): `get_bot_qrcode?bot_type=3`, then poll
`get_qrcode_status` until `confirmed`, which carries the bot token, bot id,
base URL and the scanner's user id — that user id becomes the allowlist.
Codes last ~2 minutes; setup refreshes up to `MAX_REFRESHES`. Verified live
end to end on 2026-12-10.

- **No edits**, so it uses whole-turn delivery like Photon; parts are 2000
  chars, 1.2s apart.
- **Every reply needs the peer's latest `context_token`**, persisted with the
  `getupdates` cursor in `state/weixin/<account>.json` (0600, atomic). A -2
  saying "prepare failed"/"unknown error" means the token went stale: retry
  once without it. Any other -2 is a rate limit.
- **-14 is an expired session**: the poller logs it and sleeps an hour; the
  fix is `omatether weixin-setup` and a restart.
- `message_type` 2 is our own echo and is dropped; group messages and
  senders off the allowlist are dropped too.
- **Pictures, files and videos** travel through WeChat's CDN
  (`src/channel/weixin_media.rs`), AES-128-ECB with PKCS#7 padding (`aes` +
  `md-5`). Inbound items are fetched only after the allowlist check and saved
  to the inbox (voice stays WeChat's own transcript because its audio is SILK).
  Outbound files request an upload URL via `ilink/bot/getuploadurl`, POST the
  ciphertext to the CDN (`x-encrypted-param`), and send the media item with
  `aes_key` encoded as base64 of the 32-char hex key (captions go first as a
  separate text message).
- `X-WECHAT-UIN` is a fresh random u32 per request, as the reference does.

## Telegram

**`getUpdates` is exclusive.** Two pollers on one bot token steal each other's
messages — this is why omatether needs its own bot, separate from Hermes.
Outbound `sendMessage` on a shared token is fine.

Roughly one message per second per chat, and `editMessageText` draws on the
same budget, hence the 1.5s debounce. 429s carry `parameters.retry_after` and
are expected traffic, not an anomaly.

**The waiting happens in the thread's outbox, never in the adapter.** A 429
becomes a `RateLimited` error the adapter reports; `src/outbox.rs` decides
whether to wait and retry. It used to sleep inside `Telegram::call`, which is
inside the core's one `select!` loop — so one rate-limited chat stopped every
other chat on every channel — and then bailed anyway, losing the message it had
just waited for. If you add a channel, report the platform's retry hint rather
than acting on it.

**Buttons outlive their question**, so `callback_data` carries a per-question
token (`allow:<token>`) and a tap naming a question that is no longer open is
refused rather than applied to whatever is pending now.

**A message is not always `text`.** A photo or a document carries its words in
`caption`, and a voice note carries none at all. Reading only `text` dropped
both — silently, with nothing in the log and nothing in the chat, which from a
phone is indistinguishable from the bridge being down. Captions are read as
prompts, the file itself now comes down with them (see "Attachments"), and
whatever is left with neither words nor a file — a sticker, a location — comes
through as `InboundKind::Unsupported` so the sender is told rather than ignored.
If you add a channel, the rule is: an allowed user who sent something always
gets an answer, even if the answer is "I cannot read that".

**A failing poller used to say nothing useful.** `getUpdates failed: telegram
getUpdates` was the whole warning — `{e}` prints only anyhow's outermost
context, which here is just the name of the call. The cause (a timeout, DNS, a
409 from a second poller on the same token) is in the chain and needs `{e:#}`.
Recovery is logged too: without it, a poll that fails for twenty minutes and
then works again leaves no timeline for "my message got no reply" to sit
against.

**And printing that chain put the bot token in the journal.** The token is in
every Bot API URL's path, reqwest's `Display` quotes the URL it failed on, and
`{e:#}` reaches it — so one network outage wrote the token to the journal on
every poll, 110 times in an hour, under `omatether::channel::telegram`. Every
reqwest result built from `base` or `file_base` now goes through
`telegram::scrub` (`reqwest::Error::without_url`) before it gets context,
`error_for_status` and the body reads included; `telegram_setup` uses it too.
A log is pasted into issues and scrolled past on a shared screen far more
freely than `~/.config/omatether/env` is read. Nothing else leaks this way:
Photon's secret travels as a header and its URL carries only the project id.

**Telegram renders nothing without a `parse_mode`, and the mode has to be
HTML.** A turn is markdown — the agents write it — so it used to arrive as raw
`**asterisks**` and visible backticks. `MarkdownV2` is not the fix: it requires
`.`, `-`, `(`, `!` and eleven more characters to be escaped everywhere they are
not markup, so ordinary prose fails to parse, and a message Telegram cannot
parse is a 400 — a *lost* reply, not an ugly one. Legacy `Markdown` still trips
on the unbalanced `*` that streaming produces on nearly every flush, because a
turn is sent mid-sentence. HTML has three characters to escape and cannot be
unbalanced, since `src/channel/markup.rs` emits every tag itself.

That converter is deliberately stricter than CommonMark about emphasis, and it
is the same rule as never truncating a permission question: **markup that fires
by accident deletes its own delimiters.** CommonMark renders `ls /tmp/*_cache*`
as `ls /tmp/_cache` and `/a/_b_/c.rs` as `/a/b/c.rs` — a name that is not the
one the agent used, with nothing on screen to say so. So `_` is never emphasis
(in a chat about code it is `file_path` and `__init__`), and `*` only opens at
the start of a word and closes at the end of one. Permission questions skip the
renderer entirely, as they do on Photon.

**Telegram validates entities before it resolves the chat**, which is a free
test rig: `sendMessage` with `chat_id: 0` answers `can't parse entities: …` for
HTML it rejects and `chat not found` for HTML it accepts, and nothing is
delivered to anyone either way. Every rendered string in `markup.rs`'s tests,
plus a realistic turn, was checked against the live parser that way — the
unformatted fallback in `call_rendered` has never had to fire.

**A chat action expires after about five seconds and cannot be withdrawn.**
So the working indicator is a heartbeat, not a switch: the core re-sends it
every 4s while a turn is running and there is nothing else on screen yet, and
`typing(_, false)` is a no-op here because there is nothing to withdraw. It is
also the one job `src/outbox.rs` does *not* retry through a rate limit —
waiting out a 429 would park the thread's queue, with the turn's actual text
behind an indicator that is stale by the time it lands.

**A long turn pages; it does not spill.** Once the turn's message reaches
`PAGE_BUDGET` (3500) it is sealed — edited one last time to its final text —
and the turn carries on in a new message. That is `OutJob::Seal`, one job
rather than `Turn` + `NewTurn` so a full queue cannot accept half the pair. Spilling
used to happen here, and on a streaming channel it was worse than
inconvenient: every tick of a long turn wrote a new file, and the live message
turned into an ssh pointer the moment it passed 2500, hiding the progress.
Two rules in the cut, both in `render.rs`. **A page is only cut where nothing
in front of it can still change** (`TurnRenderer::composed` reports how far
that is): prose only grows at the end, but the newest tool line is rewritten
on every call in its run, and a sealed message is never edited again — a
"▸ 2 tools" sealed mid-run says 2 for good. And **a cut inside a code block
closes the fence and reopens it**, language included, on the next page;
`markup.rs` reads each message on its own, so the rest of the block would
otherwise render as prose, with `*` and `_` in the code eaten as emphasis.
**Unverified:** paging against the live bot. The unit tests cover the cut and
the outbox; a real multi-page turn has not yet been watched arrive.

**Only forum topics are separate threads.** Plain replies in a group also set
`message_thread_id`; treating those as threads scatters one conversation into a
session per reply chain.

## Photon (iMessage)

**A shared line cannot initiate a conversation.** Sending to a phone number
with no existing space is refused with `AuthenticationError: [spectrum-imessage]
Target not allowed for this project`. This is not a bug and does not affect
normal use — omatether only ever replies into a space that messaged it first
— but it means you cannot test outbound before texting the line.

**Hermes runs its own Photon sidecar on port 8789.** Ours defaults to port 0,
meaning "ask the OS for a free one". Do not reintroduce a fixed default; losing
that race is a certainty, not a chance.

**Spectrum envelopes its replies**: `{"succeed":true,"data":{"users":[…]}}`, so
lists are two levels down, and application errors arrive as **HTTP 200 with
`succeed:false`**. Checking the status alone reports success for a failure —
that bug once claimed a correctly configured project had zero users and nearly
led to re-registering it.

The sidecar in `vendor/photon-sidecar/` is **ours**, not a copy of the Hermes
plugin — depending on a path inside the Hermes install tree is the opposite of
this project's point. The SDK usage was learned from it. `npm install` there is
required; `node_modules` is gitignored.

Where the binary looks for that directory is resolved **at runtime**, not
baked in at compile time (it once was `env!("CARGO_MANIFEST_DIR")`, which
dies the moment a packaged binary meets a machine with no source tree):
`OMATETHER_PHOTON_SIDECAR_DIR`, then the packaged
`/usr/lib/omatether/photon-sidecar`, then `~/.local/share/omatether/`, then
the vendored copy. A source checkout and a package both need nothing set.

`PHOTON_SIDECAR_WATCH_STDIN=1` makes the sidecar exit on stdin EOF, which binds
its life to ours for free when spawned with a piped stdin.

**`space.typing(...)` is not a method on a Space, and optional chaining hid
that.** The sidecar called `await space.typing?.("start")`, which is
`undefined`, so the call evaluated to nothing: no request, no error, no log,
and a `{ok:true}` back to Rust. The typing indicator had never once appeared.
The names the SDK does have are `space.startTyping()` / `space.stopTyping()`
(sugar over `space.send(typing("start"|"stop"))`) — verified by reading the
space wrapper in the installed `@spectrum-ts/core` 12.7.0 bundle, which builds
exactly those two. `?.` on a method you believe exists buys nothing and costs
the error that would have told you.

**Unlike Telegram's, this indicator does not expire**, so `/typing` takes a
`state` and the stop half is load-bearing: without it a chat is left showing
three dots for an agent that finished, was interrupted, or had its session
dropped by `/cd`. The Rust side checks the HTTP status on this call for the
same reason the `succeed:false` lesson below exists — silence was the failure
mode last time.

**iMessage can never edit a sent message**, which is why `Channel::can_edit`
exists and why a turn on Photon arrives whole at the end with only a typing
indicator meanwhile.

**`format: "markdown"` on the sidecar's `/send` is not a hint — the adapter
*parses* the string** and sends plain text plus native emphasis ranges, so
`**bold**` becomes real bold and a literal `*` is consumed rather than shown.
Prose wants that; a permission question quoting a tool's own arguments does not,
so it asks for `"text"` and the field defaults to `"text"` — the direction that
cannot silently rewrite anything is the one you get by forgetting. Code spans
come out as Unicode mathematical monospace: readable, not pasteable, and worth
it from a phone. The renderer also refuses text that renders to nothing at all
(`**`, an HTML comment), which is a bad reason to lose a message, so the sidecar
falls back to plain text on that one error — it is raised before anything is
sent, so the fallback cannot double-send.

**A swipe-reply is `{type:"reply", content, target}`, and it used to lose its
words.** The sidecar read `part.text` off the wrapper, found nothing, and the
reply reached the core as an empty message. It is unwrapped now (read out of
`@spectrum-ts/imessage`'s inbound builder, 12.7.0), and `target.id` goes to
Rust as `replyTo`, with any `p:<n>/` part prefix dropped. That id is the same
GUID `/send` returns, so `SentIndex` in `photon.rs` maps it back to the task
that sent it, and the core focuses that task (`Core::follow_reply`). It is
memory only, so after a restart a reply to an older message goes to the task
in focus. Verified 2026-11-28: a real swipe-reply from a phone reached the
task that sent the message. The sidecar logs `message … replies to <guid>` for
each one; that GUID should match a `messageId` that `/send` returned. Also
verified 2026-11-28: a reply inside a thread that the person started reaches
the right task too, so iMessage reports the replied-to message rather than the
thread's root (`threadOriginatorGuid`, the SDK's fallback).

**A textless message was dropped twice over.** The sidecar only broadcast events
with a non-empty `text`, and `parse_event` dropped them again, so a voice note
or a bare image vanished with nothing in the chat and nothing in the log — the
Telegram bug above, in a second place. Both now carry it through as
`InboundKind::Unsupported`. The order in `parse_event` is load-bearing: the
allowlist runs *first*, because a stranger gets silence rather than a reply that
confirms the number is a bridge.

## MCP (other agents on the tailnet)

**A channel, not a side door.** A tool call becomes an `Inbound` on thread
`mcp:<caller node>:<session>`, so sessions, `/cd`, `/agent`, auto mode and
the store all work unchanged. The only thing the core learns is
`Channel::audience() == Agent`, which swaps the phone brief for one that asks
for a complete, self-contained final message.

**The caller has to know when it has the whole answer, and nothing in the
chat channels said so.** Typing-off looked like the signal and is not: a
command answered on the spot never raises the indicator, and on an editing
channel it drops while the turn is still running. So the core announces
`Channel::idle` (an `OutJob::Idle`, behind the turn's last pages) once per
stretch of work, from `announce_idle` after every inbound, agent event and
release. Two traps, both with tests: busy is `turn_running`, **not** the
session's busy flag, which Claude clears a few events before the turn's last
one — an idle then lands ahead of the answer. And `handle_inbound` forgets the
thread's idle *before* handling, or a second `/status` on an idle thread is
never announced and its caller waits out the full `wait_seconds`.

**Tailnet only, three ways.** Bound to the `tailscale ip` addresses alone
(retried every 15s until Tailscale is up, so boot order cannot take Telegram
down); a peer outside 100.64/10 and fd7a:115c:a1e0::/48 is dropped; and every
request's peer must answer `tailscale whois`, which is also where its name
comes from. A request carrying `Origin` is refused, since only a browser sends
one (DNS rebinding). No token by design: a tailnet node is already an
authenticated device. Auto mode stays on, as everywhere — the owner chose that.

**Transport is the JSON half of Streamable HTTP** — POST in, JSON out, 202 for
notifications, 405 for GET, no SSE and no session header. Long turns are
`wait_seconds` (default 45, under most clients' 60s) then `running`, picked up
by `get_result`; one exclusive request per session, `/stop`/`/allow`/`/deny`
get through anyway. Verified end to end against a real Claude turn with curl
over the tailnet address: answer, resumed conversation, busy refusal, stop,
file returned as a resource. A real MCP client on another node works too:
the owner reported (2026-12-09) a working connection from their Grokbot
cloud machine. **Unverified:** Claude Code or Codex as the client.

**`local` mode adds the loopback, and keeps the key** (`OMATETHER_MCP=local`
or `tailnet,local`; `on` still means the tailnet alone). The owner asked
whether localhost could go keyless, like the web page's pairing-free
loopback. It cannot: the agents this service spawns are programs on this
machine, and a keyless port would let one in a `/auto off` thread run its own
session with auto on, around everything the control socket keeps from it. A
loopback caller is node `local`, is never `whois`ed, and is not narrowed by
`OMATETHER_MCP_ALLOWED`. An offer made `--node local` can be claimed over the
loopback only, and a tailnet device that happens to be named `local` cannot
take it. Verified 2026-12-09 on a scratch `serve` (env stripped of every
`OMATETHER_*`): 401 without a key, local offer claimed once then 404, `Origin`
refused on `::1`, and a real haiku turn answered over `127.0.0.1`.

**API keys, because the tailnet is not proof.** The owner asked for it after
the first outside agent connected: a tailnet node says which device, not which
program on it, and the tailnet holds a VPS. `src/mcp_keys.rs` stores
SHA-256 only (`~/.config/omatether/mcp-keys`, 0600, written by temp+rename),
and the file is read on every request so `mcp-key add`/`revoke` need no
restart — a restart is what cuts off the chat turn that is running. Fails
closed: no keys, no calls. The 401 deliberately has no `WWW-Authenticate`,
which would send MCP clients hunting for OAuth metadata that does not exist.
Sessions are keyed by **key name**, not node (`mcp:<key>:<session>`), so two
agents on one machine do not share a conversation; threads made before keys
existed are orphaned under their node name, harmlessly.

**Never put a key where the owner's chat can see it.** `mcp-key add` prints
the key, and an agent driven from Telegram that runs it — or sends the file
it wrote — has put a shell credential into chat history. That happened twice
and both keys were revoked. `mcp-key offer <name> --node <device>` is the
way: the offer file (`mcp-key-offers`, beside the keys) holds no key at all;
`POST /claim` from that exact device (by `whois` of the connection) makes the
key, stores its hash, closes the offer first and returns the key once. No key
is required to call `/claim`, so it is the one unauthenticated path: it does
nothing unless an unexpired offer names the caller's node.

**A "running" reply carries progress, not a stream.** MCP progress
notifications reach the client's UI and never the calling model, so they
would not help the agent decide anything. Instead `Channel::wants_progress`
makes the core send `compose_log` (the `/log` view) through the outbox as it
changes, and the MCP channel shows its newest 3000 characters under "still
running". Progress arriving after `idle` is dropped, or a finished turn's
steps would show under the next request.

**Inbound files reuse the chats' path whole.** `run_task.files` is decoded in
`Mcp::receive`, saved by `inbox::save` (0600, pruned at a week, same 20 MB
ceiling) and handed to the core as `Attachment`s, so `compose` writes the same
`[attachment: …]` lines a phone's photo gets. A file that fails to decode or is
too big is still an attachment, carrying its reason, so the agent says so
instead of the file vanishing; only a malformed `files` argument is a tool
error. The request cap is 64 MB because of this — base64 is a third bigger
than the file. Verified end to end: a JPEG and a text file sent over the
tailnet, opened and read back by a real Claude turn.

## Web (a chat page served from here)

`src/channel/web/`: HTTPS + one WebSocket, the page compiled in
(`assets/`, no build step). Off unless `OMATETHER_WEB` lists one or more of
`tailnet`, `lan`, `local`. `lan` binds `[::]` and drops any peer outside the
enabled modes before TLS; without `lan`, `local` binds loopback and `tailnet`
binds Tailscale addresses (MCP's `bind`) independently so a slow Tailscale
start never blocks localhost. A loopback page under `local` mode needs no
pairing. The wildcard for `lan` is deliberate: a DHCP lease that moves under a
running `serve` must not break it.

**HTTPS from omatether's own CA, not self-signed, not app-layer crypto.**
iOS refuses a WebSocket under a certificate it does not trust even after the
page's warning is tapped through, and a page with a certificate error is not
a secure context (no home-screen app, no service worker, no push). Encrypting
in JS over plain HTTP is worse than nothing: `crypto.subtle` is off on an
insecure page, and anyone on the Wi-Fi can rewrite the page and take the key.
The CA (`~/.config/omatether/web/ca.{key,crt}`) is **name-constrained**
(critical) to private/CGNAT/ULA/link-local/loopback IPs and `local`,
`ts.net`, `localhost` and the hostname, so a leaked `ca.key` cannot MITM a
public site on the owner's phone. Verified with OpenSSL: a leaf for
`www.example.com` signed by it fails "permitted subtree violation". Leaves
are made per *local address the connection arrived on*, cached a week, and
carry `<host>.local` and the MagicDNS name. **Changing the CA's shape means
every phone reinstalls it**, so think twice.

**Pairing reuses `mcp_keys` with a different file** (`web-devices`; offers
go in `web-devices-offers` — `offers_path` keeps `mcp-key-offers` for the
MCP file). An offer's "node" is the SHA-256 of the normalized code, so the
offers file never holds a usable code. Ten wrong codes per ten minutes
locks pairing. The key lives in the page's `localStorage`, rides as the
first WebSocket frame (browsers cannot set headers on one) and as `Bearer`
on `/api/upload` and `/api/file/<id>`, and is re-checked against the file on
every frame and every keepalive, so `web revoke` cuts an open page.
`localStorage` rather than a cookie because an iOS home-screen app does not
share Safari's cookie jar.

One chat (`web:owner`) for every paired device; the last 300 messages are
sent whole on every (re)connect — that is the resync, so a phone that slept
shows the turn as it is. They are also kept in `web-history.json` beside
`state.db` (0600, temp+rename), written at most once a second off the
core's task, so a restart does not empty the page — the owner hit exactly
that on day one, because every restart (including the ones that deploy a
change) wiped it. A question still open at the restart comes back marked
expired: the turn that asked is gone and the core would refuse the tap. A
damaged file is an empty chat with a warning, never a channel that will
not start. `markup::to_html` output goes to
`innerHTML` because that converter escapes everything and emits only its
own tags and allowlisted link schemes; nothing else in the page builds HTML.
Strict CSP, `'self'` only.

Verified against a scratch `serve` (isolated `XDG_CONFIG_HOME`, every
`OMATETHER_*` the live unit exports unset — an agent driven by the live
service **inherits the bot token**, so a scratch `serve` without `env -u`
would have been a second Telegram poller): OpenSSL chain checks on the LAN,
tailnet and loopback addresses; pairing (wrong code, cross-origin refused,
reuse refused); a real Claude turn over the WebSocket that streamed, raised
Allow/Deny under `/auto off`, settled to its answer and sent a file back;
an upload read by a turn; revoke cutting an open socket; the page in
headless Chrome over CDP. Then on the owner's own phone over the tailnet
(2026-12-06): CA installed, pairing link, chat working — so the
name-constrained CA is accepted there. **Unverified:** the LAN path from a
phone, Android, and how the socket behaves across iOS suspending the page.

The command menu (the `/` button, and suggestions while the message is a
bare `/word`) comes from `channel::COMMANDS`, the same list Telegram's
`setMyCommands` registers, sent in the `hello` frame. A command marked as
taking an argument is filled in on tap; the rest are sent at once, as
Telegram's menu does.

**Web Push is `web/push.rs`, on `ring`, no push crate** — VAPID is an ES256
JWT and the payload is RFC 8291 `aes128gcm`, and ring has every primitive;
the crates bring OpenSSL or a second HTTP stack. The VAPID key is
`~/.config/omatether/web/vapid.key` (0600, base64 PKCS#8); subscriptions
are `web-push.json` beside `state.db`, tagged with the device that made
them and dropped when that device is unpaired or the service answers
404/410. Endpoints are allowlisted to Apple/Google/Mozilla/Microsoft push
hosts, since a subscription is a URL this machine POSTs to. A notification
goes on `Channel::idle` — the core's "done with what this thread sent",
which also fires for a waiting question — about the newest message, only
if it is not the person's own, only once per message (`pushed`), and only
when **no open page reports itself visible** (`{"t":"seen"}` frames on
connect and `visibilitychange`); a page in front of someone already shows
the reply. `JWT sub` is the project URL: Apple rejects a token without one,
and the owner's address does not belong in it. The payload (a 240-char
preview) is end-to-end encrypted to the phone; the push service sees only
that something was sent.

Verified: a headless Chrome subscribed through the bell to a real FCM
endpoint, and FCM accepted the send (2xx), so the VAPID token is right; the
encryption was decrypted by an independent Node implementation written
from the RFC (`cargo test -- --ignored push_interop` prints a body to
check). **Unverified:** a notification arriving on a phone — headless
Chrome holds no push connection, so nothing was shown there — and whether
Apple's push service accepts a subscription from a page served under a
user-installed CA. On an iPhone the bell appears only in the home-screen
app (iOS 16.4+), never in Safari itself.

## Attachments

**A file becomes a path in the prompt, not an upload.** `src/channel/inbox.rs`
writes the bytes under `$XDG_STATE_HOME/omatether/in/<thread>/` and
`core::compose` appends one `[attachment: name — /path (mime, size)]` line per
file after the person's words. That is the only reason this works across every
agent at once: every one of them is a CLI with filesystem tools, so a path is
the single representation every one of them can act on. Base64 up a vision
API would have been separate work for each agent. Seam B never learned about it —
`Agent::prompt` still takes a `&str`.

**The download happens after the allowlist, on both channels, and that shapes
both adapters.** `Telegram::parse_update` and `photon::parse_event` stay pure
functions that *name* the files (`Want` / `Wanted`) and hand them back to their
poll loop, which fetches only for a sender that passed. Two things fall out.
The parsers stay testable with no network in reach, which is what keeps the
caption and forum-topic rules honest. And a stranger cannot make this machine
download what they sent — which is why the Photon sidecar **announces**
attachments in `/inbound` and only reads them when Rust asks by message id at
`POST /fetch`. Saving them as they arrived would have put the bytes on disk
before the allowlist had run.

Telegram: two calls, `getFile` for the path and a plain GET on
`api.telegram.org/**file**/bot<token>/<file_path>` — a different URL shape to
every other method, which is why `file_base` is built once in the constructor.
The Bot API will not serve anything over **20 MB**, so the update's own
`file_size` is checked first to turn that into a sentence naming the real size.
`photo` is an array of the *same* picture at several sizes, documented as
"available sizes" rather than sorted, so the largest is chosen rather than the
last — the thumbnail is the copy whose text an agent cannot read.

Photon: an inbound attachment part is
`{type:"attachment", id, name, mimeType, size, read(), stream()}` — read out of
the installed `@spectrum-ts/core` 12.7.0 type bundle, not guessed. `read()`
returns a Buffer. The sidecar's `normalize` used to throw away everything that
was not text, which is where the second half of the vanishing-voice-note bug
lived.

A file that fails to arrive is still named in the prompt, with the reason.
Dropping it silently is the same bug as dropping the message: the person
attached it, and an answer that never mentions their file reads as a reply to
someone else's message. When *nothing* arrived and there were no words either,
the reason goes back to the chat instead of starting a turn about nothing.

**Unverified:** a real photo through either channel end to end. The parsers,
the compose step, the sanitizer and the file modes are covered by tests; what
has not been watched is a screenshot landing in `in/` and an agent opening it.
Telegram needs the live bot (so, the running service), and Photon needs someone
to text the line.

## Sending files

**The agent asks in text, and the core decides.** A `[send-file: /path — caption]`
line is lifted out of the prose by the renderer and drained once
(`take_files`), so a turn re-composed on every flush cannot send twice. It is
text rather than a tool because that is the one thing every agent can do,
the same reason an inbound file is a path. `/send <path>` goes through the same
check, `sendfile::resolve`, and the brief only offers the marker when
`can_send_files` is true.

**Containment was not enough on its own.** The packaged unit serves `--dir %h`,
so `$HOME` can be the working directory and `~/.ssh/id_rsa` is inside the root.
So nothing with a dot-named step below its root is sent, judged on the
canonical path (a symlink to a key is as hidden as the key). The roots are
`in/` and `out/`, not the state directory, because that holds `state.db`. This
is a guard against an agent being talked into it, not a sandbox: it goes only to
an allowlisted chat, and an unhidden secret in the working directory still goes.

**A failed upload is the one send the outbox reports to the chat.** The core has
already moved on, and the prose around it still says "here is your chart".

Telegram: `sendPhoto` is a choice made on type and size, and a refusal only
Telegram can make (a full-page screenshot's proportions) goes again as
`sendDocument`. Only a `Refused`: a transport error may have landed, and a retry
would post the file twice. Captions stop at 1024 characters, not 4096, and over
that is a 400 that loses the file. Multipart is verified as far as Telegram's
parser: `cargo test -- --ignored live_upload` with the token set uses the
`chat_id: 0` rig below, so it delivers nothing and leaves `getUpdates` alone.

Photon: `/send-file` takes a path, and the SDK's `attachment(path)` reads it.
The file goes first and the caption after as plain text, so a caption failing
cannot cost the file. The builder is checked against 12.7.0 on a real file.
**Unverified:** a file reaching a phone on either channel, and whether Photon
has its own size ceiling below our 50 MB.

## Storage

**Everything this service writes is 0600, and three of the four places had to
be told twice.** The inbox files and the spill files always were. But the
*spill directory* was `create_dir_all`, so 0755 — and the file names are the
thread keys, which on Photon is the phone number, so a directory listing was
the roster of who talks to this bridge. And `state.db` is created by sqlite
rather than by us, so the umask made it 0644: thread keys and each one's
working directory, world-readable. Two rules fall out of fixing them. **Chmod
what is already there, not just what you create** — every live spill directory
was made 0755 by the old code, so tightening only on creation fixes nothing on
a machine that has already run. And **chmod the database before sqlite opens
it**, creating it empty if need be: sqlite copies the main file's mode onto
`-wal` and `-shm` when it makes them, so a chmod afterwards leaves a
world-readable WAL holding the newest writes. All three have tests, each
confirmed to fail with the fix removed.

**Databases exist in the wild. Changing `CREATE TABLE` is not a migration.**
`session_id` began `NOT NULL` and later had to accept null; only the fresh-database
path was updated, so every older database dropped the first message from every
new thread. SQLite cannot drop `NOT NULL` in place — it needs a table rebuild.
`migrate()` runs on open, is idempotent, and has tests that build the previously
shipped schema and migrate it. Add to it rather than editing `CREATE TABLE`
alone.

**Order inside `migrate()` is load-bearing.** The rebuild is last because it
copies columns by name — every `ADD COLUMN` above it has to have run before its
`SELECT` can name them. A new column added *after* the rebuild would be dropped
on any database old enough to take that path, and only on those, which is the
worst kind of bug to find.

## Invariants worth preserving

- **Capabilities, not names.** The core branches on `Channel::can_edit` and
  `Agent::gates_tools`, never on which channel or agent it is talking to. Both
  seams grew a capability the moment a second implementation arrived; expect
  the third to do it again. And drop one when nothing differs on it any more:
  `Agent::streams` went with the tmux tier, the only agent that did not.
- **Parse loosely at the edges, strictly inside.** Adapter frames are
  `serde_json::Value`; unrecognized ones become `AgentEvent::Unknown` and are
  never dropped. Agent wire formats are unversioned and will move. This is what
  surfaced the hook-schema error that unblocked the permission gate.
- **The allowlist is enforced in the channel adapter**, before the core sees a
  message, and an empty allowlist refuses to start. A bot token in a chat is a
  shell on this machine.
- **One turn per thread.** A second message while one runs is rejected, not
  queued. From a phone that is more predictable, and far simpler.
- **One send is not one message, and the core waits ~600ms to find out.**
  iMessage delivers a photo with a caption as *two* messages: the attachment
  arrived **35 microseconds** ahead of the words, took the turn, and the words
  came back "Busy — a turn is already running". The agent answered a picture
  with no question attached, which looks like the model ignoring you rather
  than like a bug. Telegram albums split the same way, one update per photo. So
  a prompt is held in `Core::held` and anything else from that thread joins it
  (`COALESCE`, capped by `COALESCE_MAX` so a run of messages cannot hold a
  thread open forever). Three things follow. The window is sized against what
  actually happens — a platform splitting one send delivers the halves
  microseconds apart, not seconds — so it is invisible against a turn that
  takes seconds. **The working indicator goes up when the first half lands**,
  not when the window closes, which is what keeps it invisible; that is why
  `is_working` checks `held` first. And `/stop`, `/allow` and `/deny` skip the
  queue (`answers_the_moment`) because they answer the turn that is already
  running, while every other command releases what is waiting before it runs,
  so things happen in the order they were sent. `/stop` also *drops* what is
  held: a message called off half a second before it would have started must
  not start anyway.
- **`/new` starts in `~/Work` (or `OMATETHER_WORK_DIR`), not where the last
  session was.** It matches `omarchy-agent`, which steps out of `$HOME` into `~/Work` before launching
  because agents refuse to remember trust for a home directory. So a session
  begun from chat lands where one begun from the keybinding does. The
  directory's existence is checked per call, not at startup, and a machine
  without it keeps the thread where it was — a cwd that is not there fails at
  the spawn, several messages later, where the reason is much harder to see.
  `/cd` is still the way to point a thread somewhere specific, and it does not
  survive `/new` on purpose.
- **The model is remembered, never asked for.** `/new` and `/status` both name
  it at moments when no agent process exists, so `threads.model` holds whatever
  the last `AgentEvent::Ready` reported. Two consequences: a `Ready` with
  `model: None` means "this adapter does not report one" and must not erase
  what claude already told us (codex sends `None` today, and crush sends
  only what `/model` asked for), and `/agent` swaps it for the new agent's own parked one (or none),
  because claude's model under codex's name is a confident lie. Unknown prints
  as unknown.
- **`threads.model` and `threads.requested_model` are different facts, and
  collapsing them is a bug waiting to happen.** The first is what came back —
  resolved, `claude-opus-5` — and is only ever for saying out loud. The second
  is what `/model` asked for, spelt as typed (`opus`), and is the only one
  passed to the next process. Pass the reported one to a spawn and a thread
  that never ran `/model` pins itself for good to whatever the agent defaulted
  to on the day it was first asked; show the requested one in preference to the
  reported one and an alias hides the id that is really running. `/agent`
  never carries either across, because a model name is one agent's
  vocabulary — `opus` means nothing to codex, and pi wants a `provider/id`.
  Each agent's pair is parked with its session (below) and comes back with it.
- **`/model` keeps the session; `/cd` and `/agent` do not.** A directory is
  fixed when a process starts and a transcript cannot move between agents, but
  a model can change underneath a live conversation — Claude Code takes a
  `set_model` control request, and the per-turn agents just get a different
  flag next time. Do not copy the shutdown-and-forget shape from the commands
  either side of it.
- **Nothing slow happens on the core's task.** Every channel call goes through
  the thread's outbox (`src/outbox.rs`); the core queues and moves on. This is
  what keeps "one turn per thread" from quietly meaning "one *anything* at a
  time, globally" — which is what it meant when a 429 slept in the shared loop.
  If you find yourself awaiting a `Channel` method from `core.rs`, that is the
  regression — and a `Channel` method is not the only shape it takes. `/model`
  with no argument asks codex or pi's CLI for a catalog, which is a process to
  wait on; it runs on a task of its own holding a cloned `Outbox`, because
  waiting for it here would stop every other thread's events and flushes for as
  long as it took. Twelve milliseconds in the normal case is exactly what makes
  this kind of thing invisible until the day it is not.
- **The gate must be confirmed, not assumed.** An agent that claims to gate
  tools has to prove it at startup; a gate that silently failed to install is
  indistinguishable from an agent that had nothing to ask about. This holds
  even though threads now start with the gate *open* — see below. Auto mode is
  a decision the core makes about a question it received; a handshake that
  failed means the question never arrives, and those are not the same state.
- **Auto mode is the default, and it is a product decision.** A thread approves
  its own tool calls unless someone types `/auto off`; the bit lives in
  `threads.auto` and is mirrored into `Thread.auto` so the hot path — every
  tool call the agent makes — never touches sqlite. It was turned on because
  gating every `Bash` from a phone produced a tap-Allow reflex within a day,
  and a prompt nobody reads is worse than no prompt because it looks like
  review. Two things follow: the gate must stay working (`/auto off` is the
  reason the whole `PreToolUse` apparatus is still here), and every place that
  describes the product has to say the default out loud — `/help`, `/status`
  and the README all do.
- **An indicator must never outlive what it is claiming.** The working
  indicator comes down on the first signal that the turn is over — the event
  that ends it, or the adapter's busy flag — never the last, because the two
  clear in different orders per agent (Claude's before the end of the turn goes
  out, Codex's and pi's a moment after). It also comes down while a permission
  question is outstanding: what the exchange is waiting for there is a person,
  and dots under the question say the opposite. The bookkeeping lives beside
  `outboxes` rather than inside a `Thread` for the same reason that one does —
  `/new` and `/cd` drop a session mid-turn, and something still has to turn the
  indicator off afterwards.
- **Never show a question you had to cut off.** A permission prompt is the one
  human control here, so the full tool input goes out whole or goes to a file
  with a pointer — never clipped by the channel with "… truncated".
- **A turn delivered whole is its answer, paged — never cut, never a file.**
  On a channel that cannot edit, what goes out is
  `TurnRenderer::compose_answer`: the text after the last tool call, split by
  `render::split` into as many messages as it takes. Two versions before this
  one failed on a phone. Keeping the first 2500 characters delivered the tool
  log and lost the answer. Then "drop the tool log, else keep the *end*" cut a
  2,504-character answer by four characters, glued together the narration
  from around nine tool calls nobody could see ("…rather than poll:Server's
  up."), and ended in an ssh pointer — which is not an answer on a phone.
  Nothing marks agent text as the final answer while it streams, and nothing
  needs to: it is only asked for once the turn has ended, when "after the last
  tool call" is just a position. A turn that ended *on* a tool call (stopped,
  or failed) gets every passage, each its own paragraph. The agent is told
  the rule too (`core::brief`, below), so it writes a final message that
  stands on its own. `/log` shows the whole turn with every call on its own
  line (`compose_log`) for whoever wants the working. It is kept in memory
  only, per thread. Spilling to a file is now for permission questions alone.
- **A streaming turn settles to that same answer when it ends.** The `▸` tool
  lines are progress, and progress stops being worth showing the moment the
  turn is over — a finished Telegram message that still carries them is the
  answer with the agent's working threaded through it, wrapped across four
  lines of a phone screen. So on a channel that can edit, the last flush edits
  the message to `compose_answer` (`TurnRenderer::settles`): the lines are
  there the whole time it runs, and gone from what you scroll back to. Three
  turns keep their working, each because settling would erase something still
  on screen — one that has already **paged** (those messages were sealed with
  their tool lines in them and can never be edited, so the answer under them
  would only repeat prose that already arrived), one that ended **on a tool
  call** (no answer exists, and the lines are the whole record of what ran),
  and one that **failed** (same, at the moment it is worth most). The settle is
  asked for ahead of `renderer.pending()`, because a turn whose last event
  changed no text has nothing pending and still has to settle.
- **Every chat thread tells its agent where it is read.** `core::brief`
  becomes `--append-system-prompt` (claude, pi) or
  `-c developer_instructions="…"` (codex), on every spawn. It is a system
  prompt rather than text in the first message, so it is not part of the
  transcript and cannot be compacted away. It depends on `can_edit`, not on
  which channel it is: only a channel that cannot edit gets the "only your
  final message arrives" clause, because elsewhere the narration streams in
  and saying otherwise would change how the agent writes, for no reason. The
  repl passes `None`. Crush gets it as a context file (see the Crush
  section). Grok gets it as `_meta.rules` on `session/new` (see the ACP
  section). Verified: claude (sonnet) obeys it with a clean env, haiku
  obeyed a weaker wording less reliably; codex 0.154 accepts the key under
  `--strict-config`, which rejects an unknown one; pi 0.85 accepts the flag,
  but whether it obeys is **unverified**, because its provider refused with
  a 403 on this machine. The value is quoted as a TOML string on purpose:
  `-c` falls back to the raw string only when TOML parsing *fails*.

## Handoff between agents

**`/handoff <agent>` exists for the agent that cannot be asked.** The case is
claude dying on its usage limit mid-task: asking it to summarize is exactly
what is not possible. So the summary is what the core already sees. It is
written by `src/journal.rs`, one markdown file per thread under
`$XDG_STATE_HOME/omatether/journal/` (0700/0600; the file names are thread
keys, so phone numbers): each request as a blockquote, and each turn's
`compose_log` with how it ended (`finished`, `failed`, `stopped by /stop`,
`cut off by a switch to codex`). The cut-off ones matter most, because the
next agent may find a half-made edit in the tree. Tool *output* is not in it.
That keeps it small, and it means the handoff prompt has to send the new agent
to `git status`/`git diff`. This is not the "second source of truth" that
`store.rs` refuses: nothing resumes from it, and it is never read back by
omatether except to cut a handoff file. Reading each agent's own store was
the alternative: one parser per agent, of unversioned private formats, for the same
reason inbound files are paths.

The handoff file goes into the thread's **inbox** (`in/<thread>/`) through
`inbox::save`, so it gets 0600, the week's pruning, and a place inside the
send roots for free. It is capped at `HANDOFF_BUDGET` from the newest end,
cut at an entry heading, and names the full journal when it was clipped.

**Each agent's conversation is parked, not dropped** (`agent_sessions`,
keyed by thread and agent: session id, both model fields, and `seen`, which is
the journal's length when that agent left). `/agent` and `/handoff` share
`Core::switch_agent`. A switch *back* resumes the old session, and a handoff
back carries only the journal after `seen`. A `seen` past the end, after a
reset, reads as the whole journal. Only a conversation with a session id is
parked; one that never ran a turn would announce a resume of nothing. `/new`
forgets every parked conversation and resets the journal. `/cd` forgets the
parked ones, since their transcripts belong to the old directory (claude's are
filed per project path), and keeps the journal, since the task may have moved
with the directory.

**A failed turn that reads like a limit suggests the command.**
`looks_like_a_limit` matches the failure text loosely (`usage limit`, `429`,
`quota`, …), because none of the agents report a limit as a structured fact
at the end of a turn. Claude's `rate_limit_event` is a heads-up at 90%, not
the failure. A false positive costs one line in the chat.

**Unverified:** a real limit's wording from any agent other than what the
test strings guess at, and `/handoff` end to end from a chat. Tests cover the
switch, resume, the since-offset and the journal, the last confirmed to fail
with the offset bug put back. Resuming an old session after another agent
committed on top of it is also unwatched. The handoff prompt tells the agent
to look at the tree, but an agent resumed with stale beliefs about files is a
real possibility.

## Taking over a terminal session (`/resume`)

`src/takeover.rs`, every agent but crush. Each agent tells its own sessions
from ours differently, if at all, and that difference is the whole module:

- **claude**: `~/.claude/projects/<dir>/<id>.jsonl` (`$CLAUDE_CONFIG_DIR`
  moves it). **`entrypoint` is the only thing that tells a terminal session
  from ours.** Interactive is `"cli"`. Anything an SDK drives, this service
  included, is `"sdk-cli"`, and so is `claude -p` typed in a shell. Those are
  left out, deliberately. Title: `custom-title`, else the newest `ai-title`,
  else `last-prompt`, read from the tail, because they are appended as the
  session goes.
- **codex**: `$CODEX_HOME/sessions/YYYY/MM/DD/rollout-<ts>-<id>.jsonl`. The
  first record, `session_meta`, has `source`: `"cli"` for the TUI (originator
  `codex-tui`), `"exec"` for `codex exec`, which is us. Title:
  `session_index.jsonl`'s `thread_name`, else the first `response_item` user
  text not starting `<` (codex's own context blocks do).
- **pi**: `<agent-dir>/sessions/--<dir>--/<ts>_<id>.jsonl` (the
  `PI_CODING_AGENT_*` variables and `sessionDir` move it). **Nothing records
  how pi was started**, but the system message keeps its `sections`, and
  `--append-system-prompt` lands in `sections.addendum`. Ours is the one whose
  addendum opens with `BRIEF_MARK` ("You are being driven"), which a core test
  holds every brief to. Other `pi -p` runs look like terminal ones. Title:
  newest `session_info` `name`, else the first user text.
- **ACP agents** (opencode, copilot, grok, agy): `acp::list_sessions`, a
  throwaway process doing `initialize` + `session/list` (up to 3 pages).
  All four advertise `sessionCapabilities.list` and list across directories.
  opencode and copilot keep SQLite, so asking beats reading. The list says
  nothing about who made a session, so ACP sessions from an editor show up,
  and so do ones this service made for a task since closed. opencode's
  untitled ones read "New session - <time>" even with real work in them, and
  are shown as "untitled". Unsorted (agy's is not newest first), so sorted
  here by `updatedAt`.

Homes are resolved as the agent would be started: the variable, else on
Omarchy `omarchy-agent-account-home <provider>` (claude, codex), because the
`agent-accounts` dispatcher switches the home per account. A session we take
over keeps reading the way it did when it started, so the ids any thread
holds or has parked (`Store::held_session_ids`) are left out too. Reads are
capped (1 MB head, 256 KB tail; codex's first record and pi's system message
are 20–100 KB each), and a session whose directory is gone is left out.

**The lookup runs off the core's task.** agy takes ~2.4 s to start and list
(the other three under 0.3 s), which would stall every chat. `/resume` and
`omatether resume` spawn `takeover::gather` (files on a blocking thread, each
ACP agent concurrently, 10 s cap each) and the result comes back on
`resume_rx` to `on_resume_found`. For the control socket the run loop hands
the request to `start_control_resume`, which keeps the `oneshot` and answers
from there. Tests set `resume_sources` (scratch dirs, no ACP) and call
`settle_resume` in place of the loop. `/resume <agent> …` keeps the list to
one agent, and asks no other.

The takeover is shaped like `/cd`, not `/agent`: agent, cwd and session id
are set together, parked conversations and the model are let go, and the
next message spawns the agent resuming that id (`claude --resume`, `codex
exec resume`, `pi --session`, ACP `session/resume` or `load`). From the
control socket it defers to the end of the turn as `Op::TakeOver`, the
resolved session (`#[serde(skip)]`, never on the wire), because "last" may
name something else by then. Nothing can tell whether a terminal still has
the session open, and two writers fork it, so a write in the last 5 minutes
gets a warning. Verified 2026-12-10: the real list across all seven agents
(~2.7 s); a claude session relabelled `cli` resumed through the adapter and
remembered its word; `session/resume`/`load` accepted a listed id from each
ACP agent (copilot refuses one whose directory is gone, which is why those
are filtered). **Unverified:** a real turn on a taken-over codex TUI session
(`exec resume` on a `source: "cli"` rollout) or pi session; `custom-title`'s
field name (`customTitle` is a guess); the whole path from a real chat.

## Scheduled jobs

`src/schedule.rs`, the `schedules` table, `omatether schedule add|list|cancel`
on the control socket and `/schedules` in chat. Started because an agent's
own timer (agy's `schedule` tool) lives in its process and died with an
08:22 restart, eight minutes before an 08:30 check. The fix is that omatether
owns the table and fires a due job as a normal turn, so the session is resumed
the way a chat message resumes it.

**Time zones go through `jiff`, by IANA name.** The first version used
`time`'s local offset, which on Unix refuses to answer once a second thread
exists, and `serve` already has one from `adopt_login_path` (its reader
thread may still be alive), so it could fall back to UTC without a word:
`--at 08:30` would have been 16:30 here. It also stored a fixed offset, so
`30 8 * * *` made in a New York winter ran at 09:30 after spring-forward.
Now the row stores `Asia/Shanghai`-style names (or `+05:30` when that is all
there is) and cron walks civil time in that zone; a skipped wall-clock time
runs just after the jump, a repeated one runs once. `serve` logs the zone it
read at startup.

**The scheduler rides the 1.5s flush tick.** `next_schedule_at` is refreshed
only when the table changes; each tick is one integer comparison against the
wall clock, never SQLite, and it catches up after sleep because the wall clock
moved while tokio's monotonic one did not.

**A due job for a busy task is `queued` in the table, not only in memory.**
Marking it done before it ran lost it whenever the service restarted during
the turn it waited behind. The row advances (done, or a cron's next time)
when the prompt is actually handed over; a restart turns `queued` back to
`active`. A cancel reaches the queued copy, and `/stop` clearing the queue
counts as the job's run. A crash in the instant between handing over and
advancing runs it twice; that is the side chosen.

`/new` and closing a subtask cancel that thread's jobs. Verified 2026-12-10
on a scratch `serve` (MCP local, haiku): a job scheduled through the control
socket, `serve` killed before it was due and started after, fired late with
the note and the resumed session remembered the word from the earlier turn.
Type-checked for macOS and Windows (stub C toolchain), DST cases unit tested
against `America/New_York`. **Unverified:** a real Windows or macOS machine,
a laptop waking from sleep, and a job from a real chat thread.

## Agents acting on their own chat (control socket)

**An agent asks for a task or a handoff by running `omatether task …`.** Skills
are only instructions; something has to carry the request back, and a shell
command is the one thing every agent can run and get an answer from.
`serve` binds `ctl.sock` beside `state.db` (0600, directory 0700) and
`src/control.rs` passes each line of JSON to the core's select loop. Every
spawn gets `OMATETHER_THREAD` (the key as `Display` spells it) and
`OMATETHER_CTL` (the socket of the `serve` that spawned it, so a scratch
`--state` instance is never asked by mistake). **A key cannot be parsed back
from its spelling** — `mcp:a:b` is chat `a` topic `b` or chat `a:b` — so the
core resolves it from `spawned`, the keys it has started an agent for.

**A switch asked for mid-turn waits for the turn to end** (`deferred`, run
from the `TurnEnd` branch of `on_agent_event`). The agent asking is in the
middle of a turn by definition: it ran the command. Switching on the spot
would kill it before its reply was out. `/stop` and anything that drops the
session (`/new`, `/cd`, a person's `/agent`) clear the queue. `task new`
creates the task from the *caller* rather than the focus and does not move
focus; `task switch` does.

**Not on the socket, on purpose:** `/auto`, `/allow`, `/deny` (an agent that
could approve its own tool calls removes the only gate, and a prompt-injected
one would use it), and `/new`, which wipes the conversation and journal of the
session asking. The `Op` enum is the allowlist, and a test checks those names do
not parse. `/cd` is on the socket and defers to the end of the turn like `agent`
and `handoff`, so the agent finishes its reply before its session drops.

Agents learn the commands from the skill alone; the brief does not mention
them (the owner's call — setup installs the skill, so a second copy in every
system prompt bought nothing). `omatether setup` runs `skill install`, which
writes `contrib/skill/omatether/SKILL.md` (compiled in) to
`$XDG_DATA_HOME/omatether/skill/` and symlinks it into `~/.agents/skills`
and `~/.claude/skills` where they exist: per the owner, every agent but
Claude Code reads the shared one, and Claude reads only its own. Re-run it
after editing the skill — it is a copy.

`send` talks only to the caller's own chat, on purpose. A prompt-injected
agent that could message anyone could leak code or spam, and the bot
answering only the chat that wrote to it is what keeps it safe. Sending to
the owner's *other* channel (an iMessage ping from a Telegram task) is the
next step if it is wanted, limited to allowlisted users and conversations
that already exist. A file `send` refuses is refused to the agent, not
the chat, so it can explain. The CLI makes the path absolute first: a
relative one means the caller's directory, which the service cannot know.
**`serve` puts its own directory first on `PATH`** (`put_self_on_path`) when
the `omatether` found there is not this binary. Verified 2026-12-06 on the
live service: the socket came up, a claude turn had `OMATETHER_THREAD` set,
and `agent list` answered through it — but only by full path, because a
source checkout runs from `target/release`, which nothing puts on `PATH`,
and the skill's bare `omatether` was "command not found". A packaged copy
is already on `PATH` as itself and is left where it is.
**Unverified:** that agy and grok read `~/.agents/skills`, any agent
choosing the skill from a natural-language request, and the whole path
through a live `serve` — the socket, the CLI and the core are tested apart
and together in `cargo test`, but not from a real chat.

## Packaging

`contrib/PKGBUILD` (source build) and `contrib/PKGBUILD.bin` (release
tarball) are the AUR references; `.github/workflows/release.yml` builds the
tarball `PKGBUILD.bin` consumes on every `v*` tag. Two lessons, both paid
for with a failed build:

- **makepkg's `lto` option breaks the link.** It compiles the bundled
  sqlite3.c into GCC fat-LTO objects that rust-lld silently drops, and the
  binary fails with undefined `sqlite3_*` symbols. The PKGBUILD carries
  `options=('!lto')`; if the package ever fails to link with missing sqlite
  symbols, that line is the thing that got lost.
- **The Photon sidecar ships as an esbuild bundle**, built by
  `vendor/photon-sidecar/bundle.mjs` (`npm run bundle`), ~8 MB instead of
  128 MB of node_modules. It needs two shims — a `createRequire` banner for
  CJS deps that `require()` node builtins, and stub packages for the three
  gRPC peers `@photon-ai/advanced-imessage` pre-flights with
  `import.meta.resolve` before an import esbuild already inlined. The bundle
  was verified against the live service: real credentials, 401 without the
  token, stream held open with it. Re-run that smoke (real creds, scratch
  port) whenever the SDK version moves.

The release builds three tarballs (x86_64 Linux, aarch64 and x86_64 macOS,
the Intel one cross-built on the Apple Silicon runner) and renders
`contrib/homebrew/omatether.rb.in` into `omatether.rb` with their checksums,
attached to the release. It is copied into the tap repository by hand. Every
tarball puts `photon-sidecar/` beside the binary, and the formula installs it
to `share/omatether/`; `default_sidecar_dir` looks in both. The Linux
tarball's name is what AUR's `PKGBUILD.bin` downloads — do not rename it.

**The checksums are filled in by CI, not committed.** `contrib/PKGBUILD`
and `PKGBUILD.bin` say `sha256sums=('SKIP')`: a commit cannot carry the
hash of GitHub's archive of itself, and the Linux tarball does not exist
until the release builds it. So every release was a version-bump commit and
then a hand-made "update the checksums" commit, by a download from this
machine that once stalled for minutes on codeload. `pkgbuild.yml`, called by
`release.yml` after publish, renders both with the pinned hash and attaches
them to the release; run it by hand (`gh workflow run pkgbuild.yml -f
tag=v…`) for a release made before it existed.

makepkg **caches downloaded sources by filename** — a same-named tarball
from an earlier test build is reused silently. When a local test seems to
ignore your changes, delete the cached tarball first.

## Diagnostics

Subprocess output logs under `omatether::{photon,claude,codex,pi}` so the
default `omatether=info` filter catches it. If you add a subprocess, use an
`omatether::` target — a target outside that tree is silently dropped, which
once produced an error saying "see its log above" when there was no log above.

Failures should quote the reason, not point at a log: the Photon supervisor
keeps the sidecar's last 20 stderr lines and includes them in the startup
error, and notices a child that has exited instead of waiting out its
readiness timeout.

## How to verify a change

`cargo test` covers the wire parsers, the renderer's debounce, command parsing,
the store and its migration, using frames captured from the real tools. It also
covers the outbox against a fake channel, including the property it exists for:
a thread waiting out a rate limit does not delay another thread's message.

Two things there are worth knowing before you trust them. The permission-gate
handshake was verified in both directions against the installed CLI — accepted,
and deliberately broken — not just unit tested. And the "unchanged turn is not
re-sent" test was confirmed to fail when its bug is reintroduced; a test for a
spam-the-phone bug is worth that much.

Beyond that, the repl drives any agent without a channel:

```bash
omatether repl --dir .                              # interactive
omatether repl --agent codex --dir . "run tests"    # one-shot, runs to completion
omatether repl --agent claude --model haiku --dir . # start on a given model
omatether repl --agent claude --effort high --dir . # start at a given effort level
```

`/model` and `/effort` both work in the repl, and that is how live switches are
checked against the real CLIs without spending a turn: `/model` lists, `/model
haiku` answers `now claude-haiku-4-5-20251001`, an unknown name comes back
refused in the CLI's own words, and `/model default` returns to the default.
For `/effort`:
- **Claude**: `initialize` reports `supportsEffort` and `supportedEffortLevels`
  per model. There is no `set_effort` control request subtype, and
  `apply_flag_settings` neither validates nor overrides a spawn-time `--effort`
  flag. Live switching sends the local 0-turn built-in `/effort <level>` (or
  `/effort auto` to reset) while the reader task swallows its synthetic frames.
- **ACP** (`opencode`, `grok`, `agy`, and any `copilot` model that advertises
  it): discovered generically from `configOptions` with `category ==
  "thought_level"`, switched via `session/set_config_option`, and refreshed on
  `set_model`.
- **Codex**: `-c model_reasoning_effort="<level>"` on every turn; defaults and
  per-model supported levels come from `config.toml` and `codex debug models`.
- **Pi**: `--thinking <level>` on every turn; active `thinkingLevel` comes from
  `pi --mode rpc --no-session` `get_state`. Pi only logs a stderr warning on
  unknown levels, so the adapter validates against Pi's accepted list up front.

**Do not run a second `omatether serve` while the user unit is active.** A
scratch `--state` keeps the databases apart but not the bot: `getUpdates` is
exclusive, so for as long as the second one runs the two steal each other's
messages and some arrive nowhere. Check `systemctl --user is-active omatether`
first, and use the repl — which touches no channel — for anything that does not
specifically need one.

`omatether photon-setup --phone +…` is a live, idempotent check of the Photon
credentials, registration and assigned line.

For the permission loop, the repl needs stdin held open — feed it from a file
with `tail -n +1 -f`, since a closed stdin ends the session once the turn does.
