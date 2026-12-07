# Plan: Effort Level Control, `omatether model` & `omatether effort` CLI, and Skill Updates

## Overview

Add first-class reasoning/thinking effort control across `omatether`, mirroring the existing `/model` architecture, and expose both **model** and **effort** inspection/switching to agents via the control socket, CLI, and `omatether` skill so users can ask for either change in natural language.

### Key Decisions

- **Slash command**: `/effort` (report current level and available levels), `/effort <level>` (set), `/effort default` (aliases: `reset`, `auto`).
- **Compact status display**: Show active effort next to the model name in `/status`, `/new`, `/agent`, `/model`, and `/effort` headers, e.g. `claude-opus-5-5 (high)`. Omit the parenthetical when effort is unknown or unsupported.
- **No hardcoded global enum**: Each agent defines its own effort levels (`off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, `none`, `default`, etc.). Validation uses the agent's own reported catalog or protocol rejection.
- **Live hot-switching for Claude**: Verified against the installed Claude CLI (`stream-json`). Mid-session effort changes run without restarting the process.
- **Agent-accessible CLI + skill**: Add both `omatether model` and `omatether effort` to `control::Op`, the CLI, and `contrib/skill/omatether/SKILL.md` (with all documentation and examples in English).

---

## Verified Backend Findings (Live Probes)

Every non-tmux backend was probed live on this machine:

| Backend | Discovery / Default | Validation | Applying Changes |
| :--- | :--- | :--- | :--- |
| **Claude** (`stream-json`) | `initialize` returns per-model `supportsEffort` & `supportedEffortLevels`; pre-session reads `CLAUDE_CODE_EFFORT_LEVEL` and `settings(.local).json` `effortLevel` | Check against current model's `supportedEffortLevels` from `initialize` | Startup/resume: `--effort <level>`. Live hot-switch: send local `/effort <level>` (or `/effort auto` to reset) — 0 turns, 0 API tokens, ~50ms, overrides `--effort` from spawn; reader task swallows the synthetic frames |
| **ACP** (`opencode`, `grok`, `agy`, `copilot`) | `session/new` `configOptions` entry with `category == "thought_level"` (`opencode`: id `effort`, `grok`: id `reasoning_effort`, `agy`: id `thought_level`; `copilot` omits it when unsupported) | `session/set_config_option` rejects invalid values immediately with `-32602` | `session/set_config_option` with discovered `configId`; reset restores the session's initial `currentValue`; refresh after `set_model` |
| **Codex** (`codex exec`) | `codex debug models` returns per-model `default_reasoning_level` & `supported_reasoning_levels`; config reads `model_reasoning_effort` in `config.toml` | Check against current model's `supported_reasoning_levels` from `debug models` | Pass `-c model_reasoning_effort="<level>"` on every turn's `codex exec` invocation |
| **Pi** (`pi -p --mode json`) | `pi --mode rpc --no-session` `get_state` returns `thinkingLevel` (and `model.reasoning`); fallback `~/.pi/agent/settings.json` `defaultThinkingLevel` | Validate against Pi's valid set (`off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`) because Pi only logs a stderr warning on invalid values | Pass `--thinking <level>` on every turn's `pi` invocation |
| **Tmux** (`omp`, `crush`) | Unsupported | Rejected up front (`takes_effort == false`) | N/A |

### Note on Claude Hot-Switching

Live testing compared `apply_flag_settings` against Claude's local `/effort <level>` command in `stream-json`:

- `apply_flag_settings` (`{"settings": {"effortLevel": ...}}`) returns `success` even for invalid values and is overridden if the process was started with `--effort <level>`.
- Sending `{"type": "user", "message": {"role": "user", "content": "/effort <level>"}}` (or `"/effort auto"` on reset) executes locally (`num_turns: 0`, `duration_api_ms: 0`, `model: "<synthetic>"`), overrides any spawn-time `--effort` flag, and immediately changes thinking token usage on the next turn (verified: `--effort max` -> `/effort low` dropped thinking tokens from `81` to `0`).
- Therefore `ClaudeSession::set_effort` will validate against `supportedEffortLevels`, send the local `/effort` command when idle, and intercept/swallow the synthetic assistant + result frames via an internal `oneshot` waiter in the reader task so nothing leaks to chat.

---

## Architecture & Module Changes

### 1. Slash Commands (`src/command.rs`)

- Add `EffortRequest` mirroring `ModelRequest`:
  - `Report` (`/effort`)
  - `Set(String)` (`/effort <level>`)
  - `Reset` (`/effort default`, `/effort reset`, `/effort auto`)
- Add `Command::Effort(EffortRequest)` to `Command` and `parse()`.
- Update `HELP` with `/effort [level]` and mention effort next to `/status`.

### 2. Agent Trait & Probing (`src/agent.rs`)

- Add `pub effort: Option<String>` to `SpawnConfig`.
- Add trait methods to `Agent` (with unsupported defaults matching `model`):
  - `async fn set_effort(&mut self, _effort: Option<&str>) -> Result<Option<String>>`
  - `fn current_effort(&self) -> Option<String>`
  - `fn efforts(&self) -> Vec<String>`
- Add `pub fn takes_effort(agent: &str) -> bool` (same set as `takes_model`: all non-Tmux agents).
- Extend `ModelCatalog` (and introduce a small `ActiveProbe` or reuse `ModelCatalog` fields):
  - `current_effort: Option<String>`
  - `efforts: Vec<String>`
  - Update `probe_models` / `probe_default_model` (or add `probe_defaults` returning `(Option<String>, Option<String>)`) so existing probes for Codex, Pi, Claude, and ACP return both active model and active effort in a single pass with no extra child processes.

### 3. Adapter Implementations

#### Claude (`src/claude/mod.rs`)
- Add `pub effort: Option<String>` to `claude::Config`.
- Pass `--effort <level>` when spawning if `config.effort` is `Some`.
- Extend `ModelChoice` to retain `supports_effort: bool` and `supported_effort_levels: Vec<String>` from `initialize`.
- Track `current_effort: Option<String>` (seeded from `config.effort` or `configured_effort(cwd)` reading `CLAUDE_CODE_EFFORT_LEVEL`, `.claude/settings.local.json`, `.claude/settings.json`, `~/.claude/settings.json`).
- Implement `efforts(&self)`: look up the active model in the `initialize` catalog and return its `supported_effort_levels`.
- Implement `set_effort(&mut self, effort: Option<&str>)`:
  - Refuse if a turn is running.
  - Validate `Some(level)` against the current model's `supported_effort_levels` (case-insensitive match normalized to canonical lowercase); fail with a clear error listing supported levels or noting that the active model does not support effort.
  - Register a dedicated `internal_turn` `oneshot` in the reader task and send `/effort <level>` (or `/effort auto` when `None`).
  - Wait for the synthetic `result` frame (within `CONTROL_TIMEOUT`), verify it did not return an error or `Unknown option:`, update `current_effort`, and return the resolved level (`None` on reset).
- When `set_model` succeeds, keep `current_effort` synchronized (clear if the newly selected model does not support effort).

#### ACP (`src/acp.rs`)
- Add `pub effort: Option<String>` to `acp::Config`.
- Parse `configOptions` for `category == "thought_level"` alongside `category == "model"`:
  - Record `effort_config_id: Option<String>`, `default_effort: Option<String>`, `current_effort: Option<String>`, and `efforts: Vec<String>`.
- During `spawn`: after applying any remembered `model`, apply remembered `effort` via `session/set_config_option` if a `thought_level` option is advertised.
- Implement `set_effort`:
  - Error cleanly if the session/model exposes no `thought_level` config option (e.g. `copilot` on `auto`).
  - For `None` (reset), send `default_effort` (if known); for `Some(level)`, send `level` via `session/set_config_option`.
  - Update `current_effort` and `efforts` from the returned `configOptions`.
- On `set_model` and `config_option_update` notifications, re-parse `thought_level` from `configOptions` so available levels and active value stay accurate across model switches.
- Extend `acp::probe_models` / `probe_default_model` so `session/new` probes (when used) carry back `current_effort` and `efforts` too.

#### Codex (`src/codex.rs`)
- Add `pub effort: Option<String>` to `codex::Config` and `CodexSession`.
- Update `exec_args` to emit `-c` `model_reasoning_effort="<level>"` (escaped as TOML string, matching `developer_instructions`) when `effort` is `Some`.
- Parse `default_reasoning_level` and `supported_reasoning_levels[].effort` in `codex debug models`.
- Add `configured_effort(cwd)` reading top-level `model_reasoning_effort` from `.codex/config.toml` and `$CODEX_HOME/config.toml`.
- Implement `set_effort`: validate `Some(level)` against the current model's `supported_reasoning_levels` (from `debug models`, falling back gracefully if the model is not listed in the catalog), update `self.effort`, and return the resolved value.

#### Pi (`src/pi.rs`)
- Add `pub effort: Option<String>` to `pi::Config` and `PiSession`.
- Pass `--thinking <level>` in `prompt()` when `self.effort` is `Some`.
- Extend `run_rpc_probe` to read `data.thinkingLevel` (and `data.model.reasoning`) from `get_state` alongside `model`, passing `--thinking` when probing a requested effort.
- Add `configured_effort()` fallback reading `defaultThinkingLevel` from `~/.pi/agent/settings.json`.
- Validate `set_effort` against Pi's accepted set (`off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`), returning a clear error listing valid values on mismatch.

### 4. Persistence (`src/store.rs`)

- Add `pub effort: Option<String>` and `pub requested_effort: Option<String>` to `ThreadState` and `ParkedSession`.
- Schema migration on startup (idempotent `ALTER TABLE` matching existing migrations):
  - `threads`: `effort TEXT`, `requested_effort TEXT`
  - `agent_sessions`: `effort TEXT`, `requested_effort TEXT`
- Park/restore `effort` and `requested_effort` alongside `model` and `requested_model` when switching agents.
- Propagate `requested_effort` from parent thread to subtasks created by `/task` (same as `requested_model`).
- Clear `effort` and `requested_effort` on `/new`.

### 5. Core Logic & Compact Formatting (`src/core.rs`)

- Add `on_effort(key, EffortRequest)` mirroring `on_model`:
  - `Report`: report active effort and available levels (using live session if running, otherwise probing CLI/config).
  - `Set(level)`: reject multi-word input, reject agents where `!takes_effort`, validate/apply on live session (or probe/validate if idle), persist `requested_effort` and resolved `effort`, reply with compact confirmation.
  - `Reset`: clear `requested_effort`, reset live session (or re-probe default if idle), reply with effective default.
- Compact formatting helper:
  - Format model + effort as `claude-opus-5-5 (high)` when both are known, or just `claude-opus-5-5` when effort is absent/unsupported.
  - Use this consistently in `/status`, `/new`, `/agent`, `/model`, and `/effort` responses.
- Keep `effort` / `requested_effort` in sync when switching models (`/model`): re-read `session.current_effort()` on live sessions or re-probe on idle threads so stale effort values from an earlier model are never shown.
- Pass `effort: state.requested_effort.clone()` in `SpawnConfig`.

### 6. Control Socket, CLI, and REPL (`src/control.rs`, `src/main.rs`)

#### Control Operations (`src/control.rs`)
Add four `Op` variants:
- `ModelReport` (`op: "model_report"`) — inspect active model and available models.
- `Model { name: Option<String> }` (`op: "model"`, `name: None` means reset to default) — switch or reset model.
- `EffortReport` (`op: "effort_report"`) — inspect active effort and available levels.
- `Effort { level: Option<String> }` (`op: "effort"`, `level: None` means reset to default) — switch or reset effort.

#### Core Handling of Control Ops (`src/core.rs`)
- `ModelReport` and `EffortReport`: execute immediately even while a turn is running (read-only) and return the formatted current value + available options.
- `Model { name }` and `Effort { level }`:
  - Reject unsupported agents (`!takes_model` / `!takes_effort`) and multi-word arguments up front.
  - Validate effort against currently known supported levels when available so typos fail immediately.
  - If a turn is running (`turn_running || wakeups.contains_key(key)`): push onto `self.deferred` and reply `"Queued: … when this turn ends. It takes effect from the next turn. /stop calls it off."` Unlike `cd`/`agent`, the current session stays alive and hot-switches once the turn finishes.
  - If idle: apply immediately via `on_model` / `on_effort` and return `"Done: …"`.

#### CLI Subcommands (`src/main.rs`)
- Add `Mode::Model`:
  - `omatether model` (or `omatether model list`) -> `Op::ModelReport`
  - `omatether model default` / `reset` -> `Op::Model { name: None }`
  - `omatether model <name>` -> `Op::Model { name: Some(name) }`
- Add `Mode::Effort`:
  - `omatether effort` (or `omatether effort list`) -> `Op::EffortReport`
  - `omatether effort default` / `reset` / `auto` -> `Op::Effort { level: None }`
  - `omatether effort <level>` -> `Op::Effort { level: Some(level) }`
- Add `--effort <level>` flag and interactive `/effort [level|default]` command to `Mode::Repl` for easy local verification.

### 7. Skill Update (`contrib/skill/omatether/SKILL.md` & `src/skill.rs`)

Keep all wording, trigger phrases, and examples in **English**, matching the rest of `SKILL.md`:

- Update frontmatter `description` to include inspecting/switching the model and reasoning effort level, with English trigger examples such as:
  - `"what models are available"`, `"switch to sonnet"`, `"use the default model"`
  - `"set effort to high"`, `"think harder"`, `"use low effort for this"`, `"reset effort to default"`, `"what effort levels are supported"`
- Add two command blocks to `## Commands`:

```bash
omatether model
omatether model <name>
omatether model default
```
With explanation: lists the active model and available models (when called with no argument), switches the model for this task, or resets it to the agent's default. When called mid-turn, the change is queued and applied as soon as your reply finishes — your session continues on the new model from the next turn.

```bash
omatether effort
omatether effort <level>
omatether effort default
```
With explanation: shows the current reasoning/thinking effort level and the levels supported by the active model (when called with no argument), changes the effort level (e.g., `low`, `medium`, `high`, `xhigh`, `max`), or resets it to default. Check `omatether effort` first if unsure which levels the current agent and model accept. When called mid-turn, the change is queued and applied when your reply finishes so it takes effect from the next turn without losing the session.

- Update `src/skill.rs` unit test (`the_skill_names_itself_and_the_commands_it_teaches`) to assert `"model"` and `"effort"` are present.
- After building, run `omatether skill install` to refresh `~/.local/share/omatether/skill/omatether/SKILL.md` (symlinked by `~/.agents/skills/omatether` and `~/.claude/skills/omatether`).

### 8. Documentation (`README.md`, `CLAUDE.md`)

- Update `README.md` command reference (`/effort`, `omatether model`, `omatether effort`) and status examples.
- Update `CLAUDE.md` with per-adapter effort protocol notes (especially Claude's local `/effort` hot-switch vs `apply_flag_settings`, ACP's `category: "thought_level"`, Codex's `model_reasoning_effort`, and Pi's `--thinking` warning caveat).

---

## Testing & Verification Plan

1. **Unit tests (`cargo test`)**:
   - `command.rs`: parse `/effort`, `/effort high`, `/effort default|reset|auto`, preserve case where needed, `HELP` coverage.
   - `agent.rs`: `takes_effort` matrix across all agents.
   - `claude/mod.rs`: `initialize` parsing of `supportsEffort` / `supportedEffortLevels`, `configured_effort` precedence, reader task swallowing local `/effort` synthetic frames, error on unsupported level/model.
   - `acp.rs`: parsing `category == "thought_level"` from `configOptions`, `set_config_option` round-trip, reset to initial default, refresh on `set_model`.
   - `codex.rs`: `exec_args` with `model_reasoning_effort`, `config.toml` parsing, `debug models` reasoning level parsing & validation.
   - `pi.rs`: `--thinking` arg generation, `get_state` `thinkingLevel` parsing, invalid level rejection.
   - `store.rs`: schema migration from older DB without effort columns, save/load/park/restore `effort` and `requested_effort`.
   - `core.rs`: `/effort` report/set/reset (live + idle), compact `/status` formatting (`model (effort)` vs `model`), subtask inheritance, `/new` reset, `on_control` for `ModelReport` / `Model` / `EffortReport` / `Effort` (immediate when idle, deferred mid-turn without ending session, cancelled by `/stop`).
   - `control.rs` & `skill.rs`: JSON serialization of new `Op` variants; skill content assertions.
2. **Live verification**:
   - `omatether repl --agent claude`: `/effort` report -> `/effort low` -> turn -> `/effort max` -> turn -> `/effort default`.
   - `omatether repl --agent opencode` / `grok` / `agy`: `/effort` report, valid switch, invalid rejection, `/model` + `/effort` interaction.
   - `omatether repl --agent codex` / `pi`: `/effort` report, valid switch, invalid rejection, turn execution.
   - Control socket smoke test: `omatether model`, `omatether effort`, `omatether effort high` mid-turn via `omatether serve` + `omatether skill install`.

---

## Implementation Order

1. `src/command.rs` + `src/agent.rs` (command + trait + catalog types)
2. `src/store.rs` (schema migration + persistence fields)
3. Adapters in parallelizable chunks: `src/acp.rs`, `src/codex.rs`, `src/pi.rs`, `src/claude/mod.rs`
4. `src/core.rs` (`/effort`, compact status/header formatting, probe integration)
5. `src/control.rs` + `src/main.rs` (`model` & `effort` control ops, CLI subcommands, REPL `--effort` / `/effort`)
6. `contrib/skill/omatether/SKILL.md` + `src/skill.rs` + `README.md` + `CLAUDE.md`
7. Full `cargo test`, live CLI verification, and `omatether skill install`
