# omatether

**Text your coding agent from your phone.**

omatether runs on your computer and connects the coding agent you already use
(Claude Code, Codex, Copilot and others) to a chat on your phone. You send a
message, the agent works on your machine, in your files, and the answer comes
back to the chat.

- [For people](#for-people): what it does and how to start
- [For AI agents](#for-ai-agents): facts and commands, if an agent is reading this repo
- [The full guide](docs/guide.md): every option, command and setting

---

## For people

### What it does

Away from your desk, your computer keeps working for you: message it from
your phone and your agent gets the job done there. It isn't a new chatbot. What answers is **your own agent**, with your
projects, your settings and your tools, running on your own computer.
Chats from your phone are their own conversations: a session you started in
a terminal doesn't show up there, but the agent works on the same files.

### What you can do with it

- **Chat from anywhere.** Use Telegram, WeChat, iMessage, or omatether's own
  private chat page in your phone's browser. On Telegram and the chat page, replies
  show up as the agent writes them.
- **Just say what you want.** No commands to learn. Tell the agent "switch
  to sonnet", "think harder", "hand this to codex" or "start this as a
  separate task", and it does it for you. Switching agents, models or effort,
  handing off and managing tasks all work this way.
- **Use the agent you like.** Works with Claude Code, Codex, Copilot,
  opencode, Grok, Pi, crush and Antigravity, each with its own models. Switch
  any time, mid-conversation.
- **Keep going when one runs out.** If an agent hits its usage limit, say
  "hand this to codex" (or type `/handoff codex`). The task, with everything
  done so far, goes to the other agent, which carries on where it stopped.
- **Pick up where you left off at the desk.** Say "take over my last Claude
  session" (or type `/resume`) and the chat carries on a session you started
  in a terminal, in its folder: Claude Code, Codex, Pi, opencode, Copilot,
  Grok or Antigravity.
- **Run several tasks at once.** `/task` starts another one alongside the
  first, and `/tasks` lets you jump between them.
- **Send and get files.** Send a photo or a file and the agent can use it.
  Ask for a file back and it arrives in the chat. A voice note is heard by
  an agent that can take audio (Antigravity), and saved as a file for the rest.
- **Let your other AI agents use it.** An agent on another of your machines
  can hand work to this one (over MCP on your Tailscale network).

### Is it safe?

- **Only you can use it.** It answers only your Telegram account, the WeChat
  account that scanned its login code, your phone number or devices you've paired, and ignores everyone else.
- **It opens no ports by default.** The chat page and the AI-agent access
  stay off until you turn them on, and even then only your home network or
  your Tailscale network can reach them.
- **Heads-up: the agent doesn't ask before acting.** By default it runs
  commands and edits files without asking you first. Asking from a phone
  every time quickly turns into tapping "Allow" without reading. Type
  `/auto off` if you want to approve each step. (Codex, Pi and crush can't
  be made to ask.)

### Get started

You need Linux, macOS, or Windows, and at least one coding agent already installed.

```bash
curl -fsSL https://raw.githubusercontent.com/wadewyuan/omatether/main/install.sh | sh
omatether setup
```

On Windows (PowerShell):

```powershell
irm https://raw.githubusercontent.com/wadewyuan/omatether/main/install.ps1 | iex
omatether setup
```

On a Mac you can use Homebrew instead: `brew install wadewyuan/tap/omatether`.

`omatether setup` walks you through connecting Telegram (or WeChat, iMessage,
or the chat page) and starts omatether in the background. Then send your bot a
message.

### Handy commands

Type these in the chat:

- `/new`: start fresh
- `/stop`: stop what the agent is doing
- `/agent codex`: switch agents
- `/handoff claude`: give the task to another agent, with its history
- `/resume`: carry on a session you started in a terminal (`/resume codex`
  for one agent's)
- `/task`: start a second task, `/tasks` to list them
- `/status`: which agent, model and folder you're on
- `/help`: the full list

Most of these you can also just ask for in plain words. `/new`, `/stop` and
approving the agent's actions stay as commands, so they're always yours.
Anything that isn't a command goes straight to the agent.

### Learn more

The [full guide](docs/guide.md) covers
[setup in detail](docs/guide.md#setup),
[every command](docs/guide.md#using-it),
[the chat page](docs/guide.md#your-own-chat-page-web),
[access for other agents](docs/guide.md#other-agents-on-your-tailnet-mcp),
[checking on it](docs/guide.md#running-it) and
[uninstalling](docs/guide.md#uninstall).

The name comes from [Omarchy](https://omarchy.org), where it started. It fits
in there, but works on any Linux or Mac.

---

## For AI agents

Facts for an agent reading this repository. Details are in
[docs/guide.md](docs/guide.md); how it's built is in
[docs/internals.md](docs/internals.md) and [CLAUDE.md](CLAUDE.md).

**What it is.** A Rust daemon (`omatether serve`) that bridges chat channels
(Telegram, WeChat via Tencent's iLink bot API, iMessage via Photon, a built-in HTTPS web page, MCP over
Tailscale) to agent CLIs on the same machine: `claude`, `codex`, `pi`,
`crush`, `opencode`, `grok`, `copilot`, `agy`. Each chat thread is a session
with its own agent, working directory and conversation. It runs as a systemd
user service on Linux, a LaunchAgent on macOS, and a per-user Task Scheduler job on Windows.

**Installing it for a user.**

- `curl -fsSL https://raw.githubusercontent.com/wadewyuan/omatether/main/install.sh | sh`
  (Linux/macOS) or `irm https://raw.githubusercontent.com/wadewyuan/omatether/main/install.ps1 | iex`
  (Windows) is non-interactive. Supported: Linux x86_64, macOS arm64/x86_64, and Windows x86_64.
- `omatether setup` is **interactive** and needs the human: a Telegram bot
  token from @BotFather, then a message to the bot so setup learns their user
  id. Have the user run it in a terminal. Don't pipe input into it.
- The non-interactive alternative is writing `~/.config/omatether/env`
  (mode 600) yourself and starting the service; see
  [Manual setup](docs/guide.md#running-it).

**Files and service.**

| What | Where |
|---|---|
| Config and secrets | `~/.config/omatether/env` (`%APPDATA%\omatether\env` on Windows) |
| State, journal, inbox | `~/.local/state/omatether/` (`%LOCALAPPDATA%\omatether\` on Windows) |
| Status (Linux) | `systemctl --user status omatether`, logs with `journalctl --user -u omatether` |
| Status (macOS) | `launchctl print gui/$(id -u)/com.github.wadewyuan.omatether`, log at `~/Library/Logs/omatether.log` |
| Status (Windows) | `schtasks /Query /TN Omatether /FO LIST`, log at `%LOCALAPPDATA%\omatether\omatether.log` |
| Restart after changing env | `systemctl --user restart omatether` (macOS: `launchctl kickstart -k gui/$(id -u)/com.github.wadewyuan.omatether`; Windows: `schtasks /End /TN Omatether; schtasks /Run /TN Omatether`) |

**If omatether started you** (`OMATETHER_THREAD` is set), you can manage
your own chat with these commands. They talk to the running service:

- `omatether send "text"` or `omatether send --file <path> [caption]`: message the user now, or send a file
- `omatether task new|list|switch|close`: tasks in this chat
- `omatether resume [agent] [last|n|id]`: list, or take over, a session the
  user started outside the chat (switches to its agent and its directory)
- `omatether cd <path>`, `omatether agent <name>`, `omatether model [name]`,
  `omatether effort [level]`, `omatether handoff <agent> [instruction]`: these,
  and `resume`, apply when your current turn ends

`omatether skill install` installs a skill describing them into every agent
skills directory that exists (`~/.agents/skills`, `~/.claude/skills`, …). Approving tool calls (`/auto`,
`/allow`, `/deny`) and `/new` are for the user only.

**Calling it over MCP** (from another machine on the user's tailnet, or from
this one over localhost):

- Endpoint: `http://<machine>:8742/mcp` (or `http://127.0.0.1:8742/mcp` on the
  same machine with `OMATETHER_MCP=local` or `tailnet,local`), Streamable HTTP,
  header `Authorization: Bearer omt_...`, needed on localhost too. Off unless
  `OMATETHER_MCP` is set.
- Getting a key: the user runs `omatether mcp-key offer <name> --node <your device>`
  (`--node local` for this machine), then you `curl -sS -X POST
  http://<machine>:8742/claim` (`127.0.0.1` for local) once, within 15
  minutes. Store the result as a secret.
- Tools: `run_task`, `get_result`, `stop_task`, `session_command`,
  `list_sessions`. Long tasks return `running`; keep polling with
  `get_result`. See [What it can do](docs/guide.md#what-it-can-do).

**Rules.**

- Never print, paste or send a Telegram token, WeChat bot token, Photon secret, MCP key or
  pairing code into a chat or log. Prefer `mcp-key offer` + `/claim` over
  `mcp-key add`, which prints the key.
- Auto mode is on by default: tool calls run without asking. Don't turn on
  the web page or MCP, or change `/auto`, without the user saying so.
- Files are only sent back from the working directory, omatether's inbox or
  the temp directory, never hidden files, up to 50 MB (20 MB over MCP).

MIT licensed.
