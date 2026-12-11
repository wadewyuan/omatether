# omatether guide

The full reference: every install option, setup step, command and setting.
The short version is the [README](../README.md).

## Install

On Linux (x86_64) or macOS, the install script fetches the prebuilt binary
from the latest [release](https://github.com/wadewyuan/omatether/releases),
checks its checksum, and puts it in `~/.local/bin`:

```bash
curl -fsSL https://raw.githubusercontent.com/wadewyuan/omatether/main/install.sh | sh
omatether setup
```

Run the same line again to upgrade. `OMATETHER_VERSION=0.2.0` picks a release
and `PREFIX=/usr/local` another location. If you'd rather not pipe to `sh`,
download the tarball for your platform from the release page yourself: the
binary and `photon-sidecar/` go side by side.

On macOS you can use Homebrew instead (new, and less travelled than Linux, so
reports are welcome):

```bash
brew install wadewyuan/tap/omatether
omatether setup
```

On Arch, each release carries `PKGBUILD` (from source) and `PKGBUILD.bin`
(prebuilt) with their checksums filled in; download one (rename
`PKGBUILD.bin` to `PKGBUILD`) next to `contrib/omatether.install` and run
`makepkg -si`. They are not on the AUR yet.

On Windows (x86_64), run the PowerShell install script:

```powershell
irm https://raw.githubusercontent.com/wadewyuan/omatether/main/install.ps1 | iex
omatether setup
```

`omatether setup` registers a per-user Task Scheduler job (`Omatether`) that
starts at logon with no admin prompt, logs to
`%LOCALAPPDATA%\omatether\omatether.log`, and reads credentials from
`%APPDATA%\omatether\env`. If you prefer running inside WSL2, the Linux
install script also works once systemd is enabled in `/etc/wsl.conf`.

Anywhere else, build it with `cargo install --locked --path .` from a checkout and run
`omatether setup`. It runs as a systemd user service on Linux, a LaunchAgent on
macOS, and a Task Scheduler job on Windows. A laptop that is asleep can't
answer, so turn off sleep on power if you want it reachable.

You need at least one agent CLI on the machine (`claude`, `codex`, `pi`,
`crush`, `opencode`, `grok`, `copilot` or `agy`), plus `node` if you want iMessage and
[Tailscale](https://tailscale.com) if you want MCP or the web page away from
home.

The agent a new thread starts on is `OMATETHER_AGENT` if you set it, else
`omarchy default agent` on Omarchy, else the first of those CLIs that is
installed. `/agent` switches it per thread, and `/handoff` passes a task to
another agent mid-way (see below).

## Setup

`omatether setup` walks you through it. It checks each credential the moment
you paste it, writes `~/.config/omatether/env` (mode 600), then starts the
service (systemd on Linux, launchd on macOS) and confirms it stayed up. Running it again is safe: anything already
configured is kept.

**Telegram.** Create a **new** bot with [@BotFather](https://t.me/BotFather)
and paste its token. Don't reuse a bot another program uses: only one program
can read a bot's messages, and two would steal each other's. Setup then asks
you to message the bot once, and takes your user id from that message.

**WeChat (optional).** Uses Tencent's iLink bot API, the one behind WeChat's
ClawBot plugin. Setup prints a QR code in the terminal; scan it with WeChat
on your phone and confirm. If WeChat shows a number, type it into setup. The
code lasts about two minutes and setup fetches a new one when it runs out.
Only the account that scanned can talk to the bot. Direct messages only;
text, voice (WeChat's own transcript), pictures, videos and files work in both
directions. If the bot stops answering, its login has expired: run
`omatether weixin-setup` to scan again (`--svg <file>` also writes the code
as an image, handy when the terminal is not in front of you), then restart
the service. A bot login used by another program (Hermes, OpenClaw) can't be
shared; this makes a new one.

**iMessage (optional).** Uses [Photon](https://app.photon.codes/), a hosted
service, so no Mac is needed. Create a project there, and give setup its id,
its secret and your phone number. Setup registers your number and prints the
number you text. Each project gets its own line, so a new project means a new
number to text.

**Web page (optional).** omatether serves its own chat page that your phone
opens directly; see [Your own chat page](#your-own-chat-page-web). Setup asks whether to
turn it on, and whether to listen on the LAN (the default when Tailscale is
not installed). You can skip Telegram and iMessage and use only this. Pair
the phone afterwards with `omatether web pair phone`.

Only the Telegram user, the WeChat account that scanned, and the phone number you give setup can use the bridge. A
message from anyone else is ignored and never answered.

**MCP** is not part of `omatether setup`; it is off until you turn it on. See
[Other agents on your tailnet](#other-agents-on-your-tailnet-mcp).

## Using it

Send a message and the agent works on it. On Telegram its reply builds up in
place as it works. iMessage can't edit a sent message, so there you see typing
dots, then the answer arrives whole. A long answer continues in the next
message rather than being cut.

| Command | Effect |
|---|---|
| `/new` | Stop all subtasks and start a fresh main session in `~/Work` (or `OMATETHER_WORK_DIR`) if it exists |
| `/stop` | Interrupt the running turn (and clear queued messages) |
| `/task [prompt]` | Start another task alongside this one (with no prompt, the next message starts it) |
| `/tasks` | List tasks. Tap one in Telegram, or reply with its number |
| `/close [n ...\|all]` | Close the current subtask, numbered subtasks, or all subtasks |
| `/cd <path>` | Change the working directory (starts a fresh session) |
| `/agent <name>` | Switch agent: claude, codex, pi, crush, opencode, copilot, grok, agy. Switching back resumes that agent's conversation |
| `/resume [agent] [last\|n\|id]` | Take over a session started in a terminal or an editor, in its own directory. No argument lists the recent ones; `/resume codex` lists only codex's |
| `/handoff <name> [what to do]` | Pass the task to another agent with what has happened so far, and start it working |
| `/model [name]` | List models, or switch without losing the conversation |
| `/effort [level]` | Show or change reasoning/thinking effort (`/effort default` to reset) |
| `/status` | Agent, model (and effort), directory, and whether a turn is running |
| `/log` | The last turn in full, with every tool call |
| `/send <path>` | Send a file from this machine to the chat |
| `/auto [on\|off]` | Whether tool calls run without asking. **On by default** |
| `/allow`, `/deny <why>` | Answer a permission question |
| `/help` | This list |

**Taking over a terminal session.** `/resume` lists the sessions you
started outside the chat on this machine, newest first, from every agent
omatether drives except crush, and `/resume last` (or a number, or the start
of an id) moves the thread onto one: the agent becomes that session's, so
does the directory, and the next message continues its conversation.
`/resume codex` keeps the list to one agent, and `/resume codex last` takes
its newest. Asking in words works too ("take over my last Codex session").
Quit it in the terminal first, because two programs writing one session
split the conversation. The reply warns when the session was active in the
last few minutes. Sessions this service already holds are left out, and so
are the ones it ran itself, as far as each agent lets that be told:

- **claude, codex**: only interactive sessions. `claude -p` and `codex exec`
  runs are left out.
- **pi**: sessions carrying this service's brief are left out. Other `pi -p`
  runs look like terminal ones.
- **opencode, copilot, grok, agy**: everything the agent lists over ACP,
  sessions from an editor included, and ones this service made for a task
  that has since been closed. Listing asks each agent, and agy takes a
  couple of seconds.

To go back the other way, `/status` shows the session id, for example for
`claude --resume <id>`.

**Handing a task to another agent.** When an agent stops mid-task, often
because it hit its usage limit, `/handoff codex` (or any other agent) moves
the thread over and starts it at once. It gets a file of what this thread was
asked and what the last agent said and ran, and is told to check the working
tree before it touches anything. Add words to give it a different
instruction: `/handoff pi finish the tests and commit`. When a turn fails on
what looks like a limit, the chat suggests this itself. Each agent keeps its
own conversation in the thread, so `/handoff claude` after the limit resets
resumes claude where it was and tells it only what happened since. The
record behind this is omatether's own, `$XDG_STATE_HOME/omatether/journal/`:
requests, the agents' words, and which tools ran, but not their output.
`/new` clears it.

A chat can run more than one task. `/task <prompt>` starts one immediately, or `/task` then the next message starts another and names it from that message (`/task` again cancels). If a task is mid-turn when you send another message, you can queue it to run when the turn finishes, interrupt and send it immediately, or start a new subtask with it (via buttons on Telegram/Web, or by replying `1` / `2` / `3` on iMessage). The task you are in gets ordinary replies. `/tasks` lists them. `/close [n ...|all]` closes subtasks, and `/new` stops all subtasks and starts a completely fresh main session. Once there are two, every reply starts with its task's number and name, e.g. `[2] login timeout`. On iMessage, replying to a task's message (swipe it, or tap and hold, then Reply) sends your message to that task and switches to it — persisted across restarts.

**Or just ask the agent.** "Spin this off as its own task", "switch to the
other task", "work in `~/src/foo`", "switch to sonnet", "set effort to high", "give this to codex": the agent can do these itself with
`omatether task new|list|switch|close`, `omatether cd`, `omatether agent list`, `omatether model`, `omatether effort`, `omatether
handoff`, `omatether agent` and `omatether send`, which talk to the running
service over a private socket. `send` reaches you right away, mid-turn or
when a background job it started finishes, and only in the chat the agent is
working for. Agents learn these from a skill that `omatether setup`
installs into `~/.agents/skills` (read by every agent but Claude Code) and
`~/.claude/skills`; `omatether skill install` does just that step. A new task started this way runs
alongside, and the chat stays where it was. A handoff, agent switch, model/effort change or
directory change waits for the agent's own turn to end, and `/stop` calls it
off. Approving tool calls (`/auto`, `/allow`, `/deny`) and `/new` are not on
offer: those stay with you.

Anything else goes to the agent as typed, including its own slash commands,
so `/review` works.

**Photos and files** are saved to `~/.local/state/omatether/in/` and passed to
the agent as a file path, with your caption as the prompt. The limit is 20 MB.
Files are private to you and deleted after a week.

**Voice notes** are heard when the agent can take audio: today that is
Antigravity (`agy`), on a model that can hear, and `/status` says so once
a session is running. Telegram voice notes and ogg, mp3, wav, m4a, aac,
flac or aiff files go in as audio. Every other agent gets the file's path,
like any file. WeChat sends its own transcript instead of the recording.
An iMessage voice note in Apple's CAF format is always a path.

**Files come back too.** Ask the agent for one, or type `/send <path>`. Only
files in the thread's working directory, omatether's own inbox, or the temp
directory are sent, up to 50 MB, and nothing hidden, so `~/.ssh` and `.env`
stay put even when the agent is working in your home directory.

## Agents, and what they may do without asking

**Tool calls run without asking by default.** Asking about every command from
a phone quickly turns into tapping Allow without reading, which only looks
like review. Use `/auto off` in a thread to be asked before the agent runs a
command, edits a file or deletes one. On Telegram you get Allow / Deny
buttons; on iMessage you reply `/allow` or `/deny`.

Only Claude, opencode, Copilot, Grok and Antigravity (`agy`) can be asked at all:

| Agent | Can ask before a tool call |
|---|---|
| `claude`, `opencode`, `copilot`, `grok`, `agy` | **yes** |
| `codex` | no (approves inside its sandbox) |
| `pi`, `crush` | no |

Every agent streams its reply and takes `/model` and `/effort`.

opencode, Copilot, Grok and Antigravity are driven over the
[Agent Client Protocol](https://agentclientprotocol.com) (`opencode acp`,
`copilot --acp`, `grok agent --no-leader stdio`, `agy acp`). omatether turns opencode's
asking on for every tool; a rule in opencode's own config that allows a tool
still wins. Copilot asks the way it does in a terminal: commands it judges
read-only, like `ls`, run without a question, and a command you told it to
always allow stays allowed. Grok starts in ask mode, and agy in its default
mode, so a file write is a question on both. `/deny <why>` refuses the call, but ACP has no way to pass the *why*
along, and
opencode treats a refusal as the end of the turn. Copilot needs `copilot login`
run once on the machine first; Grok and agy need to be logged in the same way.

> **Codex, Pi and crush run their tools as they decide, and omatether
> cannot stop them.** Switching to one is one `/agent` away for anyone on the
> allowlist. `/agent` says so when you switch.

crush runs as `crush run`, one process per message. Its reply streams into the
chat, but it reports no tool calls, so `/log` shows only its text. It needs a
provider set up in crush first (run `crush` once).

## Your own chat page (web)

If you'd rather not go through Telegram or iMessage at all, omatether can
serve its own chat page, and your phone talks to it directly: over your home
Wi-Fi, or from anywhere over [Tailscale](https://tailscale.com). It streams
like Telegram does, has Allow/Deny buttons, and sends files both ways. Add it
to your home screen and it opens like an app.

It is off until you turn it on, either in `omatether setup` or in
`~/.config/omatether/env`:

```
OMATETHER_WEB=tailnet, lan, local   # any combination of tailnet, lan, local; unset is off
# OMATETHER_WEB_PORT=8743           # the default
```

`local` serves on `https://localhost:8743` without pairing (whoever can reach
loopback already has this machine); `tailnet` and `lan` require pairing once
from your phone.

Restart omatether, then pair your phone:

```bash
omatether web pair phone
```

That prints a link, a QR code and a one-time code good for 15 minutes. On the
phone:

1. **Trust omatether's certificate, once.** Open the `/ca.crt` link it
   prints, carry on past the browser's warning (this is the one time you
   will see it), and check the SHA-256 matches. On an iPhone, install it under
   Settings › General › VPN & Device Management, then turn it on under
   Settings › General › About › Certificate Trust Settings. On Android:
   Settings › Security › Encryption & credentials › Install a certificate ›
   CA certificate.
2. **Open the pairing link** (or scan the QR code). The page pairs itself and
   opens the chat.

**On the LAN, a firewall may be in the way.** If the tailnet link works and
the LAN one just times out, let the port through from your home network:

- **Linux with ufw:** `sudo ufw allow from 192.168.1.0/24 to any port 8743 proto tcp`
  (your own subnet; `ip -br addr` shows it). firewalld:
  `sudo firewall-cmd --zone=home --add-port=8743/tcp --permanent && sudo firewall-cmd --reload`.
- **macOS:** the firewall is off by default and rules are per app, not per
  port. If it is on, add the `omatether` binary under System Settings ›
  Network › Firewall › Options (a background service may never show the
  usual "accept incoming connections?" prompt), and check it again after
  `brew upgrade` replaces the binary.

Tailscale traffic usually gets through without this, which is why the tailnet
can work while the LAN does not.

```bash
omatether web list            # paired devices, and codes not used yet
omatether web revoke phone    # unpair; an open page is cut off at once
omatether web ca              # where the certificate is, and its fingerprint
```

How it is kept private:

- **Always HTTPS, even on the LAN.** omatether makes its own certificate
  authority on first use (`~/.config/omatether/web/`). It can only vouch for
  private and Tailscale addresses and `.local`/`.ts.net` names, never a
  public website, so trusting it on your phone trusts this bridge and
  nothing else.
- **Every device is paired.** A paired device holds a key that is made when
  it pairs and never shown anywhere. Only its hash is kept here. With no
  devices paired, nothing gets in.
- **Only nearby addresses.** Connections from outside your LAN (when it is
  on) and your tailnet are dropped before TLS.

All your paired devices share one conversation. The page keeps the last 300
messages, across restarts too (in `web-history.json` beside the state
database, readable only by you). **Notifications:** tap 🔕 in the page's header to turn them on (on an
iPhone, from the home-screen app; Safari itself cannot). You then get a
notification when a reply finishes or a question is waiting, but only while
no page is open in front of you. They travel through your phone maker's
push service, encrypted so that only your phone can read them. The pairing code is a credential for 15
minutes, so don't paste it into a chat you share.

## Other agents on your tailnet (MCP)

omatether can also be an [MCP](https://modelcontextprotocol.io) server, so an
AI agent on another machine on your Tailscale network (a cloud agent's
sandbox, a laptop, a CI runner) can hand tasks to the agents on this one and
get the answers back. An agent on this same machine can use it too, over
localhost (`local` mode, below). To the agents here it is just another channel: each
caller gets sessions with their own conversation, directory and agent, the
same commands work, and auto mode applies as it does everywhere.

### Turn it on

Add to `~/.config/omatether/env`, then restart the service
(`systemctl --user restart omatether`, or on macOS
`launchctl kickstart -k gui/$(id -u)/com.github.wadewyuan.omatether`):

```
OMATETHER_MCP=on                               # the tailnet; or tailnet,local, or local
# OMATETHER_MCP_PORT=8742                      # the default
# OMATETHER_MCP_ALLOWED=laptop,ci-runner       # tailnet device or login names; unset = any
```

`on` (or `tailnet`) listens on this machine's Tailscale addresses, and starts
once Tailscale is up. `local` listens on localhost (`127.0.0.1` and `::1`),
for an agent running on this machine; it needs no Tailscale. It is never on
the LAN. Every caller has to get past three checks:

1. **On your tailnet, or on this machine in `local` mode.** Anything else
   cannot even connect. A tailnet request's device is looked up with
   `tailscale whois`; `OMATETHER_MCP_ALLOWED` narrows the tailnet only.
2. **An API key.** Each agent gets its own, sent as
   `Authorization: Bearer omt_...` (or `X-API-Key: omt_...`). No key, or no
   keys made yet, means the request is refused. This holds on localhost too:
   the agents omatether itself runs are programs on this machine, and a
   keyless port would let one start a session of its own with auto mode on,
   around a thread where you had turned it off.
3. **Not a browser.** A request carrying an `Origin` header is refused, so a
   web page open on one of your devices cannot reach in.

### Give an agent a key

Let the agent collect its key itself, so it is never shown anywhere else: not
in your terminal, not in a chat, not to the agent you asked to set it up.

```bash
omatether mcp-key offer my-agent --node <its tailnet device>   # open 15 min; --minutes N
```

Then tell that agent to run, once:

```bash
curl -sS -X POST http://<this-machine>:8742/claim
```

and keep the output as a secret. For an agent on this machine, offer it with
`--node local` and have it claim from `http://127.0.0.1:8742/claim`; a
`local` offer can only be claimed over localhost. The key is created at that moment and is in
that response only. Only the named device can claim it (Tailscale says which
device is connecting, not the request), only once, and only before the offer
expires. `omatether mcp-key withdraw my-agent` cancels an offer.

```bash
omatether mcp-key list               # keys and open offers, by name
omatether mcp-key revoke my-agent    # takes effect on the next request
omatether mcp-key add my-agent       # prints a key here instead, once
```

Only a SHA-256 of each key is kept, in `~/.config/omatether/mcp-keys`. Use
`add` only at a terminal you are sitting at: a key printed in a chat or a log
is a key someone else can use.

### Connect the agent

The endpoint is `http://<this-machine>:8742/mcp`, or
`http://127.0.0.1:8742/mcp` from this machine in `local` mode. Streamable
HTTP. For Claude Code:

```bash
claude mcp add --transport http omatether http://<this-machine>:8742/mcp \
  --header "Authorization: Bearer $OMATETHER_MCP_KEY"
```

Any MCP client that can send a header works the same way.

### What it can do

| Tool | Does |
|---|---|
| `run_task` | Send a prompt, and any files, to a session's agent and wait for its answer |
| `get_result` | Keep waiting on a task that came back `running` |
| `stop_task` | Interrupt the running task; the conversation is kept |
| `session_command` | Any chat command: `/status`, `/new`, `/cd`, `/agent`, `/resume`, `/handoff`, `/model`, `/effort`, `/auto`, `/allow`, `/deny`, `/log`, `/send`, `/help` |
| `list_sessions` | This key's sessions, and which are running |

- **Sessions.** Named by the caller (`default` if not), one conversation each,
  kept across restarts. They belong to a key, so two agents never share one.
  Sessions run in parallel; a session runs one task at a time, and a second is
  refused until the first finishes or is stopped. New sessions start in the
  service's `--dir`; `/cd` moves them.
- **Long tasks.** A call waits up to `wait_seconds` (default 45, at most 600)
  and then returns `running`, so it stays inside the client's timeout. That
  reply shows how far the agent has got (each tool call and what it has written
  so far), so the caller can keep waiting with `get_result`, redirect it or
  stop it. Only the final answer comes back when it finishes; the working is
  in `/log`. Nothing is streamed.
- **Files in.** `run_task` takes `files`: each a `name` and its contents as
  base64 `data`, or plain `text`, up to 20 MB each. They land in the same
  private inbox as a photo from your phone, deleted after a week, and the agent
  gets their paths.
- **Files out.** Whatever the agent hands over (or `/send <path>`) comes back
  inline in the result, images as images, up to 20 MB, under the same rules as
  on the chats: only from the working directory, the inbox or the temp
  directory, and nothing hidden.
- **The agent here knows who is asking.** It is told an AI agent is calling
  and that only its final message is returned, so it writes that message to
  stand on its own: what it did, the result, exact paths and values.

> **Auto mode is on here too.** An agent holding a key can run commands on
> this machine as you, without asking. `/auto off` in a session makes Claude
> ask first, and the question comes back as the result for the caller to
> answer with `/allow` or `/deny`. Give each agent its own key so one can be
> revoked without the others, and use `OMATETHER_MCP_ALLOWED` or your tailnet
> ACLs to narrow which devices may connect at all.

## Running it

```bash
systemctl --user status omatether
journalctl --user -fu omatether
```

On macOS:

```bash
launchctl print gui/$(id -u)/com.github.wadewyuan.omatether | grep state
tail -f ~/Library/Logs/omatether.log
```

launchd doesn't rotate that log; truncate it if it ever gets large
(`: > ~/Library/Logs/omatether.log`).

It opens no ports unless you turn on MCP or the web page: MCP only on the
tailnet and, if you ask, localhost, the web page on the tailnet and, if you ask, the LAN (which may need
a firewall rule; see the web section).
Telegram is polled from this machine, and the iMessage helper listens on
localhost only. Every MCP request is logged with the key and device it came
from (`journalctl --user -u omatether | grep mcp`, or `grep mcp` the log
file on macOS). On macOS the Tailscale app's own CLI is used if `tailscale`
isn't on `PATH`.

**Manual setup**, if you'd rather not use `omatether setup`: write
`~/.config/omatether/env` with mode 600:

```
OMATETHER_TELEGRAM_TOKEN=123456:AA...
OMATETHER_TELEGRAM_ALLOWED_USERS=<your numeric telegram id>

OMATETHER_PHOTON_PROJECT_ID=...
OMATETHER_PHOTON_PROJECT_SECRET=...
OMATETHER_PHOTON_ALLOWED_USERS=<your phone, e.g. +15551234567>

OMATETHER_MCP=on

OMATETHER_WEB=tailnet, lan, local

# OMATETHER_AGENT=codex          # the agent new threads start on
# OMATETHER_WORK_DIR=~/src       # where /new starts; default ~/Work
```

Any one channel is enough; leave out the ones you don't use.

`serve` reads this file itself, so it works the same from a terminal, from
systemd and from launchd; anything already set in the environment wins over
it. Then `systemctl --user enable --now omatether`. A source build runs
`omatether setup` the same way. It writes a unit (or LaunchAgent) for the
binary you ran it from, and the iMessage helper needs `npm install` in `vendor/photon-sidecar`
once (setup offers to run it).

## Uninstall

```bash
systemctl --user disable --now omatether
rm -f ~/.config/systemd/user/omatether.service   # not there for the Arch package
rm -rf ~/.config/omatether ~/.local/state/omatether
# then whichever way you installed it:
rm -rf ~/.local/bin/omatether ~/.local/share/omatether   # install script
sudo pacman -R omatether-bin                             # or omatether
```

On macOS:

```bash
launchctl bootout gui/$(id -u)/com.github.wadewyuan.omatether
rm -f ~/Library/LaunchAgents/com.github.wadewyuan.omatether.plist ~/Library/Logs/omatether.log
rm -rf ~/.config/omatether ~/.local/state/omatether
brew uninstall omatether                                 # or, for the install script:
rm -rf ~/.local/bin/omatether ~/.local/share/omatether
```

Also revoke the bot with @BotFather if you won't use it again, and remove the
omatether entry from any agent you gave an MCP key (the keys die with
`~/.config/omatether`).


## More

[internals.md](internals.md) covers how it's built: architecture,
how Claude Code's tools are gated, decisions taken, and what is verified.
[CLAUDE.md](../CLAUDE.md) has the cross-cutting rules. Per-agent and per-channel
details are in the module docs at the top of each adapter.
