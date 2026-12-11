//! omatether — your coding agent, reachable from a chat thread.
//!
//! `serve` runs the bridge. `repl` is the milestone-1 instrument: the same
//! agent driver with a terminal on the front, useful for watching the wire
//! protocol when a Claude Code release changes it.

mod acp;
mod agent;
mod channel;
mod claude;
mod codex;
mod command;
mod config;
mod control;
mod core;
mod crush;
mod event;
mod journal;
mod launchd;
mod lines;
mod mcp_keys;
mod outbox;
mod pi;
mod platform;
mod render;
mod schedule;
mod sendfile;
mod setup;
mod skill;
mod store;
mod takeover;
mod windows_task;

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::agent::Agent;
use crate::channel::mcp::{self, Mcp};
use crate::channel::photon::{self, Photon};
use crate::channel::telegram::Telegram;
use crate::channel::web::{self, Web};
use crate::channel::weixin;
use crate::channel::{Channel, Inbound};
use crate::core::Core;
use crate::event::{AgentEvent, Decision};
use crate::store::Store;

#[derive(Parser, Debug)]
#[command(name = "omatether", version, about = "Your coding agent, over chat")]
struct Args {
    #[command(subcommand)]
    command: Mode,
}

#[derive(Subcommand, Debug)]
enum Mode {
    /// Run the bridge: chat channels in, agent out.
    Serve {
        /// Working directory for threads that have not set one.
        #[arg(long, default_value = ".")]
        dir: PathBuf,

        /// State database. Defaults to $XDG_STATE_HOME/omatether/state.db.
        #[arg(long)]
        state: Option<PathBuf>,

        /// The Photon sidecar directory. Default: the packaged copy, else the
        /// one vendored beside this binary's source. See default_sidecar_dir.
        #[arg(long)]
        photon_sidecar: Option<PathBuf>,

        /// Agent a thread uses until told otherwise. Defaults to
        /// $OMATETHER_AGENT, then `omarchy default agent` on Omarchy, then the
        /// first supported agent installed.
        #[arg(long)]
        agent: Option<String>,

        /// Append logs to this file instead of stderr (used by background
        /// runners like Windows Task Scheduler).
        #[arg(long)]
        log_file: Option<PathBuf>,
    },

    /// One-time Photon setup: register your phone and report the line to text.
    PhotonSetup {
        /// Your phone number, E.164 (e.g. +15551234567).
        #[arg(long)]
        phone: String,
    },

    /// Connect WeChat: show a login code to scan in WeChat, and save the bot
    /// it binds. Run again to log in afresh when the login expires.
    WeixinSetup {
        /// Also write the code as an SVG here, to scan from a phone's album
        /// when the terminal is not in front of you.
        #[arg(long)]
        svg: Option<PathBuf>,
    },

    /// Manage the API keys agents use to call the MCP channel.
    McpKey {
        #[command(subcommand)]
        action: KeyAction,
    },

    /// The web channel: pair a phone or browser, list or revoke devices, or
    /// show the certificate authority a device has to trust.
    Web {
        #[command(subcommand)]
        action: WebAction,
    },

    /// Guided first-run setup: credentials, env file, and the background
    /// service (systemd on Linux, launchd on macOS).
    /// Safe to re-run — what is configured is kept.
    Setup,

    /// Drive one agent session from this terminal.
    Repl {
        #[arg(long, default_value = ".")]
        dir: PathBuf,

        /// Which agent to drive. Defaults as `serve --agent` does.
        #[arg(long)]
        agent: Option<String>,

        /// Resume an existing session instead of starting a new one.
        #[arg(long)]
        session_id: Option<String>,

        /// Start on this model instead of the agent's own choice.
        #[arg(long)]
        model: Option<String>,

        /// Start at this reasoning/thinking effort level instead of default.
        #[arg(long)]
        effort: Option<String>,

        /// Send this prompt immediately on start.
        prompt: Option<String>,
    },

    /// Tasks in the chat an agent is running in. For agents omatether
    /// started: they find their thread in $OMATETHER_THREAD.
    Task {
        #[command(subcommand)]
        action: TaskAction,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long, global = true)]
        thread: Option<String>,
    },

    /// The skill that teaches agents `task`, `cd`, `agent`, `model`, `effort`,
    /// `handoff` and `send`.
    Skill {
        #[command(subcommand)]
        action: SkillAction,
    },

    /// Change this task's working directory, when the running turn ends
    /// (starts a fresh session).
    Cd {
        /// The directory to work in.
        path: String,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long)]
        thread: Option<String>,
    },

    /// Take over a session the person started outside this service (claude,
    /// codex, pi, opencode, copilot, grok, agy), in its own directory, when
    /// the running turn ends. No argument (or `list`) lists the recent ones,
    /// an agent's name alone lists only its; `last`, a number from the list,
    /// or the start of an id picks one, after the agent's name if the list
    /// was kept to one.
    Resume {
        #[arg(num_args = 0..=2)]
        session: Vec<String>,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long)]
        thread: Option<String>,
    },

    /// Switch this task to another agent, when the running turn ends.
    /// `omatether agent list` (or no name) lists the agents instead.
    Agent {
        name: Option<String>,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long)]
        thread: Option<String>,
    },

    /// Read or change the model for this task. `omatether model` (or `list`)
    /// reports the active model and available models; `default` resets it.
    Model {
        name: Option<String>,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long)]
        thread: Option<String>,
    },

    /// Read or change the reasoning/thinking effort level for this task.
    /// `omatether effort` (or `list`) reports the active and supported levels;
    /// `default` resets it.
    Effort {
        level: Option<String>,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long)]
        thread: Option<String>,
    },

    /// Say something in this task's chat right away, or send a file.
    Send {
        /// The message, or the file's caption.
        text: Vec<String>,
        /// A file to send, from the working directory or the temp directory.
        #[arg(long)]
        file: Option<PathBuf>,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long)]
        thread: Option<String>,
    },

    /// Hand this task to another agent with what has happened so far, and
    /// start it working, when the running turn ends.
    Handoff {
        agent: String,
        /// What the next agent should do. Default: carry on.
        words: Vec<String>,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long)]
        thread: Option<String>,
    },

    /// Persistent scheduled prompts managed by omatether so they survive
    /// service and agent restarts, automatically resuming the session when due.
    Schedule {
        #[command(subcommand)]
        action: ScheduleAction,
        /// The thread to act on, instead of $OMATETHER_THREAD.
        #[arg(long, global = true)]
        thread: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
enum SkillAction {
    /// Write the skill and link it into every agent skills directory that
    /// exists (~/.agents/skills, ~/.claude/skills, ~/.codex/skills, …).
    Install,
}

#[derive(Subcommand, Debug)]
enum TaskAction {
    /// The chat's tasks, numbered as /tasks numbers them.
    List,
    /// Start a separate task on this prompt. The chat stays where it is.
    New {
        /// What the task is for. This is the new task's first prompt.
        prompt: Vec<String>,
        /// A short name for it. Default: taken from the prompt.
        #[arg(long)]
        title: Option<String>,
    },
    /// Move the chat to task <number>: the person's next message goes there.
    Switch { number: u32 },
    /// Close and remove one or more subtasks by number (never task 1, main).
    Close {
        #[arg(required = true)]
        numbers: Vec<u32>,
    },
}

#[derive(Subcommand, Debug)]
enum ScheduleAction {
    /// List active scheduled jobs in this chat.
    List,
    /// Schedule a prompt for this task (pick one of --in, --at, or --cron).
    Add {
        /// Run once after a relative delay (e.g. 30m, 2h, 1h30m, 2d).
        #[arg(long = "in", value_name = "DELAY")]
        after: Option<String>,
        /// Run once at a wall-clock time (e.g. 02:00, 08:30, "2026-12-10 08:30").
        #[arg(long, value_name = "TIME")]
        at: Option<String>,
        /// Run on a 5-field cron schedule (minute hour day month weekday).
        #[arg(long, value_name = "EXPR")]
        cron: Option<String>,
        /// Stop a --cron schedule after this many runs (default: unlimited).
        #[arg(long)]
        max_runs: Option<u32>,
        /// How late a missed run may still start, in seconds, after a
        /// restart or sleep (default 1800 = 30m; 0 = however late).
        #[arg(long)]
        misfire_secs: Option<i64>,
        /// The prompt to send to this task when the schedule fires.
        #[arg(required = true)]
        prompt: Vec<String>,
    },
    /// Cancel one or more active scheduled jobs by id, or `all`.
    Cancel {
        #[arg(required = true)]
        targets: Vec<String>,
    },
}

/// One request to the running `serve`; its answer on stdout, or stderr and a
/// failing exit when it refused.
fn control_call(thread: Option<String>, op: control::Op) -> Result<()> {
    let default_socket =
        control::socket_path(default_state_path().parent().unwrap_or(Path::new(".")));
    let (thread, socket) = control::target(thread, default_socket)?;
    let reply = control::call(&socket, thread, op)?;
    if !reply.ok {
        bail!("{}", reply.text);
    }
    println!("{}", reply.text);
    Ok(())
}

#[derive(Subcommand, Debug)]
enum KeyAction {
    /// Make a key for one agent and print it. It is shown only this once.
    Add {
        /// A name for the agent it is for, e.g. grokbot. Its sessions are kept
        /// under this name.
        name: String,
    },
    /// Hold a key for one tailnet device to collect itself, so it is never
    /// shown here or anywhere else. The device POSTs to
    /// http://<this-machine>:<port>/claim within the time limit and gets the
    /// key in the response, once.
    Offer {
        /// A name for the agent it is for, e.g. grokbot.
        name: String,
        /// The device, by its tailnet name as `tailscale status` shows it, or
        /// `local` for a program on this machine (OMATETHER_MCP must include
        /// local). A `local` offer is claimed over the loopback only.
        #[arg(long)]
        node: String,
        /// Minutes the offer stays open.
        #[arg(long, default_value_t = 15)]
        minutes: u64,
    },
    /// Withdraw an offer nobody has claimed yet.
    Withdraw { name: String },
    /// List the keys by name, and open offers. The keys themselves are not stored.
    List,
    /// Revoke a key. Takes effect on the next request; no restart needed.
    Revoke { name: String },
}

#[derive(Subcommand, Debug)]
enum WebAction {
    /// Open a one-time pairing code for a device and print the link (and a
    /// QR code) to open on it. The device's key is made when it pairs and
    /// never shown anywhere.
    Pair {
        /// A name for the device, e.g. phone.
        name: String,
        /// Minutes the code stays good.
        #[arg(long, default_value_t = 15)]
        minutes: u64,
    },
    /// Paired devices, and codes not yet used.
    List,
    /// Unpair a device. Takes effect at once, open pages included.
    Revoke { name: String },
    /// Where the certificate authority is, and its fingerprint.
    Ca,
}

fn web_command(action: WebAction) -> Result<()> {
    let devices = web::devices_path();
    let tls_dir = web::tls::default_dir();
    let port = web_port()?;
    match action {
        WebAction::Pair { name, minutes } => {
            let (_, ca) = web::tls::load_or_create_ca(&tls_dir)?;
            let code = web::offer_pairing(&devices, &name, minutes)?;
            let modes = web_modes()?;
            let mut hosts = Vec::new();
            if modes.lan {
                hosts.extend(lan_addresses());
            }
            if modes.tailnet {
                hosts.extend(tailnet_addresses());
            }
            if hosts.is_empty() {
                hosts.push(crate::core::hostname());
            }
            if !modes.is_on() {
                eprintln!(
                    "Note: the web channel is off. Set OMATETHER_WEB — a comma-separated \
                     list of tailnet, lan, local — in {} and restart omatether before \
                     pairing.\n",
                    config::env_path().display()
                );
            }
            let first = format!("https://{}:{port}/#pair={code}", hosts[0]);
            println!(
                "Pairing '{name}' for {} minutes. Code: {code}\n",
                minutes.clamp(1, 24 * 60)
            );
            println!("1. Once per device, trust omatether's certificate:");
            println!(
                "   open https://{}:{port}/ca.crt (continue past the warning)",
                hosts[0]
            );
            println!("   SHA-256: {}", web::tls::fingerprint(ca.as_ref()));
            println!("   iPhone: Settings › General › VPN & Device Management › install it,");
            println!(
                "           then Settings › General › About › Certificate Trust Settings › on."
            );
            println!("   Android: Settings › Security › Encryption & credentials › Install a");
            println!("           certificate › CA certificate.\n");
            println!("2. Open this on the device (or scan it):\n   {first}");
            for host in &hosts[1..] {
                println!("   https://{host}:{port}/#pair={code}");
            }
            println!();
            if let Ok(qr) = qrcode::QrCode::new(first.as_bytes()) {
                let art = qr
                    .render::<qrcode::render::unicode::Dense1x2>()
                    .dark_color(qrcode::render::unicode::Dense1x2::Light)
                    .light_color(qrcode::render::unicode::Dense1x2::Dark)
                    .quiet_zone(true)
                    .build();
                println!("{art}");
            }
            println!("The code works once. Then add the page to the home screen.");
        }
        WebAction::List => {
            let keys = mcp_keys::load(&devices)?;
            let offers = mcp_keys::load_offers(&devices)?;
            if keys.is_empty() && offers.is_empty() {
                println!("No devices. Pair one with `omatether web pair <name>`.");
            }
            for key in keys {
                println!("{}\tpaired {}", key.name, key.created);
            }
            for offer in offers {
                println!("{}\tcode open, expires {}", offer.name, offer.expires);
            }
        }
        WebAction::Revoke { name } => {
            let withdrew = mcp_keys::withdraw(&devices, &name)?;
            if mcp_keys::revoke(&devices, &name)? {
                println!("Unpaired '{name}'.");
            } else if withdrew {
                println!("Withdrew the open code for '{name}'.");
            } else {
                bail!("there is no device named '{name}'");
            }
        }
        WebAction::Ca => {
            let (_, ca) = web::tls::load_or_create_ca(&tls_dir)?;
            println!("{}", web::tls::ca_cert_path(&tls_dir).display());
            println!("SHA-256: {}", web::tls::fingerprint(ca.as_ref()));
            println!("A device can also fetch it from https://<this machine>:{port}/ca.crt");
        }
    }
    Ok(())
}

/// This machine's private IPv4 addresses, for links a phone on the LAN can open.
fn lan_addresses() -> Vec<String> {
    // Container and VM bridges have private addresses too, and a phone can
    // reach none of them; 192.168 first, since that is what home Wi-Fi uses.
    const VIRTUAL: &[&str] = &[
        "docker",
        "br-",
        "veth",
        "virbr",
        "vmnet",
        "lxc",
        "lxd",
        "podman",
        "cni",
        "flannel",
        "tailscale",
        "utun",
        "zt",
        "wg",
    ];
    let mut out: Vec<std::net::Ipv4Addr> = if_addrs::get_if_addrs()
        .unwrap_or_default()
        .into_iter()
        .filter(|iface| !VIRTUAL.iter().any(|v| iface.name.starts_with(v)))
        .filter_map(|iface| match iface.ip() {
            std::net::IpAddr::V4(v4) if v4.is_private() => Some(v4),
            _ => None,
        })
        .collect();
    out.sort_by_key(|ip| (ip.octets()[0] != 192, *ip));
    out.dedup();
    out.into_iter().map(|ip| ip.to_string()).collect()
}

fn tailnet_addresses() -> Vec<String> {
    crate::channel::tailnet::tailscale_std()
        .args(["ip", "-4"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .map(|l| l.trim().to_string())
                .filter(|l| !l.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// What `OMATETHER_WEB` asks for: a comma-separated list of `tailnet`,
/// `lan` and `local`; nothing set, nothing listens.
fn web_modes() -> Result<web::Modes> {
    let value = std::env::var("OMATETHER_WEB").unwrap_or_default();
    web::Modes::parse(&value)
}

fn web_port() -> Result<u16> {
    match std::env::var("OMATETHER_WEB_PORT") {
        Ok(port) => port
            .trim()
            .parse()
            .with_context(|| format!("OMATETHER_WEB_PORT is not a port: '{port}'")),
        Err(_) => Ok(web::DEFAULT_PORT),
    }
}

/// The web channel is on when `OMATETHER_WEB` says so — a comma-separated
/// list of `tailnet`, `lan` and `local`; nothing set is off, like MCP,
/// because it listens.
async fn web_config(inbox_dir: PathBuf, state_dir: &Path) -> Result<Option<web::Config>> {
    let modes = web_modes()?;
    if !modes.is_on() {
        return Ok(None);
    }
    let port = web_port()?;
    let magic_dns = magic_dns_name().await;
    let mut names = web::tls::leaf_names(&crate::core::hostname(), magic_dns.as_deref());
    if modes.local {
        // The local page is opened as https://localhost:…; the CA may vouch
        // for that name, so the leaf has to carry it.
        names.push("localhost".to_string());
    }
    let tls = web::tls::Tls::load_or_create(&web::tls::default_dir(), names)?;
    tracing::info!(
        "web on port {port}, modes {}; CA SHA-256 {}",
        modes.label(),
        tls.fingerprint()
    );
    // Notifications are a nicety: a key that cannot be made or read costs
    // them, not the channel.
    let push = match web::push::Push::load(
        &web::tls::default_dir().join("vapid.key"),
        &state_dir.join("web-push.json"),
    ) {
        Ok(push) => Some(Arc::new(push)),
        Err(e) => {
            tracing::warn!("web: notifications off: {e:#}");
            None
        }
    };
    let devices_file = web::devices_path();
    match mcp_keys::load(&devices_file) {
        Ok(keys) if keys.is_empty() => {
            tracing::warn!("web: no devices paired — pair one with `omatether web pair <name>`")
        }
        Ok(keys) => tracing::info!("web: {} paired device(s)", keys.len()),
        Err(e) => tracing::warn!("web: {e:#}"),
    }
    Ok(Some(web::Config {
        port,
        modes,
        inbox_dir,
        devices_file,
        tls: Arc::new(tls),
        history_file: Some(state_dir.join("web-history.json")),
        push,
    }))
}

/// This machine's MagicDNS name, when Tailscale is up and answers quickly.
async fn magic_dns_name() -> Option<String> {
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        crate::channel::tailnet::tailscale()
            .args(["status", "--json", "--self", "--peers=false"])
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    let status: serde_json::Value = serde_json::from_slice(&output.stdout).ok()?;
    status
        .pointer("/Self/DNSName")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

fn mcp_key(action: KeyAction) -> Result<()> {
    let path = mcp_keys::default_path();
    match action {
        KeyAction::Add { name } => {
            let key = mcp_keys::add(&path, &name)?;
            eprintln!("Key '{name}' made. It is shown once; keep it with the agent:\n");
            println!("{key}");
            eprintln!(
                "\nThe agent sends it as `Authorization: Bearer <key>`, e.g.\n  \
                 claude mcp add --transport http omatether http://{}:{}/mcp \\\n    \
                 --header \"Authorization: Bearer <key>\"",
                crate::core::hostname(),
                std::env::var("OMATETHER_MCP_PORT")
                    .unwrap_or_else(|_| mcp::DEFAULT_PORT.to_string())
            );
        }
        KeyAction::Offer {
            name,
            node,
            minutes,
        } => {
            let offer = mcp_keys::offer(&path, &name, &node, minutes)?;
            let local = offer.node.eq_ignore_ascii_case(mcp::LOCAL_NODE);
            let host = if local {
                "127.0.0.1".to_string()
            } else {
                crate::core::hostname()
            };
            println!(
                "Key '{}' is waiting for {} for {} minutes. {}:\n  \
                 curl -sS -X POST http://{}:{}/claim\n\
                 It works once; the key is made then and shown only there.",
                offer.name,
                offer.node,
                minutes.clamp(1, 24 * 60),
                if local {
                    "From the agent, on this machine"
                } else {
                    "On that device"
                },
                host,
                std::env::var("OMATETHER_MCP_PORT")
                    .unwrap_or_else(|_| mcp::DEFAULT_PORT.to_string())
            );
        }
        KeyAction::Withdraw { name } => {
            if mcp_keys::withdraw(&path, &name)? {
                println!("Withdrew the offer for '{name}'.");
            } else {
                bail!("there is no open offer for '{name}'");
            }
        }
        KeyAction::List => {
            let keys = mcp_keys::load(&path)?;
            let offers = mcp_keys::load_offers(&path)?;
            if keys.is_empty() && offers.is_empty() {
                println!("No keys. Make one with `omatether mcp-key add <name>` or `offer`.");
            }
            for key in keys {
                println!("{}\tcreated {}", key.name, key.created);
            }
            for offer in offers {
                println!(
                    "{}\toffered to {}, expires {}",
                    offer.name, offer.node, offer.expires
                );
            }
        }
        KeyAction::Revoke { name } => {
            if mcp_keys::revoke(&path, &name)? {
                println!("Revoked '{name}'.");
            } else {
                bail!("there is no key named '{name}'");
            }
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();

    let log_file = match &args.command {
        Mode::Serve { log_file, .. } => log_file.clone(),
        _ => None,
    };
    init_logging(log_file.as_deref())?;

    // Before the runtime exists, so no other thread can be reading the
    // environment while it is written. Every subcommand gets it: `serve`
    // under launchd / Task Scheduler has no other way to see its credentials,
    // and `photon-setup` no longer needs them exported by hand.
    let env_file = config::env_path();
    match config::load_into_env(&env_file) {
        Ok(taken) if !taken.is_empty() => {
            tracing::debug!("{}: {}", env_file.display(), taken.join(", "))
        }
        Ok(_) => {}
        Err(e) => tracing::warn!("{e:#}"),
    }

    // Same rule as the env file: before the runtime. Only `serve`, which a
    // service manager starts with its own fixed PATH; the repl and setup run
    // from a shell and already have the right one.
    if matches!(args.command, Mode::Serve { .. }) {
        if let Some(shell) = config::adopt_login_path() {
            tracing::info!(
                "agents are found on {shell}'s PATH: {}",
                std::env::var("PATH").unwrap_or_default()
            );
        }
        put_self_on_path();
    }

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("starting the async runtime")?
        .block_on(run(args))
}

fn init_logging(log_file: Option<&Path>) -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "omatether=info".into());
    if let Some(path) = log_file {
        if let Some(parent) = path.parent() {
            platform::create_dir_private(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        let file = platform::open_private_append(path)
            .with_context(|| format!("opening log file {}", path.display()))?;
        platform::detach_console();
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_writer(std::sync::Mutex::new(file))
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .init();
    }
    Ok(())
}

/// Make `omatether` on the agents' `PATH` this very binary, so the skill's
/// `omatether task …` reaches the `serve` that spawned them.
///
/// A source checkout runs from `target/release`, which no shell puts on
/// `PATH`: the first live agent got "command not found". An older packaged
/// copy earlier on `PATH` would be worse — a CLI speaking another version of
/// the socket. So this binary's directory goes first, but only when the
/// `omatether` found there is not already this file: for a packaged install
/// that is `/usr/bin`, and moving it ahead of `~/.local/bin` would reorder
/// every agent the login `PATH` just picked out.
fn put_self_on_path() {
    let Ok(exe) = std::env::current_exe().and_then(|exe| exe.canonicalize()) else {
        return;
    };
    let Some(dir) = exe.parent() else { return };
    let exe_name = format!("omatether{}", std::env::consts::EXE_SUFFIX);
    let path = std::env::var_os("PATH").unwrap_or_default();
    let found = std::env::split_paths(&path)
        .map(|dir| dir.join(&exe_name))
        .find(|candidate| candidate.is_file())
        .and_then(|candidate| candidate.canonicalize().ok());
    if found.as_deref() == Some(exe.as_path()) {
        return;
    }
    let joined = std::env::join_paths(
        std::iter::once(dir.to_path_buf()).chain(std::env::split_paths(&path)),
    );
    if let Ok(joined) = joined {
        // SAFETY: called from `main` before the runtime exists; nothing else
        // is reading the environment.
        unsafe { std::env::set_var("PATH", joined) };
        tracing::info!("agents run omatether from {}", platform::display_path(dir));
    }
}

async fn run(args: Args) -> Result<()> {
    // Agents lead their own process groups, so a stop signal aimed at ours
    // no longer reaches them: end their trees on the way out.
    platform::end_trees_on_signal();
    match args.command {
        Mode::Serve {
            dir,
            state,
            photon_sidecar,
            agent,
            log_file: _,
        } => serve(dir, state, photon_sidecar, agent).await,
        Mode::PhotonSetup { phone } => {
            let project_id = std::env::var("OMATETHER_PHOTON_PROJECT_ID")
                .context("OMATETHER_PHOTON_PROJECT_ID is not set")?;
            let project_secret = std::env::var("OMATETHER_PHOTON_PROJECT_SECRET")
                .context("OMATETHER_PHOTON_PROJECT_SECRET is not set")?;
            crate::channel::photon_setup::run(&project_id, &project_secret, &phone).await
        }
        Mode::WeixinSetup { svg } => setup::weixin_setup(svg).await,

        Mode::Repl {
            dir,
            agent,
            session_id,
            model,
            effort,
            prompt,
        } => repl(dir, agent, session_id, model, effort, prompt).await,
        Mode::Setup => setup::run().await,
        Mode::McpKey { action } => mcp_key(action),
        Mode::Web { action } => web_command(action),
        Mode::Skill {
            action: SkillAction::Install,
        } => skill::install(&dirs_data_home()),
        Mode::Cd { path, thread } => {
            // Absolute here: a relative path means the caller's directory,
            // which the service cannot know. Leave ~/… and ~ for the service
            // to expand against HOME.
            let trimmed = path.trim();
            let path = if trimmed.is_empty() || trimmed == "~" || trimmed.starts_with("~/") {
                trimmed.to_string()
            } else {
                let p = PathBuf::from(trimmed);
                std::path::absolute(&p)
                    .unwrap_or(p)
                    .to_string_lossy()
                    .to_string()
            };
            let op = control::Op::Cd { path };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Task { action, thread } => {
            let op = match action {
                TaskAction::List => control::Op::TaskList,
                TaskAction::New { prompt, title } => control::Op::TaskNew {
                    prompt: prompt.join(" "),
                    title,
                },
                TaskAction::Switch { number } => control::Op::TaskSwitch { number },
                TaskAction::Close { numbers } => control::Op::TaskClose { numbers },
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Resume { session, thread } => {
            let words: Vec<&str> = session
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("list"))
                .collect();
            let listing = session
                .iter()
                .any(|s| s.trim().eq_ignore_ascii_case("list"));
            let (agent, which) = takeover::parse_request(&words.join(" "));
            let op = if listing || which.is_empty() {
                control::Op::ResumeList {
                    agent: agent.unwrap_or_default().to_string(),
                }
            } else {
                control::Op::Resume {
                    session: words.join(" "),
                }
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Agent { name, thread } => {
            let op = match name {
                Some(name) if name != "list" => control::Op::Agent { name },
                _ => control::Op::AgentList,
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Model { name, thread } => {
            let op = match name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                None => control::Op::ModelReport,
                Some(s) if s.eq_ignore_ascii_case("list") => control::Op::ModelReport,
                Some(s) if s.eq_ignore_ascii_case("default") || s.eq_ignore_ascii_case("reset") => {
                    control::Op::Model { name: None }
                }
                Some(s) => control::Op::Model {
                    name: Some(s.to_string()),
                },
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Effort { level, thread } => {
            let op = match level.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                None => control::Op::EffortReport,
                Some(s) if s.eq_ignore_ascii_case("list") => control::Op::EffortReport,
                Some(s)
                    if s.eq_ignore_ascii_case("default")
                        || s.eq_ignore_ascii_case("reset")
                        || s.eq_ignore_ascii_case("auto") =>
                {
                    control::Op::Effort { level: None }
                }
                Some(s) => control::Op::Effort {
                    level: Some(s.to_string()),
                },
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Send { text, file, thread } => {
            // Absolute here: a relative path means the caller's directory,
            // which the service cannot know.
            let file = file
                .map(|file| std::path::absolute(&file).unwrap_or(file))
                .map(|file| file.to_string_lossy().to_string());
            let op = control::Op::Send {
                text: text.join(" "),
                file,
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Handoff {
            agent,
            words,
            thread,
        } => {
            let op = control::Op::Handoff {
                agent,
                words: words.join(" "),
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
        Mode::Schedule { action, thread } => {
            let op = match action {
                ScheduleAction::List => control::Op::ScheduleList,
                ScheduleAction::Add {
                    after,
                    at,
                    cron,
                    max_runs,
                    misfire_secs,
                    prompt,
                } => control::Op::ScheduleAdd {
                    after,
                    at,
                    cron,
                    max_runs,
                    misfire_secs,
                    prompt: prompt.join(" "),
                },
                ScheduleAction::Cancel { targets } => {
                    let all = targets.iter().any(|t| t.eq_ignore_ascii_case("all"));
                    let mut ids = Vec::new();
                    if !all {
                        for t in targets {
                            let id: i64 =
                                t.trim().trim_start_matches('#').parse().with_context(|| {
                                    format!("invalid schedule id '{t}' (use a number or 'all')")
                                })?;
                            ids.push(id);
                        }
                    }
                    control::Op::ScheduleCancel { ids, all }
                }
            };
            tokio::task::spawn_blocking(move || control_call(thread, op)).await?
        }
    }
}

// ---- serve -------------------------------------------------------------

async fn serve(
    dir: PathBuf,
    state: Option<PathBuf>,
    photon_sidecar: Option<PathBuf>,
    agent: Option<String>,
) -> Result<()> {
    let dir = dir.canonicalize().unwrap_or(dir);
    if !dir.is_dir() {
        bail!("--dir is not a directory: {}", platform::display_path(&dir));
    }

    let state_path = state.unwrap_or_else(default_state_path);
    let store = Store::open(&state_path)?;

    let state_dir = state_path
        .parent()
        .unwrap_or(std::path::Path::new("."))
        .to_path_buf();
    // Two directions, two directories: `out` is what we had to write down for
    // the person to read, `in` is what they sent us.
    let spill_dir = state_dir.join("out");
    let inbox_dir = state_dir.join("in");

    // Every channel's inbound stream funnels into one receiver, so the core
    // selects over a single source no matter how many channels are configured.
    let (inbound_tx, inbound_rx) = tokio::sync::mpsc::channel::<Inbound>(64);
    let mut channels: Vec<Arc<dyn Channel>> = Vec::new();

    if let Some(telegram) = start_telegram(inbox_dir.clone()).await? {
        merge(telegram.clone().start_polling(), inbound_tx.clone());
        channels.push(telegram);
    }

    if let Some(photon) =
        start_photon(photon_sidecar, inbox_dir.clone(), state_path.clone()).await?
    {
        merge(photon.clone().start_streaming(), inbound_tx.clone());
        channels.push(photon);
    }

    if let Some(weixin) = start_weixin(&state_dir, inbox_dir.clone()).await? {
        merge(weixin.clone().start_polling(), inbound_tx.clone());
        channels.push(weixin);
    }

    if let Some(config) = mcp_config(inbox_dir.clone())? {
        let (mcp, inbound) = Mcp::new(&config);
        mcp.clone().serve(config.port);
        merge(inbound, inbound_tx.clone());
        channels.push(mcp);
    }

    if let Some(config) = web_config(inbox_dir.clone(), &state_dir).await? {
        let (web, inbound) = Web::new(&config);
        web.clone().serve(config.port);
        merge(inbound, inbound_tx.clone());
        channels.push(web);
    }

    if channels.is_empty() {
        bail!(
            "no channels configured. Set OMATETHER_TELEGRAM_TOKEN (with \
             OMATETHER_TELEGRAM_ALLOWED_USERS), or OMATETHER_PHOTON_PROJECT_ID \
             (with _SECRET and OMATETHER_PHOTON_ALLOWED_USERS), or \
             OMATETHER_WEIXIN_TOKEN (`omatether weixin-setup`), or OMATETHER_MCP=on, \
             or OMATETHER_WEB (tailnet, lan or local)."
        );
    }

    // Logged once so a schedule that fires an hour off can be checked
    // against the zone `serve` actually read.
    tracing::info!(
        "scheduled jobs use time zone {}",
        schedule::Zone::system().name
    );

    let default_agent = agent.unwrap_or_else(agent::default_agent);
    if let Some(reason) = agent::unavailable_reason(&default_agent) {
        bail!("default agent: {reason}");
    }

    tracing::info!("default dir {}", platform::display_path(&dir));
    tracing::info!("default agent {default_agent}");
    tracing::info!("state {}", platform::display_path(&state_path));

    let socket = control::socket_path(&state_dir);
    let mut core = Core::new(store, channels, dir, default_agent, spill_dir, state_dir);
    // Without it the chat still works; only `omatether task …` from an agent
    // does not, and the agent is told nothing about it.
    match control::listen(&socket) {
        Ok(calls) => {
            tracing::info!("control socket {}", platform::display_path(&socket));
            core = core.with_control(socket, calls);
        }
        Err(e) => tracing::warn!("no control socket: {e:#}"),
    }
    core.run(inbound_rx).await
}

/// Telegram is configured when a token is present; absent is not an error.
async fn start_telegram(inbox_dir: PathBuf) -> Result<Option<Arc<Telegram>>> {
    let token = match std::env::var("OMATETHER_TELEGRAM_TOKEN") {
        Ok(token) => token,
        Err(_) => return Ok(None),
    };

    let allowed = allowlist("OMATETHER_TELEGRAM_ALLOWED_USERS").context(
        "OMATETHER_TELEGRAM_ALLOWED_USERS is not set. A bot token in a chat is \
         a shell on this machine — list the Telegram user ids allowed to use it, \
         comma separated.",
    )?;

    let telegram = Arc::new(Telegram::new(&token, allowed.clone(), inbox_dir)?);
    let username = telegram
        .whoami()
        .await
        .context("could not reach Telegram — check the token")?;
    // Register the slash-command menu on every start so it cannot drift from
    // the commands this binary parses.
    telegram
        .set_commands()
        .await
        .context("could not register the slash-command menu with Telegram")?;

    tracing::info!("telegram @{username}, allowed: {}", allowed.join(", "));
    Ok(Some(telegram))
}

/// Photon is configured when a project id is present.
async fn start_photon(
    sidecar: Option<PathBuf>,
    inbox_dir: PathBuf,
    state_path: PathBuf,
) -> Result<Option<Arc<Photon>>> {
    let project_id = match std::env::var("OMATETHER_PHOTON_PROJECT_ID") {
        Ok(id) => id,
        Err(_) => return Ok(None),
    };

    let project_secret = std::env::var("OMATETHER_PHOTON_PROJECT_SECRET")
        .context("OMATETHER_PHOTON_PROJECT_SECRET is not set")?;

    let allowed = allowlist("OMATETHER_PHOTON_ALLOWED_USERS").context(
        "OMATETHER_PHOTON_ALLOWED_USERS is not set — list the phone numbers \
         allowed to message this bridge, comma separated.",
    )?;

    // Zero means "ask the OS". Only pin a port if you have a reason to.
    let port: u16 = std::env::var("OMATETHER_PHOTON_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(0);

    let sidecar_dir = sidecar.unwrap_or_else(default_sidecar_dir);

    let photon = Arc::new(
        Photon::start(photon::Config {
            sidecar_dir,
            project_id,
            project_secret,
            port,
            allowed_users: allowed.clone(),
            inbox_dir,
            state_path: Some(state_path),
        })
        .await?,
    );

    tracing::info!("photon ready, allowed: {}", allowed.join(", "));
    Ok(Some(photon))
}

/// WeChat is configured when a bot token is present: `omatether
/// weixin-setup` writes it, with the bot's id and the one person it answers.
async fn start_weixin(state_dir: &Path, inbox_dir: PathBuf) -> Result<Option<Arc<weixin::Weixin>>> {
    let token = match std::env::var("OMATETHER_WEIXIN_TOKEN") {
        Ok(token) if !token.trim().is_empty() => token,
        _ => return Ok(None),
    };
    let account_id = std::env::var("OMATETHER_WEIXIN_ACCOUNT_ID")
        .context("OMATETHER_WEIXIN_ACCOUNT_ID is not set — run `omatether weixin-setup`")?;
    let allowed = allowlist("OMATETHER_WEIXIN_ALLOWED_USERS").context(
        "OMATETHER_WEIXIN_ALLOWED_USERS is not set — list the WeChat user ids \
         (`…@im.wechat`) allowed to use the bot; `omatether weixin-setup` sets \
         it to whoever scans the code.",
    )?;
    let base_url = std::env::var("OMATETHER_WEIXIN_BASE_URL")
        .ok()
        .filter(|u| !u.trim().is_empty())
        .unwrap_or_else(|| weixin::DEFAULT_BASE_URL.to_string());
    let channel = Arc::new(weixin::Weixin::new(weixin::Config {
        token,
        account_id,
        base_url,
        allowed_users: allowed.clone(),
        state_dir: state_dir.to_path_buf(),
        inbox_dir,
    })?);
    channel.notify_start().await;
    tracing::info!(
        "weixin bot {}, allowed: {}",
        channel.account_id(),
        allowed.join(", ")
    );
    Ok(Some(channel))
}

/// The MCP channel is on when `OMATETHER_MCP` says so. Off by default: it is
/// the one channel that listens, and a machine should not start doing that
/// because a package was upgraded.
fn mcp_config(inbox_dir: PathBuf) -> Result<Option<mcp::Config>> {
    let modes = mcp::Modes::parse(&std::env::var("OMATETHER_MCP").unwrap_or_default())?;
    if !modes.is_on() {
        return Ok(None);
    }
    let port = match std::env::var("OMATETHER_MCP_PORT") {
        Ok(port) => port
            .trim()
            .parse()
            .with_context(|| format!("OMATETHER_MCP_PORT is not a port: '{port}'"))?,
        Err(_) => mcp::DEFAULT_PORT,
    };
    // Unset is the whole tailnet, which is the point: the tailnet is the
    // boundary. A list narrows it to named nodes or logins.
    let allowed = allowlist("OMATETHER_MCP_ALLOWED").ok();
    tracing::info!(
        "mcp ({}) on port {port}, tailnet allowed: {}",
        modes.label(),
        allowed
            .as_ref()
            .map_or("any tailnet node".to_string(), |a| a.join(", "))
    );
    let keys_file = mcp_keys::default_path();
    match mcp_keys::load(&keys_file) {
        Ok(keys) if keys.is_empty() => tracing::warn!(
            "mcp: no API keys in {} — every request will be refused until one is \
             made with `omatether mcp-key add <name>`",
            keys_file.display()
        ),
        Ok(keys) => tracing::info!("mcp: {} API key(s)", keys.len()),
        Err(e) => tracing::warn!("mcp: {e:#}"),
    }
    Ok(Some(mcp::Config {
        port,
        modes,
        allowed,
        inbox_dir,
        keys_file,
    }))
}

fn allowlist(var: &str) -> Result<Vec<String>> {
    let raw = std::env::var(var)?;
    let entries: Vec<String> = raw
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if entries.is_empty() {
        bail!("{var} is empty");
    }
    Ok(entries)
}

/// Pump one channel's inbound stream into the shared receiver.
fn merge(
    mut source: tokio::sync::mpsc::Receiver<Inbound>,
    sink: tokio::sync::mpsc::Sender<Inbound>,
) {
    tokio::spawn(async move {
        while let Some(message) = source.recv().await {
            if sink.send(message).await.is_err() {
                break;
            }
        }
    });
}

fn default_sidecar_dir() -> PathBuf {
    // Resolved at runtime, not baked in: a packaged binary has no source tree
    // beside it. First existing directory wins, in the order a machine is
    // most likely set up — an explicit override, the distro package location,
    // a per-user install, then the vendored copy a `cargo run` develops
    // against. The last of those is not existence-checked: it is the
    // historical default, and Photon::start's own "not found" error names
    // the path it looked at.
    if let Some(dir) = std::env::var_os("OMATETHER_PHOTON_SIDECAR_DIR") {
        return PathBuf::from(dir);
    }
    let exe = std::env::current_exe().and_then(|p| p.canonicalize()).ok();
    let candidates = sidecar_candidates(exe.as_deref(), &dirs_data_home());
    candidates
        .into_iter()
        .find(|candidate| candidate.is_dir())
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("vendor/photon-sidecar"))
}

/// Where an installed sidecar may be, best first. Beside the binary comes
/// first: `<prefix>/share/omatether/photon-sidecar` for a prefix install —
/// Homebrew's Cellar (the binary is resolved through its `bin/` symlink
/// first), `/usr/local`, a tarball unpacked anywhere — and the binary's own
/// directory, which is how the release tarball lays it out. Then the Arch
/// package's fixed path and the per-user one.
fn sidecar_candidates(exe: Option<&Path>, data_home: &Path) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(bin) = exe.and_then(Path::parent) {
        if let Some(prefix) = bin.parent() {
            candidates.push(prefix.join("share/omatether/photon-sidecar"));
        }
        candidates.push(bin.join("photon-sidecar"));
    }
    candidates.push(PathBuf::from("/usr/lib/omatether/photon-sidecar"));
    candidates.push(data_home.join("omatether/photon-sidecar"));
    candidates
}

fn dirs_state_home() -> PathBuf {
    platform::state_home()
}

fn dirs_data_home() -> PathBuf {
    platform::data_home()
}

fn default_state_path() -> PathBuf {
    dirs_state_home().join("omatether/state.db")
}

// ---- repl --------------------------------------------------------------

struct Pending {
    request_id: String,
    tool: String,
}

async fn repl(
    dir: PathBuf,
    agent: Option<String>,
    session_id: Option<String>,
    model: Option<String>,
    effort: Option<String>,
    prompt: Option<String>,
) -> Result<()> {
    let name = agent.unwrap_or_else(agent::default_agent);
    let dir = dir.canonicalize().unwrap_or(dir);

    let (mut session, mut events) = agent::spawn(agent::SpawnConfig {
        agent: name.clone(),
        cwd: dir.clone(),
        session_id,
        model,
        effort,
        brief: None,
        env: Vec::new(),
    })
    .await?;

    println!("agent    {name}");
    if let Some(m) = session.current_model() {
        match session.current_effort() {
            Some(e) => println!("model    {m} ({e})"),
            None => println!("model    {m}"),
        }
    }
    println!("dir      {}", platform::display_path(&dir));
    println!(
        "gating   {}",
        if session.gates_tools() {
            "tools are routed here for a decision"
        } else {
            "this agent approves its own tools"
        }
    );
    println!("commands /allow  /deny <why>  /auto on  /model  /effort  /cancel  /status  /quit");
    println!();

    if let Some(prompt) = prompt.as_deref() {
        session.prompt(&prompt.into()).await?;
        println!("> {prompt}");
    }

    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    let mut pending: Option<Pending> = None;
    let mut streamed = false;
    // The repl asks by default even though a chat thread does not: this is the
    // harness the permission round-trip is verified with, and a harness that
    // approves everything verifies nothing. `/auto on` for the other case.
    let mut auto = false;

    // A prompt given on the command line with stdin closed should still run to
    // completion — `omatether repl <prompt> < /dev/null` is a one-shot, not a
    // request to abandon the turn the moment there is nothing left to read.
    let mut input_open = true;
    let mut turn_running = prompt.is_some();

    loop {
        tokio::select! {
            event = events.recv() => {
                match event {
                    Some(event) => {
                        if matches!(event, AgentEvent::TurnEnd { .. }) {
                            turn_running = false;
                        }
                        if render(&event, &mut streamed, &mut pending, auto) {
                            break;
                        }
                        // Answer it here rather than inside `render`, which is
                        // sync and has no session to answer with.
                        if auto
                            && let Some(p) = pending.take() {
                                session.decide(&p.request_id, Decision::allow()).await?;
                                println!("[auto-allowed {}]", p.tool);
                            }
                        if !input_open && !turn_running {
                            break;
                        }
                    }
                    None => break,
                }
            }

            line = stdin.next_line(), if input_open => {
                match line? {
                    Some(line) => {
                        let text = line.trim();
                        if handle_input(text, &name, &dir, &mut session, &mut pending, &mut auto)
                            .await?
                        {
                            break;
                        }
                        if !text.is_empty() && !text.starts_with('/') {
                            turn_running = true;
                        }
                    }
                    None => {
                        input_open = false;
                        if !turn_running {
                            break;
                        }
                    }
                }
            }
        }
    }

    session.shutdown().await?;
    Ok(())
}

/// Render one event. Returns true when the session is over.
fn render(
    event: &AgentEvent,
    streamed: &mut bool,
    pending: &mut Option<Pending>,
    auto: bool,
) -> bool {
    match event {
        AgentEvent::Ready {
            session_id,
            model,
            tools,
            ..
        } => println!(
            "[ready] {} · {} · {} tools",
            session_id,
            model.as_deref().unwrap_or("?"),
            tools.len()
        ),

        AgentEvent::TextDelta { text } => {
            *streamed = true;
            print!("{text}");
            let _ = std::io::stdout().flush();
        }

        AgentEvent::Text { text } => {
            if !*streamed {
                println!("{text}");
            }
        }

        AgentEvent::Thinking { .. } => println!("\n[thinking]"),

        AgentEvent::ToolCall { name, input, .. } => {
            println!("\n[tool] {name} {}", compact(input));
        }

        AgentEvent::PermissionRequest {
            request_id,
            tool,
            input,
            ..
        } => {
            println!("\n[permission] {tool} {}", compact(input));
            // Offering /allow next to a request the loop is about to approve
            // itself reads as a question that was never asked.
            if !auto {
                println!("             /allow or /deny <why>");
            }
            *pending = Some(Pending {
                request_id: request_id.clone(),
                tool: tool.clone(),
            });
        }

        AgentEvent::TurnEnd { ok, detail } => {
            *streamed = false;
            println!(
                "\n[turn end] {}{}",
                if *ok { "ok" } else { "failed" },
                detail
                    .as_deref()
                    .filter(|d| *d != "success")
                    .map(|d| format!(" ({d})"))
                    .unwrap_or_default()
            );
        }

        AgentEvent::RateLimit {
            five_hour,
            seven_day,
        } => {
            if five_hour.unwrap_or(0.0) > 0.8 || seven_day.unwrap_or(0.0) > 0.8 {
                println!(
                    "\n[rate limit] 5h {:.0}% · 7d {:.0}%",
                    five_hour.unwrap_or(0.0) * 100.0,
                    seven_day.unwrap_or(0.0) * 100.0
                );
            }
        }

        AgentEvent::Error { message } => {
            println!("\n[error] {message}");
            if message == "agent exited" {
                return true;
            }
        }

        AgentEvent::Unknown { raw } => println!("\n[unknown] {}", compact(raw)),
    }
    false
}

/// Handle one line of operator input. Returns true to quit.
async fn handle_input(
    line: &str,
    agent: &str,
    dir: &Path,
    session: &mut Box<dyn Agent>,
    pending: &mut Option<Pending>,
    auto: &mut bool,
) -> Result<bool> {
    if line.is_empty() {
        return Ok(false);
    }

    match command::parse(line) {
        command::Command::Prompt(text) if text == "/quit" => return Ok(true),

        command::Command::Stop => {
            session.cancel().await?;
            println!("[cancelled]");
        }

        command::Command::Status => println!(
            "[status] {}{}",
            if session.is_busy() {
                "turn running"
            } else {
                "idle"
            },
            pending
                .as_ref()
                .map(|p| format!(", awaiting decision on {}", p.tool))
                .unwrap_or_default()
        ),

        command::Command::Allow => match pending.take() {
            Some(p) => {
                session.decide(&p.request_id, Decision::allow()).await?;
                println!("[allowed {}]", p.tool);
            }
            None => println!("[nothing pending]"),
        },

        command::Command::Deny(why) => match pending.take() {
            Some(p) => {
                session.decide(&p.request_id, Decision::deny(why)).await?;
                println!("[denied {}]", p.tool);
            }
            None => println!("[nothing pending]"),
        },

        command::Command::Auto(want) => match want {
            Some(want) => {
                *auto = want;
                println!(
                    "[auto {}]",
                    if want {
                        "on — tool calls approved as they arrive"
                    } else {
                        "off — tool calls wait for /allow"
                    }
                );
                // Whatever is already waiting was asked under the old rule.
                if want
                    && let Some(p) = pending.take() {
                        session.decide(&p.request_id, Decision::allow()).await?;
                        println!("[auto-allowed {}]", p.tool);
                    }
            }
            None => println!("[auto {}]", if *auto { "on" } else { "off" }),
        },

        command::Command::Help => println!("{}", command::HELP),

        // Not a thread concept: the model belongs to the session, which is
        // exactly what the repl is holding — and this is the harness the live
        // switch is verified against.
        command::Command::Model(want) => {
            let asked = match &want {
                command::ModelRequest::Report => {
                    // What the agent volunteered; codex and pi volunteer
                    // nothing, so ask their CLI instead, the same way serve
                    // does. Claude's list comes with the session the repl
                    // always has.
                    let mut current = session.current_model();
                    let offered = session.models();
                    let offered = if offered.is_empty() {
                        match crate::agent::probe_models(agent, dir, None, None).await {
                            Ok(catalog) => {
                                if current.is_none() {
                                    current = catalog.current;
                                }
                                catalog.models
                            }
                            Err(e) => {
                                println!("[model] no list to show — {e:#}");
                                return Ok(false);
                            }
                        }
                    } else {
                        offered
                    };
                    if let Some(model) = current {
                        match session.current_effort() {
                            Some(effort) => println!("[model] running {model} ({effort})"),
                            None => println!("[model] running {model}"),
                        }
                    }
                    println!("[model] offers {}", offered.join(", "));
                    return Ok(false);
                }
                command::ModelRequest::Reset => None,
                command::ModelRequest::Set(name) => Some(name.clone()),
            };

            match session.set_model(asked.as_deref()).await {
                Ok(Some(resolved)) => println!("[model] now {resolved}"),
                Ok(None) => println!(
                    "[model] accepted{}",
                    asked.map(|a| format!(" {a}")).unwrap_or_default()
                ),
                Err(e) => println!("[model] refused: {e}"),
            }
        }

        command::Command::Effort(want) => {
            let asked = match &want {
                command::EffortRequest::Report => {
                    let mut current = session.current_effort();
                    let mut offered = session.efforts();
                    if offered.is_empty() && !crate::agent::supports_session_prewarm(agent)
                        && let Ok(catalog) =
                            crate::agent::probe_models(agent, dir, None, None).await
                        {
                            if current.is_none() {
                                current = catalog.current_effort;
                            }
                            offered = catalog.efforts;
                        }
                    println!(
                        "[effort] running {}",
                        current.as_deref().unwrap_or("default")
                    );
                    if !offered.is_empty() {
                        println!("[effort] offers {}", offered.join(", "));
                    }
                    return Ok(false);
                }
                command::EffortRequest::Reset => None,
                command::EffortRequest::Set(level) => Some(level.clone()),
            };

            match session.set_effort(asked.as_deref()).await {
                Ok(Some(resolved)) => println!("[effort] now {resolved}"),
                Ok(None) => println!(
                    "[effort] {}",
                    asked
                        .map(|a| format!("accepted {a}"))
                        .unwrap_or_else(|| "back to default".to_string())
                ),
                Err(e) => println!("[effort] refused: {e}"),
            }
        }

        // Thread concepts; the repl drives one session in one place.
        // Tasks are several conversations in one chat, which the repl is not.
        command::Command::New
        | command::Command::Cd(_)
        | command::Command::Agent(_)
        | command::Command::Resume(_)
        | command::Command::Handoff { .. }
        | command::Command::Task(_)
        | command::Command::Tasks
        | command::Command::Close(_)
        // The repl has no chat to send a file to.
        | command::Command::Send(_)
        | command::Command::Schedules(_)
        // The repl prints every tool call as it happens; there is nothing
        // left out to look back at.
        | command::Command::Log => {
            println!("[not available in repl — use serve]")
        }

        command::Command::Prompt(text) => {
            if let Err(e) = session.prompt(&text.into()).await {
                println!("[rejected] {e}");
            }
        }
    }

    Ok(false)
}

/// One-line JSON, clipped, for terminal rendering.
fn compact(value: &serde_json::Value) -> String {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "<unprintable>".into());
    if text.chars().count() > 160 {
        format!("{}…", text.chars().take(160).collect::<String>())
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sidecar_is_looked_for_beside_the_binary_first() {
        let data = Path::new("/home/u/.local/share");
        // Homebrew: the bin/ symlink resolved into the Cellar.
        let brew = sidecar_candidates(
            Some(Path::new(
                "/opt/homebrew/Cellar/omatether/0.2.0/bin/omatether",
            )),
            data,
        );
        assert_eq!(
            brew[0],
            PathBuf::from("/opt/homebrew/Cellar/omatether/0.2.0/share/omatether/photon-sidecar")
        );
        // The release tarball, unpacked: the sidecar sits next to the binary.
        let tarball = sidecar_candidates(Some(Path::new("/opt/omatether-0.2.0/omatether")), data);
        assert!(tarball.contains(&PathBuf::from("/opt/omatether-0.2.0/photon-sidecar")));
        // And the old places are all still there, in their old order.
        let none = sidecar_candidates(None, data);
        assert_eq!(
            none,
            vec![
                PathBuf::from("/usr/lib/omatether/photon-sidecar"),
                data.join("omatether/photon-sidecar"),
            ]
        );
    }
}
