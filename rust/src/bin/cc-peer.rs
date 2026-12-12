//! cc-peer stateless CLI. Talks to the daemon's control socket; auto-starts the
//! daemon if it isn't running. An internal `daemon` subcommand runs the serve loop.
//!
//!   cc-peer up | down | status
//!   cc-peer add <name> [--auth]
//!   cc-peer rm  <name>
//!   cc-peer list [--json] [--all]
//!   cc-peer send --as <agent> <to> <text> [--mode bypass|prompting] [--priority P]
//!   cc-peer tail <name> [-n N]

use cc_peer::daemon;
use cc_peer::protocol as pr;
use clap::{Parser, Subcommand};
use serde_json::{json, Value};
use std::os::unix::process::CommandExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

async fn request(req: Value) -> std::io::Result<Value> {
    let mut stream = UnixStream::connect(daemon::control_sock()).await?;
    stream.write_all(format!("{req}\n").as_bytes()).await?;
    stream.flush().await?;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 65536];
    loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.contains(&b'\n') {
            break;
        }
    }
    let line = buf.split(|&b| b == b'\n').next().unwrap_or(&[]);
    Ok(serde_json::from_slice(line).unwrap_or(json!({})))
}

async fn ensure_daemon() {
    if daemon::is_running().await {
        return;
    }
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("daemon");
    cmd.stdin(std::process::Stdio::null());
    // capture the detached daemon's output in a logfile (not /dev/null) so it's debuggable
    let home = daemon::cc_peer_home();
    let _ = std::fs::create_dir_all(&home);
    match std::fs::OpenOptions::new().create(true).append(true).open(home.join("daemon.log")) {
        Ok(f) => match f.try_clone() {
            Ok(f2) => {
                cmd.stdout(std::process::Stdio::from(f)).stderr(std::process::Stdio::from(f2));
            }
            Err(_) => {
                cmd.stdout(std::process::Stdio::from(f)).stderr(std::process::Stdio::null());
            }
        },
        Err(_) => {
            cmd.stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null());
        }
    }
    // detach into its own session so it outlives this CLI process
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let _ = cmd.spawn();
    for _ in 0..60 {
        if daemon::is_running().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    eprintln!("cc-peer: daemon failed to start");
    std::process::exit(1);
}

/// Print a failed daemon response to stderr and exit 1.
fn fail(r: &Value) -> ! {
    let msg = r.get("error").and_then(|v| v.as_str()).map(String::from).unwrap_or_else(|| r.to_string());
    eprintln!("cc-peer: {msg}");
    std::process::exit(1);
}

/// Print a daemon response; exit 1 if it reports failure.
fn report(r: Value) {
    if r.get("ok").and_then(|v| v.as_bool()) == Some(false) {
        fail(&r);
    }
    println!("{r:#}");
}

#[derive(Parser)]
#[command(name = "cc-peer", version, about = "Daemon + stateless CLI for Claude Code's cross-session messaging bus")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Start the daemon (it also auto-starts on demand)
    Up,
    /// Stop the daemon and all its agents
    Down,
    /// Show daemon + agent status (does not start a daemon)
    Status,
    /// Spawn an agent inbox
    Add {
        name: String,
        /// require a peerToken to send to this inbox
        #[arg(long)]
        auth: bool,
    },
    /// Stop an agent's worker but keep its inbox history (resume with `add`)
    Stop { name: String },
    /// Stop an agent and delete its inbox history (purge)
    Rm { name: String },
    /// List our agents and the live sessions on the bus (no daemon needed)
    List {
        /// machine-readable JSON
        #[arg(long)]
        json: bool,
        /// also show registry entries whose process has exited
        #[arg(long)]
        all: bool,
    },
    /// Send a message as an agent to a session (name / pid / session id / socket path / uds: addr)
    Send {
        #[arg(long = "as")]
        as_agent: String,
        to: String,
        text: String,
        /// The permission mode YOU (the sending agent) run under: `bypass` if you run
        /// without permission prompts, `prompting` otherwise. A receiving session
        /// holds the message for its user's approval when this doesn't match its own
        /// mode, or when it is omitted and the receiver runs in bypass mode.
        #[arg(long, env = "CC_PEER_MODE", value_parser = ["bypass", "prompting"])]
        mode: Option<String>,
        /// don't authenticate with the target's published peerToken
        #[arg(long = "no-auth")]
        no_auth: bool,
        /// (no-op: authentication is now automatic)
        #[arg(long, hide = true)]
        auth: bool,
        /// (no-op: messages are always wrapped now)
        #[arg(long, hide = true)]
        wrap: bool,
        #[arg(long, default_value = "next", value_parser = ["now", "next", "later"])]
        priority: String,
        /// block for the next message from that peer and print it
        #[arg(long = "wait-for-response")]
        wait_for_response: bool,
        #[arg(long, default_value_t = 30.0)]
        timeout: f64,
        #[arg(long)]
        pretty: bool,
        #[arg(long)]
        raw: bool,
    },
    /// Emit a status receipt from an agent (consumer-driven hold/ack policy)
    Receipt {
        #[arg(long = "as")]
        as_agent: String,
        to: String,
        msg_id: String,
        #[arg(long, default_value = "delivered")]
        status: String,
        #[arg(long, default_value = "")]
        reason: String,
    },
    /// Receive from an agent's inbox as JSONL (reads the file directly; no daemon)
    Recv {
        name: String,
        /// cursor: everything after this msg_id
        #[arg(long)]
        after: Option<String>,
        /// full history
        #[arg(long)]
        all: bool,
        /// block until a new message arrives, print it, and exit
        #[arg(long)]
        wait: bool,
        /// stream messages continuously as they arrive (tail -f); runs until interrupted
        #[arg(long, short = 'f')]
        follow: bool,
        #[arg(long, default_value_t = 30.0)]
        timeout: f64,
        #[arg(long, default_value = "message")]
        kind: String,
        #[arg(short = 'n', default_value_t = 20)]
        n: usize,
        #[arg(long)]
        pretty: bool,
        /// keep the raw <cross-session-message> envelope
        #[arg(long)]
        raw: bool,
    },
    /// Human-readable view of an agent's recent inbox
    Tail {
        name: String,
        #[arg(short = 'n', default_value_t = 20)]
        n: u64,
    },
    /// (internal) run the daemon serve loop
    #[command(hide = true)]
    Daemon,
}

fn print_list(r: &Value, all: bool) {
    println!("== cc-peer agents ==");
    let agents = r.get("agents").and_then(|v| v.as_object());
    match agents {
        Some(m) if !m.is_empty() => {
            for (name, a) in m {
                let pid = a.get("pid").and_then(|v| v.as_i64()).unwrap_or(0);
                let auth = if a.get("require_auth").and_then(|v| v.as_bool()).unwrap_or(false) { "auth" } else { "open" };
                let alive = if a.get("alive").and_then(|v| v.as_bool()).unwrap_or(false) { "alive" } else { "stopped" };
                let sock = a.get("sock").and_then(|v| v.as_str()).unwrap_or("");
                println!("  {name:<18} pid={pid:<7} {auth:<5} {alive:<7} {sock}");
            }
        }
        _ => println!("  (none)"),
    }
    println!("== live sessions on the bus ==");
    if let Some(peers) = r.get("peers").and_then(|v| v.as_array()) {
        for p in peers {
            let alive = p.get("alive").and_then(|v| v.as_bool()).unwrap_or(false);
            if !alive && !all {
                continue;
            }
            let name = p.get("name").and_then(|v| v.as_str()).unwrap_or("?");
            let pid = p.get("pid").and_then(|v| v.as_i64()).unwrap_or(0);
            let kind = p.get("kind").and_then(|v| v.as_str()).unwrap_or("?");
            let status = p.get("status").and_then(|v| v.as_str()).unwrap_or("?");
            let cwd = p.get("cwd").and_then(|v| v.as_str()).unwrap_or("");
            let dead = if alive { "" } else { " [exited]" };
            println!("  {name:<28} pid={pid:<7} {kind:<11} {status:<6} {cwd}{dead}");
        }
    }
}

// ---- agent-facing receive (reads the inbox file directly; no daemon needed) ----

fn read_events(path: &std::path::Path) -> Vec<Value> {
    let mut out = Vec::new();
    if let Ok(txt) = std::fs::read_to_string(path) {
        for line in txt.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                out.push(v);
            }
        }
    }
    out
}

fn matches_kind(e: &Value, kind: &str) -> bool {
    kind == "all" || e.get("kind").and_then(|v| v.as_str()) == Some(kind)
}

/// Pull a `key="value"` attribute out of a `<cross-session-message …>` tag.
fn tag_attr(attrs: &str, key: &str) -> Option<String> {
    let pat = format!("{key}=\"");
    let i = attrs.find(&pat)? + pat.len();
    let rest = &attrs[i..];
    let j = rest.find('"')?;
    Some(rest[..j].to_string())
}

/// If `content` is a `<cross-session-message …>` wrapper (what a real Claude
/// session sends), replace it with the inner text and lift `from-name`/`from-mode`
/// into structured fields. The stored log is untouched — this is display-only.
fn unwrap_event(e: &mut Value) {
    const OPEN: &str = "<cross-session-message";
    const CLOSE: &str = "</cross-session-message>";
    // parse into owned values first so the immutable borrow of `e` ends before we mutate
    let parsed = {
        let Some(c) = e.get("content").and_then(|v| v.as_str()) else { return };
        let c = c.trim();
        if !(c.starts_with(OPEN) && c.ends_with(CLOSE)) {
            return;
        }
        let Some(gt) = c.find('>') else { return };
        let attrs = &c[OPEN.len()..gt];
        let inner = c[gt + 1..c.len() - CLOSE.len()].trim_matches('\n').to_string();
        (inner, tag_attr(attrs, "from-name"), tag_attr(attrs, "from-mode"))
    };
    let (inner, from_name, from_mode) = parsed;
    if let Some(obj) = e.as_object_mut() {
        if let Some(n) = from_name {
            obj.insert("from_name".into(), json!(n));
        }
        if let Some(m) = from_mode {
            obj.insert("from_mode".into(), json!(m));
        }
        obj.insert("content".into(), json!(inner));
        obj.insert("wrapped".into(), json!(true));
    }
}

fn prepare(mut evs: Vec<Value>, raw: bool) -> Vec<Value> {
    if !raw {
        for e in &mut evs {
            unwrap_event(e);
        }
    }
    evs
}

/// Select the events an agent asked for:
/// - `--after <msg_id>`: everything after the last event with that id (incremental polling)
/// - `--wait` (no `--after`): only events appended after `base_len` (i.e. since we started waiting)
/// - `--all`: the full history
/// - otherwise: the last `n`
fn select_events(events: &[Value], kind: &str, after: &Option<String>, wait: bool,
                 all: bool, n: usize, base_len: usize) -> Vec<Value> {
    let filt: Vec<&Value> = events.iter().filter(|e| matches_kind(e, kind)).collect();
    let slice: Vec<&Value> = if let Some(cur) = after {
        // everything after the last event with this id; if the cursor isn't found,
        // return nothing (never dump history) so a stale cursor waits cleanly.
        let mut start = None;
        for (i, e) in filt.iter().enumerate() {
            if e.get("msg_id").and_then(|v| v.as_str()) == Some(cur.as_str()) {
                start = Some(i + 1);
            }
        }
        match start {
            Some(s) => filt[s.min(filt.len())..].to_vec(),
            None => Vec::new(),
        }
    } else if wait {
        filt[base_len.min(filt.len())..].to_vec()
    } else if all {
        filt.clone()
    } else {
        filt[filt.len().saturating_sub(n)..].to_vec()
    };
    slice.into_iter().cloned().collect()
}

fn emit_events(evs: &[Value], pretty: bool) {
    for e in evs {
        if pretty {
            // prefer the human name lifted from the wrapper, fall back to the addr
            let who = e.get("from_name").and_then(|v| v.as_str())
                .or_else(|| e.get("from").and_then(|v| v.as_str()))
                .unwrap_or("?");
            println!(
                "[{}] {} msg_id={}\n    {}",
                e.get("origin").and_then(|v| v.as_str()).unwrap_or("?"),
                who,
                e.get("msg_id").and_then(|v| v.as_str()).unwrap_or("?"),
                e.get("content").map(|c| c.to_string()).unwrap_or_default(),
            );
        } else {
            println!("{e}"); // compact JSON — one object per line
        }
    }
}

fn print_tail(r: &Value) {
    if let Some(events) = r.get("events").and_then(|v| v.as_array()) {
        for e in events {
            match e.get("kind").and_then(|v| v.as_str()) {
                Some("message") => {
                    let mut ev = e.clone();
                    unwrap_event(&mut ev); // clean text + from_name for the human view
                    let who = ev.get("from_name").and_then(|v| v.as_str())
                        .or_else(|| ev.get("from").and_then(|v| v.as_str()))
                        .unwrap_or("?");
                    println!(
                        "[{}] {} msg_id={}",
                        ev.get("origin").and_then(|v| v.as_str()).unwrap_or("?"),
                        who,
                        ev.get("msg_id").and_then(|v| v.as_str()).unwrap_or("?"),
                    );
                    println!("    {}", ev.get("content").map(|c| c.to_string()).unwrap_or_default());
                }
                Some("control") => println!(
                    "[control] {} status={} orig_msg_id={}",
                    e.get("action").and_then(|v| v.as_str()).unwrap_or("?"),
                    e.get("status").and_then(|v| v.as_str()).unwrap_or("?"),
                    e.get("orig_msg_id").and_then(|v| v.as_str()).unwrap_or("?"),
                ),
                other => println!("[{}] {e}", other.unwrap_or("?")),
            }
        }
    }
}

#[tokio::main]
async fn main() {
    match Cli::parse().cmd {
        Cmd::Daemon => {
            if let Err(e) = daemon::run().await {
                eprintln!("cc-peer daemon: {e}");
                std::process::exit(1);
            }
        }
        Cmd::Up => {
            ensure_daemon().await;
            println!("{}", request(json!({"cmd": "status"})).await.unwrap_or(json!({})));
        }
        Cmd::Down => {
            if daemon::is_running().await {
                println!("{}", request(json!({"cmd": "shutdown"})).await.unwrap_or(json!({})));
            } else {
                println!("daemon not running");
            }
        }
        Cmd::Status => {
            // read-only: report whether the daemon is up without spawning one
            let running = daemon::is_running().await;
            let mut out = json!({
                "running": running,
                "agents": daemon::agent_count(),
                "home": daemon::cc_peer_home().to_string_lossy(),
            });
            if running {
                if let Ok(txt) = std::fs::read_to_string(daemon::cc_peer_home().join("daemon.lock")) {
                    if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                        out["daemon_pid"] = v.get("pid").cloned().unwrap_or(Value::Null);
                    }
                }
            }
            println!("{out:#}");
        }
        Cmd::Add { name, auth } => {
            ensure_daemon().await;
            report(request(json!({"cmd": "add", "name": name, "require_auth": auth})).await.unwrap_or(json!({})));
        }
        Cmd::Stop { name } => {
            ensure_daemon().await;
            report(request(json!({"cmd": "stop", "name": name})).await.unwrap_or(json!({})));
        }
        Cmd::Rm { name } => {
            ensure_daemon().await;
            report(request(json!({"cmd": "rm", "name": name})).await.unwrap_or(json!({})));
        }
        Cmd::List { json, all } => {
            let mut r = daemon::list_snapshot(); // pure file reads, no daemon needed
            if json {
                if !all {
                    if let Some(peers) = r.get_mut("peers").and_then(|v| v.as_array_mut()) {
                        peers.retain(|p| p.get("alive").and_then(|v| v.as_bool()) == Some(true));
                    }
                }
                println!("{r:#}");
            } else {
                print_list(&r, all);
            }
        }
        Cmd::Send {
            as_agent, to, text, mode, no_auth, auth: _, wrap: _, priority, wait_for_response, timeout, pretty, raw,
        } => {
            // snapshot our own inbox position BEFORE sending, so a fast reply isn't missed
            let inbox = daemon::agents_dir().join(&as_agent).join("inbox.jsonl");
            let baseline = if wait_for_response {
                read_events(&inbox).iter().filter(|e| matches_kind(e, "message")).count()
            } else {
                0
            };
            ensure_daemon().await;
            let r = request(json!({"cmd": "send", "as": as_agent, "to": to, "text": text,
                                   "priority": priority, "mode": mode, "no_auth": no_auth})).await.unwrap_or(json!({}));
            if r.get("ok").and_then(|v| v.as_bool()) != Some(true) {
                fail(&r); // send failed — surface the error, don't wait
            }
            if !wait_for_response {
                println!("{r:#}");
                return;
            }
            let my_msg = r.get("msg_id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let ctl_baseline = read_events(&inbox).iter().filter(|e| matches_kind(e, "control")).count();
            // block for the next message FROM the peer we messaged (receipts are kind=control,
            // so they're skipped). A reply isn't guaranteed — hence the timeout.
            let expect_from = pr::uds_addr(r.get("to").and_then(|v| v.as_str()).unwrap_or(""));
            let deadline = std::time::Instant::now()
                + std::time::Duration::from_secs_f64(if timeout <= 0.0 { 1e9 } else { timeout });
            loop {
                let reply = read_events(&inbox)
                    .into_iter()
                    .filter(|e| matches_kind(e, "message"))
                    .skip(baseline)
                    .find(|e| e.get("from").and_then(|v| v.as_str()) == Some(expect_from.as_str()));
                if let Some(ev) = reply {
                    emit_events(&prepare(vec![ev], raw), pretty);
                    return;
                }
                // a receipt saying the message will never reach the other Claude ends the wait
                let refused = read_events(&inbox)
                    .into_iter()
                    .filter(|e| matches_kind(e, "control"))
                    .skip(ctl_baseline)
                    .find(|e| {
                        e.get("orig_msg_id").and_then(|v| v.as_str()) == Some(my_msg.as_str())
                            && matches!(e.get("status").and_then(|v| v.as_str()),
                                        Some("denied" | "expired" | "refused" | "dropped"))
                    });
                if let Some(ev) = refused {
                    eprintln!("cc-peer: message not delivered: {ev}");
                    std::process::exit(2);
                }
                if std::time::Instant::now() >= deadline {
                    std::process::exit(1); // no response within timeout
                }
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            }
        }
        Cmd::Receipt { as_agent, to, msg_id, status, reason } => {
            ensure_daemon().await;
            let r = request(json!({"cmd": "receipt", "as": as_agent, "to": to,
                                   "orig_msg_id": msg_id, "status": status, "reason": reason})).await.unwrap_or(json!({}));
            report(r);
        }
        Cmd::Tail { name, n } => {
            ensure_daemon().await;
            print_tail(&request(json!({"cmd": "tail", "name": name, "n": n})).await.unwrap_or(json!({})));
        }
        Cmd::Recv { name, after, all, wait, follow, timeout, kind, n, pretty, raw } => {
            let path = daemon::agents_dir().join(&name).join("inbox.jsonl");
            if follow {
                // stream continuously (tail -f). Start from history (--all), a cursor
                // (--after), or "now" (default); then emit each new message as it lands.
                let filt_now = |evs: &[Value]| evs.iter().filter(|e| matches_kind(e, &kind)).count();
                let mut emitted = if all {
                    0
                } else if let Some(cur) = &after {
                    let evs = read_events(&path);
                    let filt: Vec<&Value> = evs.iter().filter(|e| matches_kind(e, &kind)).collect();
                    let mut idx = None;
                    for (i, e) in filt.iter().enumerate() {
                        if e.get("msg_id").and_then(|v| v.as_str()) == Some(cur.as_str()) {
                            idx = Some(i + 1);
                        }
                    }
                    idx.unwrap_or(filt.len()) // unknown cursor -> stream from now
                } else {
                    filt_now(&read_events(&path)) // default: only new
                };
                loop {
                    let filt: Vec<Value> =
                        read_events(&path).into_iter().filter(|e| matches_kind(e, &kind)).collect();
                    if filt.len() > emitted {
                        emit_events(&prepare(filt[emitted..].to_vec(), raw), pretty);
                        emitted = filt.len();
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                }
            }
            // for `--wait` with no cursor: only report messages that arrive from now on
            let base_len = if wait && after.is_none() {
                read_events(&path).iter().filter(|e| matches_kind(e, &kind)).count()
            } else {
                0
            };
            if !wait {
                let evs = select_events(&read_events(&path), &kind, &after, false, all, n, 0);
                emit_events(&prepare(evs, raw), pretty);
                return;
            }
            let deadline = std::time::Instant::now()
                + std::time::Duration::from_secs_f64(if timeout <= 0.0 { 1e9 } else { timeout });
            loop {
                let evs = select_events(&read_events(&path), &kind, &after, true, all, n, base_len);
                if !evs.is_empty() {
                    emit_events(&prepare(evs, raw), pretty);
                    return;
                }
                if std::time::Instant::now() >= deadline {
                    std::process::exit(1); // timed out with nothing new
                }
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            }
        }
    }
}
