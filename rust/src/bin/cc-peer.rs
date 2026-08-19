//! cc-peer stateless CLI. Talks to the daemon's control socket; auto-starts the
//! daemon if it isn't running. An internal `daemon` subcommand runs the serve loop.
//!
//!   cc-peer up | down | status
//!   cc-peer add <name> [--auth]
//!   cc-peer rm  <name>
//!   cc-peer list
//!   cc-peer send --as <agent> <to> <text> [--auth] [--wrap] [--priority P]
//!   cc-peer tail <name> [-n N]

use cc_peer::daemon;
use cc_peer::protocol as pr;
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

fn getflag(args: &mut Vec<String>, flag: &str) -> bool {
    if let Some(i) = args.iter().position(|a| a == flag) {
        args.remove(i);
        true
    } else {
        false
    }
}

fn getopt(args: &mut Vec<String>, flag: &str) -> Option<String> {
    if let Some(i) = args.iter().position(|a| a == flag) {
        if i + 1 < args.len() {
            let v = args.remove(i + 1);
            args.remove(i);
            return Some(v);
        }
        args.remove(i);
    }
    None
}

fn print_list(r: &Value) {
    println!("== cc-peer agents ==");
    let agents = r.get("agents").and_then(|v| v.as_object());
    match agents {
        Some(m) if !m.is_empty() => {
            for (name, a) in m {
                let pid = a.get("pid").and_then(|v| v.as_i64()).unwrap_or(0);
                let auth = if a.get("require_auth").and_then(|v| v.as_bool()).unwrap_or(false) { "auth" } else { "open" };
                let alive = if a.get("alive").and_then(|v| v.as_bool()).unwrap_or(false) { "alive" } else { "DEAD" };
                let sock = a.get("sock").and_then(|v| v.as_str()).unwrap_or("");
                println!("  {name:<18} pid={pid:<7} {auth:<5} {alive:<5} {sock}");
            }
        }
        _ => println!("  (none)"),
    }
    println!("== other peers on the bus ==");
    if let Some(peers) = r.get("peers").and_then(|v| v.as_array()) {
        for p in peers {
            let name = p.get("name").and_then(|v| v.as_str()).unwrap_or("?");
            let pid = p.get("pid").and_then(|v| v.as_i64()).unwrap_or(0);
            let kind = p.get("kind").and_then(|v| v.as_str()).unwrap_or("?");
            let status = p.get("status").and_then(|v| v.as_str()).unwrap_or("?");
            let cwd = p.get("cwd").and_then(|v| v.as_str()).unwrap_or("");
            println!("  {name:<28} pid={pid:<7} {kind:<11} {status:<6} {cwd}");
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
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = if args.is_empty() { "help".to_string() } else { args.remove(0) };

    match cmd.as_str() {
        "daemon" => {
            if let Err(e) = daemon::run().await {
                eprintln!("cc-peer daemon: {e}");
                std::process::exit(1);
            }
        }
        "up" => {
            ensure_daemon().await;
            println!("{}", request(json!({"cmd": "status"})).await.unwrap_or(json!({})));
        }
        "down" => {
            if daemon::is_running().await {
                println!("{}", request(json!({"cmd": "shutdown"})).await.unwrap_or(json!({})));
            } else {
                println!("daemon not running");
            }
        }
        "status" => {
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
        "add" => {
            let auth = getflag(&mut args, "--auth");
            let name = args.first().cloned().unwrap_or_default();
            ensure_daemon().await;
            println!("{:#}", request(json!({"cmd": "add", "name": name, "require_auth": auth})).await.unwrap_or(json!({})));
        }
        "rm" => {
            let name = args.first().cloned().unwrap_or_default();
            ensure_daemon().await;
            println!("{:#}", request(json!({"cmd": "rm", "name": name})).await.unwrap_or(json!({})));
        }
        "list" => {
            // read-only: pure file reads, no daemon needed
            print_list(&daemon::list_snapshot());
        }
        "send" => {
            let as_agent = getopt(&mut args, "--as").unwrap_or_default();
            let auth = getflag(&mut args, "--auth");
            let wrap = getflag(&mut args, "--wrap");
            let wait_resp = getflag(&mut args, "--wait-for-response");
            let pretty = getflag(&mut args, "--pretty");
            let raw = getflag(&mut args, "--raw");
            let timeout: f64 = getopt(&mut args, "--timeout").and_then(|s| s.parse().ok()).unwrap_or(30.0);
            let priority = getopt(&mut args, "--priority").unwrap_or_else(|| "next".into());
            let to = args.first().cloned().unwrap_or_default();
            let text = args.get(1).cloned().unwrap_or_default();

            // snapshot our own inbox position BEFORE sending, so a fast reply isn't missed
            let inbox = daemon::agents_dir().join(&as_agent).join("inbox.jsonl");
            let baseline = if wait_resp {
                read_events(&inbox).iter().filter(|e| matches_kind(e, "message")).count()
            } else {
                0
            };

            ensure_daemon().await;
            let r = request(json!({"cmd": "send", "as": as_agent, "to": to, "text": text,
                                   "priority": priority, "auth": auth, "wrap": wrap})).await.unwrap_or(json!({}));
            if !wait_resp {
                println!("{r:#}");
                return;
            }
            if r.get("ok").and_then(|v| v.as_bool()) != Some(true) {
                println!("{r:#}"); // send failed — surface the error, don't wait
                std::process::exit(1);
            }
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
                if std::time::Instant::now() >= deadline {
                    std::process::exit(1); // no response within timeout
                }
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            }
        }
        "receipt" => {
            // consumer-driven: emit a status receipt for a received message
            let as_agent = getopt(&mut args, "--as").unwrap_or_default();
            let status = getopt(&mut args, "--status").unwrap_or_else(|| "delivered".into());
            let reason = getopt(&mut args, "--reason").unwrap_or_default();
            let to = args.first().cloned().unwrap_or_default();
            let orig = args.get(1).cloned().unwrap_or_default();
            ensure_daemon().await;
            let r = request(json!({"cmd": "receipt", "as": as_agent, "to": to,
                                   "orig_msg_id": orig, "status": status, "reason": reason})).await.unwrap_or(json!({}));
            println!("{r:#}");
        }
        "tail" => {
            let n: u64 = getopt(&mut args, "-n").and_then(|s| s.parse().ok()).unwrap_or(20);
            let name = args.first().cloned().unwrap_or_default();
            ensure_daemon().await;
            print_tail(&request(json!({"cmd": "tail", "name": name, "n": n})).await.unwrap_or(json!({})));
        }
        "recv" => {
            // agent-facing receive: reads the inbox file directly (no daemon needed),
            // JSONL by default. `--wait` blocks for the next message; `--after <id>` is
            // the cursor for incremental polling; `--all` dumps full history.
            let after = getopt(&mut args, "--after");
            let all = getflag(&mut args, "--all");
            let wait = getflag(&mut args, "--wait");
            let pretty = getflag(&mut args, "--pretty");
            let kind = getopt(&mut args, "--kind").unwrap_or_else(|| "message".into());
            let n: usize = getopt(&mut args, "-n").and_then(|s| s.parse().ok()).unwrap_or(20);
            let timeout: f64 = getopt(&mut args, "--timeout").and_then(|s| s.parse().ok()).unwrap_or(30.0);
            let name = args.first().cloned().unwrap_or_default();
            if name.is_empty() {
                eprintln!("recv: missing <agent>");
                std::process::exit(2);
            }
            let raw = getflag(&mut args, "--raw");
            let path = daemon::agents_dir().join(&name).join("inbox.jsonl");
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
        _ => {
            eprintln!("usage: cc-peer <up|down|status|add|rm|list|send|receipt|recv|tail>");
            std::process::exit(2);
        }
    }
}
