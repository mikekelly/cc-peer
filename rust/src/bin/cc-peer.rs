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
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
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

fn print_tail(r: &Value) {
    if let Some(events) = r.get("events").and_then(|v| v.as_array()) {
        for e in events {
            match e.get("kind").and_then(|v| v.as_str()) {
                Some("message") => {
                    println!(
                        "[{}] {} msg_id={}",
                        e.get("origin").and_then(|v| v.as_str()).unwrap_or("?"),
                        e.get("from").and_then(|v| v.as_str()).unwrap_or("?"),
                        e.get("msg_id").and_then(|v| v.as_str()).unwrap_or("?"),
                    );
                    println!("    {}", e.get("content").map(|c| c.to_string()).unwrap_or_default());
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
            ensure_daemon().await;
            println!("{:#}", request(json!({"cmd": "status"})).await.unwrap_or(json!({})));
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
            ensure_daemon().await;
            print_list(&request(json!({"cmd": "list"})).await.unwrap_or(json!({})));
        }
        "send" => {
            let as_agent = getopt(&mut args, "--as").unwrap_or_default();
            let auth = getflag(&mut args, "--auth");
            let wrap = getflag(&mut args, "--wrap");
            let priority = getopt(&mut args, "--priority").unwrap_or_else(|| "next".into());
            let to = args.first().cloned().unwrap_or_default();
            let text = args.get(1).cloned().unwrap_or_default();
            ensure_daemon().await;
            let r = request(json!({"cmd": "send", "as": as_agent, "to": to, "text": text,
                                   "priority": priority, "auth": auth, "wrap": wrap})).await.unwrap_or(json!({}));
            println!("{r:#}");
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
        _ => {
            eprintln!("usage: cc-peer <up|down|status|add|rm|list|send|receipt|tail>");
            std::process::exit(2);
        }
    }
}
