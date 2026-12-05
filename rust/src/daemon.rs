//! cc-peer daemon: supervises agent workers and exposes a control socket.
//!
//! Control plane only — messages flow directly over the cc-socks bus via the
//! workers. The daemon spawns/kills one worker process per agent, has an agent's
//! worker send on its behalf (so receipts route back to it), and on startup sweeps
//! its own orphaned registry entries (dead PID + `version=="cc-peer"`).

use crate::protocol as p;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};

pub fn cc_peer_home() -> PathBuf {
    std::env::var_os("CC_PEER_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| p::home().join(".cc-peer"))
}
pub fn control_sock() -> PathBuf {
    cc_peer_home().join("control.sock")
}
pub fn agents_dir() -> PathBuf {
    cc_peer_home().join("agents")
}
fn agent_state_dir(name: &str) -> PathBuf {
    agents_dir().join(name)
}
fn worker_bin() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|e| e.parent().map(|d| d.join("cc-peer-worker")))
        .unwrap_or_else(|| PathBuf::from("cc-peer-worker"))
}

pub async fn is_running() -> bool {
    UnixStream::connect(control_sock()).await.is_ok()
}

fn read_meta(name: &str) -> Option<Value> {
    let txt = std::fs::read_to_string(agent_state_dir(name).join("meta.json")).ok()?;
    serde_json::from_str(&txt).ok()
}

fn meta_pid(m: &Value) -> i32 {
    m.get("pid").and_then(|v| v.as_i64()).unwrap_or(-1) as i32
}

/// Remove our own orphaned registry entries: `<pid>.json` with `version=="cc-peer"`
/// whose PID is dead, plus any matching `<pid>.*.key`. Never touches real sessions.
fn sweep_orphans() -> usize {
    let dir = p::sessions_dir();
    let Ok(rd) = std::fs::read_dir(&dir) else { return 0 };
    let mut removed = 0;
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(txt) = std::fs::read_to_string(&path) else { continue };
        let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue };
        let ours = v.get("version").and_then(|x| x.as_str()) == Some("cc-peer");
        let pid = v.get("pid").and_then(|x| x.as_i64()).unwrap_or(-1) as i32;
        if ours && pid > 0 && !p::pid_alive(pid) {
            let _ = std::fs::remove_file(&path);
            removed += 1;
            // matching key files share the "<pid>." filename prefix
            if let Ok(rd2) = std::fs::read_dir(&dir) {
                for e2 in rd2.flatten() {
                    let n = e2.file_name();
                    let n = n.to_string_lossy();
                    if n.starts_with(&format!("{pid}.")) && n.ends_with(".key") {
                        let _ = std::fs::remove_file(e2.path());
                    }
                }
            }
        }
    }
    removed
}

// ---- command handlers ----

async fn cmd_add(req: &Value) -> Value {
    let name = req.get("name").and_then(|v| v.as_str()).unwrap_or("");
    if name.is_empty() {
        return json!({"ok": false, "error": "missing name"});
    }
    if let Some(m) = read_meta(name) {
        if p::pid_alive(meta_pid(&m)) {
            return json!({"ok": false, "error": format!("agent {name:?} already running")});
        }
    }
    let state = agent_state_dir(name);
    let _ = tokio::fs::create_dir_all(&state).await;
    // clear any stale meta so we don't read a previous run's dead pid
    let _ = tokio::fs::remove_file(state.join("meta.json")).await;
    let mut cmd = tokio::process::Command::new(worker_bin());
    cmd.arg("--name").arg(name).arg("--state").arg(&state);
    if req.get("require_auth").and_then(|v| v.as_bool()).unwrap_or(false) {
        cmd.arg("--require-auth");
    }
    cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    if let Err(e) = cmd.spawn() {
        return json!({"ok": false, "error": format!("spawn failed: {e}")});
    }
    // wait for the freshly-spawned worker to publish meta with a *live* pid
    for _ in 0..60 {
        if let Some(m) = read_meta(name) {
            if p::pid_alive(meta_pid(&m)) {
                return json!({"ok": true, "agent": {
                    "name": name,
                    "pid": m.get("pid"),
                    "sock": m.get("sock"),
                    "require_auth": m.get("require_auth"),
                }});
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    json!({"ok": false, "error": "worker did not come up"})
}

/// Stop an agent's worker but KEEP its inbox history on disk. It can be resumed
/// with `add <name>`, which continues appending to the same inbox.jsonl.
async fn cmd_stop(req: &Value) -> Value {
    let name = req.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let Some(m) = read_meta(name) else {
        return json!({"ok": false, "error": format!("no agent {name:?}")});
    };
    let pid = meta_pid(&m);
    unsafe { libc::kill(pid, libc::SIGTERM) };
    for _ in 0..40 {
        if !p::pid_alive(pid) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    json!({"ok": true, "stopped": name})
}

/// Stop an agent AND delete its inbox history (purge).
async fn cmd_rm(req: &Value) -> Value {
    let name = req.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let _ = cmd_stop(req).await; // ok if it wasn't running
    if !agent_state_dir(name).exists() {
        return json!({"ok": false, "error": format!("no agent {name:?}")});
    }
    let _ = std::fs::remove_dir_all(agent_state_dir(name));
    json!({"ok": true, "removed": name})
}

/// Count *live* agents (a readable meta.json whose worker pid is alive). Stopped
/// agents keep their inbox on disk but don't count — so they don't hold the daemon
/// open, and a stopped agent's history survives across restarts.
pub fn agent_count() -> usize {
    let Ok(rd) = std::fs::read_dir(agents_dir()) else { return 0 };
    rd.flatten()
        .filter(|e| {
            read_meta(&e.file_name().to_string_lossy())
                .map(|m| p::pid_alive(meta_pid(&m)))
                .unwrap_or(false)
        })
        .count()
}

/// Snapshot of our agents + all discoverable peers. Pure file reads, so the CLI
/// can call it directly — a read-only peek never needs to spawn a daemon.
pub fn list_snapshot() -> Value {
    cmd_list()
}

fn cmd_list() -> Value {
    let mut agents = serde_json::Map::new();
    let mut my_socks = std::collections::HashSet::new();
    if let Ok(rd) = std::fs::read_dir(agents_dir()) {
        let mut names: Vec<String> =
            rd.flatten().filter_map(|e| e.file_name().to_str().map(String::from)).collect();
        names.sort();
        for name in names {
            if let Some(m) = read_meta(&name) {
                if let Some(s) = m.get("sock").and_then(|v| v.as_str()) {
                    my_socks.insert(s.to_string());
                }
                let alive = p::pid_alive(meta_pid(&m));
                let mut m = m.clone();
                if let Some(obj) = m.as_object_mut() {
                    obj.remove("peerToken");
                    obj.remove("childToken");
                    obj.insert("alive".into(), json!(alive));
                }
                agents.insert(name, m);
            }
        }
    }
    let peers: Vec<Value> = p::read_registry()
        .into_iter()
        .filter(|pe| !my_socks.contains(&pe.reg.messaging_socket_path))
        .map(|pe| {
            json!({
                "name": pe.reg.name,
                "pid": pe.reg.pid,
                "sessionId": pe.reg.session_id,
                "kind": pe.reg.kind,
                "status": pe.reg.status,
                "cwd": pe.reg.cwd,          // surfaced here, unlike ListAgents
                "version": pe.reg.version,
                "alive": pe.alive,
                "sock": pe.reg.messaging_socket_path,
            })
        })
        .collect();
    json!({"ok": true, "agents": agents, "peers": peers})
}

fn resolve_target(to: &str) -> Result<String, String> {
    p::resolve_peer(to, &p::read_registry())
}

/// Ask an agent's worker to write frames to `target`. The worker, not the daemon,
/// must make the connection: receivers verify the connecting PID against the
/// `from` address before they send receipts back.
async fn send_via_worker(meta: &Value, target: &str, frames: Vec<Value>, token: Option<String>) -> Result<(), String> {
    let ctl = meta.get("ctl").and_then(|v| v.as_str()).ok_or("agent was started by an older cc-peer; run `cc-peer stop <name>` then `cc-peer add <name>`")?;
    if !p::pid_alive(meta_pid(meta)) {
        return Err("agent is stopped; run `cc-peer add <name>` to restart it".into());
    }
    let mut conn = UnixStream::connect(ctl).await.map_err(|e| format!("agent worker unreachable: {e}"))?;
    let req = json!({"to": target, "frames": frames, "token": token});
    conn.write_all(format!("{req}\n").as_bytes()).await.map_err(|e| e.to_string())?;
    let mut buf = Vec::new();
    conn.read_to_end(&mut buf).await.map_err(|e| e.to_string())?;
    let line = buf.split(|&b| b == b'\n').next().unwrap_or(&[]);
    let r: Value = serde_json::from_slice(line).map_err(|_| "no answer from agent worker".to_string())?;
    if r.get("ok").and_then(|v| v.as_bool()) == Some(true) {
        Ok(())
    } else {
        Err(r.get("error").and_then(|v| v.as_str()).unwrap_or("send failed").to_string())
    }
}

async fn cmd_send(req: &Value) -> Value {
    let as_name = req.get("as").and_then(|v| v.as_str()).unwrap_or("");
    let Some(m) = read_meta(as_name) else {
        return json!({"ok": false, "error": format!("no agent {as_name:?} to send as; run `cc-peer add {as_name}` first")});
    };
    let to = req.get("to").and_then(|v| v.as_str()).unwrap_or("");
    let target = match resolve_target(to) {
        Ok(t) => t,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let my_sock = m.get("sock").and_then(|v| v.as_str()).unwrap_or("");
    let text = req.get("text").and_then(|v| v.as_str()).unwrap_or("");
    let priority = req.get("priority").and_then(|v| v.as_str()).unwrap_or("next");
    let mode = req.get("mode").and_then(|v| v.as_str()).filter(|m| !m.is_empty());
    if let Some(md) = mode {
        if !p::MODES.contains(&md) {
            return json!({"ok": false, "error": format!("--mode must be one of {:?}", p::MODES)});
        }
    }
    let env = p::user_envelope(text, &p::uds_addr(my_sock), priority, as_name, mode);
    // Authenticate as a peer whenever the target published a key (Claude Code sessions do).
    let token = if req.get("no_auth").and_then(|v| v.as_bool()).unwrap_or(false) {
        None
    } else {
        p::read_peer_token(&target)
    };
    let authenticated = token.is_some();
    let msg_id = env.get("msg_id").cloned();
    match send_via_worker(&m, &target, vec![env], token).await {
        Ok(()) => {
            let mut r = json!({"ok": true, "msg_id": msg_id, "to": target, "authenticated": authenticated,
                               "mode": mode});
            if mode.is_none() {
                r["note"] = json!("no --mode given: a session running with bypassed permissions will hold this \
                                   message until its user approves it");
            }
            r
        }
        Err(e) => json!({"ok": false, "error": format!("send failed: {e}")}),
    }
}

/// Emit a status receipt from an agent to a reply address. This is a transport
/// primitive: the *decision* to hold/deny/deliver is the consuming agent's policy;
/// cc-peer just carries the receipt it asks for.
async fn cmd_receipt(req: &Value) -> Value {
    let as_name = req.get("as").and_then(|v| v.as_str()).unwrap_or("");
    let Some(m) = read_meta(as_name) else {
        return json!({"ok": false, "error": format!("no agent {as_name:?}")});
    };
    let to = req.get("to").and_then(|v| v.as_str()).unwrap_or("");
    let target = match resolve_target(to) {
        Ok(t) => t,
        Err(e) => return json!({"ok": false, "error": e}),
    };
    let my_sock = m.get("sock").and_then(|v| v.as_str()).unwrap_or("");
    let orig = req.get("orig_msg_id").and_then(|v| v.as_str()).unwrap_or("");
    let status = req.get("status").and_then(|v| v.as_str()).unwrap_or("delivered");
    let reason = req.get("reason").and_then(|v| v.as_str()).unwrap_or("");
    let frame = p::receipt_envelope(&p::uds_addr(my_sock), orig, status, reason);
    match send_via_worker(&m, &target, vec![frame], None).await {
        Ok(()) => json!({"ok": true, "to": target, "status": status, "orig_msg_id": orig}),
        Err(e) => json!({"ok": false, "error": format!("send failed: {e}")}),
    }
}

fn cmd_tail(req: &Value) -> Value {
    let name = req.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let n = req.get("n").and_then(|v| v.as_u64()).unwrap_or(20) as usize;
    let path = agent_state_dir(name).join("inbox.jsonl");
    let mut events = Vec::new();
    if let Ok(txt) = std::fs::read_to_string(&path) {
        let lines: Vec<&str> = txt.lines().collect();
        for line in lines.iter().rev().take(n).rev() {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                events.push(v);
            }
        }
    }
    json!({"ok": true, "events": events})
}

fn cmd_status() -> Value {
    json!({"ok": true, "pid": std::process::id(), "home": cc_peer_home().to_string_lossy(),
           "agents": agent_count()})
}

fn cmd_shutdown() -> Value {
    if let Ok(rd) = std::fs::read_dir(agents_dir()) {
        for e in rd.flatten() {
            if let Some(m) = read_meta(&e.file_name().to_string_lossy()) {
                unsafe { libc::kill(meta_pid(&m), libc::SIGTERM) };
            }
        }
    }
    json!({"ok": true})
}

async fn dispatch(req: &Value) -> (Value, bool) {
    match req.get("cmd").and_then(|v| v.as_str()) {
        Some("add") => (cmd_add(req).await, false),
        Some("stop") => (cmd_stop(req).await, false),
        Some("rm") => (cmd_rm(req).await, false),
        Some("list") => (cmd_list(), false),
        Some("send") => (cmd_send(req).await, false),
        Some("receipt") => (cmd_receipt(req).await, false),
        Some("tail") => (cmd_tail(req), false),
        Some("status") => (cmd_status(), false),
        Some("shutdown") => (cmd_shutdown(), true),
        other => (json!({"ok": false, "error": format!("unknown cmd {other:?}")}), false),
    }
}

/// Acquire the singleton daemon lock via `flock` (released automatically when this
/// process dies — no stale-lock problem). Returns the held file, whose fd must be
/// kept open for the daemon's lifetime; `None` means another daemon owns the lock.
fn acquire_lock() -> Option<std::fs::File> {
    use std::os::unix::io::AsRawFd;
    let path = cc_peer_home().join("daemon.lock");
    let file = std::fs::OpenOptions::new().create(true).write(true).open(&path).ok()?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        return None; // EWOULDBLOCK — someone else holds the exclusive lock
    }
    use std::io::Write;
    let mut f = &file;
    let _ = f.set_len(0);
    let _ = writeln!(f, "{}", json!({"pid": std::process::id(), "startedAt": p::now_ms()}));
    Some(file)
}

pub async fn run() -> std::io::Result<()> {
    let home = cc_peer_home();
    tokio::fs::create_dir_all(&home).await.ok();
    // singleton guard: only one daemon per CC_PEER_HOME. Held for our whole lifetime.
    let _lock = match acquire_lock() {
        Some(f) => f,
        None => {
            eprintln!("[cc-peer-daemon] another daemon already holds the lock; exiting");
            return Ok(());
        }
    };
    tokio::fs::create_dir_all(&agents_dir()).await.ok();
    let swept = sweep_orphans();
    if swept > 0 {
        eprintln!("[cc-peer-daemon] swept {swept} orphaned registry entr{}", if swept == 1 { "y" } else { "ies" });
    }
    // NB: we intentionally do NOT sweep dead agent dirs — a stopped agent keeps its
    // inbox history so it can be resumed with `add`. Use `rm` to purge one.
    let sock = control_sock();
    let _ = tokio::fs::remove_file(&sock).await;
    let listener = UnixListener::bind(&sock)?;
    p::set_mode(&sock, 0o600)?;
    eprintln!("[cc-peer-daemon] pid={} listening {}", std::process::id(), sock.to_string_lossy());

    // idle auto-exit: when no agents remain, wait up to CC_PEER_IDLE_SECS (default
    // 300; 0 disables) for a command; if none arrives and we're still empty, exit.
    let idle_secs: u64 = std::env::var("CC_PEER_IDLE_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    let idle = std::time::Duration::from_secs(idle_secs.max(1));

    loop {
        let accepted = if idle_secs > 0 && agent_count() == 0 {
            match tokio::time::timeout(idle, listener.accept()).await {
                Ok(a) => a,
                Err(_) => {
                    if agent_count() == 0 {
                        eprintln!("[cc-peer-daemon] idle {idle_secs}s with no agents; exiting");
                        break;
                    }
                    continue;
                }
            }
        } else {
            listener.accept().await
        };
        let (mut conn, _) = match accepted {
            Ok(c) => c,
            Err(_) => continue,
        };
        // one request/response per connection
        let mut buf = Vec::new();
        let mut tmp = [0u8; 65536];
        let mut stop = false;
        loop {
            match tokio::time::timeout(std::time::Duration::from_secs(5), conn.read(&mut tmp)).await {
                Ok(Ok(0)) | Err(_) => break,
                Ok(Ok(n)) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if buf.contains(&b'\n') {
                        break;
                    }
                }
                Ok(Err(_)) => break,
            }
        }
        let line = buf.split(|&b| b == b'\n').next().unwrap_or(&[]);
        let resp = if line.is_empty() {
            json!({"ok": false, "error": "empty request"})
        } else {
            match serde_json::from_slice::<Value>(line) {
                Ok(req) => {
                    let (r, s) = dispatch(&req).await;
                    stop = s;
                    r
                }
                Err(e) => json!({"ok": false, "error": format!("bad json: {e}")}),
            }
        };
        let _ = conn.write_all(format!("{resp}\n").as_bytes()).await;
        let _ = conn.flush().await;
        if stop {
            break;
        }
    }
    let _ = tokio::fs::remove_file(&sock).await;
    let _ = std::fs::remove_file(home.join("daemon.lock")); // flock also frees as _lock drops
    Ok(())
}
