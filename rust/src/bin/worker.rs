//! cc-peer worker: one process = one addressable agent inbox.
//!
//! Binds `/tmp/cc-socks/<pid>.sock`, registers in `~/.claude/sessions` so real
//! Claude sessions discover it, publishes a `peerToken` key file, persists every
//! inbound message to `<state>/inbox.jsonl`, and replies to peer messages with a
//! delivery receipt.
//!
//!   cc-peer-worker --name NAME --state DIR [--require-auth]

use cc_peer::protocol as p;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Mutex;

struct Args {
    name: String,
    state: PathBuf,
    require_auth: bool,
}

fn parse_args() -> Args {
    let mut name = None;
    let mut state = None;
    let mut require_auth = false;
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--name" => name = it.next(),
            "--state" => state = it.next().map(PathBuf::from),
            "--require-auth" => require_auth = true,
            other => {
                eprintln!("unknown arg: {other}");
                std::process::exit(2);
            }
        }
    }
    Args {
        name: name.unwrap_or_else(|| die("missing --name")),
        state: state.unwrap_or_else(|| die("missing --state")),
        require_auth,
    }
}

fn die(msg: &str) -> ! {
    eprintln!("cc-peer-worker: {msg}");
    std::process::exit(2);
}

struct Worker {
    name: String,
    state: PathBuf,
    require_auth: bool,
    sock_path: String,
    peer_token: String,
    child_token: String,
    inbox: Arc<Mutex<tokio::fs::File>>,
}

impl Worker {
    async fn append(&self, mut rec: serde_json::Value) {
        rec["_ts"] = json!(p::now_ms());
        let line = format!("{}\n", rec);
        let mut f = self.inbox.lock().await;
        let _ = f.write_all(line.as_bytes()).await;
        let _ = f.flush().await;
    }

    async fn handle(self: Arc<Self>, mut conn: UnixStream) {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let mut authed: Option<&'static str> = None;
        loop {
            let n = match tokio::time::timeout(std::time::Duration::from_secs(5), conn.read(&mut tmp)).await {
                Ok(Ok(0)) | Err(_) => break,
                Ok(Ok(n)) => n,
                Ok(Err(_)) => break,
            };
            buf.extend_from_slice(&tmp[..n]);
            while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = buf.drain(..=pos).collect();
                let line = &line[..line.len() - 1];
                if line.iter().all(|b| b.is_ascii_whitespace()) {
                    if self.require_auth && authed.is_none() {
                        return; // blank line before auth -> drop
                    }
                    continue;
                }
                let e: serde_json::Value = match serde_json::from_slice(line) {
                    Ok(v) => v,
                    Err(_) => {
                        if self.require_auth && authed.is_none() {
                            return;
                        }
                        self.append(json!({"kind": "unparseable"})).await;
                        continue;
                    }
                };
                let ty = e.get("type").and_then(|v| v.as_str()).unwrap_or("");
                if ty == "auth" {
                    let tok = e.get("token").and_then(|v| v.as_str()).unwrap_or("");
                    if tok == self.peer_token {
                        authed = Some("peer");
                    } else if tok == self.child_token {
                        authed = Some("child");
                    } else {
                        return; // bad token -> drop
                    }
                    continue;
                }
                if self.require_auth && authed.is_none() {
                    return;
                }
                self.dispatch(&e, authed.unwrap_or("peer")).await;
            }
        }
    }

    async fn dispatch(&self, e: &serde_json::Value, origin: &str) {
        match e.get("type").and_then(|v| v.as_str()) {
            Some("user") => {
                let content = e.get("message").and_then(|m| m.get("content")).cloned();
                let from = e.get("from").and_then(|v| v.as_str()).map(str::to_string);
                let msg_id = e.get("msg_id").and_then(|v| v.as_str()).map(str::to_string);
                self.append(json!({
                    "kind": "message", "origin": origin, "from": from,
                    "msg_id": msg_id, "priority": e.get("priority"), "content": content,
                }))
                .await;
                if let (Some(from), Some(mid)) = (
                    e.get("from").and_then(|v| v.as_str()),
                    e.get("msg_id").and_then(|v| v.as_str()),
                ) {
                    if let Some(target) = p::parse_addr(from) {
                        let receipt = p::receipt_envelope(
                            &p::uds_addr(&self.sock_path),
                            mid,
                            "delivered",
                            &format!("Received by cc-peer agent {:?}.", self.name),
                        );
                        if let Err(ex) = p::send_lines(&target, &[receipt], None).await {
                            self.append(json!({"kind": "receipt_failed", "detail": ex.to_string()})).await;
                        }
                    }
                }
            }
            Some("control") => {
                self.append(json!({
                    "kind": "control", "action": e.get("action"),
                    "status": e.get("status"), "orig_msg_id": e.get("orig_msg_id"),
                    "from": e.get("from"),
                }))
                .await;
            }
            other => {
                self.append(json!({"kind": "unknown", "type": other})).await;
            }
        }
    }
}

async fn cleanup(paths: &[PathBuf]) {
    for p in paths {
        let _ = tokio::fs::remove_file(p).await;
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = parse_args();
    let pid = std::process::id();
    let sock_path = p::socket_path_for(pid).to_string_lossy().into_owned();

    tokio::fs::create_dir_all(p::socks_dir()).await.ok();
    p::set_mode(&p::socks_dir(), 0o700).ok();
    let _ = tokio::fs::remove_file(&sock_path).await;
    let listener = UnixListener::bind(&sock_path)?;
    p::set_mode(std::path::Path::new(&sock_path), 0o600)?;

    let proc_start = p::proc_lstart(pid).await;
    let (peer_token, child_token) = (p::token_hex16(), p::token_hex16());
    let reg = p::Registration::new(pid, &args.name, &sock_path, uuidish(), proc_start.clone());
    let reg_file = p::write_registration(&reg).await?;
    let key_file = p::publish_key(pid, &sock_path, &peer_token, proc_start).await?;

    tokio::fs::create_dir_all(&args.state).await.ok();
    // advertise identity for a supervising daemon
    tokio::fs::write(
        args.state.join("meta.json"),
        serde_json::to_vec(&json!({
            "name": args.name, "pid": pid, "sock": sock_path,
            "peerToken": peer_token, "childToken": child_token,
            "require_auth": args.require_auth, "startedAt": p::now_ms(),
        }))?,
    )
    .await
    .ok();

    let inbox_file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(args.state.join("inbox.jsonl"))
        .await?;

    let worker = Arc::new(Worker {
        name: args.name.clone(),
        state: args.state.clone(),
        require_auth: args.require_auth,
        sock_path: sock_path.clone(),
        peer_token,
        child_token,
        inbox: Arc::new(Mutex::new(inbox_file)),
    });
    let _ = worker.state; // silence unused-field warning; kept for future use

    worker.append(json!({"kind": "listening", "sock": sock_path})).await;
    eprintln!("[cc-peer-worker] {:?} pid={pid} sock={sock_path}", args.name);

    let cleanup_paths = vec![PathBuf::from(&sock_path), reg_file, key_file];
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                if let Ok((conn, _)) = accepted {
                    let w = worker.clone();
                    tokio::spawn(async move { w.handle(conn).await; });
                }
            }
            _ = sigterm.recv() => break,
            _ = sigint.recv() => break,
        }
    }
    cleanup(&cleanup_paths).await;
    Ok(())
}

/// A cheap random UUID-ish string (avoids a uuid dependency for v0.1).
fn uuidish() -> String {
    use rand::RngCore;
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
}
