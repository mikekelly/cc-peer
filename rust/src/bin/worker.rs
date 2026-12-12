//! cc-peer worker: one process = one addressable agent inbox.
//!
//! Binds `$XDG_RUNTIME_DIR/cc-socks/<pid>.sock`, registers in `~/.claude/sessions`
//! so real Claude sessions discover it, publishes a `peerToken` key file, and
//! persists every inbound frame to `<state>/inbox.jsonl`.
//!
//! It also sends on its agent's behalf, over a private `<state>/ctl.sock`.
//! Sending must come from this process: a Claude session checks that the process
//! that connected to it is the one listening on the `from` address, and only then
//! sends receipts (held / delivered / denied …) back there.
//!
//!   cc-peer-worker --name NAME --state DIR [--require-auth]

use cc_peer::protocol as p;
use serde_json::{json, Value};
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
    require_auth: bool,
    peer_token: String,
    child_token: String,
    inbox: Arc<Mutex<tokio::fs::File>>,
}

impl Worker {
    async fn append(&self, mut rec: Value) {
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
                let e: Value = match serde_json::from_slice(line) {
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
                self.dispatch(&e, authed).await;
            }
        }
    }

    async fn dispatch(&self, e: &Value, authed: Option<&str>) {
        // Pure transport: persist and classify. Whether to ack, hold, or deny is
        // the consuming agent's policy (`cc-peer receipt`).
        let origin = authed.unwrap_or("peer");
        match e.get("type").and_then(|v| v.as_str()) {
            Some("user") => {
                self.append(json!({
                    "kind": "message", "origin": origin, "authenticated": authed.is_some(),
                    "from": e.get("from"), "msg_id": e.get("msg_id"), "priority": e.get("priority"),
                    "content": e.get("message").and_then(|m| m.get("content")),
                }))
                .await;
            }
            Some("control") => {
                // keep the whole frame: receipts carry status_detail / drop_reason etc.
                let mut rec = e.clone();
                if let Some(o) = rec.as_object_mut() {
                    o.remove("type");
                    o.insert("kind".into(), json!("control"));
                    o.insert("authenticated".into(), json!(authed.is_some()));
                }
                self.append(rec).await;
            }
            other => {
                self.append(json!({"kind": "unknown", "type": other})).await;
            }
        }
    }
}

/// One JSON request per connection on the private control socket:
/// `{"to": "<socket path>", "frames": [...], "token": "<peerToken>"|null}`.
async fn handle_ctl(mut conn: UnixStream) {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 65536];
    loop {
        match tokio::time::timeout(std::time::Duration::from_secs(5), conn.read(&mut tmp)).await {
            Ok(Ok(0)) | Err(_) | Ok(Err(_)) => break,
            Ok(Ok(n)) => {
                buf.extend_from_slice(&tmp[..n]);
                if buf.contains(&b'\n') {
                    break;
                }
            }
        }
    }
    let line = buf.split(|&b| b == b'\n').next().unwrap_or(&[]);
    let resp = match serde_json::from_slice::<Value>(line) {
        Err(e) => json!({"ok": false, "error": format!("bad request: {e}")}),
        Ok(req) => {
            let to = req.get("to").and_then(|v| v.as_str()).unwrap_or("");
            let frames: Vec<Value> = req.get("frames").and_then(|v| v.as_array()).cloned().unwrap_or_default();
            let token = req.get("token").and_then(|v| v.as_str());
            match p::send_lines(to, &frames, token).await {
                Ok(()) => json!({"ok": true}),
                Err(e) => json!({"ok": false, "error": format!("cannot reach {to}: {e}")}),
            }
        }
    };
    let _ = conn.write_all(format!("{resp}\n").as_bytes()).await;
    let _ = conn.flush().await;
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

    tokio::fs::create_dir_all(&args.state).await.ok();
    let ctl_path = args.state.join("ctl.sock");
    let _ = tokio::fs::remove_file(&ctl_path).await;
    let ctl = UnixListener::bind(&ctl_path)?;
    p::set_mode(&ctl_path, 0o600)?;

    let proc_start = p::proc_start(pid);
    let (peer_token, child_token) = (p::token_hex16(), p::token_hex16());
    let reg = p::Registration::new(pid, &args.name, &sock_path, p::new_uuid(), proc_start.clone());
    let reg_file = p::write_registration(&reg).await?;
    let key_file = p::publish_key(pid, &sock_path, &peer_token, proc_start).await?;

    // advertise identity for a supervising daemon
    let meta = args.state.join("meta.json");
    tokio::fs::write(
        &meta,
        serde_json::to_vec(&json!({
            "name": args.name, "pid": pid, "sock": sock_path, "ctl": ctl_path,
            "peerToken": peer_token, "childToken": child_token,
            "require_auth": args.require_auth, "startedAt": p::now_ms(),
        }))?,
    )
    .await
    .ok();
    p::set_mode(&meta, 0o600).ok();

    let inbox_file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(args.state.join("inbox.jsonl"))
        .await?;

    let worker = Arc::new(Worker {
        require_auth: args.require_auth,
        peer_token,
        child_token,
        inbox: Arc::new(Mutex::new(inbox_file)),
    });

    worker.append(json!({"kind": "listening", "sock": sock_path})).await;
    eprintln!("[cc-peer-worker] {:?} pid={pid} sock={sock_path}", args.name);

    let cleanup_paths = vec![PathBuf::from(&sock_path), ctl_path.clone(), reg_file, key_file];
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
            accepted = ctl.accept() => {
                if let Ok((conn, _)) = accepted {
                    tokio::spawn(handle_ctl(conn));
                }
            }
            _ = sigterm.recv() => break,
            _ = sigint.recv() => break,
        }
    }
    cleanup(&cleanup_paths).await;
    Ok(())
}
