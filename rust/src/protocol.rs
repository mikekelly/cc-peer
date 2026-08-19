//! Wire-protocol layer: socket locations, the `uds:` reply-address codec,
//! message envelopes, `peerToken` key files, the `~/.claude/sessions` registry,
//! and NDJSON send. Pure helpers — no long-lived state.

use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;

// ----- paths -----

pub fn home() -> PathBuf {
    std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("/"))
}

pub fn sessions_dir() -> PathBuf {
    home().join(".claude").join("sessions")
}

/// Mirrors the binary's `vIm()`: `$XDG_RUNTIME_DIR/cc-socks` or `/tmp/cc-socks`.
pub fn socks_dir() -> PathBuf {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    base.join("cc-socks")
}

pub fn socket_path_for(pid: u32) -> PathBuf {
    socks_dir().join(format!("{pid}.sock"))
}

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

// ----- uds: reply-address codec (mirror vIr()/htd()/O6()) -----

fn is_safe(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, ':' | '_' | '/' | '.' | '-' | '\\')
}

pub fn uds_addr(path: &str) -> String {
    let mut out = String::from("uds:");
    for ch in path.chars() {
        if is_safe(ch) {
            out.push(ch);
        } else {
            let mut buf = [0u8; 4];
            for b in ch.encode_utf8(&mut buf).bytes() {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    out
}

pub fn parse_addr(addr: &str) -> Option<String> {
    if let Some(rest) = addr.strip_prefix("uds:") {
        // percent-decode
        let bytes = rest.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                if let Ok(b) = u8::from_str_radix(&rest[i + 1..i + 3], 16) {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        return Some(String::from_utf8_lossy(&out).into_owned());
    }
    if addr.starts_with('/') {
        return Some(addr.to_string());
    }
    None
}

// ----- ids & envelopes -----

pub fn new_msg_id() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    format!("cc-msg-{}", hex::encode(b))
}

pub fn token_hex16() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    hex::encode(b)
}

/// A `type:"user"` outbound frame. If `from_name` is set, the content is wrapped
/// as `<cross-session-message>` so a receiving Claude renders it natively.
pub fn user_envelope(
    content: &str,
    reply_addr: &str,
    priority: &str,
    from_name: Option<&str>,
    from_mode: Option<&str>,
) -> serde_json::Value {
    let body = match from_name {
        Some(name) => {
            let mode = from_mode.map(|m| format!(" from-mode=\"{m}\"")).unwrap_or_default();
            format!(
                "<cross-session-message from=\"{reply_addr}\" from-name=\"{name}\"{mode}>\n{content}\n</cross-session-message>"
            )
        }
        None => content.to_string(),
    };
    serde_json::json!({
        "type": "user",
        "message": { "role": "user", "content": body },
        "from": reply_addr,
        "priority": priority,
        "msgV": 1,
        "msg_id": new_msg_id(),
    })
}

pub fn receipt_envelope(reply_addr: &str, orig_msg_id: &str, status: &str, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "control",
        "action": "peer_message_status",
        "status": status,
        "reason": reason,
        "from": reply_addr,
        "orig_msg_id": orig_msg_id,
        "msgV": 1,
        "msg_id": new_msg_id(),
    })
}

// ----- key files / tokens (mirror Gtd()/Ytd()/H4_()/Xtd()) -----

fn realpath(p: &str) -> String {
    std::fs::canonicalize(p)
        .map(|x| x.to_string_lossy().into_owned())
        .unwrap_or_else(|_| p.to_string())
}

pub fn key_file_name(pid: u32, sock_path: &str) -> String {
    let h = hex::encode(Sha256::digest(realpath(sock_path).as_bytes()));
    format!("{pid}.{h}.key")
}

#[derive(Serialize, Deserialize)]
struct KeyFile {
    #[serde(rename = "peerToken")]
    peer_token: String,
    #[serde(rename = "procStart", skip_serializing_if = "Option::is_none")]
    proc_start: Option<String>,
}

pub async fn publish_key(pid: u32, sock_path: &str, peer_token: &str, proc_start: Option<String>) -> std::io::Result<PathBuf> {
    let dir = sessions_dir();
    tokio::fs::create_dir_all(&dir).await.ok();
    let kf = dir.join(key_file_name(pid, sock_path));
    let data = serde_json::to_vec(&KeyFile { peer_token: peer_token.to_string(), proc_start })?;
    tokio::fs::write(&kf, &data).await?;
    set_mode(&kf, 0o600)?;
    Ok(kf)
}

/// Read the `peerToken` published for a target socket, for authenticated send.
pub fn read_peer_token(sock_path: &str) -> Option<String> {
    let h = hex::encode(Sha256::digest(realpath(sock_path).as_bytes()));
    let suffix = format!(".{h}.key");
    let dir = sessions_dir();
    for entry in std::fs::read_dir(&dir).ok()? {
        let entry = entry.ok()?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.ends_with(&suffix) {
            if let Ok(txt) = std::fs::read_to_string(entry.path()) {
                if let Ok(k) = serde_json::from_str::<KeyFile>(&txt) {
                    return Some(k.peer_token);
                }
            }
        }
    }
    None
}

// ----- process liveness (mirror die()/procStart match) -----

pub fn pid_alive(pid: i32) -> bool {
    let r = unsafe { libc::kill(pid, 0) };
    if r == 0 {
        return true;
    }
    // EPERM means the process exists but we can't signal it.
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

pub async fn proc_lstart(pid: u32) -> Option<String> {
    let out = tokio::process::Command::new("ps")
        .args(["-o", "lstart=", "-p", &pid.to_string()])
        .env("LC_ALL", "C")
        .env("TZ", "UTC")
        .output()
        .await
        .ok()?;
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() { None } else { Some(s) }
}

// ----- registry (~/.claude/sessions/<pid>.json) -----

// Only `pid` and `messagingSocketPath` are truly required to address a peer.
// Everything else is tolerant (`#[serde(default)]`) because real sessions omit
// fields until they're set (e.g. `status`/`updatedAt` before the first status
// change, or `nameSource`) — and we must not drop a discoverable session over a
// missing optional field.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Registration {
    pub pid: u32,
    #[serde(rename = "messagingSocketPath")]
    pub messaging_socket_path: String,
    #[serde(rename = "sessionId", default)]
    pub session_id: String,
    #[serde(default)]
    pub cwd: String,
    #[serde(rename = "startedAt", default)]
    pub started_at: u64,
    #[serde(rename = "procStart", default, skip_serializing_if = "Option::is_none")]
    pub proc_start: Option<String>,
    #[serde(default)]
    pub version: String,
    #[serde(rename = "peerProtocol", default)]
    pub peer_protocol: u32,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub entrypoint: String,
    #[serde(default)]
    pub name: String,
    #[serde(rename = "nameSource", default)]
    pub name_source: String,
    #[serde(rename = "nameSince", default)]
    pub name_since: u64,
    #[serde(default)]
    pub status: String,
    #[serde(rename = "updatedAt", default)]
    pub updated_at: u64,
    #[serde(rename = "statusUpdatedAt", default)]
    pub status_updated_at: u64,
}

impl Registration {
    pub fn new(pid: u32, name: &str, sock_path: &str, session_id: String, proc_start: Option<String>) -> Self {
        let now = now_ms();
        Registration {
            pid,
            session_id,
            cwd: std::env::current_dir().map(|p| p.to_string_lossy().into_owned()).unwrap_or_default(),
            started_at: now,
            proc_start,
            version: "cc-peer".into(),
            peer_protocol: 1,
            kind: "interactive".into(),
            entrypoint: "cli".into(),
            messaging_socket_path: sock_path.into(),
            name: name.into(),
            name_source: "derived".into(),
            name_since: now,
            status: "idle".into(),
            updated_at: now,
            status_updated_at: now,
        }
    }
}

pub async fn write_registration(reg: &Registration) -> std::io::Result<PathBuf> {
    let dir = sessions_dir();
    tokio::fs::create_dir_all(&dir).await.ok();
    let jf = dir.join(format!("{}.json", reg.pid));
    let tmp = dir.join(format!("{}.json.tmp", reg.pid));
    tokio::fs::write(&tmp, serde_json::to_vec(reg)?).await?;
    tokio::fs::rename(&tmp, &jf).await?;
    Ok(jf)
}

/// A discovered peer plus a computed liveness flag.
#[derive(Debug, Clone)]
pub struct Peer {
    pub reg: Registration,
    pub alive: bool,
}

/// Read every registry entry. Liveness = PID alive (procStart match left to callers
/// that want the stricter PID-reuse guard).
pub fn read_registry() -> Vec<Peer> {
    let mut peers = Vec::new();
    let dir = sessions_dir();
    let Ok(rd) = std::fs::read_dir(&dir) else { return peers };
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if let Ok(txt) = std::fs::read_to_string(&path) {
            if let Ok(reg) = serde_json::from_str::<Registration>(&txt) {
                let alive = pid_alive(reg.pid as i32);
                peers.push(Peer { reg, alive });
            }
        }
    }
    peers
}

// ----- send -----

/// Connect and write one or more NDJSON frames. Prepends an auth line if `token` is set.
pub async fn send_lines(sock_path: &str, frames: &[serde_json::Value], token: Option<&str>) -> std::io::Result<()> {
    let mut stream = UnixStream::connect(sock_path).await?;
    let mut buf = Vec::new();
    if let Some(t) = token {
        buf.extend_from_slice(serde_json::json!({"type": "auth", "token": t}).to_string().as_bytes());
        buf.push(b'\n');
    }
    for f in frames {
        buf.extend_from_slice(f.to_string().as_bytes());
        buf.push(b'\n');
    }
    stream.write_all(&buf).await?;
    stream.flush().await?;
    Ok(())
}

// ----- unix mode helper -----

pub fn set_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}
