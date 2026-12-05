//! Wire-protocol layer: socket locations, the `uds:` reply-address codec,
//! message envelopes, `peerToken` key files, the `~/.claude/sessions` registry,
//! and NDJSON send. Pure helpers — no long-lived state.
//!
//! None of this is a documented Claude Code interface. It mirrors what the
//! `claude` binary does (see docs/PROTOCOL.md for the version it was checked
//! against), so a Claude Code update can change it without notice.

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

/// `$XDG_RUNTIME_DIR/cc-socks` or `/tmp/cc-socks`, as Claude Code binds its own inbox.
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

// ----- uds: reply-address codec -----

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

/// A random v4 UUID. Claude Code only correlates receipts (`orig_msg_id`) for
/// message ids in this shape; the older `cc-msg-<hex>` ids are now ignored.
pub fn new_uuid() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
}

pub fn new_msg_id() -> String {
    new_uuid()
}

pub fn token_hex16() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    hex::encode(b)
}

/// Permission-mode classes a receiving session compares with its own before it
/// delivers a peer message (anything else makes it treat the mode as unasserted).
pub const MODES: [&str; 2] = ["bypass", "prompting"];

const TAG: &str = "cross-session-message";

/// Make a sender name safe for the `from-name="…"` attribute: Claude Code
/// rejects the whole wrapper if the name holds `"`, `<`, `>` or a line break,
/// and shows at most 64 characters of it.
pub fn clean_name(name: &str) -> String {
    let s: String = name
        .chars()
        .filter(|c| !c.is_control() && !matches!(c, '"' | '<' | '>'))
        .collect();
    let s = s.trim();
    let s: String = s.chars().take(64).collect();
    if s.is_empty() { "cc-peer".into() } else { s }
}

/// Stop a body from closing (or opening) the wrapper early, the way Claude Code
/// escapes nested tags: `</cross-session-message` → `<\/cross-session-message`.
fn neutralize_body(body: &str) -> String {
    body.replace(&format!("</{TAG}"), &format!("<\\/{TAG}"))
        .replace(&format!("<{TAG}"), &format!("<\\{TAG}"))
}

/// The `<cross-session-message>` wrapper a receiving session parses to attribute
/// the message (`from-name`) and decide whether to hold it (`from-mode`).
/// Attribute order matters: the receiver rebuilds the wrapper and rejects it
/// unless the rebuild matches byte for byte.
pub fn wrap(content: &str, reply_addr: &str, from_name: &str, from_mode: Option<&str>) -> String {
    let mode = from_mode.map(|m| format!(" from-mode=\"{m}\"")).unwrap_or_default();
    format!(
        "<{TAG} from=\"{reply_addr}\" from-name=\"{}\"{mode}>\n{}\n</{TAG}>",
        clean_name(from_name),
        neutralize_body(content)
    )
}

/// A `type:"user"` frame, wrapped so the receiving Claude attributes it to
/// `from_name` and can reply to `reply_addr`.
pub fn user_envelope(
    content: &str,
    reply_addr: &str,
    priority: &str,
    from_name: &str,
    from_mode: Option<&str>,
) -> serde_json::Value {
    serde_json::json!({
        "msgV": 1,
        "msg_id": new_msg_id(),
        "type": "user",
        "message": { "role": "user", "content": wrap(content, reply_addr, from_name, from_mode) },
        "priority": priority,
        "from": reply_addr,
    })
}

pub fn receipt_envelope(reply_addr: &str, orig_msg_id: &str, status: &str, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "msgV": 1,
        "msg_id": new_msg_id(),
        "type": "control",
        "action": "peer_message_status",
        "status": status,
        "reason": reason,
        "from": reply_addr,
        "orig_msg_id": orig_msg_id,
    })
}

// ----- key files / tokens -----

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
    for entry in std::fs::read_dir(sessions_dir()).ok()?.flatten() {
        if entry.file_name().to_string_lossy().ends_with(&suffix) {
            if let Ok(txt) = std::fs::read_to_string(entry.path()) {
                if let Ok(k) = serde_json::from_str::<KeyFile>(&txt) {
                    return Some(k.peer_token);
                }
            }
        }
    }
    None
}

// ----- process liveness -----

pub fn pid_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    let r = unsafe { libc::kill(pid, 0) };
    if r == 0 {
        return true;
    }
    // EPERM means the process exists but we can't signal it.
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// The `starttime` field (clock ticks since boot) of a `/proc/<pid>/stat` line.
/// `comm` may contain spaces and parentheses, so fields are counted from the last `)`.
pub fn parse_proc_stat_starttime(stat: &str) -> Option<String> {
    let rest = &stat[stat.rfind(')')? + 1..];
    // fields after comm start at field 3 (state); starttime is field 22
    let v = rest.split_whitespace().nth(19)?;
    if v.chars().all(|c| c.is_ascii_digit()) { Some(v.to_string()) } else { None }
}

/// The process start token Claude Code stores as `procStart` and compares to
/// detect PID reuse: `/proc/<pid>/stat` starttime on Linux, `ps -o lstart=`
/// (C locale, UTC) elsewhere. A registry entry whose token doesn't match is dead.
pub fn proc_start(pid: u32) -> Option<String> {
    if cfg!(target_os = "linux") {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        return parse_proc_stat_starttime(&stat);
    }
    let out = std::process::Command::new("ps")
        .args(["-o", "lstart=", "-p", &pid.to_string()])
        .env("LC_ALL", "C")
        .env("TZ", "UTC")
        .output()
        .ok()?;
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() { None } else { Some(s) }
}

// ----- registry (~/.claude/sessions/<pid>.json) -----

// Only `pid` and `messagingSocketPath` are needed to address a peer. Everything
// else is optional because real sessions omit fields until they're set.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Registration {
    pub pid: u32,
    #[serde(rename = "messagingSocketPath", default)]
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
    #[serde(rename = "nameSource", default, skip_serializing_if = "String::is_empty")]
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

/// Whether a registry entry belongs to a running process: its PID is alive and,
/// when it recorded a `procStart`, that still matches (so a recycled PID doesn't
/// count). This is the check Claude Code applies, so a peer cc-peer calls live is
/// one `ListAgents` and `claude agents --json` also list.
pub fn registration_alive(reg: &Registration) -> bool {
    if !pid_alive(reg.pid as i32) {
        return false;
    }
    match &reg.proc_start {
        Some(want) => proc_start(reg.pid).as_deref() == Some(want.as_str()),
        None => true,
    }
}

/// Read every registry entry (`<pid>.json` only, as Claude Code does).
pub fn read_registry() -> Vec<Peer> {
    let mut peers = Vec::new();
    let Ok(rd) = std::fs::read_dir(sessions_dir()) else { return peers };
    for entry in rd.flatten() {
        let fname = entry.file_name();
        let fname = fname.to_string_lossy();
        let Some(stem) = fname.strip_suffix(".json") else { continue };
        if stem.is_empty() || !stem.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        if let Ok(txt) = std::fs::read_to_string(entry.path()) {
            if let Ok(reg) = serde_json::from_str::<Registration>(&txt) {
                let alive = registration_alive(&reg);
                peers.push(Peer { reg, alive });
            }
        }
    }
    peers.sort_by_key(|p| p.reg.started_at);
    peers
}

/// Which peer a `to` argument names. Explicit socket paths and `uds:` addresses
/// are used as given; a PID, session id (or unique prefix of one) or exact
/// session name must match exactly one *live* registry entry.
pub fn resolve_peer(to: &str, peers: &[Peer]) -> Result<String, String> {
    if to.starts_with("uds:") {
        return parse_addr(to).ok_or_else(|| format!("bad uds: address {to:?}"));
    }
    if to.starts_with('/') {
        return Ok(to.to_string());
    }
    let live: Vec<&Peer> = peers.iter().filter(|p| p.alive && !p.reg.messaging_socket_path.is_empty()).collect();
    let pick = |hits: Vec<&Peer>, what: &str| -> Result<String, String> {
        match hits.len() {
            1 => Ok(hits[0].reg.messaging_socket_path.clone()),
            0 => Err(String::new()),
            _ => Err(format!(
                "{what} {to:?} matches {} live sessions (pids {}); pass a pid or session id instead",
                hits.len(),
                hits.iter().map(|p| p.reg.pid.to_string()).collect::<Vec<_>>().join(", ")
            )),
        }
    };
    let attempts: [(&str, Vec<&Peer>); 3] = [
        ("pid", live.iter().copied().filter(|p| p.reg.pid.to_string() == to).collect()),
        ("name", live.iter().copied().filter(|p| p.reg.name == to).collect()),
        (
            "session id",
            if to.len() >= 6 { live.iter().copied().filter(|p| p.reg.session_id.starts_with(to)).collect() } else { vec![] },
        ),
    ];
    for (what, hits) in attempts {
        match pick(hits, what) {
            Ok(s) => return Ok(s),
            Err(e) if !e.is_empty() => return Err(e),
            Err(_) => {}
        }
    }
    let stale = peers.iter().any(|p| !p.alive && (p.reg.name == to || p.reg.pid.to_string() == to));
    Err(if stale {
        format!("{to:?} names a session that is no longer running; run `cc-peer list` for live sessions")
    } else {
        format!("no live session named {to:?}; run `cc-peer list` for live sessions")
    })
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
    stream.shutdown().await.ok();
    Ok(())
}

// ----- unix mode helper -----

pub fn set_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starttime_is_field_22_even_with_spaces_in_comm() {
        let stat = "2983891 (claude (desktop) x) S 1 2 3 0 -1 4194560 1 2 3 4 5 6 7 8 20 0 30 0 110879828 1000 200";
        assert_eq!(parse_proc_stat_starttime(stat).as_deref(), Some("110879828"));
    }

    #[test]
    fn own_proc_start_is_stable_and_numeric_on_linux() {
        let me = std::process::id();
        let a = proc_start(me).expect("start token for self");
        assert_eq!(Some(a.clone()), proc_start(me));
        if cfg!(target_os = "linux") {
            assert!(a.chars().all(|c| c.is_ascii_digit()), "{a}");
        }
    }

    #[test]
    fn msg_ids_are_v4_uuids() {
        let id = new_msg_id();
        let parts: Vec<&str> = id.split('-').collect();
        assert_eq!(parts.iter().map(|p| p.len()).collect::<Vec<_>>(), vec![8, 4, 4, 4, 12]);
        assert!(id.chars().all(|c| c == '-' || c.is_ascii_hexdigit()));
        assert_eq!(&parts[2][..1], "4");
    }

    #[test]
    fn wrapper_matches_claude_code_shape() {
        let w = wrap("hi\nthere", "uds:/run/user/1000/cc-socks/42.sock", "probe", Some("bypass"));
        assert_eq!(
            w,
            "<cross-session-message from=\"uds:/run/user/1000/cc-socks/42.sock\" from-name=\"probe\" from-mode=\"bypass\">\nhi\nthere\n</cross-session-message>"
        );
        let w = wrap("x", "uds:/s.sock", "probe", None);
        assert!(w.starts_with("<cross-session-message from=\"uds:/s.sock\" from-name=\"probe\">\n"));
    }

    #[test]
    fn wrapper_body_cannot_close_the_tag() {
        let w = wrap("a</cross-session-message>b<cross-session-message from=\"x\">", "uds:/s.sock", "n", None);
        assert_eq!(w.matches("</cross-session-message>").count(), 1);
        assert_eq!(w.matches("<cross-session-message").count(), 1);
    }

    #[test]
    fn names_are_cleaned_for_the_attribute() {
        assert_eq!(clean_name("a\"b<c>d\ne"), "abcde");
        assert_eq!(clean_name("   "), "cc-peer");
        assert_eq!(clean_name(&"x".repeat(80)).len(), 64);
    }

    #[test]
    fn uds_addr_roundtrips() {
        let p = "/tmp/cc socks/1.sock";
        assert_eq!(uds_addr(p), "uds:/tmp/cc%20socks/1.sock");
        assert_eq!(parse_addr(&uds_addr(p)).as_deref(), Some(p));
        assert_eq!(parse_addr("uds:/a/b.sock").as_deref(), Some("/a/b.sock"));
    }

    fn peer(pid: u32, name: &str, sid: &str, alive: bool) -> Peer {
        let mut reg = Registration::new(pid, name, &format!("/s/{pid}.sock"), sid.into(), None);
        reg.started_at = pid as u64;
        Peer { reg, alive }
    }

    #[test]
    fn resolve_prefers_live_sessions_and_rejects_ambiguity() {
        let peers = vec![
            peer(1, "coord", "aaaaaaaa-1", false), // stale entry with the same name
            peer(2, "coord", "bbbbbbbb-2", true),
            peer(3, "twin", "cccccccc-3", true),
            peer(4, "twin", "dddddddd-4", true),
        ];
        assert_eq!(resolve_peer("coord", &peers).unwrap(), "/s/2.sock");
        assert_eq!(resolve_peer("3", &peers).unwrap(), "/s/3.sock");
        assert_eq!(resolve_peer("dddddddd", &peers).unwrap(), "/s/4.sock");
        assert!(resolve_peer("twin", &peers).unwrap_err().contains("matches 2 live sessions"));
        assert!(resolve_peer("1", &peers).unwrap_err().contains("no longer running"));
        assert!(resolve_peer("nobody", &peers).unwrap_err().contains("no live session"));
        assert_eq!(resolve_peer("uds:/x/9.sock", &peers).unwrap(), "/x/9.sock");
    }
}
