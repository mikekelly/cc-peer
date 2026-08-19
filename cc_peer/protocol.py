"""
cc-peer protocol layer.

Speaks Claude Code's `uds-messaging` wire protocol, reverse-engineered from the
claude binary: newline-delimited JSON over per-inbox Unix sockets in
$XDG_RUNTIME_DIR/cc-socks (or /tmp/cc-socks), discovered via ~/.claude/sessions/*.json,
authenticated with a per-inbox peerToken published in a 0600 key file.

This module is pure helpers — no long-lived state.
"""
from __future__ import annotations
import glob
import hashlib
import json
import os
import secrets
import socket
import subprocess
import urllib.parse

HOME = os.path.expanduser("~")
SESSIONS_DIR = os.path.join(HOME, ".claude", "sessions")

# ----- socket locations (mirror the binary's vIm()) -----

def socks_dir() -> str:
    base = os.environ.get("XDG_RUNTIME_DIR") or "/tmp"
    return os.path.join(base, "cc-socks")

def socket_path_for(pid: int) -> str:
    return os.path.join(socks_dir(), f"{pid}.sock")

# ----- uds: reply-address codec (mirror vIr()/htd()/O6()) -----

_SAFE = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789:_/.-\\")

def uds_addr(path: str) -> str:
    out = []
    for ch in path:
        out.append(ch if ch in _SAFE else "".join(f"%{b:02X}" for b in ch.encode()))
    return "uds:" + "".join(out)

def parse_addr(addr: str) -> str | None:
    if addr.startswith("uds:"):
        return urllib.parse.unquote(addr[4:])
    if addr.startswith("/"):
        return addr
    return None

# ----- message ids & envelopes -----

def new_msg_id() -> str:
    return "cc-msg-" + secrets.token_hex(16)

def user_envelope(content: str, reply_addr: str, *, priority: str = "next",
                  from_name: str | None = None, from_mode: str | None = None) -> dict:
    """A `type:"user"` frame. If from_name/from_mode are given, the content is
    wrapped as <cross-session-message> so a receiving Claude renders it natively."""
    body = content
    if from_name is not None:
        attrs = f'from="{reply_addr}" from-name="{from_name}"'
        if from_mode:
            attrs += f' from-mode="{from_mode}"'
        body = f"<cross-session-message {attrs}>\n{content}\n</cross-session-message>"
    return {
        "type": "user",
        "message": {"role": "user", "content": body},
        "from": reply_addr,
        "priority": priority,
        "msgV": 1,
        "msg_id": new_msg_id(),
    }

def receipt_envelope(reply_addr: str, orig_msg_id: str, status: str, reason: str = "") -> dict:
    return {
        "type": "control",
        "action": "peer_message_status",
        "status": status,
        "reason": reason,
        "from": reply_addr,
        "orig_msg_id": orig_msg_id,
        "msgV": 1,
        "msg_id": new_msg_id(),
    }

# ----- key files / tokens (mirror Gtd()/Ytd()/H4_()/Xtd()) -----

def key_file_name(pid: int, sock_path: str) -> str:
    h = hashlib.sha256(os.path.realpath(sock_path).encode()).hexdigest()
    return f"{pid}.{h}.key"

def publish_key(pid: int, sock_path: str, peer_token: str, proc_start: str | None) -> str:
    os.makedirs(SESSIONS_DIR, mode=0o700, exist_ok=True)
    kf = os.path.join(SESSIONS_DIR, key_file_name(pid, sock_path))
    fd = os.open(kf, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump({"peerToken": peer_token, "procStart": proc_start}, f)
    return kf

def read_peer_token(sock_path: str) -> str | None:
    """Look up the peerToken published for a target socket (for authenticated send)."""
    h = hashlib.sha256(os.path.realpath(sock_path).encode()).hexdigest()
    for kf in glob.glob(os.path.join(SESSIONS_DIR, f"*.{h}.key")):
        try:
            with open(kf) as f:
                return json.load(f).get("peerToken")
        except Exception:
            continue
    return None

def new_tokens() -> tuple[str, str]:
    return secrets.token_hex(16), secrets.token_hex(16)  # peerToken, childToken

# ----- registry (~/.claude/sessions/<pid>.json) -----

def proc_lstart(pid: int) -> str | None:
    try:
        out = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)],
                             capture_output=True, text=True, timeout=1,
                             env={**os.environ, "LC_ALL": "C", "TZ": "UTC"})
        return out.stdout.strip() or None
    except Exception:
        return None

def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True

def write_registration(pid: int, name: str, sock_path: str) -> str:
    import time, uuid
    os.makedirs(SESSIONS_DIR, mode=0o700, exist_ok=True)
    now = int(time.time() * 1000)
    reg = {
        "pid": pid, "sessionId": str(uuid.uuid4()), "cwd": os.getcwd(),
        "startedAt": now, "procStart": proc_lstart(pid), "version": "cc-peer",
        "peerProtocol": 1, "kind": "interactive", "entrypoint": "cli",
        "messagingSocketPath": sock_path, "name": name, "nameSource": "derived",
        "nameSince": now, "status": "idle", "updatedAt": now, "statusUpdatedAt": now,
    }
    jf = os.path.join(SESSIONS_DIR, f"{pid}.json")
    tmp = jf + ".tmp"
    with open(tmp, "w") as f:
        json.dump(reg, f)
    os.replace(tmp, jf)
    return jf

def read_registry() -> list[dict]:
    peers = []
    for jf in glob.glob(os.path.join(SESSIONS_DIR, "*.json")):
        try:
            with open(jf) as f:
                d = json.load(f)
        except Exception:
            continue
        if isinstance(d, dict) and "pid" in d:
            d["_alive"] = pid_alive(int(d["pid"]))
            peers.append(d)
    return peers

# ----- socket send/recv -----

def send_lines(sock_path: str, lines: list[dict], *, token: str | None = None,
               timeout: float = 3.0) -> None:
    """Connect and write one or more NDJSON frames. Prepends an auth line if token given."""
    payload = b""
    if token is not None:
        payload += (json.dumps({"type": "auth", "token": token}) + "\n").encode()
    for obj in lines:
        payload += (json.dumps(obj) + "\n").encode()
    c = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    c.settimeout(timeout)
    try:
        c.connect(sock_path)
        c.sendall(payload)
    finally:
        c.close()
