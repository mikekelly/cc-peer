"""
cc-peer worker: one process = one addressable agent inbox.

Binds /tmp/cc-socks/<pid>.sock, registers in ~/.claude/sessions so real Claude
sessions discover it, publishes a peerToken key file, and persists every inbound
message to <state>/inbox.jsonl. Replies to peer messages with a delivery receipt.

Run:  python -m cc_peer.worker --name NAME --state DIR [--require-auth]
"""
from __future__ import annotations
import argparse
import json
import os
import signal
import socket
import sys
import time

from . import protocol as P


class Worker:
    def __init__(self, name: str, state_dir: str, require_auth: bool):
        self.name = name
        self.state_dir = state_dir
        self.require_auth = require_auth
        self.pid = os.getpid()
        self.sock_path = P.socket_path_for(self.pid)
        self.peer_token, self.child_token = P.new_tokens()
        self.reg_file = None
        self.key_file = None
        os.makedirs(state_dir, exist_ok=True)
        self.inbox = os.path.join(state_dir, "inbox.jsonl")

    # ---- lifecycle ----
    def start(self):
        os.makedirs(P.socks_dir(), mode=0o700, exist_ok=True)
        try:
            os.unlink(self.sock_path)
        except FileNotFoundError:
            pass
        self.srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.srv.bind(self.sock_path)
        os.chmod(self.sock_path, 0o600)
        self.srv.listen(32)
        self.reg_file = P.write_registration(self.pid, self.name, self.sock_path)
        self.key_file = P.publish_key(self.pid, self.sock_path, self.peer_token,
                                      P.proc_lstart(self.pid))
        # advertise identity for the supervising daemon
        with open(os.path.join(self.state_dir, "meta.json"), "w") as f:
            json.dump({"name": self.name, "pid": self.pid, "sock": self.sock_path,
                       "peerToken": self.peer_token, "childToken": self.child_token,
                       "require_auth": self.require_auth, "startedAt": int(time.time() * 1000)}, f)
        signal.signal(signal.SIGTERM, self._cleanup)
        signal.signal(signal.SIGINT, self._cleanup)
        self._log_event("listening", {"sock": self.sock_path})

    def _cleanup(self, *_):
        for p in (self.sock_path, self.reg_file, self.key_file):
            if p:
                try:
                    os.unlink(p)
                except FileNotFoundError:
                    pass
        sys.exit(0)

    # ---- inbox persistence ----
    def _append(self, record: dict):
        record["_ts"] = time.time()
        with open(self.inbox, "a") as f:
            f.write(json.dumps(record) + "\n")

    def _log_event(self, kind: str, extra: dict):
        self._append({"kind": kind, **extra})

    # ---- serving ----
    def serve(self):
        while True:
            conn, _ = self.srv.accept()
            try:
                self._handle(conn)
            except Exception as e:  # never let one bad client kill the inbox
                self._log_event("error", {"detail": str(e)})
            finally:
                conn.close()

    def _handle(self, conn: socket.socket):
        conn.settimeout(5)
        buf = b""
        authed = None  # None=unseen, "peer"/"child"=classified
        while True:
            chunk = conn.recv(4096)
            if not chunk:
                break
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if not line.strip():
                    if self.require_auth and authed is None:
                        return  # blank line before auth -> drop (parity with binary)
                    continue
                try:
                    e = json.loads(line)
                except Exception:
                    if self.require_auth and authed is None:
                        return
                    self._log_event("unparseable", {"raw": line[:200].decode("utf-8", "replace")})
                    continue
                t = e.get("type")
                if t == "auth":
                    tok = e.get("token")
                    if tok == self.peer_token:
                        authed = "peer"
                    elif tok == self.child_token:
                        authed = "child"
                    else:
                        return  # bad token -> drop
                    continue
                if self.require_auth and authed is None:
                    return  # first real frame before auth -> drop
                self._dispatch(e, origin=authed or "peer")

    def _dispatch(self, e: dict, origin: str):
        t = e.get("type")
        if t == "user":
            content = (e.get("message") or {}).get("content")
            rec = {"kind": "message", "origin": origin, "from": e.get("from"),
                   "msg_id": e.get("msg_id"), "priority": e.get("priority"),
                   "content": content}
            self._append(rec)
            # ack peers with a delivery receipt so their send round-trips
            if e.get("from") and e.get("msg_id"):
                target = P.parse_addr(e["from"])
                if target:
                    try:
                        P.send_lines(target, [P.receipt_envelope(
                            P.uds_addr(self.sock_path), e["msg_id"], "delivered",
                            f"Received by cc-peer agent {self.name!r}.")])
                    except Exception as ex:
                        self._log_event("receipt_failed", {"detail": str(ex)})
        elif t == "control":
            self._append({"kind": "control", "action": e.get("action"),
                          "status": e.get("status"), "orig_msg_id": e.get("orig_msg_id"),
                          "from": e.get("from")})
        else:
            self._log_event("unknown", {"type": t})


def main(argv=None):
    ap = argparse.ArgumentParser(prog="cc_peer.worker")
    ap.add_argument("--name", required=True)
    ap.add_argument("--state", required=True)
    ap.add_argument("--require-auth", action="store_true")
    a = ap.parse_args(argv)
    w = Worker(a.name, a.state, a.require_auth)
    w.start()
    w.serve()


if __name__ == "__main__":
    main()
