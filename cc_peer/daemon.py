"""
cc-peer daemon: supervises agent workers and exposes a control socket.

Control plane only — messages themselves flow directly over the cc-socks bus via
the workers. The daemon spawns/kills one worker process per agent, tracks them,
and sends on an agent's behalf (so replies/receipts route back to that worker).

Control socket: $CC_PEER_HOME/control.sock  (default ~/.cc-peer)
Wire: one JSON request per connection -> one JSON response.
"""
from __future__ import annotations
import json
import os
import signal
import socket
import subprocess
import sys
import time

from . import protocol as P

CC_PEER_HOME = os.environ.get("CC_PEER_HOME") or os.path.join(P.HOME, ".cc-peer")
CONTROL_SOCK = os.path.join(CC_PEER_HOME, "control.sock")
AGENTS_DIR = os.path.join(CC_PEER_HOME, "agents")


def _agent_state_dir(name: str) -> str:
    return os.path.join(AGENTS_DIR, name)


class Daemon:
    def __init__(self):
        os.makedirs(AGENTS_DIR, exist_ok=True)
        self.agents: dict[str, subprocess.Popen] = {}
        self._reap_stale()

    def _reap_stale(self):
        # adopt/clean any agent dirs left from a previous run
        for name in os.listdir(AGENTS_DIR):
            meta = self._meta(name)
            if meta and not P.pid_alive(meta.get("pid", -1)):
                self._forget(name)

    # ---- agent registry helpers ----
    def _meta(self, name: str) -> dict | None:
        try:
            with open(os.path.join(_agent_state_dir(name), "meta.json")) as f:
                return json.load(f)
        except Exception:
            return None

    def _forget(self, name: str):
        import shutil
        shutil.rmtree(_agent_state_dir(name), ignore_errors=True)
        self.agents.pop(name, None)

    # ---- commands ----
    def cmd_add(self, req):
        name = req["name"]
        if self._meta(name) and P.pid_alive(self._meta(name).get("pid", -1)):
            return {"ok": False, "error": f"agent {name!r} already running"}
        state = _agent_state_dir(name)
        os.makedirs(state, exist_ok=True)
        args = [sys.executable, "-m", "cc_peer.worker", "--name", name, "--state", state]
        if req.get("require_auth"):
            args.append("--require-auth")
        proc = subprocess.Popen(args, cwd=os.path.dirname(os.path.dirname(__file__)),
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.agents[name] = proc
        # wait briefly for the worker to publish meta.json
        for _ in range(50):
            m = self._meta(name)
            if m and m.get("pid"):
                return {"ok": True, "agent": {"name": name, "pid": m["pid"], "sock": m["sock"],
                                              "require_auth": m["require_auth"]}}
            time.sleep(0.05)
        return {"ok": False, "error": "worker did not come up"}

    def cmd_rm(self, req):
        name = req["name"]
        m = self._meta(name)
        if not m:
            return {"ok": False, "error": f"no agent {name!r}"}
        try:
            os.kill(m["pid"], signal.SIGTERM)
        except ProcessLookupError:
            pass
        for _ in range(40):
            if not P.pid_alive(m["pid"]):
                break
            time.sleep(0.05)
        self._forget(name)
        return {"ok": True}

    def cmd_list(self, req):
        mine = {}
        for name in sorted(os.listdir(AGENTS_DIR)):
            m = self._meta(name)
            if m:
                m = {**m, "alive": P.pid_alive(m.get("pid", -1))}
                m.pop("peerToken", None); m.pop("childToken", None)
                mine[name] = m
        peers = []
        my_socks = {m["sock"] for m in mine.values()}
        for p in P.read_registry():
            if p.get("messagingSocketPath") in my_socks:
                continue
            peers.append({"name": p.get("name"), "pid": p.get("pid"),
                          "kind": p.get("kind"), "status": p.get("status"),
                          "alive": p.get("_alive"), "sock": p.get("messagingSocketPath")})
        return {"ok": True, "agents": mine, "peers": peers}

    def cmd_send(self, req):
        as_name = req.get("as")
        m = self._meta(as_name)
        if not m:
            return {"ok": False, "error": f"no agent {as_name!r} to send as"}
        target = self._resolve(req["to"])
        if not target:
            return {"ok": False, "error": f"cannot resolve target {req['to']!r}"}
        env = P.user_envelope(req["text"], P.uds_addr(m["sock"]),
                              priority=req.get("priority", "next"),
                              from_name=as_name if req.get("wrap") else None,
                              from_mode="default" if req.get("wrap") else None)
        token = None
        if req.get("auth"):
            token = P.read_peer_token(target)  # authenticate as a peer if we can read it
        try:
            P.send_lines(target, [env], token=token)
        except Exception as ex:
            return {"ok": False, "error": f"send failed: {ex}"}
        return {"ok": True, "msg_id": env["msg_id"], "to": target,
                "authenticated": token is not None}

    def cmd_tail(self, req):
        name = req["name"]
        state = _agent_state_dir(name)
        inbox = os.path.join(state, "inbox.jsonl")
        n = int(req.get("n", 20))
        out = []
        try:
            with open(inbox) as f:
                lines = f.readlines()[-n:]
            for ln in lines:
                try:
                    out.append(json.loads(ln))
                except Exception:
                    pass
        except FileNotFoundError:
            pass
        return {"ok": True, "events": out}

    def cmd_status(self, req):
        return {"ok": True, "pid": os.getpid(), "home": CC_PEER_HOME,
                "agents": len([n for n in os.listdir(AGENTS_DIR) if self._meta(n)])}

    def cmd_shutdown(self, req):
        for name in list(os.listdir(AGENTS_DIR)):
            m = self._meta(name)
            if m:
                try:
                    os.kill(m["pid"], signal.SIGTERM)
                except ProcessLookupError:
                    pass
        self._stop = True
        return {"ok": True}

    def _resolve(self, target: str) -> str | None:
        if target.startswith("/") and target.endswith(".sock"):
            return target
        if str(target).isdigit():
            return P.socket_path_for(int(target))
        # by name: check our agents first, then the global registry
        m = self._meta(target)
        if m:
            return m["sock"]
        for p in P.read_registry():
            if p.get("name") == target and p.get("_alive"):
                return p.get("messagingSocketPath")
        return None

    # ---- serve ----
    def serve(self):
        os.makedirs(CC_PEER_HOME, exist_ok=True)
        try:
            os.unlink(CONTROL_SOCK)
        except FileNotFoundError:
            pass
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(CONTROL_SOCK)
        os.chmod(CONTROL_SOCK, 0o600)
        srv.listen(16)
        self._stop = False
        handlers = {"add": self.cmd_add, "rm": self.cmd_rm, "list": self.cmd_list,
                    "send": self.cmd_send, "tail": self.cmd_tail, "status": self.cmd_status,
                    "shutdown": self.cmd_shutdown}
        while not self._stop:
            conn, _ = srv.accept()
            try:
                conn.settimeout(5)
                buf = b""
                while b"\n" not in buf:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    buf += chunk
                req = json.loads(buf.split(b"\n", 1)[0]) if buf.strip() else {}
                fn = handlers.get(req.get("cmd"))
                resp = fn(req) if fn else {"ok": False, "error": f"unknown cmd {req.get('cmd')!r}"}
            except Exception as ex:
                resp = {"ok": False, "error": str(ex)}
            try:
                conn.sendall((json.dumps(resp) + "\n").encode())
            except Exception:
                pass
            conn.close()
        try:
            os.unlink(CONTROL_SOCK)
        except FileNotFoundError:
            pass


def running() -> bool:
    if not os.path.exists(CONTROL_SOCK):
        return False
    try:
        c = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        c.settimeout(1)
        c.connect(CONTROL_SOCK)
        c.close()
        return True
    except OSError:
        return False


def main(argv=None):
    Daemon().serve()


if __name__ == "__main__":
    main()
