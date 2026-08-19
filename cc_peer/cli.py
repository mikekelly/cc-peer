"""
cc-peer stateless CLI. Talks to the daemon's control socket; auto-starts the
daemon if it isn't running.

  cc-peer up                          start the daemon
  cc-peer down                        stop the daemon (and all agents)
  cc-peer add   <name> [--auth]       spawn an agent inbox (--auth: require token)
  cc-peer rm    <name>                stop an agent
  cc-peer list                        show our agents + all discoverable peers
  cc-peer send  --as <agent> <to> <text> [--auth] [--wrap]
  cc-peer tail  <agent> [-n N]        show an agent's received messages
  cc-peer status
"""
from __future__ import annotations
import argparse
import json
import os
import socket
import subprocess
import sys
import time

from . import daemon as D


def _request(req: dict, timeout: float = 10.0) -> dict:
    c = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    c.settimeout(timeout)
    c.connect(D.CONTROL_SOCK)
    c.sendall((json.dumps(req) + "\n").encode())
    buf = b""
    while b"\n" not in buf:
        chunk = c.recv(65536)
        if not chunk:
            break
        buf += chunk
    c.close()
    return json.loads(buf.split(b"\n", 1)[0]) if buf.strip() else {}


def ensure_daemon():
    if D.running():
        return
    proc = subprocess.Popen([sys.executable, "-m", "cc_peer.daemon"],
                            cwd=os.path.dirname(os.path.dirname(__file__)),
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)
    for _ in range(40):
        if D.running():
            return
        time.sleep(0.05)
    raise SystemExit("daemon failed to start")


# ---- command handlers ----
def c_up(a):
    ensure_daemon()
    print(_request({"cmd": "status"}))

def c_down(a):
    if D.running():
        print(_request({"cmd": "shutdown"}))
    else:
        print("daemon not running")

def c_add(a):
    ensure_daemon()
    r = _request({"cmd": "add", "name": a.name, "require_auth": a.auth})
    print(json.dumps(r, indent=2))

def c_rm(a):
    ensure_daemon()
    print(json.dumps(_request({"cmd": "rm", "name": a.name}), indent=2))

def c_list(a):
    ensure_daemon()
    r = _request({"cmd": "list"})
    agents, peers = r.get("agents", {}), r.get("peers", [])
    print("== cc-peer agents ==")
    if not agents:
        print("  (none)")
    for name, m in agents.items():
        auth = "auth" if m.get("require_auth") else "open"
        print(f"  {name:<20} pid={m['pid']:<7} {auth:<5} {'alive' if m['alive'] else 'DEAD':<5} {m['sock']}")
    print("== other peers on the bus ==")
    for p in peers:
        print(f"  {str(p['name']):<26} pid={p['pid']:<7} {str(p.get('kind')):<11} "
              f"{str(p.get('status')):<7} {'alive' if p['alive'] else 'dead':<5} {p['sock']}")

def c_send(a):
    ensure_daemon()
    r = _request({"cmd": "send", "as": a.as_agent, "to": a.to, "text": a.text,
                  "priority": a.priority, "auth": a.auth, "wrap": a.wrap})
    print(json.dumps(r, indent=2))

def c_tail(a):
    ensure_daemon()
    r = _request({"cmd": "tail", "name": a.name, "n": a.n})
    for e in r.get("events", []):
        k = e.get("kind")
        if k == "message":
            print(f"[{e.get('origin')}] {e.get('from')}  msg_id={e.get('msg_id')}")
            print(f"    {e.get('content')!r}")
        elif k == "control":
            print(f"[control] {e.get('action')} status={e.get('status')} "
                  f"orig_msg_id={e.get('orig_msg_id')}")
        else:
            print(f"[{k}] {json.dumps({x: y for x, y in e.items() if not x.startswith('_')})}")

def c_status(a):
    ensure_daemon()
    print(json.dumps(_request({"cmd": "status"}), indent=2))


def build_parser():
    ap = argparse.ArgumentParser(prog="cc-peer")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("up").set_defaults(fn=c_up)
    sub.add_parser("down").set_defaults(fn=c_down)
    p = sub.add_parser("add"); p.add_argument("name"); p.add_argument("--auth", action="store_true"); p.set_defaults(fn=c_add)
    p = sub.add_parser("rm"); p.add_argument("name"); p.set_defaults(fn=c_rm)
    sub.add_parser("list").set_defaults(fn=c_list)
    p = sub.add_parser("send")
    p.add_argument("--as", dest="as_agent", required=True)
    p.add_argument("to"); p.add_argument("text")
    p.add_argument("--priority", default="next", choices=["now", "next", "later"])
    p.add_argument("--auth", action="store_true", help="authenticate with target's peerToken")
    p.add_argument("--wrap", action="store_true", help="wrap as <cross-session-message>")
    p.set_defaults(fn=c_send)
    p = sub.add_parser("tail"); p.add_argument("name"); p.add_argument("-n", type=int, default=20); p.set_defaults(fn=c_tail)
    sub.add_parser("status").set_defaults(fn=c_status)
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
