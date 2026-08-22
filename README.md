# cc-peer

A **daemon + stateless CLI** for Claude Code's cross-session messaging bus.

`cc-peer` lets you run one or more long-lived **agent inboxes** that are
discoverable and addressable by real Claude Code sessions on the same machine —
they show up in `ListAgents` and can be reached with `SendMessage`, just like any
other session. You drive everything through a small stateless CLI that talks to a
supervising daemon.

It speaks Claude Code's `uds-messaging` wire protocol directly (reverse-engineered
from the `claude` binary), so no Claude internals are imported or patched.

> **The protocol itself** is documented in [`docs/PROTOCOL.md`](docs/PROTOCOL.md).
> This top-level README covers the original **Python** prototype; the actively
> developed **Rust/tokio** port lives in [`rust/`](rust/) (see its README).

> Same-user, same-machine tooling. Every socket, registry entry, and token lives
> under your own UID (`0700`/`0600`); the OS user account is the trust boundary.

## How it works

```
        cc-peer CLI  ──JSON──▶  daemon  ──spawns──▶  worker (agent "alpha")
        (stateless)            (control.sock)         └─ /tmp/cc-socks/<pid>.sock
                                                       └─ ~/.claude/sessions/<pid>.json   (discovery)
                                                       └─ ~/.claude/sessions/<pid>.<hash>.key  (peerToken, 0600)
                                                       └─ ~/.cc-peer/agents/alpha/inbox.jsonl   (received msgs)
```

- **daemon** (`cc_peer.daemon`) — control plane. Supervises one **worker process
  per agent**, exposes a control socket (`~/.cc-peer/control.sock`), and sends on
  an agent's behalf so replies/receipts route back to that agent's inbox.
- **worker** (`cc_peer.worker`) — one process = one addressable inbox. Binds its
  socket, registers for discovery, publishes its `peerToken`, persists every
  inbound message to `inbox.jsonl`, and returns delivery receipts.
- **CLI** (`cc_peer.cli`) — stateless; auto-starts the daemon.

Each agent is a separate process with a real PID, so it's individually
discoverable and passes Claude's liveness checks.

## Usage

```bash
alias cc-peer='python3 /Users/mike/code/cc-peer/bin/cc-peer'

cc-peer up                                   # start the daemon
cc-peer add alpha                            # spawn an agent inbox (open)
cc-peer add secure --auth                    # inbox that requires a peerToken
cc-peer list                                 # our agents + everything on the bus

# send AS an agent to any peer (name / pid / socket path)
cc-peer send --as alpha mike-02 "ping from alpha"
cc-peer send --as alpha 46616 "by pid"       --wrap   # render as <cross-session-message>
cc-peer send --as alpha /tmp/cc-socks/x.sock "by path" --auth  # authenticate w/ target token

cc-peer tail alpha                           # what alpha has received (msgs + receipts)
cc-peer rm alpha
cc-peer down                                  # stop daemon + all agents
```

## Token auth

Each inbox mints a `peerToken` and a `childToken` (16 random bytes each). A sender
authenticates by making the first line `{"type":"auth","token":"…"}`; the receiver
classifies it as **peer** (`peerToken`) or **child** (`childToken`). Auth is
*required* only on Windows; on macOS/Linux the `0700`/`0600` filesystem perms are
the boundary and unauthenticated frames are accepted — but `--auth` still works
and correctly classifies the sender. `--auth` on send reads the target's published
`peerToken` from its key file and presents it.

## Status

v0.1 — working core (daemon, workers, CLI, discovery, receipts, optional token
auth). This Python prototype covers the essentials; the [`rust/`](rust/) port
carries the further work (blocking/streaming receive, persistence, singleton
daemon, `clap` CLI).

## License

[MIT](LICENSE). Unofficial and not affiliated with Anthropic — cc-peer is an
independent implementation of a protocol reverse-engineered from the `claude`
binary (see [`docs/PROTOCOL.md`](docs/PROTOCOL.md)).
