# cc-peer (Rust / tokio)

Rust port of cc-peer: a **daemon + stateless CLI** for Claude Code's
cross-session messaging bus. Speaks the `uds-messaging` wire protocol directly,
so its agents are discoverable (`ListAgents`) and addressable (`SendMessage`) by
real Claude sessions on the same machine.

## Build

```bash
cargo build            # produces target/debug/{cc-peer, cc-peer-worker}
```

## Use

```bash
BIN=./target/debug/cc-peer
$BIN up                                  # auto-starts a detached daemon
$BIN add alpha                           # spawn an agent inbox (open)
$BIN add secure --auth                   # inbox that requires a peerToken
$BIN list                                # agents + peers (peers show cwd, which ListAgents hides)
$BIN send --as alpha secure "hi"         # send as an agent (name / pid / socket path)
$BIN send --as alpha secure "hi" --auth  # authenticate with the target's peerToken
$BIN send --as alpha mike-02 "hi" --wrap # render as <cross-session-message>
$BIN tail alpha                          # what alpha received (messages + receipts)
$BIN rm alpha
$BIN down                                # stop daemon + all agents
```

## Layout

- `src/protocol.rs` — wire protocol: `uds:` address codec, envelope builders,
  `peerToken` key files, `~/.claude/sessions` registry (typed `Registration`),
  NDJSON send with optional auth, `pid_alive` via `libc::kill`.
- `src/bin/worker.rs` — one async process per agent inbox (bind, register,
  publish token, persist to `inbox.jsonl`, receipts, token-auth, SIGTERM cleanup).
- `src/daemon.rs` — supervisor + control socket; spawns/kills workers, sends on an
  agent's behalf, sweeps its own orphaned registry entries + dead agent dirs on start.
- `src/bin/cc-peer.rs` — stateless CLI (auto-starts the daemon; internal
  `daemon` subcommand runs the serve loop).

## Notes

- Same-user, same-machine only. The OS user account is the trust boundary
  (`0700`/`0600`); token auth is enforced on Windows and optional (but functional)
  on macOS/Linux.
- v0.1 parity with the Python prototype, plus a self-scoped startup sweeper.
  Not yet: `tail -f` streaming, receive-side hold/approval handling, `clap`.
