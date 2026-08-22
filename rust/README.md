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
$BIN send --as alpha secure "hi"         # send as an agent (name / pid / socket path / uds: addr)
$BIN send --as alpha secure "hi" --auth  # authenticate with the target's peerToken
$BIN send --as alpha mike-02 "hi" --wrap # render as <cross-session-message>
$BIN send --as alpha bob "q?" --wait-for-response --timeout 30   # block for a reply (see below)
$BIN stop alpha                          # stop the worker, KEEP its inbox history
$BIN add alpha                           # resume it — inbox.jsonl continues appending
$BIN rm alpha                            # stop AND purge history
$BIN tail alpha                          # human view of what alpha received
# agent-facing receive (JSONL on stdout; reads the inbox file directly):
$BIN recv alpha                          # last N messages
$BIN recv alpha --all                    # full history
$BIN recv alpha --wait --timeout 30      # block until the next message arrives
$BIN recv alpha --after <msg_id> --wait  # block for the next message after a cursor
# consumer-driven acknowledgement (policy lives in the consumer, not cc-peer):
$BIN receipt --as bob uds:/tmp/cc-socks/NNN.sock <msg_id> --status held --reason "queued"
$BIN receipt --as bob uds:/tmp/cc-socks/NNN.sock <msg_id> --status delivered
$BIN rm alpha
$BIN down                                # stop daemon + all agents
```

## Layout

- `src/protocol.rs` — wire protocol: `uds:` address codec, envelope builders,
  `peerToken` key files, `~/.claude/sessions` registry (typed `Registration`),
  NDJSON send with optional auth, `pid_alive` via `libc::kill`.
- `src/bin/worker.rs` — one async process per agent inbox (bind, register,
  publish token, persist to `inbox.jsonl`, classify origin peer/child, token-auth,
  SIGTERM cleanup). **Pure transport: it never acks, holds, or denies on its own.**
- `src/daemon.rs` — supervisor + control socket; spawns/kills workers, sends on an
  agent's behalf, sweeps its own orphaned registry entries + dead agent dirs on start.
  Singleton via a `flock`'d `~/.cc-peer/daemon.lock` (auto-released on death — no
  stale locks), and logs to `~/.cc-peer/daemon.log`. The CLI auto-starts it,
  detached (`setsid` + null stdin), on the first command that needs it, and it
  **auto-exits when its last agent is removed**. Read-only commands (`list`,
  `status`, `recv`) read files directly and never spawn a daemon.
- `src/bin/cc-peer.rs` — stateless CLI (auto-starts the daemon; internal
  `daemon` subcommand runs the serve loop).

## Receiving (for AI agents)

`recv` is the agent-facing read. It prints **JSONL** (one message object per line:
`{from, msg_id, content, origin, priority, _ts, ...}`) and reads the append-only
`inbox.jsonl` **directly**, so a blocking wait never ties up the daemon.

- `recv <agent>` — last `-n` messages (default 20)
- `recv <agent> --all` — full history (retained for the agent's lifetime)
- `recv <agent> --after <msg_id>` — everything after a cursor (incremental polling);
  an unknown cursor yields nothing rather than dumping history
- `recv <agent> --wait [--timeout S]` — block until a new message arrives, print it,
  exit `0`; on timeout, print nothing and exit `1`
- `recv <agent> --follow` (`-f`) — stream messages continuously as they arrive
  (`tail -f`), until interrupted. Combine with `--all` (history then stream) or
  `--after <id>` (from a cursor then stream); default streams only new messages
- `recv <agent> --after <msg_id> --wait` — block for the next message after a cursor
- `--kind message|control|all` (default `message`), `--pretty` for a human view
- **Unwrapped by default**: when a message comes from a real Claude session it
  arrives wrapped in `<cross-session-message …>`. `recv` replaces `content` with the
  inner text and lifts `from_name` / `from_mode` into fields (`wrapped: true`). Pass
  `--raw` to keep the original envelope. The on-disk log is always the raw form.

Typical agent loop:

```bash
cc-peer send --as me bob "question"
msg=$(cc-peer recv me --wait --timeout 60)      # blocks for the reply, one JSON line
id=$(jq -r .msg_id <<<"$msg")
cc-peer recv me --after "$id" --wait            # wait for the next one
```

### Synchronous request/reply

`send --wait-for-response` folds the send + wait into one call: it sends, then
blocks for the **next message from the peer you messaged**, and prints that reply
(same JSONL/unwrap rules as `recv`). Exit `0` with the reply, or `1` on timeout.

```bash
reply=$(cc-peer send --as me bob "what's the status of PR 42?" --wait-for-response --timeout 30)
jq -r .content <<<"$reply"      # "PR 42 is approved and merged"
```

Caveats (by design): a reply is a fresh message, not a correlated response — so
this waits for the *next* message from that peer, not a specific one. Interim
`held` receipts are `kind=control` and are skipped. A reply is never guaranteed;
that's what `--timeout` is for. The inbox position is snapshotted *before* sending,
so a fast reply is never missed.

## Mechanism, not policy

cc-peer is **transport**. A worker delivers a message to its inbox and classifies
the sender (peer vs child) — nothing more. Whether to acknowledge, hold for
approval, deny, or expire a message is the **consuming agent's policy**, not
cc-peer's. The consumer tails the inbox, applies whatever rules it wants (auto-ack,
ask a human, replicate Claude's permission-mode gate…), and emits the matching
receipt itself:

```
cc-peer receipt --as <agent> <reply-addr> <msg_id> --status held|delivered|denied|expired [--reason ...]
```

The `reply-addr` is the `from` field the consumer read out of its inbox (a `uds:`
address). This keeps cc-peer free of any built-in approval state machine.

## Notes

- Same-user, same-machine only. The OS user account is the trust boundary
  (`0700`/`0600`); token auth is enforced on Windows and optional (but functional)
  on macOS/Linux.
- **Inbox persistence:** an agent's `inbox.jsonl` survives `stop` and daemon
  restarts; `add`ing the same name resumes and keeps appending. `rm` purges it.
- **Idle auto-exit:** with no *live* agents, the daemon exits after
  `CC_PEER_IDLE_SECS` (default 300; 0 disables). Stopped agents keep their history
  without holding the daemon open.
- v0.1 parity with the Python prototype, a `clap` CLI (`--help`/`--version`), a
  self-scoped startup sweeper, the consumer-driven `receipt` primitive, and
  `recv --follow` (`tail -f`) streaming.
