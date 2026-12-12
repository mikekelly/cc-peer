# cc-peer

A command-line way into Claude Code's cross-session messaging, for agents and
scripts that don't have Claude's built-in `ListAgents` / `SendMessage` tools
(Codex, Antigravity, shell scripts, cron jobs, a Claude subagent that wants its
own reply address).

`cc-peer` runs small **agent inboxes** that real Claude Code sessions on the same
machine see in `ListAgents` and can message with `SendMessage`, and lets you list
live sessions and send to them by name.

> **Unofficial, built on internals.** Claude Code has no documented CLI for sending
> a message to another session. `claude agents --json` is the supported way to
> *list* sessions, but delivery only exists inside Claude Code. cc-peer speaks the
> same local socket protocol the `claude` binary uses (see
> [`docs/PROTOCOL.md`](docs/PROTOCOL.md) for what it relies on and the version it
> was checked against). A Claude Code update can change that protocol; when it
> does, cc-peer should fail with an error rather than silently drop messages, and
> the e2e tests plus a manual send to a test session are the way to recheck it.
> Not affiliated with Anthropic.

## Install

Needs a Rust toolchain (`rustup`).

```bash
git clone https://github.com/mikekelly/cc-peer && cd cc-peer
cargo install --locked --path rust --root ~/.local   # installs cc-peer + cc-peer-worker into ~/.local/bin
```

Both binaries must sit in the same directory (the daemon starts the worker from
next to itself).

## Use

```bash
cc-peer list                                   # live Claude sessions (+ our inboxes); --json for scripts
cc-peer add me                                 # start an inbox called "me" (the daemon starts on demand)
cc-peer send --as me "build coordinator" "build is green" --mode bypass
cc-peer recv me --wait --timeout 300           # block for the next message, as one JSON line
cc-peer stop me                                # stop the inbox, keep its history (`add me` resumes)
cc-peer rm me                                  # stop and delete its history
cc-peer down                                   # stop the daemon and all inboxes
```

The target of `send` can be a session **name** (as `list` / `ListAgents` show it),
a **pid**, a **session id** (or a unique prefix of at least 6 characters), a
socket path, or a `uds:` reply address taken from a received message's `from`.
Names must match exactly one live session; otherwise `send` fails and asks for a
pid or session id. Sessions whose process has exited are never targeted
(`list --all` shows them).

### Permission mode: `--mode`

Every Claude Code session gates incoming peer messages by **permission-mode
parity**. A message whose sender declares the same mode class as the receiver is
delivered straight to its Claude. Otherwise the receiver holds it for its user to
approve or deny, and a held message may expire. The two classes are:

- `bypass` — the sender runs without permission prompts (for example a Claude
  session started with `--dangerously-skip-permissions`)
- `prompting` — the sender asks a human before acting

Pass `--mode` (or set `CC_PEER_MODE`) to **the mode you, the sending agent,
actually run in**. Without it, a receiver in bypass mode holds the message
until a human approves it, while a prompting receiver accepts it. The mode is
self-declared, like Claude's own; don't declare `bypass` just to get past a hold,
because the hold exists to stop one agent laundering actions through another.

### Receiving and replying

A message sent by a Claude session arrives wrapped in
`<cross-session-message from=… from-name=… from-mode=…>`. `recv` prints JSONL,
one object per line: `{from, from_name, from_mode, msg_id, content, ...}`, with
the wrapper removed (`--raw` keeps it). To reply, send to the message's `from`:

```bash
msg=$(cc-peer recv me --wait --timeout 300) || exit 1
cc-peer send --as me "$(jq -r .from <<<"$msg")" "got it" --mode bypass
```

- `recv me` — last `-n` messages (default 20); `--all` for full history
- `recv me --after <msg_id>` — everything after a cursor (an unknown cursor yields nothing)
- `recv me --wait [--timeout S]` — block for the next message; exit 1 on timeout
- `recv me --follow` — stream messages as they arrive (`tail -f`)
- `--kind message|control|all`, `--pretty` for humans

`send --wait-for-response --timeout S` sends, then blocks for the next message
from that peer and prints it. It exits 1 on timeout, and exits 2 as soon as the
receiver reports that the message was denied, expired, refused or dropped.

### Delivery receipts

A Claude session sends status receipts back to the sending inbox. They are stored
as `kind: "control"` records (`recv me --kind control`), with `status` set to
`held`, `delivered` (a held message was approved), `denied`, `expired`, `refused`
or `dropped`, and `orig_msg_id` set to the `msg_id` that `send` printed. A
message that is accepted straight away produces no receipt. cc-peer never acks,
holds or denies on its own; a consumer that wants to can send receipts with
`cc-peer receipt --as me <reply-addr> <msg_id> --status held|delivered|denied|expired`.

## How it works

```
cc-peer CLI ──▶ daemon (~/.cc-peer/control.sock) ──▶ worker "me" (one process per inbox)
                                                      ├─ $XDG_RUNTIME_DIR/cc-socks/<pid>.sock   inbox socket
                                                      ├─ ~/.claude/sessions/<pid>.json          discovery record
                                                      ├─ ~/.claude/sessions/<pid>.<hash>.key    peerToken (0600)
                                                      ├─ ~/.cc-peer/agents/me/inbox.jsonl       received frames
                                                      └─ ~/.cc-peer/agents/me/ctl.sock          send requests
```

- Each **worker** registers like a Claude session would, with the same
  `procStart` liveness token, so Claude lists it. It writes every inbound frame
  to `inbox.jsonl` and **makes its agent's outgoing connections itself**. Claude
  only sends receipts to an address whose listening process is the one that
  connected to it.
- The **daemon** supervises workers and exits after `CC_PEER_IDLE_SECS`
  (default 300) with none running. `list`, `status` and `recv` read files
  directly and never start it.
- Sends authenticate with the target's published `peerToken` whenever it has one,
  as Claude sessions do (`--no-auth` turns this off).
- `CC_PEER_HOME` (default `~/.cc-peer`) relocates cc-peer's own state. Same user,
  same machine only: the OS account is the trust boundary (`0700` / `0600`).

## Develop

```bash
cd rust && cargo test      # unit tests + e2e tests in an isolated HOME / XDG_RUNTIME_DIR
```

The e2e tests exercise cc-peer against itself. To check compatibility with a new
Claude Code release, start a throwaway session (`claude -n cc-peer-test` in tmux),
then run `cc-peer list` and compare with `claude agents --json`. Send it one
message with `--mode` matching its permission mode and one without, check that
the first is delivered and the second held (with a `held` receipt in
`recv --kind control`), and use `SendMessage` from a Claude session to reach
your inbox.

## License

[MIT](LICENSE).
