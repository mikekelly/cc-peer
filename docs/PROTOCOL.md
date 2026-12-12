# Claude Code cross-session messaging protocol

How Claude Code sessions on one machine discover each other and exchange messages
(`ListAgents` / `SendMessage`, and the delivery notices you see). Reconstructed by
reverse-engineering the `claude` binary and observing live behavior.

> **Status:** unofficial, reverse-engineered. First observed on Claude Code
> 2.1.234 / 2.1.235 (macOS, August 2026); rechecked against **2.1.330 / 2.1.337
> on Linux, December 2026** (see "Changes since 2.1.235" below). Field names are
> taken from the binary; where a behavior is inferred from observation rather than
> confirmed in code it is marked _(inferred)_. None of this is a documented
> interface. The only supported scripting surface nearby is `claude agents --json`
> (lists live sessions; no socket path, no send). `cc-peer` (this repo) is an
> independent implementation of the protocol.

## Changes since 2.1.235 (what broke cc-peer 0.1)

| Change | Effect on a third-party peer |
|---|---|
| `procStart` on Linux is the `starttime` field of `/proc/<pid>/stat` (clock ticks), not `ps -o lstart` text; `ps` is still used on macOS | an entry with the wrong format fails the PID-reuse check, so `ListAgents` / `claude agents` hide it and Claude sessions can't send to it |
| `msg_id` must be a UUID | `cc-msg-<hex>` ids are dropped from the message origin, so receipts can't be correlated |
| `from-mode` must be `bypass` or `prompting`, and the wrapper must rebuild byte for byte | `from-mode="default"` invalidates the whole wrapper, so the message counts as unattributed and unmoded |
| Receiving sessions hold any message whose sender's mode class differs from their own, or that asserts none while they run in bypass mode | messages sent without a matching `from-mode` wait for the receiving user's approval |
| Receipts are sent only to a `from` socket whose listener is the PID that connected (`SO_PEERCRED`) | a daemon that connects on behalf of a separate inbox process never gets receipts |
| New registry fields `peerFeatures`, `pidDomain`, `hostSessionId`, `bridgeSessionId`; key files also carry `pidDomain`; new control actions `notify_when_idle`, `peer_idle_notice`, `yield_artifact_replies`, …; receipt statuses `refused` (`expired` + `status_detail: "refused"`) and `dropped` | optional; a peer that ignores them still works |

---

## 1. Mental model

There is **no central registry service and no message broker in the common path.**
"The bus" is a convention built from ordinary filesystem primitives that every
participant uses independently:

| Layer | Location | Role |
|---|---|---|
| **Discovery** | `~/.claude/sessions/<pid>.json` | each session advertises itself in its own file |
| **Delivery** | `$XDG_RUNTIME_DIR/cc-socks/<pid>.sock` (or `/tmp/cc-socks/…`) | each session binds its own listening Unix socket = its inbox |
| **Auth** | `~/.claude/sessions/<pid>.<hash>.key` | a per-inbox bearer token, `0600` |

Discovery is `readdir` + JSON parse; delivery is a direct `connect()` to the
target's socket and a line of JSON. It's a **mesh of point-to-point Unix sockets
discovered through a shared directory**, not a hub.

A **daemon** (`claude daemon run`) also exists, but it is *not* the registry and
*not* in the direct live→live path. It adds the things passive files can't: waking
a session that isn't currently listening, and the hold-for-approval policy. Remove
it and two live sessions can still find and message each other.

The trust boundary throughout is the **OS user account**, enforced by filesystem
permissions (`0700` dirs, `0600` sockets and key files).

---

## 2. Discovery — the session registry

Each session writes `~/.claude/sessions/<pid>.json` (world-readable) on startup and
removes it on clean exit. A reader enumerates the directory and parses each file.

```json
{
  "pid": 46616,
  "sessionId": "53955d6d-dc04-491e-aff2-475bcbb5bf3b",
  "cwd": "/Users/mike",
  "startedAt": 1787133538260,
  "procStart": "Wed Aug 19 09:58:56 2026",   // Linux: "110879828" (/proc starttime)
  "version": "2.1.235",
  "peerProtocol": 1,
  "peerFeatures": ["notify_idle", "reply_across_default_dirs", "artifact_yield"],
  "pidDomain": "linux:<machine-id>:pid:[<pid-ns inode>]",
  "kind": "interactive",           // interactive | bg
  "entrypoint": "cli",             // cli | claude-desktop
  "messagingSocketPath": "/tmp/cc-socks/46616.sock",
  "name": "mike-02",
  "nameSource": "derived",
  "nameSince": 1787133538260,
  "status": "busy",                // busy | idle; absent until first set
  "updatedAt": 1787134236721,
  "statusUpdatedAt": 1787134220682,
  "parkedJobId": "42de0f49"        // or "jobId" for background jobs
}
```

Only `pid` and `messagingSocketPath` are strictly required to address a peer;
several fields (`status`, `updatedAt`, `nameSource`, …) are absent until first set,
so a robust reader must treat them as optional.

**Liveness is derived at read time, not maintained by a heartbeat.** For each entry
a reader checks:

1. **PID alive?** — `kill(pid, 0)`.
2. **`procStart` still matches?** — compares the stored process start token against
   the live one: on Linux the `starttime` field (22) of `/proc/<pid>/stat`; on macOS
   `ps -o lstart= -p <pid>` (C locale, UTC). This is a **PID-reuse guard**: if a session crashed and
   the PID was recycled, the start-times differ and the stale entry is ignored.

There is no TTL and no lease renewal — a session is "present" exactly while it runs
with the PID + start-time it registered. Entries from hard-killed sessions linger as
dead files that readers skip; the code sweeps dead-PID key files opportunistically.

> `ListAgents` surfaces only a subset of this (`name`, a short ref derived from
> `sessionId`, `kind`, `status`, age). `cwd`, `version`, `entrypoint`, etc. are in
> the file but not exposed by that tool.

---

## 3. Delivery — the socket namespace

Each session binds one listening `AF_UNIX`/`SOCK_STREAM` socket:

```
$XDG_RUNTIME_DIR/cc-socks/<pid>.sock     # or /tmp/cc-socks/<pid>.sock
```

- socket mode `0600`, directory mode `0700`, both owned by the user.
- If the path would exceed the ~104-byte `sun_path` limit, it falls back to
  `<tmp>/cc-socks-<uid>/<pid>.sock`.
- The binary hardens the directory before use: it refuses the path if any component
  is a symlink, is owned by another user, or is world/group-writable without the
  sticky bit. This is what makes the filesystem a real trust boundary.

To send, a peer reads the target's `messagingSocketPath` from the registry and
`connect()`s straight to it. Nothing mediates a live→live send.

---

## 4. Authentication — per-inbox tokens

At startup each inbox mints **two** 16-byte hex tokens:

- **`peerToken`** — published in `~/.claude/sessions/<pid>.<hash>.key` (mode `0600`),
  where `<hash> = sha256(realpath(socketPath))`. File contents:
  `{"peerToken":"…","procStart":"…"}`.
- **`childToken`** — *not* written to disk; exported to child processes via the env
  var `CLAUDE_CODE_MESSAGING_TOKEN`.

A sender authenticates by making the **first line** on the connection an auth frame
(below). The receiver compares the token with a constant-time equality and
**classifies the connection**:

- matches `peerToken` → origin **`peer`** (a separate session)
- matches `childToken` → origin **`child`** (a subprocess of this session)
- matches neither → connection closed

**Enforcement is platform-dependent:** `authRequired = requireAuth ?? isWindows()`.
On macOS/Linux auth is **optional** — unauthenticated frames are accepted, because
the `0700`/`0600` same-UID filesystem permissions are already the boundary. On
Windows (named pipes, weaker ACL semantics) it is **required**.

The token is therefore a **bearer capability + a peer/child classifier**, not proof
of identity. It adds nothing against *other* users (who can neither read it nor
connect); its real jobs are Windows portability and the peer/child distinction that
drives the approval gate (§6).

---

## 5. Wire format

Newline-delimited JSON (NDJSON) over the Unix socket. One JSON object per line;
the receiver parses line by line.

### 5.1 Auth frame (optional on Unix, first line if present)

```json
{"type":"auth","token":"<hex>"}
```

### 5.2 User message

```json
{
  "type": "user",
  "message": { "role": "user", "content": "<text or wrapper>" },
  "from": "uds:/tmp/cc-socks/47694.sock",
  "priority": "next",                 // now | next | later
  "msgV": 1,
  "msg_id": "<uuid v4>"
}
```

- **`from`** is the sender's reply address (§5.4). Top-level, sibling of `message`.
- **`msg_id`** is a v4 UUID (older builds used `cc-msg-` + 32 hex, which current
  receivers no longer correlate); every frame carries `msgV: 1` + a fresh id.
- `priority` maps to how the receiver injects the message.

### 5.3 The `<cross-session-message>` wrapper

When a real Claude session sends, `content` is not bare text — the sender's harness
wraps it so the receiving model renders it natively and can attribute it:

```
<cross-session-message from="uds:/tmp/cc-socks/47694.sock"
                       from-name="ListAgents output"
                       from-mode="bypass">
the actual message text
</cross-session-message>
```

- `from` — reply address (same as the envelope `from`)
- `from-name` — the sender's human-readable session name
- `from-mode` — the sender's permission-mode class, `bypass` or `prompting`; this
  drives the receiver's hold decision (§6)

The receiver parses the wrapper with a strict pattern — attributes in the order
`from`, `from-session`, `hop-chain`, `from-name`, `from-mode`, `from-plugin`, each
optional, then `>\n`, the body, `\n</cross-session-message>` — and rebuilds it from
the parsed parts; if the rebuild differs, the wrapper is ignored and the message
is treated as unattributed with no mode. `from-name` may not contain `"`, `<`, `>`
or line breaks. Nested tags in the body are escaped (`<\/agent-message>`).

These attributes are **written into the message text by the sender**, so they are
self-asserted (see §8). Claude sessions also send `from-session` (their host
session id) and, for subagents, an inner `<agent-message from="…">` wrapper.

### 5.4 Reply-address codec (`uds:`)

```
addr  = "uds:" + percent_encode(socketPath)     # e.g. uds:/tmp/cc-socks/47694.sock
```

Only characters outside `[A-Za-z0-9:_/.\-]` are percent-encoded, so a normal socket
path is unescaped. A receiver validates a reply address before using it: it must
begin with `uds:` and resolve to a `.sock` path **in the same socket directory** —
you can't point a reply at an arbitrary file.

### 5.5 Control frames — receipts

```json
{
  "type": "control",
  "action": "peer_message_status",
  "status": "held",                  // held | delivered | denied | expired
  "orig_msg_id": "<uuid>",           // the message this status is about
  "from": "uds:/tmp/cc-socks/…",
  "msgV": 1,
  "msg_id": "<uuid>"
}
```

(`action: "rename"` also exists, to update a session's advertised name.)

---

## 6. Semantics — sending, receipts, and the hold lifecycle

**Sending is fire-and-forget.** `SendMessage` returns success at *enqueue* time; it
never blocks on a reply. A message that isn't held produces **no receipt at all** —
it's simply injected into the recipient.

Receipts exist for **one** thing: the **hold-for-approval lifecycle**. A recipient's
permission mode may *hold* an incoming peer message pending the user's approval
("permission-mode parity", keyed off `from-mode`). The receiver classes its own
mode as `bypass` (bypass-permissions mode) or `prompting` (anything else), then:

- the sender asserts a `from-mode` → deliver if it equals the receiver's class, else hold;
- no `from-mode` → deliver if the receiver is `prompting`, hold if it is `bypass`;
- a `crossSessionInbound` setting (`accept` / `refuse` / hold) and an "always
  deliver" choice the user can make while reviewing override this.

When a message is held the sender receives a status lifecycle:

```
held  ──▶  delivered   (approved & released)
      └──▶  denied      (user declined)
      └──▶  expired      (approval timed out)
```

- `delivered` specifically means **"your held message was approved and released"**,
  not "your message arrived." (The "[Cross-session delivery notice] … approved and
  released" messages are this terminal receipt.)
- `orig_msg_id` correlates the receipt to the held message. The sender keeps a small
  outstanding-sends table to match them.
- Also `refused` (sent as `expired` with `status_detail: "refused"`) and `dropped`
  (with `drop_reason`, e.g. a full queue).
- The receiver sends receipts to the message's `from` address only if that
  address is in its own socket directory **and** the process listening there is the
  PID that connected to deliver the message (`SO_PEERCRED`). A third-party peer must
  therefore send from the same process that owns its inbox socket.

**Receipts land at the transport/harness layer, not directly in the model's
context.** _(inferred)_ The messaging subsystem correlates the receipt and then
decides whether to surface anything to the model. Observed behavior: the terminal
`delivered` notice is surfaced to the agent; an interim `held` is tracked without
interrupting.

**Waking non-listening targets.** _(inferred)_ A direct `connect()` only works if the
target is currently listening. To deliver to a parked/exited session, the **daemon**
resumes it — sessions are launched with `--resume=<sessionId>`, which is how a target
that wasn't listening receives a message.

---

## 7. The daemon

A per-user daemon runs as `claude daemon run --origin transient`, spawned on demand
by the first session and exiting when the last leaves.

- **Lock/identity:** `~/.claude/daemon.lock` — `{pid, version, jsonPath, logPath,
  startedAt, origin, spawnedBy:{label,cwd,pid}, …}`. Log at `~/.claude/daemon.log`.
- **Control socket:** `/tmp/cc-daemon-<uid>/<id>/control.sock`; it also holds live
  connections to each session's socket (a hub).
- **Roles:** discovery caching / event fan-out, waking/resuming targets (§6), and
  mediating the hold-for-approval policy.

It is a **hub layered on top of** the file+socket substrate — not the substrate
itself. Discovery's ground truth remains the registry files.

---

## 8. Security model

- **Boundary = the OS user.** Sockets and key files are `0600`; their directories
  `0700`; the socket-dir is refused if shared/foreign-owned. Another user is excluded
  by the kernel — they can neither read a token nor connect to a socket.
- **The token is a capability, not identity.** Within one UID everyone can read every
  token and connect to every socket, so the token adds no barrier there — it only
  classifies peer vs child and enables Windows.
- **Sender identity is self-asserted and spoofable within the UID.** `from`,
  `from-name`, and `from-mode` are just text the sender writes into the wrapper.
  Nothing signs a message. A same-user process can claim any name/mode.
- **The real anti-abuse control is the hold-for-approval gate** — a human approves a
  peer message before it reaches the session — plus the peer/child classification
  (a child bypasses; a peer is subject to the gate).

In short: cross-*user* isolation is enforced by the kernel; within a single user the
system is cooperative, and the human-in-the-loop hold is what governs unwanted
same-user peers — not cryptography.

---

## 9. Field & path quick reference

| Thing | Value |
|---|---|
| Registry entry | `~/.claude/sessions/<pid>.json` (world-readable) |
| Inbox socket | `$XDG_RUNTIME_DIR/cc-socks/<pid>.sock` or `/tmp/cc-socks/<pid>.sock` (`0600`) |
| Token key file | `~/.claude/sessions/<pid>.<sha256(realpath(sock))>.key` (`0600`) |
| Child token env | `CLAUDE_CODE_MESSAGING_TOKEN` |
| Daemon lock | `~/.claude/daemon.lock` |
| Daemon control sock | `/tmp/cc-daemon-<uid>/<id>/control.sock` |
| Message id | v4 UUID |
| Protocol versions | `peerProtocol: 1`, `msgV: 1` |
| Reply address | `uds:` + percent-encoded socket path |
| Receipt statuses | `held`, `delivered`, `denied`, `expired`, `refused`, `dropped` |
| `procStart` | Linux: `/proc/<pid>/stat` field 22; macOS: `ps -o lstart=` (C, UTC) |
| `from-mode` values | `bypass`, `prompting` |
| Supported listing | `claude agents --json` (pid, cwd, kind, sessionId, name, status) |
| Auth classes | `peer` (peerToken), `child` (childToken) |

## 10. Minimal example

Sending an unauthenticated message to a listening peer (macOS/Linux, where auth is
optional) is just the following. With no wrapper and no `from-mode`, a receiver in
bypass-permissions mode holds it for its user's approval (§6):

```sh
printf '%s\n' \
  '{"type":"user","message":{"role":"user","content":"hello"},"from":"uds:/tmp/cc-socks/1234.sock","msgV":1,"msg_id":"'"$(uuidgen)"'"}' \
  | socat - UNIX-CONNECT:/tmp/cc-socks/<target-pid>.sock
```

To be classified as a `peer`, prepend an auth line with the target's `peerToken`
read from its `.key` file:

```sh
{ printf '%s\n' '{"type":"auth","token":"<peerToken>"}';
  printf '%s\n' '{"type":"user", … }'; } | socat - UNIX-CONNECT:/tmp/cc-socks/<pid>.sock
```
