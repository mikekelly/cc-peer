//! End-to-end: two cc-peer agents talk over the real socket protocol in an
//! isolated HOME / XDG_RUNTIME_DIR, so no live Claude session is touched.

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Env {
    root: PathBuf,
}

impl Env {
    fn new(tag: &str) -> Env {
        let root = std::env::temp_dir().join(format!("ccp-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("run")).unwrap();
        std::fs::create_dir_all(root.join("home")).unwrap();
        Env { root }
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_cc-peer"))
            .args(args)
            .env("HOME", self.root.join("home"))
            .env("XDG_RUNTIME_DIR", self.root.join("run"))
            .env("CC_PEER_HOME", self.root.join("h"))
            .env("CC_PEER_IDLE_SECS", "5")
            .env_remove("CC_PEER_MODE")
            .output()
            .unwrap()
    }

    fn ok_json(&self, args: &[&str]) -> Value {
        let o = self.run(args);
        assert!(o.status.success(), "{args:?} failed: {}", String::from_utf8_lossy(&o.stderr));
        serde_json::from_slice(&o.stdout).unwrap_or_else(|_| panic!("{args:?}: {}", String::from_utf8_lossy(&o.stdout)))
    }

    fn inbox(&self, agent: &str) -> Vec<Value> {
        let p = self.root.join("h").join("agents").join(agent).join("inbox.jsonl");
        std::fs::read_to_string(p)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect()
    }

    fn wait_for(&self, agent: &str, pred: impl Fn(&Value) -> bool) -> Value {
        for _ in 0..100 {
            if let Some(e) = self.inbox(agent).into_iter().find(|e| pred(e)) {
                return e;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("nothing matching arrived in {agent}'s inbox: {:?}", self.inbox(agent));
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = self.run(&["down"]);
        std::thread::sleep(std::time::Duration::from_millis(200));
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn proc_starttime(pid: u64) -> String {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let rest = &stat[stat.rfind(')').unwrap() + 1..];
    rest.split_whitespace().nth(19).unwrap().to_string()
}

fn registration(env: &Env, pid: u64) -> Value {
    let p: &Path = &env.root.join("home/.claude/sessions").join(format!("{pid}.json"));
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

#[test]
fn agents_exchange_messages_and_receipts() {
    let env = Env::new("e2e");
    let alice = env.ok_json(&["add", "alice"]);
    let bob = env.ok_json(&["add", "bob"]);
    let bob_pid = bob["agent"]["pid"].as_u64().unwrap();

    // Registered the way Claude Code checks liveness (procStart = /proc starttime on Linux),
    // so ListAgents / `claude agents` show the inbox.
    let reg = registration(&env, bob_pid);
    assert_eq!(reg["name"], "bob");
    if cfg!(target_os = "linux") {
        assert_eq!(reg["procStart"].as_str().unwrap(), proc_starttime(bob_pid));
    }

    // Both agents are live peers on the bus.
    let listed = env.ok_json(&["list", "--json"]);
    assert_eq!(listed["agents"].as_object().unwrap().len(), 2);

    // alice -> bob, by name, with a declared permission mode.
    let sent = env.ok_json(&["send", "--as", "alice", "bob", "hello bob", "--mode", "bypass"]);
    let msg_id = sent["msg_id"].as_str().unwrap().to_string();
    assert_eq!(msg_id.len(), 36, "msg ids are UUIDs: {msg_id}");
    assert_eq!(sent["authenticated"], true);

    let got = env.wait_for("bob", |e| e["kind"] == "message");
    assert_eq!(got["msg_id"], msg_id.as_str());
    assert_eq!(got["authenticated"], true);
    let alice_addr = format!("uds:{}", alice["agent"]["sock"].as_str().unwrap());
    assert_eq!(got["from"], alice_addr.as_str());
    assert_eq!(
        got["content"],
        format!(
            "<cross-session-message from=\"{alice_addr}\" from-name=\"alice\" from-mode=\"bypass\">\nhello bob\n</cross-session-message>"
        )
    );

    // recv unwraps the envelope for agents.
    let o = env.run(&["recv", "bob"]);
    let line: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(line["content"], "hello bob");
    assert_eq!(line["from_name"], "alice");
    assert_eq!(line["from_mode"], "bypass");

    // A receipt from bob reaches alice, correlated by msg id.
    env.ok_json(&["receipt", "--as", "bob", &alice_addr, &msg_id, "--status", "held"]);
    let r = env.wait_for("alice", |e| e["kind"] == "control");
    assert_eq!(r["status"], "held");
    assert_eq!(r["orig_msg_id"], msg_id.as_str());

    // A reply is picked up by --wait-for-response.
    let env_ref = &env;
    let waiter = std::thread::scope(|s| {
        let h = s.spawn(|| env_ref.run(&["send", "--as", "alice", "bob", "ping", "--wait-for-response", "--timeout", "10"]));
        let ping = env_ref.wait_for("bob", |e| e["kind"] == "message" && e["content"].as_str().unwrap_or("").contains("\nping\n"));
        assert!(ping["content"].as_str().unwrap().contains("from-name=\"alice\">"), "no mode => no from-mode attr");
        env_ref.ok_json(&["send", "--as", "bob", &alice_addr, "pong", "--mode", "bypass"]);
        h.join().unwrap()
    });
    assert!(waiter.status.success(), "{}", String::from_utf8_lossy(&waiter.stderr));
    let reply: Value = serde_json::from_slice(&waiter.stdout).unwrap();
    assert_eq!(reply["content"], "pong");
}

#[test]
fn wait_for_response_stops_on_a_denial() {
    let env = Env::new("deny");
    env.ok_json(&["add", "alice"]);
    env.ok_json(&["add", "bob"]);
    let alice_sock = env.ok_json(&["list", "--json"])["agents"]["alice"]["sock"].as_str().unwrap().to_string();
    let env_ref = &env;
    let out = std::thread::scope(|s| {
        let h = s.spawn(|| env_ref.run(&["send", "--as", "alice", "bob", "may I?", "--wait-for-response", "--timeout", "10"]));
        let m = env_ref.wait_for("bob", |e| e["kind"] == "message");
        let id = m["msg_id"].as_str().unwrap().to_string();
        env_ref.ok_json(&["receipt", "--as", "bob", &format!("uds:{alice_sock}"), &id, "--status", "denied"]);
        h.join().unwrap()
    });
    assert_eq!(out.status.code(), Some(2), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(String::from_utf8_lossy(&out.stderr).contains("denied"));
}

#[test]
fn unknown_targets_fail_clearly() {
    let env = Env::new("unknown");
    env.ok_json(&["add", "alice"]);
    let o = env.run(&["send", "--as", "alice", "nobody-here", "hi"]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("no live session named \"nobody-here\""));
    let o = env.run(&["send", "--as", "ghost", "alice", "hi"]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("cc-peer add ghost"));
}
