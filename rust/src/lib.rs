//! cc-peer: a daemon + stateless CLI for Claude Code's cross-session messaging bus.
//!
//! This crate speaks Claude Code's `uds-messaging` wire protocol directly
//! (reverse-engineered from the `claude` binary): newline-delimited JSON over
//! per-inbox Unix sockets in `$XDG_RUNTIME_DIR/cc-socks` (or `/tmp/cc-socks`),
//! discovered via `~/.claude/sessions/*.json`, authenticated with a per-inbox
//! `peerToken` published in a `0600` key file.

pub mod daemon;
pub mod protocol;
