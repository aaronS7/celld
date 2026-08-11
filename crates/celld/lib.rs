// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Effect adapters for the clean-sheet core.
//!
//! The executable owns one serial actor which is the only caller of
//! `celld_logic::on_event`. Adapter futures never borrow core state; they send
//! versioned completion events back through its mailbox.

mod app;

pub use app::run;

mod assets;
mod asyncrt;
mod bucket;
mod build_metadata;
mod control_plane;
mod dead_node_gc;
mod deploy;
/// Test-only SQLite fault injection, ported from celld unchanged.
///
/// Gated to an external conformance build rather than merely `#[cfg(test)]`:
/// celld reaches it only from `open_with_fault_vfs_for_test`, which carries
/// the same gate, so an ordinary build compiles none of it and offers no seam
/// for it.
#[cfg(all(test, celld_internal_tests))]
mod fault;
mod fleet;
mod host;
mod js;
mod ltx_repl;
mod ownership_store;
mod peer_auth;
mod peer_probe;
mod protocol;
mod queue;
mod replication;
mod runtime;
mod startup;
mod storage;
mod wake;
mod ws_client;

#[cfg(all(test, celld_internal_tests))]
mod conformance_main_tests {
    include!(env!("CELLD_CONFORMANCE_MAIN_TESTS"));
}
