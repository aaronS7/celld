// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Deterministic queue policies, records, contracts, and state transitions.
//!
//! This crate owns value-level queue behavior. Broker, storage, runtime,
//! clock, metrics, and Worker-engine adapters remain in `celld` and inject
//! observations or implement the narrow queue-specific ports defined here.

#![forbid(unsafe_code)]
#![deny(
    missing_debug_implementations,
    private_bounds,
    private_interfaces,
    unreachable_pub
)]

pub mod accounting;
pub mod contracts;
pub mod control;
pub mod hibernation;
pub mod lifecycle;
pub mod model;
pub mod ports;
