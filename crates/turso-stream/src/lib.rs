//! TursoStream format, remote storage, and Turso 0.7 compatibility contracts.

#![forbid(unsafe_code)]
#![deny(
    missing_debug_implementations,
    private_bounds,
    private_interfaces,
    unreachable_pub
)]

mod blocking;
pub mod cache;
mod compatibility;
pub mod format;
pub mod reader;
pub mod remote;
pub mod snapshot;
mod turso;

pub use compatibility::{ensure_v1_supported, CompatibilityError, DatabaseMode, PageTransform};
pub use turso::{
    TursoWalSource, WalFrameMetadata, WalPosition, WalSource, WalSourceError, WAL_FRAME_HEADER_SIZE,
};
