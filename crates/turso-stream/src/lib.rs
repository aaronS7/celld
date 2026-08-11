//! Turso WAL streaming contracts and compatibility checks.

#![forbid(unsafe_code)]
#![deny(
    missing_debug_implementations,
    private_bounds,
    private_interfaces,
    unreachable_pub
)]

mod compatibility;
mod turso;

pub use compatibility::{ensure_v1_supported, CompatibilityError, DatabaseMode, PageTransform};
pub use turso::{
    TursoWalSource, WalFrameMetadata, WalPosition, WalSource, WalSourceError, WAL_FRAME_HEADER_SIZE,
};
