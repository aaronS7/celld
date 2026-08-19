//! Pinned lazy reads and Turso's asynchronous storage adapter.

mod bridge;
mod error;
mod open;
mod resolver;
mod storage;

pub use bridge::{AsyncCompletionBridge, BridgeConfig, BridgeError};
pub use error::{ReaderError, ReaderFailureKind};
pub use open::{open_lazy_database, open_lazy_database_with_io, LazyDatabase, LazyOpenOptions};
pub use resolver::{PageResolver, PinnedView, ReaderRequest};
pub use storage::LazyDatabaseStorage;
