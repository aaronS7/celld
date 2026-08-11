//! Initial snapshot publication and exact-key full restore.

mod publish;
mod restore;

use std::{io, path::PathBuf};

use thiserror::Error;

use crate::{format::FormatError, remote::RemoteError};

pub use publish::{
    prepare_initial_snapshot, publish_initial_snapshot, InitialSnapshotParams,
    PreparedInitialSnapshot, PublishedInitialSnapshot,
};
pub use restore::{load_restore_plan, restore_snapshot, RestorePlanV1, RestoreRequestV1};

/// Fail-closed snapshot preparation, publication, and restore errors.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SnapshotError {
    /// A local filesystem operation failed.
    #[error("snapshot {operation} failed for {}: {source}", path.display())]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The source is not a complete SQLite database image.
    #[error("invalid stable database image: {reason}")]
    InvalidDatabaseImage { reason: &'static str },
    /// The source changed while pages were being read.
    #[error("database image changed while the snapshot was being prepared")]
    SourceChanged,
    /// A nonempty journal means the main database file is not self-contained.
    #[error("database image has a nonempty sidecar: {}", path.display())]
    UncheckpointedSidecar { path: PathBuf },
    /// The pinned metadata does not match the requested restore identity.
    #[error("restore metadata does not match the requested {field}")]
    RestoreIdentityMismatch { field: &'static str },
    /// The destination already exists and was left untouched.
    #[error("restore destination already exists: {}", path.display())]
    DestinationExists { path: PathBuf },
    /// A verified pack would leave a hole in the restored image.
    #[error("restore plan does not provide page {page_number}")]
    MissingPage { page_number: u32 },
    /// Verified objects still describe an impossible materialized image.
    #[error("invalid restore plan: {reason}")]
    InvalidRestorePlan { reason: &'static str },
    /// Re-reading the durable temp file did not reproduce a verified pack page.
    #[error("restored page {page_number} failed byte verification")]
    RestoredPageMismatch { page_number: u32 },
    /// A blocking verification worker could not complete.
    #[error("snapshot verification worker failed: {source}")]
    Worker {
        #[source]
        source: tokio::task::JoinError,
    },
    /// Strict metadata or pack validation failed.
    #[error(transparent)]
    Format(#[from] FormatError),
    /// An exact-key remote operation failed.
    #[error(transparent)]
    Remote(#[from] RemoteError),
}

impl SnapshotError {
    pub(crate) fn io(operation: &'static str, path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            operation,
            path: path.into(),
            source,
        }
    }
}

impl From<tokio::task::JoinError> for SnapshotError {
    fn from(source: tokio::task::JoinError) -> Self {
        Self::Worker { source }
    }
}

/// Result type for snapshot operations.
pub type Result<T> = std::result::Result<T, SnapshotError>;
