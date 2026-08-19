use std::{io, path::PathBuf, time::Duration};

use thiserror::Error;
use turso_core::CompletionError;

use crate::{cache::CacheError, format::FormatError, remote::RemoteError};

use super::BridgeError;

const REMOTE_MISSING: &str = "TursoStream remote page is missing";
const REMOTE_UNAVAILABLE: &str = "TursoStream remote page fetch failed";
pub(super) const REMOTE_TIMEOUT: &str = "TursoStream remote page fetch timed out";
const REMOTE_CORRUPTION: &str = "TursoStream remote page verification failed";
const LOCAL_CACHE_FAILURE: &str = "TursoStream local cache operation failed";
const READER_FAILURE: &str = "TursoStream reader operation failed";

/// Stable classification retained after Turso consumes an asynchronous completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderFailureKind {
    MissingPage,
    RemoteUnavailable,
    Timeout,
    Corruption,
    LocalCache,
    Reader,
}

impl std::fmt::Display for ReaderFailureKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::MissingPage => "remote page is missing",
            Self::RemoteUnavailable => "remote storage is unavailable",
            Self::Timeout => "remote page read timed out",
            Self::Corruption => "remote page verification failed",
            Self::LocalCache => "local cache operation failed",
            Self::Reader => "reader operation failed",
        })
    }
}

/// Fail-closed lazy-reader errors retain their source before crossing Turso's I/O API.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ReaderError {
    #[error("reader metadata does not match the requested {field}")]
    IdentityMismatch { field: &'static str },
    #[error("pack page size {actual} does not match pinned page size {expected}")]
    PackPageSize { expected: u32, actual: u32 },
    #[error("remote view does not contain page {page_number}")]
    MissingPage { page_number: u32 },
    #[error("decoded pack record does not match page {page_number}")]
    DecodedPageMismatch { page_number: u32 },
    #[error("invalid SQLite page-one header: {reason}")]
    InvalidSqliteHeader { reason: &'static str },
    #[error("remote {operation} exceeded its {timeout:?} deadline")]
    Timeout {
        operation: &'static str,
        timeout: Duration,
    },
    #[error("cache path is not valid UTF-8: {}", path.display())]
    NonUtf8CachePath { path: PathBuf },
    #[error("Turso returned I/O without an associated completion")]
    MissingCompletion,
    #[error("lazy reader {operation} blocking task failed: {source}")]
    BlockingTask {
        operation: &'static str,
        #[source]
        source: tokio::task::JoinError,
    },
    #[error("lazy reader completion failed: {kind}")]
    Completion {
        kind: ReaderFailureKind,
        #[source]
        source: turso_core::LimboError,
    },
    #[error(transparent)]
    Bridge(#[from] BridgeError),
    #[error(transparent)]
    Cache(#[from] CacheError),
    #[error(transparent)]
    Format(#[from] FormatError),
    #[error(transparent)]
    Remote(#[from] RemoteError),
    #[error(transparent)]
    Turso(#[from] turso_core::LimboError),
}

impl ReaderError {
    pub(crate) fn from_turso(source: turso_core::LimboError) -> Self {
        let kind = match &source {
            turso_core::LimboError::CompletionError(CompletionError::IOError(_, operation)) => {
                match *operation {
                    REMOTE_MISSING => Some(ReaderFailureKind::MissingPage),
                    REMOTE_UNAVAILABLE => Some(ReaderFailureKind::RemoteUnavailable),
                    REMOTE_TIMEOUT => Some(ReaderFailureKind::Timeout),
                    REMOTE_CORRUPTION => Some(ReaderFailureKind::Corruption),
                    LOCAL_CACHE_FAILURE => Some(ReaderFailureKind::LocalCache),
                    READER_FAILURE => Some(ReaderFailureKind::Reader),
                    _ => None,
                }
            }
            _ => None,
        };
        match kind {
            Some(kind) => Self::Completion { kind, source },
            None => Self::Turso(source),
        }
    }

    pub(crate) fn into_completion_error(self) -> CompletionError {
        let (kind, operation) = match self {
            Self::Remote(RemoteError::NotFound { .. }) | Self::MissingPage { .. } => {
                (io::ErrorKind::NotFound, REMOTE_MISSING)
            }
            Self::Remote(
                RemoteError::InvalidRange { .. } | RemoteError::RangeOutOfBounds { .. },
            ) => (io::ErrorKind::InvalidData, REMOTE_CORRUPTION),
            Self::Remote(_) => (io::ErrorKind::NotConnected, REMOTE_UNAVAILABLE),
            Self::Timeout { .. } => (io::ErrorKind::TimedOut, REMOTE_TIMEOUT),
            Self::Format(_)
            | Self::PackPageSize { .. }
            | Self::DecodedPageMismatch { .. }
            | Self::InvalidSqliteHeader { .. }
            | Self::IdentityMismatch { .. } => (io::ErrorKind::InvalidData, REMOTE_CORRUPTION),
            Self::Cache(_) => (io::ErrorKind::Other, LOCAL_CACHE_FAILURE),
            Self::Bridge(_)
            | Self::NonUtf8CachePath { .. }
            | Self::MissingCompletion
            | Self::BlockingTask { .. }
            | Self::Completion { .. }
            | Self::Turso(_) => (io::ErrorKind::Other, READER_FAILURE),
        };
        CompletionError::IOError(kind, operation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_errors_recover_reader_failure_classification() {
        for (operation, expected) in [
            (REMOTE_MISSING, ReaderFailureKind::MissingPage),
            (REMOTE_UNAVAILABLE, ReaderFailureKind::RemoteUnavailable),
            (REMOTE_TIMEOUT, ReaderFailureKind::Timeout),
            (REMOTE_CORRUPTION, ReaderFailureKind::Corruption),
            (LOCAL_CACHE_FAILURE, ReaderFailureKind::LocalCache),
        ] {
            let source = turso_core::LimboError::CompletionError(CompletionError::IOError(
                io::ErrorKind::Other,
                operation,
            ));
            assert!(matches!(
                ReaderError::from_turso(source),
                ReaderError::Completion { kind, .. } if kind == expected
            ));
        }
    }

    #[test]
    fn remote_range_contract_failures_round_trip_as_corruption() {
        let key = crate::format::ObjectKey::head(
            &crate::format::DatabaseId::parse("typed-range-corruption").unwrap(),
        );
        for source in [
            RemoteError::InvalidRange { start: 3, end: 2 },
            RemoteError::RangeOutOfBounds {
                key,
                start: 8,
                end: 16,
                size: 8,
            },
        ] {
            let completion = ReaderError::Remote(source).into_completion_error();
            let source = turso_core::LimboError::CompletionError(completion);
            assert!(matches!(
                ReaderError::from_turso(source),
                ReaderError::Completion {
                    kind: ReaderFailureKind::Corruption,
                    ..
                }
            ));
        }
    }
}
