use std::{fmt, sync::Arc};

use thiserror::Error;
use turso_core::{Connection, LimboError};

/// Bytes in a SQLite-compatible WAL frame header.
pub const WAL_FRAME_HEADER_SIZE: usize = 24;

/// A WAL generation and its connection-local frame high-water mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct WalPosition {
    pub checkpoint_sequence: u32,
    pub max_frame: u64,
}

impl WalPosition {
    pub const fn new(checkpoint_sequence: u32, max_frame: u64) -> Self {
        Self {
            checkpoint_sequence,
            max_frame,
        }
    }
}

/// Metadata parsed from one raw WAL frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct WalFrameMetadata {
    pub page_number: u32,
    pub committed_database_size_pages: Option<u32>,
}

impl WalFrameMetadata {
    pub const fn new(page_number: u32, committed_database_size_pages: Option<u32>) -> Self {
        Self {
            page_number,
            committed_database_size_pages,
        }
    }

    pub const fn is_commit_frame(self) -> bool {
        self.committed_database_size_pages.is_some()
    }
}

/// Failures returned by a [`WalSource`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum WalSourceError {
    #[error("WAL frame numbers are 1-based; got {frame_number}")]
    InvalidFrameNumber { frame_number: u64 },
    #[error("WAL frame buffer must be exactly {expected} bytes; got {actual}")]
    InvalidFrameBufferSize { expected: usize, actual: usize },
    #[error("WAL frame {frame_number} exceeds the connection-local maximum {max_frame}")]
    FrameUnavailable { frame_number: u64, max_frame: u64 },
    #[error("Turso WAL source operation failed: {source}")]
    Upstream {
        #[source]
        source: LimboError,
    },
}

impl From<LimboError> for WalSourceError {
    fn from(source: LimboError) -> Self {
        Self::Upstream { source }
    }
}

/// Synchronous access to raw, SQLite-compatible Turso WAL frames.
pub trait WalSource: Send + Sync {
    /// Returns the only accepted destination size for [`Self::read_frame`].
    fn frame_size(&self) -> usize;

    /// Returns this source connection's current WAL position.
    fn position(&self) -> Result<WalPosition, WalSourceError>;

    /// Reads one 1-based frame into an exactly frame-sized destination.
    fn read_frame(
        &self,
        frame_number: u64,
        frame: &mut [u8],
    ) -> Result<WalFrameMetadata, WalSourceError>;
}

/// Raw WAL access for one Turso connection.
///
/// Turso 0.7.2 does not refresh the local maximum frame when a different
/// connection writes or checkpoints, although the checkpoint sequence is shared.
#[derive(Clone)]
pub struct TursoWalSource {
    connection: Arc<Connection>,
}

impl TursoWalSource {
    pub fn new(connection: Arc<Connection>) -> Self {
        connection.wal_auto_actions_disable();
        Self { connection }
    }
}

impl fmt::Debug for TursoWalSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TursoWalSource")
            .finish_non_exhaustive()
    }
}

impl WalSource for TursoWalSource {
    fn frame_size(&self) -> usize {
        WAL_FRAME_HEADER_SIZE + self.connection.get_page_size().get() as usize
    }

    fn position(&self) -> Result<WalPosition, WalSourceError> {
        let state = self.connection.wal_state()?;
        Ok(WalPosition::new(state.checkpoint_seq_no, state.max_frame))
    }

    fn read_frame(
        &self,
        frame_number: u64,
        frame: &mut [u8],
    ) -> Result<WalFrameMetadata, WalSourceError> {
        if frame_number == 0 {
            return Err(WalSourceError::InvalidFrameNumber { frame_number });
        }
        let expected = self.frame_size();
        if frame.len() != expected {
            return Err(WalSourceError::InvalidFrameBufferSize {
                expected,
                actual: frame.len(),
            });
        }
        let max_frame = self.position()?.max_frame;
        if frame_number > max_frame {
            return Err(WalSourceError::FrameUnavailable {
                frame_number,
                max_frame,
            });
        }

        let info = self.connection.wal_get_frame(frame_number, frame)?;
        Ok(WalFrameMetadata::new(
            info.page_no,
            info.is_commit_frame().then_some(info.db_size),
        ))
    }
}
