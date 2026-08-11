use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DatabaseMode {
    Wal,
    Mvcc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PageTransform {
    None,
    Encryption,
    Checksum,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum CompatibilityError {
    #[error("database mode {mode:?} is not supported by TursoStream v1")]
    UnsupportedDatabaseMode { mode: DatabaseMode },
    #[error("page transform {transform:?} is not supported by TursoStream v1")]
    UnsupportedPageTransform { transform: PageTransform },
}

pub fn ensure_v1_supported(
    mode: DatabaseMode,
    transform: PageTransform,
) -> Result<(), CompatibilityError> {
    if mode != DatabaseMode::Wal {
        return Err(CompatibilityError::UnsupportedDatabaseMode { mode });
    }
    if transform != PageTransform::None {
        return Err(CompatibilityError::UnsupportedPageTransform { transform });
    }
    Ok(())
}
