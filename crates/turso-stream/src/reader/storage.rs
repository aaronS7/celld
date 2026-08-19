use std::sync::Arc;

use bytes::Bytes;
use turso_core::{
    io::FileSyncType, storage::database::EncryptionOrChecksum, Buffer, Completion, DatabaseStorage,
    IOContext, LimboError,
};

use crate::cache::{CachedPage, PageNumber};

use super::{AsyncCompletionBridge, PageResolver, ReaderError};

/// Turso storage backed by a pinned remote view and local checkpoint cache.
#[derive(Debug)]
pub struct LazyDatabaseStorage {
    resolver: Arc<PageResolver>,
    bridge: AsyncCompletionBridge,
}

impl LazyDatabaseStorage {
    /// Creates storage without touching remote authority.
    pub fn new(resolver: Arc<PageResolver>, bridge: AsyncCompletionBridge) -> Self {
        Self { resolver, bridge }
    }

    /// Returns the pinned resolver used for cache misses.
    pub fn resolver(&self) -> &Arc<PageResolver> {
        &self.resolver
    }

    /// Returns the completion bridge used by this storage instance.
    pub const fn bridge(&self) -> &AsyncCompletionBridge {
        &self.bridge
    }

    fn schedule<F>(&self, completion: Completion, operation: F) -> Completion
    where
        F: std::future::Future<Output = Result<i32, ReaderError>> + Send + 'static,
    {
        self.bridge.submit(completion, async move {
            operation.await.map_err(ReaderError::into_completion_error)
        })
    }

    fn validate_io_context(io_context: &IOContext) -> turso_core::Result<()> {
        if !matches!(
            io_context.encryption_or_checksum(),
            EncryptionOrChecksum::None
        ) {
            return Err(LimboError::InvalidArgument(
                "TursoStream lazy storage does not support page transforms".to_owned(),
            ));
        }
        Ok(())
    }

    fn page_number(page_index: usize) -> turso_core::Result<PageNumber> {
        PageNumber::try_from(page_index).map_err(|error| {
            LimboError::InvalidArgument(format!("invalid Turso page index: {error}"))
        })
    }
}

impl DatabaseStorage for LazyDatabaseStorage {
    fn read_header(&self, completion: Completion) -> turso_core::Result<Completion> {
        let destination = completion.as_read().buf_arc();
        let requested = destination.len();
        let resolver = self.resolver.clone();
        Ok(self.schedule(completion, async move {
            let page = resolver
                .read_page(PageNumber::new(1)?)
                .await?
                .ok_or(ReaderError::MissingPage { page_number: 1 })?;
            if requested > page.len() {
                return Err(ReaderError::InvalidSqliteHeader {
                    reason: "header read exceeds page one",
                });
            }
            destination
                .as_mut_slice()
                .copy_from_slice(&page[..requested]);
            Ok(requested as i32)
        }))
    }

    fn read_page(
        &self,
        page_index: usize,
        io_context: &IOContext,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        Self::validate_io_context(io_context)?;
        let page_number = Self::page_number(page_index)?;
        let destination = completion.as_read().buf_arc();
        let expected = self.resolver.view().manifest().page_size() as usize;
        if destination.len() != expected {
            return Err(LimboError::InvalidArgument(format!(
                "page buffer is {} bytes; expected {expected}",
                destination.len()
            )));
        }
        let resolver = self.resolver.clone();
        Ok(self.schedule(completion, async move {
            let Some(page) = resolver.read_page(page_number).await? else {
                return Ok(0);
            };
            if page.len() != expected {
                return Err(ReaderError::DecodedPageMismatch {
                    page_number: page_number.get(),
                });
            }
            destination.as_mut_slice().copy_from_slice(&page);
            Ok(expected as i32)
        }))
    }

    fn write_page(
        &self,
        page_index: usize,
        buffer: Arc<Buffer>,
        io_context: &IOContext,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        Self::validate_io_context(io_context)?;
        let page_number = Self::page_number(page_index)?;
        let page_size = self.resolver.view().manifest().page_size() as usize;
        if buffer.len() != page_size {
            return Err(LimboError::InvalidArgument(format!(
                "page buffer is {} bytes; expected {page_size}",
                buffer.len()
            )));
        }
        let bytes = Bytes::copy_from_slice(buffer.as_slice());
        let cache = self.resolver.cache().clone();
        Ok(self.schedule(completion, async move {
            cache.write_page(page_number, bytes).await?;
            Ok(page_size as i32)
        }))
    }

    fn write_pages(
        &self,
        first_page_index: usize,
        page_size: usize,
        buffers: Vec<Arc<Buffer>>,
        io_context: &IOContext,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        Self::validate_io_context(io_context)?;
        let expected = self.resolver.view().manifest().page_size() as usize;
        if page_size != expected {
            return Err(LimboError::InvalidArgument(format!(
                "page size is {page_size} bytes; expected {expected}"
            )));
        }
        Self::page_number(first_page_index)?;
        if buffers.is_empty() {
            completion.complete(0);
            return Ok(completion);
        }
        let last_index = first_page_index
            .checked_add(buffers.len() - 1)
            .ok_or(LimboError::IntegerOverflow)?;
        Self::page_number(last_index)?;
        let byte_count = buffers
            .len()
            .checked_mul(page_size)
            .and_then(|bytes| i32::try_from(bytes).ok())
            .ok_or(LimboError::IntegerOverflow)?;
        let mut pages = Vec::with_capacity(buffers.len());
        for (offset, buffer) in buffers.into_iter().enumerate() {
            if buffer.len() != page_size {
                return Err(LimboError::InvalidArgument(format!(
                    "page buffer is {} bytes; expected {page_size}",
                    buffer.len()
                )));
            }
            let page_index = first_page_index
                .checked_add(offset)
                .ok_or(LimboError::IntegerOverflow)?;
            pages.push(CachedPage::new(
                Self::page_number(page_index)?,
                Bytes::copy_from_slice(buffer.as_slice()),
            ));
        }

        let cache = self.resolver.cache().clone();
        Ok(self.schedule(completion, async move {
            cache.write_pages(pages).await?;
            Ok(byte_count)
        }))
    }

    fn sync(
        &self,
        completion: Completion,
        _sync_type: FileSyncType,
    ) -> turso_core::Result<Completion> {
        let cache = self.resolver.cache().clone();
        Ok(self.schedule(completion, async move {
            cache.sync().await?;
            Ok(0)
        }))
    }

    fn size(&self) -> turso_core::Result<u64> {
        Ok(self.resolver.cache().size_bytes())
    }

    fn truncate(&self, length: usize, completion: Completion) -> turso_core::Result<Completion> {
        let length = length as u64;
        let cache = self.resolver.cache().clone();
        Ok(self.schedule(completion, async move {
            cache.truncate(length).await?;
            Ok(0)
        }))
    }
}
