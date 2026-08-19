use std::{
    fmt,
    ops::Range,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{stream, StreamExt, TryStreamExt};
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut, S3CopyIfNotExists},
    path::Path,
    ClientOptions, Error as StoreError, GetOptions, GetRange, ObjectStore, PutMode, PutOptions,
    PutPayload, PutResult, RetryConfig,
};

use crate::format::ObjectKey;

use super::{
    checked_range, key_is_within_prefix, ObjectVersion, RemoteError, RemoteObject,
    RemoteObjectMetadata, RemoteStore, RemoteStoreMaintenance, Result,
};

/// S3-compatible providers accept at most 5 GiB in one atomic PutObject request.
pub const DEFAULT_ATOMIC_PUT_LIMIT: u64 = 5 * 1024 * 1024 * 1024;

/// The opt-in threshold at which fixed-size multipart staging begins.
pub const DEFAULT_MULTIPART_THRESHOLD: usize = 5 * 1024 * 1024;
/// The portable S3/R2 multipart part size.
pub const DEFAULT_MULTIPART_PART_SIZE: usize = 5 * 1024 * 1024;
/// Default parallel part uploads for AWS S3.
pub const DEFAULT_MULTIPART_CONCURRENCY: usize = 8;
/// R2's conservative per-bucket multipart concurrency.
pub const R2_MULTIPART_CONCURRENCY: usize = 2;

const DEFAULT_REGION: &str = "us-east-1";
const DEFAULT_R2_REGION: &str = "auto";

static NEXT_UPLOAD_ID: AtomicU64 = AtomicU64::new(0);

/// Fixed-size multipart staging used only with a certified atomic copy-if-absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultipartPolicy {
    threshold: usize,
    part_size: usize,
    concurrency: usize,
}

impl MultipartPolicy {
    /// Builds a portable policy; non-final S3 parts must be at least 5 MiB.
    pub fn new(threshold: usize, part_size: usize, concurrency: usize) -> Result<Self> {
        if threshold < DEFAULT_MULTIPART_THRESHOLD
            || part_size < DEFAULT_MULTIPART_PART_SIZE
            || threshold < part_size
            || concurrency == 0
        {
            return Err(RemoteError::Configuration {
                reason: "multipart threshold/part size must be at least 5 MiB and concurrency must be nonzero"
                    .into(),
            });
        }
        Ok(Self {
            threshold,
            part_size,
            concurrency,
        })
    }

    /// Returns the upload threshold in bytes.
    pub const fn threshold(self) -> usize {
        self.threshold
    }

    /// Returns the fixed part size in bytes.
    pub const fn part_size(self) -> usize {
        self.part_size
    }

    /// Returns the maximum concurrent part uploads.
    pub const fn concurrency(self) -> usize {
        self.concurrency
    }
}

impl Default for MultipartPolicy {
    fn default() -> Self {
        Self {
            threshold: DEFAULT_MULTIPART_THRESHOLD,
            part_size: DEFAULT_MULTIPART_PART_SIZE,
            concurrency: DEFAULT_MULTIPART_CONCURRENCY,
        }
    }
}

/// Shared normal and retry-disabled conditional clients for one bucket.
#[derive(Clone)]
pub struct ObjectStoreClientPool {
    regular: Arc<dyn ObjectStore>,
    conditional: Arc<dyn ObjectStore>,
    multipart: Option<MultipartPolicy>,
}

impl fmt::Debug for ObjectStoreClientPool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObjectStoreClientPool")
            .field("regular", &self.regular.to_string())
            .field("conditional", &self.conditional.to_string())
            .field("multipart", &self.multipart)
            .finish()
    }
}

impl ObjectStoreClientPool {
    /// Uses one store for both paths, suitable for deterministic stores and tests.
    pub fn shared(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            regular: store.clone(),
            conditional: store,
            multipart: None,
        }
    }

    /// Uses a separately configured, retry-disabled store for conditional writes.
    pub fn split(regular: Arc<dyn ObjectStore>, conditional: Arc<dyn ObjectStore>) -> Self {
        Self {
            regular,
            conditional,
            multipart: None,
        }
    }

    /// Enables multipart staging when the stores implement atomic copy-if-absent.
    pub fn with_multipart_policy(mut self, policy: MultipartPolicy) -> Self {
        self.multipart = Some(policy);
        self
    }
}

/// Exact-key [`RemoteStore`] adapter over `object_store`.
#[derive(Clone)]
pub struct ObjectStoreRemoteStore {
    clients: ObjectStoreClientPool,
    prefix: Option<ObjectKey>,
    atomic_put_limit: u64,
}

impl fmt::Debug for ObjectStoreRemoteStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObjectStoreRemoteStore")
            .field("clients", &self.clients)
            .field("prefix", &self.prefix)
            .field("atomic_put_limit", &self.atomic_put_limit)
            .finish()
    }
}

impl ObjectStoreRemoteStore {
    /// Scopes shared bucket clients under an optional canonical prefix.
    pub fn new(clients: ObjectStoreClientPool, prefix: Option<ObjectKey>) -> Self {
        Self {
            clients,
            prefix,
            atomic_put_limit: DEFAULT_ATOMIC_PUT_LIMIT,
        }
    }

    /// Adapts one already-pooled store; conditional retry policy remains its responsibility.
    pub fn with_store(store: Arc<dyn ObjectStore>, prefix: Option<ObjectKey>) -> Self {
        Self::new(ObjectStoreClientPool::shared(store), prefix)
    }

    /// Overrides the largest payload allowed through one atomic conditional PUT.
    pub fn with_atomic_put_limit(mut self, limit: u64) -> Result<Self> {
        if limit == 0 {
            return Err(RemoteError::Configuration {
                reason: "atomic PUT limit must be nonzero".into(),
            });
        }
        self.atomic_put_limit = limit;
        Ok(self)
    }

    fn path(&self, key: &ObjectKey) -> Path {
        match &self.prefix {
            Some(prefix) => Path::from(format!("{prefix}/{key}")),
            None => Path::from(key.as_str()),
        }
    }

    fn relative_key(&self, path: &Path) -> Result<ObjectKey> {
        let path = path.as_ref();
        let relative = match &self.prefix {
            Some(prefix) => path
                .strip_prefix(prefix.as_str())
                .and_then(|path| path.strip_prefix('/'))
                .ok_or_else(|| RemoteError::Conformance {
                    reason: format!("listed key {path} escaped prefix {prefix}"),
                })?,
            None => path,
        };
        ObjectKey::parse(relative.to_owned()).map_err(|error| RemoteError::Conformance {
            reason: format!("provider returned noncanonical key {relative:?}: {error}"),
        })
    }

    fn check_write_size(&self, key: &ObjectKey, body: &PutPayload) -> Result<()> {
        let size = u64::try_from(body.content_length()).unwrap_or(u64::MAX);
        if size > self.atomic_put_limit {
            return Err(RemoteError::AtomicWriteTooLarge {
                key: key.clone(),
                size,
                limit: self.atomic_put_limit,
            });
        }
        Ok(())
    }

    async fn existing_create(
        &self,
        key: &ObjectKey,
        expected: &PutPayload,
    ) -> Result<ObjectVersion> {
        let result = self
            .clients
            .regular
            .get(&self.path(key))
            .await
            .map_err(|error| read_error("verify existing create", key, error))?;
        let version = version_from_meta(&result.meta);
        if result.meta.size != expected.content_length() {
            return Err(RemoteError::CreateConflict { key: key.clone() });
        }

        let expected_chunks = expected.as_ref();
        let mut expected_index = 0;
        let mut expected_offset = 0;
        let mut compared = 0;
        let mut stream = result.into_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| read_error("verify existing body", key, error))?;
            if !matches_payload_chunk(
                &chunk,
                expected_chunks,
                &mut expected_index,
                &mut expected_offset,
            ) {
                return Err(RemoteError::CreateConflict { key: key.clone() });
            }
            compared += chunk.len();
        }
        if compared != expected.content_length() {
            return Err(RemoteError::CreateConflict { key: key.clone() });
        }
        Ok(version)
    }

    async fn single_create(&self, key: &ObjectKey, body: PutPayload) -> Result<ObjectVersion> {
        let result = self
            .clients
            .conditional
            .put_opts(
                &self.path(key),
                body.clone(),
                PutOptions::from(PutMode::Create),
            )
            .await;
        match result {
            Ok(result) => Ok(version_from_put(result)),
            Err(StoreError::AlreadyExists { .. } | StoreError::Precondition { .. }) => {
                self.existing_create(key, &body).await
            }
            Err(error @ (StoreError::NotSupported { .. } | StoreError::NotImplemented)) => {
                Err(RemoteError::CasUnsupported {
                    key: key.clone(),
                    reason: error.to_string(),
                })
            }
            Err(source) => Err(RemoteError::AmbiguousWrite {
                operation: "create",
                key: key.clone(),
                source,
            }),
        }
    }

    async fn multipart_create(
        &self,
        key: &ObjectKey,
        body: PutPayload,
        policy: MultipartPolicy,
    ) -> Result<ObjectVersion> {
        let temporary = self.temporary_upload_path();
        let mut upload = self
            .clients
            .regular
            .put_multipart(&temporary)
            .await
            .map_err(|source| RemoteError::Backend {
                operation: "begin multipart create",
                key: key.clone(),
                source,
            })?;

        let uploads = multipart_parts(&body, policy.part_size)
            .into_iter()
            .map(|part| upload.put_part(part))
            .collect::<Vec<_>>();
        let uploaded = stream::iter(uploads)
            .buffer_unordered(policy.concurrency)
            .try_collect::<Vec<_>>()
            .await;
        if let Err(source) = uploaded {
            let _ = upload.abort().await;
            return Err(RemoteError::Backend {
                operation: "upload multipart create",
                key: key.clone(),
                source,
            });
        }
        if let Err(source) = upload.complete().await {
            let _ = upload.abort().await;
            return Err(RemoteError::Backend {
                operation: "complete multipart create",
                key: key.clone(),
                source,
            });
        }

        let destination = self.path(key);
        let copied = self
            .clients
            .regular
            .copy_if_not_exists(&temporary, &destination)
            .await;
        let outcome = match copied {
            Ok(()) => self.head_version(key).await,
            Err(StoreError::AlreadyExists { .. } | StoreError::Precondition { .. }) => {
                self.existing_create(key, &body).await
            }
            Err(StoreError::NotSupported { .. } | StoreError::NotImplemented) => {
                // A mis-profiled provider still has the safe conditional PUT path.
                let _ = self.clients.regular.delete(&temporary).await;
                return self.single_create(key, body).await;
            }
            Err(source) => match self.existing_create(key, &body).await {
                Ok(version) => Ok(version),
                Err(RemoteError::CreateConflict { key }) => {
                    Err(RemoteError::CreateConflict { key })
                }
                Err(_) => Err(RemoteError::AmbiguousWrite {
                    operation: "copy multipart create",
                    key: key.clone(),
                    source,
                }),
            },
        };
        // A crash can leave only an unreachable staging object; lifecycle rules
        // remain the hard cleanup boundary for abandoned multipart work.
        let _ = self.clients.regular.delete(&temporary).await;
        outcome
    }

    async fn head_version(&self, key: &ObjectKey) -> Result<ObjectVersion> {
        self.clients
            .regular
            .head(&self.path(key))
            .await
            .map(|meta| version_from_meta(&meta))
            .map_err(|error| read_error("HEAD", key, error))
    }

    fn temporary_upload_path(&self) -> Path {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let sequence = NEXT_UPLOAD_ID.fetch_add(1, Ordering::Relaxed);
        let key = format!(
            "maintenance/uploads/{:x}-{time:x}-{sequence:x}",
            std::process::id()
        );
        match &self.prefix {
            Some(prefix) => Path::from(format!("{prefix}/{key}")),
            None => Path::from(key),
        }
    }
}

#[async_trait]
impl RemoteStore for ObjectStoreRemoteStore {
    async fn get(&self, key: &ObjectKey) -> Result<RemoteObject> {
        let result = self
            .clients
            .regular
            .get(&self.path(key))
            .await
            .map_err(|error| read_error("GET", key, error))?;
        let version = version_from_meta(&result.meta);
        let body = result
            .bytes()
            .await
            .map_err(|error| read_error("GET body", key, error))?;
        Ok(RemoteObject::from_parts(body, version))
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let checked = checked_range(&range)?;
        let options = GetOptions {
            range: Some(GetRange::Bounded(checked.clone())),
            ..GetOptions::default()
        };
        let path = self.path(key);
        let result = match self.clients.regular.get_opts(&path, options).await {
            Ok(result) => result,
            Err(StoreError::NotFound { .. }) => {
                return Err(RemoteError::NotFound { key: key.clone() });
            }
            Err(source) => {
                if let Ok(meta) = self.clients.regular.head(&path).await {
                    let size = meta.size as u64;
                    if range.end > size {
                        return Err(RemoteError::RangeOutOfBounds {
                            key: key.clone(),
                            start: range.start,
                            end: range.end,
                            size,
                        });
                    }
                }
                return Err(RemoteError::Backend {
                    operation: "range GET",
                    key: key.clone(),
                    source,
                });
            }
        };

        let size = result.meta.size as u64;
        if range.end > size {
            return Err(RemoteError::RangeOutOfBounds {
                key: key.clone(),
                start: range.start,
                end: range.end,
                size,
            });
        }
        if result.range != checked {
            return Err(RemoteError::Conformance {
                reason: format!(
                    "range GET for {key} returned {:?}, requested {:?}",
                    result.range, checked
                ),
            });
        }
        let body = result
            .bytes()
            .await
            .map_err(|error| read_error("range GET body", key, error))?;
        if body.len() != checked.len() {
            return Err(RemoteError::Conformance {
                reason: format!(
                    "range GET for {key} returned {} bytes, requested {}",
                    body.len(),
                    checked.len()
                ),
            });
        }
        Ok(body)
    }

    async fn create(&self, key: &ObjectKey, body: PutPayload) -> Result<ObjectVersion> {
        self.check_write_size(key, &body)?;
        match self.clients.multipart {
            Some(policy) if body.content_length() >= policy.threshold => {
                self.multipart_create(key, body, policy).await
            }
            _ => self.single_create(key, body).await,
        }
    }

    async fn compare_and_swap(
        &self,
        key: &ObjectKey,
        expected: &ObjectVersion,
        body: PutPayload,
    ) -> Result<ObjectVersion> {
        if !expected.is_usable() {
            return Err(RemoteError::MissingVersionToken { key: key.clone() });
        }
        self.check_write_size(key, &body)?;
        let mode = PutMode::Update(expected.as_update_version());
        match self
            .clients
            .conditional
            .put_opts(&self.path(key), body, PutOptions::from(mode))
            .await
        {
            Ok(result) => Ok(version_from_put(result)),
            Err(StoreError::AlreadyExists { .. } | StoreError::Precondition { .. }) => {
                Err(RemoteError::CasConflict { key: key.clone() })
            }
            Err(error @ (StoreError::NotSupported { .. } | StoreError::NotImplemented)) => {
                Err(RemoteError::CasUnsupported {
                    key: key.clone(),
                    reason: error.to_string(),
                })
            }
            Err(source) => Err(RemoteError::AmbiguousWrite {
                operation: "compare-and-swap",
                key: key.clone(),
                source,
            }),
        }
    }
}

#[async_trait]
impl RemoteStoreMaintenance for ObjectStoreRemoteStore {
    async fn list(&self, prefix: &ObjectKey) -> Result<Vec<RemoteObjectMetadata>> {
        let scoped_prefix = self.path(prefix);
        let mut stream = self.clients.regular.list(Some(&scoped_prefix));
        let mut objects = Vec::new();
        while let Some(result) = stream.next().await {
            let meta = result.map_err(|source| RemoteError::Backend {
                operation: "LIST",
                key: prefix.clone(),
                source,
            })?;
            let key = self.relative_key(&meta.location)?;
            if !key_is_within_prefix(&key, prefix) {
                continue;
            }
            objects.push(RemoteObjectMetadata::from_parts(
                key,
                meta.size as u64,
                version_from_meta(&meta),
            ));
        }
        objects.sort_by(|left, right| left.key().cmp(right.key()));
        Ok(objects)
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        match self.clients.regular.delete(&self.path(key)).await {
            Ok(()) | Err(StoreError::NotFound { .. }) => Ok(()),
            Err(source) => Err(RemoteError::Backend {
                operation: "DELETE",
                key: key.clone(),
                source,
            }),
        }
    }
}

fn matches_payload_chunk(
    remote: &[u8],
    expected: &[Bytes],
    expected_index: &mut usize,
    expected_offset: &mut usize,
) -> bool {
    let mut remote_offset = 0;
    while remote_offset < remote.len() {
        while expected
            .get(*expected_index)
            .is_some_and(|chunk| *expected_offset == chunk.len())
        {
            *expected_index += 1;
            *expected_offset = 0;
        }
        let Some(expected_chunk) = expected.get(*expected_index) else {
            return false;
        };
        let count = (remote.len() - remote_offset).min(expected_chunk.len() - *expected_offset);
        if remote[remote_offset..remote_offset + count]
            != expected_chunk[*expected_offset..*expected_offset + count]
        {
            return false;
        }
        remote_offset += count;
        *expected_offset += count;
    }
    true
}

fn multipart_parts(payload: &PutPayload, part_size: usize) -> Vec<PutPayload> {
    let mut parts = Vec::with_capacity(payload.content_length().div_ceil(part_size));
    let mut current = Vec::new();
    let mut current_len = 0;
    for chunk in payload {
        let mut chunk = chunk.clone();
        while !chunk.is_empty() {
            let available = part_size - current_len;
            let take = available.min(chunk.len());
            current.push(chunk.split_to(take));
            current_len += take;
            if current_len == part_size {
                parts.push(std::mem::take(&mut current).into_iter().collect());
                current_len = 0;
            }
        }
    }
    if !current.is_empty() {
        parts.push(current.into_iter().collect());
    }
    parts
}

fn version_from_meta(meta: &object_store::ObjectMeta) -> ObjectVersion {
    ObjectVersion::from_parts(meta.e_tag.clone(), meta.version.clone())
}

fn version_from_put(result: PutResult) -> ObjectVersion {
    ObjectVersion::from_parts(result.e_tag, result.version)
}

fn read_error(operation: &'static str, key: &ObjectKey, error: StoreError) -> RemoteError {
    match error {
        StoreError::NotFound { .. } => RemoteError::NotFound { key: key.clone() },
        source => RemoteError::Backend {
            operation,
            key: key.clone(),
            source,
        },
    }
}

/// Conditional-write behavior certified by a real-provider conformance job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3Profile {
    /// Native AWS S3.
    Aws,
    /// Cloudflare R2's S3-compatible API.
    CloudflareR2,
    /// MinIO's S3-compatible API.
    Minio,
}

impl S3Profile {
    fn default_region(self) -> &'static str {
        match self {
            Self::CloudflareR2 => DEFAULT_R2_REGION,
            Self::Aws | Self::Minio => DEFAULT_REGION,
        }
    }

    fn requires_endpoint(self) -> bool {
        matches!(self, Self::CloudflareR2 | Self::Minio)
    }
}

/// Explicit static S3-compatible credentials.
#[derive(Clone)]
pub struct S3Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3Credentials")
            .field("access_key_id", &"[redacted]")
            .field("secret_access_key", &"[redacted]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

impl S3Credentials {
    /// Creates a complete credential tuple.
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Result<Self> {
        let access_key_id = access_key_id.into();
        let secret_access_key = secret_access_key.into();
        if access_key_id.is_empty() || secret_access_key.is_empty() {
            return Err(RemoteError::Configuration {
                reason: "static S3 credentials require both access key and secret".into(),
            });
        }
        Ok(Self {
            access_key_id,
            secret_access_key,
            session_token: session_token.filter(|token| !token.is_empty()),
        })
    }
}

/// Provider configuration used to build one reusable bucket client pool.
#[derive(Debug, Clone)]
pub struct S3RemoteConfig {
    profile: S3Profile,
    bucket: String,
    region: Option<String>,
    endpoint: Option<String>,
    credentials: Option<S3Credentials>,
    request_timeout: Duration,
    connect_timeout: Duration,
    allow_invalid_certificates: bool,
    multipart: Option<MultipartPolicy>,
}

impl S3RemoteConfig {
    /// Creates a profile-bound configuration.
    pub fn new(profile: S3Profile, bucket: impl Into<String>) -> Result<Self> {
        let bucket = bucket.into();
        if bucket.is_empty() {
            return Err(RemoteError::Configuration {
                reason: "S3 bucket must be nonempty".into(),
            });
        }
        Ok(Self {
            profile,
            bucket,
            region: None,
            endpoint: None,
            credentials: None,
            request_timeout: Duration::from_secs(15),
            connect_timeout: Duration::from_secs(3),
            allow_invalid_certificates: false,
            // V1 objects fit in one PutObject; staging is an explicit tradeoff.
            multipart: None,
        })
    }

    /// Overrides the provider's default region.
    pub fn with_region(mut self, region: impl Into<String>) -> Result<Self> {
        let region = region.into();
        if region.is_empty() {
            return Err(RemoteError::Configuration {
                reason: "S3 region must be nonempty".into(),
            });
        }
        self.region = Some(region);
        Ok(self)
    }

    /// Sets an explicit HTTP(S) provider endpoint.
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Result<Self> {
        let endpoint = endpoint.into();
        if !endpoint.starts_with("http://") && !endpoint.starts_with("https://") {
            return Err(RemoteError::Configuration {
                reason: "S3 endpoint must include an http:// or https:// scheme".into(),
            });
        }
        self.endpoint = Some(endpoint);
        Ok(self)
    }

    /// Uses static credentials instead of the ambient AWS credential chain.
    pub fn with_credentials(mut self, credentials: S3Credentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Overrides the per-request and connect timeouts.
    pub fn with_timeouts(mut self, request: Duration, connect: Duration) -> Result<Self> {
        if request.is_zero() || connect.is_zero() {
            return Err(RemoteError::Configuration {
                reason: "S3 timeouts must be nonzero".into(),
            });
        }
        self.request_timeout = request;
        self.connect_timeout = connect;
        Ok(self)
    }

    /// Allows invalid TLS certificates for explicitly configured test endpoints.
    pub fn with_invalid_certificates(mut self, allow: bool) -> Self {
        self.allow_invalid_certificates = allow;
        self
    }

    /// Enables multipart staging on profiles with certified conditional copy.
    pub fn with_multipart_policy(mut self, policy: MultipartPolicy) -> Result<Self> {
        if self.profile == S3Profile::Minio {
            return Err(RemoteError::Configuration {
                reason: "MinIO profile has no certified atomic multipart-copy strategy".into(),
            });
        }
        if self.profile == S3Profile::CloudflareR2 && policy.concurrency > R2_MULTIPART_CONCURRENCY
        {
            return Err(RemoteError::Configuration {
                reason: format!(
                    "Cloudflare R2 multipart concurrency cannot exceed {R2_MULTIPART_CONCURRENCY}"
                ),
            });
        }
        self.multipart = Some(policy);
        Ok(self)
    }

    /// Uses streamed conditional PutObject for every immutable create.
    pub fn without_multipart(mut self) -> Self {
        self.multipart = None;
        self
    }

    /// Builds clients once so many database prefixes can share their HTTP pools.
    pub fn build_pool(&self) -> Result<ObjectStoreClientPool> {
        if self.profile.requires_endpoint() && self.endpoint.is_none() {
            return Err(RemoteError::Configuration {
                reason: format!("{:?} profile requires an explicit endpoint", self.profile),
            });
        }
        if self.allow_invalid_certificates && self.endpoint.is_none() {
            return Err(RemoteError::Configuration {
                reason: "invalid TLS certificates require an explicit endpoint".into(),
            });
        }

        let allow_http = self
            .endpoint
            .as_deref()
            .is_some_and(|endpoint| endpoint.starts_with("http://"));
        let options = ClientOptions::new()
            .with_timeout(self.request_timeout)
            .with_connect_timeout(self.connect_timeout)
            .with_allow_http(allow_http)
            .with_allow_invalid_certificates(self.allow_invalid_certificates);
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(&self.bucket)
            .with_region(
                self.region
                    .as_deref()
                    .unwrap_or_else(|| self.profile.default_region()),
            )
            .with_client_options(options)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_virtual_hosted_style_request(
                self.endpoint.is_none() && self.profile == S3Profile::Aws,
            );

        if let Some(endpoint) = &self.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        builder = match self.profile {
            S3Profile::Aws => builder.with_copy_if_not_exists(S3CopyIfNotExists::Multipart),
            S3Profile::CloudflareR2 => builder.with_copy_if_not_exists(S3CopyIfNotExists::Header(
                "cf-copy-destination-if-none-match".into(),
                "*".into(),
            )),
            S3Profile::Minio => builder,
        };
        if let Some(credentials) = &self.credentials {
            builder = builder
                .with_access_key_id(&credentials.access_key_id)
                .with_secret_access_key(&credentials.secret_access_key);
            if let Some(token) = &credentials.session_token {
                builder = builder.with_token(token);
            }
        }

        let regular = builder
            .clone()
            .with_retry(RetryConfig {
                max_retries: 2,
                retry_timeout: Duration::from_secs(30),
                ..RetryConfig::default()
            })
            .build()
            .map_err(config_error)?;
        // Retrying CAS can turn an applied write into a false clean conflict.
        let conditional = builder
            .with_retry(RetryConfig {
                max_retries: 0,
                retry_timeout: Duration::from_secs(30),
                ..RetryConfig::default()
            })
            .build()
            .map_err(config_error)?;
        let pool = ObjectStoreClientPool::split(Arc::new(regular), Arc::new(conditional));
        Ok(match self.multipart {
            Some(policy) => pool.with_multipart_policy(policy),
            None => pool,
        })
    }

    /// Builds one prefix-scoped adapter directly.
    pub fn build(&self, prefix: Option<ObjectKey>) -> Result<ObjectStoreRemoteStore> {
        Ok(ObjectStoreRemoteStore::new(self.build_pool()?, prefix))
    }
}

fn config_error(error: StoreError) -> RemoteError {
    RemoteError::Configuration {
        reason: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use futures_util::future;
    use object_store::memory::InMemory;

    use crate::remote::conformance::run_remote_store_conformance;

    use super::*;

    fn remote(prefix: Option<&str>) -> ObjectStoreRemoteStore {
        let prefix = prefix.map(|prefix| ObjectKey::parse(prefix).unwrap());
        ObjectStoreRemoteStore::with_store(Arc::new(InMemory::new()), prefix)
    }

    fn multipart_remote() -> ObjectStoreRemoteStore {
        let clients = ObjectStoreClientPool::shared(Arc::new(InMemory::new()))
            .with_multipart_policy(MultipartPolicy::default());
        ObjectStoreRemoteStore::new(clients, None)
    }

    #[tokio::test]
    async fn remote_object_store_adapter_passes_conformance() {
        let store = remote(Some("tenant-a"));
        let key = ObjectKey::parse("probes/object-store").unwrap();
        run_remote_store_conformance(&store, &key).await.unwrap();
    }

    #[tokio::test]
    async fn remote_object_store_create_compares_segmented_payloads_without_flattening() {
        let store = remote(None);
        let key = ObjectKey::parse("objects/segmented").unwrap();
        let body: PutPayload = [
            Bytes::from_static(b"segment-one"),
            Bytes::from_static(b"-segment-two"),
        ]
        .into_iter()
        .collect();

        let first = store.create(&key, body.clone()).await.unwrap();
        let second = store.create(&key, body).await.unwrap();
        assert_eq!(first, second);
        assert!(store
            .create(&key, "different".into())
            .await
            .unwrap_err()
            .is_create_conflict());
    }

    #[tokio::test]
    async fn remote_object_store_multipart_create_is_atomic_and_idempotent() {
        let store = multipart_remote();
        let key = ObjectKey::parse("objects/multipart").unwrap();
        let left_body = Bytes::from(vec![0x5a; DEFAULT_MULTIPART_THRESHOLD + 17]);
        let right_body = Bytes::from(vec![0xa5; DEFAULT_MULTIPART_THRESHOLD + 17]);

        let (left, right) = future::join(
            store.create(&key, left_body.clone().into()),
            store.create(&key, right_body.clone().into()),
        )
        .await;
        let (winner_body, winner_version) = match (left, right) {
            (Ok(version), Err(error)) if error.is_create_conflict() => (left_body, version),
            (Err(error), Ok(version)) if error.is_create_conflict() => (right_body, version),
            outcome => panic!("expected one multipart create winner, got {outcome:?}"),
        };
        assert_eq!(
            store.get(&key).await.unwrap().body(),
            &winner_body,
            "losing multipart create changed the object",
        );
        let repeated = store
            .create(&key, winner_body.clone().into())
            .await
            .unwrap();
        assert_eq!(winner_version, repeated);
        assert_eq!(
            store
                .get_range(
                    &key,
                    DEFAULT_MULTIPART_THRESHOLD as u64..(DEFAULT_MULTIPART_THRESHOLD + 17) as u64,
                )
                .await
                .unwrap(),
            winner_body.slice(DEFAULT_MULTIPART_THRESHOLD..)
        );

        let uploads = ObjectKey::parse("maintenance/uploads").unwrap();
        assert!(store.list(&uploads).await.unwrap().is_empty());
    }

    #[test]
    fn remote_multipart_partitioning_preserves_segmented_bytes() {
        let payload: PutPayload = [
            Bytes::from_static(b"abc"),
            Bytes::from_static(b"defghi"),
            Bytes::from_static(b"jk"),
        ]
        .into_iter()
        .collect();
        let parts = multipart_parts(&payload, 4);
        let flattened = parts
            .into_iter()
            .flat_map(|part| part.into_iter())
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(flattened, b"abcdefghijk");
    }

    #[tokio::test]
    async fn remote_object_store_ranges_are_exact_and_bounded() {
        let store = remote(None);
        let key = ObjectKey::parse("objects/range").unwrap();
        store.create(&key, "0123456789".into()).await.unwrap();
        assert_eq!(store.get_range(&key, 2..6).await.unwrap(), "2345");
        assert!(matches!(
            store.get_range(&key, 8..12).await,
            Err(RemoteError::RangeOutOfBounds { .. })
        ));
        assert!(matches!(
            store.get_range(&key, 10..11).await,
            Err(RemoteError::RangeOutOfBounds { .. })
        ));
        assert!(matches!(
            store.get_range(&key, 4..4).await,
            Err(RemoteError::InvalidRange { .. })
        ));
    }

    #[tokio::test]
    async fn remote_object_store_scopes_maintenance_to_the_configured_prefix() {
        let store = remote(Some("tenant-b"));
        let first = ObjectKey::parse("databases/a/HEAD").unwrap();
        let second = ObjectKey::parse("databases/b/HEAD").unwrap();
        store.create(&first, "a".into()).await.unwrap();
        store.create(&second, "b".into()).await.unwrap();
        let sibling = ObjectKey::parse("databases/ab/HEAD").unwrap();
        store.create(&sibling, "ab".into()).await.unwrap();

        let prefix = ObjectKey::parse("databases/a").unwrap();
        let listed = store.list(&prefix).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key(), &first);
    }

    #[tokio::test]
    async fn remote_object_store_rejects_non_atomic_sizes_before_io() {
        let store = remote(None).with_atomic_put_limit(3).unwrap();
        let key = ObjectKey::parse("objects/too-large").unwrap();
        let error = store.create(&key, "four".into()).await.unwrap_err();
        assert!(matches!(error, RemoteError::AtomicWriteTooLarge { .. }));
        assert!(matches!(
            store.get(&key).await,
            Err(RemoteError::NotFound { .. })
        ));
    }

    #[test]
    fn remote_s3_profiles_require_explicit_compatible_configuration() {
        assert!(S3RemoteConfig::new(S3Profile::CloudflareR2, "bucket")
            .unwrap()
            .build_pool()
            .is_err());
        assert!(S3RemoteConfig::new(S3Profile::Minio, "bucket")
            .unwrap()
            .build_pool()
            .is_err());
        assert!(S3RemoteConfig::new(S3Profile::Aws, "").is_err());
        assert!(S3RemoteConfig::new(S3Profile::Aws, "bucket")
            .unwrap()
            .with_endpoint("localhost:9000")
            .is_err());

        let aws = S3RemoteConfig::new(S3Profile::Aws, "bucket").unwrap();
        let r2 = S3RemoteConfig::new(S3Profile::CloudflareR2, "bucket").unwrap();
        assert!(aws.multipart.is_none(), "normal packs use one PutObject");
        assert!(r2.multipart.is_none(), "normal packs use one PutObject");
        assert!(r2
            .with_multipart_policy(MultipartPolicy::default())
            .is_err());
        let r2_policy = MultipartPolicy::new(
            DEFAULT_MULTIPART_THRESHOLD,
            DEFAULT_MULTIPART_PART_SIZE,
            R2_MULTIPART_CONCURRENCY,
        )
        .unwrap();
        assert!(S3RemoteConfig::new(S3Profile::CloudflareR2, "bucket")
            .unwrap()
            .with_multipart_policy(r2_policy)
            .is_ok());
    }
}
