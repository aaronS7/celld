// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Local-filesystem and S3-compatible storage for queue archives.

use anyhow::{bail, Context};
use bytes::Bytes;
use celld_queue_core::hibernation::{digest_bytes, QueueArchiveObjectPointer};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

/// Process-owned settings needed to open an S3-compatible archive bucket.
///
/// Sampling the environment at the admin boundary keeps archive records and
/// validation independent from process configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ArchiveConfig {
    endpoint: Option<String>,
    region: String,
}

impl ArchiveConfig {
    pub(crate) fn from_env() -> Self {
        Self {
            endpoint: std::env::var("S3_ENDPOINT").ok(),
            region: std::env::var("AWS_REGION")
                .ok()
                .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
                .unwrap_or_else(|| "us-east-1".to_string()),
        }
    }

    fn open_bucket(&self, bucket: &str) -> anyhow::Result<crate::bucket::Bucket> {
        crate::bucket::Bucket::open(
            bucket,
            self.endpoint.as_deref(),
            &self.region,
            None,
            Some("celld-queue-archive"),
        )
    }
}

/// Immutable archive objects backed by a local directory for development or
/// an S3-compatible bucket for production. Snapshot chunks and descriptors are
/// create-only; `manifest.json` is the final readiness pointer.
pub(crate) struct QueueArchiveStore {
    backend: QueueArchiveStoreBackend,
    manifest_uri: String,
}

enum QueueArchiveStoreBackend {
    Local {
        final_root: PathBuf,
        write_root: PathBuf,
    },
    S3 {
        bucket: crate::bucket::Bucket,
        prefix: String,
    },
}

impl QueueArchiveStore {
    pub(crate) fn target_manifest_uri(target: &str) -> anyhow::Result<String> {
        if let Some((bucket, prefix)) = parse_s3_root(target)? {
            Ok(format!("s3://{bucket}/{prefix}/manifest.json"))
        } else {
            file_manifest_uri(&absolute_path(Path::new(target))?)
        }
    }

    pub(crate) async fn create(
        config: &ArchiveConfig,
        target: &str,
        operation_id: &str,
    ) -> anyhow::Result<Self> {
        celld_queue_core::hibernation::validate_operation_id(operation_id)
            .map_err(anyhow::Error::from)?;
        if let Some((bucket_name, prefix)) = parse_s3_root(target)? {
            let bucket = config.open_bucket(&bucket_name)?;
            bucket.validate().await?;
            let manifest_uri = format!("s3://{bucket_name}/{prefix}/manifest.json");
            return Ok(Self {
                backend: QueueArchiveStoreBackend::S3 { bucket, prefix },
                manifest_uri,
            });
        }

        let final_root = absolute_path(Path::new(target))?;
        let name = final_root
            .file_name()
            .and_then(|name| name.to_str())
            .context("archive output needs a UTF-8 final path component")?;
        let parent = final_root.parent().unwrap_or_else(|| Path::new("/"));
        let staging = parent.join(format!(".{name}.partial-{operation_id}"));
        let write_root = if final_root.exists() {
            if !final_root.is_dir() || !final_root.join("manifest.json").is_file() {
                bail!(
                    "archive output {} exists without a sealed manifest",
                    final_root.display()
                );
            }
            final_root.clone()
        } else {
            if !staging.exists() {
                std::fs::create_dir(&staging).with_context(|| {
                    format!("create archive staging directory {}", staging.display())
                })?;
            } else if !staging.is_dir() {
                bail!(
                    "archive staging path {} is not a directory",
                    staging.display()
                );
            }
            staging
        };
        let manifest_uri = Self::target_manifest_uri(target)?;
        Ok(Self {
            backend: QueueArchiveStoreBackend::Local {
                final_root,
                write_root,
            },
            manifest_uri,
        })
    }

    pub(crate) async fn open_manifest(
        config: &ArchiveConfig,
        manifest_uri: &str,
    ) -> anyhow::Result<Self> {
        if let Some(rest) = manifest_uri.strip_prefix("s3://") {
            let (bucket_name, key) = rest
                .split_once('/')
                .context("S3 archive manifest URI must include a bucket and key")?;
            let prefix = key
                .strip_suffix("/manifest.json")
                .context("S3 archive URI must end in /manifest.json")?;
            validate_s3_parts(bucket_name, prefix)?;
            let bucket = config.open_bucket(bucket_name)?;
            bucket.validate().await?;
            return Ok(Self {
                backend: QueueArchiveStoreBackend::S3 {
                    bucket,
                    prefix: prefix.to_string(),
                },
                manifest_uri: manifest_uri.to_string(),
            });
        }
        let raw = manifest_uri
            .strip_prefix("file:")
            .context("archive manifest URI must use file: or s3:")?;
        let manifest = PathBuf::from(raw);
        if !manifest.is_absolute()
            || manifest.file_name().and_then(|name| name.to_str()) != Some("manifest.json")
        {
            bail!("file archive URI must be an absolute manifest.json path");
        }
        let final_root = manifest
            .parent()
            .context("file archive manifest has no parent directory")?
            .to_path_buf();
        Ok(Self {
            backend: QueueArchiveStoreBackend::Local {
                write_root: final_root.clone(),
                final_root,
            },
            manifest_uri: manifest_uri.to_string(),
        })
    }

    pub(crate) fn manifest_uri(&self) -> &str {
        &self.manifest_uri
    }

    pub(crate) async fn put_immutable(
        &self,
        key: &str,
        body: Bytes,
    ) -> anyhow::Result<QueueArchiveObjectPointer> {
        QueueArchiveObjectPointer::validate_key(key).map_err(anyhow::Error::from)?;
        if body.is_empty() {
            bail!("archive object {key} cannot be empty");
        }
        let digest = digest_bytes(&body);
        let pointer = QueueArchiveObjectPointer {
            key: key.to_string(),
            bytes: body.len() as u64,
            sha256: digest.clone(),
        };
        pointer.validate().map_err(anyhow::Error::from)?;
        match &self.backend {
            QueueArchiveStoreBackend::Local { write_root, .. } => {
                let path = write_root.join(key);
                ensure_descendant(write_root, &path)?;
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).with_context(|| {
                        format!("create archive directory {}", parent.display())
                    })?;
                }
                match OpenOptions::new().write(true).create_new(true).open(&path) {
                    Ok(mut file) => {
                        file.write_all(&body)?;
                        file.sync_all()?;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                        let existing = std::fs::read(&path).with_context(|| {
                            format!("read existing archive object {}", path.display())
                        })?;
                        if !constant_time_eq(digest_bytes(&existing).as_bytes(), digest.as_bytes())
                        {
                            bail!(
                                "immutable archive object {} already differs",
                                path.display()
                            );
                        }
                    }
                    Err(error) => {
                        return Err(error)
                            .with_context(|| format!("create archive object {}", path.display()));
                    }
                }
            }
            QueueArchiveStoreBackend::S3 { bucket, prefix } => {
                let object_key = format!("{prefix}/{key}");
                match bucket.put_cas(&object_key, body.clone(), None).await? {
                    Some(_) => {}
                    None => {
                        let (existing, _) = bucket.get(&object_key).await?.with_context(|| {
                            format!(
                                "immutable archive object s3://{}/{object_key} disappeared",
                                bucket.name
                            )
                        })?;
                        if !constant_time_eq(digest_bytes(&existing).as_bytes(), digest.as_bytes())
                        {
                            bail!(
                                "immutable archive object s3://{}/{object_key} already differs",
                                bucket.name
                            );
                        }
                    }
                }
            }
        }
        Ok(pointer)
    }

    pub(crate) async fn get_verified(
        &self,
        pointer: &QueueArchiveObjectPointer,
    ) -> anyhow::Result<Bytes> {
        pointer.validate().map_err(anyhow::Error::from)?;
        let bytes = self
            .get(&pointer.key)
            .await?
            .with_context(|| format!("archive object {} is missing", pointer.key))?;
        let digest = digest_bytes(&bytes);
        if bytes.len() as u64 != pointer.bytes
            || !constant_time_eq(digest.as_bytes(), pointer.sha256.as_bytes())
        {
            bail!(
                "archive object {} failed size or SHA-256 validation",
                pointer.key
            );
        }
        Ok(bytes)
    }

    async fn get(&self, key: &str) -> anyhow::Result<Option<Bytes>> {
        match &self.backend {
            QueueArchiveStoreBackend::Local { write_root, .. } => {
                let path = write_root.join(key);
                ensure_descendant(write_root, &path)?;
                match std::fs::read(&path) {
                    Ok(bytes) => Ok(Some(Bytes::from(bytes))),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error)
                        .with_context(|| format!("read archive object {}", path.display())),
                }
            }
            QueueArchiveStoreBackend::S3 { bucket, prefix } => Ok(bucket
                .get(&format!("{prefix}/{key}"))
                .await?
                .map(|(bytes, _)| bytes)),
        }
    }

    pub(crate) async fn publish_manifest(
        &mut self,
        body: Bytes,
    ) -> anyhow::Result<QueueArchiveObjectPointer> {
        let pointer = self.put_immutable("manifest.json", body).await?;
        if let QueueArchiveStoreBackend::Local {
            final_root,
            write_root,
        } = &mut self.backend
        {
            if write_root != final_root {
                if final_root.exists() {
                    bail!(
                        "archive output {} appeared concurrently",
                        final_root.display()
                    );
                }
                std::fs::rename(&*write_root, &*final_root).with_context(|| {
                    format!(
                        "publish archive {} from {}",
                        final_root.display(),
                        write_root.display()
                    )
                })?;
                if let Some(parent) = final_root.parent() {
                    OpenOptions::new()
                        .read(true)
                        .open(parent)
                        .and_then(|directory| directory.sync_all())
                        .with_context(|| format!("sync archive parent {}", parent.display()))?;
                }
                *write_root = final_root.clone();
            }
        }
        Ok(pointer)
    }

    pub(crate) async fn read_manifest(&self, expected_sha256: &str) -> anyhow::Result<Bytes> {
        QueueArchiveObjectPointer::validate_sha256(expected_sha256).map_err(anyhow::Error::from)?;
        let bytes = self
            .get("manifest.json")
            .await?
            .context("archive manifest is missing")?;
        let observed = digest_bytes(&bytes);
        if !constant_time_eq(observed.as_bytes(), expected_sha256.as_bytes()) {
            bail!("archive manifest failed SHA-256 validation");
        }
        Ok(bytes)
    }
}

fn parse_s3_root(target: &str) -> anyhow::Result<Option<(String, String)>> {
    let Some(rest) = target.strip_prefix("s3://") else {
        return Ok(None);
    };
    let (bucket, prefix) = rest
        .split_once('/')
        .context("S3 archive target must include a bucket and prefix")?;
    validate_s3_parts(bucket, prefix)?;
    Ok(Some((
        bucket.to_string(),
        prefix.trim_end_matches('/').to_string(),
    )))
}

fn validate_s3_parts(bucket: &str, prefix: &str) -> anyhow::Result<()> {
    if bucket.is_empty()
        || prefix.is_empty()
        || prefix.starts_with('/')
        || prefix.ends_with('/')
        || prefix
            .split('/')
            .any(|part| part.is_empty() || part == ".." || part == ".")
        || bucket.chars().any(char::is_control)
        || prefix.chars().any(char::is_control)
    {
        bail!("invalid S3 archive bucket or prefix");
    }
    Ok(())
}

fn absolute_path(path: &Path) -> anyhow::Result<PathBuf> {
    if path.as_os_str().is_empty() {
        bail!("archive output path cannot be empty");
    }
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    if path
        .components()
        .any(|component| component == std::path::Component::ParentDir)
    {
        bail!("archive output path cannot contain parent traversal");
    }
    Ok(path)
}

fn file_manifest_uri(root: &Path) -> anyhow::Result<String> {
    if !root.is_absolute() {
        bail!("file archive root must be absolute");
    }
    Ok(format!("file:{}/manifest.json", root.display()))
}

fn ensure_descendant(root: &Path, path: &Path) -> anyhow::Result<()> {
    if !path.starts_with(root) {
        bail!("archive object escaped its root");
    }
    Ok(())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_archive_store_is_immutable_and_publishes_manifest_last() {
        let unique = format!(
            "celld-queue-archive-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let root = std::env::temp_dir().join(unique);
        let target = root.to_str().unwrap();
        let config = ArchiveConfig::from_env();
        let mut store = QueueArchiveStore::create(&config, target, "archive-jobs-1")
            .await
            .unwrap();
        let chunk = store
            .put_immutable("objects/primary/00000000.bin", Bytes::from_static(b"chunk"))
            .await
            .unwrap();
        assert_eq!(
            store.get_verified(&chunk).await.unwrap(),
            Bytes::from_static(b"chunk")
        );
        store
            .put_immutable("objects/primary/00000000.bin", Bytes::from_static(b"chunk"))
            .await
            .unwrap();
        assert!(store
            .put_immutable("objects/primary/00000000.bin", Bytes::from_static(b"other"))
            .await
            .is_err());
        assert!(!root.exists(), "final archive appeared before its manifest");

        let manifest = Bytes::from_static(b"{\"schema_version\":1}");
        let manifest_sha256 = digest_bytes(&manifest);
        store.publish_manifest(manifest.clone()).await.unwrap();
        assert!(root.join("manifest.json").is_file());
        let reopened = QueueArchiveStore::open_manifest(&config, store.manifest_uri())
            .await
            .unwrap();
        assert_eq!(
            reopened.read_manifest(&manifest_sha256).await.unwrap(),
            manifest
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[tokio::test]
    #[ignore = "requires CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT and S3 credentials"]
    async fn s3_archive_store_is_immutable_and_publishes_manifest_last() {
        let root = std::env::var("CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT")
            .expect("set CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT=s3://bucket/prefix");
        let unique = format!(
            "contract-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let target = format!("{}/{unique}", root.trim_end_matches('/'));
        let config = ArchiveConfig::from_env();
        let mut store = QueueArchiveStore::create(&config, &target, "archive-jobs-1")
            .await
            .unwrap();
        let chunk = store
            .put_immutable("objects/primary/00000000.bin", Bytes::from_static(b"chunk"))
            .await
            .unwrap();
        assert_eq!(
            store.get_verified(&chunk).await.unwrap(),
            Bytes::from_static(b"chunk")
        );
        store
            .put_immutable("objects/primary/00000000.bin", Bytes::from_static(b"chunk"))
            .await
            .unwrap();
        assert!(store
            .put_immutable("objects/primary/00000000.bin", Bytes::from_static(b"other"))
            .await
            .is_err());
        assert!(store.get("manifest.json").await.unwrap().is_none());

        let manifest = Bytes::from_static(b"{\"schema_version\":1}");
        let manifest_sha256 = digest_bytes(&manifest);
        store.publish_manifest(manifest.clone()).await.unwrap();
        let reopened = QueueArchiveStore::open_manifest(&config, store.manifest_uri())
            .await
            .unwrap();
        assert_eq!(
            reopened.read_manifest(&manifest_sha256).await.unwrap(),
            manifest
        );
    }
}
