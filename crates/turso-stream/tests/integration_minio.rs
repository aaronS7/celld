//! Ignored real-provider CAS jobs for MinIO, R2, and AWS S3.
//!
//! MinIO uses `TURSO_STREAM_MINIO_*`; the R2/AWS matrix uses
//! `TURSO_STREAM_S3_PROFILE`, `TURSO_STREAM_S3_*`, and standard `AWS_*` credentials.

#[path = "support/database.rs"]
mod database_support;

use std::time::{SystemTime, UNIX_EPOCH};

use celld_turso_stream::{
    format::{DatabaseId, Generation, ObjectKey},
    remote::{
        MultipartPolicy, RemoteStore, RemoteStoreMaintenance, S3Credentials, S3Profile,
        S3RemoteConfig, WriterRemoteStore, DEFAULT_MULTIPART_CONCURRENCY,
        DEFAULT_MULTIPART_PART_SIZE, DEFAULT_MULTIPART_THRESHOLD, R2_MULTIPART_CONCURRENCY,
    },
    snapshot::{
        load_restore_plan, prepare_initial_snapshot, publish_initial_snapshot, restore_snapshot,
        InitialSnapshotParams, RestoreRequestV1,
    },
};
use database_support::{create_turso_database, query_turso_database};
use futures_util::future;

fn unique_prefix(profile: &str) -> ObjectKey {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    ObjectKey::parse(format!(
        "turso-stream-conformance/{profile}/{}-{nanos}",
        std::process::id()
    ))
    .unwrap()
}

fn credentials(default_key: Option<&str>) -> Option<S3Credentials> {
    let access = std::env::var("AWS_ACCESS_KEY_ID")
        .ok()
        .or_else(|| default_key.map(str::to_owned));
    let secret = std::env::var("AWS_SECRET_ACCESS_KEY")
        .ok()
        .or_else(|| default_key.map(str::to_owned));
    match (access, secret) {
        (Some(access), Some(secret)) => Some(
            S3Credentials::new(access, secret, std::env::var("AWS_SESSION_TOKEN").ok()).unwrap(),
        ),
        (None, None) => None,
        _ => panic!("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together"),
    }
}

fn minio_config() -> S3RemoteConfig {
    let endpoint = std::env::var("TURSO_STREAM_MINIO_ENDPOINT")
        .expect("TURSO_STREAM_MINIO_ENDPOINT is required");
    let bucket =
        std::env::var("TURSO_STREAM_MINIO_BUCKET").unwrap_or_else(|_| "turso-stream".into());
    let mut config = S3RemoteConfig::new(S3Profile::Minio, bucket)
        .unwrap()
        .with_endpoint(endpoint)
        .unwrap();
    if let Some(credentials) = credentials(Some("minioadmin")) {
        config = config.with_credentials(credentials);
    }
    config
}

async fn run_profile(profile_name: &str, config: S3RemoteConfig) {
    let store = config
        .build(Some(unique_prefix(profile_name)))
        .expect("build provider clients");
    let key = ObjectKey::parse("probes/version-token").unwrap();
    let writer = WriterRemoteStore::new_with_cleanup(store, &key)
        .await
        .unwrap_or_else(|error| panic!("{profile_name} remote conformance failed: {error}"));

    let multipart_key = ObjectKey::parse("probes/large-create").unwrap();
    let left_body = vec![0x5a; DEFAULT_MULTIPART_THRESHOLD + 17];
    let right_body = vec![0xa5; DEFAULT_MULTIPART_THRESHOLD + 17];
    let (left, right) = future::join(
        writer.create(&multipart_key, left_body.clone().into()),
        writer.create(&multipart_key, right_body.clone().into()),
    )
    .await;
    let (winner_body, winner_version) = match (left, right) {
        (Ok(version), Err(error)) if error.is_create_conflict() => (left_body, version),
        (Err(error), Ok(version)) if error.is_create_conflict() => (right_body, version),
        outcome => panic!("{profile_name} expected one large-create winner, got {outcome:?}"),
    };
    assert_eq!(
        writer
            .get(&multipart_key)
            .await
            .expect("read large-create winner")
            .body(),
        winner_body.as_slice(),
        "large-create loser changed the object",
    );
    let repeated = writer
        .create(&multipart_key, winner_body.clone().into())
        .await
        .expect("idempotent large create");
    assert_eq!(winner_version, repeated, "large-create token changed");
    assert_eq!(
        writer
            .get_range(
                &multipart_key,
                DEFAULT_MULTIPART_THRESHOLD as u64..(DEFAULT_MULTIPART_THRESHOLD + 17) as u64,
            )
            .await
            .expect("large-create tail"),
        &winner_body[DEFAULT_MULTIPART_THRESHOLD..]
    );
    let uploads = ObjectKey::parse("maintenance/uploads").unwrap();
    assert!(
        writer.inner().list(&uploads).await.unwrap().is_empty(),
        "multipart staging objects were not cleaned up",
    );
    writer
        .inner()
        .delete(&multipart_key)
        .await
        .expect("large-create cleanup");
}

#[tokio::test]
#[ignore = "requires the MinIO real-backend conformance job"]
async fn remote_minio_profile_conformance() {
    run_profile("minio", minio_config()).await;
}

#[tokio::test]
#[ignore = "requires the MinIO real-backend conformance job"]
async fn snapshot_minio_roundtrip() {
    let store = minio_config()
        .build(Some(unique_prefix("minio-snapshot")))
        .expect("build MinIO clients");
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.db");
    let restored = directory.path().join("restored.db");
    let expected_sql = create_turso_database(&source);
    let expected_bytes = std::fs::read(&source).unwrap();
    let database_id = DatabaseId::parse("minio-snapshot").unwrap();
    let generation = Generation::parse("fedcba0987654321fedcba0987654321").unwrap();
    let prepared = prepare_initial_snapshot(
        &source,
        InitialSnapshotParams::new(database_id.clone(), generation),
    )
    .unwrap();

    publish_initial_snapshot(&store, &prepared).await.unwrap();
    let plan = load_restore_plan(
        &store,
        &RestoreRequestV1::new(database_id.clone(), generation),
    )
    .await
    .unwrap();
    restore_snapshot(&store, &plan, &restored).await.unwrap();
    assert_eq!(std::fs::read(&restored).unwrap(), expected_bytes);
    assert_eq!(query_turso_database(&restored), expected_sql);

    store
        .delete(&ObjectKey::head(&database_id))
        .await
        .expect("delete snapshot HEAD");
    store
        .delete(prepared.head().manifest_key())
        .await
        .expect("delete snapshot manifest");
    store
        .delete(prepared.pack_key())
        .await
        .expect("delete snapshot pack");
}

#[tokio::test]
#[ignore = "requires the R2 or AWS real-backend conformance job"]
async fn remote_r2_or_aws_profile_conformance() {
    let profile =
        std::env::var("TURSO_STREAM_S3_PROFILE").expect("TURSO_STREAM_S3_PROFILE is required");
    let (profile_name, profile) = match profile.as_str() {
        "aws" => ("aws", S3Profile::Aws),
        "r2" => ("r2", S3Profile::CloudflareR2),
        other => panic!("TURSO_STREAM_S3_PROFILE must be aws or r2, got {other:?}"),
    };
    let bucket = std::env::var("TURSO_STREAM_S3_BUCKET")
        .expect("TURSO_STREAM_S3_BUCKET is required for provider conformance");
    let mut config = S3RemoteConfig::new(profile, bucket).unwrap();
    if let Ok(endpoint) = std::env::var("TURSO_STREAM_S3_ENDPOINT") {
        config = config.with_endpoint(endpoint).unwrap();
    }
    if let Ok(region) = std::env::var("AWS_REGION") {
        config = config.with_region(region).unwrap();
    }
    if let Some(credentials) = credentials(None) {
        config = config.with_credentials(credentials);
    }
    let concurrency = match profile {
        S3Profile::CloudflareR2 => R2_MULTIPART_CONCURRENCY,
        S3Profile::Aws => DEFAULT_MULTIPART_CONCURRENCY,
        S3Profile::Minio => unreachable!(),
    };
    let multipart = MultipartPolicy::new(
        DEFAULT_MULTIPART_THRESHOLD,
        DEFAULT_MULTIPART_PART_SIZE,
        concurrency,
    )
    .unwrap();
    config = config.with_multipart_policy(multipart).unwrap();
    run_profile(profile_name, config).await;
}
