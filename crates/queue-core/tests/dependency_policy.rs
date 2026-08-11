// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Executable guard for the queue-core dependency and effect boundary.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

const APPROVED_DEPENDENCIES: &[&str] = &[
    "async-trait.workspace = true",
    "serde.workspace = true",
    "serde_json.workspace = true",
    "sha2.workspace = true",
    "thiserror.workspace = true",
];
const APPROVED_DEV_DEPENDENCIES: &[&str] = &["proptest.workspace = true"];

const FORBIDDEN_PRODUCTION_SOURCE: &[&str] = &[
    "anyhow",
    "async_nats",
    "celld_logic",
    "celld_ltx",
    "object_store",
    "std::env",
    "std::fs",
    "std::net",
    "std::process",
    "std::time::Instant",
    "SystemTime",
    "tokio::",
    "v8::",
    "crate::bucket",
    "crate::js",
    "crate::ownership_store",
    "crate::peer_probe",
    "crate::runtime",
    "QueueRuntimeStatus",
    "RuntimeManager",
    "S3Ownership",
];

#[test]
fn dependency_and_effect_boundary_is_enforced() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();

    let dependency_tables = manifest
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with('[') && line.contains("dependencies"))
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        dependency_tables,
        BTreeSet::from([
            "[dependencies]".to_string(),
            "[dev-dependencies]".to_string(),
        ]),
        "queue core may have only its approved production and test dependency tables"
    );
    assert_eq!(
        manifest_table(&manifest, "[dependencies]"),
        APPROVED_DEPENDENCIES
            .iter()
            .map(|entry| (*entry).to_string())
            .collect(),
        "queue-core production dependencies changed; update the architecture contract before changing this allow-list"
    );
    assert_eq!(
        manifest_table(&manifest, "[dev-dependencies]"),
        APPROVED_DEV_DEPENDENCIES
            .iter()
            .map(|entry| (*entry).to_string())
            .collect(),
        "queue-core test dependencies changed; keep test-only tools out of the production graph"
    );

    let mut sources = Vec::new();
    collect_production_sources(root, &mut sources);
    sources.sort();
    assert!(!sources.is_empty(), "queue-core source inventory is empty");
    for source_path in sources {
        let source = fs::read_to_string(&source_path).unwrap();
        for forbidden in FORBIDDEN_PRODUCTION_SOURCE {
            assert!(
                !source.contains(forbidden),
                "{} contains forbidden queue-core production token {forbidden:?}",
                source_path.display()
            );
        }
    }
}

fn manifest_table(manifest: &str, header: &str) -> BTreeSet<String> {
    let mut in_table = false;
    let mut entries = BTreeSet::new();
    for raw_line in manifest.lines() {
        let line = raw_line.trim();
        if line.starts_with('[') {
            in_table = line == header;
            continue;
        }
        if in_table && !line.is_empty() && !line.starts_with('#') {
            entries.insert(line.to_string());
        }
    }
    entries
}

fn collect_production_sources(directory: &Path, sources: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.file_name().and_then(|name| name.to_str()) == Some("tests") {
            continue;
        }
        if path.is_dir() {
            collect_production_sources(&path, sources);
        } else if path.extension().and_then(|extension| extension.to_str()) == Some("rs") {
            sources.push(path);
        }
    }
}
