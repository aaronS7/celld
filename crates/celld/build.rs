// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use std::env;
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_RFC3339_EPOCH: u64 = 253_402_300_799;

fn main() {
    for name in [
        "CELLD_BUILD_VERSION",
        "CELLD_BUILD_COMMIT",
        "CELLD_BUILD_EPOCH",
        "SOURCE_DATE_EPOCH",
    ] {
        println!("cargo:rerun-if-env-changed={name}");
    }

    let package_version = env::var("CARGO_PKG_VERSION").expect("Cargo sets CARGO_PKG_VERSION");
    let version = canonical_version(&package_version);
    let commit = canonical_commit();
    let epoch = canonical_epoch();

    println!("cargo:rustc-env=CELLD_BUILD_VERSION_EMBEDDED={version}");
    println!("cargo:rustc-env=CELLD_BUILD_COMMIT_EMBEDDED={commit}");
    println!("cargo:rustc-env=CELLD_BUILD_EPOCH_EMBEDDED={epoch}");
}

fn nonempty_environment(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn canonical_version(package_version: &str) -> String {
    let supplied =
        nonempty_environment("CELLD_BUILD_VERSION").unwrap_or_else(|| package_version.to_string());
    let supplied = supplied.strip_prefix('v').unwrap_or(&supplied);
    assert_eq!(
        supplied, package_version,
        "CELLD_BUILD_VERSION must match CARGO_PKG_VERSION (an optional leading `v` is accepted)"
    );
    package_version.to_string()
}

fn canonical_commit() -> String {
    let Some(commit) = nonempty_environment("CELLD_BUILD_COMMIT") else {
        return "local".to_string();
    };
    if matches!(commit.as_str(), "local" | "unknown") {
        return "local".to_string();
    }
    assert!(
        matches!(commit.len(), 40 | 64) && commit.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "CELLD_BUILD_COMMIT must be a full 40- or 64-character hexadecimal commit ID"
    );
    commit.to_ascii_lowercase()
}

fn canonical_epoch() -> u64 {
    let epoch = nonempty_environment("CELLD_BUILD_EPOCH")
        .or_else(|| nonempty_environment("SOURCE_DATE_EPOCH"))
        .map(|value| {
            value
                .parse::<u64>()
                .expect("CELLD_BUILD_EPOCH/SOURCE_DATE_EPOCH must be Unix seconds")
        })
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock must be after the Unix epoch")
                .as_secs()
        });
    assert!(
        epoch <= MAX_RFC3339_EPOCH,
        "build epoch must fit an RFC 3339 year through 9999"
    );
    epoch
}
