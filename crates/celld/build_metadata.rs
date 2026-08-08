// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Immutable provenance compiled into the celld executable.
//!
//! These values describe celld itself, not a Worker deployment. Build inputs
//! are normalized by `build.rs`; runtime environment variables cannot replace
//! them after the executable has been built.

use std::sync::OnceLock;

pub const IMPLICIT_BINDING: &str = "CELLD_VERSION_METADATA";
pub const REQUIRED_FEATURE: &str = "version-metadata-v1";

const VERSION: &str = env!("CELLD_BUILD_VERSION_EMBEDDED");
const COMMIT: &str = env!("CELLD_BUILD_COMMIT_EMBEDDED");
const EPOCH: &str = env!("CELLD_BUILD_EPOCH_EMBEDDED");

#[derive(Debug, Eq, PartialEq)]
pub struct BuildMetadata {
    pub version: &'static str,
    pub commit: &'static str,
    pub build_epoch: u64,
    pub id: String,
    pub tag: String,
    pub timestamp: String,
}

pub fn current() -> &'static BuildMetadata {
    static METADATA: OnceLock<BuildMetadata> = OnceLock::new();
    METADATA.get_or_init(|| {
        let epoch = EPOCH
            .parse::<u64>()
            .expect("build.rs emits a valid celld build epoch");
        from_parts(VERSION, COMMIT, epoch)
    })
}

fn from_parts(version: &'static str, commit: &'static str, build_epoch: u64) -> BuildMetadata {
    let id = if commit == "local" {
        format!("{version}+local")
    } else {
        let short = commit
            .get(..12)
            .expect("build.rs emits a full celld commit ID");
        format!("{version}+g{short}")
    };
    BuildMetadata {
        version,
        commit,
        build_epoch,
        id,
        tag: format!("v{version}"),
        timestamp: timestamp_from_epoch(build_epoch),
    }
}

/// Format a non-negative Unix epoch as UTC RFC 3339 without a time-zone or
/// locale dependency. `build.rs` bounds the embedded value to year 9999.
fn timestamp_from_epoch(epoch: u64) -> String {
    let days = i64::try_from(epoch / 86_400).expect("build epoch days fit i64");
    let seconds = epoch % 86_400;
    let hour = seconds / 3_600;
    let minute = (seconds % 3_600) / 60;
    let second = seconds % 60;

    // Howard Hinnant's civil_from_days algorithm, with day zero at 1970-01-01.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.000Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_release_and_local_identity() {
        let release = from_parts("1.2.3", "0123456789abcdef0123456789abcdef01234567", 0);
        assert_eq!(release.id, "1.2.3+g0123456789ab");
        assert_eq!(release.tag, "v1.2.3");
        assert_eq!(release.timestamp, "1970-01-01T00:00:00.000Z");

        let local = from_parts("1.2.3", "local", 951_782_400);
        assert_eq!(local.id, "1.2.3+local");
        assert_eq!(local.timestamp, "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn formats_rfc3339_upper_bound() {
        assert_eq!(
            timestamp_from_epoch(253_402_300_799),
            "9999-12-31T23:59:59.000Z"
        );
    }

    #[test]
    fn embedded_metadata_is_self_consistent() {
        let metadata = current();
        assert_eq!(metadata.tag, format!("v{}", metadata.version));
        assert!(metadata.timestamp.ends_with(".000Z"));
        if metadata.commit == "local" {
            assert_eq!(metadata.id, format!("{}+local", metadata.version));
        } else {
            assert!(metadata.id.starts_with(&format!("{}+g", metadata.version)));
            assert!(matches!(metadata.commit.len(), 40 | 64));
            assert!(metadata.commit.bytes().all(|byte| byte.is_ascii_hexdigit()));
        }
    }

    #[test]
    fn embedded_metadata_matches_supplied_build_environment() {
        let supplied = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let metadata = current();

        if let Some(version) = supplied("CELLD_BUILD_VERSION") {
            assert_eq!(
                metadata.version,
                version.strip_prefix('v').unwrap_or(&version)
            );
        }
        if let Some(commit) = supplied("CELLD_BUILD_COMMIT") {
            let commit = if matches!(commit.as_str(), "local" | "unknown") {
                "local".to_string()
            } else {
                commit.to_ascii_lowercase()
            };
            assert_eq!(metadata.commit, commit);
        }
        if let Some(epoch) = supplied("CELLD_BUILD_EPOCH")
            .or_else(|| supplied("SOURCE_DATE_EPOCH"))
            .map(|value| value.parse::<u64>().unwrap())
        {
            assert_eq!(metadata.build_epoch, epoch);
            assert_eq!(metadata.timestamp, timestamp_from_epoch(epoch));
        }
    }
}
