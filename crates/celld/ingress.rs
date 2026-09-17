// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Fleet hostname routes and independently published Worker versions.
//!
//! One CAS commits a catalog revision. Routes name stable scripts, while
//! Worker entries pin immutable deployments. Updating a script never changes
//! another script's version or promotes it to the legacy default application.

use crate::bucket::Bucket;
use crate::protocol::{DeployPointer, Rollout};
use anyhow::{bail, Context};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const CATALOG_KEY: &str = "deploy/ingress.json";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Catalog {
    pub schema_version: u32,
    pub hosts: BTreeMap<String, String>,
    pub workers: BTreeMap<String, DeployPointer>,
}

/// Exact DNS hosts only. Ports belong to the listener, not the route key.
pub fn normalize_host(value: &str) -> anyhow::Result<String> {
    let host = value
        .strip_suffix('.')
        .unwrap_or(value)
        .to_ascii_lowercase();
    anyhow::ensure!(
        !host.is_empty() && host.len() <= 253 && host.split('.').all(|label| {
            !label.is_empty() && label.len() <= 63
                && !label.starts_with('-') && !label.ends_with('-')
                && label.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        }),
        "invalid hostname {value:?}; use an exact DNS hostname without a scheme, port, path, or wildcard"
    );
    Ok(host)
}

impl Catalog {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.schema_version == 1,
            "unsupported ingress catalog version"
        );
        anyhow::ensure!(!self.hosts.is_empty(), "ingress catalog has no hostnames");
        for (host, script) in &self.hosts {
            anyhow::ensure!(
                normalize_host(host)? == *host,
                "hostname is not canonical: {host}"
            );
            anyhow::ensure!(
                self.workers.contains_key(script),
                "hostname {host} names missing Worker {script}"
            );
        }
        for (script, pointer) in &self.workers {
            anyhow::ensure!(
                crate::deploy::valid_script_name(script),
                "invalid Worker name: {script}"
            );
            anyhow::ensure!(
                pointer.script_name.as_deref() == Some(script),
                "ingress Worker identity mismatch: {script}"
            );
            anyhow::ensure!(
                pointer.prefix == format!("deploy/{script}/{}", pointer.version)
                    && !pointer.version.is_empty()
                    && pointer.version.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid deployment reference for {script}"
            );
        }
        Ok(())
    }

    pub fn pointer(&self) -> DeployPointer {
        let bytes = serde_json::to_vec(self).expect("catalog serialization");
        DeployPointer {
            script_name: None,
            version: format!("{:x}", Sha256::digest(bytes)),
            prefix: CATALOG_KEY.to_string(),
            rollout: Rollout { percent: 100 },
        }
    }

    pub fn select(&self, url: &str) -> Option<&str> {
        let url = url::Url::parse(url).ok()?;
        let host = normalize_host(url.host_str()?).ok()?;
        self.hosts.get(&host).map(String::as_str)
    }
}

pub async fn read(bucket: &Bucket) -> anyhow::Result<Option<Catalog>> {
    let Some((bytes, _)) = bucket.get(CATALOG_KEY).await? else {
        return Ok(None);
    };
    let catalog: Catalog = serde_json::from_slice(&bytes).context("decode ingress catalog")?;
    catalog.validate()?;
    Ok(Some(catalog))
}

/// Merge unrelated concurrent deployments without losing either one. A
/// competing update of the same script is refused rather than overwritten.
pub async fn publish(
    bucket: &Bucket,
    pointer: DeployPointer,
    hosts: &[String],
) -> anyhow::Result<()> {
    let script = pointer.script_name.clone().context("Worker has no name")?;
    let hosts = hosts
        .iter()
        .map(|host| normalize_host(host))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut expected = None;
    for attempt in 0..8 {
        let previous = bucket.get(CATALOG_KEY).await?;
        let (mut catalog, token) = match previous {
            Some((bytes, token)) => {
                let catalog: Catalog = serde_json::from_slice(&bytes)?;
                catalog.validate()?;
                (catalog, Some(token))
            }
            None if hosts.is_empty() => return Ok(()),
            None => (
                Catalog {
                    schema_version: 1,
                    hosts: BTreeMap::new(),
                    workers: BTreeMap::new(),
                },
                None,
            ),
        };
        let current = catalog.workers.get(&script).map(|p| p.prefix.clone());
        if attempt == 0 {
            expected = current.clone();
        } else if current != expected && current.as_deref() != Some(&pointer.prefix) {
            bail!("another deployment of {script} won the ingress catalog update; deploy again");
        }
        for host in &hosts {
            if let Some(owner) = catalog.hosts.get(host) {
                anyhow::ensure!(
                    owner == &script,
                    "hostname {host} already belongs to {owner}"
                );
            }
            catalog.hosts.insert(host.clone(), script.clone());
        }
        catalog.workers.insert(script.clone(), pointer.clone());
        // A first hostname deployment can bind components that were staged
        // with --component. Pin their exact manifests in the same commit;
        // readers must never resolve mutable named pointers mid-snapshot.
        let mut pending = vec![script.clone()];
        let mut visited = std::collections::BTreeSet::new();
        while let Some(name) = pending.pop() {
            if !visited.insert(name.clone()) {
                continue;
            }
            let reference = &catalog.workers[&name];
            let key = format!("{}/manifest.json", reference.prefix);
            let (bytes, _) = bucket
                .get(&key)
                .await?
                .with_context(|| format!("missing manifest {key}"))?;
            let manifest: crate::protocol::Manifest = serde_json::from_slice(&bytes)?;
            anyhow::ensure!(
                manifest.script_name == name && manifest.version == reference.version,
                "manifest identity mismatch for {name}"
            );
            anyhow::ensure!(
                manifest.crons.is_empty()
                    && manifest.queue_consumers.is_empty()
                    && !manifest
                        .required_features
                        .iter()
                        .any(|f| f == crate::protocol::FEATURE_QUEUES_V1
                            || f == crate::protocol::FEATURE_CONTAINERS_V1),
                "hostname fleets do not yet support cron, Queues or Containers ({name})"
            );
            if let Some(bindings) = manifest
                .raw_metadata
                .get("bindings")
                .and_then(serde_json::Value::as_array)
            {
                for binding in bindings {
                    if binding.get("type").and_then(serde_json::Value::as_str) != Some("service") {
                        continue;
                    }
                    let target = binding
                        .get("service")
                        .and_then(serde_json::Value::as_str)
                        .context("service has no target")?;
                    anyhow::ensure!(
                        crate::deploy::valid_script_name(target),
                        "invalid service target {target}"
                    );
                    if !catalog.workers.contains_key(target) {
                        let key = format!("deploy/{target}/current.json");
                        let (bytes, _) = bucket.get(&key).await?.with_context(|| {
                            format!("deploy service target {target} with --component first")
                        })?;
                        let mut reference: DeployPointer = serde_json::from_slice(&bytes)?;
                        reference.script_name = Some(target.to_string());
                        catalog.workers.insert(target.to_string(), reference);
                    }
                    pending.push(target.to_string());
                }
            }
        }
        catalog.validate()?;
        if bucket
            .put_cas(
                CATALOG_KEY,
                serde_json::to_vec_pretty(&catalog)?,
                token.as_deref(),
            )
            .await?
            .is_some()
        {
            return Ok(());
        }
    }
    bail!("ingress catalog remained busy; deploy again")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hostname_routes_use_canonical_exact_hosts() {
        assert_eq!(
            normalize_host("CHAT.Example.COM.").unwrap(),
            "chat.example.com"
        );
        for invalid in [
            "",
            "*.test",
            "chat.test:8080",
            "https://chat.test",
            "a/b",
            "a..test",
            "-a.test",
            "a_.test",
        ] {
            assert!(normalize_host(invalid).is_err(), "{invalid}");
        }
        let catalog = Catalog {
            schema_version: 1,
            hosts: BTreeMap::from([("chat.test".into(), "chat".into())]),
            workers: BTreeMap::new(),
        };
        assert_eq!(catalog.select("https://CHAT.test.:8443/path"), Some("chat"));
        assert_eq!(catalog.select("https://chat.test.evil/"), None);
    }
}
