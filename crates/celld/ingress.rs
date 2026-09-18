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
use std::collections::{BTreeMap, BTreeSet};

pub const CATALOG_KEY: &str = "deploy/ingress.json";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Catalog {
    pub schema_version: u32,
    pub hosts: BTreeMap<String, String>,
    pub workers: BTreeMap<String, DeployPointer>,
    /// Apps whose scheduler may have persisted an alarm. Retain on trigger
    /// removal so a fresh node can disarm it without waking every HTTP app.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub cron_workers: BTreeSet<String>,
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
            matches!(self.schema_version, 1 | 2),
            "unsupported ingress catalog version"
        );
        anyhow::ensure!(!self.workers.is_empty(), "ingress catalog has no Workers");
        anyhow::ensure!(
            self.schema_version >= 2 || !self.hosts.is_empty(),
            "v1 ingress catalog has no hostnames"
        );
        anyhow::ensure!(
            self.cron_workers
                .iter()
                .all(|script| self.workers.contains_key(script)),
            "cron scheduler names a missing Worker"
        );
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
        let migrating = previous.is_none();
        let (mut catalog, token) = match previous {
            Some((bytes, token)) => {
                let catalog: Catalog = serde_json::from_slice(&bytes)?;
                catalog.validate()?;
                (catalog, Some(token))
            }
            None => (
                Catalog {
                    schema_version: 1,
                    hosts: BTreeMap::new(),
                    workers: BTreeMap::new(),
                    cron_workers: BTreeSet::new(),
                },
                None,
            ),
        };
        // v2 allows background-only fleets and per-Worker event lifecycles.
        catalog.schema_version = 2;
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
        let mut pending = catalog.workers.keys().cloned().collect::<Vec<_>>();
        let mut consumers = BTreeMap::new();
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
            if !manifest.crons.is_empty() {
                catalog.cron_workers.insert(name.clone());
            }
            crate::protocol::validate_queue_manifest(&manifest)?;
            for consumer in &manifest.queue_consumers {
                if let Some(owner) = consumers.insert(consumer.queue.clone(), name.clone()) {
                    bail!(
                        "queue {:?} is consumed by both {owner} and {name}",
                        consumer.queue
                    );
                }
            }
            if let Some(bindings) = manifest
                .raw_metadata
                .get("bindings")
                .and_then(serde_json::Value::as_array)
            {
                for binding in bindings {
                    if migrating
                        && binding.get("type").and_then(serde_json::Value::as_str) == Some("queue")
                    {
                        if let Some(queue) =
                            binding.get("queue").and_then(serde_json::Value::as_str)
                        {
                            if let Some(consumer) =
                                crate::fleet::load_queue_consumer_attachment(bucket, queue).await?
                            {
                                let target = consumer.script_name.clone();
                                catalog
                                    .workers
                                    .entry(target.clone())
                                    .or_insert(DeployPointer {
                                        script_name: Some(target.clone()),
                                        version: consumer.version,
                                        prefix: consumer.prefix,
                                        rollout: Rollout { percent: 100 },
                                    });
                                pending.push(target);
                            }
                        }
                    }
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
            cron_workers: BTreeSet::new(),
        };
        assert_eq!(catalog.select("https://CHAT.test.:8443/path"), Some("chat"));
        assert_eq!(catalog.select("https://chat.test.evil/"), None);
    }
}
