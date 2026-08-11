// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use super::ids::{digest, durable_name, resource_names, validate_generation};
use crate::control::QueueControlMode;
use crate::lifecycle::{QueueLifecyclePolicy, QueueLifecycleValidationError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const DEFAULT_MAX_BATCH_SIZE: usize = 10;
pub const DEFAULT_MAX_BATCH_TIMEOUT: u64 = 5;
pub const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024;
const DEFAULT_MAX_MESSAGES: u64 = 1_000_000;
pub const MIN_MAX_BYTES: u64 = 1024 * 1024;
pub const MAX_MAX_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
pub const MAX_MAX_MESSAGES: u64 = 100_000_000;
pub const MIN_MAX_AGE_SECONDS: u64 = 60;
pub const MAX_MAX_AGE_SECONDS: u64 = 365 * 24 * 60 * 60;
pub const DLQ_MAX_MESSAGE_BYTES: i32 = 256 * 1024;

fn default_max_batch_size() -> usize {
    DEFAULT_MAX_BATCH_SIZE
}

fn default_max_batch_timeout() -> u64 {
    DEFAULT_MAX_BATCH_TIMEOUT
}

fn default_max_retries() -> u32 {
    DEFAULT_MAX_RETRIES
}

/// Normalized consumer configuration retained in deployment metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConsumerConfig {
    pub queue: String,
    #[serde(default = "default_max_batch_size")]
    pub max_batch_size: usize,
    #[serde(default = "default_max_batch_timeout")]
    pub max_batch_timeout: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
}

/// A normalized logical queue and its durable backlog limits. This is stored
/// in deployment metadata so every fleet node provisions the same queue
/// resources rather than deriving policy from its local environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuePolicy {
    pub queue: String,
    pub max_bytes: u64,
    pub max_messages: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_seconds: Option<u64>,
    #[serde(default)]
    pub lifecycle: QueueLifecyclePolicy,
}

impl QueuePolicy {
    pub fn defaults(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            max_bytes: DEFAULT_MAX_BYTES,
            max_messages: DEFAULT_MAX_MESSAGES,
            max_age_seconds: None,
            lifecycle: QueueLifecyclePolicy::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueStreamPlan {
    pub name: String,
    pub subject: String,
    pub max_bytes: u64,
    pub max_messages: u64,
    pub max_age_seconds: u64,
    pub max_message_bytes: i32,
    pub replicas: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConsumerPlan {
    pub durable_name: String,
    pub filter_subject: String,
    pub ack_wait_seconds: u64,
    pub max_batch: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumer_revision: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuePlannedResource {
    pub logical_queue: String,
    pub policy: QueuePolicy,
    pub primary: QueueStreamPlan,
    pub dlq: QueueStreamPlan,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumer: Option<QueueConsumerPlan>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueResourcePlan {
    pub schema_version: u8,
    pub namespace_digest: String,
    pub deployment_generation: String,
    #[serde(default)]
    pub control_mode: QueueControlMode,
    #[serde(default = "default_compatibility_projection")]
    pub compatibility_projection: bool,
    pub resources: Vec<QueuePlannedResource>,
}

fn default_compatibility_projection() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuePlanOptions {
    pub replicas: usize,
    pub ack_wait_seconds: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuePolicyLimits {
    pub max_bytes: u64,
    pub max_messages: u64,
    pub max_age_seconds: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum QueuePlanError {
    #[error("queue namespace must contain 1-128 bytes")]
    InvalidNamespace,
    #[error("queue plan replicas must be between 1 and 5")]
    InvalidReplicas,
    #[error("queue plan ack_wait_seconds must be between 3 and 600")]
    InvalidAckWait,
    #[error("queue plan contains duplicate policy names")]
    DuplicatePolicy,
    #[error("queue {queue:?} has a consumer but no policy")]
    ConsumerWithoutPolicy { queue: String },
    #[error("queue plan contains duplicate consumers")]
    DuplicateConsumer,
    #[error(
        "queue {queue:?} configures max_age_seconds without a consumer; explicit expiry terminal accounting requires a consumer"
    )]
    ExpiryWithoutConsumer { queue: String },
    #[error("queue deployment generation must use 1-128 letters, digits, `.`, `_`, or `-`")]
    InvalidGeneration,
    #[error("queue {queue:?} has conflicting policies across co-hosted deployments")]
    ConflictingPolicies { queue: String },
    #[error("queue policy name must contain 1-128 bytes")]
    InvalidPolicyName,
    #[error("queue {queue:?} max_bytes is outside celld limits")]
    InvalidPolicyMaxBytes { queue: String },
    #[error("queue {queue:?} max_bytes={actual} exceeds CELLD_NATS_POLICY_MAX_BYTES={limit}")]
    PolicyMaxBytesExceedsLimit {
        queue: String,
        actual: u64,
        limit: u64,
    },
    #[error("queue {queue:?} max_messages is outside celld limits")]
    InvalidPolicyMaxMessages { queue: String },
    #[error(
        "queue {queue:?} max_messages={actual} exceeds CELLD_NATS_POLICY_MAX_MESSAGES={limit}"
    )]
    PolicyMaxMessagesExceedsLimit {
        queue: String,
        actual: u64,
        limit: u64,
    },
    #[error("queue {queue:?} max_age_seconds is outside celld limits")]
    InvalidPolicyMaxAge { queue: String },
    #[error(
        "queue {queue:?} max_age_seconds={actual} exceeds CELLD_NATS_POLICY_MAX_AGE_S={limit}"
    )]
    PolicyMaxAgeExceedsLimit {
        queue: String,
        actual: u64,
        limit: u64,
    },
    #[error("queue {queue:?} lifecycle policy is invalid")]
    InvalidLifecyclePolicy {
        queue: String,
        #[source]
        source: QueueLifecycleValidationError,
    },
    #[error("queue consumer name must contain 1-128 bytes")]
    InvalidConsumerName,
    #[error("queue max_batch_size must be between 1 and 100")]
    InvalidMaxBatchSize,
    #[error("queue max_batch_timeout must be between 0 and 60 seconds")]
    InvalidMaxBatchTimeout,
    #[error("queue max_retries must be between 0 and 100")]
    InvalidMaxRetries,
    #[error(transparent)]
    Serialization(#[from] serde_json::Error),
}

pub fn normalize_policies(
    policies: Vec<QueuePolicy>,
    limits: QueuePolicyLimits,
) -> Result<BTreeMap<String, QueuePolicy>, QueuePlanError> {
    let mut normalized = BTreeMap::new();
    for policy in policies {
        validate_policy(&policy, limits)?;
        match normalized.get(&policy.queue) {
            Some(existing) if existing != &policy => {
                return Err(QueuePlanError::ConflictingPolicies {
                    queue: policy.queue,
                });
            }
            Some(_) => {}
            None => {
                normalized.insert(policy.queue.clone(), policy);
            }
        }
    }
    Ok(normalized)
}

fn validate_policy(policy: &QueuePolicy, limits: QueuePolicyLimits) -> Result<(), QueuePlanError> {
    if policy.queue.is_empty() || policy.queue.len() > 128 {
        return Err(QueuePlanError::InvalidPolicyName);
    }
    if !(MIN_MAX_BYTES..=MAX_MAX_BYTES).contains(&policy.max_bytes) {
        return Err(QueuePlanError::InvalidPolicyMaxBytes {
            queue: policy.queue.clone(),
        });
    }
    if policy.max_bytes > limits.max_bytes {
        return Err(QueuePlanError::PolicyMaxBytesExceedsLimit {
            queue: policy.queue.clone(),
            actual: policy.max_bytes,
            limit: limits.max_bytes,
        });
    }
    if !(1..=MAX_MAX_MESSAGES).contains(&policy.max_messages) {
        return Err(QueuePlanError::InvalidPolicyMaxMessages {
            queue: policy.queue.clone(),
        });
    }
    if policy.max_messages > limits.max_messages {
        return Err(QueuePlanError::PolicyMaxMessagesExceedsLimit {
            queue: policy.queue.clone(),
            actual: policy.max_messages,
            limit: limits.max_messages,
        });
    }
    if let Some(max_age) = policy.max_age_seconds {
        if !(MIN_MAX_AGE_SECONDS..=MAX_MAX_AGE_SECONDS).contains(&max_age) {
            return Err(QueuePlanError::InvalidPolicyMaxAge {
                queue: policy.queue.clone(),
            });
        }
        if max_age > limits.max_age_seconds {
            return Err(QueuePlanError::PolicyMaxAgeExceedsLimit {
                queue: policy.queue.clone(),
                actual: max_age,
                limit: limits.max_age_seconds,
            });
        }
    }
    policy
        .lifecycle
        .validate()
        .map_err(|source| QueuePlanError::InvalidLifecyclePolicy {
            queue: policy.queue.clone(),
            source,
        })?;
    Ok(())
}

pub fn validate_consumer(config: &QueueConsumerConfig) -> Result<(), QueuePlanError> {
    if config.queue.is_empty() || config.queue.len() > 128 {
        return Err(QueuePlanError::InvalidConsumerName);
    }
    if !(1..=100).contains(&config.max_batch_size) {
        return Err(QueuePlanError::InvalidMaxBatchSize);
    }
    if config.max_batch_timeout > 60 {
        return Err(QueuePlanError::InvalidMaxBatchTimeout);
    }
    if config.max_retries > 100 {
        return Err(QueuePlanError::InvalidMaxRetries);
    }
    Ok(())
}

pub fn build_resource_plan(
    namespace: &str,
    policies: Vec<QueuePolicy>,
    consumers: Vec<QueueConsumerConfig>,
    options: QueuePlanOptions,
    generation: Option<String>,
) -> Result<QueueResourcePlan, QueuePlanError> {
    if namespace.is_empty() || namespace.len() > 128 {
        return Err(QueuePlanError::InvalidNamespace);
    }
    if !(1..=5).contains(&options.replicas) {
        return Err(QueuePlanError::InvalidReplicas);
    }
    if !(3..=600).contains(&options.ack_wait_seconds) {
        return Err(QueuePlanError::InvalidAckWait);
    }
    let namespace_digest = digest(namespace);
    let mut policy_map = BTreeMap::new();
    for policy in policies {
        if policy_map.insert(policy.queue.clone(), policy).is_some() {
            return Err(QueuePlanError::DuplicatePolicy);
        }
    }
    let mut consumer_map = BTreeMap::new();
    for consumer in consumers {
        validate_consumer(&consumer)?;
        if !policy_map.contains_key(&consumer.queue) {
            return Err(QueuePlanError::ConsumerWithoutPolicy {
                queue: consumer.queue,
            });
        }
        if consumer_map
            .insert(consumer.queue.clone(), consumer)
            .is_some()
        {
            return Err(QueuePlanError::DuplicateConsumer);
        }
    }
    for policy in policy_map.values() {
        if policy.max_age_seconds.is_some() && !consumer_map.contains_key(&policy.queue) {
            return Err(QueuePlanError::ExpiryWithoutConsumer {
                queue: policy.queue.clone(),
            });
        }
    }
    let resources = policy_map
        .into_values()
        .map(|policy| {
            let names = resource_names(&namespace_digest, &policy.queue);
            let max_bytes = policy.max_bytes;
            let max_messages = policy.max_messages;
            let max_age_seconds = policy.max_age_seconds.unwrap_or_default();
            let stream = |name: String, subject: String, max_message_bytes| QueueStreamPlan {
                name,
                subject,
                max_bytes,
                max_messages,
                max_age_seconds,
                max_message_bytes,
                replicas: options.replicas,
            };
            let consumer = consumer_map
                .get(&policy.queue)
                .map(|consumer| QueueConsumerPlan {
                    durable_name: durable_name(&policy.queue),
                    filter_subject: names.subject.clone(),
                    ack_wait_seconds: options.ack_wait_seconds,
                    max_batch: consumer.max_batch_size,
                    consumer_revision: None,
                });
            QueuePlannedResource {
                logical_queue: policy.queue.clone(),
                policy,
                primary: stream(names.stream_name, names.subject, 128 * 1024),
                dlq: QueueStreamPlan {
                    max_age_seconds: 0,
                    ..stream(
                        names.dlq_stream_name,
                        names.dlq_subject,
                        DLQ_MAX_MESSAGE_BYTES,
                    )
                },
                consumer,
            }
        })
        .collect::<Vec<_>>();
    let computed = digest(&serde_json::to_string(&resources)?)[..24].to_string();
    let deployment_generation = generation.unwrap_or(computed);
    validate_generation(&deployment_generation)?;
    Ok(QueueResourcePlan {
        schema_version: 1,
        namespace_digest,
        deployment_generation,
        control_mode: QueueControlMode::Legacy,
        compatibility_projection: true,
        resources,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_plan_wire_and_generation_are_golden() {
        let plan = build_resource_plan(
            "fleet",
            Vec::new(),
            Vec::new(),
            QueuePlanOptions {
                replicas: 3,
                ack_wait_seconds: 60,
            },
            None,
        )
        .unwrap();

        assert_eq!(plan.deployment_generation, "4f53cda18c2baa0c0354bb5f");
        assert_eq!(
            serde_json::to_string(&plan).unwrap(),
            r#"{"schema_version":1,"namespace_digest":"5eb2ce291c7d227dd684ec83f9ddc05776e2fe9a0c4e62927b4592383e66fb28","deployment_generation":"4f53cda18c2baa0c0354bb5f","control_mode":"legacy","compatibility_projection":true,"resources":[]}"#
        );
    }

    #[test]
    fn plan_failures_are_typed_without_changing_messages() {
        let error = build_resource_plan(
            "",
            Vec::new(),
            Vec::new(),
            QueuePlanOptions {
                replicas: 1,
                ack_wait_seconds: 30,
            },
            None,
        )
        .unwrap_err();
        assert!(matches!(error, QueuePlanError::InvalidNamespace));
        assert_eq!(
            error.to_string(),
            "queue namespace must contain 1-128 bytes"
        );

        let mut policy = QueuePolicy::defaults("jobs");
        policy.max_age_seconds = Some(60);
        let error = build_resource_plan(
            "fleet",
            vec![policy],
            Vec::new(),
            QueuePlanOptions {
                replicas: 1,
                ack_wait_seconds: 30,
            },
            None,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            QueuePlanError::ExpiryWithoutConsumer { ref queue } if queue == "jobs"
        ));
        assert_eq!(
            error.to_string(),
            "queue \"jobs\" configures max_age_seconds without a consumer; explicit expiry terminal accounting requires a consumer"
        );
    }
}
