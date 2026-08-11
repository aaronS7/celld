// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Deterministic queue policy, identity, and resource planning.

mod ids;
mod plan;

pub use ids::{
    derive_consumer_revision, digest, durable_name, resource_names, validate_generation,
    QueueResourceNames,
};
pub use plan::{
    build_resource_plan, normalize_policies, validate_consumer, QueueConsumerConfig,
    QueueConsumerPlan, QueuePlanError, QueuePlanOptions, QueuePlannedResource, QueuePolicy,
    QueuePolicyLimits, QueueResourcePlan, QueueStreamPlan, DEFAULT_MAX_BATCH_SIZE,
    DEFAULT_MAX_BATCH_TIMEOUT, DEFAULT_MAX_RETRIES, DLQ_MAX_MESSAGE_BYTES, MAX_MAX_AGE_SECONDS,
    MAX_MAX_BYTES, MAX_MAX_MESSAGES, MIN_MAX_AGE_SECONDS, MIN_MAX_BYTES,
};
