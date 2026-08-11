// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Durable queue-lifecycle records and observe-only idle decisions.
//!
//! The record model and detector deliberately contain no resource mutation.
//! A small repository boundary adapts the record to JetStream KV with
//! compare-and-set semantics, while the detector accepts complete observations
//! as values. This keeps generation, corruption, and boundary-flapping rules
//! executable without a broker.

use crate::model::{QueuePlannedResource, QueueResourcePlan};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const QUEUE_LIFECYCLE_SCHEMA_VERSION: u16 = 1;
const DEFAULT_IDLE_AFTER_SECONDS: u64 = 30 * 60;
const DEFAULT_OBSERVATION_WINDOW_SECONDS: u64 = 60;
const DEFAULT_STABLE_OBSERVATIONS: u16 = 3;
const DEFAULT_ARCHIVE_AFTER_SECONDS: u64 = 7 * 24 * 60 * 60;
pub const MIN_IDLE_AFTER_SECONDS: u64 = 60;
pub const MAX_IDLE_AFTER_SECONDS: u64 = 365 * 24 * 60 * 60;
pub const MAX_ARCHIVE_AFTER_SECONDS: u64 = 10 * 365 * 24 * 60 * 60;
const MAX_CAS_ATTEMPTS: usize = 16;

fn default_idle_after_seconds() -> u64 {
    DEFAULT_IDLE_AFTER_SECONDS
}

fn default_observation_window_seconds() -> u64 {
    DEFAULT_OBSERVATION_WINDOW_SECONDS
}

fn default_stable_observations() -> u16 {
    DEFAULT_STABLE_OBSERVATIONS
}

fn default_archive_after_seconds() -> u64 {
    DEFAULT_ARCHIVE_AFTER_SECONDS
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Per-queue thresholds for the observe-first lifecycle rollout.
///
/// Archive remains disabled by default. Defining its threshold here does not
/// authorize deletion; it only makes the desired policy generation-complete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueLifecyclePolicy {
    /// Opt into consumer dematerialization after the idle proof succeeds.
    ///
    /// The default remains observe-only. Omitting `false` from the canonical
    /// representation keeps records written before IQ-004 digest-compatible.
    #[serde(default, skip_serializing_if = "is_false")]
    pub dormancy_enabled: bool,
    #[serde(default = "default_idle_after_seconds")]
    pub idle_after_seconds: u64,
    #[serde(default = "default_observation_window_seconds")]
    pub observation_window_seconds: u64,
    #[serde(default = "default_stable_observations")]
    pub stable_observations: u16,
    #[serde(default)]
    pub archive_enabled: bool,
    #[serde(default = "default_archive_after_seconds")]
    pub archive_after_seconds: u64,
}

impl Default for QueueLifecyclePolicy {
    fn default() -> Self {
        Self {
            dormancy_enabled: false,
            idle_after_seconds: DEFAULT_IDLE_AFTER_SECONDS,
            observation_window_seconds: DEFAULT_OBSERVATION_WINDOW_SECONDS,
            stable_observations: DEFAULT_STABLE_OBSERVATIONS,
            archive_enabled: false,
            archive_after_seconds: DEFAULT_ARCHIVE_AFTER_SECONDS,
        }
    }
}

impl QueueLifecyclePolicy {
    pub fn validate(&self) -> Result<(), QueueLifecycleValidationError> {
        if !(MIN_IDLE_AFTER_SECONDS..=MAX_IDLE_AFTER_SECONDS).contains(&self.idle_after_seconds) {
            return Err(QueueLifecycleValidationError::InvalidPolicy);
        }
        if !(1..=24 * 60 * 60).contains(&self.observation_window_seconds)
            || !(2..=100).contains(&self.stable_observations)
            || !(self.idle_after_seconds..=MAX_ARCHIVE_AFTER_SECONDS)
                .contains(&self.archive_after_seconds)
        {
            return Err(QueueLifecycleValidationError::InvalidPolicy);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueLifecycleState {
    Active,
    Quiescing,
    Dormant,
    Archiving,
    Hibernated,
    Activating,
    RepairRequired,
    #[serde(other)]
    Unknown,
}

impl QueueLifecycleState {
    pub const REPORTABLE: [Self; 7] = [
        Self::Active,
        Self::Quiescing,
        Self::Dormant,
        Self::Archiving,
        Self::Hibernated,
        Self::Activating,
        Self::RepairRequired,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Quiescing => "quiescing",
            Self::Dormant => "dormant",
            Self::Archiving => "archiving",
            Self::Hibernated => "hibernated",
            Self::Activating => "activating",
            Self::RepairRequired => "repair_required",
            Self::Unknown => "unknown",
        }
    }

    fn requires_operation(self) -> bool {
        matches!(self, Self::Quiescing | Self::Archiving | Self::Activating)
    }

    /// Transitional controller phases can intentionally observe the durable
    /// consumer as absent: quiescing has deleted it but may not yet have
    /// committed `dormant`; archive/delete may have removed it; and activating
    /// may not have recreated it yet.
    pub fn permits_absent_consumer(self) -> bool {
        matches!(
            self,
            Self::Quiescing | Self::Dormant | Self::Archiving | Self::Hibernated | Self::Activating
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct QueueLifecycleActivity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settlement_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redelivery_at_ms: Option<u64>,
    pub plan_change_at_ms: u64,
}

impl QueueLifecycleActivity {
    pub fn latest_at_ms(&self) -> u64 {
        [
            self.ingress_at_ms.unwrap_or_default(),
            self.settlement_at_ms.unwrap_or_default(),
            self.redelivery_at_ms.unwrap_or_default(),
            self.plan_change_at_ms,
        ]
        .into_iter()
        .max()
        .unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueLifecycleOperationLease {
    pub operation_id: String,
    pub owner: String,
    pub generation: u64,
    pub acquired_at_ms: u64,
    pub expires_at_ms: u64,
}

/// Exact control-plane tuple that fenced delivery before a consumer was
/// removed. Activation may only resume from this tuple; an unrelated operator
/// pause or a newer control epoch is never overwritten by lifecycle automation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueDormancyEvidence {
    pub control_operation_id: String,
    pub control_epoch: u64,
    pub control_revision: u64,
    pub control_digest: String,
    pub consumer_deleted_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueArchivePointer {
    pub manifest_uri: String,
    pub manifest_sha256: String,
    pub config_digest: String,
    pub generation: u64,
    pub archived_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueLifecycleRepairEvidence {
    pub reason: String,
    pub invalid_record_sha256: String,
}

/// Authoritative lifecycle catalog entry for one logical queue.
///
/// `generation` is independent from the deployment's caller-supplied string.
/// Any desired configuration change increments it even when an operator reuses
/// a deployment generation label.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueLifecycleRecord {
    pub schema_version: u16,
    pub namespace_digest: String,
    pub logical_queue: String,
    pub physical_queue: String,
    pub state: QueueLifecycleState,
    pub generation: u64,
    pub plan_generation: String,
    pub policy: QueueLifecyclePolicy,
    pub last_activity: QueueLifecycleActivity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_lease: Option<QueueLifecycleOperationLease>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dormancy: Option<QueueDormancyEvidence>,
    pub config_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive: Option<QueueArchivePointer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair: Option<QueueLifecycleRepairEvidence>,
    pub updated_at_ms: u64,
    pub payload_digest: String,
}

#[derive(Serialize)]
struct QueueLifecyclePayload<'a> {
    schema_version: u16,
    namespace_digest: &'a str,
    logical_queue: &'a str,
    physical_queue: &'a str,
    state: QueueLifecycleState,
    generation: u64,
    plan_generation: &'a str,
    policy: &'a QueueLifecyclePolicy,
    last_activity: &'a QueueLifecycleActivity,
    operation_lease: &'a Option<QueueLifecycleOperationLease>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dormancy: &'a Option<QueueDormancyEvidence>,
    config_digest: &'a str,
    archive: &'a Option<QueueArchivePointer>,
    repair: &'a Option<QueueLifecycleRepairEvidence>,
    updated_at_ms: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct QueueLifecycleValidationContext<'a> {
    pub namespace_digest: &'a str,
    pub logical_queue: &'a str,
    pub physical_queue: &'a str,
}

impl QueueLifecycleRecord {
    pub fn bootstrap(
        plan: &QueueResourcePlan,
        resource: &QueuePlannedResource,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleValidationError> {
        let mut record = Self {
            schema_version: QUEUE_LIFECYCLE_SCHEMA_VERSION,
            namespace_digest: plan.namespace_digest.clone(),
            logical_queue: resource.logical_queue.clone(),
            physical_queue: resource.primary.name.clone(),
            state: QueueLifecycleState::Active,
            generation: 1,
            plan_generation: plan.deployment_generation.clone(),
            policy: resource.policy.lifecycle.clone(),
            last_activity: QueueLifecycleActivity {
                plan_change_at_ms: now_ms,
                ..Default::default()
            },
            operation_lease: None,
            dormancy: None,
            config_digest: desired_config_digest(plan, resource)?,
            archive: None,
            repair: None,
            updated_at_ms: now_ms,
            payload_digest: String::new(),
        };
        record.seal()?;
        Ok(record)
    }

    pub fn validate(
        &self,
        context: QueueLifecycleValidationContext<'_>,
    ) -> Result<(), QueueLifecycleValidationError> {
        self.validate_shape()?;
        if self.namespace_digest != context.namespace_digest {
            return Err(QueueLifecycleValidationError::WrongNamespace);
        }
        if self.logical_queue != context.logical_queue
            || self.physical_queue != context.physical_queue
        {
            return Err(QueueLifecycleValidationError::WrongQueue);
        }
        let digest = digest_bytes(&self.canonical_payload()?);
        if !constant_time_eq(digest.as_bytes(), self.payload_digest.as_bytes()) {
            return Err(QueueLifecycleValidationError::DigestMismatch);
        }
        Ok(())
    }

    pub fn canonical_payload(&self) -> Result<Vec<u8>, QueueLifecycleValidationError> {
        serde_json::to_vec(&QueueLifecyclePayload {
            schema_version: self.schema_version,
            namespace_digest: &self.namespace_digest,
            logical_queue: &self.logical_queue,
            physical_queue: &self.physical_queue,
            state: self.state,
            generation: self.generation,
            plan_generation: &self.plan_generation,
            policy: &self.policy,
            last_activity: &self.last_activity,
            operation_lease: &self.operation_lease,
            dormancy: &self.dormancy,
            config_digest: &self.config_digest,
            archive: &self.archive,
            repair: &self.repair,
            updated_at_ms: self.updated_at_ms,
        })
        .map_err(|_| QueueLifecycleValidationError::CanonicalSerialization)
    }

    pub fn reconcile_desired(
        &self,
        plan: &QueueResourcePlan,
        resource: &QueuePlannedResource,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleValidationError> {
        let desired_digest = desired_config_digest(plan, resource)?;
        if self.config_digest == desired_digest
            && self.plan_generation == plan.deployment_generation
            && self.policy == resource.policy.lifecycle
        {
            return Ok(self.clone());
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or(QueueLifecycleValidationError::GenerationOverflow)?;
        let mut successor = self.clone();
        successor.generation = generation;
        successor.plan_generation = plan.deployment_generation.clone();
        successor.policy = resource.policy.lifecycle.clone();
        successor.config_digest = desired_digest;
        successor.last_activity.plan_change_at_ms = now_ms;
        successor.updated_at_ms = now_ms;
        successor.archive = None;
        successor.payload_digest.clear();

        if self.state == QueueLifecycleState::Active && self.operation_lease.is_none() {
            successor.repair = None;
        } else {
            successor.state = QueueLifecycleState::RepairRequired;
            successor.operation_lease = None;
            successor.dormancy = None;
            successor.repair = Some(QueueLifecycleRepairEvidence {
                reason: "desired_config_changed_outside_active_state".to_string(),
                invalid_record_sha256: self.payload_digest.clone(),
            });
        }
        successor.seal()?;
        Ok(successor)
    }

    /// Clear a fail-closed repair state only after the caller has independently
    /// observed the exact desired materialization.
    pub fn mark_repaired_active(
        &self,
        observed_config_digest: &str,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleValidationError> {
        if self.state != QueueLifecycleState::RepairRequired
            || self.operation_lease.is_some()
            || observed_config_digest != self.config_digest
        {
            return Err(QueueLifecycleValidationError::RepairEvidenceMismatch);
        }
        let mut repaired = self.clone();
        repaired.generation = repaired
            .generation
            .checked_add(1)
            .ok_or(QueueLifecycleValidationError::GenerationOverflow)?;
        repaired.state = QueueLifecycleState::Active;
        repaired.dormancy = None;
        repaired.repair = None;
        repaired.updated_at_ms = now_ms;
        repaired.last_activity.plan_change_at_ms = now_ms;
        repaired.payload_digest.clear();
        repaired.seal()?;
        Ok(repaired)
    }

    pub fn begin_quiescing(
        &self,
        operation_id: impl Into<String>,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if self.state != QueueLifecycleState::Active
            || self.operation_lease.is_some()
            || self.dormancy.is_some()
            || self.repair.is_some()
        {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        if !self.policy.dormancy_enabled {
            return Err(QueueLifecycleTransitionError::DormancyDisabled);
        }
        self.begin_transition(
            QueueLifecycleState::Quiescing,
            operation_id.into(),
            owner.into(),
            now_ms,
            expires_at_ms,
        )
    }

    pub fn complete_dormant(
        &self,
        operation_id: &str,
        evidence: QueueDormancyEvidence,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        self.require_live_operation(QueueLifecycleState::Quiescing, operation_id, now_ms)?;
        if evidence.control_operation_id != operation_id {
            return Err(QueueLifecycleTransitionError::ControlEvidenceMismatch);
        }
        let mut successor = self.clone();
        successor.state = QueueLifecycleState::Dormant;
        successor.operation_lease = None;
        successor.dormancy = Some(evidence);
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    pub fn begin_activating(
        &self,
        operation_id: impl Into<String>,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if self.state != QueueLifecycleState::Dormant
            || self.operation_lease.is_some()
            || self.dormancy.is_none()
            || self.repair.is_some()
        {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        self.begin_transition(
            QueueLifecycleState::Activating,
            operation_id.into(),
            owner.into(),
            now_ms,
            expires_at_ms,
        )
    }

    /// Fence an archive or destructive delete. Dormancy evidence is retained
    /// so a non-destructive archive can return to the exact source state.
    pub fn begin_archiving(
        &self,
        operation_id: impl Into<String>,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if !matches!(
            self.state,
            QueueLifecycleState::Active | QueueLifecycleState::Dormant
        ) || self.operation_lease.is_some()
            || self.repair.is_some()
        {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        self.begin_transition(
            QueueLifecycleState::Archiving,
            operation_id.into(),
            owner.into(),
            now_ms,
            expires_at_ms,
        )
    }

    /// A destructive delete additionally requires an archive produced for the
    /// exact desired configuration. Reconcile clears stale archive pointers.
    pub fn begin_deleting(
        &self,
        operation_id: impl Into<String>,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        let archive = self
            .archive
            .as_ref()
            .ok_or(QueueLifecycleTransitionError::ArchiveRequired)?;
        if archive.config_digest != self.config_digest {
            return Err(QueueLifecycleTransitionError::ArchiveMismatch);
        }
        self.begin_archiving(operation_id, owner, now_ms, expires_at_ms)
    }

    /// Commit a verified immutable archive without deleting live resources.
    pub fn complete_archive(
        &self,
        operation_id: &str,
        archive: QueueArchivePointer,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        self.require_live_operation(QueueLifecycleState::Archiving, operation_id, now_ms)?;
        if archive.config_digest != self.config_digest || archive.generation != self.generation {
            return Err(QueueLifecycleTransitionError::ArchiveMismatch);
        }
        let mut successor = self.clone();
        successor.state = if self.dormancy.is_some() {
            QueueLifecycleState::Dormant
        } else {
            QueueLifecycleState::Active
        };
        successor.operation_lease = None;
        successor.archive = Some(archive);
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    /// Commit hibernation only after the caller proved the selected resources
    /// satisfy the destructive postcondition.
    pub fn complete_hibernated(
        &self,
        operation_id: &str,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        self.require_live_operation(QueueLifecycleState::Archiving, operation_id, now_ms)?;
        if self.archive.is_none() {
            return Err(QueueLifecycleTransitionError::ArchiveRequired);
        }
        let mut successor = self.clone();
        successor.state = QueueLifecycleState::Hibernated;
        successor.operation_lease = None;
        successor.dormancy = None;
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    /// Claim restoration of a hibernated stream set. The archive pointer stays
    /// pinned until exact materialization is independently verified.
    pub fn begin_restoring(
        &self,
        operation_id: impl Into<String>,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if self.state != QueueLifecycleState::Hibernated
            || self.operation_lease.is_some()
            || self.archive.is_none()
            || self.dormancy.is_some()
            || self.repair.is_some()
        {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        self.begin_transition(
            QueueLifecycleState::Activating,
            operation_id.into(),
            owner.into(),
            now_ms,
            expires_at_ms,
        )
    }

    /// Finish either a retained-stream activation or a quiesce aborted by new
    /// work. Hibernated restoration has a distinct completion method because
    /// its archive pointer is a temporary recovery fence that must be cleared.
    pub fn complete_active(
        &self,
        operation_id: &str,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if !matches!(
            self.state,
            QueueLifecycleState::Activating | QueueLifecycleState::Quiescing
        ) || (self.state == QueueLifecycleState::Activating && self.dormancy.is_none())
        {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        self.require_live_operation(self.state, operation_id, now_ms)?;
        let mut successor = self.clone();
        successor.state = QueueLifecycleState::Active;
        successor.operation_lease = None;
        successor.dormancy = None;
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    /// Commit an independently verified hibernated restore. The immutable
    /// archive remains pinned throughout `activating`, then is cleared in the
    /// same sealed CAS successor that publishes `active`.
    pub fn complete_restored_active(
        &self,
        operation_id: &str,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if self.state != QueueLifecycleState::Activating
            || self.dormancy.is_some()
            || self.archive.is_none()
        {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        self.require_live_operation(QueueLifecycleState::Activating, operation_id, now_ms)?;
        let mut successor = self.clone();
        successor.state = QueueLifecycleState::Active;
        successor.operation_lease = None;
        successor.archive = None;
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    /// Restore an exact consumer after an operator changed the control tuple
    /// while the queue was dormant. The caller must materialize and validate
    /// the consumer first; this transition deliberately leaves operator-owned
    /// ingress and delivery controls untouched.
    pub fn restore_active_after_control_override(
        &self,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if self.state != QueueLifecycleState::Dormant
            || self.operation_lease.is_some()
            || self.dormancy.is_none()
            || self.repair.is_some()
        {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        let mut successor = self.clone();
        successor.generation = successor.next_generation()?;
        successor.state = QueueLifecycleState::Active;
        successor.dormancy = None;
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    /// Transfer an expired in-progress operation without changing its ID.
    /// Keeping the ID preserves exact correlation with a control epoch that may
    /// already have committed before its first controller stopped.
    pub fn take_over_expired_operation(
        &self,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        self.take_over_expired_operation_inner(owner, now_ms, expires_at_ms, true)
    }

    /// Transfer an expired hibernation-operation lease without minting a new
    /// logical lifecycle generation. The operation record has its own lease
    /// generation, while the lifecycle KV revision and payload digest fence a
    /// stale owner. This keeps every resume of one archive/delete/restore
    /// operation bound to the generation in which that transition began.
    pub fn take_over_expired_operation_preserving_generation(
        &self,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        self.take_over_expired_operation_inner(owner, now_ms, expires_at_ms, false)
    }

    fn take_over_expired_operation_inner(
        &self,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
        advance_generation: bool,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if !matches!(
            self.state,
            QueueLifecycleState::Quiescing
                | QueueLifecycleState::Archiving
                | QueueLifecycleState::Activating
        ) {
            return Err(QueueLifecycleTransitionError::WrongState(self.state));
        }
        let lease = self
            .operation_lease
            .as_ref()
            .ok_or(QueueLifecycleTransitionError::OperationMismatch)?;
        if lease.expires_at_ms > now_ms {
            return Err(QueueLifecycleTransitionError::OperationStillOwned);
        }
        let generation = if advance_generation {
            self.next_generation()?
        } else {
            self.generation
        };
        let mut successor = self.clone();
        successor.generation = generation;
        successor.operation_lease = Some(QueueLifecycleOperationLease {
            operation_id: lease.operation_id.clone(),
            owner: owner.into(),
            generation,
            acquired_at_ms: now_ms,
            expires_at_ms,
        });
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    /// Seal unsafe archive/materialization evidence into the lifecycle record.
    /// This is intentionally terminal and fail-closed; ordinary transient
    /// failures leave the resumable operation and lease intact instead.
    pub fn mark_operation_repair_required(
        &self,
        operation_id: Option<&str>,
        reason: impl Into<String>,
        evidence_sha256: impl Into<String>,
        now_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        match self.state {
            QueueLifecycleState::Archiving | QueueLifecycleState::Activating => {
                let expected =
                    operation_id.ok_or(QueueLifecycleTransitionError::OperationMismatch)?;
                if self
                    .operation_lease
                    .as_ref()
                    .is_none_or(|lease| lease.operation_id != expected)
                {
                    return Err(QueueLifecycleTransitionError::OperationMismatch);
                }
            }
            QueueLifecycleState::Hibernated => {
                if operation_id.is_some() || self.operation_lease.is_some() {
                    return Err(QueueLifecycleTransitionError::OperationMismatch);
                }
            }
            _ => return Err(QueueLifecycleTransitionError::WrongState(self.state)),
        }
        let mut successor = self.clone();
        successor.generation = successor.next_generation()?;
        successor.state = QueueLifecycleState::RepairRequired;
        successor.operation_lease = None;
        successor.dormancy = None;
        successor.repair = Some(QueueLifecycleRepairEvidence {
            reason: reason.into(),
            invalid_record_sha256: evidence_sha256.into(),
        });
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    fn begin_transition(
        &self,
        state: QueueLifecycleState,
        operation_id: String,
        owner: String,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueLifecycleTransitionError> {
        if expires_at_ms <= now_ms {
            return Err(QueueLifecycleTransitionError::InvalidDeadline);
        }
        let generation = self.next_generation()?;
        let mut successor = self.clone();
        successor.generation = generation;
        successor.state = state;
        successor.operation_lease = Some(QueueLifecycleOperationLease {
            operation_id,
            owner,
            generation,
            acquired_at_ms: now_ms,
            expires_at_ms,
        });
        successor.updated_at_ms = now_ms;
        successor.payload_digest.clear();
        successor.seal()?;
        Ok(successor)
    }

    fn require_live_operation(
        &self,
        state: QueueLifecycleState,
        operation_id: &str,
        now_ms: u64,
    ) -> Result<(), QueueLifecycleTransitionError> {
        let lease = self
            .operation_lease
            .as_ref()
            .ok_or(QueueLifecycleTransitionError::OperationMismatch)?;
        if self.state != state || lease.operation_id != operation_id {
            return Err(QueueLifecycleTransitionError::OperationMismatch);
        }
        if lease.expires_at_ms <= now_ms {
            return Err(QueueLifecycleTransitionError::OperationExpired);
        }
        Ok(())
    }

    fn next_generation(&self) -> Result<u64, QueueLifecycleTransitionError> {
        self.generation
            .checked_add(1)
            .ok_or(QueueLifecycleTransitionError::Validation(
                QueueLifecycleValidationError::GenerationOverflow,
            ))
    }

    fn seal(&mut self) -> Result<(), QueueLifecycleValidationError> {
        self.validate_shape()?;
        self.payload_digest = digest_bytes(&self.canonical_payload()?);
        Ok(())
    }

    fn validate_shape(&self) -> Result<(), QueueLifecycleValidationError> {
        if self.schema_version != QUEUE_LIFECYCLE_SCHEMA_VERSION {
            return Err(QueueLifecycleValidationError::UnknownSchemaVersion);
        }
        validate_digest(&self.namespace_digest)?;
        validate_name(&self.logical_queue)?;
        validate_name(&self.physical_queue)?;
        validate_name(&self.plan_generation)?;
        validate_digest(&self.config_digest)?;
        self.policy.validate()?;
        if self.state == QueueLifecycleState::Unknown {
            return Err(QueueLifecycleValidationError::UnknownState);
        }
        if self.generation == 0 || self.updated_at_ms < self.last_activity.plan_change_at_ms {
            return Err(QueueLifecycleValidationError::InvalidGeneration);
        }
        if self.state.requires_operation() != self.operation_lease.is_some() {
            return Err(QueueLifecycleValidationError::PartialTransition);
        }
        if let Some(lease) = &self.operation_lease {
            validate_name(&lease.operation_id)?;
            validate_name(&lease.owner)?;
            if lease.generation != self.generation
                || lease.acquired_at_ms > lease.expires_at_ms
                || lease.expires_at_ms <= self.updated_at_ms
            {
                return Err(QueueLifecycleValidationError::InvalidOperationLease);
            }
        }
        if self.state == QueueLifecycleState::Hibernated && self.archive.is_none() {
            return Err(QueueLifecycleValidationError::ArchiveRequired);
        }
        match (self.state, &self.dormancy) {
            (
                QueueLifecycleState::Dormant
                | QueueLifecycleState::Archiving
                | QueueLifecycleState::Activating,
                Some(evidence),
            ) => {
                validate_name(&evidence.control_operation_id)?;
                validate_digest(&evidence.control_digest)?;
                if evidence.control_epoch == 0
                    || evidence.control_revision == 0
                    || evidence.consumer_deleted_at_ms > self.updated_at_ms
                {
                    return Err(QueueLifecycleValidationError::InvalidDormancyEvidence);
                }
            }
            (QueueLifecycleState::Dormant, None) => {
                return Err(QueueLifecycleValidationError::InvalidDormancyEvidence);
            }
            (QueueLifecycleState::Activating, None) if self.archive.is_none() => {
                return Err(QueueLifecycleValidationError::InvalidDormancyEvidence);
            }
            (_, Some(_)) => return Err(QueueLifecycleValidationError::InvalidDormancyEvidence),
            (_, None) => {}
        }
        if let Some(archive) = &self.archive {
            if archive.manifest_uri.is_empty() || archive.manifest_uri.len() > 2048 {
                return Err(QueueLifecycleValidationError::InvalidArchive);
            }
            validate_digest(&archive.manifest_sha256)?;
            validate_digest(&archive.config_digest)?;
            if archive.generation > self.generation || archive.archived_at_ms > self.updated_at_ms {
                return Err(QueueLifecycleValidationError::InvalidArchive);
            }
        }
        match (&self.state, &self.repair) {
            (QueueLifecycleState::RepairRequired, Some(repair)) => {
                validate_reason(&repair.reason)?;
                validate_digest(&repair.invalid_record_sha256)?;
            }
            (QueueLifecycleState::RepairRequired, None) => {
                return Err(QueueLifecycleValidationError::RepairEvidenceMismatch);
            }
            (_, Some(_)) => return Err(QueueLifecycleValidationError::RepairEvidenceMismatch),
            (_, None) => {}
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueueLifecycleRepairProjection {
    pub state: QueueLifecycleState,
    pub reason: &'static str,
    pub invalid_record_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueLifecycleRead {
    Valid(Box<QueueLifecycleRecord>),
    RepairRequired(QueueLifecycleRepairProjection),
}

impl QueueLifecycleRead {
    #[cfg(test)]
    fn effective_state(&self) -> QueueLifecycleState {
        match self {
            Self::Valid(record) => record.state,
            Self::RepairRequired(_) => QueueLifecycleState::RepairRequired,
        }
    }
}

/// Decode untrusted durable bytes into a state that can never turn corruption
/// or a newer schema into an `active` claim.
pub fn decode_record(
    bytes: &[u8],
    context: QueueLifecycleValidationContext<'_>,
) -> QueueLifecycleRead {
    let raw_digest = digest_bytes(bytes);
    let observed_generation = serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()
        .and_then(|value| value.get("generation").and_then(|value| value.as_u64()));
    let record = match serde_json::from_slice::<QueueLifecycleRecord>(bytes) {
        Ok(record) => record,
        Err(_) => {
            return QueueLifecycleRead::RepairRequired(QueueLifecycleRepairProjection {
                state: QueueLifecycleState::RepairRequired,
                reason: "decode_failed",
                invalid_record_sha256: raw_digest,
                observed_generation,
            });
        }
    };
    match record.validate(context) {
        Ok(()) => QueueLifecycleRead::Valid(Box::new(record)),
        Err(error) => QueueLifecycleRead::RepairRequired(QueueLifecycleRepairProjection {
            state: QueueLifecycleState::RepairRequired,
            reason: error.reason_label(),
            invalid_record_sha256: raw_digest,
            observed_generation,
        }),
    }
}

fn repair_placeholder(
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    repair: QueueLifecycleRepairProjection,
    now_ms: u64,
) -> Result<QueueLifecycleRecord, QueueLifecycleValidationError> {
    let mut record = QueueLifecycleRecord::bootstrap(plan, resource, now_ms)?;
    record.state = QueueLifecycleState::RepairRequired;
    record.generation = repair
        .observed_generation
        .unwrap_or_default()
        .checked_add(1)
        .ok_or(QueueLifecycleValidationError::GenerationOverflow)?
        .max(1);
    record.repair = Some(QueueLifecycleRepairEvidence {
        reason: repair.reason.to_string(),
        invalid_record_sha256: repair.invalid_record_sha256,
    });
    record.payload_digest.clear();
    record.seal()?;
    Ok(record)
}

pub fn lifecycle_key(physical_queue: &str) -> String {
    format!("lifecycle.{physical_queue}")
}

pub fn activation_hint_subject(
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> String {
    format!(
        "_CELLD.QUEUE.ACTIVATE.{}.{}",
        plan.namespace_digest[..12].to_ascii_uppercase(),
        resource.primary.name
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueActivationHint {
    pub schema_version: u8,
    #[serde(
        default,
        skip_serializing_if = "QueueActivationHintKind::is_durable_publish"
    )]
    pub kind: QueueActivationHintKind,
    pub namespace_digest: String,
    pub logical_queue: String,
    pub physical_queue: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<u64>,
    pub durable_messages: u64,
    pub published_at_ms: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueActivationHintKind {
    #[default]
    DurablePublish,
    MaterializationRequest,
    #[serde(other)]
    Unknown,
}

impl QueueActivationHintKind {
    fn is_durable_publish(&self) -> bool {
        *self == Self::DurablePublish
    }
}

impl QueueActivationHint {
    #[cfg(test)]
    fn new(
        plan: &QueueResourcePlan,
        resource: &QueuePlannedResource,
        observed_generation: Option<u64>,
        durable_messages: u64,
        published_at_ms: u64,
    ) -> Self {
        Self {
            schema_version: 1,
            kind: QueueActivationHintKind::DurablePublish,
            namespace_digest: plan.namespace_digest.clone(),
            logical_queue: resource.logical_queue.clone(),
            physical_queue: resource.primary.name.clone(),
            observed_generation,
            durable_messages,
            published_at_ms,
        }
    }

    #[cfg(test)]
    fn materialization_request(
        plan: &QueueResourcePlan,
        resource: &QueuePlannedResource,
        observed_generation: Option<u64>,
        published_at_ms: u64,
    ) -> Self {
        Self {
            schema_version: 1,
            kind: QueueActivationHintKind::MaterializationRequest,
            namespace_digest: plan.namespace_digest.clone(),
            logical_queue: resource.logical_queue.clone(),
            physical_queue: resource.primary.name.clone(),
            observed_generation,
            durable_messages: 0,
            published_at_ms,
        }
    }

    pub fn validate(
        &self,
        plan: &QueueResourcePlan,
        resource: &QueuePlannedResource,
    ) -> Result<(), QueueActivationHintError> {
        if self.schema_version != 1 {
            return Err(QueueActivationHintError::UnknownSchema);
        }
        if self.namespace_digest != plan.namespace_digest
            || self.logical_queue != resource.logical_queue
            || self.physical_queue != resource.primary.name
        {
            return Err(QueueActivationHintError::WrongQueue);
        }
        let evidence_valid = match self.kind {
            QueueActivationHintKind::DurablePublish => self.durable_messages > 0,
            QueueActivationHintKind::MaterializationRequest => self.durable_messages == 0,
            QueueActivationHintKind::Unknown => false,
        };
        if self.observed_generation == Some(0) || !evidence_valid || self.published_at_ms == 0 {
            return Err(QueueActivationHintError::InvalidEvidence);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueueActivationHintError {
    #[error("activation hint schema is unsupported")]
    UnknownSchema,
    #[error("activation hint belongs to another queue")]
    WrongQueue,
    #[error("activation hint does not describe a durable publish")]
    InvalidEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLifecycleValue {
    pub revision: u64,
    pub bytes: Vec<u8>,
}

#[derive(Debug, thiserror::Error)]
pub enum QueueLifecycleStoreError {
    #[error("lifecycle compare-and-set conflict")]
    Conflict,
    #[error("lifecycle store backend failed: {0}")]
    Backend(String),
}

#[async_trait]
pub trait QueueLifecycleStore: Send + Sync {
    async fn load(
        &self,
        key: &str,
    ) -> Result<Option<StoredLifecycleValue>, QueueLifecycleStoreError>;
    async fn create(&self, key: &str, bytes: Vec<u8>) -> Result<u64, QueueLifecycleStoreError>;
    async fn update(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected_revision: u64,
    ) -> Result<u64, QueueLifecycleStoreError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueLifecycleReconcileOutcome {
    pub record: QueueLifecycleRecord,
    pub revision: u64,
    pub changed: bool,
    pub repaired_corruption: bool,
}

pub async fn reconcile_lifecycle_record<S: QueueLifecycleStore>(
    store: &S,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    now_ms: u64,
) -> Result<QueueLifecycleReconcileOutcome, QueueLifecycleReconcileError> {
    let key = lifecycle_key(&resource.primary.name);
    let context = QueueLifecycleValidationContext {
        namespace_digest: &plan.namespace_digest,
        logical_queue: &resource.logical_queue,
        physical_queue: &resource.primary.name,
    };
    for _ in 0..MAX_CAS_ATTEMPTS {
        let current = store.load(&key).await?;
        let Some(current) = current else {
            let record = QueueLifecycleRecord::bootstrap(plan, resource, now_ms)?;
            let bytes = serde_json::to_vec(&record)?;
            match store.create(&key, bytes).await {
                Ok(revision) => {
                    return Ok(QueueLifecycleReconcileOutcome {
                        record,
                        revision,
                        changed: true,
                        repaired_corruption: false,
                    });
                }
                Err(QueueLifecycleStoreError::Conflict) => continue,
                Err(error) => return Err(error.into()),
            }
        };

        let (record, repaired_corruption) = match decode_record(&current.bytes, context) {
            QueueLifecycleRead::Valid(record) => {
                let record = *record;
                let successor = record.reconcile_desired(plan, resource, now_ms)?;
                if successor == record {
                    return Ok(QueueLifecycleReconcileOutcome {
                        record,
                        revision: current.revision,
                        changed: false,
                        repaired_corruption: false,
                    });
                }
                (successor, false)
            }
            QueueLifecycleRead::RepairRequired(repair) => {
                (repair_placeholder(plan, resource, repair, now_ms)?, true)
            }
        };
        let bytes = serde_json::to_vec(&record)?;
        match store.update(&key, bytes, current.revision).await {
            Ok(revision) => {
                return Ok(QueueLifecycleReconcileOutcome {
                    record,
                    revision,
                    changed: true,
                    repaired_corruption,
                });
            }
            Err(QueueLifecycleStoreError::Conflict) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(QueueLifecycleReconcileError::ConflictRetriesExhausted)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueLifecycleRepairOutcome {
    pub previous_generation: u64,
    pub record: QueueLifecycleRecord,
    pub revision: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct QueueLifecycleRepairRequest<'a> {
    pub expected_revision: u64,
    pub expected_generation: u64,
    pub expected_config_digest: &'a str,
    pub observed_config_digest: &'a str,
    pub now_ms: u64,
}

/// Repair one sealed `repair_required` record under explicit operator guards.
///
/// Unlike ordinary desired-state reconciliation, this operation never retries
/// a stale compare-and-set. The operator must re-describe the record and prove
/// the newly observed generation, revision, and configuration digest before a
/// subsequent attempt. `observed_config_digest` is supplied only after the
/// caller has independently verified the live stream and consumer materialize
/// the desired plan.
pub async fn repair_lifecycle_record<S: QueueLifecycleStore>(
    store: &S,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    request: QueueLifecycleRepairRequest<'_>,
) -> Result<QueueLifecycleRepairOutcome, QueueLifecycleRepairError> {
    let key = lifecycle_key(&resource.primary.name);
    let current = store
        .load(&key)
        .await?
        .ok_or(QueueLifecycleRepairError::Missing)?;
    if current.revision != request.expected_revision {
        return Err(QueueLifecycleRepairError::StaleRevision {
            expected: request.expected_revision,
            actual: current.revision,
        });
    }
    let record = match decode_record(
        &current.bytes,
        QueueLifecycleValidationContext {
            namespace_digest: &plan.namespace_digest,
            logical_queue: &resource.logical_queue,
            physical_queue: &resource.primary.name,
        },
    ) {
        QueueLifecycleRead::Valid(record) => *record,
        QueueLifecycleRead::RepairRequired(repair) => {
            return Err(QueueLifecycleRepairError::UnsealedInvalidRecord {
                reason: repair.reason,
            });
        }
    };
    if record.state != QueueLifecycleState::RepairRequired {
        return Err(QueueLifecycleRepairError::NotRepairRequired(record.state));
    }
    if record.generation != request.expected_generation {
        return Err(QueueLifecycleRepairError::StaleGeneration {
            expected: request.expected_generation,
            actual: record.generation,
        });
    }
    if record.config_digest != request.expected_config_digest {
        return Err(QueueLifecycleRepairError::StaleConfigDigest);
    }
    let desired_digest = desired_config_digest(plan, resource)?;
    if desired_digest != request.expected_config_digest {
        return Err(QueueLifecycleRepairError::DesiredConfigMismatch);
    }
    if request.observed_config_digest != request.expected_config_digest {
        return Err(QueueLifecycleRepairError::ObservedConfigMismatch);
    }

    let previous_generation = record.generation;
    let repaired = record.mark_repaired_active(request.observed_config_digest, request.now_ms)?;
    let bytes = serde_json::to_vec(&repaired)?;
    let revision = match store.update(&key, bytes, request.expected_revision).await {
        Ok(revision) => revision,
        Err(QueueLifecycleStoreError::Conflict) => {
            return Err(QueueLifecycleRepairError::CompareAndSetConflict);
        }
        Err(error) => return Err(error.into()),
    };
    Ok(QueueLifecycleRepairOutcome {
        previous_generation,
        record: repaired,
        revision,
    })
}

#[derive(Debug, Clone, Copy)]
pub struct QueueLifecycleCasGuard<'a> {
    pub revision: u64,
    pub generation: u64,
    pub payload_digest: &'a str,
}

/// Atomically install a lifecycle successor guarded by the exact durable
/// revision, generation, and sealed payload observed by its controller.
///
/// Concrete repositories implement [`QueueLifecycleStore`]; this function
/// keeps the stale-controller fence and digest comparison in the core rather
/// than duplicating those rules in each storage adapter.
pub async fn compare_and_set_lifecycle_successor<S: QueueLifecycleStore>(
    store: &S,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    guard: QueueLifecycleCasGuard<'_>,
    successor: &QueueLifecycleRecord,
) -> Result<u64, QueueLifecycleCasError> {
    let context = QueueLifecycleValidationContext {
        namespace_digest: &plan.namespace_digest,
        logical_queue: &resource.logical_queue,
        physical_queue: &resource.primary.name,
    };
    successor.validate(context)?;
    let key = lifecycle_key(&resource.primary.name);
    let current = store
        .load(&key)
        .await?
        .ok_or(QueueLifecycleCasError::Missing)?;
    if current.revision != guard.revision {
        return Err(QueueLifecycleCasError::StaleRevision);
    }
    let current = match decode_record(&current.bytes, context) {
        QueueLifecycleRead::Valid(record) => *record,
        QueueLifecycleRead::RepairRequired(repair) => {
            return Err(QueueLifecycleCasError::RepairRequired(repair.reason));
        }
    };
    if current.generation != guard.generation
        || !constant_time_eq(
            current.payload_digest.as_bytes(),
            guard.payload_digest.as_bytes(),
        )
    {
        return Err(QueueLifecycleCasError::StaleRecord);
    }
    match store
        .update(&key, serde_json::to_vec(successor)?, guard.revision)
        .await
    {
        Ok(revision) => Ok(revision),
        Err(QueueLifecycleStoreError::Conflict) => Err(QueueLifecycleCasError::Conflict),
        Err(error) => Err(error.into()),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum QueueLifecycleCasError {
    #[error("durable lifecycle record is missing")]
    Missing,
    #[error("durable lifecycle record revision changed")]
    StaleRevision,
    #[error("durable lifecycle record generation or digest changed")]
    StaleRecord,
    #[error("durable lifecycle record requires repair: {0}")]
    RepairRequired(&'static str),
    #[error("lifecycle compare-and-set lost a concurrent update")]
    Conflict,
    #[error(transparent)]
    Validation(#[from] QueueLifecycleValidationError),
    #[error(transparent)]
    Store(#[from] QueueLifecycleStoreError),
    #[error("serialize lifecycle successor: {0}")]
    Serialization(#[from] serde_json::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum QueueLifecycleReconcileError {
    #[error(transparent)]
    Validation(#[from] QueueLifecycleValidationError),
    #[error(transparent)]
    Store(#[from] QueueLifecycleStoreError),
    #[error("serialize lifecycle record: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("lifecycle compare-and-set retries were exhausted")]
    ConflictRetriesExhausted,
}

#[derive(Debug, thiserror::Error)]
pub enum QueueLifecycleRepairError {
    #[error("durable lifecycle record is missing")]
    Missing,
    #[error("durable lifecycle record revision changed: expected {expected}, observed {actual}")]
    StaleRevision { expected: u64, actual: u64 },
    #[error(
        "durable lifecycle record is invalid ({reason}); run reconcile to seal repair evidence before repairing"
    )]
    UnsealedInvalidRecord { reason: &'static str },
    #[error("durable lifecycle state is {0:?}, not repair_required")]
    NotRepairRequired(QueueLifecycleState),
    #[error("durable lifecycle generation changed: expected {expected}, observed {actual}")]
    StaleGeneration { expected: u64, actual: u64 },
    #[error("durable lifecycle configuration digest changed since it was described")]
    StaleConfigDigest,
    #[error("repair plan does not match the durable lifecycle configuration digest")]
    DesiredConfigMismatch,
    #[error("live stream and consumer configuration was not proven to match the repair plan")]
    ObservedConfigMismatch,
    #[error("lifecycle repair compare-and-set lost a concurrent update; describe and retry")]
    CompareAndSetConflict,
    #[error(transparent)]
    Validation(#[from] QueueLifecycleValidationError),
    #[error(transparent)]
    Store(#[from] QueueLifecycleStoreError),
    #[error("serialize repaired lifecycle record: {0}")]
    Serialization(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueIdleVeto {
    RecordUnavailable,
    RecordInvalid,
    LifecycleState,
    ConfigGeneration,
    RecentActivity,
    PendingMessages,
    AckPending,
    InFlight,
    DeadLetters,
    NoConsumer,
    ControlState,
    Unhealthy,
    OperationLease,
    ObservationWindow,
    ClockRegression,
}

impl QueueIdleVeto {
    pub fn label(self) -> &'static str {
        match self {
            Self::RecordUnavailable => "record_unavailable",
            Self::RecordInvalid => "record_invalid",
            Self::LifecycleState => "lifecycle_state",
            Self::ConfigGeneration => "config_generation",
            Self::RecentActivity => "recent_activity",
            Self::PendingMessages => "pending_messages",
            Self::AckPending => "ack_pending",
            Self::InFlight => "in_flight",
            Self::DeadLetters => "dead_letters",
            Self::NoConsumer => "no_consumer",
            Self::ControlState => "control_state",
            Self::Unhealthy => "unhealthy",
            Self::OperationLease => "operation_lease",
            Self::ObservationWindow => "observation_window",
            Self::ClockRegression => "clock_regression",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueIdleSample {
    pub observed_at_ms: u64,
    pub config_digest: String,
    pub activity: QueueLifecycleActivity,
    pub primary_messages: u64,
    pub pending_messages: u64,
    pub ack_pending: u64,
    pub in_flight: u64,
    pub dlq_messages: u64,
    pub consumer_configured: bool,
    pub control_ready: bool,
    pub healthy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueueIdleDecision {
    pub observed_at_ms: u64,
    pub last_activity_at_ms: u64,
    pub last_activity_age_seconds: u64,
    pub stable_observations: u16,
    pub required_observations: u16,
    pub would_quiesce: bool,
    pub vetoes: Vec<QueueIdleVeto>,
}

impl QueueIdleDecision {
    pub fn unavailable(observed_at_ms: u64, veto: QueueIdleVeto) -> Self {
        Self {
            observed_at_ms,
            last_activity_at_ms: observed_at_ms,
            last_activity_age_seconds: 0,
            stable_observations: 0,
            required_observations: DEFAULT_STABLE_OBSERVATIONS,
            would_quiesce: false,
            vetoes: vec![veto],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct IdleCandidate {
    generation: u64,
    config_digest: String,
    last_activity_at_ms: u64,
    counted_at_ms: u64,
    stable_observations: u16,
}

#[derive(Debug, Clone, Default)]
pub struct QueueIdleDetector {
    candidate: Option<IdleCandidate>,
    last_observed_at_ms: Option<u64>,
}

impl QueueIdleDetector {
    /// Produce a recommendation only. The record and queue resources are
    /// borrowed immutably; only consecutive-observation memory changes.
    pub fn observe(
        &mut self,
        record: &QueueLifecycleRecord,
        sample: &QueueIdleSample,
    ) -> QueueIdleDecision {
        let last_activity_at_ms = record
            .last_activity
            .latest_at_ms()
            .max(sample.activity.latest_at_ms());
        let age_ms = sample.observed_at_ms.saturating_sub(last_activity_at_ms);
        let mut vetoes = Vec::new();
        if self
            .last_observed_at_ms
            .is_some_and(|previous| sample.observed_at_ms < previous)
            || last_activity_at_ms > sample.observed_at_ms
        {
            vetoes.push(QueueIdleVeto::ClockRegression);
        }
        if record.state != QueueLifecycleState::Active {
            vetoes.push(QueueIdleVeto::LifecycleState);
        }
        if record.config_digest != sample.config_digest {
            vetoes.push(QueueIdleVeto::ConfigGeneration);
        }
        if age_ms < record.policy.idle_after_seconds.saturating_mul(1_000) {
            vetoes.push(QueueIdleVeto::RecentActivity);
        }
        if sample.primary_messages > 0 || sample.pending_messages > 0 {
            vetoes.push(QueueIdleVeto::PendingMessages);
        }
        if sample.ack_pending > 0 {
            vetoes.push(QueueIdleVeto::AckPending);
        }
        if sample.in_flight > 0 {
            vetoes.push(QueueIdleVeto::InFlight);
        }
        if sample.dlq_messages > 0 {
            vetoes.push(QueueIdleVeto::DeadLetters);
        }
        if !sample.consumer_configured {
            vetoes.push(QueueIdleVeto::NoConsumer);
        }
        if !sample.control_ready {
            vetoes.push(QueueIdleVeto::ControlState);
        }
        if !sample.healthy {
            vetoes.push(QueueIdleVeto::Unhealthy);
        }
        if record
            .operation_lease
            .as_ref()
            .is_some_and(|lease| lease.expires_at_ms > sample.observed_at_ms)
        {
            vetoes.push(QueueIdleVeto::OperationLease);
        }

        self.last_observed_at_ms = Some(sample.observed_at_ms);
        let hard_veto = !vetoes.is_empty();
        if hard_veto {
            self.candidate = None;
        } else {
            let same_candidate = self.candidate.as_ref().is_some_and(|candidate| {
                candidate.generation == record.generation
                    && candidate.config_digest == sample.config_digest
                    && candidate.last_activity_at_ms == last_activity_at_ms
            });
            if !same_candidate {
                self.candidate = Some(IdleCandidate {
                    generation: record.generation,
                    config_digest: sample.config_digest.clone(),
                    last_activity_at_ms,
                    counted_at_ms: sample.observed_at_ms,
                    stable_observations: 1,
                });
            } else if let Some(candidate) = &mut self.candidate {
                let window_ms = record
                    .policy
                    .observation_window_seconds
                    .saturating_mul(1_000);
                if sample
                    .observed_at_ms
                    .saturating_sub(candidate.counted_at_ms)
                    >= window_ms
                {
                    candidate.counted_at_ms = sample.observed_at_ms;
                    candidate.stable_observations = candidate.stable_observations.saturating_add(1);
                } else {
                    vetoes.push(QueueIdleVeto::ObservationWindow);
                }
            }
        }

        let stable_observations = self
            .candidate
            .as_ref()
            .map_or(0, |candidate| candidate.stable_observations);
        let would_quiesce =
            vetoes.is_empty() && stable_observations >= record.policy.stable_observations;
        QueueIdleDecision {
            observed_at_ms: sample.observed_at_ms,
            last_activity_at_ms,
            last_activity_age_seconds: age_ms / 1_000,
            stable_observations,
            required_observations: record.policy.stable_observations,
            would_quiesce,
            vetoes,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueueLifecycleTransitionError {
    #[error("lifecycle transition cannot start from {0:?}")]
    WrongState(QueueLifecycleState),
    #[error("consumer dormancy is not enabled for this queue")]
    DormancyDisabled,
    #[error("lifecycle operation ID does not match the active transition")]
    OperationMismatch,
    #[error("lifecycle operation lease has expired")]
    OperationExpired,
    #[error("lifecycle operation lease is still owned by another controller")]
    OperationStillOwned,
    #[error("lifecycle operation deadline must be after its acquisition time")]
    InvalidDeadline,
    #[error("dormancy evidence does not match the fenced control operation")]
    ControlEvidenceMismatch,
    #[error("a verified archive is required for this lifecycle transition")]
    ArchiveRequired,
    #[error("the archive does not match the exact lifecycle generation or configuration")]
    ArchiveMismatch,
    #[error(transparent)]
    Validation(#[from] QueueLifecycleValidationError),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueueLifecycleValidationError {
    #[error("unsupported queue-lifecycle schema version")]
    UnknownSchemaVersion,
    #[error("queue-lifecycle canonical serialization failed")]
    CanonicalSerialization,
    #[error("queue-lifecycle record contains an invalid name")]
    InvalidName,
    #[error("queue-lifecycle record contains an invalid digest")]
    InvalidDigest,
    #[error("queue-lifecycle record belongs to another namespace")]
    WrongNamespace,
    #[error("queue-lifecycle record belongs to another queue")]
    WrongQueue,
    #[error("queue-lifecycle record payload digest does not match")]
    DigestMismatch,
    #[error("queue-lifecycle generation is invalid")]
    InvalidGeneration,
    #[error("queue-lifecycle generation overflowed")]
    GenerationOverflow,
    #[error("queue-lifecycle policy is invalid")]
    InvalidPolicy,
    #[error("queue-lifecycle state is unknown")]
    UnknownState,
    #[error("queue-lifecycle transition is missing or unexpectedly carries an operation lease")]
    PartialTransition,
    #[error("queue-lifecycle operation lease is invalid")]
    InvalidOperationLease,
    #[error("hibernated lifecycle state requires an archive pointer")]
    ArchiveRequired,
    #[error("queue-lifecycle dormancy evidence is missing or invalid")]
    InvalidDormancyEvidence,
    #[error("queue-lifecycle archive pointer is invalid")]
    InvalidArchive,
    #[error("queue-lifecycle repair evidence is missing or mismatched")]
    RepairEvidenceMismatch,
}

impl QueueLifecycleValidationError {
    fn reason_label(&self) -> &'static str {
        match self {
            Self::UnknownSchemaVersion => "unknown_schema_version",
            Self::CanonicalSerialization => "canonical_serialization",
            Self::InvalidName => "invalid_name",
            Self::InvalidDigest => "invalid_digest",
            Self::WrongNamespace => "wrong_namespace",
            Self::WrongQueue => "wrong_queue",
            Self::DigestMismatch => "digest_mismatch",
            Self::InvalidGeneration => "invalid_generation",
            Self::GenerationOverflow => "generation_overflow",
            Self::InvalidPolicy => "invalid_policy",
            Self::UnknownState => "unknown_state",
            Self::PartialTransition => "partial_transition",
            Self::InvalidOperationLease => "invalid_operation_lease",
            Self::ArchiveRequired => "archive_required",
            Self::InvalidDormancyEvidence => "invalid_dormancy_evidence",
            Self::InvalidArchive => "invalid_archive",
            Self::RepairEvidenceMismatch => "repair_evidence_mismatch",
        }
    }
}

pub fn desired_config_digest(
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> Result<String, QueueLifecycleValidationError> {
    #[derive(Serialize)]
    struct Desired<'a> {
        schema_version: u8,
        namespace_digest: &'a str,
        plan_generation: &'a str,
        resource: &'a QueuePlannedResource,
    }
    serde_json::to_vec(&Desired {
        schema_version: plan.schema_version,
        namespace_digest: &plan.namespace_digest,
        plan_generation: &plan.deployment_generation,
        resource,
    })
    .map(|bytes| digest_bytes(&bytes))
    .map_err(|_| QueueLifecycleValidationError::CanonicalSerialization)
}

fn validate_name(value: &str) -> Result<(), QueueLifecycleValidationError> {
    if !value.is_empty()
        && value.len() <= 256
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
        })
    {
        Ok(())
    } else {
        Err(QueueLifecycleValidationError::InvalidName)
    }
}

fn validate_reason(value: &str) -> Result<(), QueueLifecycleValidationError> {
    if !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        Ok(())
    } else {
        Err(QueueLifecycleValidationError::RepairEvidenceMismatch)
    }
}

fn validate_digest(value: &str) -> Result<(), QueueLifecycleValidationError> {
    if value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        Ok(())
    } else {
        Err(QueueLifecycleValidationError::InvalidDigest)
    }
}

fn digest_bytes(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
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
    use crate::model::{build_resource_plan, QueuePlanOptions, QueuePolicy};
    use std::future::Future;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Wake, Waker};

    struct NoopWake;

    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    fn plan_with_policy(lifecycle: QueueLifecyclePolicy, generation: &str) -> QueueResourcePlan {
        let mut policy = QueuePolicy::defaults("jobs");
        policy.lifecycle = lifecycle;
        build_resource_plan(
            "lifecycle-test",
            vec![policy],
            Vec::new(),
            QueuePlanOptions {
                replicas: 1,
                ack_wait_seconds: 60,
            },
            Some(generation.to_string()),
        )
        .unwrap()
    }

    fn context(plan: &QueueResourcePlan) -> QueueLifecycleValidationContext<'_> {
        QueueLifecycleValidationContext {
            namespace_digest: &plan.namespace_digest,
            logical_queue: &plan.resources[0].logical_queue,
            physical_queue: &plan.resources[0].primary.name,
        }
    }

    fn observed_sample(record: &QueueLifecycleRecord, observed_at_ms: u64) -> QueueIdleSample {
        QueueIdleSample {
            observed_at_ms,
            config_digest: record.config_digest.clone(),
            activity: QueueLifecycleActivity::default(),
            primary_messages: 0,
            pending_messages: 0,
            ack_pending: 0,
            in_flight: 0,
            dlq_messages: 0,
            consumer_configured: true,
            control_ready: true,
            healthy: true,
        }
    }

    fn repair_request<'a>(
        expected_revision: u64,
        expected_generation: u64,
        expected_config_digest: &'a str,
        observed_config_digest: &'a str,
        now_ms: u64,
    ) -> QueueLifecycleRepairRequest<'a> {
        QueueLifecycleRepairRequest {
            expected_revision,
            expected_generation,
            expected_config_digest,
            observed_config_digest,
            now_ms,
        }
    }

    fn dormancy_evidence(operation_id: &str, deleted_at_ms: u64) -> QueueDormancyEvidence {
        QueueDormancyEvidence {
            control_operation_id: operation_id.to_string(),
            control_epoch: 7,
            control_revision: 11,
            control_digest: "a".repeat(64),
            consumer_deleted_at_ms: deleted_at_ms,
        }
    }

    #[derive(Default)]
    struct FakeStore {
        inner: Mutex<FakeStoreState>,
    }

    #[derive(Default)]
    struct FakeStoreState {
        revision: u64,
        bytes: Option<Vec<u8>>,
        conflict_next_update: bool,
    }

    impl FakeStore {
        fn force(&self, revision: u64, bytes: Vec<u8>) {
            let mut state = self.inner.lock().unwrap();
            state.revision = revision;
            state.bytes = Some(bytes);
        }

        fn conflict_next_update(&self) {
            self.inner.lock().unwrap().conflict_next_update = true;
        }
    }

    #[async_trait]
    impl QueueLifecycleStore for FakeStore {
        async fn load(
            &self,
            _key: &str,
        ) -> Result<Option<StoredLifecycleValue>, QueueLifecycleStoreError> {
            let state = self.inner.lock().unwrap();
            Ok(state.bytes.as_ref().map(|bytes| StoredLifecycleValue {
                revision: state.revision,
                bytes: bytes.clone(),
            }))
        }

        async fn create(
            &self,
            _key: &str,
            bytes: Vec<u8>,
        ) -> Result<u64, QueueLifecycleStoreError> {
            let mut state = self.inner.lock().unwrap();
            if state.bytes.is_some() {
                return Err(QueueLifecycleStoreError::Conflict);
            }
            state.revision = state.revision.saturating_add(1).max(1);
            state.bytes = Some(bytes);
            Ok(state.revision)
        }

        async fn update(
            &self,
            _key: &str,
            bytes: Vec<u8>,
            expected_revision: u64,
        ) -> Result<u64, QueueLifecycleStoreError> {
            let mut state = self.inner.lock().unwrap();
            if state.conflict_next_update {
                state.conflict_next_update = false;
                state.revision = state.revision.saturating_add(1);
                return Err(QueueLifecycleStoreError::Conflict);
            }
            if state.bytes.is_none() || state.revision != expected_revision {
                return Err(QueueLifecycleStoreError::Conflict);
            }
            state.revision = state.revision.saturating_add(1);
            state.bytes = Some(bytes);
            Ok(state.revision)
        }
    }

    #[test]
    fn lifecycle_policy_defaults_and_bounds_are_explicit() {
        let default = QueueLifecyclePolicy::default();
        assert!(!default.dormancy_enabled);
        assert!(default.validate().is_ok());
        assert!(
            !serde_json::to_value(&default)
                .unwrap()
                .as_object()
                .unwrap()
                .contains_key("dormancy_enabled"),
            "the false default must remain digest-compatible with IQ-002 records"
        );
        let invalid = QueueLifecyclePolicy {
            stable_observations: 1,
            ..Default::default()
        };
        assert_eq!(
            invalid.validate(),
            Err(QueueLifecycleValidationError::InvalidPolicy)
        );
        let mut invalid = QueueLifecyclePolicy::default();
        invalid.archive_after_seconds = invalid.idle_after_seconds - 1;
        assert_eq!(
            invalid.validate(),
            Err(QueueLifecycleValidationError::InvalidPolicy)
        );
    }

    #[test]
    fn activation_hint_subject_and_durable_evidence_are_queue_bound() {
        let plan = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
        let resource = &plan.resources[0];
        assert_eq!(
            activation_hint_subject(&plan, resource),
            format!(
                "_CELLD.QUEUE.ACTIVATE.{}.{}",
                plan.namespace_digest[..12].to_ascii_uppercase(),
                resource.primary.name,
            )
        );

        let hint = QueueActivationHint::new(&plan, resource, Some(7), 2, 10_000);
        assert_eq!(hint.validate(&plan, resource), Ok(()));
        let request =
            QueueActivationHint::materialization_request(&plan, resource, Some(7), 10_000);
        assert_eq!(request.validate(&plan, resource), Ok(()));
        assert_eq!(
            request.kind,
            QueueActivationHintKind::MaterializationRequest
        );
        assert_eq!(request.durable_messages, 0);

        let mut invalid_request = request;
        invalid_request.durable_messages = 1;
        assert_eq!(
            invalid_request.validate(&plan, resource),
            Err(QueueActivationHintError::InvalidEvidence)
        );

        let mut invalid = hint.clone();
        invalid.schema_version += 1;
        assert_eq!(
            invalid.validate(&plan, resource),
            Err(QueueActivationHintError::UnknownSchema)
        );
        invalid = hint.clone();
        invalid.physical_queue.push_str("_OTHER");
        assert_eq!(
            invalid.validate(&plan, resource),
            Err(QueueActivationHintError::WrongQueue)
        );
        invalid = hint.clone();
        invalid.observed_generation = Some(0);
        assert_eq!(
            invalid.validate(&plan, resource),
            Err(QueueActivationHintError::InvalidEvidence)
        );
        invalid = hint;
        invalid.durable_messages = 0;
        assert_eq!(
            invalid.validate(&plan, resource),
            Err(QueueActivationHintError::InvalidEvidence)
        );
        invalid = QueueActivationHint::new(&plan, resource, None, 1, 0);
        assert_eq!(
            invalid.validate(&plan, resource),
            Err(QueueActivationHintError::InvalidEvidence)
        );
    }

    #[test]
    fn durable_record_round_trips_and_tampering_fails_closed() {
        let plan = plan_with_policy(QueueLifecyclePolicy::default(), "stable-generation");
        let record = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 1_000).unwrap();
        record.validate(context(&plan)).unwrap();
        let bytes = serde_json::to_vec(&record).unwrap();
        assert_eq!(
            decode_record(&bytes, context(&plan)),
            QueueLifecycleRead::Valid(Box::new(record.clone()))
        );

        let mut tampered = serde_json::to_value(&record).unwrap();
        tampered["generation"] = serde_json::json!(record.generation + 1);
        let read = decode_record(&serde_json::to_vec(&tampered).unwrap(), context(&plan));
        assert_eq!(read.effective_state(), QueueLifecycleState::RepairRequired);
        assert!(matches!(read, QueueLifecycleRead::RepairRequired(_)));

        let mut unknown = serde_json::to_value(&record).unwrap();
        unknown["state"] = serde_json::json!("future_state");
        let read = decode_record(&serde_json::to_vec(&unknown).unwrap(), context(&plan));
        assert_eq!(read.effective_state(), QueueLifecycleState::RepairRequired);

        let mut partial = serde_json::to_value(record).unwrap();
        partial.as_object_mut().unwrap().remove("config_digest");
        let read = decode_record(&serde_json::to_vec(&partial).unwrap(), context(&plan));
        assert_eq!(read.effective_state(), QueueLifecycleState::RepairRequired);
    }

    #[test]
    fn desired_policy_change_bumps_generation_even_with_reused_plan_label() {
        let baseline = plan_with_policy(QueueLifecyclePolicy::default(), "operator-label");
        let record =
            QueueLifecycleRecord::bootstrap(&baseline, &baseline.resources[0], 1_000).unwrap();
        let mut changed_policy = QueueLifecyclePolicy::default();
        changed_policy.idle_after_seconds += 60;
        let changed = plan_with_policy(changed_policy.clone(), "operator-label");
        let successor = record
            .reconcile_desired(&changed, &changed.resources[0], 2_000)
            .unwrap();

        assert_eq!(successor.generation, record.generation + 1);
        assert_eq!(successor.plan_generation, record.plan_generation);
        assert_eq!(successor.policy, changed_policy);
        assert_ne!(successor.config_digest, record.config_digest);
        assert_eq!(successor.state, QueueLifecycleState::Active);
        successor.validate(context(&changed)).unwrap();
    }

    #[test]
    fn config_change_outside_active_state_requires_explicit_repair_proof() {
        let baseline_policy = QueueLifecyclePolicy {
            dormancy_enabled: true,
            ..Default::default()
        };
        let baseline = plan_with_policy(baseline_policy, "generation-a");
        let active =
            QueueLifecycleRecord::bootstrap(&baseline, &baseline.resources[0], 1_000).unwrap();
        let quiescing = active
            .begin_quiescing("dormancy-1", "controller-a", 1_100, 2_000)
            .unwrap();
        let record = quiescing
            .complete_dormant("dormancy-1", dormancy_evidence("dormancy-1", 1_200), 1_200)
            .unwrap();

        let changed_policy = QueueLifecyclePolicy {
            dormancy_enabled: true,
            idle_after_seconds: DEFAULT_IDLE_AFTER_SECONDS + 60,
            ..Default::default()
        };
        let changed = plan_with_policy(changed_policy, "generation-b");
        let successor = record
            .reconcile_desired(&changed, &changed.resources[0], 2_000)
            .unwrap();
        assert_eq!(successor.state, QueueLifecycleState::RepairRequired);
        assert!(successor.repair.is_some());
        assert_eq!(
            successor.mark_repaired_active(&record.config_digest, 3_000),
            Err(QueueLifecycleValidationError::RepairEvidenceMismatch)
        );
        let repaired = successor
            .mark_repaired_active(&successor.config_digest, 3_000)
            .unwrap();
        assert_eq!(repaired.state, QueueLifecycleState::Active);
        assert_eq!(repaired.generation, successor.generation + 1);
        assert!(repaired.repair.is_none());
    }

    #[test]
    fn dormancy_transitions_require_exact_operations_and_control_evidence() {
        let policy = QueueLifecyclePolicy {
            dormancy_enabled: true,
            ..Default::default()
        };
        let plan = plan_with_policy(policy, "generation-a");
        let active = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 1_000).unwrap();

        let quiescing = active
            .begin_quiescing("dormancy-1", "controller-a", 2_000, 5_000)
            .unwrap();
        assert_eq!(quiescing.state, QueueLifecycleState::Quiescing);
        assert_eq!(quiescing.generation, active.generation + 1);
        assert_eq!(
            quiescing.complete_dormant(
                "stale-operation",
                dormancy_evidence("stale-operation", 2_500),
                2_500,
            ),
            Err(QueueLifecycleTransitionError::OperationMismatch)
        );
        assert_eq!(
            quiescing.complete_dormant(
                "dormancy-1",
                dormancy_evidence("another-control-operation", 2_500),
                2_500,
            ),
            Err(QueueLifecycleTransitionError::ControlEvidenceMismatch)
        );

        let dormant = quiescing
            .complete_dormant("dormancy-1", dormancy_evidence("dormancy-1", 2_500), 2_500)
            .unwrap();
        dormant.validate(context(&plan)).unwrap();
        assert_eq!(dormant.state, QueueLifecycleState::Dormant);
        assert!(dormant.operation_lease.is_none());

        let overridden = dormant
            .restore_active_after_control_override(2_750)
            .unwrap();
        overridden.validate(context(&plan)).unwrap();
        assert_eq!(overridden.state, QueueLifecycleState::Active);
        assert_eq!(overridden.generation, dormant.generation + 1);
        assert!(overridden.dormancy.is_none());

        let activating = dormant
            .begin_activating("activation-1", "controller-b", 3_000, 6_000)
            .unwrap();
        assert_eq!(activating.state, QueueLifecycleState::Activating);
        assert_eq!(activating.dormancy, dormant.dormancy);
        let active_again = activating.complete_active("activation-1", 4_000).unwrap();
        active_again.validate(context(&plan)).unwrap();
        assert_eq!(active_again.state, QueueLifecycleState::Active);
        assert!(active_again.dormancy.is_none());
        assert_eq!(active_again.generation, active.generation + 2);
    }

    #[test]
    fn dematerialized_and_transitional_states_allow_consumer_absence() {
        for state in [
            QueueLifecycleState::Quiescing,
            QueueLifecycleState::Dormant,
            QueueLifecycleState::Archiving,
            QueueLifecycleState::Hibernated,
            QueueLifecycleState::Activating,
        ] {
            assert!(state.permits_absent_consumer(), "{state:?}");
        }
        for state in [
            QueueLifecycleState::Active,
            QueueLifecycleState::RepairRequired,
            QueueLifecycleState::Unknown,
        ] {
            assert!(!state.permits_absent_consumer(), "{state:?}");
        }
    }

    #[test]
    fn archive_delete_restore_transitions_preserve_exact_fences() {
        let plan = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
        let active = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 1_000).unwrap();
        assert_eq!(
            active.begin_deleting("delete-1", "controller-a", 1_100, 5_000),
            Err(QueueLifecycleTransitionError::ArchiveRequired)
        );

        let archiving = active
            .begin_archiving("archive-1", "controller-a", 1_100, 5_000)
            .unwrap();
        assert_eq!(archiving.state, QueueLifecycleState::Archiving);
        let archive = QueueArchivePointer {
            manifest_uri: "file:/tmp/archive/manifest.json".to_string(),
            manifest_sha256: "b".repeat(64),
            config_digest: archiving.config_digest.clone(),
            generation: archiving.generation,
            archived_at_ms: 1_500,
        };
        let archived = archiving
            .complete_archive("archive-1", archive.clone(), 1_500)
            .unwrap();
        archived.validate(context(&plan)).unwrap();
        assert_eq!(archived.state, QueueLifecycleState::Active);
        assert_eq!(archived.archive.as_ref(), Some(&archive));

        let deleting = archived
            .begin_deleting("delete-1", "controller-a", 2_000, 5_000)
            .unwrap();
        assert_eq!(deleting.state, QueueLifecycleState::Archiving);
        assert_eq!(
            deleting.complete_hibernated("stale-delete", 2_500),
            Err(QueueLifecycleTransitionError::OperationMismatch)
        );
        let hibernated = deleting.complete_hibernated("delete-1", 2_500).unwrap();
        hibernated.validate(context(&plan)).unwrap();
        assert_eq!(hibernated.state, QueueLifecycleState::Hibernated);
        assert!(hibernated.archive.is_some());

        let activating = hibernated
            .begin_restoring("restore-1", "controller-b", 3_000, 6_000)
            .unwrap();
        activating.validate(context(&plan)).unwrap();
        assert!(activating.dormancy.is_none());
        assert!(activating.archive.is_some());
        assert_eq!(
            activating.complete_active("restore-1", 4_000),
            Err(QueueLifecycleTransitionError::WrongState(
                QueueLifecycleState::Activating
            ))
        );
        let resumed = activating
            .take_over_expired_operation_preserving_generation("controller-c", 6_000, 9_000)
            .unwrap();
        assert_eq!(resumed.generation, activating.generation);
        let restored = resumed
            .complete_restored_active("restore-1", 7_000)
            .unwrap();
        restored.validate(context(&plan)).unwrap();
        assert_eq!(restored.state, QueueLifecycleState::Active);
        assert!(restored.archive.is_none());
    }

    #[test]
    fn unsafe_archive_evidence_becomes_sealed_repair_required() {
        let plan = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
        let active = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 1_000).unwrap();
        let archiving = active
            .begin_archiving("archive-1", "controller-a", 1_100, 5_000)
            .unwrap();
        let repair = archiving
            .mark_operation_repair_required(
                Some("archive-1"),
                "archive_checksum_mismatch",
                "c".repeat(64),
                1_500,
            )
            .unwrap();
        repair.validate(context(&plan)).unwrap();
        assert_eq!(repair.state, QueueLifecycleState::RepairRequired);
        assert_eq!(repair.generation, archiving.generation + 1);
        assert!(repair.operation_lease.is_none());
    }

    #[test]
    fn expired_transition_takeover_preserves_operation_correlation() {
        let policy = QueueLifecyclePolicy {
            dormancy_enabled: true,
            ..Default::default()
        };
        let plan = plan_with_policy(policy, "generation-a");
        let active = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 1_000).unwrap();
        let quiescing = active
            .begin_quiescing("dormancy-1", "controller-a", 2_000, 3_000)
            .unwrap();
        assert_eq!(
            quiescing.take_over_expired_operation("controller-b", 2_999, 5_000),
            Err(QueueLifecycleTransitionError::OperationStillOwned)
        );
        let recovered = quiescing
            .take_over_expired_operation("controller-b", 3_000, 5_000)
            .unwrap();
        let lease = recovered.operation_lease.as_ref().unwrap();
        assert_eq!(lease.operation_id, "dormancy-1");
        assert_eq!(lease.owner, "controller-b");
        assert_eq!(lease.generation, recovered.generation);
        assert_eq!(recovered.generation, quiescing.generation + 1);
        recovered.validate(context(&plan)).unwrap();

        let renewed = recovered
            .take_over_expired_operation("controller-b", 5_000, 7_000)
            .unwrap();
        assert_eq!(
            renewed.operation_lease.as_ref().unwrap().owner,
            "controller-b"
        );
        assert_eq!(renewed.generation, recovered.generation + 1);
    }

    #[test]
    fn repository_cas_rejects_stale_controller_and_retries_conflict() {
        block_on(async {
            let store = FakeStore::default();
            let baseline = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
            let created =
                reconcile_lifecycle_record(&store, &baseline, &baseline.resources[0], 1_000)
                    .await
                    .unwrap();
            assert_eq!(created.revision, 1);

            let first_controller = store.load("ignored").await.unwrap().unwrap();
            let stale_controller = store.load("ignored").await.unwrap().unwrap();
            let mut first_record: QueueLifecycleRecord =
                serde_json::from_slice(&first_controller.bytes).unwrap();
            first_record.updated_at_ms = 1_500;
            first_record.payload_digest.clear();
            first_record.seal().unwrap();
            store
                .update(
                    "ignored",
                    serde_json::to_vec(&first_record).unwrap(),
                    first_controller.revision,
                )
                .await
                .unwrap();
            assert!(matches!(
                store
                    .update("ignored", stale_controller.bytes, stale_controller.revision)
                    .await,
                Err(QueueLifecycleStoreError::Conflict)
            ));

            let mut changed_policy = QueueLifecyclePolicy::default();
            changed_policy.idle_after_seconds += 60;
            let changed = plan_with_policy(changed_policy, "generation-b");
            store.conflict_next_update();
            let reconciled =
                reconcile_lifecycle_record(&store, &changed, &changed.resources[0], 2_000)
                    .await
                    .unwrap();
            assert_eq!(reconciled.record.generation, 2);
            assert!(reconciled.changed);
            assert!(reconciled.revision >= 4);
        });
    }

    #[test]
    fn guarded_successor_keeps_stale_controller_fences_inside_core() {
        block_on(async {
            let store = FakeStore::default();
            let plan = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
            let resource = &plan.resources[0];
            let created = reconcile_lifecycle_record(&store, &plan, resource, 1_000)
                .await
                .unwrap();

            let mut successor = created.record.clone();
            successor.updated_at_ms = 1_500;
            successor.payload_digest.clear();
            successor.seal().unwrap();
            let revision = compare_and_set_lifecycle_successor(
                &store,
                &plan,
                resource,
                QueueLifecycleCasGuard {
                    revision: created.revision,
                    generation: created.record.generation,
                    payload_digest: &created.record.payload_digest,
                },
                &successor,
            )
            .await
            .unwrap();
            assert_eq!(revision, 2);

            assert!(matches!(
                compare_and_set_lifecycle_successor(
                    &store,
                    &plan,
                    resource,
                    QueueLifecycleCasGuard {
                        revision: created.revision,
                        generation: created.record.generation,
                        payload_digest: &created.record.payload_digest,
                    },
                    &successor,
                )
                .await,
                Err(QueueLifecycleCasError::StaleRevision)
            ));

            let mut next = successor.clone();
            next.updated_at_ms = 2_000;
            next.payload_digest.clear();
            next.seal().unwrap();
            assert!(matches!(
                compare_and_set_lifecycle_successor(
                    &store,
                    &plan,
                    resource,
                    QueueLifecycleCasGuard {
                        revision,
                        generation: successor.generation + 1,
                        payload_digest: &successor.payload_digest,
                    },
                    &next,
                )
                .await,
                Err(QueueLifecycleCasError::StaleRecord)
            ));

            store.conflict_next_update();
            assert!(matches!(
                compare_and_set_lifecycle_successor(
                    &store,
                    &plan,
                    resource,
                    QueueLifecycleCasGuard {
                        revision,
                        generation: successor.generation,
                        payload_digest: &successor.payload_digest,
                    },
                    &next,
                )
                .await,
                Err(QueueLifecycleCasError::Conflict)
            ));
        });
    }

    #[test]
    fn repository_preserves_corruption_evidence_in_repair_required_record() {
        block_on(async {
            let store = FakeStore::default();
            let plan = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
            let invalid = br#"{"schema_version":1,"state":"active","generation":9}"#.to_vec();
            let invalid_digest = digest_bytes(&invalid);
            store.force(7, invalid);

            let outcome = reconcile_lifecycle_record(&store, &plan, &plan.resources[0], 5_000)
                .await
                .unwrap();
            assert!(outcome.repaired_corruption);
            assert_eq!(outcome.record.state, QueueLifecycleState::RepairRequired);
            assert_eq!(outcome.record.generation, 10);
            assert_eq!(
                outcome
                    .record
                    .repair
                    .as_ref()
                    .unwrap()
                    .invalid_record_sha256,
                invalid_digest
            );
            outcome.record.validate(context(&plan)).unwrap();
        });
    }

    #[test]
    fn repository_repair_requires_sealed_evidence_and_exact_operator_guards() {
        block_on(async {
            let store = FakeStore::default();
            let plan = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
            let invalid = br#"{"schema_version":1,"state":"active","generation":9}"#.to_vec();
            store.force(7, invalid);
            let desired_digest = desired_config_digest(&plan, &plan.resources[0]).unwrap();

            assert!(matches!(
                repair_lifecycle_record(
                    &store,
                    &plan,
                    &plan.resources[0],
                    repair_request(7, 9, &desired_digest, &desired_digest, 5_000),
                )
                .await,
                Err(QueueLifecycleRepairError::UnsealedInvalidRecord {
                    reason: "decode_failed"
                })
            ));

            let normalized = reconcile_lifecycle_record(&store, &plan, &plan.resources[0], 6_000)
                .await
                .unwrap();
            assert_eq!(normalized.record.state, QueueLifecycleState::RepairRequired);
            assert_eq!(normalized.record.generation, 10);

            assert!(matches!(
                repair_lifecycle_record(
                    &store,
                    &plan,
                    &plan.resources[0],
                    repair_request(
                        normalized.revision - 1,
                        normalized.record.generation,
                        &desired_digest,
                        &desired_digest,
                        7_000,
                    ),
                )
                .await,
                Err(QueueLifecycleRepairError::StaleRevision { .. })
            ));
            assert!(matches!(
                repair_lifecycle_record(
                    &store,
                    &plan,
                    &plan.resources[0],
                    repair_request(
                        normalized.revision,
                        normalized.record.generation - 1,
                        &desired_digest,
                        &desired_digest,
                        7_000,
                    ),
                )
                .await,
                Err(QueueLifecycleRepairError::StaleGeneration { .. })
            ));
            let different_live_digest = digest_bytes(b"different live configuration");
            assert!(matches!(
                repair_lifecycle_record(
                    &store,
                    &plan,
                    &plan.resources[0],
                    repair_request(
                        normalized.revision,
                        normalized.record.generation,
                        &desired_digest,
                        &different_live_digest,
                        7_000,
                    ),
                )
                .await,
                Err(QueueLifecycleRepairError::ObservedConfigMismatch)
            ));

            store.conflict_next_update();
            assert!(matches!(
                repair_lifecycle_record(
                    &store,
                    &plan,
                    &plan.resources[0],
                    repair_request(
                        normalized.revision,
                        normalized.record.generation,
                        &desired_digest,
                        &desired_digest,
                        7_000,
                    ),
                )
                .await,
                Err(QueueLifecycleRepairError::CompareAndSetConflict)
            ));
            let current = store.load("ignored").await.unwrap().unwrap();
            let repaired = repair_lifecycle_record(
                &store,
                &plan,
                &plan.resources[0],
                repair_request(
                    current.revision,
                    normalized.record.generation,
                    &desired_digest,
                    &desired_digest,
                    7_000,
                ),
            )
            .await
            .unwrap();
            assert_eq!(repaired.previous_generation, 10);
            assert_eq!(repaired.record.generation, 11);
            assert_eq!(repaired.record.state, QueueLifecycleState::Active);
            assert!(repaired.record.repair.is_none());
            repaired.record.validate(context(&plan)).unwrap();
            let stored = store.load("ignored").await.unwrap().unwrap();
            assert_eq!(stored.revision, repaired.revision);
            assert_eq!(
                decode_record(&stored.bytes, context(&plan)),
                QueueLifecycleRead::Valid(Box::new(repaired.record))
            );
        });
    }

    #[test]
    fn idle_detector_requires_three_separated_stable_windows_without_mutating_record() {
        let policy = QueueLifecyclePolicy {
            idle_after_seconds: 60,
            observation_window_seconds: 10,
            ..Default::default()
        };
        let plan = plan_with_policy(policy, "generation-a");
        let record = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 0).unwrap();
        let original = record.clone();
        let mut detector = QueueIdleDetector::default();

        let first = detector.observe(&record, &observed_sample(&record, 60_000));
        assert_eq!(first.stable_observations, 1);
        assert!(!first.would_quiesce);

        let too_soon = detector.observe(&record, &observed_sample(&record, 65_000));
        assert_eq!(too_soon.stable_observations, 1);
        assert_eq!(too_soon.vetoes, vec![QueueIdleVeto::ObservationWindow]);

        let second = detector.observe(&record, &observed_sample(&record, 70_000));
        assert_eq!(second.stable_observations, 2);
        assert!(!second.would_quiesce);
        let third = detector.observe(&record, &observed_sample(&record, 80_000));
        assert_eq!(third.stable_observations, 3);
        assert!(third.would_quiesce);
        assert_eq!(record, original);
    }

    #[test]
    fn idle_detector_labels_every_veto_and_resets_after_boundary_flapping() {
        let policy = QueueLifecyclePolicy {
            idle_after_seconds: 60,
            observation_window_seconds: 10,
            ..Default::default()
        };
        let plan = plan_with_policy(policy, "generation-a");
        let mut record = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 0).unwrap();
        record.state = QueueLifecycleState::Quiescing;
        record.operation_lease = Some(QueueLifecycleOperationLease {
            operation_id: "idle-check".to_string(),
            owner: "node-a".to_string(),
            generation: record.generation,
            acquired_at_ms: 0,
            expires_at_ms: 120_000,
        });
        record.payload_digest.clear();
        record.seal().unwrap();

        let mut sample = observed_sample(&record, 30_000);
        sample.config_digest = digest_bytes(b"other config");
        sample.primary_messages = 1;
        sample.pending_messages = 2;
        sample.ack_pending = 3;
        sample.in_flight = 4;
        sample.dlq_messages = 5;
        sample.consumer_configured = false;
        sample.healthy = false;
        let mut detector = QueueIdleDetector::default();
        let decision = detector.observe(&record, &sample);
        assert_eq!(
            decision.vetoes,
            vec![
                QueueIdleVeto::LifecycleState,
                QueueIdleVeto::ConfigGeneration,
                QueueIdleVeto::RecentActivity,
                QueueIdleVeto::PendingMessages,
                QueueIdleVeto::AckPending,
                QueueIdleVeto::InFlight,
                QueueIdleVeto::DeadLetters,
                QueueIdleVeto::NoConsumer,
                QueueIdleVeto::Unhealthy,
                QueueIdleVeto::OperationLease,
            ]
        );
        assert_eq!(decision.stable_observations, 0);

        let active = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 0).unwrap();
        let first = detector.observe(&active, &observed_sample(&active, 60_000));
        assert_eq!(first.stable_observations, 1);
        // Model the exact post-ACK boundary: JetStream already reports zero
        // pending and zero ACK-pending work, while the accepted settlement was
        // recorded immediately before this observation. The settlement must
        // reset the candidate and restart the full idle interval; zero broker
        // counters alone must never preserve the prior idle evidence.
        let mut settled = observed_sample(&active, 70_000);
        settled.activity.settlement_at_ms = Some(69_999);
        let immediately_after_ack = detector.observe(&active, &settled);
        assert_eq!(
            immediately_after_ack.vetoes,
            vec![QueueIdleVeto::RecentActivity]
        );
        assert_eq!(immediately_after_ack.last_activity_at_ms, 69_999);
        assert_eq!(immediately_after_ack.stable_observations, 0);

        let mut before_full_idle_interval = observed_sample(&active, 129_998);
        before_full_idle_interval.activity.settlement_at_ms = Some(69_999);
        assert_eq!(
            detector.observe(&active, &before_full_idle_interval).vetoes,
            vec![QueueIdleVeto::RecentActivity]
        );

        let mut after_full_idle_interval = observed_sample(&active, 129_999);
        after_full_idle_interval.activity.settlement_at_ms = Some(69_999);
        assert_eq!(
            detector
                .observe(&active, &after_full_idle_interval)
                .stable_observations,
            1
        );
        let mut second_after_ack = observed_sample(&active, 139_999);
        second_after_ack.activity.settlement_at_ms = Some(69_999);
        assert!(!detector.observe(&active, &second_after_ack).would_quiesce);
        let mut third_after_ack = observed_sample(&active, 149_999);
        third_after_ack.activity.settlement_at_ms = Some(69_999);
        assert!(detector.observe(&active, &third_after_ack).would_quiesce);
    }

    #[test]
    fn idle_detector_reports_the_control_ready_veto_label() {
        let plan = plan_with_policy(QueueLifecyclePolicy::default(), "generation-a");
        let record = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 1_000).unwrap();
        let mut sample = observed_sample(
            &record,
            1_000 + record.policy.idle_after_seconds.saturating_mul(1_000),
        );
        sample.control_ready = false;

        let decision = QueueIdleDetector::default().observe(&record, &sample);
        assert_eq!(decision.vetoes, vec![QueueIdleVeto::ControlState]);
        assert_eq!(QueueIdleVeto::ControlState.label(), "control_state");
        assert!(!decision.would_quiesce);
    }

    #[test]
    fn future_activity_and_clock_regression_never_predict_idle() {
        let policy = QueueLifecyclePolicy {
            idle_after_seconds: 60,
            ..Default::default()
        };
        let plan = plan_with_policy(policy, "generation-a");
        let record = QueueLifecycleRecord::bootstrap(&plan, &plan.resources[0], 0).unwrap();
        let mut detector = QueueIdleDetector::default();
        detector.observe(&record, &observed_sample(&record, 100_000));
        let mut sample = observed_sample(&record, 90_000);
        sample.activity.ingress_at_ms = Some(120_000);
        let decision = detector.observe(&record, &sample);
        assert!(decision.vetoes.contains(&QueueIdleVeto::ClockRegression));
        assert!(!decision.would_quiesce);
    }
}
