// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Digest-sealed, resumable queue archive/delete/restore operations.
//!
//! The hot lifecycle record remains the fencing authority. This module holds
//! the larger phase evidence separately so publishers never need to download
//! snapshot manifests or chunk inventories merely to decide whether a stream
//! is materialized.

use super::lifecycle::{QueueLifecycleStore, QueueLifecycleStoreError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const QUEUE_HIBERNATION_OPERATION_SCHEMA_VERSION: u16 = 1;
pub const QUEUE_ARCHIVE_SCHEMA_VERSION: u16 = 1;

pub fn current_operation_key(physical_queue: &str) -> String {
    format!("lifecycle.{physical_queue}.operation")
}

fn completed_operation_key(physical_queue: &str, operation_id: &str) -> String {
    format!("lifecycle.{physical_queue}.operations.{operation_id}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueHibernationOperationKind {
    Archive,
    Delete,
    Restore,
}

impl QueueHibernationOperationKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Archive => "archive",
            Self::Delete => "delete",
            Self::Restore => "restore",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueHibernationPhase {
    Planned,
    LifecycleClaimed,
    PrimaryArchived,
    DlqArchived,
    ManifestSealed,
    ArchiveVerified,
    ConsumerDeleted,
    PrimaryDeleted,
    DlqDisposed,
    DeleteVerified,
    PrimaryRestored,
    DlqRestored,
    MaterializationVerified,
    LifecycleCommitted,
    Complete,
    RepairRequired,
    #[serde(other)]
    Unknown,
}

impl QueueHibernationPhase {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Complete | Self::RepairRequired)
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::LifecycleClaimed => "lifecycle_claimed",
            Self::PrimaryArchived => "primary_archived",
            Self::DlqArchived => "dlq_archived",
            Self::ManifestSealed => "manifest_sealed",
            Self::ArchiveVerified => "archive_verified",
            Self::ConsumerDeleted => "consumer_deleted",
            Self::PrimaryDeleted => "primary_deleted",
            Self::DlqDisposed => "dlq_disposed",
            Self::DeleteVerified => "delete_verified",
            Self::PrimaryRestored => "primary_restored",
            Self::DlqRestored => "dlq_restored",
            Self::MaterializationVerified => "materialization_verified",
            Self::LifecycleCommitted => "lifecycle_committed",
            Self::Complete => "complete",
            Self::RepairRequired => "repair_required",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueDlqDisposition {
    Retain,
    Delete,
}

impl QueueDlqDisposition {
    pub fn label(self) -> &'static str {
        match self {
            Self::Retain => "retain",
            Self::Delete => "delete",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueHibernationLease {
    pub owner: String,
    pub generation: u64,
    pub acquired_at_ms: u64,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueArchiveObjectPointer {
    pub key: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueDeletePostcondition {
    pub consumer_absent: bool,
    pub primary_absent: bool,
    pub dlq_absent: bool,
    #[serde(default)]
    pub remaining_resources: Vec<String>,
    pub observed_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueRestorePostcondition {
    pub config_digest: String,
    pub primary_present: bool,
    pub dlq_present: bool,
    pub consumer_present: bool,
    pub observed_at_ms: u64,
}

/// The current resumable operation for one physical queue.
///
/// Phase updates use KV compare-and-set. `base_lifecycle_*` freezes the state
/// observed before the claim, while `claimed_lifecycle_*` identifies the exact
/// transitional record that authorizes side effects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueHibernationOperation {
    pub schema_version: u16,
    pub operation_id: String,
    pub kind: QueueHibernationOperationKind,
    pub phase: QueueHibernationPhase,
    pub namespace_digest: String,
    pub logical_queue: String,
    pub physical_queue: String,
    pub plan_generation: String,
    pub config_digest: String,
    pub archive_uri: String,
    pub base_lifecycle_revision: u64,
    pub base_lifecycle_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_lifecycle_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_lifecycle_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<QueueHibernationLease>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_descriptor: Option<QueueArchiveObjectPointer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dlq_descriptor: Option<QueueArchiveObjectPointer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dlq_disposition: Option<QueueDlqDisposition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_loss_override: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dlq_backup_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_postcondition: Option<QueueDeletePostcondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_postcondition: Option<QueueRestorePostcondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_reason: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub payload_digest: String,
}

#[derive(Serialize)]
struct QueueHibernationOperationPayload<'a> {
    schema_version: u16,
    operation_id: &'a str,
    kind: QueueHibernationOperationKind,
    phase: QueueHibernationPhase,
    namespace_digest: &'a str,
    logical_queue: &'a str,
    physical_queue: &'a str,
    plan_generation: &'a str,
    config_digest: &'a str,
    archive_uri: &'a str,
    base_lifecycle_revision: u64,
    base_lifecycle_generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    claimed_lifecycle_revision: &'a Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    claimed_lifecycle_generation: &'a Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lease: &'a Option<QueueHibernationLease>,
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_descriptor: &'a Option<QueueArchiveObjectPointer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dlq_descriptor: &'a Option<QueueArchiveObjectPointer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    manifest_sha256: &'a Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dlq_disposition: &'a Option<QueueDlqDisposition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_loss_override: &'a Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirmation_digest: &'a Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dlq_backup_uri: &'a Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delete_postcondition: &'a Option<QueueDeletePostcondition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_postcondition: &'a Option<QueueRestorePostcondition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repair_reason: &'a Option<String>,
    created_at_ms: u64,
    updated_at_ms: u64,
}

#[derive(Debug, Clone)]
pub struct QueueHibernationOperationRequest<'a> {
    pub operation_id: &'a str,
    pub kind: QueueHibernationOperationKind,
    pub namespace_digest: &'a str,
    pub logical_queue: &'a str,
    pub physical_queue: &'a str,
    pub plan_generation: &'a str,
    pub config_digest: &'a str,
    pub archive_uri: &'a str,
    pub base_lifecycle_revision: u64,
    pub base_lifecycle_generation: u64,
    pub owner: &'a str,
    pub now_ms: u64,
    pub expires_at_ms: u64,
    pub manifest_sha256: Option<&'a str>,
    pub dlq_disposition: Option<QueueDlqDisposition>,
    pub data_loss_override: Option<bool>,
    pub confirmation_digest: Option<&'a str>,
    pub dlq_backup_uri: Option<&'a str>,
}

impl QueueHibernationOperation {
    pub fn new(
        request: QueueHibernationOperationRequest<'_>,
    ) -> Result<Self, QueueHibernationOperationError> {
        if request.expires_at_ms <= request.now_ms {
            return Err(QueueHibernationOperationError::InvalidLease);
        }
        let mut operation = Self {
            schema_version: QUEUE_HIBERNATION_OPERATION_SCHEMA_VERSION,
            operation_id: request.operation_id.to_string(),
            kind: request.kind,
            phase: QueueHibernationPhase::Planned,
            namespace_digest: request.namespace_digest.to_string(),
            logical_queue: request.logical_queue.to_string(),
            physical_queue: request.physical_queue.to_string(),
            plan_generation: request.plan_generation.to_string(),
            config_digest: request.config_digest.to_string(),
            archive_uri: request.archive_uri.to_string(),
            base_lifecycle_revision: request.base_lifecycle_revision,
            base_lifecycle_generation: request.base_lifecycle_generation,
            claimed_lifecycle_revision: None,
            claimed_lifecycle_generation: None,
            lease: Some(QueueHibernationLease {
                owner: request.owner.to_string(),
                generation: 1,
                acquired_at_ms: request.now_ms,
                expires_at_ms: request.expires_at_ms,
            }),
            primary_descriptor: None,
            dlq_descriptor: None,
            manifest_sha256: request.manifest_sha256.map(ToOwned::to_owned),
            dlq_disposition: request.dlq_disposition,
            data_loss_override: request.data_loss_override,
            confirmation_digest: request.confirmation_digest.map(ToOwned::to_owned),
            dlq_backup_uri: request.dlq_backup_uri.map(ToOwned::to_owned),
            delete_postcondition: None,
            restore_postcondition: None,
            repair_reason: None,
            created_at_ms: request.now_ms,
            updated_at_ms: request.now_ms,
            payload_digest: String::new(),
        };
        operation.seal()?;
        Ok(operation)
    }

    pub fn validate(&self) -> Result<(), QueueHibernationOperationError> {
        if self.schema_version != QUEUE_HIBERNATION_OPERATION_SCHEMA_VERSION {
            return Err(QueueHibernationOperationError::UnknownSchema);
        }
        validate_name(&self.operation_id)?;
        validate_digest(&self.namespace_digest)?;
        validate_name(&self.logical_queue)?;
        validate_name(&self.physical_queue)?;
        validate_name(&self.plan_generation)?;
        validate_digest(&self.config_digest)?;
        validate_uri(&self.archive_uri)?;
        if self.base_lifecycle_revision == 0
            || self.base_lifecycle_generation == 0
            || self.created_at_ms == 0
            || self.updated_at_ms < self.created_at_ms
            || self.phase == QueueHibernationPhase::Unknown
        {
            return Err(QueueHibernationOperationError::InvalidShape);
        }
        if self.phase.terminal() != self.lease.is_none() {
            return Err(QueueHibernationOperationError::InvalidLease);
        }
        if let Some(lease) = &self.lease {
            validate_name(&lease.owner)?;
            if lease.generation == 0
                || lease.acquired_at_ms > lease.expires_at_ms
                || lease.expires_at_ms <= self.updated_at_ms
            {
                return Err(QueueHibernationOperationError::InvalidLease);
            }
        }
        match (
            self.claimed_lifecycle_revision,
            self.claimed_lifecycle_generation,
        ) {
            (Some(revision), Some(generation)) if revision > 0 && generation > 0 => {}
            (None, None)
                if self.phase == QueueHibernationPhase::Planned
                    || self.phase == QueueHibernationPhase::RepairRequired
                    || (self.kind == QueueHibernationOperationKind::Restore
                        && self.phase == QueueHibernationPhase::ArchiveVerified) => {}
            _ => return Err(QueueHibernationOperationError::InvalidLifecycleGuard),
        }
        if let Some(pointer) = &self.primary_descriptor {
            pointer.validate()?;
        }
        if let Some(pointer) = &self.dlq_descriptor {
            pointer.validate()?;
        }
        if let Some(digest) = &self.manifest_sha256 {
            validate_digest(digest)?;
        }
        if let Some(digest) = &self.confirmation_digest {
            validate_digest(digest)?;
        }
        if let Some(uri) = &self.dlq_backup_uri {
            if uri.is_empty() || uri.len() > 4096 || uri.chars().any(char::is_control) {
                return Err(QueueHibernationOperationError::InvalidArchiveUri);
            }
        }
        if let Some(postcondition) = &self.delete_postcondition {
            postcondition.validate(self.dlq_disposition)?;
        }
        if let Some(postcondition) = &self.restore_postcondition {
            validate_digest(&postcondition.config_digest)?;
            if !postcondition.primary_present
                || !postcondition.dlq_present
                || !postcondition.consumer_present
                || postcondition.observed_at_ms == 0
            {
                return Err(QueueHibernationOperationError::InvalidPostcondition);
            }
        }
        self.validate_phase_evidence()?;
        if let Some(reason) = &self.repair_reason {
            validate_reason(reason)?;
        }
        if (self.phase == QueueHibernationPhase::RepairRequired) != self.repair_reason.is_some() {
            return Err(QueueHibernationOperationError::InvalidRepairEvidence);
        }
        let digest = digest_bytes(&self.canonical_payload()?);
        if !constant_time_eq(digest.as_bytes(), self.payload_digest.as_bytes()) {
            return Err(QueueHibernationOperationError::DigestMismatch);
        }
        Ok(())
    }

    pub fn claim_lifecycle(
        &self,
        revision: u64,
        generation: u64,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        let claimable = self.phase == QueueHibernationPhase::Planned
            || (self.kind == QueueHibernationOperationKind::Restore
                && self.phase == QueueHibernationPhase::ArchiveVerified);
        if !claimable || revision == 0 || generation == 0 {
            return Err(QueueHibernationOperationError::InvalidTransition {
                from: self.phase,
                to: QueueHibernationPhase::LifecycleClaimed,
            });
        }
        let mut successor = self.clone();
        successor.claimed_lifecycle_revision = Some(revision);
        successor.claimed_lifecycle_generation = Some(generation);
        successor.advance_to(QueueHibernationPhase::LifecycleClaimed, now_ms)?;
        Ok(successor)
    }

    pub fn record_primary_archive(
        &self,
        pointer: QueueArchiveObjectPointer,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        pointer.validate()?;
        let mut successor = self.clone();
        successor.primary_descriptor = Some(pointer);
        successor.advance_to(QueueHibernationPhase::PrimaryArchived, now_ms)?;
        Ok(successor)
    }

    pub fn record_dlq_archive(
        &self,
        pointer: QueueArchiveObjectPointer,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        pointer.validate()?;
        let mut successor = self.clone();
        successor.dlq_descriptor = Some(pointer);
        successor.advance_to(QueueHibernationPhase::DlqArchived, now_ms)?;
        Ok(successor)
    }

    pub fn record_manifest(
        &self,
        manifest_sha256: impl Into<String>,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        let mut successor = self.clone();
        successor.manifest_sha256 = Some(manifest_sha256.into());
        successor.advance_to(QueueHibernationPhase::ManifestSealed, now_ms)?;
        Ok(successor)
    }

    pub fn record_delete_postcondition(
        &self,
        postcondition: QueueDeletePostcondition,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        postcondition.validate(self.dlq_disposition)?;
        let mut successor = self.clone();
        successor.delete_postcondition = Some(postcondition);
        successor.advance_to(QueueHibernationPhase::DeleteVerified, now_ms)?;
        Ok(successor)
    }

    pub fn record_restore_postcondition(
        &self,
        postcondition: QueueRestorePostcondition,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        let mut successor = self.clone();
        successor.restore_postcondition = Some(postcondition);
        successor.advance_to(QueueHibernationPhase::MaterializationVerified, now_ms)?;
        Ok(successor)
    }

    pub fn advance(
        &self,
        phase: QueueHibernationPhase,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        let mut successor = self.clone();
        successor.advance_to(phase, now_ms)?;
        Ok(successor)
    }

    pub fn take_over(
        &self,
        owner: impl Into<String>,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        let lease = self
            .lease
            .as_ref()
            .ok_or(QueueHibernationOperationError::OperationTerminal)?;
        if lease.expires_at_ms > now_ms {
            return Err(QueueHibernationOperationError::OperationStillOwned);
        }
        if expires_at_ms <= now_ms {
            return Err(QueueHibernationOperationError::InvalidLease);
        }
        let mut successor = self.clone();
        successor.lease = Some(QueueHibernationLease {
            owner: owner.into(),
            generation: lease
                .generation
                .checked_add(1)
                .ok_or(QueueHibernationOperationError::GenerationOverflow)?,
            acquired_at_ms: now_ms,
            expires_at_ms,
        });
        successor.updated_at_ms = now_ms;
        successor.seal()?;
        Ok(successor)
    }

    pub fn rebind_lifecycle(
        &self,
        revision: u64,
        generation: u64,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        if self.phase == QueueHibernationPhase::Planned
            || self.phase.terminal()
            || revision == 0
            || generation == 0
        {
            return Err(QueueHibernationOperationError::InvalidLifecycleGuard);
        }
        let mut successor = self.clone();
        successor.claimed_lifecycle_revision = Some(revision);
        successor.claimed_lifecycle_generation = Some(generation);
        successor.updated_at_ms = now_ms;
        successor.seal()?;
        Ok(successor)
    }

    pub fn mark_repair_required(
        &self,
        reason: impl Into<String>,
        now_ms: u64,
    ) -> Result<Self, QueueHibernationOperationError> {
        if self.phase.terminal() {
            return Err(QueueHibernationOperationError::OperationTerminal);
        }
        let mut successor = self.clone();
        successor.phase = QueueHibernationPhase::RepairRequired;
        successor.repair_reason = Some(reason.into());
        successor.lease = None;
        successor.updated_at_ms = now_ms;
        successor.seal()?;
        Ok(successor)
    }

    fn advance_to(
        &mut self,
        phase: QueueHibernationPhase,
        now_ms: u64,
    ) -> Result<(), QueueHibernationOperationError> {
        if phase == self.phase {
            self.updated_at_ms = now_ms;
            return self.seal();
        }
        if !valid_transition(self.kind, self.phase, phase) {
            return Err(QueueHibernationOperationError::InvalidTransition {
                from: self.phase,
                to: phase,
            });
        }
        self.phase = phase;
        self.updated_at_ms = now_ms;
        if phase == QueueHibernationPhase::Complete {
            self.lease = None;
        }
        self.seal()?;
        Ok(())
    }

    fn validate_phase_evidence(&self) -> Result<(), QueueHibernationOperationError> {
        if self.phase == QueueHibernationPhase::RepairRequired {
            if self.kind != QueueHibernationOperationKind::Archive && self.manifest_sha256.is_none()
            {
                return Err(QueueHibernationOperationError::InvalidPhaseEvidence);
            }
            return Ok(());
        }
        let archive_rank = match self.phase {
            QueueHibernationPhase::Planned => Some(0),
            QueueHibernationPhase::LifecycleClaimed => Some(1),
            QueueHibernationPhase::PrimaryArchived => Some(2),
            QueueHibernationPhase::DlqArchived => Some(3),
            QueueHibernationPhase::ManifestSealed => Some(4),
            QueueHibernationPhase::ArchiveVerified => Some(5),
            QueueHibernationPhase::LifecycleCommitted => Some(6),
            QueueHibernationPhase::Complete => Some(7),
            QueueHibernationPhase::RepairRequired => None,
            _ => None,
        };
        match self.kind {
            QueueHibernationOperationKind::Archive => {
                let rank = archive_rank.ok_or(QueueHibernationOperationError::InvalidShape)?;
                if (rank >= 2) != self.primary_descriptor.is_some()
                    || (rank >= 3) != self.dlq_descriptor.is_some()
                    || (rank >= 4) != self.manifest_sha256.is_some()
                    || self.dlq_disposition.is_some()
                    || self.data_loss_override.is_some()
                    || self.confirmation_digest.is_some()
                    || self.dlq_backup_uri.is_some()
                    || self.delete_postcondition.is_some()
                    || self.restore_postcondition.is_some()
                {
                    return Err(QueueHibernationOperationError::InvalidPhaseEvidence);
                }
            }
            QueueHibernationOperationKind::Delete => {
                if self.manifest_sha256.is_none()
                    || self.dlq_disposition.is_none()
                    || self.data_loss_override.is_none()
                    || self.confirmation_digest.is_none()
                    || self.primary_descriptor.is_some()
                    || self.dlq_descriptor.is_some()
                    || self.restore_postcondition.is_some()
                    || matches!(
                        self.phase,
                        QueueHibernationPhase::PrimaryArchived
                            | QueueHibernationPhase::DlqArchived
                            | QueueHibernationPhase::ManifestSealed
                            | QueueHibernationPhase::ArchiveVerified
                            | QueueHibernationPhase::PrimaryRestored
                            | QueueHibernationPhase::DlqRestored
                            | QueueHibernationPhase::MaterializationVerified
                    )
                    || (matches!(
                        self.phase,
                        QueueHibernationPhase::DeleteVerified
                            | QueueHibernationPhase::LifecycleCommitted
                            | QueueHibernationPhase::Complete
                    ) != self.delete_postcondition.is_some())
                {
                    return Err(QueueHibernationOperationError::InvalidPhaseEvidence);
                }
            }
            QueueHibernationOperationKind::Restore => {
                if self.manifest_sha256.is_none()
                    || self.dlq_disposition.is_some()
                    || self.data_loss_override.is_some()
                    || self.confirmation_digest.is_some()
                    || self.dlq_backup_uri.is_some()
                    || self.primary_descriptor.is_some()
                    || self.dlq_descriptor.is_some()
                    || self.delete_postcondition.is_some()
                    || matches!(
                        self.phase,
                        QueueHibernationPhase::PrimaryArchived
                            | QueueHibernationPhase::DlqArchived
                            | QueueHibernationPhase::ManifestSealed
                            | QueueHibernationPhase::ConsumerDeleted
                            | QueueHibernationPhase::PrimaryDeleted
                            | QueueHibernationPhase::DlqDisposed
                            | QueueHibernationPhase::DeleteVerified
                    )
                    || (matches!(
                        self.phase,
                        QueueHibernationPhase::MaterializationVerified
                            | QueueHibernationPhase::LifecycleCommitted
                            | QueueHibernationPhase::Complete
                    ) != self.restore_postcondition.is_some())
                {
                    return Err(QueueHibernationOperationError::InvalidPhaseEvidence);
                }
            }
        }
        Ok(())
    }

    fn canonical_payload(&self) -> Result<Vec<u8>, QueueHibernationOperationError> {
        serde_json::to_vec(&QueueHibernationOperationPayload {
            schema_version: self.schema_version,
            operation_id: &self.operation_id,
            kind: self.kind,
            phase: self.phase,
            namespace_digest: &self.namespace_digest,
            logical_queue: &self.logical_queue,
            physical_queue: &self.physical_queue,
            plan_generation: &self.plan_generation,
            config_digest: &self.config_digest,
            archive_uri: &self.archive_uri,
            base_lifecycle_revision: self.base_lifecycle_revision,
            base_lifecycle_generation: self.base_lifecycle_generation,
            claimed_lifecycle_revision: &self.claimed_lifecycle_revision,
            claimed_lifecycle_generation: &self.claimed_lifecycle_generation,
            lease: &self.lease,
            primary_descriptor: &self.primary_descriptor,
            dlq_descriptor: &self.dlq_descriptor,
            manifest_sha256: &self.manifest_sha256,
            dlq_disposition: &self.dlq_disposition,
            data_loss_override: &self.data_loss_override,
            confirmation_digest: &self.confirmation_digest,
            dlq_backup_uri: &self.dlq_backup_uri,
            delete_postcondition: &self.delete_postcondition,
            restore_postcondition: &self.restore_postcondition,
            repair_reason: &self.repair_reason,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
        })
        .map_err(|_| QueueHibernationOperationError::Serialization)
    }

    fn seal(&mut self) -> Result<(), QueueHibernationOperationError> {
        self.payload_digest.clear();
        self.validate_without_digest()?;
        self.payload_digest = digest_bytes(&self.canonical_payload()?);
        Ok(())
    }

    fn validate_without_digest(&self) -> Result<(), QueueHibernationOperationError> {
        let mut candidate = self.clone();
        candidate.payload_digest = digest_bytes(&candidate.canonical_payload()?);
        candidate.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredQueueHibernationOperation {
    pub revision: u64,
    pub operation: QueueHibernationOperation,
}

/// A fail-closed projection of an invalid durable operation record.
///
/// The observed fields are diagnostic hints only. The raw digest lets an
/// operator correlate the exact bytes with durable repair evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueueHibernationRepairProjection {
    pub reason: &'static str,
    pub invalid_record_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_operation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_phase: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueHibernationRead {
    Valid(Box<QueueHibernationOperation>),
    RepairRequired(QueueHibernationRepairProjection),
}

/// Compact operation state for runtime JSON. Operation IDs are useful for
/// audit correlation here but are deliberately never used as metric labels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueueHibernationOperationStatus {
    pub record_status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease: Option<QueueHibernationLease>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invalid_record_sha256: Option<String>,
}

impl QueueHibernationOperationStatus {
    pub fn missing() -> Self {
        Self {
            record_status: "missing",
            revision: None,
            operation_id: None,
            kind: None,
            phase: None,
            lease: None,
            updated_at_ms: None,
            repair_reason: None,
            invalid_record_sha256: None,
        }
    }

    pub fn unavailable() -> Self {
        Self {
            record_status: "unavailable",
            ..Self::missing()
        }
    }
}

impl QueueHibernationRead {
    pub fn status(&self, revision: u64) -> QueueHibernationOperationStatus {
        match self {
            Self::Valid(operation) => QueueHibernationOperationStatus {
                record_status: "valid",
                revision: Some(revision),
                operation_id: Some(operation.operation_id.clone()),
                kind: Some(operation.kind.label().to_string()),
                phase: Some(operation.phase.label().to_string()),
                lease: operation.lease.clone(),
                updated_at_ms: Some(operation.updated_at_ms),
                repair_reason: operation.repair_reason.clone(),
                invalid_record_sha256: None,
            },
            Self::RepairRequired(repair) => QueueHibernationOperationStatus {
                record_status: repair.reason,
                revision: Some(revision),
                operation_id: repair.observed_operation_id.clone(),
                kind: repair.observed_kind.clone(),
                phase: repair.observed_phase.clone(),
                lease: None,
                updated_at_ms: None,
                repair_reason: None,
                invalid_record_sha256: Some(repair.invalid_record_sha256.clone()),
            },
        }
    }
}

/// Decode untrusted durable operation bytes without allowing corruption or a
/// record for another queue to masquerade as resumable work.
fn decode_operation(
    bytes: &[u8],
    namespace_digest: &str,
    logical_queue: &str,
    physical_queue: &str,
) -> QueueHibernationRead {
    let raw_digest = digest_bytes(bytes);
    let raw = serde_json::from_slice::<serde_json::Value>(bytes).ok();
    let projection = |reason: &'static str| QueueHibernationRepairProjection {
        reason,
        invalid_record_sha256: raw_digest.clone(),
        observed_operation_id: raw
            .as_ref()
            .and_then(|value| value.get("operation_id"))
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned),
        observed_kind: raw
            .as_ref()
            .and_then(|value| value.get("kind"))
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned),
        observed_phase: raw
            .as_ref()
            .and_then(|value| value.get("phase"))
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned),
    };
    let operation = match serde_json::from_slice::<QueueHibernationOperation>(bytes) {
        Ok(operation) => operation,
        Err(_) => return QueueHibernationRead::RepairRequired(projection("decode_failed")),
    };
    if operation.namespace_digest != namespace_digest
        || operation.logical_queue != logical_queue
        || operation.physical_queue != physical_queue
    {
        return QueueHibernationRead::RepairRequired(projection("wrong_queue"));
    }
    match operation.validate() {
        Ok(()) => QueueHibernationRead::Valid(Box::new(operation)),
        Err(error) => QueueHibernationRead::RepairRequired(projection(error.reason_label())),
    }
}

pub async fn inspect_current_operation<S: QueueLifecycleStore>(
    store: &S,
    namespace_digest: &str,
    logical_queue: &str,
    physical_queue: &str,
) -> Result<Option<(u64, QueueHibernationRead)>, QueueLifecycleStoreError> {
    let key = current_operation_key(physical_queue);
    let Some(stored) = store.load(&key).await? else {
        return Ok(None);
    };
    Ok(Some((
        stored.revision,
        decode_operation(
            &stored.bytes,
            namespace_digest,
            logical_queue,
            physical_queue,
        ),
    )))
}

pub async fn load_current_operation<S: QueueLifecycleStore>(
    store: &S,
    namespace_digest: &str,
    logical_queue: &str,
    physical_queue: &str,
) -> Result<Option<StoredQueueHibernationOperation>, QueueHibernationRepositoryError> {
    let key = current_operation_key(physical_queue);
    let Some(stored) = store.load(&key).await? else {
        return Ok(None);
    };
    let operation: QueueHibernationOperation = serde_json::from_slice(&stored.bytes)
        .map_err(|_| QueueHibernationRepositoryError::DecodeFailed)?;
    operation.validate()?;
    if operation.namespace_digest != namespace_digest
        || operation.logical_queue != logical_queue
        || operation.physical_queue != physical_queue
    {
        return Err(QueueHibernationRepositoryError::WrongQueue);
    }
    Ok(Some(StoredQueueHibernationOperation {
        revision: stored.revision,
        operation,
    }))
}

pub async fn write_current_operation<S: QueueLifecycleStore>(
    store: &S,
    operation: &QueueHibernationOperation,
    expected_revision: Option<u64>,
) -> Result<u64, QueueHibernationRepositoryError> {
    operation.validate()?;
    let key = current_operation_key(&operation.physical_queue);
    let bytes = serde_json::to_vec(operation)
        .map_err(|_| QueueHibernationRepositoryError::Serialization)?;
    let result = match expected_revision {
        Some(revision) => store.update(&key, bytes, revision).await,
        None => store.create(&key, bytes).await,
    };
    match result {
        Ok(revision) => Ok(revision),
        Err(QueueLifecycleStoreError::Conflict) => Err(QueueHibernationRepositoryError::Conflict),
        Err(error) => Err(error.into()),
    }
}

/// Preserve a terminal record under its immutable operation ID. Repeating the
/// same completion is idempotent; a different value at that key is corruption.
pub async fn seal_completed_operation<S: QueueLifecycleStore>(
    store: &S,
    operation: &QueueHibernationOperation,
) -> Result<u64, QueueHibernationRepositoryError> {
    operation.validate()?;
    if !operation.phase.terminal() {
        return Err(QueueHibernationRepositoryError::NotTerminal);
    }
    let key = completed_operation_key(&operation.physical_queue, &operation.operation_id);
    let bytes = serde_json::to_vec(operation)
        .map_err(|_| QueueHibernationRepositoryError::Serialization)?;
    match store.create(&key, bytes.clone()).await {
        Ok(revision) => Ok(revision),
        Err(QueueLifecycleStoreError::Conflict) => {
            let existing = store
                .load(&key)
                .await?
                .ok_or(QueueHibernationRepositoryError::Conflict)?;
            if constant_time_eq(existing.bytes.as_slice(), bytes.as_slice()) {
                Ok(existing.revision)
            } else {
                Err(QueueHibernationRepositoryError::HistoryMismatch)
            }
        }
        Err(error) => Err(error.into()),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum QueueHibernationRepositoryError {
    #[error("decode durable queue hibernation operation failed")]
    DecodeFailed,
    #[error("durable queue hibernation operation belongs to another queue")]
    WrongQueue,
    #[error("serialize durable queue hibernation operation failed")]
    Serialization,
    #[error("queue hibernation operation compare-and-set conflict")]
    Conflict,
    #[error("only a terminal queue hibernation operation can be sealed in history")]
    NotTerminal,
    #[error("completed queue hibernation operation history differs from the sealed record")]
    HistoryMismatch,
    #[error(transparent)]
    Operation(#[from] QueueHibernationOperationError),
    #[error(transparent)]
    Store(#[from] QueueLifecycleStoreError),
}

impl QueueArchiveObjectPointer {
    pub fn validate_key(value: &str) -> Result<(), QueueHibernationOperationError> {
        validate_object_key(value)
    }

    pub fn validate_sha256(value: &str) -> Result<(), QueueHibernationOperationError> {
        validate_digest(value)
    }

    pub fn validate(&self) -> Result<(), QueueHibernationOperationError> {
        Self::validate_key(&self.key)?;
        Self::validate_sha256(&self.sha256)?;
        if self.bytes == 0 {
            return Err(QueueHibernationOperationError::InvalidArchiveObject);
        }
        Ok(())
    }
}

impl QueueDeletePostcondition {
    fn validate(
        &self,
        disposition: Option<QueueDlqDisposition>,
    ) -> Result<(), QueueHibernationOperationError> {
        let expected_dlq_absent = disposition == Some(QueueDlqDisposition::Delete);
        if !self.consumer_absent
            || !self.primary_absent
            || self.dlq_absent != expected_dlq_absent
            || self.observed_at_ms == 0
        {
            return Err(QueueHibernationOperationError::InvalidPostcondition);
        }
        for resource in &self.remaining_resources {
            validate_name(resource)?;
        }
        if expected_dlq_absent != self.remaining_resources.is_empty() {
            return Err(QueueHibernationOperationError::InvalidPostcondition);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueArchiveChunk {
    pub key: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueArchiveStream {
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
    pub config: serde_json::Value,
    pub state: serde_json::Value,
    pub chunks: Vec<QueueArchiveChunk>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueArchiveManifest {
    pub schema_version: u16,
    pub logical_queue: String,
    pub physical_queue: String,
    pub deployment_generation: String,
    pub lifecycle_generation: u64,
    pub namespace_digest: String,
    pub config_digest: String,
    pub operation_id: String,
    pub created_at_ms: u64,
    pub primary: QueueArchiveStream,
    pub dlq: QueueArchiveStream,
}

impl QueueArchiveManifest {
    pub fn encoded(&self) -> Result<Vec<u8>, QueueHibernationOperationError> {
        serde_json::to_vec_pretty(self).map_err(|_| QueueHibernationOperationError::Serialization)
    }

    pub fn sha256(&self) -> Result<String, QueueHibernationOperationError> {
        Ok(digest_bytes(&self.encoded()?))
    }
}

fn valid_transition(
    kind: QueueHibernationOperationKind,
    from: QueueHibernationPhase,
    to: QueueHibernationPhase,
) -> bool {
    use QueueHibernationOperationKind as Kind;
    use QueueHibernationPhase as Phase;
    matches!(
        (kind, from, to),
        (Kind::Archive, Phase::Planned, Phase::LifecycleClaimed)
            | (
                Kind::Archive,
                Phase::LifecycleClaimed,
                Phase::PrimaryArchived
            )
            | (Kind::Archive, Phase::PrimaryArchived, Phase::DlqArchived)
            | (Kind::Archive, Phase::DlqArchived, Phase::ManifestSealed)
            | (Kind::Archive, Phase::ManifestSealed, Phase::ArchiveVerified)
            | (
                Kind::Archive,
                Phase::ArchiveVerified,
                Phase::LifecycleCommitted
            )
            | (Kind::Archive, Phase::LifecycleCommitted, Phase::Complete)
            | (Kind::Delete, Phase::Planned, Phase::LifecycleClaimed)
            | (
                Kind::Delete,
                Phase::LifecycleClaimed,
                Phase::ConsumerDeleted
            )
            | (Kind::Delete, Phase::ConsumerDeleted, Phase::PrimaryDeleted)
            | (Kind::Delete, Phase::PrimaryDeleted, Phase::DlqDisposed)
            | (Kind::Delete, Phase::DlqDisposed, Phase::DeleteVerified)
            | (
                Kind::Delete,
                Phase::DeleteVerified,
                Phase::LifecycleCommitted
            )
            | (Kind::Delete, Phase::LifecycleCommitted, Phase::Complete)
            | (Kind::Restore, Phase::Planned, Phase::ArchiveVerified)
            | (
                Kind::Restore,
                Phase::ArchiveVerified,
                Phase::LifecycleClaimed
            )
            | (
                Kind::Restore,
                Phase::LifecycleClaimed,
                Phase::PrimaryRestored
            )
            | (Kind::Restore, Phase::PrimaryRestored, Phase::DlqRestored)
            | (
                Kind::Restore,
                Phase::DlqRestored,
                Phase::MaterializationVerified
            )
            | (
                Kind::Restore,
                Phase::MaterializationVerified,
                Phase::LifecycleCommitted
            )
            | (Kind::Restore, Phase::LifecycleCommitted, Phase::Complete)
    )
}

fn validate_name(value: &str) -> Result<(), QueueHibernationOperationError> {
    if !value.is_empty()
        && value.len() <= 256
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
        })
    {
        Ok(())
    } else {
        Err(QueueHibernationOperationError::InvalidName)
    }
}

pub fn validate_operation_id(value: &str) -> Result<(), QueueHibernationOperationError> {
    validate_name(value)
}

fn validate_uri(value: &str) -> Result<(), QueueHibernationOperationError> {
    if !value.is_empty()
        && value.len() <= 4096
        && !value.chars().any(char::is_control)
        && (value.starts_with("file:") || value.starts_with("s3://"))
    {
        Ok(())
    } else {
        Err(QueueHibernationOperationError::InvalidArchiveUri)
    }
}

fn validate_object_key(value: &str) -> Result<(), QueueHibernationOperationError> {
    if value.is_empty()
        || value.len() > 2048
        || value.starts_with('/')
        || value.split('/').any(|part| part.is_empty() || part == "..")
        || value.chars().any(char::is_control)
    {
        return Err(QueueHibernationOperationError::InvalidArchiveObject);
    }
    Ok(())
}

fn validate_reason(value: &str) -> Result<(), QueueHibernationOperationError> {
    if !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        Ok(())
    } else {
        Err(QueueHibernationOperationError::InvalidRepairEvidence)
    }
}

fn validate_digest(value: &str) -> Result<(), QueueHibernationOperationError> {
    if value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        Ok(())
    } else {
        Err(QueueHibernationOperationError::InvalidDigest)
    }
}

pub fn digest_bytes(bytes: &[u8]) -> String {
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

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueueHibernationOperationError {
    #[error("unsupported queue hibernation-operation schema")]
    UnknownSchema,
    #[error("queue hibernation operation contains an invalid name")]
    InvalidName,
    #[error("queue hibernation operation contains an invalid digest")]
    InvalidDigest,
    #[error("queue hibernation operation contains an invalid archive URI")]
    InvalidArchiveUri,
    #[error("queue hibernation operation contains an invalid archive object")]
    InvalidArchiveObject,
    #[error("queue hibernation operation shape is invalid")]
    InvalidShape,
    #[error("queue hibernation operation lifecycle guard is invalid")]
    InvalidLifecycleGuard,
    #[error("queue hibernation operation lease is invalid")]
    InvalidLease,
    #[error("queue hibernation operation phase evidence is incomplete or contradictory")]
    InvalidPhaseEvidence,
    #[error("queue hibernation operation postcondition is invalid")]
    InvalidPostcondition,
    #[error("queue hibernation operation repair evidence is invalid")]
    InvalidRepairEvidence,
    #[error("queue hibernation operation payload digest does not match")]
    DigestMismatch,
    #[error("queue hibernation operation serialization failed")]
    Serialization,
    #[error("queue hibernation operation lease is still owned")]
    OperationStillOwned,
    #[error("queue hibernation operation is terminal")]
    OperationTerminal,
    #[error("queue hibernation operation lease generation overflowed")]
    GenerationOverflow,
    #[error("invalid queue hibernation phase transition from {from:?} to {to:?}")]
    InvalidTransition {
        from: QueueHibernationPhase,
        to: QueueHibernationPhase,
    },
}

impl QueueHibernationOperationError {
    pub fn reason_label(&self) -> &'static str {
        match self {
            Self::UnknownSchema => "unknown_schema",
            Self::InvalidName => "invalid_name",
            Self::InvalidDigest => "invalid_digest",
            Self::InvalidArchiveUri => "invalid_archive_uri",
            Self::InvalidArchiveObject => "invalid_archive_object",
            Self::InvalidShape => "invalid_shape",
            Self::InvalidLifecycleGuard => "invalid_lifecycle_guard",
            Self::InvalidLease => "invalid_lease",
            Self::InvalidPhaseEvidence => "invalid_phase_evidence",
            Self::InvalidPostcondition => "invalid_postcondition",
            Self::InvalidRepairEvidence => "invalid_repair_evidence",
            Self::DigestMismatch => "digest_mismatch",
            Self::Serialization => "serialization_failed",
            Self::OperationStillOwned => "operation_still_owned",
            Self::OperationTerminal => "operation_terminal",
            Self::GenerationOverflow => "generation_overflow",
            Self::InvalidTransition { .. } => "invalid_transition",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(byte: char) -> String {
        std::iter::repeat_n(byte, 64).collect()
    }

    fn operation_request(
        kind: QueueHibernationOperationKind,
    ) -> QueueHibernationOperationRequest<'static> {
        QueueHibernationOperationRequest {
            operation_id: "archive-jobs-1",
            kind,
            namespace_digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            logical_queue: "jobs",
            physical_queue: "CELLD_Q_JOBS",
            plan_generation: "deploy-1",
            config_digest: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            archive_uri: "file:/tmp/jobs-archive/manifest.json",
            base_lifecycle_revision: 7,
            base_lifecycle_generation: 4,
            owner: "controller-a",
            now_ms: 1_000,
            expires_at_ms: 10_000,
            manifest_sha256: None,
            dlq_disposition: None,
            data_loss_override: None,
            confirmation_digest: None,
            dlq_backup_uri: None,
        }
    }

    fn pointer(key: &str) -> QueueArchiveObjectPointer {
        QueueArchiveObjectPointer {
            key: key.to_string(),
            bytes: 12,
            sha256: digest('c'),
        }
    }

    #[test]
    fn archive_phases_are_sealed_and_monotonic() {
        let operation = QueueHibernationOperation::new(operation_request(
            QueueHibernationOperationKind::Archive,
        ))
        .unwrap();
        operation.validate().unwrap();
        let operation = operation.claim_lifecycle(8, 5, 1_100).unwrap();
        let operation = operation
            .record_primary_archive(pointer("objects/primary.json"), 1_200)
            .unwrap();
        let operation = operation
            .record_dlq_archive(pointer("objects/dlq.json"), 1_300)
            .unwrap();
        let operation = operation.record_manifest(digest('d'), 1_400).unwrap();
        let operation = operation
            .advance(QueueHibernationPhase::ArchiveVerified, 1_500)
            .unwrap()
            .advance(QueueHibernationPhase::LifecycleCommitted, 1_600)
            .unwrap()
            .advance(QueueHibernationPhase::Complete, 1_700)
            .unwrap();
        operation.validate().unwrap();
        assert!(operation.lease.is_none());
        assert_eq!(operation.phase, QueueHibernationPhase::Complete);

        let mut corrupt = operation.clone();
        corrupt.archive_uri.push('x');
        assert_eq!(
            corrupt.validate(),
            Err(QueueHibernationOperationError::DigestMismatch)
        );
    }

    #[test]
    fn operation_decode_projects_corruption_without_trusting_it() {
        let operation = QueueHibernationOperation::new(operation_request(
            QueueHibernationOperationKind::Archive,
        ))
        .unwrap();
        let bytes = serde_json::to_vec(&operation).unwrap();
        assert!(matches!(
            decode_operation(
                &bytes,
                &operation.namespace_digest,
                &operation.logical_queue,
                &operation.physical_queue,
            ),
            QueueHibernationRead::Valid(_)
        ));

        let mut corrupt = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap();
        corrupt["config_digest"] = serde_json::Value::String(digest('f'));
        let corrupt = serde_json::to_vec(&corrupt).unwrap();
        let QueueHibernationRead::RepairRequired(repair) = decode_operation(
            &corrupt,
            &operation.namespace_digest,
            &operation.logical_queue,
            &operation.physical_queue,
        ) else {
            panic!("corrupt operation was treated as valid");
        };
        assert_eq!(repair.reason, "digest_mismatch");
        assert_eq!(
            repair.observed_operation_id.as_deref(),
            Some(operation.operation_id.as_str())
        );
        assert_eq!(repair.observed_phase.as_deref(), Some("planned"));
        assert_eq!(repair.invalid_record_sha256.len(), 64);

        let QueueHibernationRead::RepairRequired(repair) = decode_operation(
            &bytes,
            &operation.namespace_digest,
            "another-queue",
            &operation.physical_queue,
        ) else {
            panic!("operation for another queue was treated as valid");
        };
        assert_eq!(repair.reason, "wrong_queue");
    }

    #[test]
    fn delete_requires_exact_destructive_postcondition() {
        let mut request = operation_request(QueueHibernationOperationKind::Delete);
        request.manifest_sha256 =
            Some("dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd");
        request.dlq_disposition = Some(QueueDlqDisposition::Delete);
        request.data_loss_override = Some(false);
        request.confirmation_digest =
            Some("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee");
        let operation = QueueHibernationOperation::new(request)
            .unwrap()
            .claim_lifecycle(8, 5, 1_100)
            .unwrap()
            .advance(QueueHibernationPhase::ConsumerDeleted, 1_200)
            .unwrap()
            .advance(QueueHibernationPhase::PrimaryDeleted, 1_300)
            .unwrap()
            .advance(QueueHibernationPhase::DlqDisposed, 1_400)
            .unwrap();
        assert!(operation
            .record_delete_postcondition(
                QueueDeletePostcondition {
                    consumer_absent: true,
                    primary_absent: true,
                    dlq_absent: false,
                    remaining_resources: vec![],
                    observed_at_ms: 1_500,
                },
                1_500,
            )
            .is_err());
        let operation = operation
            .record_delete_postcondition(
                QueueDeletePostcondition {
                    consumer_absent: true,
                    primary_absent: true,
                    dlq_absent: true,
                    remaining_resources: vec![],
                    observed_at_ms: 1_500,
                },
                1_500,
            )
            .unwrap();
        operation.validate().unwrap();
    }

    #[test]
    fn restore_never_completes_without_materialization_proof() {
        let mut request = operation_request(QueueHibernationOperationKind::Restore);
        request.manifest_sha256 =
            Some("dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd");
        let operation = QueueHibernationOperation::new(request)
            .unwrap()
            .advance(QueueHibernationPhase::ArchiveVerified, 1_100)
            .unwrap()
            .claim_lifecycle(8, 5, 1_200)
            .unwrap()
            .advance(QueueHibernationPhase::PrimaryRestored, 1_300)
            .unwrap()
            .advance(QueueHibernationPhase::DlqRestored, 1_400)
            .unwrap();
        assert!(operation
            .advance(QueueHibernationPhase::LifecycleCommitted, 1_500)
            .is_err());
        let operation = operation
            .record_restore_postcondition(
                QueueRestorePostcondition {
                    config_digest: operation_request(QueueHibernationOperationKind::Restore)
                        .config_digest
                        .to_string(),
                    primary_present: true,
                    dlq_present: true,
                    consumer_present: true,
                    observed_at_ms: 1_500,
                },
                1_500,
            )
            .unwrap();
        operation.validate().unwrap();
    }

    #[test]
    fn expired_lease_takeover_preserves_operation_and_advances_generation() {
        let operation = QueueHibernationOperation::new(operation_request(
            QueueHibernationOperationKind::Archive,
        ))
        .unwrap();
        assert_eq!(
            operation.take_over("controller-b", 9_999, 20_000),
            Err(QueueHibernationOperationError::OperationStillOwned)
        );
        let successor = operation.take_over("controller-b", 10_000, 20_000).unwrap();
        let lease = successor.lease.unwrap();
        assert_eq!(lease.owner, "controller-b");
        assert_eq!(lease.generation, 2);
        assert_eq!(successor.operation_id, operation.operation_id);
    }

    #[test]
    fn repair_state_is_terminal_and_digest_sealed() {
        let operation = QueueHibernationOperation::new(operation_request(
            QueueHibernationOperationKind::Archive,
        ))
        .unwrap()
        .mark_repair_required("archive_checksum_mismatch", 2_000)
        .unwrap();
        operation.validate().unwrap();
        assert_eq!(operation.phase, QueueHibernationPhase::RepairRequired);
        assert!(operation.lease.is_none());
    }
}
