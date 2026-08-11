// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Authenticated wire records and deterministic state used by distributed
//! queue control.
//!
//! This module intentionally contains no NATS or S3 I/O.  The runtime and
//! administrator adapters persist these values, but canonicalization,
//! signature binding, transition validation, participant freezing, and local
//! publisher barriers remain executable without a broker.

use super::ports::auth::{QueueRecordDomain, QueueRecordSigner, QueueRecordVerifier};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const QUEUE_CONTROL_SCHEMA_VERSION: u16 = 1;
pub const QUEUE_CONTROL_CAPABILITY: &str = "celld-queue-control-v1";
pub const QUEUE_CONTROL_AUTHORITY_CAPABILITY: &str = "celld-queue-control-v1-authority-ready";

/// How much of the distributed protocol a deployment plan enables.
///
/// `Armed` is intentionally distinct from `Authoritative`: it lets every
/// runtime publish signed capability/membership and prove it can observe the
/// inert control record before an administrator activates KV authority.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueControlMode {
    #[default]
    Legacy,
    Armed,
    Authoritative,
}

impl QueueControlMode {
    pub fn protocol_enabled(self) -> bool {
        !matches!(self, Self::Legacy)
    }

    pub fn authority_ready(self) -> bool {
        matches!(self, Self::Authoritative)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueDesiredState {
    pub ingress_paused: bool,
    pub delivery_paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_consumer_revision: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct QueueParticipantIdentity {
    pub node_id: String,
    pub process_generation: String,
    pub lease_etag: String,
    pub session_id: String,
    pub probe_public_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueLeaseIdentity {
    pub node_id: String,
    pub process_generation: String,
    pub lease_etag: String,
    pub probe_public_key: String,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueControlRecord {
    pub schema_version: u16,
    pub namespace_digest: String,
    pub logical_queue: String,
    pub physical_queue: String,
    pub control_epoch: u64,
    pub operation_id: String,
    pub authority_enabled: bool,
    pub compatibility_projection: bool,
    pub desired: QueueDesiredState,
    pub participants: Vec<QueueParticipantIdentity>,
    pub created_at_ms: u64,
    pub payload_digest: String,
}

#[derive(Serialize)]
struct QueueControlPayload<'a> {
    schema_version: u16,
    namespace_digest: &'a str,
    logical_queue: &'a str,
    physical_queue: &'a str,
    control_epoch: u64,
    operation_id: &'a str,
    authority_enabled: bool,
    compatibility_projection: bool,
    desired: &'a QueueDesiredState,
    participants: &'a [QueueParticipantIdentity],
    created_at_ms: u64,
}

impl QueueControlRecord {
    pub fn bootstrap(
        namespace_digest: impl Into<String>,
        logical_queue: impl Into<String>,
        physical_queue: impl Into<String>,
        desired: QueueDesiredState,
        compatibility_projection: bool,
        now_ms: u64,
    ) -> Result<Self, QueueControlValidationError> {
        let physical_queue = physical_queue.into();
        let mut record = Self {
            schema_version: QUEUE_CONTROL_SCHEMA_VERSION,
            namespace_digest: namespace_digest.into(),
            logical_queue: logical_queue.into(),
            operation_id: format!("bootstrap-{}", short_digest(physical_queue.as_bytes())),
            physical_queue,
            control_epoch: 1,
            authority_enabled: false,
            compatibility_projection,
            desired,
            participants: Vec::new(),
            created_at_ms: now_ms,
            payload_digest: String::new(),
        };
        record.seal()?;
        Ok(record)
    }

    pub fn seal(&mut self) -> Result<(), QueueControlValidationError> {
        self.participants.sort();
        if self
            .participants
            .windows(2)
            .any(|window| window[0] == window[1])
        {
            return Err(QueueControlValidationError::DuplicateParticipant);
        }
        self.validate_shape()?;
        self.payload_digest = digest_bytes(&self.canonical_payload()?);
        Ok(())
    }

    pub fn canonical_payload(&self) -> Result<Vec<u8>, QueueControlValidationError> {
        serde_json::to_vec(&QueueControlPayload {
            schema_version: self.schema_version,
            namespace_digest: &self.namespace_digest,
            logical_queue: &self.logical_queue,
            physical_queue: &self.physical_queue,
            control_epoch: self.control_epoch,
            operation_id: &self.operation_id,
            authority_enabled: self.authority_enabled,
            compatibility_projection: self.compatibility_projection,
            desired: &self.desired,
            participants: &self.participants,
            created_at_ms: self.created_at_ms,
        })
        .map_err(|_| QueueControlValidationError::CanonicalSerialization)
    }

    pub fn validate(
        &self,
        context: &QueueControlValidationContext<'_>,
    ) -> Result<(), QueueControlValidationError> {
        self.validate_shape()?;
        if self.namespace_digest != context.namespace_digest {
            return Err(QueueControlValidationError::WrongNamespace);
        }
        if self.logical_queue != context.logical_queue
            || self.physical_queue != context.physical_queue
        {
            return Err(QueueControlValidationError::WrongQueue);
        }
        if context.committed_revision == 0 {
            return Err(QueueControlValidationError::WrongKvRevision);
        }
        if let Some(previous) = context.previous {
            if context.committed_revision < previous.committed_revision {
                return Err(QueueControlValidationError::WrongKvRevision);
            }
            if context.committed_revision == previous.committed_revision {
                if self.control_epoch != previous.control_epoch
                    || self.payload_digest != previous.payload_digest
                {
                    return Err(QueueControlValidationError::RevisionReplay);
                }
            } else if self.control_epoch <= previous.control_epoch {
                return Err(QueueControlValidationError::NonMonotonicEpoch);
            }
        }
        let digest = digest_bytes(&self.canonical_payload()?);
        if !constant_time_eq(digest.as_bytes(), self.payload_digest.as_bytes()) {
            return Err(QueueControlValidationError::DigestMismatch);
        }
        Ok(())
    }

    pub fn validate_successor(&self, successor: &Self) -> Result<(), QueueControlValidationError> {
        if successor.namespace_digest != self.namespace_digest
            || successor.logical_queue != self.logical_queue
            || successor.physical_queue != self.physical_queue
        {
            return Err(QueueControlValidationError::WrongQueue);
        }
        if successor.control_epoch != self.control_epoch.saturating_add(1) {
            return Err(QueueControlValidationError::NonMonotonicEpoch);
        }
        successor.validate_shape()?;
        if digest_bytes(&successor.canonical_payload()?) != successor.payload_digest {
            return Err(QueueControlValidationError::DigestMismatch);
        }
        Ok(())
    }

    fn validate_shape(&self) -> Result<(), QueueControlValidationError> {
        validate_version(self.schema_version)?;
        validate_namespace_digest(&self.namespace_digest)?;
        validate_name(&self.logical_queue)?;
        validate_name(&self.physical_queue)?;
        validate_name(&self.operation_id)?;
        if self.control_epoch == 0 {
            return Err(QueueControlValidationError::NonMonotonicEpoch);
        }
        if let Some(revision) = &self.desired.active_consumer_revision {
            validate_name(revision)?;
        }
        let mut prior = None;
        for participant in &self.participants {
            validate_identity(participant)?;
            if prior.is_some_and(|value| value >= participant) {
                return Err(if prior == Some(participant) {
                    QueueControlValidationError::DuplicateParticipant
                } else {
                    QueueControlValidationError::NonCanonicalParticipants
                });
            }
            prior = Some(participant);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PriorQueueControl<'a> {
    pub control_epoch: u64,
    pub committed_revision: u64,
    pub payload_digest: &'a str,
}

#[derive(Debug, Clone, Copy)]
pub struct QueueControlValidationContext<'a> {
    pub namespace_digest: &'a str,
    pub logical_queue: &'a str,
    pub physical_queue: &'a str,
    pub committed_revision: u64,
    pub previous: Option<PriorQueueControl<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueParticipantRecord {
    pub schema_version: u16,
    pub namespace_digest: String,
    pub logical_queue: String,
    pub physical_queue: String,
    pub identity: QueueParticipantIdentity,
    pub capabilities: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumer_revision: Option<String>,
    pub registered_at_ms: u64,
    pub expires_at_ms: u64,
    pub payload_digest: String,
    pub signature: String,
}

#[derive(Serialize)]
struct QueueParticipantPayload<'a> {
    schema_version: u16,
    namespace_digest: &'a str,
    logical_queue: &'a str,
    physical_queue: &'a str,
    identity: &'a QueueParticipantIdentity,
    capabilities: &'a BTreeSet<String>,
    consumer_revision: &'a Option<String>,
    registered_at_ms: u64,
    expires_at_ms: u64,
}

impl QueueParticipantRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        namespace_digest: impl Into<String>,
        logical_queue: impl Into<String>,
        physical_queue: impl Into<String>,
        identity: QueueParticipantIdentity,
        capabilities: BTreeSet<String>,
        consumer_revision: Option<String>,
        registered_at_ms: u64,
        expires_at_ms: u64,
    ) -> Self {
        Self {
            schema_version: QUEUE_CONTROL_SCHEMA_VERSION,
            namespace_digest: namespace_digest.into(),
            logical_queue: logical_queue.into(),
            physical_queue: physical_queue.into(),
            identity,
            capabilities,
            consumer_revision,
            registered_at_ms,
            expires_at_ms,
            payload_digest: String::new(),
            signature: String::new(),
        }
    }

    pub fn sign_with(
        &mut self,
        signer: &impl QueueRecordSigner,
    ) -> Result<(), QueueControlValidationError> {
        let payload = self.prepare_signing()?;
        self.signature = signer
            .sign_queue_record(QueueRecordDomain::Participant, &payload)
            .map_err(|_| QueueControlValidationError::SignerUnavailable)?;
        Ok(())
    }

    fn prepare_signing(&mut self) -> Result<Vec<u8>, QueueControlValidationError> {
        self.validate_shape()?;
        let payload = self.canonical_payload()?;
        self.payload_digest = digest_bytes(&payload);
        Ok(payload)
    }

    pub fn canonical_payload(&self) -> Result<Vec<u8>, QueueControlValidationError> {
        serde_json::to_vec(&QueueParticipantPayload {
            schema_version: self.schema_version,
            namespace_digest: &self.namespace_digest,
            logical_queue: &self.logical_queue,
            physical_queue: &self.physical_queue,
            identity: &self.identity,
            capabilities: &self.capabilities,
            consumer_revision: &self.consumer_revision,
            registered_at_ms: self.registered_at_ms,
            expires_at_ms: self.expires_at_ms,
        })
        .map_err(|_| QueueControlValidationError::CanonicalSerialization)
    }

    pub fn validate_with(
        &self,
        namespace_digest: &str,
        logical_queue: &str,
        physical_queue: &str,
        lease: &QueueLeaseIdentity,
        now_ms: u64,
        verifier: &impl QueueRecordVerifier,
    ) -> Result<(), QueueControlValidationError> {
        self.validate_shape()?;
        if self.namespace_digest != namespace_digest {
            return Err(QueueControlValidationError::WrongNamespace);
        }
        if self.logical_queue != logical_queue || self.physical_queue != physical_queue {
            return Err(QueueControlValidationError::WrongQueue);
        }
        validate_lease_binding(&self.identity, lease, now_ms)?;
        if self.registered_at_ms > now_ms.saturating_add(30_000)
            || self.expires_at_ms <= now_ms
            || self.expires_at_ms > lease.expires_at_ms
        {
            return Err(QueueControlValidationError::ExpiredRecord);
        }
        if !self.capabilities.contains(QUEUE_CONTROL_CAPABILITY) {
            return Err(QueueControlValidationError::MissingCapability);
        }
        let payload = self.canonical_payload()?;
        if digest_bytes(&payload) != self.payload_digest {
            return Err(QueueControlValidationError::DigestMismatch);
        }
        verifier
            .verify_queue_record(
                &lease.probe_public_key,
                QueueRecordDomain::Participant,
                &payload,
                &self.signature,
            )
            .map_err(|_| QueueControlValidationError::InvalidSignature)
    }

    fn validate_shape(&self) -> Result<(), QueueControlValidationError> {
        validate_version(self.schema_version)?;
        validate_namespace_digest(&self.namespace_digest)?;
        validate_name(&self.logical_queue)?;
        validate_name(&self.physical_queue)?;
        validate_identity(&self.identity)?;
        if self.expires_at_ms <= self.registered_at_ms {
            return Err(QueueControlValidationError::ExpiredRecord);
        }
        if let Some(revision) = &self.consumer_revision {
            validate_name(revision)?;
        }
        for capability in &self.capabilities {
            validate_name(capability)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueControlAck {
    pub schema_version: u16,
    pub namespace_digest: String,
    pub logical_queue: String,
    pub physical_queue: String,
    pub identity: QueueParticipantIdentity,
    pub operation_id: String,
    pub control_epoch: u64,
    pub committed_revision: u64,
    pub control_digest: String,
    pub observed: QueueDesiredState,
    pub delivery_fenced: bool,
    pub handler_in_flight: u64,
    pub publisher_accepted: u64,
    pub publisher_settled: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_barrier: Option<u64>,
    pub consumer_revision_capable: bool,
    pub acknowledged_at_ms: u64,
    pub expires_at_ms: u64,
    pub payload_digest: String,
    pub signature: String,
}

#[derive(Serialize)]
struct QueueControlAckPayload<'a> {
    schema_version: u16,
    namespace_digest: &'a str,
    logical_queue: &'a str,
    physical_queue: &'a str,
    identity: &'a QueueParticipantIdentity,
    operation_id: &'a str,
    control_epoch: u64,
    committed_revision: u64,
    control_digest: &'a str,
    observed: &'a QueueDesiredState,
    delivery_fenced: bool,
    handler_in_flight: u64,
    publisher_accepted: u64,
    publisher_settled: u64,
    publisher_barrier: Option<u64>,
    consumer_revision_capable: bool,
    acknowledged_at_ms: u64,
    expires_at_ms: u64,
}

impl QueueControlAck {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        control: &QueueControlRecord,
        committed_revision: u64,
        identity: QueueParticipantIdentity,
        delivery_fenced: bool,
        handler_in_flight: u64,
        publisher_accepted: u64,
        publisher_settled: u64,
        publisher_barrier: Option<u64>,
        consumer_revision_capable: bool,
        acknowledged_at_ms: u64,
        expires_at_ms: u64,
    ) -> Self {
        Self {
            schema_version: QUEUE_CONTROL_SCHEMA_VERSION,
            namespace_digest: control.namespace_digest.clone(),
            logical_queue: control.logical_queue.clone(),
            physical_queue: control.physical_queue.clone(),
            identity,
            operation_id: control.operation_id.clone(),
            control_epoch: control.control_epoch,
            committed_revision,
            control_digest: control.payload_digest.clone(),
            observed: control.desired.clone(),
            delivery_fenced,
            handler_in_flight,
            publisher_accepted,
            publisher_settled,
            publisher_barrier,
            consumer_revision_capable,
            acknowledged_at_ms,
            expires_at_ms,
            payload_digest: String::new(),
            signature: String::new(),
        }
    }

    pub fn sign_with(
        &mut self,
        signer: &impl QueueRecordSigner,
    ) -> Result<(), QueueControlValidationError> {
        let payload = self.prepare_signing()?;
        self.signature = signer
            .sign_queue_record(QueueRecordDomain::Acknowledgement, &payload)
            .map_err(|_| QueueControlValidationError::SignerUnavailable)?;
        Ok(())
    }

    fn prepare_signing(&mut self) -> Result<Vec<u8>, QueueControlValidationError> {
        self.validate_shape()?;
        let payload = self.canonical_payload()?;
        self.payload_digest = digest_bytes(&payload);
        Ok(payload)
    }

    pub fn canonical_payload(&self) -> Result<Vec<u8>, QueueControlValidationError> {
        serde_json::to_vec(&QueueControlAckPayload {
            schema_version: self.schema_version,
            namespace_digest: &self.namespace_digest,
            logical_queue: &self.logical_queue,
            physical_queue: &self.physical_queue,
            identity: &self.identity,
            operation_id: &self.operation_id,
            control_epoch: self.control_epoch,
            committed_revision: self.committed_revision,
            control_digest: &self.control_digest,
            observed: &self.observed,
            delivery_fenced: self.delivery_fenced,
            handler_in_flight: self.handler_in_flight,
            publisher_accepted: self.publisher_accepted,
            publisher_settled: self.publisher_settled,
            publisher_barrier: self.publisher_barrier,
            consumer_revision_capable: self.consumer_revision_capable,
            acknowledged_at_ms: self.acknowledged_at_ms,
            expires_at_ms: self.expires_at_ms,
        })
        .map_err(|_| QueueControlValidationError::CanonicalSerialization)
    }

    pub fn validate_with(
        &self,
        participant: &QueueParticipantIdentity,
        control: &QueueControlRecord,
        committed_revision: u64,
        now_ms: u64,
        require_consumer_capability: bool,
        verifier: &impl QueueRecordVerifier,
    ) -> Result<(), QueueControlValidationError> {
        self.validate_shape()?;
        if &self.identity != participant {
            return Err(QueueControlValidationError::WrongProcessSession);
        }
        if self.namespace_digest != control.namespace_digest {
            return Err(QueueControlValidationError::WrongNamespace);
        }
        if self.logical_queue != control.logical_queue
            || self.physical_queue != control.physical_queue
        {
            return Err(QueueControlValidationError::WrongQueue);
        }
        if self.operation_id != control.operation_id
            || self.control_epoch != control.control_epoch
            || self.committed_revision != committed_revision
            || self.control_digest != control.payload_digest
        {
            return Err(QueueControlValidationError::ControlReplay);
        }
        if self.observed != control.desired {
            return Err(QueueControlValidationError::ControlDisagreement);
        }
        if self.acknowledged_at_ms > now_ms.saturating_add(30_000) || self.expires_at_ms <= now_ms {
            return Err(QueueControlValidationError::ExpiredRecord);
        }
        if control.desired.ingress_paused {
            let barrier = self
                .publisher_barrier
                .ok_or(QueueControlValidationError::PublisherBarrierMissing)?;
            if self.publisher_accepted != barrier || self.publisher_settled < barrier {
                return Err(QueueControlValidationError::PublisherBarrierUnsettled);
            }
        }
        if control.desired.delivery_paused && (!self.delivery_fenced || self.handler_in_flight != 0)
        {
            return Err(QueueControlValidationError::DeliveryFenceUnsettled);
        }
        if require_consumer_capability && !self.consumer_revision_capable {
            return Err(QueueControlValidationError::ConsumerRevisionUnavailable);
        }
        let payload = self.canonical_payload()?;
        if digest_bytes(&payload) != self.payload_digest {
            return Err(QueueControlValidationError::DigestMismatch);
        }
        verifier
            .verify_queue_record(
                &participant.probe_public_key,
                QueueRecordDomain::Acknowledgement,
                &payload,
                &self.signature,
            )
            .map_err(|_| QueueControlValidationError::InvalidSignature)
    }

    fn validate_shape(&self) -> Result<(), QueueControlValidationError> {
        validate_version(self.schema_version)?;
        validate_namespace_digest(&self.namespace_digest)?;
        validate_name(&self.logical_queue)?;
        validate_name(&self.physical_queue)?;
        validate_identity(&self.identity)?;
        validate_name(&self.operation_id)?;
        if self.control_epoch == 0 || self.committed_revision == 0 {
            return Err(QueueControlValidationError::WrongKvRevision);
        }
        validate_digest(&self.control_digest)?;
        if self.expires_at_ms <= self.acknowledged_at_ms {
            return Err(QueueControlValidationError::ExpiredRecord);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueControlOperationKind {
    Activate,
    Deactivate,
    Pause,
    Resume,
    DormancyPause,
    DormancyResume,
    Drain,
    HandoffPauseOld,
    HandoffInstallNew,
    HandoffResumeNew,
    Repair,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueControlOperationState {
    Requested,
    Committed,
    Complete,
    TimedOut,
    RepairRequired,
}

impl QueueControlOperationState {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Complete | Self::TimedOut | Self::RepairRequired)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueParticipantExclusion {
    pub identity: QueueParticipantIdentity,
    pub registration_expired_at_ms: u64,
    pub node_lease_expired_at_ms: u64,
    pub self_fence_observed_at_ms: u64,
    pub evidence: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueParticipantDeadline {
    pub registration_expires_at_ms: u64,
    pub node_lease_expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueControlOperation {
    pub schema_version: u16,
    pub operation_id: String,
    pub kind: QueueControlOperationKind,
    pub state: QueueControlOperationState,
    pub namespace_digest: String,
    pub logical_queue: String,
    pub physical_queue: String,
    pub base_epoch: u64,
    pub base_revision: u64,
    pub desired: QueueDesiredState,
    pub authority_enabled: bool,
    pub compatibility_projection: bool,
    pub participants: Vec<QueueParticipantIdentity>,
    #[serde(default)]
    pub participant_deadlines: BTreeMap<String, QueueParticipantDeadline>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_digest: Option<String>,
    #[serde(default)]
    pub valid_acks: BTreeSet<String>,
    #[serde(default)]
    pub missing_acks: BTreeSet<String>,
    #[serde(default)]
    pub invalid_acks: BTreeMap<String, String>,
    #[serde(default)]
    pub publisher_lag: BTreeMap<String, u64>,
    #[serde(default)]
    pub exclusions: Vec<QueueParticipantExclusion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub postcondition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_of: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub deadline_at_ms: u64,
}

impl QueueControlOperation {
    #[allow(clippy::too_many_arguments)]
    pub fn requested(
        operation_id: impl Into<String>,
        kind: QueueControlOperationKind,
        current: &QueueControlRecord,
        base_revision: u64,
        desired: QueueDesiredState,
        participants: Vec<QueueParticipantIdentity>,
        now_ms: u64,
        deadline_at_ms: u64,
        repair_of: Option<String>,
    ) -> Result<Self, QueueControlValidationError> {
        let mut participants = participants;
        participants.sort();
        if participants.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(QueueControlValidationError::DuplicateParticipant);
        }
        let operation = Self {
            schema_version: QUEUE_CONTROL_SCHEMA_VERSION,
            operation_id: operation_id.into(),
            kind,
            state: QueueControlOperationState::Requested,
            namespace_digest: current.namespace_digest.clone(),
            logical_queue: current.logical_queue.clone(),
            physical_queue: current.physical_queue.clone(),
            base_epoch: current.control_epoch,
            base_revision,
            desired,
            authority_enabled: current.authority_enabled,
            compatibility_projection: current.compatibility_projection,
            participants,
            participant_deadlines: BTreeMap::new(),
            committed_epoch: None,
            committed_revision: None,
            committed_digest: None,
            valid_acks: BTreeSet::new(),
            missing_acks: BTreeSet::new(),
            invalid_acks: BTreeMap::new(),
            publisher_lag: BTreeMap::new(),
            exclusions: Vec::new(),
            postcondition: None,
            repair_of,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
            deadline_at_ms,
        };
        operation.validate()?;
        Ok(operation)
    }

    pub fn mark_committed(
        &mut self,
        control: &QueueControlRecord,
        committed_revision: u64,
        now_ms: u64,
    ) -> Result<(), QueueControlValidationError> {
        if self.state != QueueControlOperationState::Requested
            || control.operation_id != self.operation_id
            || control.control_epoch != self.base_epoch.saturating_add(1)
            || control.desired != self.desired
            || control.authority_enabled != self.authority_enabled
            || control.compatibility_projection != self.compatibility_projection
            || control.participants != self.participants
            || committed_revision <= self.base_revision
        {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        self.state = QueueControlOperationState::Committed;
        self.committed_epoch = Some(control.control_epoch);
        self.committed_revision = Some(committed_revision);
        self.committed_digest = Some(control.payload_digest.clone());
        self.missing_acks = self
            .participants
            .iter()
            .map(|participant| participant.session_id.clone())
            .collect();
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn set_participant_deadline(
        &mut self,
        identity: &QueueParticipantIdentity,
        registration_expires_at_ms: u64,
        node_lease_expires_at_ms: u64,
    ) -> Result<(), QueueControlValidationError> {
        if self.state != QueueControlOperationState::Requested
            || !self.participants.contains(identity)
            || registration_expires_at_ms <= self.created_at_ms
            || node_lease_expires_at_ms <= self.created_at_ms
        {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        self.participant_deadlines.insert(
            identity.session_id.clone(),
            QueueParticipantDeadline {
                registration_expires_at_ms,
                node_lease_expires_at_ms,
            },
        );
        Ok(())
    }

    pub fn set_target_authority(
        &mut self,
        authority_enabled: bool,
        compatibility_projection: bool,
    ) -> Result<(), QueueControlValidationError> {
        if self.state != QueueControlOperationState::Requested {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        self.authority_enabled = authority_enabled;
        self.compatibility_projection = compatibility_projection;
        Ok(())
    }

    pub fn record_ack(
        &mut self,
        participant: &QueueParticipantIdentity,
        ack: Result<&QueueControlAck, QueueControlValidationError>,
        now_ms: u64,
    ) -> Result<(), QueueControlValidationError> {
        if self.state != QueueControlOperationState::Committed
            || !self.participants.contains(participant)
        {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        let session = participant.session_id.clone();
        match ack {
            Ok(ack) => {
                self.valid_acks.insert(session.clone());
                self.missing_acks.remove(&session);
                self.invalid_acks.remove(&session);
                self.publisher_lag.insert(
                    session,
                    ack.publisher_accepted.saturating_sub(ack.publisher_settled),
                );
            }
            Err(error) => {
                self.valid_acks.remove(&session);
                self.missing_acks.remove(&session);
                self.invalid_acks.insert(session, error.to_string());
            }
        }
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn record_exclusion(
        &mut self,
        exclusion: QueueParticipantExclusion,
        now_ms: u64,
    ) -> Result<(), QueueControlValidationError> {
        if self.state != QueueControlOperationState::Committed
            || !self.participants.contains(&exclusion.identity)
            || exclusion.registration_expired_at_ms > now_ms
            || exclusion.node_lease_expired_at_ms > now_ms
            || exclusion.self_fence_observed_at_ms < exclusion.node_lease_expired_at_ms
        {
            return Err(QueueControlValidationError::InvalidExclusionEvidence);
        }
        let session = exclusion.identity.session_id.clone();
        self.missing_acks.remove(&session);
        self.invalid_acks.remove(&session);
        if !self
            .exclusions
            .iter()
            .any(|existing| existing.identity == exclusion.identity)
        {
            self.exclusions.push(exclusion);
            self.exclusions
                .sort_by(|left, right| left.identity.cmp(&right.identity));
        }
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn evidence_complete(&self) -> bool {
        if self.state != QueueControlOperationState::Committed
            || !self.missing_acks.is_empty()
            || !self.invalid_acks.is_empty()
            || (self.desired.ingress_paused && self.publisher_lag.values().any(|lag| *lag != 0))
        {
            return false;
        }
        self.participants.iter().all(|participant| {
            self.valid_acks.contains(&participant.session_id)
                || self
                    .exclusions
                    .iter()
                    .any(|exclusion| exclusion.identity == *participant)
        })
    }

    pub fn mark_complete(
        &mut self,
        postcondition: impl Into<String>,
        now_ms: u64,
    ) -> Result<(), QueueControlValidationError> {
        if !self.evidence_complete() {
            return Err(QueueControlValidationError::IncompleteEvidence);
        }
        self.state = QueueControlOperationState::Complete;
        self.postcondition = Some(postcondition.into());
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn mark_timed_out(&mut self, now_ms: u64) -> Result<(), QueueControlValidationError> {
        if self.state != QueueControlOperationState::Requested
            && self.state != QueueControlOperationState::Committed
        {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        self.state = QueueControlOperationState::TimedOut;
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn mark_repair_required(
        &mut self,
        reason: impl Into<String>,
        now_ms: u64,
    ) -> Result<(), QueueControlValidationError> {
        if self.state != QueueControlOperationState::Requested
            && self.state != QueueControlOperationState::Committed
        {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        self.state = QueueControlOperationState::RepairRequired;
        self.postcondition = Some(reason.into());
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn validate(&self) -> Result<(), QueueControlValidationError> {
        validate_version(self.schema_version)?;
        validate_name(&self.operation_id)?;
        validate_namespace_digest(&self.namespace_digest)?;
        validate_name(&self.logical_queue)?;
        validate_name(&self.physical_queue)?;
        if self.base_epoch == 0
            || self.base_revision == 0
            || self.deadline_at_ms < self.created_at_ms
        {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        if self.participants.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(QueueControlValidationError::NonCanonicalParticipants);
        }
        if self.participant_deadlines.keys().any(|session| {
            !self
                .participants
                .iter()
                .any(|participant| &participant.session_id == session)
        }) {
            return Err(QueueControlValidationError::InvalidOperationTransition);
        }
        match self.state {
            QueueControlOperationState::Requested => {
                if self.committed_epoch.is_some()
                    || self.committed_revision.is_some()
                    || self.committed_digest.is_some()
                {
                    return Err(QueueControlValidationError::InvalidOperationTransition);
                }
            }
            QueueControlOperationState::Committed | QueueControlOperationState::Complete => {
                if self.committed_epoch.is_none()
                    || self.committed_revision.is_none()
                    || self.committed_digest.is_none()
                {
                    return Err(QueueControlValidationError::InvalidOperationTransition);
                }
            }
            QueueControlOperationState::TimedOut | QueueControlOperationState::RepairRequired => {
                let committed_fields = [
                    self.committed_epoch.is_some(),
                    self.committed_revision.is_some(),
                    self.committed_digest.is_some(),
                ];
                if committed_fields.iter().any(|present| *present)
                    && !committed_fields.iter().all(|present| *present)
                {
                    return Err(QueueControlValidationError::InvalidOperationTransition);
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueueControlValidationError {
    #[error("unsupported queue-control schema version")]
    UnknownSchemaVersion,
    #[error("canonical queue-control serialization failed")]
    CanonicalSerialization,
    #[error("record namespace digest is invalid")]
    InvalidNamespaceDigest,
    #[error("record contains an invalid identity field")]
    InvalidName,
    #[error("record belongs to another namespace")]
    WrongNamespace,
    #[error("record belongs to another logical or physical queue")]
    WrongQueue,
    #[error("record is bound to another process session")]
    WrongProcessSession,
    #[error("record is bound to a stale node-lease generation or etag")]
    StaleLease,
    #[error("record has expired or exceeds its node lease")]
    ExpiredRecord,
    #[error("record payload digest does not match its canonical payload")]
    DigestMismatch,
    #[error("record signature is invalid")]
    InvalidSignature,
    #[error("the process probe signer is unavailable")]
    SignerUnavailable,
    #[error("record does not advertise the required queue-control capability")]
    MissingCapability,
    #[error("control epoch is not monotonic")]
    NonMonotonicEpoch,
    #[error("control record is bound to an invalid KV revision")]
    WrongKvRevision,
    #[error("one KV revision was replayed with a different control tuple")]
    RevisionReplay,
    #[error("control acknowledgement replays another epoch, revision, digest, or operation")]
    ControlReplay,
    #[error("control acknowledgement disagrees with desired state")]
    ControlDisagreement,
    #[error("control participant snapshot contains a duplicate session")]
    DuplicateParticipant,
    #[error("control participant snapshot is not in canonical order")]
    NonCanonicalParticipants,
    #[error("ingress pause acknowledgement omitted its publisher barrier")]
    PublisherBarrierMissing,
    #[error("publisher barrier has not settled")]
    PublisherBarrierUnsettled,
    #[error("delivery fence or in-flight handler settlement is incomplete")]
    DeliveryFenceUnsettled,
    #[error("runtime cannot execute the active consumer revision")]
    ConsumerRevisionUnavailable,
    #[error("operation state transition is invalid")]
    InvalidOperationTransition,
    #[error("participant exclusion lacks registration, lease-expiry, and self-fence evidence")]
    InvalidExclusionEvidence,
    #[error("operation does not have complete participant and publisher evidence")]
    IncompleteEvidence,
}

pub fn control_key(physical_queue: &str) -> String {
    format!("control.{physical_queue}")
}

pub fn participant_key(physical_queue: &str, identity: &QueueParticipantIdentity) -> String {
    format!(
        "member.{physical_queue}.{}.{}",
        short_digest(identity.node_id.as_bytes()),
        short_digest(identity.session_id.as_bytes())
    )
}

pub fn ack_key(physical_queue: &str, identity: &QueueParticipantIdentity) -> String {
    format!(
        "ack.{physical_queue}.{}.{}",
        short_digest(identity.node_id.as_bytes()),
        short_digest(identity.session_id.as_bytes())
    )
}

pub fn operation_key(physical_queue: &str, operation_id: &str) -> String {
    format!("operation.{physical_queue}.{operation_id}")
}

pub fn participant_session_id(node_id: &str, process_generation: &str) -> String {
    format!(
        "session-{}",
        short_digest(format!("{node_id}\0{process_generation}").as_bytes())
    )
}

pub fn record_digest(bytes: &[u8]) -> String {
    digest_bytes(bytes)
}

fn validate_version(version: u16) -> Result<(), QueueControlValidationError> {
    if version == QUEUE_CONTROL_SCHEMA_VERSION {
        Ok(())
    } else {
        Err(QueueControlValidationError::UnknownSchemaVersion)
    }
}

fn validate_namespace_digest(value: &str) -> Result<(), QueueControlValidationError> {
    if value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        Ok(())
    } else {
        Err(QueueControlValidationError::InvalidNamespaceDigest)
    }
}

fn validate_digest(value: &str) -> Result<(), QueueControlValidationError> {
    validate_namespace_digest(value)
}

fn validate_name(value: &str) -> Result<(), QueueControlValidationError> {
    if !value.is_empty()
        && value.len() <= 256
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
        })
    {
        Ok(())
    } else {
        Err(QueueControlValidationError::InvalidName)
    }
}

fn validate_identity(
    identity: &QueueParticipantIdentity,
) -> Result<(), QueueControlValidationError> {
    validate_name(&identity.node_id)?;
    validate_name(&identity.process_generation)?;
    // HTTP entity tags are opaque quoted strings. S3-compatible stores such
    // as MinIO commonly preserve the surrounding quotes, so treating an ETag
    // as a celld identifier rejects a valid lease. Keep it bounded and free
    // of controls; the signature still binds every byte exactly.
    if identity.lease_etag.is_empty()
        || identity.lease_etag.len() > 512
        || !identity
            .lease_etag
            .bytes()
            .all(|byte| byte.is_ascii_graphic())
    {
        return Err(QueueControlValidationError::InvalidName);
    }
    validate_name(&identity.session_id)?;
    if identity.probe_public_key.len() != 64
        || !identity
            .probe_public_key
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err(QueueControlValidationError::InvalidName);
    }
    Ok(())
}

fn validate_lease_binding(
    identity: &QueueParticipantIdentity,
    lease: &QueueLeaseIdentity,
    now_ms: u64,
) -> Result<(), QueueControlValidationError> {
    if identity.node_id != lease.node_id
        || identity.process_generation != lease.process_generation
        || identity.lease_etag != lease.lease_etag
        || identity.probe_public_key != lease.probe_public_key
    {
        return Err(QueueControlValidationError::StaleLease);
    }
    if lease.expires_at_ms <= now_ms {
        return Err(QueueControlValidationError::ExpiredRecord);
    }
    Ok(())
}

fn digest_bytes(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn short_digest(bytes: &[u8]) -> String {
    digest_bytes(bytes)[..24].to_string()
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
    use crate::ports::auth::{QueueRecordSignError, QueueRecordVerificationError};
    use proptest::prelude::*;

    const NOW: u64 = 1_800_000_000_000;
    const NAMESPACE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const SECRET: [u8; 32] = [7; 32];
    const TEST_PUBLIC_KEY: &str =
        "ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";

    struct TestQueueRecordAuth;

    impl QueueRecordSigner for TestQueueRecordAuth {
        fn sign_queue_record(
            &self,
            domain: QueueRecordDomain,
            payload: &[u8],
        ) -> Result<String, QueueRecordSignError> {
            let mut input =
                Vec::with_capacity(SECRET.len() + domain.as_str().len() + payload.len());
            input.extend_from_slice(&SECRET);
            input.extend_from_slice(domain.as_str().as_bytes());
            input.push(0);
            input.extend_from_slice(payload);
            Ok(digest_bytes(&input))
        }
    }

    impl QueueRecordVerifier for TestQueueRecordAuth {
        fn verify_queue_record(
            &self,
            public_key_hex: &str,
            domain: QueueRecordDomain,
            payload: &[u8],
            signature_hex: &str,
        ) -> Result<(), QueueRecordVerificationError> {
            let expected = self
                .sign_queue_record(domain, payload)
                .map_err(|_| QueueRecordVerificationError)?;
            if public_key_hex == TEST_PUBLIC_KEY
                && constant_time_eq(expected.as_bytes(), signature_hex.as_bytes())
            {
                Ok(())
            } else {
                Err(QueueRecordVerificationError)
            }
        }
    }

    struct UnavailableQueueRecordSigner;

    impl QueueRecordSigner for UnavailableQueueRecordSigner {
        fn sign_queue_record(
            &self,
            _domain: QueueRecordDomain,
            _payload: &[u8],
        ) -> Result<String, QueueRecordSignError> {
            Err(QueueRecordSignError)
        }
    }

    fn identity() -> QueueParticipantIdentity {
        QueueParticipantIdentity {
            node_id: "node-a".to_string(),
            process_generation: "generation-a".to_string(),
            lease_etag: "etag-a".to_string(),
            session_id: "session-a".to_string(),
            probe_public_key: TEST_PUBLIC_KEY.to_string(),
        }
    }

    fn lease() -> QueueLeaseIdentity {
        let identity = identity();
        QueueLeaseIdentity {
            node_id: identity.node_id,
            process_generation: identity.process_generation,
            lease_etag: identity.lease_etag,
            probe_public_key: identity.probe_public_key,
            expires_at_ms: NOW + 60_000,
        }
    }

    fn participant() -> QueueParticipantRecord {
        let mut record = QueueParticipantRecord::new(
            NAMESPACE,
            "jobs",
            "CELLD_Q_A",
            identity(),
            BTreeSet::from([
                QUEUE_CONTROL_CAPABILITY.to_string(),
                QUEUE_CONTROL_AUTHORITY_CAPABILITY.to_string(),
            ]),
            Some("revision-r1".to_string()),
            NOW,
            NOW + 30_000,
        );
        record.sign_with(&TestQueueRecordAuth).unwrap();
        record
    }

    fn control(participants: Vec<QueueParticipantIdentity>) -> QueueControlRecord {
        let mut record = QueueControlRecord {
            schema_version: QUEUE_CONTROL_SCHEMA_VERSION,
            namespace_digest: NAMESPACE.to_string(),
            logical_queue: "jobs".to_string(),
            physical_queue: "CELLD_Q_A".to_string(),
            control_epoch: 2,
            operation_id: "operation-a".to_string(),
            authority_enabled: true,
            compatibility_projection: true,
            desired: QueueDesiredState {
                ingress_paused: true,
                delivery_paused: true,
                active_consumer_revision: Some("revision-r1".to_string()),
            },
            participants,
            created_at_ms: NOW,
            payload_digest: String::new(),
        };
        record.seal().unwrap();
        record
    }

    fn ack(record: &QueueControlRecord) -> QueueControlAck {
        let mut ack = QueueControlAck::new(
            record,
            9,
            identity(),
            true,
            0,
            7,
            7,
            Some(7),
            true,
            NOW,
            NOW + 30_000,
        );
        ack.sign_with(&TestQueueRecordAuth).unwrap();
        ack
    }

    #[test]
    fn authentication_domains_and_signer_failure_are_explicit() {
        assert_eq!(
            QueueRecordDomain::Participant.as_str(),
            "celld-queue-participant-v1"
        );
        assert_eq!(
            QueueRecordDomain::Acknowledgement.as_str(),
            "celld-queue-control-ack-v1"
        );
        let mut record = QueueParticipantRecord::new(
            NAMESPACE,
            "jobs",
            "CELLD_Q_A",
            identity(),
            BTreeSet::from([QUEUE_CONTROL_CAPABILITY.to_string()]),
            None,
            NOW,
            NOW + 30_000,
        );
        assert_eq!(
            record.sign_with(&UnavailableQueueRecordSigner),
            Err(QueueControlValidationError::SignerUnavailable)
        );
    }

    #[test]
    fn participant_canonical_serialization_is_golden_and_stable() {
        let record = participant();
        let canonical = String::from_utf8(record.canonical_payload().unwrap()).unwrap();
        let expected = format!(
            "{{\"schema_version\":1,\"namespace_digest\":\"{NAMESPACE}\",\"logical_queue\":\"jobs\",\"physical_queue\":\"CELLD_Q_A\",\"identity\":{{\"node_id\":\"node-a\",\"process_generation\":\"generation-a\",\"lease_etag\":\"etag-a\",\"session_id\":\"session-a\",\"probe_public_key\":\"{}\"}},\"capabilities\":[\"celld-queue-control-v1\",\"celld-queue-control-v1-authority-ready\"],\"consumer_revision\":\"revision-r1\",\"registered_at_ms\":{NOW},\"expires_at_ms\":{}",
            identity().probe_public_key,
            NOW + 30_000,
        ) + "}";
        assert_eq!(canonical, expected);
        assert_eq!(record.payload_digest, record_digest(canonical.as_bytes()));
        assert_eq!(
            record.canonical_payload().unwrap(),
            record.canonical_payload().unwrap()
        );
    }

    #[test]
    fn participant_signature_binds_every_identity_and_queue_field() {
        let record = participant();
        record
            .validate_with(
                NAMESPACE,
                "jobs",
                "CELLD_Q_A",
                &lease(),
                NOW + 1,
                &TestQueueRecordAuth,
            )
            .unwrap();

        type ParticipantMutation = Box<dyn Fn(&mut QueueParticipantRecord)>;
        let mutations: Vec<ParticipantMutation> = vec![
            Box::new(|record| record.namespace_digest.replace_range(..1, "b")),
            Box::new(|record| record.logical_queue = "other".to_string()),
            Box::new(|record| record.physical_queue = "CELLD_Q_B".to_string()),
            Box::new(|record| record.identity.node_id = "node-b".to_string()),
            Box::new(|record| record.identity.process_generation = "generation-b".to_string()),
            Box::new(|record| record.identity.lease_etag = "etag-b".to_string()),
            Box::new(|record| record.identity.session_id = "session-b".to_string()),
            Box::new(|record| record.consumer_revision = Some("revision-r2".to_string())),
            Box::new(|record| record.expires_at_ms += 1),
        ];
        for mutate in mutations {
            let mut tampered = record.clone();
            mutate(&mut tampered);
            assert!(tampered
                .validate_with(
                    &tampered.namespace_digest,
                    &tampered.logical_queue,
                    &tampered.physical_queue,
                    &QueueLeaseIdentity {
                        node_id: tampered.identity.node_id.clone(),
                        process_generation: tampered.identity.process_generation.clone(),
                        lease_etag: tampered.identity.lease_etag.clone(),
                        probe_public_key: tampered.identity.probe_public_key.clone(),
                        expires_at_ms: NOW + 60_000,
                    },
                    NOW + 1,
                    &TestQueueRecordAuth,
                )
                .is_err());
        }
    }

    #[test]
    fn signed_records_reject_unknown_version_expiry_wrong_queue_and_stale_lease() {
        let record = participant();
        let mut unknown = record.clone();
        unknown.schema_version = 2;
        assert_eq!(
            unknown.validate_with(
                NAMESPACE,
                "jobs",
                "CELLD_Q_A",
                &lease(),
                NOW + 1,
                &TestQueueRecordAuth,
            ),
            Err(QueueControlValidationError::UnknownSchemaVersion)
        );
        assert_eq!(
            record.validate_with(
                NAMESPACE,
                "other",
                "CELLD_Q_A",
                &lease(),
                NOW + 1,
                &TestQueueRecordAuth,
            ),
            Err(QueueControlValidationError::WrongQueue)
        );
        assert_eq!(
            record.validate_with(
                NAMESPACE,
                "jobs",
                "CELLD_Q_A",
                &lease(),
                NOW + 30_000,
                &TestQueueRecordAuth,
            ),
            Err(QueueControlValidationError::ExpiredRecord)
        );
        let mut stale = lease();
        stale.lease_etag = "new-etag".to_string();
        assert_eq!(
            record.validate_with(
                NAMESPACE,
                "jobs",
                "CELLD_Q_A",
                &stale,
                NOW + 1,
                &TestQueueRecordAuth,
            ),
            Err(QueueControlValidationError::StaleLease)
        );

        let mut quoted = participant();
        quoted.identity.lease_etag = "\"minio-etag\"".to_string();
        quoted.sign_with(&TestQueueRecordAuth).unwrap();
        let mut quoted_lease = lease();
        quoted_lease.lease_etag = quoted.identity.lease_etag.clone();
        quoted
            .validate_with(
                NAMESPACE,
                "jobs",
                "CELLD_Q_A",
                &quoted_lease,
                NOW + 1,
                &TestQueueRecordAuth,
            )
            .unwrap();
    }

    #[test]
    fn ack_signature_binds_epoch_revision_digest_operation_and_watermarks() {
        let control = control(vec![identity()]);
        let ack = ack(&control);
        ack.validate_with(
            &identity(),
            &control,
            9,
            NOW + 1,
            true,
            &TestQueueRecordAuth,
        )
        .unwrap();
        for mut tampered in [
            {
                let mut value = ack.clone();
                value.control_epoch += 1;
                value
            },
            {
                let mut value = ack.clone();
                value.committed_revision += 1;
                value
            },
            {
                let mut value = ack.clone();
                value.operation_id = "operation-b".to_string();
                value
            },
            {
                let mut value = ack.clone();
                value.publisher_settled -= 1;
                value
            },
        ] {
            // Repoint the expected tuple for the identity-field mutations that
            // would otherwise fail earlier.  The unchanged signature must
            // still reject the canonical payload.
            tampered.control_digest = control.payload_digest.clone();
            assert!(tampered
                .validate_with(
                    &identity(),
                    &control,
                    9,
                    NOW + 1,
                    true,
                    &TestQueueRecordAuth,
                )
                .is_err());
        }
    }

    #[test]
    fn ack_retry_is_byte_identical_and_uses_one_idempotent_session_key() {
        let control = control(vec![identity()]);
        let first = ack(&control);
        let second = ack(&control);
        assert_eq!(
            serde_json::to_vec(&first).unwrap(),
            serde_json::to_vec(&second).unwrap()
        );
        assert_eq!(
            ack_key(&control.physical_queue, &first.identity),
            ack_key(&control.physical_queue, &second.identity),
        );
        assert_eq!(first.signature, second.signature);
    }

    #[test]
    fn joining_session_cannot_mutate_a_frozen_operation_snapshot() {
        let current = QueueControlRecord::bootstrap(
            NAMESPACE,
            "jobs",
            "CELLD_Q_A",
            QueueDesiredState {
                ingress_paused: false,
                delivery_paused: false,
                active_consumer_revision: Some("revision-r1".to_string()),
            },
            true,
            NOW,
        )
        .unwrap();
        let target = control(vec![identity()]);
        let mut operation = QueueControlOperation::requested(
            "operation-a",
            QueueControlOperationKind::Pause,
            &current,
            8,
            target.desired.clone(),
            target.participants.clone(),
            NOW,
            NOW + 10_000,
            None,
        )
        .unwrap();
        operation.set_target_authority(true, true).unwrap();
        operation.mark_committed(&target, 9, NOW + 1).unwrap();
        let mut joiner = identity();
        joiner.node_id = "node-b".to_string();
        joiner.session_id = "session-b".to_string();
        let joiner_ack = ack(&target);
        assert_eq!(
            operation.record_ack(&joiner, Ok(&joiner_ack), NOW + 2),
            Err(QueueControlValidationError::InvalidOperationTransition)
        );
        assert_eq!(operation.participants, vec![identity()]);
        assert!(!operation.evidence_complete());
    }

    #[test]
    fn one_kv_revision_cannot_carry_a_different_epoch_or_digest() {
        let first = control(vec![]);
        let mut replay = first.clone();
        replay.control_epoch += 1;
        replay.seal().unwrap();
        let context = QueueControlValidationContext {
            namespace_digest: NAMESPACE,
            logical_queue: "jobs",
            physical_queue: "CELLD_Q_A",
            committed_revision: 9,
            previous: Some(PriorQueueControl {
                control_epoch: first.control_epoch,
                committed_revision: 9,
                payload_digest: &first.payload_digest,
            }),
        };
        assert_eq!(
            replay.validate(&context),
            Err(QueueControlValidationError::RevisionReplay)
        );
    }

    #[test]
    fn operation_freezes_participants_and_never_turns_timeout_into_completion() {
        let current = QueueControlRecord::bootstrap(
            NAMESPACE,
            "jobs",
            "CELLD_Q_A",
            QueueDesiredState {
                ingress_paused: false,
                delivery_paused: false,
                active_consumer_revision: Some("revision-r1".to_string()),
            },
            true,
            NOW,
        )
        .unwrap();
        let target = control(vec![identity()]);
        let mut operation = QueueControlOperation::requested(
            "operation-a",
            QueueControlOperationKind::Pause,
            &current,
            8,
            target.desired.clone(),
            target.participants.clone(),
            NOW,
            NOW + 10_000,
            None,
        )
        .unwrap();
        operation.set_target_authority(true, true).unwrap();
        operation.mark_committed(&target, 9, NOW + 1).unwrap();
        let ack = ack(&target);
        operation
            .record_ack(&identity(), Ok(&ack), NOW + 2)
            .unwrap();
        assert!(operation.evidence_complete());
        operation
            .mark_complete("all participants fenced", NOW + 3)
            .unwrap();
        assert_eq!(operation.state, QueueControlOperationState::Complete);

        let mut timed_out = QueueControlOperation::requested(
            "operation-b",
            QueueControlOperationKind::Pause,
            &current,
            8,
            target.desired.clone(),
            target.participants.clone(),
            NOW,
            NOW + 10_000,
            None,
        )
        .unwrap();
        timed_out.set_target_authority(true, true).unwrap();
        let mut target_b = target.clone();
        target_b.operation_id = "operation-b".to_string();
        target_b.seal().unwrap();
        timed_out.mark_committed(&target_b, 9, NOW + 1).unwrap();
        timed_out.mark_timed_out(NOW + 10_001).unwrap();
        assert!(timed_out
            .mark_complete("must not become success", NOW + 10_002)
            .is_err());
    }

    #[test]
    fn exclusions_require_both_expiries_and_self_fence_evidence() {
        let current = QueueControlRecord::bootstrap(
            NAMESPACE,
            "jobs",
            "CELLD_Q_A",
            QueueDesiredState {
                ingress_paused: false,
                delivery_paused: false,
                active_consumer_revision: None,
            },
            true,
            NOW,
        )
        .unwrap();
        let target = control(vec![identity()]);
        let mut operation = QueueControlOperation::requested(
            "operation-a",
            QueueControlOperationKind::Pause,
            &current,
            8,
            target.desired.clone(),
            target.participants.clone(),
            NOW,
            NOW + 60_000,
            None,
        )
        .unwrap();
        operation.set_target_authority(true, true).unwrap();
        operation.mark_committed(&target, 9, NOW + 1).unwrap();
        let invalid = QueueParticipantExclusion {
            identity: identity(),
            registration_expired_at_ms: NOW + 10_000,
            node_lease_expired_at_ms: NOW + 20_000,
            self_fence_observed_at_ms: NOW + 19_999,
            evidence: "lease clock".to_string(),
        };
        assert_eq!(
            operation.record_exclusion(invalid, NOW + 30_000),
            Err(QueueControlValidationError::InvalidExclusionEvidence)
        );
        operation
            .record_exclusion(
                QueueParticipantExclusion {
                    identity: identity(),
                    registration_expired_at_ms: NOW + 10_000,
                    node_lease_expired_at_ms: NOW + 20_000,
                    self_fence_observed_at_ms: NOW + 20_001,
                    evidence: "registration and matching node lease expired".to_string(),
                },
                NOW + 30_000,
            )
            .unwrap();
        assert!(operation.evidence_complete());
    }

    #[test]
    fn publisher_lag_only_blocks_operations_that_close_ingress() {
        let current = QueueControlRecord::bootstrap(
            NAMESPACE,
            "jobs",
            "CELLD_Q_A",
            QueueDesiredState {
                ingress_paused: false,
                delivery_paused: true,
                active_consumer_revision: Some("revision-r1".to_string()),
            },
            true,
            NOW,
        )
        .unwrap();
        let mut target = control(vec![identity()]);
        target.desired = QueueDesiredState {
            ingress_paused: false,
            delivery_paused: false,
            active_consumer_revision: Some("revision-r1".to_string()),
        };
        target.operation_id = "dormancy-resume".to_string();
        target.seal().unwrap();
        let mut operation = QueueControlOperation::requested(
            "dormancy-resume",
            QueueControlOperationKind::DormancyResume,
            &current,
            8,
            target.desired.clone(),
            target.participants.clone(),
            NOW,
            NOW + 10_000,
            None,
        )
        .unwrap();
        operation.set_target_authority(true, true).unwrap();
        operation.mark_committed(&target, 9, NOW + 1).unwrap();
        let mut unsettled = ack(&target);
        unsettled.publisher_accepted = 2;
        unsettled.publisher_settled = 1;
        unsettled.prepare_signing().unwrap();
        operation
            .record_ack(&identity(), Ok(&unsettled), NOW + 2)
            .unwrap();
        assert!(operation.evidence_complete());

        operation.desired.ingress_paused = true;
        assert!(!operation.evidence_complete());
    }

    proptest! {
        #[test]
        fn epochs_are_strictly_monotonic(epoch in 1_u64..u64::MAX - 1, delta in 0_u64..3) {
            let mut current = control(vec![]);
            current.control_epoch = epoch;
            current.seal().unwrap();
            let mut successor = current.clone();
            successor.control_epoch = epoch + delta;
            successor.operation_id = "operation-next".to_string();
            successor.seal().unwrap();
            prop_assert_eq!(current.validate_successor(&successor).is_ok(), delta == 1);
        }

        #[test]
        fn canonical_control_digest_is_order_independent_for_input_participants(
            reverse in any::<bool>()
        ) {
            let mut second = identity();
            second.node_id = "node-b".to_string();
            second.session_id = "session-b".to_string();
            let participants = if reverse {
                vec![second.clone(), identity()]
            } else {
                vec![identity(), second.clone()]
            };
            let record = control(participants);
            let canonical = control(vec![identity(), second]);
            prop_assert_eq!(record.payload_digest, canonical.payload_digest);
            prop_assert_eq!(record.participants, canonical.participants);
        }

        #[test]
        fn any_signed_ack_watermark_mutation_fails_closed(delta in 1_u64..1_000_000) {
            let control = control(vec![identity()]);
            let mut signed = ack(&control);
            signed.publisher_accepted = signed.publisher_accepted.saturating_add(delta);
            prop_assert!(signed
                .validate_with(
                    &identity(),
                    &control,
                    9,
                    NOW + 1,
                    true,
                    &TestQueueRecordAuth,
                )
                .is_err());
        }
    }
}
