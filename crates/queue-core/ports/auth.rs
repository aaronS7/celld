// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Authentication capabilities for domain-separated queue wire records.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueRecordDomain {
    Participant,
    Acknowledgement,
}

impl QueueRecordDomain {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Participant => "celld-queue-participant-v1",
            Self::Acknowledgement => "celld-queue-control-ack-v1",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("queue record signer is unavailable")]
pub struct QueueRecordSignError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("queue record signature is invalid")]
pub struct QueueRecordVerificationError;

pub trait QueueRecordSigner {
    fn sign_queue_record(
        &self,
        domain: QueueRecordDomain,
        payload: &[u8],
    ) -> Result<String, QueueRecordSignError>;
}

pub trait QueueRecordVerifier {
    fn verify_queue_record(
        &self,
        public_key_hex: &str,
        domain: QueueRecordDomain,
        payload: &[u8],
        signature_hex: &str,
    ) -> Result<(), QueueRecordVerificationError>;
}
