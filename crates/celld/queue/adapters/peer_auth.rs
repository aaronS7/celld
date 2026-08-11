// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Queue-record authentication backed by the process peer-probe identity.

use celld_queue_core::ports::auth::{
    QueueRecordDomain, QueueRecordSignError, QueueRecordSigner, QueueRecordVerificationError,
    QueueRecordVerifier,
};

pub(crate) struct PeerQueueRecordAuth;

impl QueueRecordSigner for PeerQueueRecordAuth {
    fn sign_queue_record(
        &self,
        domain: QueueRecordDomain,
        payload: &[u8],
    ) -> Result<String, QueueRecordSignError> {
        crate::peer_probe::sign_domain_payload(domain.as_str(), payload)
            .map_err(|_| QueueRecordSignError)
    }
}

impl QueueRecordVerifier for PeerQueueRecordAuth {
    fn verify_queue_record(
        &self,
        public_key_hex: &str,
        domain: QueueRecordDomain,
        payload: &[u8],
        signature_hex: &str,
    ) -> Result<(), QueueRecordVerificationError> {
        crate::peer_probe::verify_domain_payload(
            public_key_hex,
            domain.as_str(),
            payload,
            signature_hex,
        )
        .map_err(|_| QueueRecordVerificationError)
    }
}
