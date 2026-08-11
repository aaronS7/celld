// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use super::plan::{QueueConsumerConfig, QueuePlanError};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueResourceNames {
    pub stream_name: String,
    pub subject: String,
    pub dlq_stream_name: String,
    pub dlq_subject: String,
    pub activation_hint_subject: String,
}

pub fn resource_names(namespace_digest: &str, queue: &str) -> QueueResourceNames {
    let queue_digest = digest(queue);
    let suffix = format!(
        "{}_{}",
        namespace_digest[..12].to_ascii_uppercase(),
        queue_digest[..12].to_ascii_uppercase()
    );
    let token = format!("{}.{}", &namespace_digest[..24], &queue_digest[..32]);
    let stream_name = format!("CELLD_Q_{suffix}");
    QueueResourceNames {
        activation_hint_subject: format!(
            "_CELLD.QUEUE.ACTIVATE.{}.{}",
            namespace_digest[..12].to_ascii_uppercase(),
            stream_name
        ),
        stream_name,
        subject: format!("celld.q.{token}"),
        dlq_stream_name: format!("CELLD_DLQ_{suffix}"),
        dlq_subject: format!("celld.dlq.{token}"),
    }
}

pub fn durable_name(queue: &str) -> String {
    format!("q_{}", &digest(queue)[..32])
}

pub fn derive_consumer_revision(artifact_id: &str, config: &QueueConsumerConfig) -> String {
    let identity = serde_json::json!({
        "artifact_id": artifact_id,
        "queue": config.queue,
        "max_batch_size": config.max_batch_size,
        "max_batch_timeout": config.max_batch_timeout,
        "max_retries": config.max_retries,
    });
    format!("revision-{}", &digest(&identity.to_string())[..24])
}

pub fn validate_generation(generation: &str) -> Result<(), QueuePlanError> {
    if generation.is_empty()
        || generation.len() > 128
        || !generation
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(QueuePlanError::InvalidGeneration);
    }
    Ok(())
}

pub fn digest(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_resource_names_are_golden() {
        let names = resource_names(&digest("fleet"), "jobs");
        assert_eq!(names.stream_name, "CELLD_Q_5EB2CE291C7D_5D9A17CB70B9");
        assert_eq!(
            names.subject,
            "celld.q.5eb2ce291c7d227dd684ec83.5d9a17cb70b9733aadc073a44c21889d"
        );
        assert_eq!(names.dlq_stream_name, "CELLD_DLQ_5EB2CE291C7D_5D9A17CB70B9");
        assert_eq!(
            names.dlq_subject,
            "celld.dlq.5eb2ce291c7d227dd684ec83.5d9a17cb70b9733aadc073a44c21889d"
        );
        assert_eq!(
            names.activation_hint_subject,
            "_CELLD.QUEUE.ACTIVATE.5EB2CE291C7D.CELLD_Q_5EB2CE291C7D_5D9A17CB70B9"
        );
        assert_eq!(durable_name("jobs"), "q_5d9a17cb70b9733aadc073a44c21889d");
    }

    #[test]
    fn consumer_revision_is_golden() {
        let revision = derive_consumer_revision(
            "artifact-code-a",
            &QueueConsumerConfig {
                queue: "jobs".to_string(),
                max_batch_size: 10,
                max_batch_timeout: 2,
                max_retries: 3,
            },
        );
        assert_eq!(revision, "revision-e1ad797f98a82f7f70522b3a");
    }
}
