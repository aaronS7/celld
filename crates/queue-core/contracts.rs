// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Backend-neutral queue delivery and settlement contracts.

/// A queue delivery passed to a Worker's native `queue()` handler. Bodies
/// remain JSON-only until the producer binding grows structured-clone support.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueEventInput {
    pub queue: String,
    pub messages: Vec<QueueEventMessage>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueEventMessage {
    pub id: String,
    #[serde(rename = "timestamp")]
    pub timestamp_ms: i64,
    pub attempts: u32,
    pub body: serde_json::Value,
}

/// Explicit decisions staged by the Worker plus the final handler outcome.
/// Backends apply the handler outcome only to messages absent from both
/// explicit lists.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueEventResult {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_detail: Option<String>,
    #[serde(default)]
    pub explicit_acks: Vec<String>,
    #[serde(default)]
    pub explicit_retries: Vec<QueueRetryDecision>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueRetryDecision {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_seconds: Option<u32>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_wire_shape_is_stable() {
        let input = QueueEventInput {
            queue: "orders".to_string(),
            messages: vec![QueueEventMessage {
                id: "event-1".to_string(),
                timestamp_ms: 1_234,
                attempts: 2,
                body: serde_json::json!({"hello": "world"}),
            }],
        };

        assert_eq!(
            serde_json::to_string(&input).unwrap(),
            r#"{"queue":"orders","messages":[{"id":"event-1","timestamp":1234,"attempts":2,"body":{"hello":"world"}}]}"#
        );
    }

    #[test]
    fn settlement_wire_shape_and_defaults_are_stable() {
        let defaulted: QueueEventResult = serde_json::from_str(r#"{"ok":true}"#).unwrap();
        assert!(defaulted.explicit_acks.is_empty());
        assert!(defaulted.explicit_retries.is_empty());
        assert_eq!(
            serde_json::to_string(&defaulted).unwrap(),
            r#"{"ok":true,"explicitAcks":[],"explicitRetries":[]}"#
        );

        let result = QueueEventResult {
            ok: false,
            failure_kind: Some("handler_throw".to_string()),
            failure_detail: Some("boom".to_string()),
            explicit_acks: vec!["event-1".to_string()],
            explicit_retries: vec![QueueRetryDecision {
                id: "event-2".to_string(),
                delay_seconds: Some(7),
            }],
        };
        assert_eq!(
            serde_json::to_string(&result).unwrap(),
            r#"{"ok":false,"failureKind":"handler_throw","failureDetail":"boom","explicitAcks":["event-1"],"explicitRetries":[{"id":"event-2","delaySeconds":7}]}"#
        );
    }
}
