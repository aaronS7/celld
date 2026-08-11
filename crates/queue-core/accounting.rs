// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Pure queue-capacity and terminal-accounting policy.
//!
//! Keeping these calculations independent from JetStream makes threshold and
//! expiry boundaries deterministic in unit tests. The runtime is responsible
//! only for supplying an observed stream state and a server publication time.

use serde::Serialize;

const CAPACITY_WARNING_PERCENT: u64 = 70;
const CAPACITY_CRITICAL_PERCENT: u64 = 90;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueCapacityPressure {
    Normal,
    Warning,
    Critical,
    Exhausted,
}

impl QueueCapacityPressure {
    pub fn label(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Warning => "warning",
            Self::Critical => "critical",
            Self::Exhausted => "exhausted",
        }
    }

    pub fn alerts(self) -> bool {
        self != Self::Normal
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct QueueCapacityObservation {
    pub observed_at_ms: u64,
    pub messages: u64,
    pub max_messages: u64,
    pub message_ratio: f64,
    pub message_headroom: u64,
    pub bytes: u64,
    pub max_bytes: u64,
    pub byte_ratio: f64,
    pub byte_headroom: u64,
    pub recovery_headroom_ratio: f64,
    pub pressure: QueueCapacityPressure,
}

impl QueueCapacityObservation {
    pub fn new(
        observed_at_ms: u64,
        messages: u64,
        max_messages: u64,
        bytes: u64,
        max_bytes: u64,
    ) -> Self {
        debug_assert!(max_messages > 0);
        debug_assert!(max_bytes > 0);
        let message_ratio = ratio(messages, max_messages);
        let byte_ratio = ratio(bytes, max_bytes);
        let pressure = pressure(messages, max_messages).max(pressure(bytes, max_bytes));
        Self {
            observed_at_ms,
            messages,
            max_messages,
            message_ratio,
            message_headroom: max_messages.saturating_sub(messages),
            bytes,
            max_bytes,
            byte_ratio,
            byte_headroom: max_bytes.saturating_sub(bytes),
            recovery_headroom_ratio: (1.0 - message_ratio.max(byte_ratio)).max(0.0),
            pressure,
        }
    }
}

/// Whether a server-timestamped message has reached its logical queue TTL.
///
/// A future server timestamp is not expired. Overflow in the configured age
/// fails closed toward retention rather than silently terminating work.
pub fn message_expired(
    published_at_ms: i64,
    observed_at_ms: u64,
    max_age_seconds: Option<u64>,
) -> bool {
    let Some(max_age_ms) = max_age_seconds.and_then(|seconds| seconds.checked_mul(1_000)) else {
        return false;
    };
    let Ok(published_at_ms) = u64::try_from(published_at_ms) else {
        return true;
    };
    observed_at_ms.saturating_sub(published_at_ms) >= max_age_ms
        && observed_at_ms >= published_at_ms
}

fn ratio(used: u64, limit: u64) -> f64 {
    if limit == 0 {
        return 0.0;
    }
    used as f64 / limit as f64
}

fn pressure(used: u64, limit: u64) -> QueueCapacityPressure {
    if limit == 0 {
        return QueueCapacityPressure::Normal;
    }
    if used >= limit {
        return QueueCapacityPressure::Exhausted;
    }
    let scaled = u128::from(used) * 100;
    let limit = u128::from(limit);
    if scaled >= limit * u128::from(CAPACITY_CRITICAL_PERCENT) {
        QueueCapacityPressure::Critical
    } else if scaled >= limit * u128::from(CAPACITY_WARNING_PERCENT) {
        QueueCapacityPressure::Warning
    } else {
        QueueCapacityPressure::Normal
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_thresholds_and_headroom_have_exact_boundaries() {
        let below = QueueCapacityObservation::new(1, 699, 1_000, 1, 10);
        assert_eq!(below.pressure, QueueCapacityPressure::Normal);

        let warning = QueueCapacityObservation::new(2, 700, 1_000, 1, 10);
        assert_eq!(warning.pressure, QueueCapacityPressure::Warning);
        assert_eq!(warning.message_headroom, 300);
        assert!((warning.recovery_headroom_ratio - 0.3).abs() < f64::EPSILON);

        let critical = QueueCapacityObservation::new(3, 1, 10, 90, 100);
        assert_eq!(critical.pressure, QueueCapacityPressure::Critical);
        assert_eq!(critical.byte_headroom, 10);
        assert!((critical.recovery_headroom_ratio - 0.1).abs() < f64::EPSILON);

        let exhausted = QueueCapacityObservation::new(4, 1_001, 1_000, 101, 100);
        assert_eq!(exhausted.pressure, QueueCapacityPressure::Exhausted);
        assert_eq!(exhausted.message_headroom, 0);
        assert_eq!(exhausted.byte_headroom, 0);
        assert_eq!(exhausted.recovery_headroom_ratio, 0.0);
    }

    #[test]
    fn expiry_uses_the_server_timestamp_and_inclusive_deadline() {
        assert!(!message_expired(1_000, 60_999, Some(60)));
        assert!(message_expired(1_000, 61_000, Some(60)));
        assert!(!message_expired(62_000, 61_000, Some(60)));
        assert!(!message_expired(1_000, u64::MAX, Some(u64::MAX)));
        assert!(!message_expired(1_000, 61_000, None));
        assert!(message_expired(-1, 61_000, Some(60)));
    }
}
