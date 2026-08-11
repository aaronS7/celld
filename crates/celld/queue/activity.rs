// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Live publisher and handler coordination for the celld queue runtime.

use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueuePublisherWatermarkSnapshot {
    pub accepted: u64,
    pub settled: u64,
    pub admission_closed: bool,
    pub barrier_epoch: Option<u64>,
    pub barrier_target: Option<u64>,
    pub barrier_lag: u64,
}

#[derive(Default)]
struct QueuePublisherWatermarkState {
    accepted: u64,
    settled: u64,
    completed: BTreeSet<u64>,
    admission_closed: bool,
    barrier_epoch: Option<u64>,
    barrier_target: Option<u64>,
}

#[derive(Clone, Default)]
pub struct QueueActivityRegistry {
    publishers: Arc<Mutex<BTreeMap<String, QueuePublisherWatermarkState>>>,
    handlers: Arc<Mutex<BTreeMap<String, u64>>>,
}

impl QueueActivityRegistry {
    pub fn initialize(&self, queue: &str, ingress_paused: bool, epoch: u64) {
        let mut publishers = self
            .publishers
            .lock()
            .expect("publisher watermark poisoned");
        let state = publishers.entry(queue.to_string()).or_default();
        state.admission_closed = ingress_paused;
        if ingress_paused {
            state.barrier_epoch = Some(epoch);
            state.barrier_target = Some(state.accepted);
        }
    }

    /// Apply ingress control at the same local boundary used by admission.
    /// Closing the gate and freezing the target happen under one mutex, so a
    /// publisher is either included in the old barrier or rejected after it.
    pub fn install_ingress_control(
        &self,
        queue: &str,
        ingress_paused: bool,
        epoch: u64,
    ) -> Option<u64> {
        let mut publishers = self
            .publishers
            .lock()
            .expect("publisher watermark poisoned");
        let state = publishers.entry(queue.to_string()).or_default();
        if ingress_paused {
            state.admission_closed = true;
            if state.barrier_epoch != Some(epoch) {
                state.barrier_epoch = Some(epoch);
                state.barrier_target = Some(state.accepted);
            }
            state.barrier_target
        } else {
            state.admission_closed = false;
            state.barrier_epoch = None;
            state.barrier_target = None;
            None
        }
    }

    pub fn admit(&self, queue: &str) -> Result<QueuePublishAdmission, QueueAdmissionClosed> {
        let mut publishers = self
            .publishers
            .lock()
            .expect("publisher watermark poisoned");
        let state = publishers.entry(queue.to_string()).or_default();
        if state.admission_closed {
            return Err(QueueAdmissionClosed);
        }
        state.accepted = state
            .accepted
            .checked_add(1)
            .expect("queue publisher accepted watermark overflow");
        Ok(QueuePublishAdmission {
            registry: self.clone(),
            queue: queue.to_string(),
            sequence: state.accepted,
            settled: false,
        })
    }

    fn settle(&self, queue: &str, sequence: u64) {
        let mut publishers = self
            .publishers
            .lock()
            .expect("publisher watermark poisoned");
        let state = publishers.entry(queue.to_string()).or_default();
        if sequence <= state.settled {
            return;
        }
        state.completed.insert(sequence);
        while state.completed.remove(&state.settled.saturating_add(1)) {
            state.settled = state.settled.saturating_add(1);
        }
    }

    pub fn publisher_snapshot(&self, queue: &str) -> QueuePublisherWatermarkSnapshot {
        let publishers = self
            .publishers
            .lock()
            .expect("publisher watermark poisoned");
        let state = publishers.get(queue);
        let accepted = state.map_or(0, |state| state.accepted);
        let settled = state.map_or(0, |state| state.settled);
        let barrier_target = state.and_then(|state| state.barrier_target);
        QueuePublisherWatermarkSnapshot {
            accepted,
            settled,
            admission_closed: state.is_some_and(|state| state.admission_closed),
            barrier_epoch: state.and_then(|state| state.barrier_epoch),
            barrier_target,
            barrier_lag: barrier_target.unwrap_or(settled).saturating_sub(settled),
        }
    }

    pub fn all_publisher_snapshots(&self) -> BTreeMap<String, QueuePublisherWatermarkSnapshot> {
        let queues = self
            .publishers
            .lock()
            .expect("publisher watermark poisoned")
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        queues
            .into_iter()
            .map(|queue| {
                let snapshot = self.publisher_snapshot(&queue);
                (queue, snapshot)
            })
            .collect()
    }

    pub fn handler_started(&self, queue: &str) -> QueueHandlerActivity {
        let mut handlers = self
            .handlers
            .lock()
            .expect("queue handler activity poisoned");
        *handlers.entry(queue.to_string()).or_default() += 1;
        QueueHandlerActivity {
            registry: self.clone(),
            queue: queue.to_string(),
            finished: false,
        }
    }

    fn handler_finished(&self, queue: &str) {
        let mut handlers = self
            .handlers
            .lock()
            .expect("queue handler activity poisoned");
        let count = handlers.entry(queue.to_string()).or_default();
        *count = count.saturating_sub(1);
    }

    pub fn handlers_in_flight(&self, queue: &str) -> u64 {
        self.handlers
            .lock()
            .expect("queue handler activity poisoned")
            .get(queue)
            .copied()
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("queue ingress admission is closed")]
pub struct QueueAdmissionClosed;

pub struct QueuePublishAdmission {
    registry: QueueActivityRegistry,
    queue: String,
    sequence: u64,
    settled: bool,
}

impl QueuePublishAdmission {
    pub fn settle(mut self) {
        self.registry.settle(&self.queue, self.sequence);
        self.settled = true;
    }
}

impl Drop for QueuePublishAdmission {
    fn drop(&mut self) {
        if !self.settled {
            // Cancellation, shutdown, and panic all terminate the local
            // request. Marking the sequence settled prevents a permanently
            // wedged barrier while the request's reply channel reports loss.
            self.registry.settle(&self.queue, self.sequence);
        }
    }
}

pub struct QueueHandlerActivity {
    registry: QueueActivityRegistry,
    queue: String,
    finished: bool,
}

impl QueueHandlerActivity {
    pub fn finish(mut self) {
        self.registry.handler_finished(&self.queue);
        self.finished = true;
    }
}

impl Drop for QueueHandlerActivity {
    fn drop(&mut self) {
        if !self.finished {
            self.registry.handler_finished(&self.queue);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publisher_watermarks_settle_out_of_order_and_freeze_barrier_atomically() {
        let activity = QueueActivityRegistry::default();
        activity.initialize("jobs", false, 1);
        let first = activity.admit("jobs").unwrap();
        let second = activity.admit("jobs").unwrap();
        second.settle();
        assert_eq!(activity.publisher_snapshot("jobs").settled, 0);
        assert_eq!(activity.install_ingress_control("jobs", true, 2), Some(2));
        assert!(activity.admit("jobs").is_err());
        let snapshot = activity.publisher_snapshot("jobs");
        assert_eq!(snapshot.barrier_lag, 2);
        first.settle();
        let snapshot = activity.publisher_snapshot("jobs");
        assert_eq!(snapshot.accepted, 2);
        assert_eq!(snapshot.settled, 2);
        assert_eq!(snapshot.barrier_lag, 0);
    }
}
