use std::{
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use tokio::sync::Notify;

tokio::task_local! {
    static OPERATION_LEASE: Arc<dyn Send + Sync>;
}

pub(crate) async fn scope<T>(lease: Arc<dyn Send + Sync>, future: impl Future<Output = T>) -> T {
    OPERATION_LEASE.scope(lease, future).await
}

pub(crate) fn spawn<T>(task: impl FnOnce() -> T + Send + 'static) -> tokio::task::JoinHandle<T>
where
    T: Send + 'static,
{
    let lease = OPERATION_LEASE.try_with(Arc::clone).ok();
    tokio::task::spawn_blocking(move || {
        let _lease = lease;
        task()
    })
}

/// Retains ownership of non-abortable blocking work after its waiter is dropped.
#[derive(Debug, Default)]
pub(crate) struct TaskTracker {
    active: AtomicUsize,
    changed: Notify,
}

impl TaskTracker {
    pub(crate) fn spawn<T>(
        self: &Arc<Self>,
        task: impl FnOnce() -> T + Send + 'static,
    ) -> tokio::task::JoinHandle<T>
    where
        T: Send + 'static,
    {
        self.active.fetch_add(1, Ordering::AcqRel);
        let active = ActiveTask(self.clone());
        spawn(move || {
            let _active = active;
            task()
        })
    }

    pub(crate) async fn wait_idle(&self) {
        loop {
            let changed = self.changed.notified();
            if self.active.load(Ordering::Acquire) == 0 {
                return;
            }
            changed.await;
        }
    }
}

struct ActiveTask(Arc<TaskTracker>);

impl Drop for ActiveTask {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };

    use super::TaskTracker;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_waiter_leaves_blocking_work_owned_until_it_finishes() {
        let tracker = Arc::new(TaskTracker::default());
        let finished = Arc::new(AtomicBool::new(false));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task_finished = finished.clone();
        let task = tracker.spawn(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            task_finished.store(true, Ordering::Release);
        });

        started_rx.await.unwrap();
        drop(task);
        let idle = tracker.wait_idle();
        tokio::pin!(idle);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut idle)
            .await
            .is_err());

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), idle)
            .await
            .unwrap();
        assert!(finished.load(Ordering::Acquire));
    }
}
