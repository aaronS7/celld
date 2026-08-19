use std::{
    future::Future,
    io,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, OnceLock,
    },
    time::Duration,
};

use thiserror::Error;
use tokio::{
    runtime::Handle,
    sync::{Notify, Semaphore},
    time,
};
use turso_core::{types::IOCompletions, Completion, CompletionError, IO};

use super::error::REMOTE_TIMEOUT;

const CANCELLATION_POLL_INTERVAL: Duration = Duration::from_millis(10);
const INITIAL_DRIVER_RETRY: Duration = Duration::from_millis(1);
const MAX_DRIVER_RETRY: Duration = Duration::from_millis(64);
static BRIDGE_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
static RUNTIME_INITIALIZATION: Mutex<()> = Mutex::new(());

/// Bounds and deadlines for remote work submitted by one database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BridgeConfig {
    max_pending: usize,
    operation_timeout: Option<Duration>,
}

impl BridgeConfig {
    /// Creates a bridge policy. A missing timeout leaves deadline policy to the store.
    pub const fn new(max_pending: usize, operation_timeout: Option<Duration>) -> Self {
        Self {
            max_pending,
            operation_timeout,
        }
    }

    /// Returns the maximum number of admitted operations.
    pub const fn max_pending(self) -> usize {
        self.max_pending
    }

    /// Returns the per-operation deadline.
    pub const fn operation_timeout(self) -> Option<Duration> {
        self.operation_timeout
    }
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self::new(8, Some(Duration::from_secs(30)))
    }
}

/// Bridge construction failures occur before a Turso completion exists.
#[derive(Debug, Error)]
pub enum BridgeError {
    #[error("the completion bridge capacity must be nonzero")]
    ZeroCapacity,
    #[error("the completion bridge capacity exceeds Tokio's limit of {maximum}")]
    CapacityTooLarge { maximum: usize },
    #[error("the completion bridge timeout must be nonzero")]
    ZeroTimeout,
    #[error("the completion bridge fallback runtime could not be initialized: {source}")]
    RuntimeInitialization {
        #[source]
        source: io::Error,
    },
}

#[derive(Debug)]
struct BridgeInner {
    runtime: Handle,
    permits: Arc<Semaphore>,
    operation_timeout: Option<Duration>,
    admission: Mutex<()>,
    active: AtomicUsize,
    owners: AtomicUsize,
    closed: AtomicBool,
    changed: Notify,
    #[cfg(test)]
    admission_pause: Mutex<Option<AdmissionPause>>,
}

#[cfg(test)]
#[derive(Debug)]
struct AdmissionPause {
    reached: std::sync::mpsc::SyncSender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

/// Schedules remote futures without blocking Turso's I/O driver.
#[derive(Debug)]
pub struct AsyncCompletionBridge {
    inner: Arc<BridgeInner>,
}

impl AsyncCompletionBridge {
    /// Uses the process-wide bridge runtime so synchronous hosts cannot starve completions.
    pub fn new(config: BridgeConfig) -> Result<Self, BridgeError> {
        validate_config(config)?;
        Ok(Self::from_runtime(dedicated_runtime()?, config))
    }

    /// Uses an injected executor that must remain independently driven and time-enabled.
    pub fn with_runtime(runtime: Handle, config: BridgeConfig) -> Result<Self, BridgeError> {
        validate_config(config)?;
        Ok(Self::from_runtime(runtime, config))
    }

    fn from_runtime(runtime: Handle, config: BridgeConfig) -> Self {
        Self {
            inner: Arc::new(BridgeInner {
                runtime,
                permits: Arc::new(Semaphore::new(config.max_pending)),
                operation_timeout: config.operation_timeout,
                admission: Mutex::new(()),
                active: AtomicUsize::new(0),
                owners: AtomicUsize::new(1),
                closed: AtomicBool::new(false),
                changed: Notify::new(),
                #[cfg(test)]
                admission_pause: Mutex::new(None),
            }),
        }
    }

    /// Submits one operation and immediately returns the original pending completion.
    pub fn submit<F>(&self, completion: Completion, operation: F) -> Completion
    where
        F: Future<Output = Result<i32, CompletionError>> + Send + 'static,
    {
        if completion.finished() {
            return completion;
        }
        let inner = self.inner.clone();
        let task_completion = completion.clone();
        let admission = {
            let _admission = lock_unpoisoned(&inner.admission);
            if inner.closed.load(Ordering::Acquire) {
                Admission::Closed
            } else if let Ok(permit) = inner.permits.clone().try_acquire_owned() {
                #[cfg(test)]
                if let Some(pause) = lock_unpoisoned(&inner.admission_pause).take() {
                    pause.reached.send(()).unwrap();
                    pause.release.recv().unwrap();
                }
                inner.active.fetch_add(1, Ordering::AcqRel);
                Admission::Accepted(ActiveOperation::new(
                    inner.clone(),
                    permit,
                    task_completion.clone(),
                ))
            } else {
                Admission::Saturated
            }
        };
        let active = match admission {
            Admission::Accepted(active) => active,
            Admission::Closed => {
                completion.abort();
                return completion;
            }
            Admission::Saturated => {
                completion.error(CompletionError::IOError(
                    io::ErrorKind::WouldBlock,
                    "TursoStream completion bridge is saturated",
                ));
                return completion;
            }
        };

        let operation_lease = active.operation_lease();
        self.inner.runtime.spawn(async move {
            let _active = active;
            crate::blocking::scope(operation_lease, async move {
                // Turso completions retain one waker, so observing cancellation by
                // awaiting a clone would make the worker and driver wake each other.
                let cancellation = wait_until_finished(task_completion.clone());
                let shutdown = wait_until_closed(inner.clone());
                let operation = run_with_timeout(inner.operation_timeout, operation);
                tokio::pin!(cancellation, shutdown, operation);

                let result = tokio::select! {
                    _ = &mut cancellation => None,
                    _ = &mut shutdown => Some(Err(CompletionError::Aborted)),
                    result = &mut operation => Some(result),
                };
                if let Some(result) = result {
                    match result {
                        Ok(value) => task_completion.complete(value),
                        Err(error) => task_completion.error(error),
                    }
                }
            })
            .await;
        });
        completion
    }

    /// Drives a Turso completion while allowing bridge tasks to wake the async caller.
    pub async fn drive(&self, io: &dyn IO, completions: IOCompletions) -> turso_core::Result<()> {
        let IOCompletions::Single(completion) = completions;
        let _abort_on_drop = AbortCompletionOnDrop(completion.clone());
        tokio::pin!(completion);
        let mut retry = INITIAL_DRIVER_RETRY;
        loop {
            if completion.finished() {
                return completion.await;
            }
            io.step()?;
            let changed = self.inner.changed.notified();
            let retry_io = time::sleep(retry);
            tokio::select! {
                result = &mut completion => return result,
                _ = changed => retry = INITIAL_DRIVER_RETRY,
                _ = retry_io => retry = retry.saturating_mul(2).min(MAX_DRIVER_RETRY),
            }
        }
    }

    /// Stops accepting work and aborts every admitted operation.
    pub fn close(&self) {
        let _admission = lock_unpoisoned(&self.inner.admission);
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            self.inner.permits.close();
            self.inner.changed.notify_waiters();
        }
    }

    /// Waits until all admitted operations have released their permits.
    pub async fn wait_idle(&self) {
        loop {
            let changed = self.inner.changed.notified();
            if self.pending_count() == 0 {
                return;
            }
            changed.await;
        }
    }

    /// Returns the number of admitted operations, including cancellation cleanup.
    pub fn pending_count(&self) -> usize {
        self.inner.active.load(Ordering::Acquire)
    }
}

impl Clone for AsyncCompletionBridge {
    fn clone(&self) -> Self {
        self.inner.owners.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl Drop for AsyncCompletionBridge {
    fn drop(&mut self) {
        if self.inner.owners.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.close();
        }
    }
}

async fn wait_until_finished(completion: Completion) {
    while !completion.finished() {
        time::sleep(CANCELLATION_POLL_INTERVAL).await;
    }
}

async fn run_with_timeout<F>(
    timeout: Option<Duration>,
    operation: F,
) -> Result<i32, CompletionError>
where
    F: Future<Output = Result<i32, CompletionError>>,
{
    match timeout {
        Some(timeout) => {
            time::timeout(timeout, operation)
                .await
                .unwrap_or(Err(CompletionError::IOError(
                    io::ErrorKind::TimedOut,
                    REMOTE_TIMEOUT,
                )))
        }
        None => operation.await,
    }
}

async fn wait_until_closed(inner: Arc<BridgeInner>) {
    loop {
        let changed = inner.changed.notified();
        if inner.closed.load(Ordering::Acquire) {
            return;
        }
        changed.await;
    }
}

struct AbortCompletionOnDrop(Completion);

impl Drop for AbortCompletionOnDrop {
    fn drop(&mut self) {
        if !self.0.finished() {
            self.0.abort();
        }
    }
}

enum Admission {
    Accepted(ActiveOperation),
    Closed,
    Saturated,
}

struct ActiveOperation {
    lease: Arc<OperationLease>,
    completion: Completion,
}

struct OperationLease {
    inner: Arc<BridgeInner>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl ActiveOperation {
    fn new(
        inner: Arc<BridgeInner>,
        permit: tokio::sync::OwnedSemaphorePermit,
        completion: Completion,
    ) -> Self {
        Self {
            lease: Arc::new(OperationLease {
                inner,
                _permit: permit,
            }),
            completion,
        }
    }

    fn operation_lease(&self) -> Arc<dyn Send + Sync> {
        self.lease.clone()
    }
}

impl Drop for ActiveOperation {
    fn drop(&mut self) {
        if !self.completion.finished() {
            self.completion.abort();
        }
    }
}

impl Drop for OperationLease {
    fn drop(&mut self) {
        self.inner.active.fetch_sub(1, Ordering::AcqRel);
        self.inner.changed.notify_waiters();
    }
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn dedicated_runtime() -> Result<Handle, BridgeError> {
    let _initialization = lock_unpoisoned(&RUNTIME_INITIALIZATION);
    if let Some(runtime) = BRIDGE_RUNTIME.get() {
        return Ok(runtime.handle().clone());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("turso-stream-bridge")
        .enable_all()
        .build()
        .map_err(|source| BridgeError::RuntimeInitialization { source })?;
    let set = BRIDGE_RUNTIME.set(runtime);
    debug_assert!(set.is_ok(), "runtime initialization is serialized");
    Ok(BRIDGE_RUNTIME
        .get()
        .expect("bridge runtime was initialized above")
        .handle()
        .clone())
}

fn validate_config(config: BridgeConfig) -> Result<(), BridgeError> {
    if config.max_pending == 0 {
        return Err(BridgeError::ZeroCapacity);
    }
    if config.max_pending > Semaphore::MAX_PERMITS {
        return Err(BridgeError::CapacityTooLarge {
            maximum: Semaphore::MAX_PERMITS,
        });
    }
    if config
        .operation_timeout
        .is_some_and(|timeout| timeout.is_zero())
    {
        return Err(BridgeError::ZeroTimeout);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::Pin,
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc,
        },
        task::{Context, Poll},
    };

    use turso_core::{
        Buffer, Clock, File, MemoryIO, MonotonicInstant, OpenFlags, WallClockInstant,
    };

    use super::*;

    fn write_completion(callbacks: Arc<AtomicUsize>) -> Completion {
        Completion::new_write(move |_| {
            callbacks.fetch_add(1, Ordering::SeqCst);
        })
    }

    struct CountedPending {
        polls: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
    }

    impl Future for CountedPending {
        type Output = Result<i32, CompletionError>;

        fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            Poll::Pending
        }
    }

    impl Drop for CountedPending {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    struct MultiStepIo {
        inner: MemoryIO,
        completion: Completion,
        complete_after: usize,
        steps: AtomicUsize,
    }

    impl MultiStepIo {
        fn new(completion: Completion, complete_after: usize) -> Self {
            Self {
                inner: MemoryIO::new(),
                completion,
                complete_after,
                steps: AtomicUsize::new(0),
            }
        }

        fn steps(&self) -> usize {
            self.steps.load(Ordering::SeqCst)
        }
    }

    impl Clock for MultiStepIo {
        fn current_time_monotonic(&self) -> MonotonicInstant {
            self.inner.current_time_monotonic()
        }

        fn current_time_wall_clock(&self) -> WallClockInstant {
            self.inner.current_time_wall_clock()
        }
    }

    impl IO for MultiStepIo {
        fn open_file(
            &self,
            path: &str,
            flags: OpenFlags,
            direct: bool,
        ) -> turso_core::Result<Arc<dyn File>> {
            self.inner.open_file(path, flags, direct)
        }

        fn remove_file(&self, path: &str) -> turso_core::Result<()> {
            self.inner.remove_file(path)
        }

        fn step(&self) -> turso_core::Result<()> {
            self.inner.step()?;
            let steps = self.steps.fetch_add(1, Ordering::SeqCst) + 1;
            if steps == self.complete_after {
                self.completion.complete(0);
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn invalid_configuration_is_rejected_without_panicking() {
        assert!(matches!(
            AsyncCompletionBridge::new(BridgeConfig::new(0, None)),
            Err(BridgeError::ZeroCapacity)
        ));
        assert!(matches!(
            AsyncCompletionBridge::new(BridgeConfig::new(Semaphore::MAX_PERMITS + 1, None)),
            Err(BridgeError::CapacityTooLarge { .. })
        ));
        assert!(matches!(
            AsyncCompletionBridge::new(BridgeConfig::new(1, Some(Duration::ZERO))),
            Err(BridgeError::ZeroTimeout)
        ));
    }

    #[tokio::test]
    async fn success_error_and_abort_release_permits_once() {
        let bridge = AsyncCompletionBridge::new(BridgeConfig::new(2, None)).unwrap();
        let callbacks = Arc::new(AtomicUsize::new(0));
        let success = bridge.submit(write_completion(callbacks.clone()), async { Ok(7) });
        let error = bridge.submit(write_completion(callbacks.clone()), async {
            Err(CompletionError::IOError(io::ErrorKind::Other, "injected"))
        });
        success.await.unwrap();
        assert!(error.await.is_err());

        let cancelled = bridge.submit(write_completion(callbacks.clone()), async {
            std::future::pending().await
        });
        cancelled.abort();
        bridge.wait_idle().await;

        assert_eq!(callbacks.load(Ordering::SeqCst), 3);
        assert_eq!(bridge.pending_count(), 0);
    }

    #[tokio::test]
    async fn saturation_and_close_are_terminal() {
        let bridge = AsyncCompletionBridge::new(BridgeConfig::new(1, None)).unwrap();
        let callbacks = Arc::new(AtomicUsize::new(0));
        let pending = bridge.submit(write_completion(callbacks.clone()), async {
            std::future::pending().await
        });
        let rejected = bridge.submit(write_completion(callbacks.clone()), async { Ok(1) });
        assert!(matches!(
            rejected.get_error(),
            Some(CompletionError::IOError(io::ErrorKind::WouldBlock, _))
        ));
        bridge.close();
        time::timeout(Duration::from_secs(1), bridge.wait_idle())
            .await
            .unwrap();
        assert_eq!(callbacks.load(Ordering::SeqCst), 2);
        assert_eq!(pending.get_error(), Some(CompletionError::Aborted));
    }

    #[tokio::test]
    async fn timeout_is_terminal_and_drops_the_operation() {
        let bridge =
            AsyncCompletionBridge::new(BridgeConfig::new(1, Some(Duration::from_millis(10))))
                .unwrap();
        let completion = Completion::new_read(Arc::new(Buffer::new_temporary(8)), |_| None);
        let completion = bridge.submit(completion, async { std::future::pending().await });
        assert!(matches!(
            time::timeout(Duration::from_secs(1), completion)
                .await
                .unwrap(),
            Err(turso_core::LimboError::CompletionError(
                CompletionError::IOError(io::ErrorKind::TimedOut, REMOTE_TIMEOUT)
            ))
        ));
        bridge.wait_idle().await;
        assert_eq!(bridge.pending_count(), 0);
    }

    #[tokio::test]
    async fn current_thread_constructor_uses_the_fallback_runtime() {
        let bridge = AsyncCompletionBridge::new(BridgeConfig::default()).unwrap();
        assert!(matches!(
            bridge.inner.runtime.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ));
    }

    #[tokio::test]
    async fn drive_retries_io_until_a_non_waking_completion_finishes() {
        const REQUIRED_STEPS: usize = 4;

        let bridge = AsyncCompletionBridge::new(BridgeConfig::default()).unwrap();
        let completion = Completion::new_write(|_| {});
        let io = MultiStepIo::new(completion.clone(), REQUIRED_STEPS);

        time::timeout(
            Duration::from_secs(1),
            bridge.drive(&io, IOCompletions::Single(completion)),
        )
        .await
        .expect("driver stopped retrying IO::step")
        .unwrap();

        assert_eq!(io.steps(), REQUIRED_STEPS);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn timed_out_blocking_work_retains_its_permit_until_finished() {
        let bridge =
            AsyncCompletionBridge::new(BridgeConfig::new(1, Some(Duration::from_millis(10))))
                .unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let completion = bridge.submit(Completion::new_write(|_| {}), async move {
            let value = crate::blocking::spawn(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                7
            })
            .await
            .unwrap();
            Ok(value)
        });

        started_rx.await.unwrap();
        assert!(matches!(
            completion.await,
            Err(turso_core::LimboError::CompletionError(
                CompletionError::IOError(io::ErrorKind::TimedOut, REMOTE_TIMEOUT)
            ))
        ));
        assert_eq!(bridge.pending_count(), 1);
        let rejected = bridge.submit(Completion::new_write(|_| {}), async { Ok(1) });
        assert!(matches!(
            rejected.get_error(),
            Some(CompletionError::IOError(io::ErrorKind::WouldBlock, _))
        ));

        release_tx.send(()).unwrap();
        time::timeout(Duration::from_secs(1), bridge.wait_idle())
            .await
            .unwrap();
        assert_eq!(bridge.pending_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_serializes_with_in_progress_admission() {
        let bridge = AsyncCompletionBridge::new(BridgeConfig::new(1, None)).unwrap();
        let callbacks = Arc::new(AtomicUsize::new(0));
        let (reached_tx, reached_rx) = std::sync::mpsc::sync_channel(0);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(0);
        *lock_unpoisoned(&bridge.inner.admission_pause) = Some(AdmissionPause {
            reached: reached_tx,
            release: release_rx,
        });

        let submit_bridge = bridge.clone();
        let submit_callbacks = callbacks.clone();
        let submitter = std::thread::spawn(move || {
            submit_bridge.submit(write_completion(submit_callbacks), async {
                std::future::pending().await
            })
        });
        reached_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        let close_bridge = bridge.clone();
        let (closing_tx, closing_rx) = std::sync::mpsc::sync_channel(0);
        let (closed_tx, closed_rx) = std::sync::mpsc::sync_channel(0);
        let closer = std::thread::spawn(move || {
            closing_tx.send(()).unwrap();
            close_bridge.close();
            closed_tx.send(()).unwrap();
        });
        closing_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(closed_rx.recv_timeout(Duration::from_millis(20)).is_err());

        release_tx.send(()).unwrap();
        let completion = submitter.join().unwrap();
        closed_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        closer.join().unwrap();
        assert!(completion.await.is_err());
        time::timeout(Duration::from_secs(1), bridge.wait_idle())
            .await
            .unwrap();
        assert_eq!(bridge.pending_count(), 0);
        assert_eq!(callbacks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn panicking_operation_aborts_and_releases_its_permit() {
        let bridge = AsyncCompletionBridge::new(BridgeConfig::new(1, None)).unwrap();
        let completion = bridge.submit(Completion::new_write(|_| {}), async {
            panic!("injected bridge panic");
        });

        assert!(completion.await.is_err());
        bridge.wait_idle().await;
        assert_eq!(bridge.pending_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pending_completion_does_not_create_a_waker_feedback_loop() {
        let bridge = AsyncCompletionBridge::new(BridgeConfig::new(1, None)).unwrap();
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let completion = bridge.submit(
            Completion::new_write(|_| {}),
            CountedPending {
                polls: polls.clone(),
                dropped: dropped.clone(),
            },
        );
        let waiter_completion = completion.clone();
        let waiter = tokio::spawn(waiter_completion);

        time::sleep(Duration::from_millis(35)).await;
        let observed = polls.load(Ordering::Relaxed);
        assert!(
            observed <= 16,
            "pending operation was polled {observed} times"
        );

        completion.abort();
        assert!(waiter.await.unwrap().is_err());
        time::timeout(Duration::from_secs(1), bridge.wait_idle())
            .await
            .unwrap();
        assert!(dropped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn dropping_the_driver_cancels_its_bridge_operation() {
        let bridge = AsyncCompletionBridge::new(BridgeConfig::new(1, None)).unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let completion = bridge.submit(
            Completion::new_write(|_| {}),
            CountedPending {
                polls: Arc::new(AtomicUsize::new(0)),
                dropped: dropped.clone(),
            },
        );
        let driver_bridge = bridge.clone();
        let driver = tokio::spawn(async move {
            driver_bridge
                .drive(&MemoryIO::new(), IOCompletions::Single(completion))
                .await
        });
        tokio::task::yield_now().await;
        driver.abort();
        assert!(driver.await.is_err());

        time::timeout(Duration::from_secs(1), bridge.wait_idle())
            .await
            .unwrap();
        assert!(dropped.load(Ordering::Acquire));
    }
}
