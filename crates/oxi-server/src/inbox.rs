//! Bounded admission and group commits. The in-memory channel is never an acknowledgment.
use crate::apm::AlertNotifier;
use oxi_catalog::{IngestResult, Store, serialized_size};
use serde_json::Value;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

#[derive(Clone)]
pub struct IngestConfig {
    /// Logical pending payload bytes, not a bound on total SQLite/WAL disk usage.
    pub max_pending_bytes: u64,
    /// Delay between indexing batches; catch-up skips this delay after nonempty batches.
    pub index_delay: Duration,
    /// Logical payload budget per indexing transaction. An oversized first receipt
    /// is processed alone for forward progress; this is not a total memory bound.
    pub index_batch_bytes: usize,
    /// Immediately schedule another bounded batch after making indexing progress.
    /// Each batch still yields to queued receipts; empty/error results wait normally.
    pub index_catch_up: bool,
}
impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_pending_bytes: 256 * 1024 * 1024,
            index_delay: Duration::from_millis(10),
            index_batch_bytes: oxi_catalog::MAX_INDEX_BATCH_BYTES,
            index_catch_up: false,
        }
    }
}

fn index_wait(config: &IngestConfig, indexed: Result<usize, ()>) -> Duration {
    match indexed {
        Ok(count) if count > 0 && config.index_catch_up => Duration::ZERO,
        Ok(_) => config.index_delay,
        Err(()) => Duration::from_millis(250).max(config.index_delay),
    }
}
#[derive(Debug)]
pub enum Failure {
    Capacity,
    Storage,
}
struct Work {
    project_id: i64,
    events: Vec<Value>,
    reply: oneshot::Sender<Result<IngestResult, Failure>>,
    _memory: OwnedSemaphorePermit,
}
struct Inner {
    sender: Option<mpsc::SyncSender<Work>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    memory: Arc<Semaphore>,
    alive: Arc<AtomicBool>,
    indexing_errors: Arc<AtomicU64>,
}
impl Drop for Inner {
    fn drop(&mut self) {
        self.sender.take();
        if let Ok(thread) = self.thread.get_mut()
            && let Some(thread) = thread.take()
        {
            let _ = thread.join();
        }
    }
}
#[derive(Clone)]
pub struct Inbox(Arc<Inner>);
impl Inbox {
    #[cfg(test)]
    pub fn start(store: Store, config: IngestConfig) -> anyhow::Result<Self> {
        Self::start_with_notifier(store, config, None)
    }

    pub fn start_with_notifier(
        store: Store,
        config: IngestConfig,
        notifier: Option<AlertNotifier>,
    ) -> anyhow::Result<Self> {
        Self::start_inner(
            store,
            config,
            notifier,
            #[cfg(test)]
            None,
        )
    }

    fn start_inner(
        mut store: Store,
        config: IngestConfig,
        notifier: Option<AlertNotifier>,
        #[cfg(test)] after_index: Option<Box<dyn Fn(usize) + Send>>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.max_pending_bytes > 0,
            "queue capacity must be positive"
        );
        anyhow::ensure!(
            (Duration::from_millis(1)..=Duration::from_secs(60)).contains(&config.index_delay),
            "index delay must be between 1ms and 60s"
        );
        anyhow::ensure!(
            (1..=oxi_catalog::MAX_INDEX_BATCH_BYTES).contains(&config.index_batch_bytes),
            "index batch bytes must be between 1 and {}",
            oxi_catalog::MAX_INDEX_BATCH_BYTES
        );
        let (sender, receiver) = mpsc::sync_channel::<Work>(128);
        let alive = Arc::new(AtomicBool::new(true));
        let indexing_errors = Arc::new(AtomicU64::new(0));
        let live = alive.clone();
        let errors = indexing_errors.clone();
        let thread = std::thread::Builder::new()
            .name("durable-inbox".into())
            .spawn(move || {
                struct Exit(Arc<AtomicBool>);
                impl Drop for Exit {
                    fn drop(&mut self) {
                        self.0.store(false, Ordering::Relaxed);
                    }
                }
                let _exit = Exit(live);
                let mut next_index = Instant::now() + config.index_delay;
                loop {
                    let mut work = Vec::new();
                    let mut closed = false;
                    let wait = next_index
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(10));
                    match receiver.recv_timeout(wait) {
                        Ok(first) => {
                            work.push(first);
                            // Commit a full backlog immediately; only partial batches wait
                            // briefly to amortize fsync. No fixed sleep under saturation.
                            for pass in 0..2 {
                                if pass == 1 {
                                    std::thread::sleep(Duration::from_millis(2));
                                }
                                while work.len() < 64 {
                                    match receiver.try_recv() {
                                        Ok(item) => work.push(item),
                                        Err(mpsc::TryRecvError::Empty) => break,
                                        Err(mpsc::TryRecvError::Disconnected) => {
                                            closed = true;
                                            break;
                                        }
                                    }
                                }
                                if work.len() == 64 || closed {
                                    break;
                                }
                            }
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                        Err(mpsc::RecvTimeoutError::Disconnected) => closed = true,
                    }
                    if !work.is_empty() {
                        let batches = work
                            .iter_mut()
                            .map(|w| (w.project_id, std::mem::take(&mut w.events)))
                            .collect();
                        match store.enqueue_project_batches(batches, config.max_pending_bytes) {
                            Ok(results) => {
                                for (item, result) in work.into_iter().zip(results) {
                                    let _ = item.reply.send(result.map_err(|_| Failure::Capacity));
                                }
                            }
                            Err(error) => {
                                eprintln!("durable inbox commit failed: {error}");
                                for item in work {
                                    let _ = item.reply.send(Err(Failure::Storage));
                                }
                            }
                        }
                    }
                    if closed {
                        break;
                    } // Unindexed acknowledged data stays durable for next startup.
                    if Instant::now() >= next_index {
                        match store.drain_pending_with_alerts(256, config.index_batch_bytes) {
                            Ok((count, alerts)) => {
                                if let Some(ref n) = notifier
                                    && !alerts.is_empty()
                                {
                                    n.notify_all(alerts);
                                }
                                next_index = Instant::now() + index_wait(&config, Ok(count));
                                #[cfg(test)]
                                if let Some(after_index) = &after_index {
                                    after_index(count);
                                }
                            }
                            Err(error) => {
                                errors.fetch_add(1, Ordering::Relaxed);
                                eprintln!(
                                    "inbox indexing failed; retaining pending events: {error}"
                                );
                                next_index = Instant::now() + index_wait(&config, Err(()));
                            }
                        }
                    }
                }
            })?;
        Ok(Self(Arc::new(Inner {
            sender: Some(sender),
            thread: Mutex::new(Some(thread)),
            memory: Arc::new(Semaphore::new(16 * 1024 * 1024)),
            alive,
            indexing_errors,
        })))
    }
    #[cfg(test)]
    pub async fn enqueue(&self, events: Vec<Value>) -> Result<IngestResult, Failure> {
        self.enqueue_project(1, events).await
    }
    pub async fn enqueue_project(
        &self,
        project_id: i64,
        events: Vec<Value>,
    ) -> Result<IngestResult, Failure> {
        let size = events.iter().try_fold(0usize, |total, event| {
            total
                .checked_add(serialized_size(event).map_err(|_| Failure::Capacity)?)
                .ok_or(Failure::Capacity)
        })?;
        let size = u32::try_from(size.max(1)).map_err(|_| Failure::Capacity)?;
        let memory = self
            .0
            .memory
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| Failure::Capacity)?;
        let (reply, response) = oneshot::channel();
        self.0
            .sender
            .as_ref()
            .unwrap()
            .try_send(Work {
                project_id,
                events,
                reply,
                _memory: memory,
            })
            .map_err(|_| Failure::Capacity)?;
        response.await.map_err(|_| Failure::Storage)?
    }
    pub fn alive(&self) -> bool {
        self.0.alive.load(Ordering::Relaxed)
    }
    pub fn indexing_errors(&self) -> u64 {
        self.0.indexing_errors.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn catch_up_scheduler_waits_when_empty_or_failed_and_defaults_to_fixed_delay() {
        let mut config = IngestConfig::default();
        assert!(!config.index_catch_up);
        assert_eq!(index_wait(&config, Ok(1)), config.index_delay);
        config.index_catch_up = true;
        assert_eq!(index_wait(&config, Ok(1)), Duration::ZERO);
        assert_eq!(index_wait(&config, Ok(256)), Duration::ZERO);
        assert_eq!(index_wait(&config, Ok(0)), config.index_delay);
        assert_eq!(index_wait(&config, Err(())), Duration::from_millis(250));
        config.index_delay = Duration::from_secs(60);
        assert_eq!(index_wait(&config, Ok(1)), Duration::ZERO);
        assert_eq!(index_wait(&config, Ok(0)), Duration::from_secs(60));
        assert_eq!(index_wait(&config, Err(())), Duration::from_secs(60));
    }

    #[tokio::test]
    async fn catch_up_replays_backlog_and_services_receipts_between_index_batches() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        store
            .enqueue_batches(
                vec![
                    (1..=16)
                        .map(|n| json!({"event_id":format!("{n:032x}"),"message":"backlog"}))
                        .collect(),
                ],
                4096,
            )
            .unwrap();
        let (indexed, mut observations) = tokio::sync::mpsc::unbounded_channel();
        let (resume, paused) = mpsc::channel();
        let inbox = Inbox::start_inner(
            store,
            IngestConfig {
                index_catch_up: true,
                index_delay: Duration::from_secs(1),
                index_batch_bytes: 1,
                ..IngestConfig::default()
            },
            None,
            Some(Box::new(move |count| {
                indexed.send(count).unwrap();
                // The test controls the first two callbacks, then disconnects to unblock all others.
                if count > 0 {
                    let _ = paused.recv_timeout(Duration::from_secs(5));
                }
            })),
        )
        .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), observations.recv())
                .await
                .unwrap(),
            Some(1)
        );
        // Queue a receipt directly while the writer is paused after its first batch.
        let (reply, mut acknowledged) = oneshot::channel();
        let memory = inbox.0.memory.clone().acquire_owned().await.unwrap();
        inbox
            .0
            .sender
            .as_ref()
            .unwrap()
            .send(Work {
                project_id: 1,
                events: vec![json!({"event_id":format!("{:032x}",17),"message":"during catch-up"})],
                reply,
                _memory: memory,
            })
            .unwrap();
        resume.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), observations.recv())
                .await
                .unwrap(),
            Some(1)
        );
        // The next index callback can only run after servicing the waiting receipt.
        assert_eq!(acknowledged.try_recv().unwrap().unwrap().accepted, 1);
        drop(resume); // Further callbacks do not wait; drain the remaining 15 receipts.
        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..15 {
                assert_eq!(observations.recv().await, Some(1));
            }
        })
        .await
        .unwrap();
        let reader = Store::open(dir.path()).unwrap();
        assert_eq!(reader.queue_stats().unwrap()["pending_events"], 0);
        assert_eq!(reader.queue_stats().unwrap()["indexed_events"], 17);
        assert_eq!(inbox.indexing_errors(), 0);
        drop(inbox);
    }

    #[tokio::test]
    async fn admission_counts_exact_encoded_bytes_across_events() {
        let dir = tempfile::tempdir().unwrap();
        let inbox =
            Inbox::start(Store::open(dir.path()).unwrap(), IngestConfig::default()).unwrap();
        let events = vec![
            json!({"message": "中文🦀\n\t\\\"", "value": u64::MAX}),
            json!({"message": "another", "nested": [null, true, -1.25]}),
        ];
        let bytes: usize = events.iter().map(|event| event.to_string().len()).sum();
        let held = inbox
            .0
            .memory
            .try_acquire_many((16 * 1024 * 1024 - bytes + 1) as u32)
            .unwrap();
        assert!(matches!(
            inbox.enqueue(events.clone()).await,
            Err(Failure::Capacity)
        ));
        drop(held);
        let _held = inbox
            .0
            .memory
            .try_acquire_many((16 * 1024 * 1024 - bytes) as u32)
            .unwrap();
        assert_eq!(inbox.enqueue(events).await.unwrap().accepted, 2);
    }

    #[test]
    fn rejects_zero_or_unbounded_library_index_intervals() {
        let dir = tempfile::tempdir().unwrap();
        for delay in [Duration::ZERO, Duration::MAX] {
            assert!(
                Inbox::start(
                    Store::open(dir.path()).unwrap(),
                    IngestConfig {
                        index_delay: delay,
                        ..IngestConfig::default()
                    }
                )
                .is_err()
            );
        }
    }
    #[test]
    fn rejects_invalid_library_index_byte_budget_before_starting_writer() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(IngestConfig::default().index_batch_bytes, 4 * 1024 * 1024);
        for bytes in [0, oxi_catalog::MAX_INDEX_BATCH_BYTES + 1, usize::MAX] {
            let error = Inbox::start(
                Store::open(dir.path()).unwrap(),
                IngestConfig {
                    index_batch_bytes: bytes,
                    ..IngestConfig::default()
                },
            )
            .err()
            .unwrap();
            assert!(error.to_string().contains("index batch bytes"));
        }
    }
    #[tokio::test]
    async fn admission_is_durable_bounded_and_recovers_after_invalid_work() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = Inbox::start(
            Store::open(dir.path()).unwrap(),
            IngestConfig {
                max_pending_bytes: 300,
                index_delay: Duration::from_secs(60),
                ..IngestConfig::default()
            },
        )
        .unwrap();
        assert!(matches!(
            inbox.enqueue(vec![json!({"event_id":"invalid"})]).await,
            Err(Failure::Storage)
        ));
        let event = json!({"event_id":"11111111111141118111111111111111","message":"recover"});
        assert_eq!(
            inbox.enqueue(vec![event.clone()]).await.unwrap().accepted,
            1
        );
        assert_eq!(inbox.enqueue(vec![event]).await.unwrap().duplicates, 1);
        assert!(matches!(
            inbox
                .enqueue(vec![json!({"message":"x".repeat(400)})])
                .await,
            Err(Failure::Capacity)
        ));
        drop(inbox);
        let mut store = Store::open(dir.path()).unwrap();
        assert_eq!(store.queue_stats().unwrap()["pending_events"], 1);
        assert_eq!(store.drain_pending(10).unwrap(), 1);
        assert!(
            store
                .event("11111111111141118111111111111111")
                .unwrap()
                .is_some()
        );
    }
    #[tokio::test]
    async fn cancelled_receipt_still_commits_and_shutdown_finishes_admitted_work() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = Inbox::start(
            Store::open(dir.path()).unwrap(),
            IngestConfig {
                index_delay: Duration::from_secs(60),
                ..IngestConfig::default()
            },
        )
        .unwrap();
        // Simulate a disconnected HTTP caller after admission but before receipt.
        let (reply, response) = oneshot::channel();
        drop(response);
        let memory = inbox.0.memory.clone().acquire_owned().await.unwrap();
        inbox
            .0
            .sender
            .as_ref()
            .unwrap()
            .try_send(Work {
                project_id: 1,
                events: vec![
                    json!({"event_id":"22222222222242228222222222222222","message":"client gone"}),
                ],
                reply,
                _memory: memory,
            })
            .unwrap();
        drop(inbox); // Joins writer after remaining admitted channel work commits.
        let mut store = Store::open(dir.path()).unwrap();
        assert_eq!(store.queue_stats().unwrap()["pending_events"], 1);
        let results = store
            .enqueue_batches(
                vec![vec![json!({"event_id":"22222222222242228222222222222222"})]],
                10000,
            )
            .unwrap();
        assert_eq!(results[0].as_ref().unwrap().duplicates, 1);
    }
    #[tokio::test]
    async fn exhausted_memory_admission_never_acknowledges() {
        let dir = tempfile::tempdir().unwrap();
        let inbox =
            Inbox::start(Store::open(dir.path()).unwrap(), IngestConfig::default()).unwrap();
        let _all = inbox
            .0
            .memory
            .clone()
            .acquire_many_owned(16 * 1024 * 1024)
            .await
            .unwrap();
        assert!(matches!(
            inbox.enqueue(vec![json!({"message":"full"})]).await,
            Err(Failure::Capacity)
        ));
        assert_eq!(
            Store::open(dir.path()).unwrap().queue_stats().unwrap()["pending_events"],
            0
        );
    }
    #[tokio::test]
    async fn failed_indexing_retains_receipts_and_recovers_without_double_counting() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let control = rusqlite::Connection::open(dir.path().join("oxiscope.sqlite")).unwrap();
        control.busy_timeout(Duration::from_secs(5)).unwrap();
        control.execute_batch("CREATE TRIGGER inject_failure BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'injected index failure'); END;").unwrap();
        let inbox = Inbox::start(
            store,
            IngestConfig {
                index_delay: Duration::from_millis(1),
                ..IngestConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            inbox
                .enqueue(vec![json!({"message":"same"})])
                .await
                .unwrap()
                .accepted,
            1
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while inbox.indexing_errors() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            inbox
                .enqueue(vec![json!({"message":"same"})])
                .await
                .unwrap()
                .accepted,
            1
        );
        let reader = Store::open(dir.path()).unwrap();
        assert_eq!(reader.queue_stats().unwrap()["pending_events"], 2);
        assert_eq!(reader.queue_stats().unwrap()["indexed_events"], 0);
        control
            .execute_batch("DROP TRIGGER inject_failure;")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while reader.queue_stats().unwrap()["pending_events"] != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(reader.queue_stats().unwrap()["indexed_events"], 2);
        assert_eq!(reader.issues(10, 0).unwrap()["items"][0]["count"], 2);
    }
    #[tokio::test]
    async fn cancelled_http_wait_during_locked_commit_can_retry_same_id() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = Inbox::start(
            Store::open(dir.path()).unwrap(),
            IngestConfig {
                index_delay: Duration::from_secs(60),
                ..IngestConfig::default()
            },
        )
        .unwrap();
        let control = rusqlite::Connection::open(dir.path().join("oxiscope.sqlite")).unwrap();
        control.execute_batch("BEGIN IMMEDIATE;").unwrap();
        let event =
            json!({"event_id":"33333333333343338333333333333333","message":"response lost"});
        let pending = inbox.clone();
        let payload = event.clone();
        let task = tokio::spawn(async move { pending.enqueue(vec![payload]).await });
        tokio::time::timeout(Duration::from_secs(3), async {
            while inbox.0.memory.available_permits() == 16 * 1024 * 1024 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!task.is_finished());
        task.abort();
        let _ = task.await;
        control.execute_batch("ROLLBACK;").unwrap();
        let result = inbox.enqueue(vec![event]).await.unwrap();
        assert_eq!(result.accepted, 0);
        assert_eq!(result.duplicates, 1);
        tokio::time::timeout(Duration::from_secs(3), async {
            while inbox.0.memory.available_permits() != 16 * 1024 * 1024 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(inbox.0.memory.available_permits(), 16 * 1024 * 1024);
    }
}
