use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::{mpsc, Notify};
use tracing::{debug, error, info};

use crate::config::BufferConfig;
use crate::error::MonkError;
use crate::models::Event;

/// Async handle used to send events into the background buffer.
#[derive(Clone)]
pub(crate) struct BufferHandle {
    tx: mpsc::Sender<Event>,
    flush_signal: Arc<Notify>,
    capacity: usize,
    closed: Arc<AtomicBool>,
}

impl BufferHandle {
    /// Enqueue an event. Returns [`MonkError::BufferFull`] if the channel is at capacity.
    pub async fn send(&self, event: Event) -> crate::error::Result<()> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(MonkError::Validation(
                "buffer closed - client has been shut down".into(),
            ));
        }
        self.tx.try_send(event).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => MonkError::BufferFull {
                capacity: self.capacity,
            },
            mpsc::error::TrySendError::Closed(_) => MonkError::Validation(
                "buffer closed - client has been shut down".into(),
            ),
        })
    }

    /// Signal the background worker to flush immediately.
    pub fn flush_signal(&self) -> &Notify {
        &self.flush_signal
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }
}

/// Background flush task. Reads from `rx`, accumulates events, and flushes
/// via the provided `flush_fn` when the batch is full or the interval elapses.
pub(crate) struct BufferWorker {
    rx: mpsc::Receiver<Event>,
    config: BufferConfig,
    flush_signal: Arc<Notify>,
}

impl BufferWorker {
    /// Spawn the buffer infrastructure. Returns a [`BufferHandle`] for the caller and
    /// a [`tokio::task::JoinHandle`] for the background worker.
    pub fn spawn<F, Fut>(
        config: BufferConfig,
        flush_fn: F,
    ) -> (BufferHandle, tokio::task::JoinHandle<()>)
    where
        F: Fn(Vec<Event>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = crate::error::Result<()>> + Send + 'static,
    {
        let (tx, rx) = mpsc::channel(config.capacity);
        let flush_signal = Arc::new(Notify::new());
        let closed = Arc::new(AtomicBool::new(false));

        let handle = BufferHandle {
            tx,
            flush_signal: Arc::clone(&flush_signal),
            capacity: config.capacity,
            closed,
        };

        let worker = BufferWorker {
            rx,
            config,
            flush_signal,
        };

        let join = tokio::spawn(worker.run(flush_fn));

        (handle, join)
    }

    async fn run<F, Fut>(mut self, flush_fn: F)
    where
        F: Fn(Vec<Event>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = crate::error::Result<()>> + Send + 'static,
    {
        let mut batch: Vec<Event> = Vec::with_capacity(self.config.max_batch_size);
        let flush_interval = self.config.flush_interval;

        loop {
            let should_flush;

            tokio::select! {
                biased;

                // Manual flush signal (from client.flush() or client.close())
                _ = self.flush_signal.notified() => {
                    // Drain any remaining items from the channel before flushing
                    while let Ok(event) = self.rx.try_recv() {
                        batch.push(event);
                    }
                    should_flush = !batch.is_empty();
                }

                // Receive events from channel
                maybe_event = self.rx.recv() => {
                    match maybe_event {
                        Some(event) => {
                            batch.push(event);
                            should_flush = batch.len() >= self.config.max_batch_size;
                        }
                        None => {
                            // Channel closed — flush remaining and exit
                            if !batch.is_empty() {
                                Self::do_flush(&flush_fn, &mut batch).await;
                            }
                            info!("buffer worker shutting down — channel closed");
                            return;
                        }
                    }
                }

                // Periodic interval tick
                _ = tokio::time::sleep(flush_interval) => {
                    should_flush = !batch.is_empty();
                }
            }

            if should_flush {
                Self::do_flush(&flush_fn, &mut batch).await;
            }
        }
    }

    async fn do_flush<F, Fut>(flush_fn: &F, batch: &mut Vec<Event>)
    where
        F: Fn(Vec<Event>) -> Fut,
        Fut: std::future::Future<Output = crate::error::Result<()>>,
    {
        let events: Vec<Event> = batch.drain(..).collect();
        let count = events.len();
        debug!(count, "flushing event buffer");

        if let Err(e) = flush_fn(events).await {
            error!(count, error = %e, "buffer flush failed — events dropped");
        }
    }
}
