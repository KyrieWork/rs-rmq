use crate::backend::QueueBackend;
use crate::core::error::Result;
use std::sync::Arc;
use std::time::Duration;
use tracing;

pub struct DelayedJobScheduler<B: QueueBackend + Send + Sync + 'static> {
    backend: Arc<B>,
    queue: String,
    interval: Duration,
}

impl<B: QueueBackend + Send + Sync + 'static> DelayedJobScheduler<B> {
    pub fn new(backend: B, queue: &str, interval: Duration) -> Self {
        Self {
            backend: Arc::new(backend),
            queue: queue.to_string(),
            interval,
        }
    }

    pub async fn run(&self) -> Result<()> {
        loop {
            let moved = self.backend.transfer_due_jobs(&self.queue).await?;
            if moved > 0 {
                tracing::info!(jobs_moved = moved, queue = %self.queue, "⏰ Moved delayed jobs to queue");
            }
            tokio::time::sleep(self.interval).await;
        }
    }
}
