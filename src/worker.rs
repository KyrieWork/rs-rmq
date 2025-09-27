use crate::QueueConfig;
use crate::backend::QueueBackend;
use crate::backoff::Backoff;
use crate::core::error::Result;
use crate::job::Job;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time;
use tracing;
use uuid::Uuid;

pub struct Worker<B: QueueBackend> {
    pub queue: String,
    pub group: String,
    pub backend: B,
    pub max_retries: u32,
    pub dlq_name: String,
    pub concurrency: usize,
    pub backoff: Option<Backoff>,
    pub default_job_timeout: Duration,
    pub config: QueueConfig,
}

impl<B: QueueBackend + Clone + 'static> Worker<B> {
    pub fn new(backend: B, queue: &str) -> Self {
        Worker {
            queue: queue.to_string(),
            group: "rsrmq_group".to_string(),
            backend,
            max_retries: 3,
            dlq_name: format!("{}-dlq", queue),
            concurrency: 1,
            backoff: None,
            default_job_timeout: Duration::from_secs(30),
            config: QueueConfig::default(),
        }
    }

    pub fn with_max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    pub fn with_dlq(mut self, dlq: &str) -> Self {
        self.dlq_name = dlq.to_string();
        self
    }

    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    pub fn with_backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = Some(backoff);
        self
    }

    pub fn with_job_timeout(mut self, timeout: Duration) -> Self {
        self.default_job_timeout = timeout;
        self
    }

    pub fn with_config(mut self, config: QueueConfig) -> Self {
        self.config = config;
        self
    }

    pub async fn process<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(Job) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.backend.ensure_group(&self.queue, &self.group).await?;
        let consumer = format!("worker-{}", Uuid::new_v4());

        let semaphore = std::sync::Arc::new(Semaphore::new(self.concurrency));
        let handler = std::sync::Arc::new(handler);

        loop {
            if let Some((msg_id, mut job)) = self
                .backend
                .fetch(self.queue.as_str(), self.group.as_str(), consumer.as_str())
                .await?
            {
                let permit = semaphore.clone().acquire_owned().await.unwrap();
                let backend = self.backend.clone();
                let group = self.group.clone();
                let queue = self.queue.clone();
                let dlq_name = self.dlq_name.clone();
                let handler = handler.clone();
                let max_retries = self.max_retries;
                let backoff = self.backoff.clone();
                let default_job_timeout = self.default_job_timeout;
                let config = self.config.clone();

                let _ = tokio::spawn(async move {
                    let _permit = permit;

                    // Determine timeout duration: job-level > worker-level
                    let timeout_duration = job.timeout.unwrap_or(default_job_timeout);

                    // Execute job with timeout
                    let result = time::timeout(timeout_duration, handler(job.clone())).await;

                    match result {
                        Ok(Ok(_)) => {
                            let _ = backend.ack(&queue, &group, &msg_id).await;

                            tracing::info!(
                                job_id = %job.id,
                                timeout_ms = timeout_duration.as_millis(),
                                "✅ Job processed successfully"
                            );
                        }
                        Ok(Err(e)) => {
                            tracing::warn!(
                                job_id = %job.id,
                                attempt = job.attempts,
                                max_attempts = max_retries,
                                error = ?e,
                                "⚠️ Job failed, will retry"
                            );
                            job.increment_attempts();
                            let mut requeued = false;

                            if job.attempts > max_retries {
                                let _ = backend.move_to_dlq(&dlq_name, job.clone()).await;
                                requeued = true;
                                tracing::error!(job_id = %job.id, max_attempts = max_retries, dlq = %dlq_name, "💀 Job exceeded max retries, moved to DLQ");
                            } else {
                                if let Some(backoff) = &backoff {
                                    let delay = backoff.compute_delay(job.attempts);
                                    if backend
                                        .add_delayed(&queue, job.clone(), delay)
                                        .await
                                        .is_ok()
                                    {
                                        requeued = true;
                                        tracing::info!(
                                            job_id = %job.id,
                                            retry_delay = ?delay,
                                            attempt = job.attempts,
                                            "🔄 Job scheduled for retry with backoff delay"
                                        );
                                    }
                                } else if backend
                                    .add_with_config(&queue, job.clone(), &config)
                                    .await
                                    .is_ok()
                                {
                                    requeued = true;
                                    tracing::info!(
                                        job_id = %job.id,
                                        attempt = job.attempts,
                                        "🔄 Job scheduled for immediate retry"
                                    );
                                }
                            }

                            if requeued {
                                let _ = backend.ack(&queue, &group, &msg_id).await;
                            } else {
                                tracing::error!(
                                    job_id = %job.id,
                                    attempt = job.attempts,
                                    "❌ Failed to requeue job, keeping it pending"
                                );
                            }
                        }
                        Err(_) => {
                            // Job execution timed out
                            tracing::error!(
                                job_id = %job.id,
                                attempt = job.attempts,
                                timeout_ms = timeout_duration.as_millis(),
                                "⏰ Job execution timed out"
                            );

                            // Handle timeout as a failure - reuse the retry logic
                            job.increment_attempts();
                            let mut requeued = false;

                            if job.attempts > max_retries {
                                let _ = backend.move_to_dlq(&dlq_name, job.clone()).await;
                                requeued = true;
                                tracing::error!(job_id = %job.id, max_attempts = max_retries, dlq = %dlq_name, "💀 Job exceeded max retries after timeout, moved to DLQ");
                            } else {
                                if let Some(backoff) = &backoff {
                                    let delay = backoff.compute_delay(job.attempts);
                                    if backend
                                        .add_delayed(&queue, job.clone(), delay)
                                        .await
                                        .is_ok()
                                    {
                                        requeued = true;
                                        tracing::info!(
                                            job_id = %job.id,
                                            retry_delay = ?delay,
                                            attempt = job.attempts,
                                            "🔄 Job scheduled for retry after timeout with backoff delay"
                                        );
                                    }
                                } else if backend
                                    .add_with_config(&queue, job.clone(), &config)
                                    .await
                                    .is_ok()
                                {
                                    requeued = true;
                                    tracing::info!(
                                        job_id = %job.id,
                                        attempt = job.attempts,
                                        "🔄 Job scheduled for immediate retry after timeout"
                                    );
                                }
                            }

                            if requeued {
                                let _ = backend.ack(&queue, &group, &msg_id).await;
                            } else {
                                tracing::error!(
                                    job_id = %job.id,
                                    attempt = job.attempts,
                                    "❌ Failed to requeue timed-out job, keeping it pending"
                                );
                            }
                        }
                    }

                    if config.remove_on_complete {
                        let _ = backend.remove(&queue, &msg_id).await;
                        tracing::debug!(
                            job_id = %job.id,
                            msg_id = %msg_id,
                            "🗑️ Job removed after completion"
                        );
                    }
                });
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::QueueBackend;
    use crate::core::error::Result;
    use crate::job::Job;
    use async_trait::async_trait;
    use std::time::Duration;

    // Mock backend for Worker unit tests
    #[derive(Clone)]
    struct MockWorkerBackend;

    #[async_trait]
    impl QueueBackend for MockWorkerBackend {
        async fn add(&self, _queue: &str, _job: Job) -> Result<()> {
            Ok(())
        }

        async fn add_delayed(&self, _queue: &str, _job: Job, _delay: Duration) -> Result<()> {
            Ok(())
        }

        async fn add_with_config(
            &self,
            _queue: &str,
            _job: Job,
            _config: &QueueConfig,
        ) -> Result<()> {
            Ok(())
        }

        async fn transfer_due_jobs(&self, _queue: &str) -> Result<usize> {
            Ok(0)
        }

        async fn ensure_group(&self, _queue: &str, _group: &str) -> Result<()> {
            Ok(())
        }

        async fn fetch(
            &self,
            _queue: &str,
            _group: &str,
            _consumer: &str,
        ) -> Result<Option<(String, Job)>> {
            Ok(None)
        }

        async fn ack(&self, _queue: &str, _group: &str, _msg_id: &str) -> Result<()> {
            Ok(())
        }

        async fn remove(&self, _queue: &str, _msg_id: &str) -> Result<()> {
            Ok(())
        }

        async fn move_to_dlq(&self, _dlq: &str, _job: Job) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_worker_new() {
        let backend = MockWorkerBackend;
        let queue_name = "test-worker-queue";
        let worker = Worker::new(backend, queue_name);

        assert_eq!(worker.queue, queue_name);
        assert_eq!(worker.group, "rsrmq_group");
        assert_eq!(worker.max_retries, 3);
        assert_eq!(worker.dlq_name, format!("{}-dlq", queue_name));
        assert_eq!(worker.concurrency, 1);
        assert!(worker.backoff.is_none());
        assert_eq!(worker.default_job_timeout, Duration::from_secs(30));
    }

    #[test]
    fn test_worker_with_max_retries() {
        let backend = MockWorkerBackend;
        let worker = Worker::new(backend, "test-queue").with_max_retries(5);

        assert_eq!(worker.max_retries, 5);
    }

    #[test]
    fn test_worker_with_dlq() {
        let backend = MockWorkerBackend;
        let custom_dlq = "custom-dead-letter-queue";
        let worker = Worker::new(backend, "test-queue").with_dlq(custom_dlq);

        assert_eq!(worker.dlq_name, custom_dlq);
    }

    #[test]
    fn test_worker_with_concurrency() {
        let backend = MockWorkerBackend;
        let worker = Worker::new(backend, "test-queue").with_concurrency(10);

        assert_eq!(worker.concurrency, 10);
    }

    #[test]
    fn test_worker_with_backoff() {
        let backend = MockWorkerBackend;
        let backoff = Backoff::Fixed(Duration::from_secs(5));
        let worker = Worker::new(backend, "test-queue").with_backoff(backoff.clone());

        assert!(worker.backoff.is_some());
        if let Some(worker_backoff) = &worker.backoff {
            // Test the backoff behavior
            assert_eq!(worker_backoff.compute_delay(1), Duration::from_secs(5));
            assert_eq!(worker_backoff.compute_delay(3), Duration::from_secs(5));
        }
    }

    #[test]
    fn test_worker_with_exponential_backoff() {
        let backend = MockWorkerBackend;
        let backoff = Backoff::Exponential {
            base: Duration::from_secs(1),
            factor: 2,
        };
        let worker = Worker::new(backend, "test-queue").with_backoff(backoff);

        assert!(worker.backoff.is_some());
        if let Some(worker_backoff) = &worker.backoff {
            assert_eq!(worker_backoff.compute_delay(0), Duration::from_secs(1));
            assert_eq!(worker_backoff.compute_delay(1), Duration::from_secs(2));
            assert_eq!(worker_backoff.compute_delay(2), Duration::from_secs(4));
        }
    }

    #[test]
    fn test_worker_with_job_timeout() {
        let backend = MockWorkerBackend;
        let timeout = Duration::from_secs(60);
        let worker = Worker::new(backend, "test-queue").with_job_timeout(timeout);

        assert_eq!(worker.default_job_timeout, timeout);
    }

    #[test]
    fn test_worker_builder_chain() {
        let backend = MockWorkerBackend;
        let backoff = Backoff::Exponential {
            base: Duration::from_millis(100),
            factor: 3,
        };

        let worker = Worker::new(backend, "chained-queue")
            .with_max_retries(7)
            .with_dlq("custom-dlq")
            .with_concurrency(5)
            .with_backoff(backoff)
            .with_job_timeout(Duration::from_secs(45));

        assert_eq!(worker.queue, "chained-queue");
        assert_eq!(worker.max_retries, 7);
        assert_eq!(worker.dlq_name, "custom-dlq");
        assert_eq!(worker.concurrency, 5);
        assert!(worker.backoff.is_some());
        assert_eq!(worker.default_job_timeout, Duration::from_secs(45));
    }

    #[test]
    fn test_worker_default_group_name() {
        let backend = MockWorkerBackend;
        let worker = Worker::new(backend, "test-queue");

        assert_eq!(worker.group, "rsrmq_group");
    }

    #[test]
    fn test_worker_default_dlq_naming() {
        let backend = MockWorkerBackend;

        let worker1 = Worker::new(backend.clone(), "emails");
        assert_eq!(worker1.dlq_name, "emails-dlq");

        let worker2 = Worker::new(backend.clone(), "orders");
        assert_eq!(worker2.dlq_name, "orders-dlq");

        let worker3 = Worker::new(backend, "notifications");
        assert_eq!(worker3.dlq_name, "notifications-dlq");
    }

    #[test]
    fn test_worker_extreme_configurations() {
        let backend = MockWorkerBackend;

        // Test zero retries and high concurrency
        let worker = Worker::new(backend, "test-queue")
            .with_max_retries(0)
            .with_concurrency(100);

        assert_eq!(worker.max_retries, 0);
        assert_eq!(worker.concurrency, 100);
    }

    #[test]
    fn test_worker_timeout_extremes() {
        let backend = MockWorkerBackend;

        // Test very short timeout
        let short_worker =
            Worker::new(backend.clone(), "test-queue").with_job_timeout(Duration::from_millis(100));
        assert_eq!(short_worker.default_job_timeout, Duration::from_millis(100));

        // Test very long timeout
        let long_worker =
            Worker::new(backend, "test-queue").with_job_timeout(Duration::from_secs(3600));
        assert_eq!(long_worker.default_job_timeout, Duration::from_secs(3600));
    }

    #[test]
    fn test_worker_clone_backend() {
        let backend = MockWorkerBackend;

        // Test that we can create multiple workers with the same backend
        let worker1 = Worker::new(backend.clone(), "queue1");
        let worker2 = Worker::new(backend.clone(), "queue2");

        assert_eq!(worker1.queue, "queue1");
        assert_eq!(worker2.queue, "queue2");
        assert_ne!(worker1.dlq_name, worker2.dlq_name);
    }
}
