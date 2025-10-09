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

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub max_retries: u32,
    pub concurrency: usize,
    pub backoff: Option<Backoff>,
    pub default_job_timeout: Duration,
    pub queue_config: QueueConfig,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            concurrency: 1,
            backoff: None,
            default_job_timeout: Duration::from_secs(30),
            queue_config: QueueConfig::default(),
        }
    }
}

impl WorkerConfig {
    pub fn with_max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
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

    pub fn with_queue_config(mut self, config: QueueConfig) -> Self {
        self.queue_config = config;
        self
    }
}

struct RetryContext<'a> {
    queue: &'a str,
    group: &'a str,
    dlq_name: &'a str,
    msg_id: &'a str,
    config: &'a WorkerConfig,
    reason: &'a str,
}

pub struct Worker<B: QueueBackend> {
    pub queue: String,
    pub group: String,
    pub dlq_name: String,
    pub backend: B,
    pub config: WorkerConfig,
}

impl<B: QueueBackend + Clone + 'static> Worker<B> {
    pub fn new(backend: B, queue: &str) -> Self {
        Worker {
            queue: queue.to_string(),
            group: "rsrmq_group".to_string(),
            dlq_name: format!("{}-dlq", queue),
            backend,
            config: WorkerConfig::default(),
        }
    }

    pub fn with_dlq(mut self, dlq: &str) -> Self {
        self.dlq_name = dlq.to_string();
        self
    }

    pub fn with_config(mut self, config: WorkerConfig) -> Self {
        self.config = config;
        self
    }

    async fn handle_job_retry<Backend: QueueBackend>(
        job: Job,
        backend: &Backend,
        context: RetryContext<'_>,
    ) -> bool {
        // Note: job.increment_attempts() should be called by caller before this function
        // to maintain correct logging behavior
        let mut requeued = false;

        if job.attempts > context.config.max_retries {
            if backend
                .move_to_dlq(context.dlq_name, job.clone())
                .await
                .is_ok()
            {
                requeued = true;
                tracing::error!(
                    job_id = %job.id,
                    max_attempts = context.config.max_retries,
                    dlq = %context.dlq_name,
                    "💀 Job exceeded max retries after {}, moved to DLQ",
                    context.reason
                );
            }
        } else if let Some(backoff) = &context.config.backoff {
            let delay = backoff.compute_delay(job.attempts);
            if backend
                .add_delayed(context.queue, job.clone(), delay)
                .await
                .is_ok()
            {
                requeued = true;
                tracing::info!(
                    job_id = %job.id,
                    retry_delay = ?delay,
                    attempt = job.attempts,
                    "🔄 Job scheduled for retry after {} with backoff delay",
                    context.reason
                );
            }
        } else if backend
            .add_with_config(context.queue, job.clone(), &context.config.queue_config)
            .await
            .is_ok()
        {
            requeued = true;
            tracing::info!(
                job_id = %job.id,
                attempt = job.attempts,
                "🔄 Job scheduled for immediate retry after {}",
                context.reason
            );
        }

        if requeued
            && backend
                .ack(context.queue, context.group, context.msg_id)
                .await
                .is_ok()
        {
            return true;
        }

        tracing::error!(
            job_id = %job.id,
            attempt = job.attempts,
            "❌ Failed to requeue job after {}, keeping it pending",
            context.reason
        );
        false
    }

    pub async fn process<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(Job) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        self.backend.ensure_group(&self.queue, &self.group).await?;
        let consumer = format!("worker-{}", Uuid::new_v4());

        let semaphore = std::sync::Arc::new(Semaphore::new(self.config.concurrency));
        let handler = std::sync::Arc::new(handler);

        loop {
            if let Some((msg_id, job)) = self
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
                let config = self.config.clone();

                let join_handle = tokio::spawn(async move {
                    let _permit = permit;

                    // Make job mutable for increment_attempts when needed
                    let mut job = job;
                    let job_id = job.id.clone(); // Save job ID for logging after potential move

                    // Determine timeout duration: job-level > worker-level
                    let timeout_duration = job.timeout.unwrap_or(config.default_job_timeout);

                    // Execute job with timeout
                    let result = time::timeout(timeout_duration, handler(job.clone())).await;

                    match result {
                        Ok(Ok(_)) => {
                            let _ = backend.ack(&queue, &group, &msg_id).await;

                            tracing::info!(
                                job_id = %job_id,
                                timeout_ms = timeout_duration.as_millis(),
                                "✅ Job processed successfully"
                            );
                        }
                        Ok(Err(e)) => {
                            tracing::warn!(
                                job_id = %job_id,
                                attempt = job.attempts,
                                max_attempts = config.max_retries,
                                error = ?e,
                                "⚠️ Job failed, will retry"
                            );
                            job.increment_attempts();

                            let _ = Self::handle_job_retry(
                                job,
                                &backend,
                                RetryContext {
                                    queue: &queue,
                                    group: &group,
                                    dlq_name: &dlq_name,
                                    msg_id: &msg_id,
                                    config: &config,
                                    reason: "failure",
                                },
                            )
                            .await;
                        }
                        Err(_) => {
                            // Job execution timed out
                            tracing::error!(
                                job_id = %job_id,
                                attempt = job.attempts,
                                timeout_ms = timeout_duration.as_millis(),
                                "⏰ Job execution timed out"
                            );
                            job.increment_attempts();

                            // Handle timeout as a failure - use the retry logic
                            let _ = Self::handle_job_retry(
                                job,
                                &backend,
                                RetryContext {
                                    queue: &queue,
                                    group: &group,
                                    dlq_name: &dlq_name,
                                    msg_id: &msg_id,
                                    config: &config,
                                    reason: "timeout",
                                },
                            )
                            .await;
                        }
                    }

                    if config.queue_config.remove_on_complete {
                        let _ = backend.remove(&queue, &msg_id).await;
                        tracing::debug!(
                            job_id = %job_id,
                            msg_id = %msg_id,
                            "🗑️ Job removed after completion"
                        );
                    }
                });
                drop(join_handle);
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

        async fn add_repeatable(
            &self,
            _queue: &str,
            _job: Job,
            _cron: &str,
            _timezone: Option<&str>,
        ) -> Result<String> {
            Ok("test_repeat_key".to_string())
        }

        async fn remove_repeatable(&self, _queue: &str, _repeat_key: &str) -> Result<bool> {
            Ok(true)
        }

        async fn transfer_repeatable_jobs(&self, _queue: &str) -> Result<usize> {
            Ok(0)
        }

        async fn remove_delayed_job(&self, _queue: &str, _job_id: &str) -> Result<bool> {
            Ok(true)
        }
    }

    #[test]
    fn test_worker_new() {
        let backend = MockWorkerBackend;
        let queue_name = "test-worker-queue";
        let worker = Worker::new(backend, queue_name);
        let worker_config = WorkerConfig::default();

        assert_eq!(worker.queue, queue_name);
        assert_eq!(worker.group, "rsrmq_group");
        assert_eq!(worker.config.max_retries, worker_config.max_retries);
        assert_eq!(worker.dlq_name, format!("{}-dlq", queue_name));
        assert_eq!(worker.config.concurrency, worker_config.concurrency);
        assert_eq!(worker.config.backoff, worker_config.backoff);
        assert_eq!(
            worker.config.default_job_timeout,
            worker_config.default_job_timeout
        );
        assert_eq!(worker.config.queue_config, worker_config.queue_config);
    }

    #[test]
    fn test_worker_with_worker_config() {
        let backend = MockWorkerBackend;
        let worker = Worker::new(backend, "test-queue").with_config(WorkerConfig {
            max_retries: 5,
            concurrency: 1,
            default_job_timeout: Duration::from_secs(30),
            queue_config: QueueConfig::default(),
            backoff: Some(Backoff::Fixed(Duration::from_secs(5))),
        });

        assert_eq!(worker.config.max_retries, 5);
        assert_eq!(worker.config.concurrency, 1);
        assert_eq!(worker.config.default_job_timeout, Duration::from_secs(30));
        assert!(worker.config.backoff.is_some());
        if let Some(worker_backoff) = &worker.config.backoff {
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
        let worker = Worker::new(backend, "test-queue")
            .with_config(WorkerConfig::default().with_backoff(backoff));

        assert!(worker.config.backoff.is_some());
        if let Some(worker_backoff) = &worker.config.backoff {
            assert_eq!(worker_backoff.compute_delay(0), Duration::from_secs(1));
            assert_eq!(worker_backoff.compute_delay(1), Duration::from_secs(2));
            assert_eq!(worker_backoff.compute_delay(2), Duration::from_secs(4));
        }
    }

    #[test]
    fn test_worker_builder_chain() {
        let backend = MockWorkerBackend;
        let backoff = Backoff::Exponential {
            base: Duration::from_millis(100),
            factor: 3,
        };

        let worker = Worker::new(backend, "chained-queue").with_config(
            WorkerConfig::default()
                .with_max_retries(7)
                .with_concurrency(5)
                .with_backoff(backoff)
                .with_job_timeout(Duration::from_secs(45)),
        );

        assert_eq!(worker.queue, "chained-queue");
        assert_eq!(worker.dlq_name, "chained-queue-dlq");
        assert_eq!(worker.config.max_retries, 7);
        assert_eq!(worker.config.concurrency, 5);
        assert!(worker.config.backoff.is_some());
        assert_eq!(worker.config.default_job_timeout, Duration::from_secs(45));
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
