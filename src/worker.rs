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
                            // let _ = backend.ack(&queue, &group, &msg_id).await;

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
                                } else if backend.add(&queue, job.clone()).await.is_ok() {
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
                                } else if backend.add(&queue, job.clone()).await.is_ok() {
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
                });
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
