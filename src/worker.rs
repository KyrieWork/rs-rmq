use crate::backend::QueueBackend;
use crate::backoff::Backoff;
use crate::core::error::Result;
use crate::job::Job;
use uuid::Uuid;

pub struct Worker<B: QueueBackend> {
    pub queue: String,
    pub group: String,
    pub backend: B,
    pub max_retries: u32,
    pub dlq_name: String,
    pub backoff: Option<Backoff>,
}

impl<B: QueueBackend> Worker<B> {
    pub fn new(backend: B, queue: &str) -> Self {
        Worker {
            queue: queue.to_string(),
            group: "rsrmq_group".to_string(),
            backend,
            max_retries: 3,
            dlq_name: format!("{}-dlq", queue),
            backoff: None,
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

    pub fn with_backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = Some(backoff);
        self
    }

    pub async fn process<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(Job) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.backend.ensure_group(&self.queue, &self.group).await?;
        let consumer = format!("worker-{}", Uuid::new_v4());

        loop {
            if let Some((msg_id, mut job)) = self
                .backend
                .fetch(self.queue.as_str(), self.group.as_str(), consumer.as_str())
                .await?
            {
                match handler(job.clone()).await {
                    Ok(_) => {
                        self.backend
                            .ack(self.queue.as_str(), self.group.as_str(), msg_id.as_str())
                            .await?;
                        println!("✅ Job [{}] processed successfully", job.id);
                    }
                    Err(e) => {
                        println!(
                            "⚠️ Job failed (attempt {}/{}) -> {:?}",
                            job.attempts, self.max_retries, e
                        );
                        job.increment_attempts();
                        self.backend.ack(&self.queue, &self.group, &msg_id).await?;

                        if job.attempts > self.max_retries {
                            self.backend
                                .move_to_dlq(&self.dlq_name, job.clone())
                                .await?;
                            println!("💀 Job [{}] exceeded max retries, moving to DLQ", job.id);
                        } else {
                            if let Some(backoff) = &self.backoff {
                                let delay = backoff.compute_delay(job.attempts);
                                self.backend
                                    .add_delayed(&self.queue, job.clone(), delay)
                                    .await?;
                                println!(
                                    "🔄 Retrying job [{}] after {:?}, attempt {}",
                                    job.id, delay, job.attempts
                                );
                            } else {
                                self.backend.add(&self.queue, job.clone()).await?;
                                println!("🔄 Retrying job [{}], attempt {}", job.id, job.attempts);
                            }
                        }
                    }
                }
            }
        }
    }
}
