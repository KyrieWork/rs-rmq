use rs_rmq::{
    Job, Queue, Worker, WorkerConfig, backend::redis::RedisBackend, backoff::Backoff,
    scheduler::DelayedJobScheduler,
};
use serde_json::json;
use std::time::Duration;
use tracing;
use tracing_subscriber;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let redis_backend = RedisBackend::new("redis://127.0.0.1/");
    let queue_name = "test-backoff-queue";

    tracing_subscriber::fmt::init();
    let queue = Queue::new(redis_backend.clone(), queue_name);
    queue
        .add(Job::new(
            json!({"task": "send_email", "to": "user@example.com"}),
        ))
        .await?;

    let scheduler =
        DelayedJobScheduler::new(redis_backend.clone(), queue_name, Duration::from_secs(1));
    tokio::spawn(async move {
        scheduler.run().await.unwrap();
    });

    let worker_config = WorkerConfig::default()
        .with_max_retries(2)
        .with_backoff(Backoff::Exponential {
            base: Duration::from_secs(2),
            factor: 2,
        })
        .with_job_timeout(Duration::from_secs(15));
    let worker = Worker::new(redis_backend.clone(), queue_name).with_config(worker_config);
    worker
        .process(|job| async move {
            if job.attempts < 2 {
                tracing::warn!(job_id = %job.id, attempt = job.attempts, "Simulating job failure");
                Err(rs_rmq::core::error::QueueError::Other(
                    "Simulated failure".to_string(),
                ))
            } else {
                tracing::info!(job_id = %job.id, attempt = job.attempts, "Job completed successfully");
                Ok(())
            }
        })
        .await?;

    Ok(())
}
