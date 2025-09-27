use rs_rmq::{Job, Queue, Worker, WorkerConfig, backend::redis::RedisBackend};
use serde_json::json;
use tracing;
use tracing_subscriber;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let redis_backend = RedisBackend::new("redis://127.0.0.1/");
    let queue_name = "test-queue";

    tracing_subscriber::fmt::init();
    let queue = Queue::new(redis_backend.clone(), queue_name);
    queue
        .add(Job::new(
            json!({"task": "send_email", "to": "user@example.com"}),
        ))
        .await?;
    let worker_config = WorkerConfig::default().with_max_retries(2);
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
