use rs_rmq::{Job, Queue, Worker, backend::redis::RedisBackend};
use serde_json::json;
use tracing_subscriber;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let queue = Queue::new("redis://127.0.0.1/", "test-queue");
    queue
        .add(Job::new(
            json!({"task": "send_email", "to": "user@example.com"}),
        ))
        .await?;

    let worker =
        Worker::new(RedisBackend::new("redis://127.0.0.1/"), "test-queue").with_max_retries(2);
    worker
        .process(|job| async move {
            if job.attempts < 2 {
                println!("Failing job attempt {} -> {:?}", job.attempts, job);
                Err(rs_rmq::core::error::QueueError::Other(
                    "Simulated failure".to_string(),
                ))
            } else {
                println!("✅ Success on attempt {} -> {:?}", job.attempts, job);
                Ok(())
            }
        })
        .await?;

    Ok(())
}
