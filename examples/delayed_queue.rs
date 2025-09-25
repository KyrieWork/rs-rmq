use rs_rmq::{
    Job, JobOptions, Queue, Worker, backend::redis::RedisBackend, scheduler::DelayedJobScheduler,
};
use serde_json::json;
use std::time::Duration;
use tracing;
use tracing_subscriber;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let redis_backend = RedisBackend::new("redis://127.0.0.1/");
    let queue_name = "test-delayed-queue";

    tracing_subscriber::fmt::init();
    let queue = Queue::new(redis_backend.clone(), queue_name);
    queue
        .add_with_options(
            Job::new(json!({"task": "send_email", "to": "user@example.com"})),
            JobOptions {
                delay: Some(Duration::from_secs(5)),
                timeout: None,
            },
        )
        .await?;

    let scheduler =
        DelayedJobScheduler::new(redis_backend.clone(), queue_name, Duration::from_secs(1));
    tokio::spawn(async move {
        scheduler.run().await.unwrap();
    });

    let worker = Worker::new(redis_backend.clone(), queue_name);
    worker
        .process(|job| async move {
            tracing::info!(job_id = %job.id, payload = ?job.payload, "Job processed successfully");
            Ok(())
        })
        .await?;

    Ok(())
}
