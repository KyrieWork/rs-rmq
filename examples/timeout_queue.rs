use rs_rmq::{
    Job, JobOptions, Queue, Worker, WorkerConfig, backend::redis::RedisBackend,
    scheduler::JobScheduler,
};
use serde_json::json;
use std::time::Duration;
use tracing;
use tracing_subscriber;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let redis_backend = RedisBackend::new("redis://127.0.0.1/");
    let queue_name = "test-timeout-queue";

    tracing_subscriber::fmt::init();
    let queue = Queue::new(redis_backend.clone(), queue_name);
    
    // Example 1: Job with custom timeout (5 seconds)
    queue
        .add(
            Job::new(json!({"task": "quick_task", "id": 1})).with_timeout(Duration::from_secs(5)),
        )
        .await?;

    // Example 2: Job using JobOptions with both delay and timeout
    queue
        .add_with_options(
            Job::new(json!({"task": "delayed_timeout_task", "id": 2})).with_timeout(Duration::from_secs(3)),
            JobOptions {
                delay: Some(Duration::from_secs(2)),
                repeat: None,
            },
        )
        .await?;

    // Example 3: Job without custom timeout (will use worker default)
    queue
        .add(Job::new(json!({"task": "default_timeout_task", "id": 3})))
        .await?;

    // Start delayed job scheduler
    let scheduler =
        JobScheduler::new(redis_backend.clone(), queue_name, Duration::from_secs(1));
    tokio::spawn(async move {
        scheduler.run().await.unwrap();
    });

    // Configure worker with custom default timeout (10 seconds)
    let worker_config = WorkerConfig::default().with_max_retries(2).with_job_timeout(Duration::from_secs(10));
    let worker = Worker::new(redis_backend.clone(), queue_name)
        .with_config(worker_config);

    worker
        .process(|job| async move {
            let task_id = job.payload["id"].as_u64().unwrap_or(0);
            
            match task_id {
                1 => {
                    // This task will complete within 5-second timeout
                    tracing::info!(job_id = %job.id, task_id, "Processing quick task");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    tracing::info!(job_id = %job.id, task_id, "Quick task completed");
                    Ok(())
                }
                2 => {
                    // This task will timeout after 3 seconds
                    tracing::info!(job_id = %job.id, task_id, "Processing task that will timeout");
                    tokio::time::sleep(Duration::from_secs(5)).await; // Will timeout before this completes
                    tracing::info!(job_id = %job.id, task_id, "Task completed (should not see this)");
                    Ok(())
                }
                3 => {
                    // This task will complete within worker default timeout (10 seconds)
                    tracing::info!(job_id = %job.id, task_id, "Processing task with default timeout");
                    tokio::time::sleep(Duration::from_secs(7)).await;
                    tracing::info!(job_id = %job.id, task_id, "Task with default timeout completed");
                    Ok(())
                }
                _ => {
                    tracing::error!(job_id = %job.id, "Unknown task ID");
                    Err(rs_rmq::core::error::QueueError::Other(
                        "Unknown task ID".to_string(),
                    ))
                }
            }
        })
        .await?;

    Ok(())
}
