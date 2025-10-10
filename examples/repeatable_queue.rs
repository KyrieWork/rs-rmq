use rs_rmq::{
    Job, JobOptions, Queue, Worker, WorkerConfig, backend::redis::RedisBackend, job::RepeatOptions,
    scheduler::JobScheduler,
};
use serde_json::json;
use std::time::Duration;
use tokio::time::sleep;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt::init();

    // Connect to Redis
    let redis_url = "redis://127.0.0.1:6379/";
    let backend = RedisBackend::new(redis_url);
    let queue_name = "repeatable_example_queue";
    let queue = Queue::new(backend.clone(), queue_name);

    println!("🚀 Repeatable job scheduler example started");

    // Start the scheduler
    let scheduler = JobScheduler::new(backend.clone(), queue_name, Duration::from_secs(5));
    let scheduler_handle = tokio::spawn(async move {
        scheduler.run().await.unwrap();
    });

    // Start the Worker
    let worker_config = WorkerConfig::default()
        .with_concurrency(2)
        .with_max_retries(3);

    let worker = Worker::new(backend.clone(), queue_name).with_config(worker_config);

    let worker_handle = tokio::spawn(async move {
        worker
            .process(|job| {
                async move {
                    let task_type = job
                        .payload
                        .get("task")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown");
                    let timestamp = job
                        .payload
                        .get("timestamp")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);

                    match task_type {
                        "daily_report" => {
                            println!("📊 Generating daily report - timestamp: {}", timestamp);
                            // Simulate report generation
                            sleep(Duration::from_millis(100)).await;
                            println!("✅ Daily report generated");
                        }
                        "data_backup" => {
                            println!("💾 Performing data backup - timestamp: {}", timestamp);
                            // Simulate backup process
                            sleep(Duration::from_millis(200)).await;
                            println!("✅ Data backup completed");
                        }
                        "health_check" => {
                            println!("🏥 Performing health check - timestamp: {}", timestamp);
                            // Simulate health check
                            sleep(Duration::from_millis(50)).await;
                            println!("✅ Health check completed");
                        }
                        _ => {
                            println!("❓ Processing unknown task: {:?}", job.payload);
                        }
                    }
                    Ok(())
                }
            })
            .await
            .unwrap();
    });

    // Wait a moment to let the scheduler and worker start
    sleep(Duration::from_secs(1)).await;

    // Example 1: Generate report every day at 9am (Beijing time)
    let daily_report_job = Job::new(json!({
        "task": "daily_report",
        "description": "Daily business report",
        "timestamp": chrono::Utc::now().timestamp(),
        "timezone": "Asia/Shanghai"
    }));

    let daily_report_options = JobOptions {
        delay: None,
        repeat: Some(
            RepeatOptions::new("0 0 9 * * *") // Every day at 9am
                .with_timezone("Asia/Shanghai"),
        ),
    };

    let daily_report_key = queue
        .add_with_options(daily_report_job, daily_report_options)
        .await?;
    println!(
        "📅 Added daily report job, repeat key: {}",
        daily_report_key
    );

    // Example 2: Perform data backup every hour (UTC)
    let backup_job = Job::new(json!({
        "task": "data_backup",
        "description": "Database backup",
        "timestamp": chrono::Utc::now().timestamp(),
        "timezone": "UTC"
    }));

    let backup_options = JobOptions {
        delay: None,
        repeat: Some(
            RepeatOptions::new("0 0 * * * *") // Every hour
                .with_timezone("UTC"),
        ),
    };

    let backup_key = queue.add_with_options(backup_job, backup_options).await?;
    println!("💾 Added data backup job, repeat key: {}", backup_key);

    // Example 3: Perform health check every 30 seconds (for demonstration)
    let health_check_job = Job::new(json!({
        "task": "health_check",
        "description": "System health check",
        "timestamp": chrono::Utc::now().timestamp(),
        "timezone": "UTC"
    }));

    let health_check_options = JobOptions {
        delay: None,
        repeat: Some(
            RepeatOptions::new("*/30 * * * * *") // Every 30 seconds
                .with_timezone("UTC"),
        ),
    };

    let health_check_key = queue
        .add_with_options(health_check_job, health_check_options)
        .await?;
    println!(
        "🏥 Added health check job, repeat key: {}",
        health_check_key
    );

    // Example 4: Delayed job (one-time)
    let one_time_job = Job::new(json!({
        "task": "one_time_task",
        "description": "One-time delayed job",
        "timestamp": chrono::Utc::now().timestamp()
    }));

    let one_time_options = JobOptions {
        delay: Some(Duration::from_secs(10)), // Execute after 10 seconds
        repeat: None,
    };

    let one_time_job_id = queue
        .add_with_options(one_time_job, one_time_options)
        .await?;
    println!("⏰ Added one-time delayed job, job ID: {}", one_time_job_id);

    println!("\n📋 Job list:");
    println!("  - Daily report: Every day at 9am (Beijing time)");
    println!("  - Data backup: Every hour (UTC)");
    println!("  - Health check: Every 30 seconds (UTC)");
    println!("  - One-time job: Executes after 10 seconds");
    println!("\n⏳ Running... (Press Ctrl+C to stop)");

    // Run for a while to observe job execution
    let mut execution_count = 0;
    for _i in 0..20 {
        // Run for about 10 minutes
        sleep(Duration::from_secs(30)).await;
        execution_count += 1;
        println!("\n⏱️  Running time: {} minutes", execution_count * 30 / 60);

        // Show status every 5 minutes
        if execution_count % 10 == 0 {
            println!("📊 System status: Running normally...");
        }
    }

    // Clean up repeatable jobs
    println!("\n🧹 Cleaning up repeatable jobs...");
    let _ = queue.remove_repeatable(&daily_report_key).await;
    let _ = queue.remove_repeatable(&backup_key).await;
    let _ = queue.remove_repeatable(&health_check_key).await;
    println!("✅ Repeatable jobs cleaned up");

    // Stop scheduler and worker
    scheduler_handle.abort();
    worker_handle.abort();

    println!("🏁 Example program finished");
    Ok(())
}
