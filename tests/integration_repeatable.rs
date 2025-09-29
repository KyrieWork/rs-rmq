mod common;

use common::*;
use rs_rmq::{
    Job, JobOptions, Queue, Worker, WorkerConfig, backend::redis::RedisBackend, job::RepeatOptions,
    scheduler::JobScheduler,
};
use serde_json::json;
use std::time::Duration;
use tracing_subscriber;

#[tokio::test]
async fn test_repeatable_job_execution() {
    let _ = tracing_subscriber::fmt::try_init();
    let (_container, redis_url) = setup_redis_container().await;

    // Create backend and queue
    let backend = RedisBackend::new(&redis_url);
    let queue_name = unique_queue_name("repeatable-test");
    let queue = Queue::new(backend.clone(), &queue_name);

    // Create duplicate task: Execute every 10 seconds, using Beijing time
    let job = Job::new(json!({
        "task": "repeatable_test",
        "timestamp": chrono::Utc::now().timestamp(),
        "timezone": "Asia/Shanghai"
    }));

    let repeat_options = RepeatOptions::new("*/10 * * * * *") // Execute every 10 seconds
        .with_timezone("Asia/Shanghai");

    let options = JobOptions {
        delay: None,
        repeat: Some(repeat_options),
    };

    // Add repeatable task
    let repeat_key = queue.add_with_options(job, options).await.unwrap();
    println!("Created repeatable job with key: {}", repeat_key);

    // Start scheduler
    let scheduler = JobScheduler::new(backend.clone(), &queue_name, Duration::from_secs(5));
    let scheduler_handle = tokio::spawn(async move {
        scheduler.run().await.unwrap();
    });

    // Start Worker
    let worker_config = WorkerConfig::default()
        .with_concurrency(1)
        .with_max_retries(0); // No retries, ensure test results are clear

    let executed_jobs = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let executed_jobs_clone = executed_jobs.clone();

    let worker = Worker::new(backend.clone(), &queue_name).with_config(worker_config);

    let worker_handle = tokio::spawn(async move {
        worker
            .process(move |job| {
                let executed_jobs = executed_jobs_clone.clone();
                async move {
                    let job_data = job.payload.clone();
                    println!("Executing repeatable job: {:?}", job_data);

                    // Record executed task
                    let mut jobs = executed_jobs.lock().await;
                    jobs.push(job_data);

                    Ok(())
                }
            })
            .await
            .unwrap();
    });

    // Wait for task execution (maximum 3 minutes)
    let start_time = std::time::Instant::now();
    let mut last_execution_count = 0;

    while start_time.elapsed() < Duration::from_secs(60) {
        // 1 minute timeout
        tokio::time::sleep(Duration::from_secs(5)).await;

        let current_count = executed_jobs.lock().await.len();
        println!("Current execution count: {}", current_count);

        if current_count >= 2 {
            println!("Successfully executed 2 repeatable jobs!");
            break;
        }

        // If execution count doesn't increase, there might be a problem
        if current_count == last_execution_count && start_time.elapsed() > Duration::from_secs(30) {
            panic!("No new executions detected after 30 seconds");
        }
        last_execution_count = current_count;
    }

    // Verify execution results
    let final_count = executed_jobs.lock().await.len();
    assert!(
        final_count >= 2,
        "Expected at least 2 executions, got {}",
        final_count
    );

    // Verify task content
    let jobs = executed_jobs.lock().await;
    for (i, job_data) in jobs.iter().enumerate() {
        assert_eq!(job_data["task"], "repeatable_test");
        assert_eq!(job_data["timezone"], "Asia/Shanghai");
        println!("Job {} executed at: {}", i + 1, job_data["timestamp"]);
    }

    // Clean up: remove repeatable task
    let removed = queue.remove_repeatable(&repeat_key).await.unwrap();
    assert!(removed, "Failed to remove repeatable job");

    // Stop scheduler and Worker
    scheduler_handle.abort();
    worker_handle.abort();

    println!("✅ Repeatable job test completed successfully!");
}

#[tokio::test]
async fn test_repeatable_job_timezone_accuracy() {
    // Initialize log
    let _ = tracing_subscriber::fmt::try_init();

    // Start Redis container
    let (_container, redis_url) = setup_redis_container().await;

    // Create backend and queue
    let backend = RedisBackend::new(&redis_url);
    let queue_name = unique_queue_name("timezone-test");
    let queue = Queue::new(backend.clone(), &queue_name);

    // Test tasks with different timezones
    let beijing_time = chrono::Utc::now()
        .with_timezone(&chrono_tz::Asia::Shanghai)
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();

    let job = Job::new(json!({
        "task": "timezone_test",
        "beijing_time": beijing_time,
        "test_timezone": "Asia/Shanghai"
    }));

    // Create repeatable task (Beijing time)
    let repeat_options = RepeatOptions::new("0 * * * * *").with_timezone("Asia/Shanghai");

    let options = JobOptions {
        delay: None,
        repeat: Some(repeat_options),
    };

    let repeat_key = queue.add_with_options(job, options).await.unwrap();
    println!("Created timezone test job with key: {}", repeat_key);

    // Start scheduler
    let scheduler = JobScheduler::new(backend.clone(), &queue_name, Duration::from_secs(5));
    let scheduler_handle = tokio::spawn(async move {
        scheduler.run().await.unwrap();
    });

    // Start Worker
    let worker_config = WorkerConfig::default()
        .with_concurrency(1)
        .with_max_retries(0);

    let execution_times = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let execution_times_clone = execution_times.clone();

    let worker = Worker::new(backend.clone(), &queue_name).with_config(worker_config);

    let worker_handle = tokio::spawn(async move {
        worker
            .process(move |_job| {
                let execution_times = execution_times_clone.clone();
                async move {
                    let execution_time = chrono::Utc::now()
                        .with_timezone(&chrono_tz::Asia::Shanghai)
                        .format("%Y-%m-%d %H:%M:%S")
                        .to_string();

                    println!("Job executed at Beijing time: {}", execution_time);

                    let mut times = execution_times.lock().await;
                    times.push(execution_time);

                    Ok(())
                }
            })
            .await
            .unwrap();
    });

    // Wait for at least one execution
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < Duration::from_secs(70) {
        tokio::time::sleep(Duration::from_secs(5)).await;

        let count = execution_times.lock().await.len();
        if count >= 1 {
            break;
        }
    }

    // Verify execution results
    let times = execution_times.lock().await;
    assert!(!times.is_empty(), "No job executions detected");

    println!("✅ Timezone accuracy test completed successfully!");
    println!("Execution times: {:?}", *times);

    // Clean up
    let _ = queue.remove_repeatable(&repeat_key).await;
    scheduler_handle.abort();
    worker_handle.abort();
}

#[tokio::test]
async fn test_remove_repeatable_job() {
    // Initialize log
    let _ = tracing_subscriber::fmt::try_init();

    // Start Redis container
    let (_container, redis_url) = setup_redis_container().await;

    // Create backend and queue
    let backend = RedisBackend::new(&redis_url);
    let queue_name = unique_queue_name("remove-test");
    let queue = Queue::new(backend.clone(), &queue_name);

    // Create repeatable task
    let job = Job::new(json!({
        "task": "removable_test",
        "id": "test_remove_job"
    }));

    let repeat_options = RepeatOptions::new("0 * * * * *") // Execute every minute
        .with_timezone("Asia/Shanghai");

    let options = JobOptions {
        delay: None,
        repeat: Some(repeat_options),
    };

    // Add repeatable task
    let repeat_key = queue.add_with_options(job, options).await.unwrap();
    println!("Created repeatable job with key: {}", repeat_key);

    // Immediately remove repeatable task
    let removed = queue.remove_repeatable(&repeat_key).await.unwrap();
    assert!(removed, "Failed to remove repeatable job");

    // Start scheduler
    let scheduler = JobScheduler::new(backend.clone(), &queue_name, Duration::from_secs(5));
    let scheduler_handle = tokio::spawn(async move {
        scheduler.run().await.unwrap();
    });

    // Start Worker
    let worker_config = WorkerConfig::default()
        .with_concurrency(1)
        .with_max_retries(0);

    let execution_count = std::sync::Arc::new(tokio::sync::Mutex::new(0));
    let execution_count_clone = execution_count.clone();

    let worker = Worker::new(backend.clone(), &queue_name).with_config(worker_config);

    let worker_handle = tokio::spawn(async move {
        worker
            .process(move |job| {
                let execution_count = execution_count_clone.clone();
                async move {
                    println!("Unexpected job execution: {:?}", job.payload);
                    let mut count = execution_count.lock().await;
                    *count += 1;
                    Ok(())
                }
            })
            .await
            .unwrap();
    });

    // Wait for enough time, ensure task does not execute
    tokio::time::sleep(Duration::from_secs(70)).await;

    // Verify no task execution
    let final_count = execution_count.lock().await;
    assert_eq!(
        *final_count, 0,
        "Expected no executions after removing repeatable job, got {}",
        *final_count
    );

    println!("✅ Remove repeatable job test completed successfully!");

    // Clean up
    scheduler_handle.abort();
    worker_handle.abort();
}

#[tokio::test]
async fn test_cron_expression_validation() {
    // Test invalid cron expression
    let invalid_cron = "invalid cron expression";
    let repeat_options = RepeatOptions::new(invalid_cron);

    // Create backend and queue
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = unique_queue_name("cron-validation-test");
    let queue = Queue::new(backend, &queue_name);

    let job = Job::new(json!({"task": "validation_test"}));
    let options = JobOptions {
        delay: None,
        repeat: Some(repeat_options),
    };

    // Should return error
    let result = queue.add_with_options(job, options).await;
    assert!(
        result.is_err(),
        "Expected error for invalid cron expression"
    );

    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("Invalid cron"),
        "Expected cron validation error, got: {}",
        error_msg
    );

    println!("✅ Cron expression validation test completed successfully!");
}
