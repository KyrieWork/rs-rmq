mod common;

use common::*;
use rs_rmq::{JobOptions, Queue, backend::QueueBackend, backend::redis::RedisBackend};
use std::time::Duration;
use tokio::time::sleep;

#[tokio::test]
async fn test_queue_add_and_verify() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("queue_add_test");
    let queue = Queue::new(backend.clone(), queue_name);

    // Create a job and add it
    let job = create_test_job("queue_integration_test");
    let result = queue.add(job.clone()).await;
    assert!(result.is_ok());

    // Verify job was added by checking queue length
    let mut conn = backend.get_connection().await.unwrap();
    let queue_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(queue_length, 1);

    // Clean up
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_add_with_timeout() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("queue_timeout_test");
    let queue = Queue::new(backend.clone(), queue_name);

    // Create job with timeout
    let job = create_test_job("timeout_job");
    let timeout = Duration::from_secs(45);
    let result = queue.add_with_timeout(job.clone(), timeout).await;
    assert!(result.is_ok());

    // Verify job has correct timeout by fetching it
    let group = "test_group";
    let consumer = "test_consumer";

    let _ = backend.ensure_group(queue_name, group).await;
    let fetched = backend.fetch(queue_name, group, consumer).await.unwrap();

    assert!(fetched.is_some());
    let (msg_id, retrieved_job) = fetched.unwrap();
    assert_eq!(retrieved_job.timeout, Some(timeout));
    assert_eq!(retrieved_job.id, job.id);

    // Clean up
    let _ = backend.ack(queue_name, group, &msg_id).await;
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_add_delayed_with_timeout() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("queue_delayed_timeout");
    let queue = Queue::new(backend.clone(), queue_name);

    // Create delayed job with timeout
    let job = create_test_job("delayed_timeout_job");
    let delay = Duration::from_millis(500);
    let timeout = Duration::from_secs(30);

    let result = queue
        .add_delayed_with_timeout(job.clone(), delay, timeout)
        .await;
    assert!(result.is_ok());

    // Verify job is in delayed queue
    let mut conn = backend.get_connection().await.unwrap();
    let delayed_key = format!("delayed:{}", queue_name);
    let delayed_count: i64 = redis::cmd("ZCARD")
        .arg(&delayed_key)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(delayed_count, 1);

    // Wait for delay and transfer
    sleep(delay + Duration::from_millis(100)).await;
    let transferred = backend.transfer_due_jobs(queue_name).await.unwrap();
    assert_eq!(transferred, 1);

    // Verify job is now in main queue with correct timeout
    let group = "delayed_group";
    let consumer = "delayed_consumer";

    let _ = backend.ensure_group(queue_name, group).await;
    let fetched = backend.fetch(queue_name, group, consumer).await.unwrap();

    assert!(fetched.is_some());
    let (msg_id, retrieved_job) = fetched.unwrap();
    assert_eq!(retrieved_job.timeout, Some(timeout));
    assert_eq!(retrieved_job.id, job.id);

    // Clean up
    let _ = backend.ack(queue_name, group, &msg_id).await;
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_add_with_options_delay_only() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("queue_options_delay");
    let queue = Queue::new(backend.clone(), queue_name);

    // Create job with delay option only
    let job = create_test_job("delay_only_job");
    let delay = Duration::from_millis(300);
    let options = JobOptions {
        delay: Some(delay),
        timeout: None,
    };

    let result = queue.add_with_options(job.clone(), options).await;
    assert!(result.is_ok());

    // Should be in delayed queue
    let mut conn = backend.get_connection().await.unwrap();
    let delayed_key = format!("delayed:{}", queue_name);
    let delayed_count: i64 = redis::cmd("ZCARD")
        .arg(&delayed_key)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(delayed_count, 1);

    // Main queue should be empty initially
    let main_count: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(main_count, 0);

    // Clean up
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_add_with_options_timeout_only() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("queue_options_timeout");
    let queue = Queue::new(backend.clone(), queue_name);

    // Create job with timeout option only
    let job = create_test_job("timeout_only_job");
    let timeout = Duration::from_secs(25);
    let options = JobOptions {
        delay: None,
        timeout: Some(timeout),
    };

    let result = queue.add_with_options(job.clone(), options).await;
    assert!(result.is_ok());

    // Should be in main queue immediately
    let mut conn = backend.get_connection().await.unwrap();
    let main_count: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(main_count, 1);

    // Verify timeout was set
    let group = "timeout_only_group";
    let consumer = "timeout_only_consumer";

    let _ = backend.ensure_group(queue_name, group).await;
    let fetched = backend.fetch(queue_name, group, consumer).await.unwrap();

    assert!(fetched.is_some());
    let (msg_id, retrieved_job) = fetched.unwrap();
    assert_eq!(retrieved_job.timeout, Some(timeout));

    // Clean up
    let _ = backend.ack(queue_name, group, &msg_id).await;
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_add_with_options_both() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("queue_options_both");
    let queue = Queue::new(backend.clone(), queue_name);

    // Create job with both delay and timeout options
    let job = create_test_job("both_options_job");
    let delay = Duration::from_millis(400);
    let timeout = Duration::from_secs(40);
    let options = JobOptions {
        delay: Some(delay),
        timeout: Some(timeout),
    };

    let result = queue.add_with_options(job.clone(), options).await;
    assert!(result.is_ok());

    // Should be in delayed queue initially
    let mut conn = backend.get_connection().await.unwrap();
    let delayed_key = format!("delayed:{}", queue_name);
    let delayed_count: i64 = redis::cmd("ZCARD")
        .arg(&delayed_key)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(delayed_count, 1);

    // Wait and transfer
    sleep(delay + Duration::from_millis(100)).await;
    let transferred = backend.transfer_due_jobs(queue_name).await.unwrap();
    assert_eq!(transferred, 1);

    // Verify both delay and timeout worked
    let group = "both_options_group";
    let consumer = "both_options_consumer";

    let _ = backend.ensure_group(queue_name, group).await;
    let fetched = backend.fetch(queue_name, group, consumer).await.unwrap();

    assert!(fetched.is_some());
    let (msg_id, retrieved_job) = fetched.unwrap();
    assert_eq!(retrieved_job.timeout, Some(timeout));
    assert_eq!(retrieved_job.id, job.id);

    // Clean up
    let _ = backend.ack(queue_name, group, &msg_id).await;
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_multiple_jobs() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("queue_multiple");
    let queue = Queue::new(backend.clone(), queue_name);

    // Add multiple jobs with different methods
    let job1 = create_test_job("multi_job_1");
    let job2 = create_test_job("multi_job_2");
    let job3 = create_test_job("multi_job_3");

    // Basic add
    let _ = queue.add(job1.clone()).await;

    // Add with timeout
    let _ = queue
        .add_with_timeout(job2.clone(), Duration::from_secs(20))
        .await;

    // Add with options (timeout only)
    let options = JobOptions {
        delay: None,
        timeout: Some(Duration::from_secs(15)),
    };
    let _ = queue.add_with_options(job3.clone(), options).await;

    // Verify all jobs are in queue
    let mut conn = backend.get_connection().await.unwrap();
    let queue_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(queue_length, 3);

    // Fetch and verify jobs
    let group = "multi_group";
    let consumer = "multi_consumer";
    let _ = backend.ensure_group(queue_name, group).await;

    let mut fetched_jobs = Vec::new();
    let mut msg_ids = Vec::new();

    for _ in 0..3 {
        if let Some((msg_id, job)) = backend.fetch(queue_name, group, consumer).await.unwrap() {
            msg_ids.push(msg_id);
            fetched_jobs.push(job);
        }
    }

    assert_eq!(fetched_jobs.len(), 3);

    // Verify job IDs are present (order may vary)
    let original_ids = vec![&job1.id, &job2.id, &job3.id];
    let fetched_ids: Vec<&String> = fetched_jobs.iter().map(|j| &j.id).collect();

    for original_id in &original_ids {
        assert!(fetched_ids.contains(original_id));
    }

    // Clean up
    for msg_id in msg_ids {
        let _ = backend.ack(queue_name, group, &msg_id).await;
    }
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_name_property() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = "test_queue_name_property";
    let queue = Queue::new(backend, queue_name);

    assert_eq!(queue.name, queue_name);
}
