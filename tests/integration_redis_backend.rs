mod common;

use common::*;
use rs_rmq::{Job, backend::redis::RedisBackend, backend::QueueBackend};
use serde_json::json;
use std::time::Duration;
use tokio::time::sleep;

#[tokio::test]
async fn test_redis_backend_add_and_fetch() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("integration_add_fetch");
    let group_name = "test_group";
    let consumer_name = "test_consumer";

    // Create a job
    let job = create_test_job("redis_add_test");

    // Add job to queue
    let result = backend.add(queue_name, job.clone()).await;
    assert!(result.is_ok());

    // Ensure consumer group exists
    let result = backend.ensure_group(queue_name, group_name).await;
    assert!(result.is_ok());

    // Fetch the job
    let fetched = backend.fetch(queue_name, group_name, consumer_name).await;
    assert!(fetched.is_ok());
    
    let fetched_job = fetched.unwrap();
    assert!(fetched_job.is_some());
    
    let (msg_id, retrieved_job) = fetched_job.unwrap();
    assert!(!msg_id.is_empty());
    assert_eq!(retrieved_job.id, job.id);
    assert_eq!(retrieved_job.payload, job.payload);
    assert_eq!(retrieved_job.attempts, job.attempts);

    // Clean up
    let _ = backend.ack(queue_name, group_name, &msg_id).await;
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_redis_backend_add_delayed_and_transfer() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("integration_delayed");

    // Create a job with short delay
    let job = create_test_job("delayed_job_test");
    let delay = Duration::from_millis(500); // Very short delay for testing

    // Add delayed job
    let result = backend.add_delayed(queue_name, job.clone(), delay).await;
    assert!(result.is_ok());

    // Immediately try to transfer - should find no jobs (still delayed)
    let transferred = backend.transfer_due_jobs(queue_name).await;
    assert!(transferred.is_ok());
    assert_eq!(transferred.unwrap(), 0);

    // Wait for delay to expire
    sleep(delay + Duration::from_millis(100)).await;

    // Now transfer should find the job
    let transferred = backend.transfer_due_jobs(queue_name).await;
    assert!(transferred.is_ok());
    assert_eq!(transferred.unwrap(), 1);

    // Clean up
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_redis_backend_move_to_dlq() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let dlq_name = &unique_queue_name("dlq_test");

    // Create a job
    let mut job = create_test_job("dlq_move_test");
    job.attempts = 5; // Simulate a job that has been retried

    // Move job to DLQ
    let result = backend.move_to_dlq(dlq_name, job.clone()).await;
    assert!(result.is_ok());

    // Verify job is in DLQ by setting up consumer group and fetching
    let group_name = "dlq_group";
    let consumer_name = "dlq_consumer";
    
    let result = backend.ensure_group(dlq_name, group_name).await;
    assert!(result.is_ok());
    
    let fetched = backend.fetch(dlq_name, group_name, consumer_name).await;
    assert!(fetched.is_ok());
    
    let fetched_job = fetched.unwrap();
    assert!(fetched_job.is_some());
    
    let (msg_id, dlq_job) = fetched_job.unwrap();
    assert_eq!(dlq_job.id, job.id);
    assert_eq!(dlq_job.attempts, 5);

    // Clean up
    let _ = backend.ack(dlq_name, group_name, &msg_id).await;
    let _ = cleanup_redis_data(&backend, dlq_name).await;
}

#[tokio::test]
async fn test_redis_backend_job_with_timeout() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("integration_timeout");
    let group_name = "timeout_group";
    let consumer_name = "timeout_consumer";

    // Create a job with timeout
    let timeout = Duration::from_secs(30);
    let job = create_test_job_with_timeout("timeout_job_test", timeout);

    // Add job with timeout
    let result = backend.add(queue_name, job.clone()).await;
    assert!(result.is_ok());

    // Ensure consumer group and fetch
    let _ = backend.ensure_group(queue_name, group_name).await;
    let fetched = backend.fetch(queue_name, group_name, consumer_name).await;
    
    assert!(fetched.is_ok());
    let fetched_job = fetched.unwrap();
    assert!(fetched_job.is_some());
    
    let (msg_id, retrieved_job) = fetched_job.unwrap();
    assert_eq!(retrieved_job.timeout, Some(timeout));
    assert_eq!(retrieved_job.id, job.id);
    
    // Clean up
    let _ = backend.ack(queue_name, group_name, &msg_id).await;
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_redis_backend_multiple_jobs() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("integration_multiple");
    let group_name = "multi_group";
    let consumer_name = "multi_consumer";

    // Create multiple jobs
    let job1 = create_test_job("multi_job_1");
    let job2 = create_test_job("multi_job_2");
    let job3 = create_test_job("multi_job_3");

    // Add all jobs
    let _ = backend.add(queue_name, job1.clone()).await;
    let _ = backend.add(queue_name, job2.clone()).await;
    let _ = backend.add(queue_name, job3.clone()).await;

    // Ensure consumer group
    let _ = backend.ensure_group(queue_name, group_name).await;

    // Fetch jobs one by one
    let mut fetched_jobs = Vec::new();
    let mut msg_ids = Vec::new();
    
    for _ in 0..3 {
        let fetched = backend.fetch(queue_name, group_name, consumer_name).await;
        assert!(fetched.is_ok());
        
        let job_data = fetched.unwrap();
        if let Some((msg_id, job)) = job_data {
            msg_ids.push(msg_id);
            fetched_jobs.push(job);
        }
    }

    // Should have fetched all 3 jobs
    assert_eq!(fetched_jobs.len(), 3);
    
    // Verify we got all the jobs (order might be different)
    let original_ids: Vec<&String> = [&job1.id, &job2.id, &job3.id].into_iter().collect();
    let fetched_ids: Vec<&String> = fetched_jobs.iter().map(|j| &j.id).collect();
    
    for id in &original_ids {
        assert!(fetched_ids.contains(id));
    }

    // Clean up - ack all messages
    for msg_id in msg_ids {
        let _ = backend.ack(queue_name, group_name, &msg_id).await;
    }
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_redis_backend_ensure_group_idempotent() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("integration_group_idempotent");
    let group_name = "idempotent_group";

    // First call should succeed
    let result1 = backend.ensure_group(queue_name, group_name).await;
    assert!(result1.is_ok());

    // Second call should also succeed (idempotent)
    let result2 = backend.ensure_group(queue_name, group_name).await;
    assert!(result2.is_ok());

    // Clean up
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_redis_backend_fetch_empty_queue() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("integration_empty");
    let group_name = "empty_group";
    let consumer_name = "empty_consumer";

    // Ensure group exists
    let _ = backend.ensure_group(queue_name, group_name).await;

    // Try to fetch from empty queue - should timeout and return None
    let fetched = backend.fetch(queue_name, group_name, consumer_name).await;
    assert!(fetched.is_ok());
    assert!(fetched.unwrap().is_none());

    // Clean up
    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_redis_backend_complex_payload() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("integration_complex_payload");
    let group_name = "complex_group";
    let consumer_name = "complex_consumer";

    // Create job with complex payload
    let complex_payload = json!({
        "task": "complex_processing",
        "data": {
            "user_id": 12345,
            "items": [
                {"id": 1, "name": "item1", "price": 19.99},
                {"id": 2, "name": "item2", "price": 29.99}
            ],
            "metadata": {
                "source": "api",
                "timestamp": "2024-01-15T10:30:00Z",
                "tags": ["urgent", "high-priority"]
            }
        }
    });

    let mut job = Job::new(complex_payload.clone());
    job.timeout = Some(Duration::from_secs(45));

    // Add and retrieve job
    let _ = backend.add(queue_name, job.clone()).await;
    let _ = backend.ensure_group(queue_name, group_name).await;
    
    let fetched = backend.fetch(queue_name, group_name, consumer_name).await;
    assert!(fetched.is_ok());
    
    let job_data = fetched.unwrap();
    assert!(job_data.is_some());
    
    let (msg_id, retrieved_job) = job_data.unwrap();
    assert_eq!(retrieved_job.payload, complex_payload);
    assert_eq!(retrieved_job.timeout, Some(Duration::from_secs(45)));

    // Clean up
    let _ = backend.ack(queue_name, group_name, &msg_id).await;
    let _ = cleanup_redis_data(&backend, queue_name).await;
}
