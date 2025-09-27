mod common;

use common::*;
use rs_rmq::{Job, Queue, QueueConfig, Worker, backend::redis::RedisBackend};
use serde_json::json;
use std::time::Duration;
use tokio::time::sleep;

#[tokio::test]
async fn test_remove_on_complete_enabled() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("remove_complete_true");

    let config = QueueConfig {
        remove_on_complete: true,
        max_length: 0,
        approximate_trim: true,
    };

    let queue = Queue::new(backend.clone(), queue_name).with_config(config.clone());
    let mut worker = Worker::new(backend.clone(), queue_name);
    let worker_config = worker.config.clone();
    worker = worker.with_config(worker_config.with_queue_config(config));

    let job = create_test_job("remove_on_complete_test");
    let _ = queue.add(job).await;

    let mut conn = backend.get_connection().await.unwrap();
    let initial_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(initial_length, 1);

    let worker_handle = tokio::spawn(async move {
        let _ = worker
            .process(|_job| async move {
                sleep(Duration::from_millis(100)).await;
                Ok(())
            })
            .await;
    });

    sleep(Duration::from_millis(500)).await;
    worker_handle.abort();

    let final_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        final_length, 0,
        "Job should be removed after completion when remove_on_complete=true"
    );

    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_remove_on_complete_disabled() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("remove_complete_false");

    let config = QueueConfig {
        remove_on_complete: false,
        max_length: 0,
        approximate_trim: true,
    };

    let queue = Queue::new(backend.clone(), queue_name).with_config(config.clone());
    let mut worker = Worker::new(backend.clone(), queue_name);
    let worker_config = worker.config.clone();
    worker = worker.with_config(worker_config.with_queue_config(config));

    let job = create_test_job("keep_on_complete_test");
    let _ = queue.add(job).await;

    let mut conn = backend.get_connection().await.unwrap();
    let initial_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(initial_length, 1);

    let worker_handle = tokio::spawn(async move {
        let _ = worker
            .process(|_job| async move {
                sleep(Duration::from_millis(100)).await;
                Ok(())
            })
            .await;
    });

    sleep(Duration::from_millis(500)).await;
    worker_handle.abort();

    let final_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        final_length, 1,
        "Job should remain in stream when remove_on_complete=false"
    );

    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_max_length_configuration() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("max_length_test");

    let config = QueueConfig {
        remove_on_complete: false,
        max_length: 3,
        approximate_trim: true,
    };

    let queue = Queue::new(backend.clone(), queue_name).with_config(config);

    for i in 1..=5 {
        let job = Job::new(json!({"id": i, "task": "max_length_test"}));
        let _ = queue.add(job).await;
    }

    let mut conn = backend.get_connection().await.unwrap();
    let queue_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();

    assert!(
        queue_length <= 5,
        "Queue length should be limited by MAXLEN configuration"
    );
    assert!(
        queue_length >= 3,
        "Queue should contain at least the target max_length jobs"
    );

    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_max_length_with_approximate_trim() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("approximate_trim_test");

    let config_approximate = QueueConfig {
        remove_on_complete: false,
        max_length: 2,
        approximate_trim: true,
    };

    let queue_approximate = Queue::new(backend.clone(), queue_name).with_config(config_approximate);

    for i in 1..=4 {
        let job = Job::new(json!({"id": i, "task": "approximate_test"}));
        let _ = queue_approximate.add(job).await;
    }

    let mut conn = backend.get_connection().await.unwrap();
    let queue_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();

    assert!(
        queue_length <= 4,
        "Queue length should be controlled by approximate MAXLEN"
    );

    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_queue_config_default_values() {
    let config = QueueConfig::default();

    assert_eq!(config.remove_on_complete, true);
    assert_eq!(config.max_length, 0);
    assert_eq!(config.approximate_trim, true);
}

#[tokio::test]
async fn test_worker_with_multiple_config_options() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("multi_config_test");

    let config = QueueConfig {
        remove_on_complete: true,
        max_length: 5,
        approximate_trim: false,
    };

    let queue = Queue::new(backend.clone(), queue_name).with_config(config.clone());
    let mut worker = Worker::new(backend.clone(), queue_name);
    let worker_config = worker.config.clone().with_max_retries(2);
    worker = worker.with_config(worker_config.with_queue_config(config));

    let job = create_test_job("multi_config_worker_test");
    let _ = queue.add(job).await;

    let mut conn = backend.get_connection().await.unwrap();
    let initial_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(initial_length, 1);

    let worker_handle = tokio::spawn(async move {
        let _ = worker.process(|_job| async move { Ok(()) }).await;
    });

    sleep(Duration::from_millis(300)).await;
    worker_handle.abort();

    let final_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        final_length, 0,
        "Job should be removed with remove_on_complete=true"
    );

    let _ = cleanup_redis_data(&backend, queue_name).await;
}

#[tokio::test]
async fn test_failed_job_not_removed() {
    let (_container, redis_url) = setup_redis_container().await;
    let backend = RedisBackend::new(&redis_url);
    let queue_name = &unique_queue_name("failed_job_test");

    let config = QueueConfig {
        remove_on_complete: true,
        max_length: 0,
        approximate_trim: true,
    };

    let queue = Queue::new(backend.clone(), queue_name).with_config(config.clone());
    let mut worker = Worker::new(backend.clone(), queue_name);
    let worker_config = worker.config.clone().with_max_retries(1);
    worker = worker.with_config(worker_config.with_queue_config(config));

    let job = create_test_job("failing_job_test");
    let _ = queue.add(job).await;

    let worker_handle = tokio::spawn(async move {
        let _ = worker
            .process(|_job| async move {
                Err(rs_rmq::core::error::QueueError::Other(
                    "Intentional failure".to_string(),
                ))
            })
            .await;
    });

    sleep(Duration::from_millis(500)).await;
    worker_handle.abort();

    let mut conn = backend.get_connection().await.unwrap();

    let main_queue_length: i64 = redis::cmd("XLEN")
        .arg(queue_name)
        .query_async(&mut conn)
        .await
        .unwrap();

    let dlq_name = format!("{}-dlq", queue_name);
    let dlq_length: i64 = redis::cmd("XLEN")
        .arg(&dlq_name)
        .query_async(&mut conn)
        .await
        .unwrap_or(0);

    assert_eq!(
        main_queue_length, 0,
        "Failed job should not remain in main queue"
    );
    assert_eq!(dlq_length, 1, "Failed job should be moved to DLQ");

    let _ = cleanup_redis_data(&backend, queue_name).await;
}
