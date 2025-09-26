use rs_rmq::{Job, backend::redis::RedisBackend};
use serde_json::json;
use std::time::Duration;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::redis::Redis;
use tokio::time::sleep;
use uuid::Uuid;

/// Setup Redis container for testing
pub async fn setup_redis_container() -> (testcontainers::ContainerAsync<Redis>, String) {
    let container = Redis::default()
        .start()
        .await
        .expect("Failed to start Redis container");

    let host = container
        .get_host()
        .await
        .expect("Failed to get container host");
    let port = container
        .get_host_port_ipv4(6379)
        .await
        .expect("Failed to get container port");
    let redis_url = format!("redis://{}:{}/", host, port);

    // Wait a bit for Redis to be fully ready
    sleep(Duration::from_millis(500)).await;

    (container, redis_url)
}

/// Create a test job with random payload
pub fn create_test_job(task: &str) -> Job {
    Job::new(json!({
        "task": task,
        "id": Uuid::new_v4().to_string(),
        "timestamp": chrono::Utc::now().timestamp()
    }))
}

/// Create a test job with timeout
pub fn create_test_job_with_timeout(task: &str, timeout: Duration) -> Job {
    Job::with_timeout(
        json!({
            "task": task,
            "id": Uuid::new_v4().to_string(),
            "timestamp": chrono::Utc::now().timestamp()
        }),
        timeout,
    )
}

/// Generate unique queue name for test isolation
pub fn unique_queue_name(prefix: &str) -> String {
    format!("{}_{}", prefix, Uuid::new_v4())
}

/// Wait for a condition to be true with timeout
#[allow(dead_code)] // Utility function for future use
pub async fn wait_for_condition<F, Fut>(mut condition: F, timeout: Duration) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if condition().await {
            return true;
        }
        sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Cleanup Redis data for a queue
pub async fn cleanup_redis_data(
    backend: &RedisBackend,
    queue_name: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut conn = backend.get_connection().await?;

    // Delete the main queue
    let _: () = redis::cmd("DEL")
        .arg(queue_name)
        .query_async(&mut conn)
        .await?;

    // Delete delayed queue
    let delayed_key = format!("delayed:{}", queue_name);
    let _: () = redis::cmd("DEL")
        .arg(delayed_key)
        .query_async(&mut conn)
        .await?;

    // Delete DLQ
    let dlq_key = format!("{}-dlq", queue_name);
    let _: () = redis::cmd("DEL")
        .arg(dlq_key)
        .query_async(&mut conn)
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_create_test_job() {
        let job = create_test_job("test_task");
        assert_eq!(job.attempts, 0);
        assert!(job.timeout.is_none());
        assert!(!job.id.is_empty());

        if let serde_json::Value::Object(obj) = &job.payload {
            assert_eq!(obj.get("task").unwrap(), "test_task");
        } else {
            panic!("Job payload should be an object");
        }
    }

    #[tokio::test]
    async fn test_create_test_job_with_timeout() {
        let timeout = Duration::from_secs(30);
        let job = create_test_job_with_timeout("timeout_task", timeout);
        assert_eq!(job.attempts, 0);
        assert_eq!(job.timeout, Some(timeout));
    }

    #[tokio::test]
    async fn test_unique_queue_name() {
        let name1 = unique_queue_name("test");
        let name2 = unique_queue_name("test");
        assert_ne!(name1, name2);
        assert!(name1.starts_with("test_"));
        assert!(name2.starts_with("test_"));
    }
}
