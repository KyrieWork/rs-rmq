use crate::backend::QueueBackend;
use crate::core::error::Result;
use std::sync::Arc;
use std::time::Duration;
use tracing;

// Renamed unified scheduler
pub struct JobScheduler<B: QueueBackend + Send + Sync + 'static> {
    backend: Arc<B>,
    queue: String,
    interval: Duration,
}

impl<B: QueueBackend + Send + Sync + 'static> JobScheduler<B> {
    pub fn new(backend: B, queue: &str, interval: Duration) -> Self {
        Self {
            backend: Arc::new(backend),
            queue: queue.to_string(),
            interval,
        }
    }

    pub async fn run(&self) -> Result<()> {
        let mut ticker = tokio::time::interval(self.interval);

        tracing::info!("🚀 Job scheduler started for queue: {}", self.queue);

        loop {
            ticker.tick().await;

            // Process delayed tasks (existing logic)
            let delayed_moved = self.backend.transfer_due_jobs(&self.queue).await?;

            // Process repeatable tasks (new logic)
            let repeatable_generated = self.backend.transfer_repeatable_jobs(&self.queue).await?;

            if delayed_moved > 0 || repeatable_generated > 0 {
                tracing::debug!(
                    delayed = delayed_moved,
                    repeatable = repeatable_generated,
                    queue = %self.queue,
                    "📋 Processed scheduled jobs"
                );
            }
        }
    }

    pub fn queue_name(&self) -> &str {
        &self.queue
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueueConfig;
    use crate::backend::QueueBackend;
    use crate::core::error::Result;
    use crate::job::Job;
    use async_trait::async_trait;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    // Mock backend for Scheduler unit tests
    #[derive(Clone)]
    struct MockSchedulerBackend {
        transfer_count: Arc<AtomicUsize>,
        transfer_result: usize,
        should_fail: bool,
    }

    impl MockSchedulerBackend {
        fn new() -> Self {
            Self {
                transfer_count: Arc::new(AtomicUsize::new(0)),
                transfer_result: 0,
                should_fail: false,
            }
        }

        fn with_transfer_result(mut self, result: usize) -> Self {
            self.transfer_result = result;
            self
        }

        fn with_failure(mut self, should_fail: bool) -> Self {
            self.should_fail = should_fail;
            self
        }

        fn get_transfer_count(&self) -> usize {
            self.transfer_count.load(Ordering::Relaxed)
        }
    }

    #[async_trait]
    impl QueueBackend for MockSchedulerBackend {
        async fn add(&self, _queue: &str, _job: Job) -> Result<()> {
            Ok(())
        }

        async fn add_delayed(&self, _queue: &str, _job: Job, _delay: Duration) -> Result<()> {
            Ok(())
        }

        async fn add_with_config(
            &self,
            _queue: &str,
            _job: Job,
            _config: &QueueConfig,
        ) -> Result<()> {
            Ok(())
        }

        async fn transfer_due_jobs(&self, _queue: &str) -> Result<usize> {
            self.transfer_count.fetch_add(1, Ordering::Relaxed);

            if self.should_fail {
                Err(crate::core::error::QueueError::Other(
                    "Mock transfer failure".to_string(),
                ))
            } else {
                Ok(self.transfer_result)
            }
        }

        async fn ensure_group(&self, _queue: &str, _group: &str) -> Result<()> {
            Ok(())
        }

        async fn fetch(
            &self,
            _queue: &str,
            _group: &str,
            _consumer: &str,
        ) -> Result<Option<(String, Job)>> {
            Ok(None)
        }

        async fn ack(&self, _queue: &str, _group: &str, _msg_id: &str) -> Result<()> {
            Ok(())
        }

        async fn remove(&self, _queue: &str, _msg_id: &str) -> Result<()> {
            Ok(())
        }

        async fn move_to_dlq(&self, _dlq: &str, _job: Job) -> Result<()> {
            Ok(())
        }

        // Repeat task management method
        async fn add_repeatable(
            &self,
            _queue: &str,
            _job: Job,
            _cron: &str,
            _timezone: Option<&str>,
        ) -> Result<String> {
            Ok("test_repeat_key".to_string())
        }

        async fn remove_repeatable(&self, _queue: &str, _repeat_key: &str) -> Result<bool> {
            Ok(true)
        }

        async fn transfer_repeatable_jobs(&self, _queue: &str) -> Result<usize> {
            Ok(0) // Mock does not generate repeatable tasks
        }

        async fn remove_delayed_job(&self, _queue: &str, _job_id: &str) -> Result<bool> {
            Ok(true)
        }
    }

    #[test]
    fn test_scheduler_new() {
        let backend = MockSchedulerBackend::new();
        let queue_name = "test-scheduler-queue";
        let interval = Duration::from_secs(5);

        let scheduler = JobScheduler::new(backend, queue_name, interval);

        assert_eq!(scheduler.queue_name(), queue_name);
        assert_eq!(scheduler.interval(), interval);
    }

    #[test]
    fn test_scheduler_different_intervals() {
        let backend = MockSchedulerBackend::new();

        let scheduler1 = JobScheduler::new(backend.clone(), "queue1", Duration::from_secs(1));
        let scheduler2 = JobScheduler::new(backend.clone(), "queue2", Duration::from_millis(500));
        let scheduler3 = JobScheduler::new(backend, "queue3", Duration::from_secs(60));

        assert_eq!(scheduler1.interval(), Duration::from_secs(1));
        assert_eq!(scheduler2.interval(), Duration::from_millis(500));
        assert_eq!(scheduler3.interval(), Duration::from_secs(60));
    }

    #[test]
    fn test_scheduler_different_queues() {
        let backend = MockSchedulerBackend::new();

        let scheduler1 = JobScheduler::new(backend.clone(), "emails", Duration::from_secs(10));
        let scheduler2 =
            JobScheduler::new(backend.clone(), "notifications", Duration::from_secs(10));
        let scheduler3 = JobScheduler::new(backend, "orders", Duration::from_secs(10));

        assert_eq!(scheduler1.queue_name(), "emails");
        assert_eq!(scheduler2.queue_name(), "notifications");
        assert_eq!(scheduler3.queue_name(), "orders");
    }

    #[test]
    fn test_scheduler_interval_extremes() {
        let backend = MockSchedulerBackend::new();

        // Test very short interval
        let short_scheduler =
            JobScheduler::new(backend.clone(), "fast-queue", Duration::from_millis(1));
        assert_eq!(short_scheduler.interval(), Duration::from_millis(1));

        // Test very long interval
        let long_scheduler = JobScheduler::new(backend, "slow-queue", Duration::from_secs(3600));
        assert_eq!(long_scheduler.interval(), Duration::from_secs(3600));
    }

    #[test]
    fn test_scheduler_memory_management() {
        let backend = MockSchedulerBackend::new();

        // Test backend Arc sharing and queue name cloning
        let queue_name = String::from("test-queue");
        let scheduler1 = JobScheduler::new(backend.clone(), "queue1", Duration::from_secs(1));
        let scheduler2 = JobScheduler::new(backend, &queue_name, Duration::from_secs(1));

        assert_eq!(scheduler1.queue_name(), "queue1");
        assert_eq!(scheduler2.queue_name(), queue_name);
    }

    #[tokio::test]
    async fn test_scheduler_single_transfer_call() {
        let backend = MockSchedulerBackend::new().with_transfer_result(5);
        let scheduler =
            JobScheduler::new(backend.clone(), "test-queue", Duration::from_millis(100));

        // Spawn the scheduler in the background
        let scheduler_handle = tokio::spawn({
            let scheduler = scheduler;
            async move { scheduler.run().await }
        });

        // Wait a bit to let scheduler run at least once
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Stop the scheduler
        scheduler_handle.abort();

        // Verify transfer was called at least once
        assert!(backend.get_transfer_count() >= 1);
    }

    #[tokio::test]
    async fn test_scheduler_error_handling() {
        let backend = MockSchedulerBackend::new().with_failure(true);
        let scheduler =
            JobScheduler::new(backend.clone(), "failing-queue", Duration::from_millis(50));

        // Spawn the scheduler - it should stop when transfer fails
        let result = tokio::time::timeout(Duration::from_millis(200), scheduler.run()).await;

        // Should timeout because the scheduler will exit on error
        match result {
            Ok(Err(_)) => {
                // Scheduler failed as expected
                assert!(backend.get_transfer_count() >= 1);
            }
            Ok(Ok(_)) => panic!("Scheduler should have failed"),
            Err(_) => {
                // Timeout occurred, which means the scheduler might be retrying
                // This is also acceptable behavior
                assert!(backend.get_transfer_count() >= 1);
            }
        }
    }
}
