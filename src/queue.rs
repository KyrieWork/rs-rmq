use crate::backend::QueueBackend;
use crate::core::error::{QueueError, Result};
use crate::job::{Job, JobOptions, RepeatOptions};

#[derive(Debug, Clone, PartialEq)]
pub struct QueueConfig {
    pub remove_on_complete: bool,
    pub max_length: u32,
    pub approximate_trim: bool,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            remove_on_complete: true,
            max_length: 0,
            approximate_trim: true,
        }
    }
}

pub struct Queue<B: QueueBackend + Send + Sync + 'static> {
    pub name: String,
    backend: B,
    pub config: QueueConfig,
}

impl<B: QueueBackend + Send + Sync + 'static> Queue<B> {
    pub fn new(backend: B, name: &str) -> Self {
        Queue {
            name: name.to_string(),
            backend,
            config: QueueConfig::default(),
        }
    }

    pub fn with_config(mut self, config: QueueConfig) -> Self {
        self.config = config;
        self
    }

    pub async fn add(&self, job: Job) -> Result<()> {
        self.backend
            .add_with_config(self.name.as_str(), job, &self.config)
            .await
    }

    pub async fn add_with_options(&self, job: Job, options: JobOptions) -> Result<String> {
        match (options.delay, options.repeat) {
            (Some(delay), None) => {
                // Pure delay task
                let job_id = job.id.clone();
                self.backend.add_delayed(&self.name, job, delay).await?;
                Ok(job_id)
            }
            (None, Some(repeat)) => {
                // Repeat task
                self.backend
                    .add_repeatable(&self.name, job, &repeat.cron, repeat.timezone.as_deref())
                    .await
            }
            (Some(_), Some(_)) => Err(QueueError::Other(
                "Cannot specify both delay and repeat options".to_string(),
            )),
            (None, None) => {
                // Immediate task
                let job_id = job.id.clone();
                self.backend
                    .add_with_config(&self.name, job, &self.config)
                    .await?;
                Ok(job_id)
            }
        }
    }

    pub async fn add_repeatable_job(&self, job: Job, options: RepeatOptions) -> Result<String> {
        self.backend
            .add_repeatable(&self.name, job, &options.cron, options.timezone.as_deref())
            .await
    }

    pub async fn remove_repeatable(&self, repeat_key: &str) -> Result<bool> {
        self.backend.remove_repeatable(&self.name, repeat_key).await
    }

    pub async fn add_cron_job(
        &self,
        job: Job,
        cron: &str,
        timezone: Option<&str>,
    ) -> Result<String> {
        self.backend
            .add_repeatable(&self.name, job, cron, timezone)
            .await
    }

    pub async fn remove_delayed(&self, job_id: &str) -> Result<bool> {
        self.backend.remove_delayed_job(&self.name, job_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::QueueBackend;
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    // Mock backend for testing
    #[derive(Clone)]
    struct MockBackend {
        operations: Arc<Mutex<Vec<Operation>>>,
    }

    #[derive(Debug, Clone, PartialEq)]
    enum Operation {
        Add {
            queue: String,
            job: Job,
        },
        AddDelayed {
            queue: String,
            job: Job,
            delay: Duration,
        },
        TransferDueJobs {
            queue: String,
            count: usize,
        },
        EnsureGroup {
            queue: String,
            group: String,
        },
        Fetch {
            queue: String,
            group: String,
            consumer: String,
        },
        Ack {
            queue: String,
            group: String,
            msg_id: String,
        },
        MoveToDlq {
            dlq: String,
            job: Job,
        },
        AddRepeatable {
            queue: String,
            job: Job,
            cron: String,
            timezone: Option<String>,
        },
        RemoveRepeatable {
            queue: String,
            repeat_key: String,
        },
        TransferRepeatableJobs {
            queue: String,
            count: usize,
        },
        RemoveDelayedJob {
            queue: String,
            job_id: String,
        },
    }

    impl MockBackend {
        fn new() -> Self {
            Self {
                operations: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn get_operations(&self) -> Vec<Operation> {
            self.operations.lock().unwrap().clone()
        }

        fn record_operation(&self, op: Operation) {
            self.operations.lock().unwrap().push(op);
        }
    }

    #[async_trait]
    impl QueueBackend for MockBackend {
        async fn add(&self, queue: &str, job: Job) -> Result<()> {
            self.record_operation(Operation::Add {
                queue: queue.to_string(),
                job,
            });
            Ok(())
        }

        async fn add_delayed(&self, queue: &str, job: Job, delay: Duration) -> Result<()> {
            self.record_operation(Operation::AddDelayed {
                queue: queue.to_string(),
                job,
                delay,
            });
            Ok(())
        }

        async fn add_with_config(
            &self,
            queue: &str,
            job: Job,
            _config: &QueueConfig,
        ) -> Result<()> {
            self.record_operation(Operation::Add {
                queue: queue.to_string(),
                job,
            });
            Ok(())
        }

        async fn transfer_due_jobs(&self, queue: &str) -> Result<usize> {
            self.record_operation(Operation::TransferDueJobs {
                queue: queue.to_string(),
                count: 1,
            });
            Ok(1)
        }

        async fn ensure_group(&self, queue: &str, group: &str) -> Result<()> {
            self.record_operation(Operation::EnsureGroup {
                queue: queue.to_string(),
                group: group.to_string(),
            });
            Ok(())
        }

        async fn fetch(
            &self,
            queue: &str,
            group: &str,
            consumer: &str,
        ) -> Result<Option<(String, Job)>> {
            self.record_operation(Operation::Fetch {
                queue: queue.to_string(),
                group: group.to_string(),
                consumer: consumer.to_string(),
            });
            Ok(None)
        }

        async fn ack(&self, queue: &str, group: &str, msg_id: &str) -> Result<()> {
            self.record_operation(Operation::Ack {
                queue: queue.to_string(),
                group: group.to_string(),
                msg_id: msg_id.to_string(),
            });
            Ok(())
        }

        async fn remove(&self, _queue: &str, _msg_id: &str) -> Result<()> {
            Ok(())
        }

        async fn move_to_dlq(&self, dlq: &str, job: Job) -> Result<()> {
            self.record_operation(Operation::MoveToDlq {
                dlq: dlq.to_string(),
                job,
            });
            Ok(())
        }

        // Repeat task management method
        async fn add_repeatable(
            &self,
            queue: &str,
            job: Job,
            cron: &str,
            timezone: Option<&str>,
        ) -> Result<String> {
            self.record_operation(Operation::AddRepeatable {
                queue: queue.to_string(),
                job,
                cron: cron.to_string(),
                timezone: timezone.map(|s| s.to_string()),
            });
            Ok("test_repeat_key".to_string())
        }

        async fn remove_repeatable(&self, queue: &str, repeat_key: &str) -> Result<bool> {
            self.record_operation(Operation::RemoveRepeatable {
                queue: queue.to_string(),
                repeat_key: repeat_key.to_string(),
            });
            Ok(true)
        }

        async fn transfer_repeatable_jobs(&self, queue: &str) -> Result<usize> {
            self.record_operation(Operation::TransferRepeatableJobs {
                queue: queue.to_string(),
                count: 0,
            });
            Ok(0)
        }

        async fn remove_delayed_job(&self, queue: &str, job_id: &str) -> Result<bool> {
            self.record_operation(Operation::RemoveDelayedJob {
                queue: queue.to_string(),
                job_id: job_id.to_string(),
            });
            Ok(true)
        }
    }

    #[tokio::test]
    async fn test_queue_new() {
        let backend = MockBackend::new();
        let queue_name = "test-queue";
        let queue = Queue::new(backend, queue_name);

        assert_eq!(queue.name, queue_name);
    }

    #[tokio::test]
    async fn test_add_job() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job = Job::new(json!({"task": "test"}));

        let result = queue.add(job.clone()).await;
        assert!(result.is_ok());

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 1);

        match &operations[0] {
            Operation::Add {
                queue,
                job: recorded_job,
            } => {
                assert_eq!(queue, "test-queue");
                assert_eq!(recorded_job.id, job.id);
                assert_eq!(recorded_job.payload, job.payload);
            }
            _ => panic!("Expected Add operation"),
        }
    }

    #[tokio::test]
    async fn test_add_with_timeout() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let timeout = Duration::from_secs(30);
        let job = Job::new(json!({"task": "timeout-test"})).with_timeout(timeout);

        let result = queue.add(job.clone()).await;
        assert!(result.is_ok());

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 1);

        match &operations[0] {
            Operation::Add {
                queue,
                job: recorded_job,
            } => {
                assert_eq!(queue, "test-queue");
                assert_eq!(recorded_job.timeout, Some(timeout));
                assert_eq!(recorded_job.payload, job.payload);
            }
            _ => panic!("Expected Add operation"),
        }
    }

    #[tokio::test]
    async fn test_add_with_options_with_delay() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let delay = Duration::from_secs(5);
        let timeout = Duration::from_secs(20);
        let job = Job::new(json!({"task": "delayed-test"})).with_timeout(timeout);
        let options = JobOptions {
            delay: Some(delay),
            repeat: None,
        };

        let result = queue.add_with_options(job.clone(), options).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), job.id);

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 1);

        match &operations[0] {
            Operation::AddDelayed {
                queue,
                job: recorded_job,
                delay: recorded_delay,
            } => {
                assert_eq!(queue, "test-queue");
                assert_eq!(recorded_job.timeout, Some(timeout));
                assert_eq!(*recorded_delay, delay);
            }
            _ => panic!("Expected AddDelayed operation"),
        }
    }

    #[tokio::test]
    async fn test_add_with_options_only_delay() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job = Job::new(json!({"task": "only-delay-test"}));
        let delay = Duration::from_secs(3);
        let options = JobOptions {
            delay: Some(delay),
            repeat: None,
        };

        let result = queue.add_with_options(job.clone(), options).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), job.id);

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 1);

        match &operations[0] {
            Operation::AddDelayed {
                queue,
                job: recorded_job,
                delay: recorded_delay,
            } => {
                assert_eq!(queue, "test-queue");
                assert_eq!(recorded_job.timeout, None); // Should preserve original timeout (None)
                assert_eq!(*recorded_delay, delay);
            }
            _ => panic!("Expected AddDelayed operation"),
        }
    }

    #[tokio::test]
    async fn test_multiple_operations() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "multi-test-queue");

        // Add multiple jobs
        let job1 = Job::new(json!({"task": "first"}));
        let job2 = Job::new(json!({"task": "second"})).with_timeout(Duration::from_secs(10));

        let _ = queue.add(job1).await;
        let _ = queue.add(job2).await;

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 2);

        // Check that both operations were recorded
        assert!(matches!(operations[0], Operation::Add { .. }));
        assert!(matches!(operations[1], Operation::Add { .. }));
    }

    #[tokio::test]
    async fn test_add_with_options_repeat() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job = Job::new(json!({"task": "repeat-test"}));
        let repeat = RepeatOptions::new("0 9 * * *").with_timezone("Asia/Shanghai");
        let options = JobOptions {
            delay: None,
            repeat: Some(repeat.clone()),
        };

        let result = queue.add_with_options(job.clone(), options).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "test_repeat_key");

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 1);

        match &operations[0] {
            Operation::AddRepeatable {
                queue: queue_name,
                job: recorded_job,
                cron,
                timezone,
            } => {
                assert_eq!(queue_name, "test-queue");
                assert_eq!(recorded_job.id, job.id);
                assert_eq!(cron, "0 9 * * *");
                assert_eq!(timezone, &Some("Asia/Shanghai".to_string()));
            }
            _ => panic!("Expected AddRepeatable operation"),
        }
    }

    #[tokio::test]
    async fn test_add_with_options_both_delay_and_repeat() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job = Job::new(json!({"task": "conflict-test"}));
        let repeat = RepeatOptions::new("0 9 * * *");
        let options = JobOptions {
            delay: Some(Duration::from_secs(5)),
            repeat: Some(repeat),
        };

        let result = queue.add_with_options(job.clone(), options).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Cannot specify both delay and repeat")
        );
    }

    #[tokio::test]
    async fn test_remove_repeatable() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let repeat_key = "test_repeat_key";

        let result = queue.remove_repeatable(repeat_key).await;
        assert!(result.is_ok());
        assert!(result.unwrap());

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 1);

        match &operations[0] {
            Operation::RemoveRepeatable {
                queue: queue_name,
                repeat_key: recorded_key,
            } => {
                assert_eq!(queue_name, "test-queue");
                assert_eq!(recorded_key, repeat_key);
            }
            _ => panic!("Expected RemoveRepeatable operation"),
        }
    }

    #[tokio::test]
    async fn test_remove_delayed() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job_id = "test_job_id";

        let result = queue.remove_delayed(job_id).await;
        assert!(result.is_ok());
        assert!(result.unwrap());

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 1);

        match &operations[0] {
            Operation::RemoveDelayedJob {
                queue: queue_name,
                job_id: recorded_id,
            } => {
                assert_eq!(queue_name, "test-queue");
                assert_eq!(recorded_id, job_id);
            }
            _ => panic!("Expected RemoveDelayedJob operation"),
        }
    }
}
