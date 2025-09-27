use crate::backend::QueueBackend;
use crate::core::error::Result;
use crate::job::{Job, JobOptions, QueueConfig};
use std::time::Duration;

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

    pub fn with_config(backend: B, name: &str, config: QueueConfig) -> Self {
        Queue {
            name: name.to_string(),
            backend,
            config,
        }
    }

    pub async fn add(&self, job: Job) -> Result<()> {
        self.backend
            .add_with_config(self.name.as_str(), job, &self.config)
            .await
    }

    pub async fn add_with_options(&self, mut job: Job, options: JobOptions) -> Result<()> {
        // Set job timeout if provided in options
        if let Some(timeout) = options.timeout {
            job.timeout = Some(timeout);
        }

        // Handle delay option
        if let Some(delay) = options.delay {
            self.backend.add_delayed(&self.name, job, delay).await
        } else {
            self.backend.add(&self.name, job).await
        }
    }

    /// Convenience method to add a job with a specific timeout
    pub async fn add_with_timeout(&self, mut job: Job, timeout: Duration) -> Result<()> {
        job.timeout = Some(timeout);
        self.backend.add(&self.name, job).await
    }

    /// Convenience method to add a delayed job with a specific timeout
    pub async fn add_delayed_with_timeout(
        &self,
        mut job: Job,
        delay: Duration,
        timeout: Duration,
    ) -> Result<()> {
        job.timeout = Some(timeout);
        self.backend.add_delayed(&self.name, job, delay).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::QueueBackend;
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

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
        let job = Job::new(json!({"task": "timeout-test"}));
        let timeout = Duration::from_secs(30);

        let result = queue.add_with_timeout(job.clone(), timeout).await;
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
    async fn test_add_with_options_no_delay() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job = Job::new(json!({"task": "options-test"}));
        let timeout = Duration::from_secs(15);
        let options = JobOptions {
            delay: None,
            timeout: Some(timeout),
        };

        let result = queue.add_with_options(job.clone(), options).await;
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
            }
            _ => panic!("Expected Add operation"),
        }
    }

    #[tokio::test]
    async fn test_add_with_options_with_delay() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job = Job::new(json!({"task": "delayed-test"}));
        let delay = Duration::from_secs(5);
        let timeout = Duration::from_secs(20);
        let options = JobOptions {
            delay: Some(delay),
            timeout: Some(timeout),
        };

        let result = queue.add_with_options(job.clone(), options).await;
        assert!(result.is_ok());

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
    async fn test_add_delayed_with_timeout() {
        let backend = MockBackend::new();
        let queue = Queue::new(backend.clone(), "test-queue");
        let job = Job::new(json!({"task": "delayed-timeout-test"}));
        let delay = Duration::from_secs(10);
        let timeout = Duration::from_secs(60);

        let result = queue
            .add_delayed_with_timeout(job.clone(), delay, timeout)
            .await;
        assert!(result.is_ok());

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
            timeout: None,
        };

        let result = queue.add_with_options(job.clone(), options).await;
        assert!(result.is_ok());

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
        let job2 = Job::new(json!({"task": "second"}));

        let _ = queue.add(job1).await;
        let _ = queue.add_with_timeout(job2, Duration::from_secs(10)).await;

        let operations = backend.get_operations();
        assert_eq!(operations.len(), 2);

        // Check that both operations were recorded
        assert!(matches!(operations[0], Operation::Add { .. }));
        assert!(matches!(operations[1], Operation::Add { .. }));
    }
}
