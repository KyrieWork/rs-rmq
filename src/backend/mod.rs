use crate::QueueConfig;
use crate::core::error::Result;
use crate::job::Job;
use async_trait::async_trait;
use std::time::Duration;

#[async_trait]
pub trait QueueBackend: Send + Sync {
    async fn add(&self, queue: &str, job: Job) -> Result<()>;
    async fn add_with_config(&self, queue: &str, job: Job, config: &QueueConfig) -> Result<()>;
    async fn add_delayed(&self, queue: &str, job: Job, delay: Duration) -> Result<()>;
    async fn transfer_due_jobs(&self, queue: &str) -> Result<usize>;
    async fn ensure_group(&self, queue: &str, group: &str) -> Result<()>;
    async fn fetch(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
    ) -> Result<Option<(String, Job)>>;
    async fn ack(&self, queue: &str, group: &str, msg_id: &str) -> Result<()>;
    async fn remove(&self, queue: &str, msg_id: &str) -> Result<()>;
    async fn move_to_dlq(&self, dlq: &str, job: Job) -> Result<()>;
}

pub mod redis;
