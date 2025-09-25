use crate::backend::{QueueBackend, redis::RedisBackend};
use crate::core::error::Result;
use crate::job::Job;

pub struct Queue {
    pub name: String,
    backend: RedisBackend,
}

impl Queue {
    pub fn new(_redis_url: &str, name: &str) -> Self {
        Queue {
            name: name.to_string(),
            backend: RedisBackend::new(_redis_url),
        }
    }

    pub async fn add(&self, job: Job) -> Result<()> {
        self.backend.add(self.name.as_str(), job).await?;
        Ok(())
    }
}
