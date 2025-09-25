use crate::backend::QueueBackend;
use crate::core::error::Result;
use crate::job::{Job, JobOptions};
use std::time::Duration;

pub struct Queue<B: QueueBackend + Send + Sync + 'static> {
    pub name: String,
    backend: B,
}

impl<B: QueueBackend + Send + Sync + 'static> Queue<B> {
    pub fn new(backend: B, name: &str) -> Self {
        Queue {
            name: name.to_string(),
            backend,
        }
    }

    pub async fn add(&self, job: Job) -> Result<()> {
        self.backend.add(self.name.as_str(), job).await?;
        Ok(())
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
