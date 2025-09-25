use crate::backend::QueueBackend;
use crate::core::error::Result;
use crate::job::{Job, JobOptions};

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

    pub async fn add_with_options(&self, job: Job, options: JobOptions) -> Result<()> {
        if let Some(delay) = options.delay {
            self.backend.add_delayed(&self.name, job, delay).await
        } else {
            self.backend.add(&self.name, job).await
        }
    }
}
