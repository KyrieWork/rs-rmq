use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Job {
    pub id: String,
    pub payload: serde_json::Value,
    pub attempts: u32,
}

impl Job {
    pub fn new(payload: serde_json::Value) -> Self {
        Job {
            id: Uuid::new_v4().to_string(),
            payload,
            attempts: 0,
        }
    }

    pub fn increment_attempts(&mut self) {
        self.attempts += 1;
    }
}

#[derive(Debug, Clone)]
pub struct JobOptions {
    pub delay: Option<std::time::Duration>,
}

impl Default for JobOptions {
    fn default() -> Self {
        Self { delay: None }
    }
}
