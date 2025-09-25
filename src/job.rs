use serde::{Deserialize, Serialize};
use std::time::Duration;
use uuid::Uuid;

// Duration serialization helper for Option<Duration>
mod duration_option_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::time::Duration;

    pub fn serialize<S>(value: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(duration) => duration.as_millis().serialize(serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let millis: Option<u64> = Option::deserialize(deserializer)?;
        Ok(millis.map(Duration::from_millis))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Job {
    pub id: String,
    pub payload: serde_json::Value,
    pub attempts: u32,
    #[serde(with = "duration_option_serde", default)]
    pub timeout: Option<Duration>,
}

impl Job {
    pub fn new(payload: serde_json::Value) -> Self {
        Job {
            id: Uuid::new_v4().to_string(),
            payload,
            attempts: 0,
            timeout: None,
        }
    }

    pub fn with_timeout(payload: serde_json::Value, timeout: Duration) -> Self {
        Job {
            id: Uuid::new_v4().to_string(),
            payload,
            attempts: 0,
            timeout: Some(timeout),
        }
    }

    pub fn increment_attempts(&mut self) {
        self.attempts += 1;
    }
}

#[derive(Debug, Clone)]
pub struct JobOptions {
    pub delay: Option<Duration>,
    pub timeout: Option<Duration>,
}

impl Default for JobOptions {
    fn default() -> Self {
        Self {
            delay: None,
            timeout: None,
        }
    }
}
