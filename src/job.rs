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

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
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

#[derive(Debug, Clone)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn test_job_new() {
        let payload = json!({"task": "send_email", "to": "user@example.com"});
        let job = Job::new(payload.clone());

        assert!(!job.id.is_empty());
        assert_eq!(job.payload, payload);
        assert_eq!(job.attempts, 0);
        assert_eq!(job.timeout, None);
    }

    #[test]
    fn test_job_with_timeout() {
        let payload = json!({"task": "process_data"});
        let timeout = Duration::from_secs(30);
        let job = Job::with_timeout(payload.clone(), timeout);

        assert!(!job.id.is_empty());
        assert_eq!(job.payload, payload);
        assert_eq!(job.attempts, 0);
        assert_eq!(job.timeout, Some(timeout));
    }

    #[test]
    fn test_increment_attempts() {
        let payload = json!({"task": "test"});
        let mut job = Job::new(payload);

        assert_eq!(job.attempts, 0);

        job.increment_attempts();
        assert_eq!(job.attempts, 1);

        job.increment_attempts();
        assert_eq!(job.attempts, 2);
    }

    #[test]
    fn test_duration_serialization() {
        // Test None serialization
        let job_no_timeout = Job::new(json!({"test": "data"}));
        let serialized = serde_json::to_string(&job_no_timeout).unwrap();
        let deserialized: Job = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized.timeout, None);

        // Test Some(Duration) serialization
        let timeout = Duration::from_millis(5000);
        let job_with_timeout = Job::with_timeout(json!({"test": "data"}), timeout);
        let serialized = serde_json::to_string(&job_with_timeout).unwrap();
        let deserialized: Job = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized.timeout, Some(timeout));
    }

    #[test]
    fn test_duration_serialization_precision() {
        // Test various durations to ensure precision is maintained
        let durations = vec![
            Duration::from_millis(1),
            Duration::from_millis(100),
            Duration::from_secs(1),
            Duration::from_secs(60),
            Duration::from_millis(1500), // 1.5 seconds
        ];

        for original_duration in durations {
            let job = Job::with_timeout(json!({"test": true}), original_duration);
            let serialized = serde_json::to_string(&job).unwrap();
            let deserialized: Job = serde_json::from_str(&serialized).unwrap();

            assert_eq!(deserialized.timeout, Some(original_duration));
        }
    }

    #[test]
    fn test_job_options_default() {
        let options = JobOptions::default();
        assert_eq!(options.delay, None);
        assert_eq!(options.timeout, None);
    }

    #[test]
    fn test_job_options_with_values() {
        let delay = Duration::from_secs(5);
        let timeout = Duration::from_secs(30);

        let options = JobOptions {
            delay: Some(delay),
            timeout: Some(timeout),
        };

        assert_eq!(options.delay, Some(delay));
        assert_eq!(options.timeout, Some(timeout));
    }

    #[test]
    fn test_job_clone() {
        let job = Job::with_timeout(json!({"data": "test"}), Duration::from_secs(10));
        let cloned = job.clone();

        assert_eq!(job.id, cloned.id);
        assert_eq!(job.payload, cloned.payload);
        assert_eq!(job.attempts, cloned.attempts);
        assert_eq!(job.timeout, cloned.timeout);
    }
}
