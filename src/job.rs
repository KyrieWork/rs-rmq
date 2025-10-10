use chrono_tz::Tz;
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

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn increment_attempts(&mut self) {
        self.attempts += 1;
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RepeatOptions {
    pub cron: String,
    pub timezone: Option<String>,
}

impl RepeatOptions {
    // Convenient constructor
    pub fn new(cron: &str) -> Self {
        Self {
            cron: cron.to_string(),
            timezone: None, // Default UTC
        }
    }

    pub fn with_timezone(mut self, timezone: &str) -> Self {
        self.timezone = Some(timezone.to_string());
        self
    }

    // Get time zone object
    pub fn get_timezone(&self) -> Result<Tz, crate::core::error::QueueError> {
        match &self.timezone {
            Some(tz_str) => tz_str.parse::<Tz>().map_err(|e| {
                crate::core::error::QueueError::Other(format!("Invalid timezone: {}", e))
            }),
            None => Ok(chrono_tz::UTC),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct JobOptions {
    pub delay: Option<Duration>,
    pub repeat: Option<RepeatOptions>,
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
        let job = Job::new(payload.clone()).with_timeout(timeout);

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
        let job_with_timeout = Job::new(json!({"test": "data"})).with_timeout(timeout);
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
            let job = Job::new(json!({"test": true})).with_timeout(original_duration);
            let serialized = serde_json::to_string(&job).unwrap();
            let deserialized: Job = serde_json::from_str(&serialized).unwrap();

            assert_eq!(deserialized.timeout, Some(original_duration));
        }
    }

    #[test]
    fn test_job_options_with_values() {
        let delay = Duration::from_secs(5);
        let options = JobOptions {
            delay: Some(delay),
            repeat: None,
        };
        assert_eq!(options.delay, Some(delay));
    }

    #[test]
    fn test_job_clone() {
        let job = Job::new(json!({"data": "test"})).with_timeout(Duration::from_secs(10));
        let cloned = job.clone();

        assert_eq!(job.id, cloned.id);
        assert_eq!(job.payload, cloned.payload);
        assert_eq!(job.attempts, cloned.attempts);
        assert_eq!(job.timeout, cloned.timeout);
    }

    #[test]
    fn test_repeat_options_new() {
        let options = RepeatOptions::new("0 9 * * *");
        assert_eq!(options.cron, "0 9 * * *");
        assert_eq!(options.timezone, None);
    }

    #[test]
    fn test_repeat_options_with_timezone() {
        let options = RepeatOptions::new("0 9 * * *").with_timezone("Asia/Shanghai");
        assert_eq!(options.cron, "0 9 * * *");
        assert_eq!(options.timezone, Some("Asia/Shanghai".to_string()));
    }

    #[test]
    fn test_repeat_options_get_timezone_valid() {
        let options = RepeatOptions::new("0 9 * * *").with_timezone("Asia/Shanghai");
        let tz_result = options.get_timezone();
        assert!(tz_result.is_ok());
    }

    #[test]
    fn test_repeat_options_get_timezone_utc_default() {
        let options = RepeatOptions::new("0 9 * * *");
        let tz_result = options.get_timezone();
        assert!(tz_result.is_ok());
        assert_eq!(tz_result.unwrap(), chrono_tz::UTC);
    }

    #[test]
    fn test_job_options_default() {
        let options = JobOptions::default();
        assert_eq!(options.delay, None);
        assert_eq!(options.repeat, None);
    }

    #[test]
    fn test_job_options_with_repeat() {
        let repeat = RepeatOptions::new("0 9 * * *").with_timezone("Asia/Shanghai");
        let options = JobOptions {
            delay: None,
            repeat: Some(repeat.clone()),
        };
        assert_eq!(options.delay, None);
        assert!(options.repeat.is_some());
        assert_eq!(options.repeat.unwrap().cron, repeat.cron);
    }
}
