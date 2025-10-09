use thiserror::Error;

pub type Result<T> = std::result::Result<T, QueueError>;

#[derive(Error, Debug)]
pub enum QueueError {
    #[error("Redis error: {0}")]
    Redis(#[from] redis::RedisError),

    #[error("Serde error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("Job execution timed out")]
    Timeout,

    #[error("Other error: {0}")]
    Other(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json;

    #[test]
    fn test_timeout_error() {
        let error = QueueError::Timeout;
        assert_eq!(error.to_string(), "Job execution timed out");
    }

    #[test]
    fn test_other_error() {
        let message = "Custom error message";
        let error = QueueError::Other(message.to_string());
        assert_eq!(error.to_string(), format!("Other error: {}", message));
    }

    #[test]
    fn test_serde_error_conversion() {
        // Create an invalid JSON to trigger a serde error
        let invalid_json = "{invalid_json";
        let serde_error: serde_json::Error =
            serde_json::from_str::<serde_json::Value>(invalid_json).unwrap_err();

        let queue_error: QueueError = serde_error.into();
        match queue_error {
            QueueError::Serde(_) => {
                assert!(queue_error.to_string().starts_with("Serde error:"));
            }
            _ => panic!("Expected Serde error variant"),
        }
    }

    #[test]
    fn test_redis_error_conversion() {
        // Create a Redis error by trying to parse invalid data
        let redis_error = redis::RedisError::from((redis::ErrorKind::TypeError, "Test error"));

        let queue_error: QueueError = redis_error.into();
        match queue_error {
            QueueError::Redis(_) => {
                assert!(queue_error.to_string().starts_with("Redis error:"));
            }
            _ => panic!("Expected Redis error variant"),
        }
    }

    #[test]
    fn test_error_debug() {
        let timeout_error = QueueError::Timeout;
        let debug_str = format!("{:?}", timeout_error);
        assert_eq!(debug_str, "Timeout");

        let other_error = QueueError::Other("test".to_string());
        let debug_str = format!("{:?}", other_error);
        assert!(debug_str.contains("Other"));
        assert!(debug_str.contains("test"));
    }

    #[test]
    fn test_result_type() {
        // Test the Result type alias
        let success: Result<i32> = Ok(42);
        assert!(matches!(success, Ok(42)));

        let failure: Result<i32> = Err(QueueError::Timeout);
        assert!(failure.is_err());

        match failure {
            Err(QueueError::Timeout) => {}
            _ => panic!("Expected Timeout error"),
        }
    }

    #[test]
    fn test_error_chain() {
        // Test that we can chain errors properly
        fn create_serde_error() -> Result<()> {
            let invalid_json = "{invalid";
            let _: serde_json::Value = serde_json::from_str(invalid_json)?;
            Ok(())
        }

        let result = create_serde_error();
        assert!(result.is_err());

        match result.unwrap_err() {
            QueueError::Serde(_) => {}
            _ => panic!("Expected Serde error"),
        }
    }
}
