use std::time::Duration;

use crate::QueueConfig;
use crate::backend::QueueBackend;
use crate::core::error::Result;
use crate::job::Job;
use async_trait::async_trait;
use tracing;

#[derive(Clone)]
pub struct RedisBackend {
    pub url: String,
}

impl RedisBackend {
    pub fn new(url: &str) -> Self {
        Self {
            url: url.to_string(),
        }
    }

    pub async fn get_connection(&self) -> Result<redis::aio::MultiplexedConnection> {
        let client = redis::Client::open(self.url.clone())?;
        let conn = client.get_multiplexed_async_connection().await?;
        Ok(conn)
    }

    fn parse_job(value: redis::Value) -> Result<Option<(String, Job)>> {
        match value {
            redis::Value::Array(values) if !values.is_empty() => {
                // 格式: [[stream_name, [[msg_id, [field, value, ...]]]]]
                if let redis::Value::Array(streams) = &values[0] {
                    if streams.len() >= 2 {
                        if let redis::Value::Array(entries) = &streams[1] {
                            if !entries.is_empty() {
                                if let redis::Value::Array(msg) = &entries[0] {
                                    let msg_id = match &msg[0] {
                                        redis::Value::BulkString(b) => {
                                            String::from_utf8_lossy(b).to_string()
                                        }
                                        _ => return Ok(None),
                                    };

                                    let mut id = None;
                                    let mut payload = None;
                                    let mut attempts: u32 = 0;
                                    let mut timeout_str = None;

                                    if let redis::Value::Array(fields) = &msg[1] {
                                        let iter = fields.chunks(2);
                                        for chunk in iter {
                                            if let [
                                                redis::Value::BulkString(field),
                                                redis::Value::BulkString(val),
                                            ] = chunk
                                            {
                                                let field_str = String::from_utf8_lossy(field);
                                                let val_str = String::from_utf8_lossy(val);

                                                if field_str == "id" {
                                                    id = Some(val_str.to_string());
                                                } else if field_str == "payload" {
                                                    payload = Some(val_str.to_string());
                                                } else if field_str == "attempts" {
                                                    attempts = val_str.parse::<u32>().unwrap_or(0);
                                                } else if field_str == "timeout" {
                                                    timeout_str = Some(val_str.to_string());
                                                }
                                            }
                                        }
                                    }

                                    if let (Some(id), Some(payload)) = (id, payload) {
                                        let json_val: serde_json::Value =
                                            serde_json::from_str(&payload)?;

                                        // Parse timeout from Redis field
                                        let timeout = match timeout_str {
                                            Some(ref ts) if ts != "null" => {
                                                ts.parse::<u64>().ok().map(Duration::from_millis)
                                            }
                                            _ => None,
                                        };

                                        let job = Job {
                                            id,
                                            payload: json_val,
                                            attempts,
                                            timeout,
                                        };
                                        return Ok(Some((msg_id, job)));
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }
}

#[async_trait]
impl QueueBackend for RedisBackend {
    async fn add(&self, _queue: &str, _job: Job) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let payload_str = serde_json::to_string(&_job.payload)?;

        let timeout_str = match _job.timeout {
            Some(duration) => duration.as_millis().to_string(),
            None => "null".to_string(),
        };

        let _: String = redis::cmd("XADD")
            .arg(_queue)
            .arg("*")
            .arg("id")
            .arg(_job.id)
            .arg("payload")
            .arg(payload_str)
            .arg("attempts")
            .arg(_job.attempts.to_string())
            .arg("timeout")
            .arg(timeout_str)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }

    async fn add_delayed(&self, queue: &str, job: Job, delay: Duration) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let payload_str = serde_json::to_string(&job)?;
        let score = chrono::Utc::now().timestamp_millis() + delay.as_millis() as i64;

        let _: () = redis::cmd("ZADD")
            .arg(format!("delayed:{}", queue))
            .arg(score)
            .arg(payload_str)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    async fn add_with_config(&self, queue: &str, job: Job, config: &QueueConfig) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let payload_str = serde_json::to_string(&job.payload)?;

        let timeout_str = match job.timeout {
            Some(duration) => duration.as_millis().to_string(),
            None => "null".to_string(),
        };

        let mut cmd = redis::cmd("XADD");
        cmd.arg(queue);

        if config.max_length > 0 {
            cmd.arg("MAXLEN");
            if config.approximate_trim {
                cmd.arg("~");
            }
            cmd.arg(config.max_length);
        }

        let _: String = cmd
            .arg("*")
            .arg("id")
            .arg(job.id)
            .arg("payload")
            .arg(payload_str)
            .arg("attempts")
            .arg(job.attempts.to_string())
            .arg("timeout")
            .arg(timeout_str)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }

    async fn transfer_due_jobs(&self, queue: &str) -> Result<usize> {
        let mut conn = self.get_connection().await?;
        let now = chrono::Utc::now().timestamp_millis();
        let delayed_key = format!("delayed:{}", queue);

        let lua_script = r#"
            local delayed_key = KEYS[1]
            local now = tonumber(ARGV[1])

            local jobs = redis.call('ZRANGEBYSCORE', delayed_key, '-inf', now, 'LIMIT', 0, 100)

            -- Delete these tasks
            if #jobs > 0 then
                redis.call('ZREMRANGEBYSCORE', delayed_key, '-inf', now)
            end

            return jobs
        "#;

        let jobs: Vec<String> = redis::cmd("EVAL")
            .arg(lua_script)
            .arg(1) // Only KEYS[1]=delayed
            .arg(&delayed_key)
            .arg(now)
            .query_async(&mut conn)
            .await?;

        for job_str in &jobs {
            let job: Job = serde_json::from_str(job_str)?;
            tracing::info!(job_id = %job.id, target_queue = %queue, "⏏️ Job transferred to queue");
            self.add(queue, job).await?;
        }

        Ok(jobs.len())
    }

    async fn fetch(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
    ) -> Result<Option<(String, Job)>> {
        let mut conn = self.get_connection().await?;
        let value: redis::Value = redis::cmd("XREADGROUP")
            .arg("GROUP")
            .arg(group)
            .arg(consumer)
            .arg("BLOCK")
            .arg(5000)
            .arg("COUNT")
            .arg(1)
            .arg("STREAMS")
            .arg(queue)
            .arg(">")
            .query_async(&mut conn)
            .await?;

        Self::parse_job(value)
    }

    async fn ack(&self, queue: &str, group: &str, msg_id: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let _: () = redis::cmd("XACK")
            .arg(queue)
            .arg(group)
            .arg(msg_id)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    async fn remove(&self, queue: &str, msg_id: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let _: u32 = redis::cmd("XDEL")
            .arg(queue)
            .arg(msg_id)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    async fn ensure_group(&self, queue: &str, group: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let res: redis::RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(queue)
            .arg(group)
            .arg("0") // Start from beginning of stream, not from "$" (latest)
            .arg("MKSTREAM")
            .query_async(&mut conn)
            .await;

        // If the error contains "BUSYGROUP", it means the group already exists, so we ignore it
        if let Err(e) = res {
            if !e.to_string().contains("BUSYGROUP") {
                return Err(e.into());
            }
        }
        Ok(())
    }

    async fn move_to_dlq(&self, dlq: &str, job: Job) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let payload_str = serde_json::to_string(&job.payload)?;

        let timeout_str = match job.timeout {
            Some(duration) => duration.as_millis().to_string(),
            None => "null".to_string(),
        };

        let _: String = redis::cmd("XADD")
            .arg(dlq)
            .arg("*")
            .arg("id")
            .arg(job.id)
            .arg("payload")
            .arg(payload_str)
            .arg("attempts")
            .arg(job.attempts.to_string())
            .arg("timeout")
            .arg(timeout_str)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::Value as RedisValue;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn test_redis_backend_new() {
        let url = "redis://127.0.0.1:6379/";
        let backend = RedisBackend::new(url);
        assert_eq!(backend.url, url);
    }

    #[test]
    fn test_parse_job_valid_data() {
        // Mock Redis stream response: [[stream_name, [[msg_id, [field1, value1, field2, value2, ...]]]]]
        let redis_response = RedisValue::Array(vec![RedisValue::Array(vec![
            RedisValue::BulkString(b"test-queue".to_vec()), // stream name
            RedisValue::Array(vec![RedisValue::Array(vec![
                RedisValue::BulkString(b"1234567890-0".to_vec()), // message id
                RedisValue::Array(vec![
                    RedisValue::BulkString(b"id".to_vec()),
                    RedisValue::BulkString(b"job-123".to_vec()),
                    RedisValue::BulkString(b"payload".to_vec()),
                    RedisValue::BulkString(b"{\"task\":\"test\"}".to_vec()),
                    RedisValue::BulkString(b"attempts".to_vec()),
                    RedisValue::BulkString(b"0".to_vec()),
                    RedisValue::BulkString(b"timeout".to_vec()),
                    RedisValue::BulkString(b"5000".to_vec()),
                ]),
            ])]),
        ])]);

        let result = RedisBackend::parse_job(redis_response).unwrap();
        assert!(result.is_some());

        let (msg_id, job) = result.unwrap();
        assert_eq!(msg_id, "1234567890-0");
        assert_eq!(job.id, "job-123");
        assert_eq!(job.attempts, 0);
        assert_eq!(job.timeout, Some(Duration::from_millis(5000)));
        assert_eq!(job.payload, json!({"task": "test"}));
    }

    #[test]
    fn test_parse_job_no_timeout() {
        let redis_response = RedisValue::Array(vec![RedisValue::Array(vec![
            RedisValue::BulkString(b"test-queue".to_vec()),
            RedisValue::Array(vec![RedisValue::Array(vec![
                RedisValue::BulkString(b"1234567890-1".to_vec()),
                RedisValue::Array(vec![
                    RedisValue::BulkString(b"id".to_vec()),
                    RedisValue::BulkString(b"job-456".to_vec()),
                    RedisValue::BulkString(b"payload".to_vec()),
                    RedisValue::BulkString(b"{\"task\":\"no_timeout\"}".to_vec()),
                    RedisValue::BulkString(b"attempts".to_vec()),
                    RedisValue::BulkString(b"2".to_vec()),
                    RedisValue::BulkString(b"timeout".to_vec()),
                    RedisValue::BulkString(b"null".to_vec()),
                ]),
            ])]),
        ])]);

        let result = RedisBackend::parse_job(redis_response).unwrap();
        assert!(result.is_some());

        let (msg_id, job) = result.unwrap();
        assert_eq!(msg_id, "1234567890-1");
        assert_eq!(job.id, "job-456");
        assert_eq!(job.attempts, 2);
        assert_eq!(job.timeout, None);
        assert_eq!(job.payload, json!({"task": "no_timeout"}));
    }

    #[test]
    fn test_parse_job_empty_response() {
        let redis_response = RedisValue::Array(vec![]);
        let result = RedisBackend::parse_job(redis_response).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_job_null_response() {
        let redis_response = RedisValue::Nil;
        let result = RedisBackend::parse_job(redis_response).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_job_missing_required_fields() {
        // Missing 'id' field
        let redis_response = RedisValue::Array(vec![RedisValue::Array(vec![
            RedisValue::BulkString(b"test-queue".to_vec()),
            RedisValue::Array(vec![RedisValue::Array(vec![
                RedisValue::BulkString(b"1234567890-2".to_vec()),
                RedisValue::Array(vec![
                    RedisValue::BulkString(b"payload".to_vec()),
                    RedisValue::BulkString(b"{\"task\":\"missing_id\"}".to_vec()),
                    RedisValue::BulkString(b"attempts".to_vec()),
                    RedisValue::BulkString(b"0".to_vec()),
                ]),
            ])]),
        ])]);

        let result = RedisBackend::parse_job(redis_response).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_job_invalid_json_payload() {
        let redis_response = RedisValue::Array(vec![RedisValue::Array(vec![
            RedisValue::BulkString(b"test-queue".to_vec()),
            RedisValue::Array(vec![RedisValue::Array(vec![
                RedisValue::BulkString(b"1234567890-3".to_vec()),
                RedisValue::Array(vec![
                    RedisValue::BulkString(b"id".to_vec()),
                    RedisValue::BulkString(b"job-789".to_vec()),
                    RedisValue::BulkString(b"payload".to_vec()),
                    RedisValue::BulkString(b"{invalid_json".to_vec()),
                    RedisValue::BulkString(b"attempts".to_vec()),
                    RedisValue::BulkString(b"0".to_vec()),
                ]),
            ])]),
        ])]);

        let result = RedisBackend::parse_job(redis_response);
        assert!(result.is_err()); // Should fail due to JSON parsing error
    }

    #[test]
    fn test_parse_job_field_parsing_errors() {
        // Test invalid attempts and timeout in one test to reduce redundancy
        let redis_response = RedisValue::Array(vec![RedisValue::Array(vec![
            RedisValue::BulkString(b"test-queue".to_vec()),
            RedisValue::Array(vec![RedisValue::Array(vec![
                RedisValue::BulkString(b"1234567890-4".to_vec()),
                RedisValue::Array(vec![
                    RedisValue::BulkString(b"id".to_vec()),
                    RedisValue::BulkString(b"job-invalid".to_vec()),
                    RedisValue::BulkString(b"payload".to_vec()),
                    RedisValue::BulkString(b"{\"task\":\"test\"}".to_vec()),
                    RedisValue::BulkString(b"attempts".to_vec()),
                    RedisValue::BulkString(b"not_a_number".to_vec()),
                    RedisValue::BulkString(b"timeout".to_vec()),
                    RedisValue::BulkString(b"invalid_timeout".to_vec()),
                ]),
            ])]),
        ])]);

        let result = RedisBackend::parse_job(redis_response).unwrap();
        assert!(result.is_some());

        let (_, job) = result.unwrap();
        // Should default to 0 when attempts parsing fails
        assert_eq!(job.attempts, 0);
        // Should default to None when timeout parsing fails
        assert_eq!(job.timeout, None);
    }

    #[test]
    fn test_parse_job_complex_payload() {
        let complex_payload = json!({
            "task": "complex_task",
            "data": {
                "nested": {
                    "value": 42,
                    "array": [1, 2, 3]
                }
            },
            "metadata": {
                "priority": "high",
                "tags": ["urgent", "important"]
            }
        });

        let redis_response = RedisValue::Array(vec![RedisValue::Array(vec![
            RedisValue::BulkString(b"complex-queue".to_vec()),
            RedisValue::Array(vec![RedisValue::Array(vec![
                RedisValue::BulkString(b"1234567890-6".to_vec()),
                RedisValue::Array(vec![
                    RedisValue::BulkString(b"id".to_vec()),
                    RedisValue::BulkString(b"complex-job".to_vec()),
                    RedisValue::BulkString(b"payload".to_vec()),
                    RedisValue::BulkString(complex_payload.to_string().as_bytes().to_vec()),
                    RedisValue::BulkString(b"attempts".to_vec()),
                    RedisValue::BulkString(b"3".to_vec()),
                    RedisValue::BulkString(b"timeout".to_vec()),
                    RedisValue::BulkString(b"15000".to_vec()),
                ]),
            ])]),
        ])]);

        let result = RedisBackend::parse_job(redis_response).unwrap();
        assert!(result.is_some());

        let (msg_id, job) = result.unwrap();
        assert_eq!(msg_id, "1234567890-6");
        assert_eq!(job.id, "complex-job");
        assert_eq!(job.attempts, 3);
        assert_eq!(job.timeout, Some(Duration::from_millis(15000)));
        assert_eq!(job.payload, complex_payload);
    }
}
