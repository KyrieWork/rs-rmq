use std::time::Duration;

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

    async fn transfer_due_jobs(&self, queue: &str) -> Result<usize> {
        let mut conn = self.get_connection().await?;
        let now = chrono::Utc::now().timestamp_millis();
        let delayed_key = format!("delayed:{}", queue);

        let lua_script = r#"
            local delayed_key = KEYS[1]
            local stream_key = KEYS[2]
            local now = tonumber(ARGV[1])

            -- Claim expired tasks
            local jobs = redis.call('ZRANGE', delayed_key, '-inf', now, 'BYSCORE', 'LIMIT', 0, 100)

            -- Delete these tasks
            if #jobs > 0 then
                redis.call('ZREMRANGEBYSCORE', delayed_key, '-inf', now)
            end

            return jobs
        "#;

        let jobs: Vec<String> = redis::cmd("EVAL")
            .arg(lua_script)
            .arg(2) // KEYS[1]=delayed, KEYS[2]=stream
            .arg(&delayed_key)
            .arg(&format!("stream:{}", queue))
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

    async fn ensure_group(&self, queue: &str, group: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let res: redis::RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(queue)
            .arg(group)
            .arg("$")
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
