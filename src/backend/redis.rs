use crate::backend::QueueBackend;
use crate::core::error::Result;
use crate::job::Job;
use async_trait::async_trait;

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
                                                }
                                            }
                                        }
                                    }

                                    if let (Some(id), Some(payload)) = (id, payload) {
                                        let json_val: serde_json::Value =
                                            serde_json::from_str(&payload)?;
                                        let job = Job {
                                            id,
                                            payload: json_val,
                                            attempts,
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

        let _: String = redis::cmd("XADD")
            .arg(_queue)
            .arg("*")
            .arg("id")
            .arg(_job.id)
            .arg("payload")
            .arg(payload_str)
            .arg("attempts")
            .arg(_job.attempts.to_string())
            .query_async(&mut conn)
            .await?;

        Ok(())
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

        let _: String = redis::cmd("XADD")
            .arg(dlq)
            .arg("*")
            .arg("id")
            .arg(job.id)
            .arg("payload")
            .arg(payload_str)
            .arg("attempts")
            .arg(job.attempts.to_string())
            .query_async(&mut conn)
            .await?;

        Ok(())
    }
}
