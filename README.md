# rs-rmq

A simple and reliable message queue library for Rust, inspired by BullMQ.

[![Crates.io](https://img.shields.io/crates/v/rs-rmq.svg)](https://crates.io/crates/rs-rmq)
[![Documentation](https://docs.rs/rs-rmq/badge.svg)](https://docs.rs/rs-rmq)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## Features

- 🚀 **Async/await** support with Tokio
- 🔄 **Job retries** with configurable backoff strategies
- ⏱️ **Delayed jobs** scheduling
- 🔁 **Repeatable jobs** with Cron expressions and timezone support
- ⏰ **Job timeouts** with automatic handling
- 🔧 **Configurable concurrency** for workers
- 💀 **Dead Letter Queue (DLQ)** for failed jobs
- 📊 **Structured logging** with tracing
- 🔌 **Pluggable backends** (Redis support included)
- 🛡️ **Type-safe** job payloads with serde

## Quick Start

Add rs-rmq to your `Cargo.toml`:

```toml
[dependencies]
rs-rmq = "0.1.0"
tokio = { version = "1", features = ["full"] }
serde_json = "1.0"
tracing = "0.1"
tracing-subscriber = "0.3"
```

### Basic Example

```rust
use rs_rmq::{Job, Queue, Worker, WorkerConfig};
use rs_rmq::backend::redis::RedisBackend;
use serde_json::json;
use tracing_subscriber;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize logging
    tracing_subscriber::fmt::init();
    
    // Create Redis backend
    let redis_backend = RedisBackend::new("redis://127.0.0.1/");
    let queue_name = "email-queue";

    // Create queue and add a job
    let queue = Queue::new(redis_backend.clone(), queue_name);
    queue
        .add(Job::new(json!({
            "task": "send_email",
            "to": "user@example.com",
            "subject": "Welcome!"
        })))
        .await?;

    // Create worker and process jobs
    let worker_config = WorkerConfig::default()
        .with_max_retries(3)
        .with_concurrency(5);
        
    let worker = Worker::new(redis_backend, queue_name)
        .with_config(worker_config);

    worker
        .process(|job| async move {
            println!("Processing job: {:?}", job.payload);
            
            // Your job processing logic here
            match job.payload["task"].as_str() {
                Some("send_email") => {
                    // Send email logic
                    println!("Email sent to: {}", job.payload["to"]);
                    Ok(())
                }
                _ => Err(rs_rmq::core::error::QueueError::Other(
                    "Unknown task".to_string()
                ))
            }
        })
        .await?;

    Ok(())
}
```

## Advanced Usage

### Delayed Jobs

Schedule jobs to run at a specific time in the future:

```rust
use rs_rmq::{Job, JobOptions, Queue};
use rs_rmq::backend::redis::RedisBackend;
use rs_rmq::scheduler::JobScheduler;
use serde_json::json;
use std::time::Duration;

// Create backend and queue
let redis_backend = RedisBackend::new("redis://127.0.0.1/");
let queue = Queue::new(redis_backend.clone(), "delayed-queue");

// Add a delayed job
let job = Job::new(json!({"task": "send_reminder"}));
let options = JobOptions {
    delay: Some(Duration::from_secs(3600)), // 1 hour delay
    repeat: None,
};

queue.add_with_options(job, options).await?;

// Start the scheduler to process delayed jobs
let scheduler = JobScheduler::new(
    redis_backend.clone(),
    "delayed-queue",
    Duration::from_secs(10) // Check interval
);

tokio::spawn(async move {
    scheduler.run().await.unwrap();
});
```

### Repeatable Jobs

Schedule jobs to run repeatedly using Cron expressions with timezone support:

```rust
use rs_rmq::{Job, JobOptions, Queue, job::RepeatOptions};
use rs_rmq::backend::redis::RedisBackend;
use rs_rmq::scheduler::JobScheduler;
use serde_json::json;
use std::time::Duration;

// Create backend and queue
let redis_backend = RedisBackend::new("redis://127.0.0.1/");
let queue = Queue::new(redis_backend.clone(), "repeatable-queue");

// Add a repeatable job - daily at 9 AM Beijing time
let job = Job::new(json!({
    "task": "daily_report",
    "description": "Generate daily business report"
}));

let repeat_options = RepeatOptions::new("0 0 9 * * *")  // Daily at 9 AM
    .with_timezone("Asia/Shanghai");

let options = JobOptions {
    delay: None,
    repeat: Some(repeat_options),
};

let repeat_key = queue.add_with_options(job, options).await?;
println!("Repeatable job created with key: {}", repeat_key);

// Start the scheduler to process repeatable jobs
let scheduler = JobScheduler::new(
    redis_backend.clone(),
    "repeatable-queue",
    Duration::from_secs(10) // Check interval
);

tokio::spawn(async move {
    scheduler.run().await.unwrap();
});

// Remove repeatable job when no longer needed
queue.remove_repeatable(&repeat_key).await?;
```

#### Cron Expression Examples

```rust
// Every minute
RepeatOptions::new("0 * * * * *")

// Every 5 minutes
RepeatOptions::new("0 */5 * * * *")

// Every hour at minute 0
RepeatOptions::new("0 0 * * * *")

// Daily at 9:30 AM
RepeatOptions::new("0 30 9 * * *")

// Weekly on Monday at 10 AM
RepeatOptions::new("0 0 10 * * 1")

// Monthly on the 1st at midnight
RepeatOptions::new("0 0 0 1 * *")
```

#### Timezone Support

```rust
// Use specific timezone
let repeat_options = RepeatOptions::new("0 0 9 * * *")
    .with_timezone("America/New_York");

// Default to UTC if no timezone specified
let repeat_options = RepeatOptions::new("0 0 9 * * *");
```

### Job Timeouts

Configure timeouts at the job or worker level:

```rust
use rs_rmq::{Job, Queue, Worker, WorkerConfig};
use rs_rmq::backend::redis::RedisBackend;
use serde_json::json;
use std::time::Duration;

let redis_backend = RedisBackend::new("redis://127.0.0.1/");
let queue = Queue::new(redis_backend.clone(), "timeout-queue");

// Job-level timeout (overrides worker default)
let job = Job::new(json!({"task": "long_task"}))
    .with_timeout(Duration::from_secs(30));

queue.add(job).await?;

// Worker-level default timeout
let worker_config = WorkerConfig::default()
    .with_job_timeout(Duration::from_secs(60));

let worker = Worker::new(redis_backend, queue_name)
    .with_config(worker_config);
```

### Retry with Backoff

Configure retry strategies with different backoff algorithms:

```rust
use rs_rmq::{Worker, WorkerConfig};
use rs_rmq::backend::redis::RedisBackend;
use rs_rmq::backoff::Backoff;
use std::time::Duration;

let redis_backend = RedisBackend::new("redis://127.0.0.1/");

// Exponential backoff: 1s, 2s, 4s, 8s...
let backoff = Backoff::Exponential {
    base: Duration::from_secs(1),
    factor: 2,
};

// Fixed backoff: 5s between each retry
let backoff = Backoff::Fixed(Duration::from_secs(5));

let worker_config = WorkerConfig::default()
    .with_max_retries(5)
    .with_backoff(backoff);

let worker = Worker::new(redis_backend, "retry-queue")
    .with_config(worker_config);
```

### Dead Letter Queue

Failed jobs are automatically moved to a dead letter queue after exceeding max retries:

```rust
use rs_rmq::{Worker, WorkerConfig};
use rs_rmq::backend::redis::RedisBackend;

let redis_backend = RedisBackend::new("redis://127.0.0.1/");

// Configure custom DLQ name
let worker = Worker::new(redis_backend, "my-queue")
    .with_dlq("my-failed-jobs-queue")
    .with_config(
        WorkerConfig::default().with_max_retries(3)
    );
```

## API Reference

### Core Types

#### `Job`
Represents a job to be processed.

```rust
pub struct Job {
    pub id: String,
    pub payload: serde_json::Value,
    pub attempts: u32,
    pub timeout: Option<Duration>,
}

impl Job {
    pub fn new(payload: serde_json::Value) -> Self
    pub fn with_timeout(self, timeout: Duration) -> Self
    pub fn increment_attempts(&mut self)
}
```

#### `Queue`
Interface for adding jobs to a queue.

```rust
impl<B: QueueBackend> Queue<B> {
    pub fn new(backend: B, name: &str) -> Self
    pub fn with_config(self, config: QueueConfig) -> Self
    pub async fn add(&self, job: Job) -> Result<()>
    pub async fn add_with_options(&self, job: Job, options: JobOptions) -> Result<()>
}
```

#### `Worker`
Processes jobs from a queue.

```rust
impl<B: QueueBackend> Worker<B> {
    pub fn new(backend: B, queue: &str) -> Self
    pub fn with_dlq(self, dlq: &str) -> Self
    pub fn with_config(self, config: WorkerConfig) -> Self
    pub async fn process<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(Job) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
}
```

### Configuration

#### `WorkerConfig`
```rust
pub struct WorkerConfig {
    pub max_retries: u32,        // Default: 3
    pub concurrency: usize,      // Default: 1
    pub backoff: Option<Backoff>,// Default: None (immediate retry)
    pub default_job_timeout: Duration, // Default: 30s
    pub queue_config: QueueConfig,
}
```

#### `QueueConfig`
```rust
pub struct QueueConfig {
    pub remove_on_complete: bool,  // Default: true
    pub max_length: u32,          // Default: 0 (unlimited)
    pub approximate_trim: bool,   // Default: true
}
```

## Examples

The repository includes several examples:

- [`basic_queue.rs`](examples/basic_queue.rs) - Basic job processing
- [`delayed_queue.rs`](examples/delayed_queue.rs) - Delayed job scheduling  
- [`repeatable_queue.rs`](examples/repeatable_queue.rs) - Repeatable jobs with Cron expressions
- [`timeout_queue.rs`](examples/timeout_queue.rs) - Job timeout handling
- [`backoff_queue.rs`](examples/backoff_queue.rs) - Retry with backoff strategies

Run an example:
```bash
cargo run --example basic_queue
```

## Backend Support

Currently supported backends:

- **Redis** - Production-ready Redis backend with stream support

### Redis Setup

```bash
# Run Redis with Docker
docker run -d -p 6379:6379 redis:alpine
```

## Error Handling

rs-rmq uses a comprehensive error type:

```rust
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
```

## Logging

rs-rmq integrates with the `tracing` crate for structured logging:

```rust
use tracing::{info, warn, error};
use tracing_subscriber;

// Initialize logging
tracing_subscriber::fmt::init();

// Worker automatically logs job processing events:
// ✅ Job processed successfully
// ⚠️  Job failed, will retry  
// 🔄 Job scheduled for retry
// 💀 Job exceeded max retries, moved to DLQ
// ⏰ Job execution timed out
```

## Testing

Run the test suite:

```bash
# Unit tests
cargo test

# Integration tests (requires Redis)
docker run -d -p 6379:6379 redis:alpine
cargo test --test integration_*
```

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Acknowledgments

Inspired by [BullMQ](https://github.com/OptimalBits/bull) - the fantastic Node.js job queue library.
