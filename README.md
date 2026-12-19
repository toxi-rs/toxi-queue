# toxi-queue

A job queue: enqueue a serialisable job, pull it back off, retry it or push
it to a dead letter queue. Backends are in-memory, Redis and PostgreSQL.

```toml
[dependencies]
toxi-queue = "4"
```

Through the facade it is the `queue` feature, which left `default` in 4.0.0:

```toml
toxi = { version = "4", features = ["queue"] }
```

```rust
use std::sync::Arc;
use serde::{Deserialize, Serialize};
use toxi_queue::{job::JobWrapper, Job, JobResult, Queue};

#[derive(Serialize, Deserialize)]
struct SendEmail {
    to: String,
}

#[async_trait::async_trait]
impl Job for SendEmail {
    async fn perform(&self) -> JobResult {
        println!("sending to {}", self.to);
        Ok(())
    }
}

let queue = Arc::new(Queue::memory());
queue.enqueue(JobWrapper::new(&SendEmail { to: "user@example.com".into() })?).await?;

let job = queue.dequeue().await?.unwrap();
let payload: SendEmail = serde_json::from_value(job.payload)?;
payload.perform().await?;
queue.complete(&job.id).await?;
```

A `JobWrapper` carries a priority, an attempt count, an optional
`scheduled_at` and an optional cron expression. The memory backend honours
priority and release time; `with_cron` computes the next run from the
expression.

## Dispatch is yours to write

`Worker` is the part that is not finished. It polls the queue on an interval
across N tasks and marks whatever it pulls complete. It does not deserialise
the payload and it does not call `Job::perform`, so nothing you enqueue runs
by itself, and the retry, backoff and dead letter paths are methods you call
rather than policy the worker applies. Match on `job.name` and dispatch it
yourself, as the example above does, until that lands.

[Docs](https://rust-toxi.dev/docs/toxi-queue) ·
[Repo](https://github.com/toxi-rs/toxi-queue) ·
[Changelog](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)
