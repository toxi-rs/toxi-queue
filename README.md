# toxi-queue

Background jobs for Toxi apps. Define a job as a serializable Rust type,
put it on a queue, and a worker runs it. Failed jobs are retried with
backoff and end up in a dead letter queue when they run out of attempts.
Backends: in-memory, and PostgreSQL and Redis behind features.

## Install

```toml
[dependencies]
toxi-queue = "4"
```

Or through the facade:

```toml
toxi = { version = "4", features = ["queue"] }
```

## Features

| Feature | Default | What it adds |
|---|---|---|
| `postgres` | off | `PostgresBackend`, and sqlx with its Postgres driver |
| `redis` | off | `RedisBackend`, and the `redis` crate |

`MemoryBackend` is always there. For the others:

```toml
toxi-queue = { version = "4", features = ["postgres"] }
# or through the facade: features = ["queue-postgres"] or ["queue-redis"]
```

## Quick start

```rust
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use toxi_queue::{job::JobWrapper, Job, JobResult, Queue, Worker};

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

    fn name() -> &'static str {
        "send_email"
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let queue = Arc::new(Queue::memory());

    let job = SendEmail { to: "user@example.com".into() };
    queue.enqueue(JobWrapper::new(&job)?).await?;

    let handle = Worker::new(queue.clone())
        .register::<SendEmail>()
        .poll_interval(Duration::from_millis(20))
        .no_reclaim()
        .spawn();

    tokio::time::sleep(Duration::from_millis(200)).await;
    handle.shutdown().await;

    assert_eq!(queue.get_stats().await.total_processed, 1);
    Ok(())
}
```

You need `serde` and `async-trait` in your own `Cargo.toml` to define jobs.

## Define a job

Write `perform` (or `perform_with`, below). The rest have defaults.

```rust
use serde::{Deserialize, Serialize};
use std::time::Duration;
use toxi_queue::{Job, JobResult, QueueError};

#[derive(Serialize, Deserialize)]
struct Resize {
    upload_id: u64,
    width: u32,
}

#[async_trait::async_trait]
impl Job for Resize {
    async fn perform(&self) -> JobResult {
        if self.width == 0 {
            return Err(QueueError::JobFailed("width of zero".into()));
        }
        Ok(())
    }

    fn max_retries(&self) -> u32 {
        3
    }

    fn backoff(&self, attempt: u32) -> Duration {
        Duration::from_secs(30 * 2u64.pow(attempt.min(10)))
    }

    fn priority(&self) -> i32 {
        5
    }

    fn name() -> &'static str {
        "resize"
    }
}
```

| Method | Default |
|---|---|
| `max_retries` | `3` total runs |
| `backoff` | `60 * 2^attempt` seconds |
| `priority` | `0`; higher runs first |
| `name` | the Rust type path |

- `max_retries` counts all runs, not extra ones: `3` means three runs, `1`
  means no retry.
- Return `Err` from `perform` to fail the job. The error message is saved
  on the job and shown in the dead letter queue.
- Set `name` to a fixed string. The default is the type path, so moving the
  type would leave already queued jobs with a name no worker knows.
- Backoff is in whole seconds.

## Shared state in a job

A job that needs a database pool, an HTTP client or your app state gets
it from the worker. Set it with `Worker::state` and write `perform_with`
instead of `perform`:

```rust
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use toxi_queue::{Job, JobContext, JobResult, Queue, Worker};

struct AppState {
    from_address: String,
}

#[derive(Serialize, Deserialize)]
struct SendEmail {
    to: String,
}

#[async_trait::async_trait]
impl Job for SendEmail {
    async fn perform_with(&self, ctx: &JobContext) -> JobResult {
        let state = ctx.require::<Arc<AppState>>()?;
        println!("mail from {} to {}", state.from_address, self.to);
        Ok(())
    }

    fn name() -> &'static str {
        "send_email"
    }
}

# fn main() {
let queue = Arc::new(Queue::memory());
let state = Arc::new(AppState { from_address: "noreply@example.com".into() });
let worker = Worker::new(queue).register::<SendEmail>().state(state);
# let _ = worker;
# }
```

- Values are looked up by type, so ask for exactly the type you passed:
  `.state(Arc<AppState>)` is read with `ctx.get::<Arc<AppState>>()`.
- `require` fails the job with a message naming the missing type; `get`
  returns an `Option`.
- `ctx.job_id()`, `ctx.name()` and `ctx.attempt()` describe the run.
- A job with only `perform` keeps working as before.

## Run a worker

`spawn` runs the worker in the background and returns a handle:

```rust
use std::sync::Arc;
use std::time::Duration;
use toxi_queue::{Queue, Worker};

# #[tokio::main]
# async fn main() {
let queue = Arc::new(Queue::memory());
let handle = Worker::new(queue)
    .worker_count(8)
    .poll_interval(Duration::from_millis(50))
    .spawn();

// On shutdown:
handle.shutdown().await;
# }
```

Or `start().await` to run until the process ends.

- `worker_count`: jobs run at once, default 4.
- `poll_interval`: wait after finding an empty queue, default one second.
- `shutdown` lets running jobs finish, then returns. `stop` asks without
  waiting. Dropping the handle does not stop the worker.

Register every job type the worker should run. A job whose name is not
registered fails with a message naming it, so it is never silently
dropped. A job that panics is treated as a failure; it does not stop the
worker.

## Share job types between workers

```rust
# use serde::{Deserialize, Serialize};
# use std::sync::Arc;
# use toxi_queue::{Job, JobRegistry, JobResult, Queue, Worker};
# #[derive(Serialize, Deserialize)] struct SendEmail;
# #[async_trait::async_trait] impl Job for SendEmail {
#     async fn perform(&self) -> JobResult { Ok(()) }
#     fn name() -> &'static str { "send_email" }
# }
# #[derive(Serialize, Deserialize)] struct Resize;
# #[async_trait::async_trait] impl Job for Resize {
#     async fn perform(&self) -> JobResult { Ok(()) }
#     fn name() -> &'static str { "resize" }
# }
let shared = JobRegistry::new().with::<SendEmail>().with::<Resize>();
assert!(shared.knows("send_email"));

let queue = Arc::new(Queue::memory());
let worker = Worker::new(queue).registry(shared);
# let _ = worker;
```

## Dead letter queue

A job that fails on its last attempt moves to the dead letter queue with
its error. Inspect it and requeue jobs once the cause is fixed:

```rust
# use std::sync::Arc;
# use toxi_queue::Queue;
# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
for dead in queue.list_dead_letter().await? {
    println!("{} failed {} times: {:?}", dead.id, dead.attempts, dead.error);
    queue.retry_from_dead_letter(&dead.id).await?;
}
# Ok(())
# }
```

`retry_from_dead_letter` resets the attempt count. `Queue::clear` empties
the queue but not the dead letter queue.

## Priority

Higher priority runs first. Equal priorities run in arrival order. All
backends support it.

```rust
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use toxi_queue::{job::JobWrapper, Job, JobResult, Queue};

#[derive(Serialize, Deserialize)]
struct Ping {
    tag: String,
    prio: i32,
}

#[async_trait::async_trait]
impl Job for Ping {
    async fn perform(&self) -> JobResult { Ok(()) }
    fn priority(&self) -> i32 { self.prio }
}

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
for (tag, prio) in [("routine", 0), ("urgent", 10), ("soon", 5)] {
    queue.enqueue(JobWrapper::new(&Ping { tag: tag.into(), prio })?).await?;
}

let mut order = Vec::new();
while let Some(job) = queue.dequeue().await? {
    order.push(serde_json::from_value::<Ping>(job.payload)?.tag);
}
assert_eq!(order, ["urgent", "soon", "routine"]);
# Ok(())
# }
```

## Delayed and recurring jobs

```rust
# use serde::{Deserialize, Serialize};
# use std::time::Duration;
# use toxi_queue::{job::JobWrapper, Job, JobResult};
# #[derive(Serialize, Deserialize)] struct Nightly;
# #[async_trait::async_trait] impl Job for Nightly {
#     async fn perform(&self) -> JobResult { Ok(()) }
# }
# fn main() -> Result<(), Box<dyn std::error::Error>> {
let in_an_hour = JobWrapper::new(&Nightly)?.with_delay(Duration::from_secs(3600));

// Six fields: second minute hour day-of-month month day-of-week.
let daily = JobWrapper::new(&Nightly)?.with_cron("0 30 2 * * *".to_string())?;
# let _ = (in_an_hour, daily);
# Ok(())
# }
```

A recurring job schedules its next run when a worker completes it. Times
are UTC. See [docs/scheduling.md](https://github.com/toxi-rs/toxi-queue/blob/main/docs/scheduling.md).

## Backends

`RedisBackend` needs the `redis` feature and `PostgresBackend` the
`postgres` feature.

```rust,no_run
use std::sync::Arc;
use toxi_queue::{MemoryBackend, Queue, RedisBackend};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let in_process = Queue::memory();
let also_in_process = Queue::new(Arc::new(MemoryBackend::new()));
let shared = Queue::new(Arc::new(RedisBackend::new("redis://127.0.0.1/", "jobs")?));
# let _ = (in_process, also_in_process, shared);
# Ok(())
# }
```

```rust,no_run
# use std::sync::Arc;
# use toxi_queue::{PostgresBackend, Queue};
# async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
// Creates its tables if they do not exist.
let backend = PostgresBackend::new(pool, "jobs").await?;
let queue = Queue::new(Arc::new(backend));
# let _ = queue;
# Ok(())
# }
```

| Backend | Survives a restart | Shared between processes | Needs |
|---|---|---|---|
| `MemoryBackend` | No | No | nothing |
| `PostgresBackend` | Yes | Yes | a `sqlx::PgPool` |
| `RedisBackend` | Yes | Yes | a Redis URL and a key |

Use memory for tests and work you can afford to lose. Use Postgres if you
already run it. Use Redis for high job volume.

## More

- [docs/scheduling.md](https://github.com/toxi-rs/toxi-queue/blob/main/docs/scheduling.md): delays and cron.
- [docs/operating.md](https://github.com/toxi-rs/toxi-queue/blob/main/docs/operating.md): recovering jobs from crashed
  workers, and what each statistic means.
- [docs/backends.md](https://github.com/toxi-rs/toxi-queue/blob/main/docs/backends.md): how each backend stores jobs.
- [docs/writing-a-backend.md](https://github.com/toxi-rs/toxi-queue/blob/main/docs/writing-a-backend.md): implement
  `QueueBackend` for your own store.

[Docs](https://rust-toxi.dev/docs/toxi-queue) ·
[Repo](https://github.com/toxi-rs/toxi-queue) ·
[Changelog](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)
