# Running a queue in production

What happens to jobs when a worker crashes, how to fail a job by hand, and
what the statistics mean.

## Jobs from crashed workers

A job is in flight from the moment it is handed out until it completes or
fails. If the worker dies first, the job stays in flight. `reclaim` puts
jobs held longer than a given time back in the queue:

```rust
# use std::sync::Arc;
# use std::time::Duration;
# use toxi_queue::Queue;
# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
let moved = queue.reclaim(Duration::from_secs(5 * 60)).await?;
println!("{moved} job(s) put back");
# Ok(())
# }
```

A `Worker` does this for you. The default window is
`DEFAULT_RECLAIM_AFTER`, fifteen minutes. Change it with `reclaim_after`:

```rust
# use std::sync::Arc;
# use std::time::Duration;
# use toxi_queue::{Queue, Worker};
# let queue = Arc::new(Queue::memory());
let worker = Worker::new(queue).reclaim_after(Duration::from_secs(60 * 60));
assert_eq!(worker.reclaim_window(), Some(Duration::from_secs(3600)));
```

Set the window longer than your slowest job. A job still running past the
window is handed to a second worker.

`no_reclaim()` turns this off, for when you reclaim somewhere else.

A reclaimed job keeps its attempt count, so a job that keeps crashing its
worker still ends up in the dead letter queue.

## Failing a job by hand

Code that dequeues jobs itself, without a `Worker`, reports a failure with
`Queue::fail`. It tells you what happened to the job:

```rust
# use std::sync::Arc;
# use serde::{Deserialize, Serialize};
# use toxi_queue::{job::JobWrapper, Failure, Job, JobResult, Queue};
# #[derive(Serialize, Deserialize)] struct Ping;
# #[async_trait::async_trait] impl Job for Ping {
#     async fn perform(&self) -> JobResult { Ok(()) }
#     fn max_retries(&self) -> u32 { 0 }
# }
# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
queue.enqueue(JobWrapper::new(&Ping)?).await?;
let job = queue.dequeue().await?.expect("a job is waiting");

match queue.fail(&job.id, "upstream timed out".into()).await? {
    Failure::Requeued => println!("another attempt is waiting"),
    Failure::DeadLettered => println!("out of attempts"),
    Failure::Unknown => println!("nothing was in flight under that id"),
}

// max_retries is 0, so the first failure retires it.
assert_eq!(queue.get_stats().await.dead_letter_count, 1);
# Ok(())
# }
```

`Failure::Unknown` means no job with that id was in flight: it was already
completed, already dead lettered, or never existed.

## Statistics

`Queue::get_stats` returns a `QueueStats`:

| Field | What it counts |
|---|---|
| `total_enqueued` | jobs enqueued |
| `total_processed` | jobs completed |
| `total_failed` | failures reported with `fail` |
| `total_retried` | jobs sent back with `retry` |
| `total_reclaimed` | jobs put back by `reclaim` |
| `pending_count` | jobs waiting to run |
| `running_count` | jobs handed out and not yet finished |
| `dead_letter_count` | jobs in the dead letter queue |

The first five only go up. The last three go up and down and never go
below zero. `clear` resets everything except `dead_letter_count`.

These numbers count what this `Queue` value has done in this process. They
are not read from the backend, so with several processes each sees only
its own share, and a new `Queue` starts at zero. For whole-queue numbers,
use `Queue::count_pending` and `Queue::count_running`, which ask the
backend. Use those for backlog alerts.

A `running_count` that keeps rising, with `total_reclaimed` rising too,
usually means workers are dying mid-job.
