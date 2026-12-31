# Scheduled and recurring jobs

Run a job once after a delay, repeatedly on a cron expression, or every N
seconds. All backends support all three.

## Delayed jobs

`JobWrapper::with_delay` holds the job back until the delay passes,
whatever its priority:

```rust
# use serde::{Deserialize, Serialize};
# use std::sync::Arc;
# use std::time::Duration;
# use toxi_queue::{job::JobWrapper, Job, JobResult, Queue};
# #[derive(Serialize, Deserialize)] struct Ping;
# #[async_trait::async_trait] impl Job for Ping {
#     async fn perform(&self) -> JobResult { Ok(()) }
#     fn priority(&self) -> i32 { 100 }
# }
# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
let later = JobWrapper::new(&Ping)?.with_delay(Duration::from_secs(3600));
queue.enqueue(later).await?;

assert!(queue.dequeue().await?.is_none(), "not for another hour");
# Ok(())
# }
```

Delays are in whole seconds.

## Recurring jobs

`JobWrapper::with_cron` schedules the first run from the expression. Each
time a worker completes the job, the next run is queued:

```rust
# use serde::{Deserialize, Serialize};
# use std::sync::Arc;
# use toxi_queue::{job::JobWrapper, Job, JobResult, Queue};
# #[derive(Serialize, Deserialize)] struct Nightly;
# #[async_trait::async_trait] impl Job for Nightly {
#     async fn perform(&self) -> JobResult { Ok(()) }
# }
# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
// second minute hour day-of-month month day-of-week, so: 02:30 every day.
let nightly = JobWrapper::new(&Nightly)?.with_cron("0 30 2 * * *".to_string())?;
assert!(nightly.scheduled_at.is_some());
queue.enqueue(nightly).await?;
# Ok(())
# }
```

The expression has six fields, unlike crontab's five: second, minute,
hour, day of month, month, day of week, plus an optional year.
`"0 0 * * * *"` is hourly on the hour. Times are UTC.

The next run is queued when a run succeeds, and also when a run fails for
good: the failed run goes to the dead letter queue and the series carries
on with the next occurrence.

An expression that does not parse returns `QueueError::InvalidCron` from
`with_cron`:

```rust
# use serde::{Deserialize, Serialize};
# use toxi_queue::{job::JobWrapper, Job, JobResult, QueueError};
# #[derive(Serialize, Deserialize)] struct Nightly;
# #[async_trait::async_trait] impl Job for Nightly {
#     async fn perform(&self) -> JobResult { Ok(()) }
# }
# fn main() -> Result<(), Box<dyn std::error::Error>> {
// Five fields. Six are needed.
let err = JobWrapper::new(&Nightly)?.with_cron("30 2 * * *".to_string());
assert!(matches!(err, Err(QueueError::InvalidCron(_, _))));
# Ok(())
# }
```

An expression with no future occurrence runs the job once, then stops.

## Every N seconds

`JobWrapper::with_interval` runs a job again and again at a fixed gap. The
first run is one interval from now; add `.with_delay(Duration::ZERO)` to
run it at once:

```rust
# use serde::{Deserialize, Serialize};
# use std::sync::Arc;
# use std::time::Duration;
# use toxi_queue::{job::JobWrapper, Job, JobResult, Queue};
# #[derive(Serialize, Deserialize)] struct Heartbeat;
# #[async_trait::async_trait] impl Job for Heartbeat {
#     async fn perform(&self) -> JobResult { Ok(()) }
# }
# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
let heartbeat = JobWrapper::new(&Heartbeat)?
    .with_interval(Duration::from_secs(30))
    .with_delay(Duration::ZERO);
queue.enqueue(heartbeat).await?;
# Ok(())
# }
```

The next run is booked the interval after a run finishes, so runs never
overlap. The interval is in whole seconds. It is stored as `@every 30s`,
and `with_cron("@every 5m")` does the same (units `s`, `m`, `h`, `d`).
