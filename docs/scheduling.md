# Scheduled and recurring jobs

Two ways to put a job in the future: once, with a delay, or over and over,
on a cron expression. Both are fields on the `JobWrapper`, and all three
backends honour them.

See the [README](../README.md) for priority, which decides the order among
the jobs that are already due.

## Scheduled jobs

`JobWrapper::with_delay` sets `scheduled_at` to a point in the future. The
job is invisible to `dequeue` until then, whatever its priority:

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

The resolution is one second, since `scheduled_at` is a unix second.

## Recurring jobs

`JobWrapper::with_cron` takes an expression and sets the first release time
from it. When the worker completes a job that carries one, it books the next
run from the same expression and enqueues it:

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

The expression has six fields, not the five of crontab: second, minute,
hour, day of month, month, day of week, with an optional seventh for the
year. `"0 0 * * * *"` is hourly on the hour, `"* * * * * *"` is every
second. Times are UTC.

Two things to know about it.

A recurring job only recurs if a worker completes it. The next run is booked
by the worker when `perform` returns `Ok`, so a job that fails does not
reschedule: it retries, and if it exhausts its attempts it dead letters and
the series stops. There is no separate scheduler process keeping the
sequence alive.

An expression that will not parse is a `QueueError::InvalidCron` from
`with_cron`, naming the expression and what the parser made of it, so a
typo from a configuration file is caught where it is given:

```rust
# use serde::{Deserialize, Serialize};
# use toxi_queue::{job::JobWrapper, Job, JobResult, QueueError};
# #[derive(Serialize, Deserialize)] struct Nightly;
# #[async_trait::async_trait] impl Job for Nightly {
#     async fn perform(&self) -> JobResult { Ok(()) }
# }
# fn main() -> Result<(), Box<dyn std::error::Error>> {
// Five fields, the crontab habit. This one needs six.
let err = JobWrapper::new(&Nightly)?.with_cron("30 2 * * *".to_string());
assert!(matches!(err, Err(QueueError::InvalidCron(_, _))));
# Ok(())
# }
```

An expression that parses but has no occurrence left in it is a different
case and not an error. `scheduled_at` is left unset, so the job runs at
once, and when it completes the worker finds no next run, logs that the job
stops here, and does not enqueue anything further.
