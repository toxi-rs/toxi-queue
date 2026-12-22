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
}

let queue = Arc::new(Queue::memory());
queue.enqueue(JobWrapper::new(&SendEmail { to: "user@example.com".into() })?).await?;

// Runs until the process ends, calling SendEmail::perform on what it pulls.
Worker::new(queue).register::<SendEmail>().start().await;
```

A `JobWrapper` carries a priority, an attempt count, an optional
`scheduled_at` and an optional cron expression. All three backends honour
priority and release time; `with_cron` computes the next run from the
expression and the worker books the one after that when the job completes.

## Registering job types

A queue holds JSON and a name, not Rust types, so the worker needs to be
told which type goes with which name. `Job::name` is that name, defaulting
to the path of the type, and it is written into the wrapper at enqueue time:

```rust
impl Job for SendEmail {
    async fn perform(&self) -> JobResult { ... }

    // Pin it, so moving the type does not strand the jobs already queued.
    fn name() -> &'static str { "send_email" }
}

let worker = Worker::new(queue).register::<SendEmail>().register::<Resize>();
```

Register every type a process is meant to work. A job arriving under a name
nothing is registered for cannot be run, so the worker fails it with that as
the reason and it spends its retries reaching the dead letter queue.

## Failure, retries and the dead letter queue

The worker accounts for whatever the job did:

- `Ok(())` completes it, and a recurring job is booked for its next run.
- `Err(e)` puts it back with `Job::backoff(attempt)` of delay while it has
  attempts left, carrying `e` in `job.error`. `scheduled_at` is a unix
  second, so a backoff under a second is no wait at all.
- A panic is a failure like any other. The job runs on a task of its own,
  so the panic reaches the worker as an error rather than killing the
  polling loop.
- Out of attempts, it goes to the dead letter queue with its error and its
  attempt count, both readable through `list_dead_letter`.

`Job::max_retries` sets the budget, read once at enqueue. An attempt is
counted when the job is handed out, so `max_retries(2)` means two runs.

## Concurrency and shutdown

`worker_count` is the number of polling tasks, each running one job at a
time, so it is also the most jobs this process can have in flight.
`spawn` puts the worker in the background and hands back a handle:

```rust
let handle = Worker::new(queue).register::<SendEmail>().worker_count(8).spawn();
// ... on SIGTERM
handle.shutdown().await;
```

`shutdown` stops the workers taking new jobs and waits for the ones already
running to finish and be accounted for, so an orderly stop leaves nothing
for the reclaim sweep to pick up. `stop()` asks without waiting.

## Jobs nobody finished

`fail` reports what became of the job, because the backend is the only thing
that knows whether attempts remained:

```rust
match queue.fail(&job.id, "upstream timed out".into()).await? {
    Failure::Requeued => {}     // another attempt is waiting
    Failure::DeadLettered => {} // out of attempts
    Failure::Unknown => {}      // nothing was in flight under that id
}
```

A job is in flight from the moment `dequeue` hands it out until `complete`,
`fail`, `retry` or `move_to_dead_letter` accounts for it. A worker that is
killed, OOMed or redeployed in between leaves it there, and `reclaim` puts it
back:

```rust
// Anything held for more than five minutes goes back to pending.
let moved = queue.reclaim(Duration::from_secs(5 * 60)).await?;
```

`Worker` sweeps on its own every quarter of its window, on a 15 minute window
by default. Set the window above the running time of the slowest job you
enqueue, or a job that is still being worked on gets handed to a second worker
as well:

```rust
Worker::new(queue).reclaim_after(Duration::from_secs(60 * 60)).start().await;
```

`no_reclaim()` turns the sweep off if you reclaim somewhere else. Reclaiming
does not count an attempt of its own, so a job that keeps outliving its
workers still runs out of attempts and reaches the dead letter queue.

[Docs](https://rust-toxi.dev/docs/toxi-queue) ·
[Repo](https://github.com/toxi-rs/toxi-queue) ·
[Changelog](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)
