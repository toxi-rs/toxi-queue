# toxi-queue

A background job system. You define a job as a serialisable Rust type, put
it on a queue, and a worker somewhere else pulls it off and runs it. If it
fails the worker puts it back; if it keeps failing the worker stops trying
and leaves it in a dead letter queue with the reason. Backends are
in-memory, PostgreSQL and Redis.

```toml
[dependencies]
toxi-queue = "4"
```

Through the facade it is the `queue` feature, which left `default` in 4.0.0:

```toml
toxi = { version = "4", features = ["queue"] }
```

## Contents

- [The shortest complete program](#the-shortest-complete-program)
- [Defining a job](#defining-a-job)
- [Naming a job, and why it is an associated function](#naming-a-job-and-why-it-is-an-associated-function)
- [The registry and how the worker dispatches](#the-registry-and-how-the-worker-dispatches)
- [Failure, backoff and the dead letter queue](#failure-backoff-and-the-dead-letter-queue)
- [Panics](#panics)
- [Running the worker, and stopping it](#running-the-worker-and-stopping-it)
- [Priority](#priority)
- [Scheduled jobs](#scheduled-jobs)
- [Recurring jobs](#recurring-jobs)
- [Jobs nobody finished](#jobs-nobody-finished)
- [Failure, and who knows what happened](#failure-and-who-knows-what-happened)
- [Statistics](#statistics)
- [Choosing a backend](#choosing-a-backend)
- [Writing a backend of your own](#writing-a-backend-of-your-own)

Two longer pieces live beside this file:

- [docs/backends.md](docs/backends.md): what each backend stores, where an
  in-flight job lives in it, key and table layout, and operational notes.
- [docs/writing-a-backend.md](docs/writing-a-backend.md): a complete working
  `QueueBackend` implementation, built up method by method.

## The shortest complete program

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

Three things are going on there, and the rest of this file is about them:
the job type, the queue it is serialised onto, and the worker that turns
the serialised form back into the type and runs it.

## Defining a job

`Job` is the trait your type implements. Only `perform` is required:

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

    // Three runs in total. See the note below the table.
    fn max_retries(&self) -> u32 {
        3
    }

    // Thirty seconds, then a minute, then two, rather than the default
    // sixty seconds doubling.
    fn backoff(&self, attempt: u32) -> Duration {
        Duration::from_secs(30 * 2u64.pow(attempt.min(10)))
    }

    // Higher runs first. The default is 0.
    fn priority(&self) -> i32 {
        5
    }

    fn name() -> &'static str {
        "resize"
    }
}
```

The defaults, if you write none of those:

| Method        | Default                                                   |
|---------------|-----------------------------------------------------------|
| `max_retries` | `3`, so three runs in total                                |
| `backoff`     | `60 * 2^attempt` seconds, saturating instead of overflowing |
| `priority`    | `0`                                                        |
| `name`        | `std::any::type_name::<Self>()`                            |

`JobResult` is `Result<(), QueueError>`. Returning `Err` is how you tell the
worker the job did not succeed; the error's `Display` is what ends up in
`job.error` and in the dead letter queue, so make it say something.

**`max_retries` is the total number of runs, not the number of extra ones.**
The attempt is counted when the job is handed out, not when it fails, and
the comparison that decides whether to try again is `attempts <
max_retries`. So a job with `max_retries` of 3 runs three times: handed out
as attempt 1, 2 and 3, and retired on the third failure. `max_retries` of 1
gives one run and no retry, and `max_retries` of 0 retires the job on its
first failure.

## Naming a job, and why it is an associated function

A queue holds a name and a blob of JSON. It does not hold a Rust type.
Something has to turn `{"to":"user@example.com"}` plus the string
`"send_email"` back into a `SendEmail` before anything can run, and that
lookup happens before there is an instance to ask. So the name is an
associated function:

```rust
# use serde::{Deserialize, Serialize};
# use toxi_queue::{Job, JobResult};
# #[derive(Serialize, Deserialize)]
# struct SendEmail;
#[async_trait::async_trait]
impl Job for SendEmail {
    async fn perform(&self) -> JobResult { Ok(()) }

    // No &self.
    fn name() -> &'static str {
        "send_email"
    }
}
```

`JobWrapper::new` calls `J::name()` and writes the result into the wrapper
at enqueue time. The worker reads it back and looks it up in the registry.

The default is `std::any::type_name::<Self>()`, which is the Rust path of
the type. That moves when the type moves. If a job can be sitting in a
Postgres or Redis queue while you refactor the module it lives in, pin the
name to a string literal, as above, or the jobs already queued arrive under
a name nothing answers to.

Two types registered under the same name is not an error: the second
`register` call replaces the first.

## The registry and how the worker dispatches

`JobRegistry` maps a name to something that can decode a payload and run it.
`Worker::register::<J>()` adds one entry. You can also build the registry
separately and hand it over, which is how several workers share one set:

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
# fn main() {
let shared = JobRegistry::new().with::<SendEmail>().with::<Resize>();
assert!(shared.knows("send_email"));
assert_eq!(shared.names().count(), 2);

let queue = Arc::new(Queue::memory());
let worker = Worker::new(queue).registry(shared);
# let _ = worker;
# }
```

One polling task does this, over and over:

1. `Queue::dequeue`. Nothing waiting, sleep for `poll_interval` and go round.
2. Look the job's `name` up in the registry.
3. Spawn a task, decode the payload into the registered type, read the
   job's `backoff` for this attempt, call `perform`.
4. Account for the result.

Each of steps 2 and 3 can fail before `perform` is ever reached, and both
count as the job failing:

| What happened                     | The error the job carries                     |
|-----------------------------------|-----------------------------------------------|
| Nothing registered under the name | `no job type is registered under "resize"`    |
| The payload will not decode       | `payload does not decode as resize: ...`      |
| `perform` returned `Err(e)`       | `e.to_string()`, so `JobFailed("x")` reads `Job failed: x` |
| `perform` panicked                | `panicked: <the panic message>`               |
| The task was cancelled            | `the job was cancelled before it finished`    |

So a worker that is missing a `register` call does not quietly succeed and
does not quietly drop the job: the job fails, retries, and lands in the dead
letter queue saying exactly which name had nowhere to go. A worker started
with an empty registry logs a warning at startup saying the same thing.

Register every job type that this process is meant to work. A process that
only handles emails does not need `Resize` registered, but then nothing
must route resize jobs to it.

## Failure, backoff and the dead letter queue

When a job fails, the worker:

1. Writes the error into `job.error` and stamps `job.last_run_at`.
2. Asks whether attempts remain. `JobWrapper::should_retry` is `attempts <
   max_retries`.
3. If they do: sets `scheduled_at` to now plus the job's own
   `backoff(attempts)` and calls `Queue::retry`.
4. If they do not: sets the status to `DeadLetter` and calls
   `Queue::move_to_dead_letter`, so the wrapper lands in the dead letter
   queue carrying its error and its attempt count.

The backoff comes from the job itself, read as soon as the payload decodes
and before `perform` runs, so a job that panics still waits the interval it
asked for. If the backoff could not be read, because nothing was registered
or the payload did not decode, the worker falls back to
`JobWrapper::calculate_backoff`, which is the same default curve.

`scheduled_at` is a unix second, so a backoff under one second is no wait at
all. If you want a sub-second retry you will get an immediate one.

Reading the dead letter queue, and putting something back from it:

```rust
# use std::sync::Arc;
# use toxi_queue::Queue;
# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let queue = Arc::new(Queue::memory());
for dead in queue.list_dead_letter().await? {
    println!("{} failed {} times: {:?}", dead.id, dead.attempts, dead.error);
    // Fixed the cause? Put it back. Attempts reset to zero.
    queue.retry_from_dead_letter(&dead.id).await?;
}
# Ok(())
# }
```

`retry_from_dead_letter` clears the attempt count and the error and
enqueues the job again, so it gets its whole budget back.

`Queue::clear` empties the queue. It does not empty the dead letter queue,
on any backend.

## Panics

Every job runs on a task of its own, which is what keeps a panic in one job
away from the polling loop. The panic is caught, turned into
`panicked: <message>`, and from there it is an ordinary failure: retried
while attempts remain, dead lettered when they run out.

So a job that panics every time costs you its retry budget and then sits in
the dead letter queue with the panic message. It does not stop the worker,
and it does not stop the jobs behind it.

## Running the worker, and stopping it

`start` runs until the process ends:

```rust,no_run
# use std::sync::Arc;
# use serde::{Deserialize, Serialize};
# use toxi_queue::{Job, JobResult, Queue, Worker};
# #[derive(Serialize, Deserialize)] struct SendEmail;
# #[async_trait::async_trait] impl Job for SendEmail {
#     async fn perform(&self) -> JobResult { Ok(()) }
# }
# #[tokio::main]
# async fn main() {
# let queue = Arc::new(Queue::memory());
Worker::new(queue).register::<SendEmail>().start().await;
# }
```

`spawn` puts it in the background and hands back a `WorkerHandle`:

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

// ... on SIGTERM
handle.shutdown().await;
# }
```

`worker_count` is the number of polling tasks, four by default. Each runs
one job at a time, so it is also the most jobs this process can have in
flight at once.

`poll_interval` is how long a task waits after finding nothing, one second
by default. It is not a delay between jobs: a task that finds work goes
straight round again.

`shutdown` asks the tasks to stop and then waits for them. A job already
running is run to the end and accounted for before its task exits, so an
orderly stop strands nothing and leaves nothing for a reclaim sweep to
pick up. `stop()` asks without waiting, and leaves the handle usable.

The stop flag is a watch channel held by the worker, not by the handle, so
dropping the handle does not stop the workers, and a stop raised while
every task is busy is still seen when they come round.

## Priority

`Job::priority` is copied onto the wrapper at enqueue time. Higher runs
first, and jobs of equal priority run in the order they arrived. All three
backends honour it.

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

Priority is set when the job is enqueued and is not reconsidered later. A
job that fails and goes back keeps the position in its own priority band
that it had, rather than going to the back of the whole queue.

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
let nightly = JobWrapper::new(&Nightly)?.with_cron("0 30 2 * * *".to_string());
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

An expression that will not parse does not raise an error at `with_cron`.
`scheduled_at` is left unset, so the job runs at once, and when it completes
the worker finds no next run, logs that the job stops here, and does not
enqueue anything further. Validate the expression yourself if it comes from
configuration.

## Jobs nobody finished

A job is in flight from the moment `dequeue` hands it out until `complete`,
`fail`, `retry` or `move_to_dead_letter` accounts for it. A worker that is
killed, OOMed or rolled out from under a running job never gets to the
accounting step, and the job stays in flight with nobody working it.

`reclaim` is what gets it back. It returns everything held longer than the
window you give it to the pending state and reports how many moved:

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

A `Worker` sweeps on its own. The default window is
`DEFAULT_RECLAIM_AFTER`, fifteen minutes, and the sweep runs every quarter
of the window, clamped to at most once a minute:

```rust
# use std::sync::Arc;
# use std::time::Duration;
# use toxi_queue::{Queue, Worker};
# fn main() {
# let queue = Arc::new(Queue::memory());
let worker = Worker::new(queue).reclaim_after(Duration::from_secs(60 * 60));
assert_eq!(worker.reclaim_window(), Some(Duration::from_secs(3600)));
# }
```

**Set the window above the running time of your slowest job.** The window is
measured from the moment the job was handed out, and the backend cannot tell
a worker that died from one that is simply taking a long time. A window
shorter than your slowest job hands that job to a second worker while the
first is still running it.

`no_reclaim()` turns the sweep off, for a deployment that reclaims from
somewhere else. With no sweep anywhere, a job whose worker died stays in
flight until something calls `Queue::reclaim`.

Reclaiming does not count an attempt of its own. The attempt the job was
handed out for is already counted, and the next `dequeue` counts the next
one, so a job that keeps outliving its workers still runs out of attempts
and reaches the dead letter queue rather than cycling forever.

## Failure, and who knows what happened

`Queue::fail` is the direct route for code that holds a job and has decided
it failed, without going through a `Worker`. It returns what the backend
did with it:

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

// max_retries of 0, so the first failure retires it.
assert_eq!(queue.get_stats().await.dead_letter_count, 1);
# Ok(())
# }
```

The verdict comes from the backend because the backend is the only thing
that knows. The attempt count lives in the backend, in a Postgres column, a
Redis hash or a memory lease, and it is the backend that compares it to the
job's limit and decides between another attempt and the dead letter queue.
A caller cannot work it out from the wrapper it is holding, which was
frozen at enqueue time.

Which is why `Queue::fail` can move `dead_letter_count` rather than only
`total_failed`: it is told which of the two happened.

`Failure::Unknown` means nothing was in flight under that id. No job moved
and no gauge moved. You get it from failing an id that was already
completed, already dead lettered, or never existed.

Note that a `Worker` does not take this route. It calls `Queue::retry` or
`Queue::move_to_dead_letter` directly, because it has the decoded job and
the job's own backoff in hand and wants to set the retry delay. `Queue::fail`
is for the other callers.

## Statistics

`Queue::get_stats` returns a `QueueStats` snapshot. Five counters that only
go up, and three gauges that go up and down:

| Field               | Kind    | What it counts                                        |
|---------------------|---------|-------------------------------------------------------|
| `total_enqueued`    | Counter | Calls to `enqueue` that succeeded                      |
| `total_processed`   | Counter | Calls to `complete` that succeeded                     |
| `total_failed`      | Counter | Calls to `fail` that moved a job, either way           |
| `total_retried`     | Counter | Calls to `retry` that succeeded                        |
| `total_reclaimed`   | Counter | Jobs put back to pending by `reclaim`, summed          |
| `pending_count`     | Gauge   | Enqueued or put back, and not yet handed out           |
| `running_count`     | Gauge   | Handed out by `dequeue` and not yet accounted for      |
| `dead_letter_count` | Gauge   | Retired to the dead letter queue                       |

Which call moves which:

| Call                               | Effect                                                |
|------------------------------------|-------------------------------------------------------|
| `enqueue`                          | `total_enqueued` +1, `pending_count` +1                |
| `dequeue`, when it returns a job   | `pending_count` -1, `running_count` +1                 |
| `complete`                         | `total_processed` +1, `running_count` -1               |
| `fail` returning `Requeued`        | `total_failed` +1, `running_count` -1, `pending_count` +1 |
| `fail` returning `DeadLettered`    | `total_failed` +1, `running_count` -1, `dead_letter_count` +1 |
| `fail` returning `Unknown`         | nothing moves                                          |
| `retry`                            | `total_retried` +1, `running_count` -1, `pending_count` +1 |
| `move_to_dead_letter`              | `dead_letter_count` +1, `running_count` -1             |
| `reclaim` returning n              | `total_reclaimed` +n, `running_count` -n, `pending_count` +n |
| `clear`                            | everything back to zero                                |

Two things to hold on to.

**These are counted in this process, by this `Queue`, as it makes the
calls.** They are not read back from the backend. Two processes working one
Postgres queue each see their own half of the traffic, and a `Queue`
constructed fresh starts at zero over a queue that is already full. For a
figure that covers the whole queue, count rows in the backend.

**The gauges saturate at zero rather than going negative.** A `complete` for
a job this `Queue` never dequeued leaves `running_count` at 0 rather than
underflowing. So the gauges are a good signal and a poor ledger: a
`running_count` that only climbs means jobs are being handed out and not
accounted for, which is the shape of workers dying mid-job, and
`total_reclaimed` climbing beside it confirms it.

Note that `clear` zeroes `dead_letter_count` along with everything else,
while the dead letter queue itself keeps its contents.

## Choosing a backend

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
// Creates the table, its dead letter table and the dequeue index if they
// are not there already.
let backend = PostgresBackend::new(pool, "jobs").await?;
let queue = Queue::new(Arc::new(backend));
# let _ = queue;
# Ok(())
# }
```

| Backend      | Survives a restart | Shared between processes | Needs                 |
|--------------|--------------------|--------------------------|-----------------------|
| `MemoryBackend` | No              | No                       | Nothing                |
| `PostgresBackend` | Yes           | Yes                      | A `sqlx::PgPool`       |
| `RedisBackend`  | Redis durability  | Yes                      | A Redis URL and a key  |

Pick memory for tests and for single process work you can afford to lose.
Pick Postgres when you already run one and want the jobs in the same
transaction log as the rest of your data. Pick Redis for throughput.

All three pass the same contract tests, in `tests/battletest/contract.rs`:
enqueue and dequeue, completion, attempt counting across redeliveries,
priority ordering, FIFO within a priority, scheduled release, dead
lettering with the attempt count and the error, retry out of the dead
letter queue, clear, and two concurrent workers never being handed the same
job.

See [docs/backends.md](docs/backends.md) for what each one stores, and how
an in-flight job is represented in it.

## Writing a backend of your own

`QueueBackend` is public, and a backend outside this crate is a first class
citizen: `Queue::new` takes an `Arc<dyn QueueBackend>` and has no idea where
it came from. If you want SQLite, NATS, DynamoDB or a mock that fails on
demand, implement the trait.

The twelve methods:

| Method                   | Contract                                                        |
|--------------------------|------------------------------------------------------------------|
| `enqueue`                | Store the job as pending. Honour `priority` and `scheduled_at`.   |
| `dequeue`                | Hand out the highest priority due job, count the attempt, hold it in flight. |
| `complete`               | Release the job. It must not come back.                           |
| `fail`                   | Count it against the limit, requeue or retire, and say which.     |
| `retry`                  | Put the caller's copy back without counting an attempt.           |
| `move_to_dead_letter`    | Retire the caller's copy, error and attempt count included.       |
| `list_dead_letter`       | Everything retired, with `attempts`, `error` and a `DeadLetter` status. |
| `retry_from_dead_letter` | Take it out, reset attempts and error, enqueue it again.          |
| `reclaim`                | Put back everything in flight longer than the window, and count it. |
| `clear`                  | Empty the queue. The dead letter queue is left alone.             |

Two of them deserve a paragraph each.

**`fail` returns `Failure`, not `()`.** The backend holds the attempt count,
so the backend is the only thing that can compare it to the job's
`max_retries` and decide. Return `Failure::Requeued` if the job went back on
the queue, `Failure::DeadLettered` if it was retired, and `Failure::Unknown`
if nothing was in flight under that id. `Queue::fail` moves
`dead_letter_count` or `pending_count` on the strength of that answer, so a
backend that always reports `Requeued` makes the stats lie.

**`reclaim` is a required method, with no default.** A default returning
`Ok(0)` would compile, and would mean a job whose worker died is never seen
again, silently, in a backend whose author never thought about it. That is
the exact failure the method exists to remove, so the trait makes you say
what your backend does. If your storage genuinely cannot express it, return
an error that says so, rather than `Ok(0)`.

The skeleton:

```rust
use async_trait::async_trait;
use std::time::Duration;
use toxi_queue::job::JobWrapper;
use toxi_queue::{Failure, QueueBackend, QueueError, Result};

struct MyBackend;

#[async_trait]
impl QueueBackend for MyBackend {
    async fn enqueue(&self, _job: JobWrapper) -> Result<()> { todo!() }
    async fn dequeue(&self) -> Result<Option<JobWrapper>> { todo!() }
    async fn complete(&self, _job_id: &str) -> Result<()> { todo!() }
    async fn fail(&self, _job_id: &str, _error: String) -> Result<Failure> { todo!() }
    async fn retry(&self, _job: JobWrapper) -> Result<()> { todo!() }
    async fn move_to_dead_letter(&self, _job: JobWrapper) -> Result<()> { todo!() }
    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> { todo!() }
    async fn retry_from_dead_letter(&self, _job_id: &str) -> Result<()> { todo!() }

    async fn reclaim(&self, _older_than: Duration) -> Result<u64> {
        // Not Ok(0). Either do it, or say you cannot.
        Err(QueueError::BackendError("reclaim is not supported".into()))
    }

    async fn clear(&self) -> Result<()> { todo!() }
}
```

[docs/writing-a-backend.md](docs/writing-a-backend.md) builds a complete one
and runs the contract against it.

[Docs](https://rust-toxi.dev/docs/toxi-queue) ·
[Repo](https://github.com/toxi-rs/toxi-queue) ·
[Changelog](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)
