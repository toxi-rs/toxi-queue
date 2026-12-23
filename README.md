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
- [Scheduled and recurring jobs](#scheduled-and-recurring-jobs)
- [Choosing a backend](#choosing-a-backend)
- [Writing a backend of your own](#writing-a-backend-of-your-own)

Four longer pieces live beside this file:

- [docs/scheduling.md](docs/scheduling.md): delayed jobs, cron recurrence,
  and the two things about cron that catch people out.
- [docs/operating.md](docs/operating.md): jobs nobody finished and how
  `reclaim` gets them back, the three `Failure` verdicts, and what every
  statistic counts.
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
on any backend, and so it leaves `dead_letter_count` standing while the
rest of the counters go back to zero.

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

## Scheduled and recurring jobs

`JobWrapper::with_delay` puts a job in the future once;
`JobWrapper::with_cron` makes it recurring. Both are honoured by all three
backends, at a resolution of one second.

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

// Six fields, not five: second minute hour day-of-month month day-of-week.
let daily = JobWrapper::new(&Nightly)?.with_cron("0 30 2 * * *".to_string())?;
# let _ = (in_an_hour, daily);
# Ok(())
# }
```

A recurring job only recurs if a worker completes it, and an expression
that will not parse is a `QueueError::InvalidCron` from `with_cron`. Both
of those, and the field layout, are in
[docs/scheduling.md](docs/scheduling.md).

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

All three are held to one set of contract tests, in
`tests/battletest/contract.rs`. See [docs/backends.md](docs/backends.md)
for what each one stores and how an in-flight job is represented in it.

## Writing a backend of your own

`QueueBackend` is public, and a backend outside this crate is a first class
citizen: `Queue::new` takes an `Arc<dyn QueueBackend>` and has no idea where
it came from. If you want SQLite, NATS, DynamoDB or a mock that fails on
demand, implement the trait.

Two of its methods are worth knowing about before you start.

**`fail` returns `Failure`, not `()`.** The backend holds the attempt
count, so the backend is the only thing that can compare it to the job's
`max_retries` and decide. Return `Requeued` if the job went back on the
queue, `DeadLettered` if it was retired, and `Unknown` if nothing was in
flight under that id. `Queue::fail` moves `dead_letter_count` or
`pending_count` on the strength of that answer, so a backend that always
reports `Requeued` makes the statistics lie.

**`reclaim` is a required method, with no default.** A default returning
`Ok(0)` would compile, and would mean a job whose worker died is never seen
again, silently, in a backend whose author never thought about it. That is
the exact failure the method exists to remove, so the trait makes you say
what your backend does. If your storage genuinely cannot express it, return
an error that says so rather than `Ok(0)`.

[docs/writing-a-backend.md](docs/writing-a-backend.md) builds a complete
one method by method, runs a `Worker` against it, and lists the six places
it is easy to get wrong.

[Docs](https://rust-toxi.dev/docs/toxi-queue) ·
[Repo](https://github.com/toxi-rs/toxi-queue) ·
[Changelog](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)
