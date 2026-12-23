# Failure, reclaim and the statistics

The three things you need when a queue is live and something is wrong with
it: what happens to a job that fails, what happens to a job whose worker
died, and what the numbers mean.

Start with the [README](../README.md) for the job, the queue and the
worker.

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
| `clear`                            | everything back to zero but `dead_letter_count`        |

Two things to hold on to.

**These are counted in this process, by this `Queue`, as it makes the
calls.** They are not read back from the backend. Two processes working one
Postgres queue each see their own half of the traffic, and a `Queue`
constructed fresh starts at zero over a queue that is already full. For a
figure that covers the whole queue, ask the store: `Queue::count_pending`
and `Queue::count_running` count rows or set members rather than calls, so
they cover every worker and are what a backlog alert should watch.

**The gauges saturate at zero rather than going negative.** A `complete` for
a job this `Queue` never dequeued leaves `running_count` at 0 rather than
underflowing. So the gauges are a good signal and a poor ledger: a
`running_count` that only climbs means jobs are being handed out and not
accounted for, which is the shape of workers dying mid-job, and
`total_reclaimed` climbing beside it confirms it.

Note that `clear` leaves `dead_letter_count` where it is, because it
leaves the dead letter queue itself where it is. Everything else goes back
to zero.
