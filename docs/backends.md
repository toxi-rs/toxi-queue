# Backends

All three backends behave the same: priority order, first in first out
within a priority, delayed jobs, attempt counting, dead lettering, and no
job handed to two workers at once. This page covers setup and what each
one stores, in case you want to inspect it.

## MemoryBackend

```rust
use std::sync::Arc;
use toxi_queue::{MemoryBackend, Queue};

let queue = Queue::memory();
let same_thing = Queue::new(Arc::new(MemoryBackend::new()));
# let _ = (queue, same_thing);
```

Jobs live in this process and are lost on restart. Each `MemoryBackend` is
its own queue; share one by cloning the `Arc<Queue>`.

`MemoryBackend::in_flight_count()` is handy in tests to check that no job
was left running.

## PostgresBackend

```rust,no_run
# use std::sync::Arc;
# use toxi_queue::{PostgresBackend, Queue};
# async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
let backend = PostgresBackend::new(pool, "jobs").await?;
let queue = Queue::new(Arc::new(backend));
# let _ = queue;
# Ok(())
# }
```

```rust,no_run
# use toxi_queue::PostgresBackend;
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
// Or let it open a small pool of its own:
let backend = PostgresBackend::connect("postgres://localhost/app", "jobs").await?;
# let _ = backend;
# Ok(())
# }
```

`new` creates its tables and index if they are missing. It is safe to call
on every start, including from many instances starting at once.

| Object | Holds |
|---|---|
| `jobs` | waiting and running jobs; `status` is `pending` or `running` |
| `jobs_dlq` | dead lettered jobs, with their `error` and `attempts` |
| `jobs_ready_idx` | index used to pick the next job |

The names come from the table name you pass. The table name goes into the
SQL as written, so use a fixed name, never user input.

`clear()` deletes from `jobs` and leaves `jobs_dlq` alone. Pool size is up
to you; each worker task uses one connection per poll.

## RedisBackend

```rust,no_run
# use std::sync::Arc;
# use toxi_queue::{Queue, RedisBackend};
# fn main() -> Result<(), Box<dyn std::error::Error>> {
let backend = RedisBackend::new("redis://127.0.0.1/", "jobs")?.failure_log_len(500);
let queue = Queue::new(Arc::new(backend));
# let _ = queue;
# Ok(())
# }
```

Keys, all derived from the key you pass:

| Key | Type | Holds |
|---|---|---|
| `jobs` | sorted set | ready jobs |
| `jobs_scheduled` | sorted set | delayed jobs |
| `jobs_payloads` | hash | job id to job JSON |
| `jobs_inflight` | hash | running jobs |
| `jobs_leases` | sorted set | when each running job was handed out |
| `jobs_attempts` | hash | attempt counts |
| `jobs_seq` | counter | arrival order |
| `jobs_dlq` | list | dead lettered jobs |
| `jobs_failed` | list | a line per failed attempt that was retried |

A dead letter entry looks like this:

```json
{"attempts": 3, "error": "disk on fire", "job": { "...": "the job" }}
```

`jobs_failed` keeps the newest 1000 lines. Change the limit with
`failure_log_len`, or pass `0` to keep none.

`clear()` deletes every key except `jobs_dlq`.

The backend keeps one connection and reconnects on its own if Redis drops
it. The first call after a drop may fail; the next one reconnects.

Queues created by toxi-queue 3.x use a different layout. Drain them before
upgrading.
