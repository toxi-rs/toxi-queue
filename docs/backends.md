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

## OutboxBackend

Works through a table another service writes, such as a transactional
outbox, instead of a table of its own. Map the columns and register the
job type the rows decode into:

```rust,no_run
# use std::sync::Arc;
# use toxi_queue::{OutboxBackend, OutboxDone, OutboxMapping, Queue};
# async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
let mapping = OutboxMapping::new("billing_outbox", "send_invoice")
    .id_column("event_id")
    .payload_column("body")        // JSON decoded into the job
    .name_column("kind")           // optional: job name per row
    .on_done(OutboxDone::Mark("sent_at".into()))
    .max_attempts(5);
let queue = Queue::new(Arc::new(OutboxBackend::new(pool, mapping).await?));
# let _ = queue;
# Ok(())
# }
```

| Setting | Default | Meaning |
|---|---|---|
| `id_column` | `id` | primary key, any type |
| `payload_column` | `payload` | JSON or JSONB, decoded into the job |
| `name_column` | none | job name per row; otherwise the name passed to `new` |
| `locked_until_column` | `locked_until` | nullable `TIMESTAMPTZ` the backend owns |
| `attempts_column` | `attempts` | integer run count, or `None` |
| `error_column` | `last_error` | text, or `None` |
| `on_done` | `Mark("processed_at")` | set a timestamp, or `OutboxDone::Delete` |
| `order_by` | the id column | claim order |
| `lease` | 15 minutes | how long a claim holds |

`locked_until` is usually the one column to add to an existing outbox:

```sql
ALTER TABLE billing_outbox ADD COLUMN locked_until TIMESTAMPTZ;
```

It holds the claim (`NOW()` plus the lease), the time of the next retry,
or `infinity` for a row out of attempts. `list_dead_letter` lists those
rows and `retry_from_dead_letter` puts one back. A claim that is never
finished expires after the lease, so set the lease above your slowest job.

To claim rows your own way, pass `claim_query`. It must claim at most one
row so no other worker takes it, and return `id` (text) and `payload`
(json), plus `name` and `attempts` if you have them. `$1` is the lease in
seconds.

`enqueue` and `clear` return an error, since the table belongs to the
service that writes it. Without an attempts column, a failing row is
retried until it succeeds.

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
