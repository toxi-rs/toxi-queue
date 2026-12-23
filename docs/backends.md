# The three backends

What each one stores, where a job in flight lives in it, and the things
worth knowing before you run it.

The behaviour described in the [README](../README.md) is the same on all
three: priority ordering, FIFO within a priority, scheduled release, attempt
counting across redeliveries, dead lettering with the error and the count,
and two workers never being handed the same job. That is held in place by
`tests/battletest/contract.rs`, which runs one set of assertions against
every backend.

This file is about what is underneath.

## What "in flight" means

A job is in flight from the moment `dequeue` hands it out until `complete`,
`fail`, `retry` or `move_to_dead_letter` accounts for it.

Every backend has to represent that state somehow, because it is the state
a crashed worker leaves a job in, and `reclaim` needs to find it. The three
do it three different ways, and the differences matter when you are looking
at the storage from outside.

## MemoryBackend

In `toxi_queue::memory`, re-exported as `toxi_queue::MemoryBackend`.

Everything is behind one `Mutex`:

| Structure   | Type                          | Holds                                    |
|-------------|-------------------------------|------------------------------------------|
| `ready`     | `BinaryHeap<ReadyJob>`        | Jobs due now, ordered priority desc then insertion order |
| `delayed`   | `BinaryHeap<DelayedJob>`      | Jobs with a future `scheduled_at`, ordered by due time |
| `in_flight` | `HashMap<String, Lease>`      | One lease per handed-out job, keyed on job id |
| `seq`       | `u64`                         | Insertion counter, so equal priorities break FIFO |

and the dead letter queue is a `Vec<JobWrapper>` behind a second mutex.

**In flight is a `Lease`**, holding three things: the wrapper as it was
handed out, with `attempts` already incremented; the sequence number it had
in the ready heap; and an `Instant` taken at handout.

Keeping the sequence number is what lets a reclaimed job go back to the
position it left rather than to the back of its priority band. Keeping the
`Instant` is what `reclaim` compares against: a lease is stale when
`since.elapsed() >= older_than`.

Both heaps are O(log n) on push and pop, so a queue with a large backlog
does not degrade into scanning.

`MemoryBackend::in_flight_count()` is public, and useful in a test that
wants to assert nothing was stranded.

Two things follow from this being a process-local structure. It does not
survive a restart, and it is not shared: two `MemoryBackend`s in the same
process are two separate queues, and `Queue::memory()` makes a fresh one.
The contract test that runs two concurrent workers against memory runs them
against the same `Arc`, because that is the only sharing available.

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

`new` creates what it needs if it is not there: the queue table, the dead
letter table, and the index the dequeue depends on. It is safe to call on
every boot, and safe to call from a dozen instances booting at the same
moment, which is what a rolling deploy or an autoscaled group does.

The three statements run in one transaction behind
`pg_advisory_xact_lock`, keyed on a hash of the table name under a
namespace of this crate's own. `CREATE TABLE IF NOT EXISTS` reads the
catalog and then writes to it, and the two are not one step: connections
arriving together all see nothing there and all go on to create it, and
the losers come back with a unique violation on
`pg_class_relname_nsp_index` or `pg_type_typname_nsp_index`. Under the
lock one caller creates the objects and the rest wait a moment and find
them waiting, which is the outcome they asked for. The lock is held for
the length of that transaction and no longer.

### Tables

`jobs`, named by the argument you passed:

| Column         | Type                     | Note                                      |
|----------------|--------------------------|-------------------------------------------|
| `id`           | `TEXT PRIMARY KEY`       | The wrapper's uuid                         |
| `payload`      | `JSONB NOT NULL`         | The whole `JobWrapper`, as it was enqueued |
| `priority`     | `INTEGER`                | Copied off the wrapper                     |
| `attempts`     | `INTEGER`                | Incremented by `dequeue`                   |
| `max_attempts` | `INTEGER`                | The job's `max_retries`                    |
| `scheduled_at` | `TIMESTAMP WITH TIME ZONE` | Null for "now"                           |
| `created_at`   | `TIMESTAMP WITH TIME ZONE` | Defaults to `NOW()`                      |
| `updated_at`   | `TIMESTAMP WITH TIME ZONE` | Stamped by `dequeue`, so it is the lease time |
| `status`       | `VARCHAR(20)`            | `pending` or `running`                     |

`jobs_dlq`, the same name with `_dlq`: `id`, `payload`, `priority`,
`attempts`, `error`, `created_at`, `updated_at`, `status`.

`jobs_ready_idx`, a partial index:

```sql
CREATE INDEX jobs_ready_idx ON jobs (
    priority DESC, (COALESCE(scheduled_at, created_at)) ASC
) WHERE status = 'pending'
```

Partial on `pending`, so it holds only the work that is left rather than
the whole history, and ordered exactly the way `dequeue` reads it, so the
first index entry under each priority is either due or nothing there is.
Dots in the table name become underscores in the index name.

### The dequeue

One statement, which is what keeps two workers off the same row:

```sql
UPDATE jobs
   SET status = 'running', attempts = attempts + 1, updated_at = NOW()
 WHERE id = (
     SELECT id FROM jobs
      WHERE status = 'pending'
        AND COALESCE(scheduled_at, created_at) <= NOW()
      ORDER BY priority DESC, COALESCE(scheduled_at, created_at) ASC
      LIMIT 1
      FOR UPDATE SKIP LOCKED
 )
 RETURNING payload, attempts
```

`FOR UPDATE SKIP LOCKED` is the claim: a second worker arriving mid
transaction skips the locked row and takes the next one.

`COALESCE(scheduled_at, created_at)` rather than
`scheduled_at IS NULL OR scheduled_at <= NOW()` because the `OR` form
cannot use an index, and because ordering on the same expression the filter
uses is what makes the index entry the answer.

**In flight is the row itself**, with `status = 'running'` and `updated_at`
stamped at the moment it was handed out. There is no separate lease table.
`reclaim` is one statement over that:

```sql
UPDATE jobs SET status = 'pending', updated_at = NOW()
 WHERE status = 'running'
   AND updated_at < NOW() - ($1::double precision * INTERVAL '1 second')
```

`attempts` is deliberately untouched by the reclaim, which is what stops a
job nobody can finish from cycling forever.

### The attempt count

`payload` is written once, at enqueue, and the `attempts` inside that JSON
is whatever it was then. The column beside it is where the count actually
accumulates, so `dequeue` reads the column and writes it over the decoded
wrapper before handing it back. `retry` updates the row in place rather than
deleting and reinserting, which keeps both the count and the row's position
in its priority band.

### Operational notes

`table_name` is interpolated into the SQL, not bound as a parameter, since
you cannot bind an identifier. Pass a literal you control. It must never be
built from anything a user supplies.

`clear()` is `DELETE FROM jobs`. It does not touch `jobs_dlq`.

Connections come from the `sqlx::PgPool` you hand over, so pool sizing is
yours. Each polling task holds a connection for the length of one dequeue
and gives it back. `PostgresBackend::connect` opens a pool of four for a
caller that wants a queue and not a database handle.

sqlx is built with no default features on the ring TLS backend, so neither
`aws-lc-sys` nor sqlx's compile time macro machinery is built for it.

## RedisBackend

```rust,no_run
# use std::sync::Arc;
# use toxi_queue::{Queue, RedisBackend};
# fn main() -> Result<(), Box<dyn std::error::Error>> {
let backend = RedisBackend::new("redis://127.0.0.1/", "jobs")?;
let queue = Queue::new(Arc::new(backend));
# let _ = queue;
# Ok(())
# }
```

### The keys

Nine, all derived from the key you passed:

| Key              | Type       | Holds                                           |
|------------------|------------|-------------------------------------------------|
| `jobs`           | Sorted set | Ready jobs, scored `-priority`                   |
| `jobs_scheduled` | Sorted set | Jobs not due yet, scored on their due time in ms |
| `jobs_payloads`  | Hash       | id to the wrapper JSON                           |
| `jobs_inflight`  | Hash       | id to the sorted set member it was popped from   |
| `jobs_leases`    | Sorted set | id scored on the handout time in ms              |
| `jobs_attempts`  | Hash       | id to its attempt count                          |
| `jobs_seq`       | Counter    | `INCR`ed to order jobs of equal priority         |
| `jobs_dlq`       | List       | Dead letter entries                              |
| `jobs_failed`    | List       | A note per failure that went back on the queue, capped |

The member format in the two sorted sets is `<20 digit zero padded
sequence>:<id>`. Redis orders equal scores lexicographically, so the zero
padding is what makes two jobs of the same priority come out in the order
they went in. The score is `-priority` because the pop is a `ZPOPMIN`.

**In flight is two entries**: the id in `jobs_inflight`, mapping to the
member it had so a reclaim can put it back in the same place, and the id in
`jobs_leases` scored on the millisecond it was handed out. The payload stays
in `jobs_payloads` the whole time, so the job never leaves Redis and there
is nothing for a dying worker to take with it.

`RedisBackend::in_flight_count()` is an `HLEN` over `jobs_inflight`.

### The Lua

Every operation that touches more than one key is a script, so there is no
instant at which a job is in neither the queue nor the in-flight hash. They
all take the same nine keys and share a prelude holding `place`, the only
way a job gets onto a queue, which is what makes priority and the due time
honoured from every path into it.

`dequeue` is one script: promote whatever has come due from
`jobs_scheduled`, at most 100 per call, then `ZPOPMIN` the ready set, write
the in-flight entry and the lease, and `HINCRBY` the attempt count, all in
one step. A popped member whose payload is gone from the hash was accounted
for while it sat in the queue, so it is dropped and the pop continues.

`fail` is where the verdict comes from. It reads the attempt count from
`jobs_attempts` and `max_retries` out of the stored payload, and returns:

| Return | Meaning                | What it did                                  |
|--------|------------------------|----------------------------------------------|
| `1`    | `Failure::DeadLettered`| Pushed to `jobs_dlq`, forgot the job          |
| `0`    | `Failure::Requeued`    | Put it back where it was, logged to `jobs_failed` |
| `-1`   | `Failure::Unknown`     | No payload under that id, nothing moved       |

Nothing in the Lua re-encodes a job. `cjson` is read-only on the wrapper,
because decoding and encoding it again turns an empty array in a payload
into an empty object, which would quietly rewrite your job.

### Dead letter entries

A dead letter entry is an envelope, not the bare wrapper:

```json
{"attempts": 3, "error": "disk on fire", "job": { ...the wrapper... }}
```

The wrapper goes in verbatim, so the payload is byte for byte what you
enqueued, and the two things that happened to it afterwards sit beside it.
`list_dead_letter` reads them back over the wrapper. An entry stored as a
bare wrapper, with no envelope, is still read as a job.

`retry_from_dead_letter` removes the entry by the exact bytes it read, with
`LREM`, rather than by a re-serialised guess at them, and deletes the id
from `jobs_attempts` so the job starts its budget over.

### Operational notes

`clear()` deletes the ready set, the scheduled set, the payloads, the
in-flight hash, the leases, the attempts, the sequence counter and
`jobs_failed`. It leaves `jobs_dlq` alone.

`jobs_failed` holds a line per failure that went back on the queue, newest
first. It is the only record of an attempt that was retried, since
`jobs_dlq` only ever sees the last one, so it is written by default and
capped instead of dropped: the `fail` script `LTRIM`s it in the same call
that pushes to it, which is why the cap holds between two failures and not
only on a sweep. 1000 entries by default, and
`RedisBackend::failure_log_len` sets the cap, with 0 for a queue that would
rather not carry the log at all.

The key you name is a sorted set. A queue left over from before 4.0.0 is a
plain list under that name, and the backend will not read it, so drain the
old queue before upgrading rather than pointing a new worker at it.

The backend holds one connection for its lifetime, opened on the first
operation and multiplexed from there, so an enqueue is a round trip and
not a round trip behind a TCP connect and a handshake. It is a
`redis::aio::ConnectionManager`, which reopens the socket on its own after
the server drops it: the first call after a `CLIENT KILL` may fail and the
next one goes through. A connection that cannot be opened at all is not
cached, so the backend keeps trying rather than being dead for the life of
the process.

## Testing against the real thing

The battletest suite skips a backend whose service is not configured, and
says which one it skipped rather than passing in silence. Point it at a
server and it runs:

```sh
export TOXI_QUEUE_TEST_DATABASE_URL='postgres://user:pass@127.0.0.1:5432/db'
export TOXI_QUEUE_TEST_REDIS_URL='redis://127.0.0.1:6379/'
cargo test --test battletest
```

Each test takes a slot of its own, a table name on Postgres or a key prefix
on Redis, so the whole suite can run in parallel against one server.
