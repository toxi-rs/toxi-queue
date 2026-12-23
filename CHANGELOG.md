# Changelog: `toxi-queue`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-queue](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-18

### Fixed

- `Worker` ran no jobs. Its loop dequeued, slept 100ms and called `complete`, so `Job::perform` was never reached and every job enqueued was destroyed in silence while the queue reported it processed. Measured with a job whose `perform` sets a flag: `perform() ran: false`, `processed=1`, flag unset, nothing in the dead letter queue. Measured after: `perform() ran: true`, `processed=1`. The worker now deserialises the payload, runs the job through a `JobRegistry`, and accounts for the result: completed on success, put back with its backoff while it has attempts left, moved to the dead letter queue with its error once it does not.

- Nothing downstream of `perform` had ever run either, so all of it is now driven through `Worker` against all three backends in `tests/battletest/worker.rs`: retries, the retry budget, dead lettering with the error and attempt count, retry on panic, priority, scheduled release, the concurrency limit and shutdown mid-job.

- `Job::backoff` was called by nothing. A job could override it and the override had no effect anywhere. The worker reads it from the job it just ran to set the delay before the next attempt.

- `Job::backoff` and `JobWrapper::calculate_backoff` overflowed from the fifty-ninth attempt, where `60 * 2^59` seconds leaves `u64`: a panic in a debug build, and a wait of whatever the wrap landed on in a release one. A job with a large `max_retries` that kept failing took the worker's task down with it on the way to the dead letter queue. The arithmetic saturates.

- `Queue::retry` and `Queue::move_to_dead_letter` left `running_count` where it was, so a job that was retried or retired stayed counted as running for the life of the process. With the worker driving those paths a queue of failing jobs showed a `running_count` that only ever climbed. Retrying moves the count back to `pending_count`; dead lettering drops it.

- `PostgresBackend::retry` wrote the caller's `scheduled_at` to the column but left the `payload` column as it was at enqueue, so the wrapper read back out of the row carried a stale release time and no error. Redis and memory store the caller's copy. It writes the payload too.

- `MemoryBackend` counted an attempt twice per delivery, in `dequeue` and again in `fail`, so a job got roughly half the retry budget it asked for. Postgres and Redis count once, in `dequeue`.

- The Redis backend honours `JobWrapper::priority`. It was a plain `LPUSH`/`RPOP` list, so the field was read off the wrapper and thrown away: an urgent job queued behind a thousand routine ones waited for all thousand. Ready jobs are now a sorted set scored on priority, with the order they were enqueued breaking a tie, and the pop is still one atomic claim.
- The Redis backend honours `scheduled_at`. It was ignored, so `with_delay` and `with_cron` were decoration and a job scheduled for next week ran on the next poll. Jobs that are not due wait in a sorted set of their own and are promoted when their time comes.
- `RedisBackend::fail` counts the attempt against the job's own `max_retries` and retires it to the dead letter queue past the limit, the same as the other two backends. It appended a note to a `_failed` list, released the lease and left the job gone from the queue but present nowhere else, so nothing a Redis user failed ever reached the dead letter queue and `list_dead_letter` only ever showed what the caller had put there by hand.
- A Redis dead letter entry carries the attempt count and the error. The queue stores the wrapper as it was enqueued, which has neither, so both are written beside it and read back over it, as the `_dlq` table does for Postgres.
- `RedisBackend::retry_from_dead_letter` removes the entry it read rather than a re-serialised guess at its bytes.
- The Redis `<queue>_failed` log is capped. The `fail` script pushed a note onto it for every requeued failure, nothing in the crate read or trimmed it, and `clear()` did not delete it, so a busy queue with retries leaked Redis memory for the life of the key: measured at 200 entries after 200 requeued failures, and 200 still there after `clear()`. The push and an `LTRIM` are now in the same script, so the cap holds between two failures rather than only on a sweep, and `clear()` deletes the key. 1000 entries by default, `RedisBackend::failure_log_len` to change it, 0 to write nothing. Capped rather than dropped because it is the only record of an attempt that was retried: the dead letter queue only ever sees the last one.

- `Queue::clear` leaves `dead_letter_count` where it is. It zeroed every counter while the dead letter queue kept its contents, on every backend, so the gauge and the store disagreed from the moment a queue holding retired jobs was cleared: measured as `dead_letter_count` of 0 against a `list_dead_letter` of 1. Clearing does not empty the dead letter queue, so it no longer zeroes the gauge over it; the rest still go back to zero.

- `MemoryBackend::fail` counts the attempt and retires the job to the dead letter queue past its retry limit, the same as the other backends. It released the lease and nothing else, so a job could fail without limit and never be retired.

- `PostgresBackend::fail` read a `max_retries` column, and the table it creates has `max_attempts`. Every call returned a backend error, so a job that failed was never retried and never reached the dead letter queue: it stayed `running` in the table and no worker could see it again.
- The attempt count never accumulated. `dequeue` returned the payload written at enqueue time, which is frozen with the count it had then, and `retry` deleted the row and reinserted it with the count reset. A caller that stops after N attempts therefore never stopped: measured as `[1, 1, 1]` over three dequeues of the same job, which is an unbounded retry loop costing a round trip per poll per poisoned job. `dequeue` now reports the column, which is where the count actually lives, and `retry` updates the row in place, which also keeps its position in its priority instead of sending it to the back.
- `move_to_dead_letter` copied the row out of the main queue and returned `Ok(())` having written nothing when there was no row to copy, which is the case for a worker holding a job it has already completed or one whose payload will not decode. It now falls back to the wrapper it was handed.
- `PostgresBackend::list_dead_letter` read only the `payload` column, which holds the wrapper as it was enqueued, so every entry in the dead letter queue came back reporting `Pending`, zero attempts and no error, and the one question you ask a dead letter queue could not be answered from it. The `_dlq` table has all three in columns of its own and the read uses them.
- A job retried out of the dead letter queue and failing again collided with its own primary key, so the second trip errored and the job was lost. The insert upserts.

### Added

- `JobRegistry`, and `Worker::register::<J>()` over it. A queue holds a name and a blob of JSON, not a Rust type, so a worker needs to be told which type answers to which name before it can run anything. A job arriving under a name nothing is registered for is failed with that as its error rather than quietly completed, and reaches the dead letter queue saying `no job type is registered under "..."`. A worker started with an empty registry says so at warn.

- A job that panics is caught and treated as a failure, so it is retried and eventually dead lettered with `panicked: <message>` as its error. Each job runs on a task of its own, so the panic does not reach the polling loop: measured with a job that panics once then works, the worker ran it again and went on to the next job. The job's `backoff` is read as soon as its payload decodes and kept outside the task, so a job that panics still waits the interval it asked for rather than the default.

- `Worker::spawn` and `WorkerHandle`, with `shutdown` and `stop`. The workers stop taking new jobs and the ones already running are run to the end and accounted for before `shutdown` returns, so an orderly stop strands nothing: measured with a 1.5 second job, shutdown returned after the job finished, with nothing in flight and nothing for a reclaim to find. `start` is unchanged and still runs until the process ends.

- A recurring job is booked for its next run when it completes. `with_cron` set the first release time and nothing ever consulted the expression again, so a job scheduled every second ran exactly once; `JobWrapper::reschedule` existed and was called by nothing. Measured with `* * * * * *` over fifteen seconds: 1 run before, three or more after. An expression with no next run stops and says so instead of requeueing immediately.

- `QueueBackend::reclaim(older_than)`, implemented by all three backends, and `Queue::reclaim` over it. A worker killed mid-job left its row `running` and nothing in the backend could ever see that job again: restarting Postgres under load stranded 8 jobs for good, and every rolling deploy lost whatever was in flight, so the application on top had to reach past the backend with its own SQL to write a reclaimer. A job is in flight from the moment `dequeue` hands it out until `complete`, `fail`, `retry` or `move_to_dead_letter` accounts for it; `reclaim` puts back everything held longer than the window it is given and returns how many moved. It does not count an attempt of its own: the delivery the job was lost on is already counted and the next `dequeue` counts the next one, so a job reclaimed over and over still runs out of attempts and reaches the dead letter queue rather than cycling forever.
- `Worker` sweeps for abandoned jobs on its own, 15 minutes by default, checking every quarter of that window and at most once a minute. Left to the caller it is the stranded job again for anyone who does not know to ask. `reclaim_after` moves the window, which has to sit above the running time of the slowest job the queue carries, and `no_reclaim` turns the sweep off for a deployment that reclaims elsewhere.
- `QueueBackend::count_pending` and `count_running`, with `Queue` methods over them, counting rows or set members in the store rather than calls made by this process. `QueueStats` is per process, so anything that opens a queue to look at it, a CLI or a health endpoint, read zeroes over a queue with a million jobs in it and the only answer was to go around the crate and write the SQL. Both are provided methods returning `Ok(None)`, so a backend outside this crate keeps compiling and says it does not know. `PostgresBackend::connect` comes with them, for a caller that wants a queue rather than a pool.

- `JobRegistry::with`, `knows`, `names` and `is_empty`, and `Worker::registry` to hand a worker a registry built elsewhere. A registry assembled once and shared by several workers could only be rebuilt call by call, and nothing could ask a registry whether a name it was about to enqueue had anywhere to go.
- `MemoryBackend::in_flight_count` and `RedisBackend::in_flight_count`, and `Worker::reclaim_window`. Whether anything was stranded is the question a reclaim test asks, and it could only be answered by reaching into the backend's private state.

- `QueueStats::total_reclaimed`, and `Queue::reclaim` moves the same count from `running_count` back to `pending_count`, so a queue that is quietly losing workers shows up in the stats instead of as running jobs that never finish.
- A partial index on `(priority DESC, COALESCE(scheduled_at, created_at))` over pending rows, created with the table. Without it every `dequeue` was a sequential scan and a sort of the whole table, by every worker, several times a second: 96 ms a poll against a million rows, against 0.07 ms with the index. `dequeue` orders and filters on the same expression so the first index entry under each priority is either due or nothing there is.

### Changed

- **Breaking:** `JobWrapper::with_cron` returns `Result<Self>` rather than `Self`, and an expression that will not parse is a new `QueueError::InvalidCron` carrying the expression and what the parser made of it. It took anything: `with_cron("every tuesday")` left `scheduled_at` unset, which is indistinguishable from an immediate job, so the job ran once, the worker found no next run on completion, and the series ended with a warn log nobody was reading. A five field crontab line, which is the typo people actually make, failed exactly that way. The error now lands where the expression is given. An expression that parses but has no occurrence left in it is unchanged and still not an error: `scheduled_at` stays unset and the job runs once, which is what such a schedule means.

- **Breaking:** `QueueBackend::fail` returns `Failure` rather than `()`, saying whether the job went back to the queue, reached the dead letter queue, or was not in flight at all. The backend is the only thing that knows which of those happened, and with `()` coming back `Queue::fail` could only bump `total_failed`: a queue failed through that path reported `dead_letter_count` of 0 however many jobs it had retired. A job with `max_retries` of 0, failed once, reported 0 dead lettered and now reports 1. An external `impl QueueBackend` has to say which it did.

- `Job::name` is an associated function, `fn name() -> &'static str`, not a method on an instance. A registry has to map a stored name back to a type before it has an instance to ask, so the name cannot depend on one. An `impl Job` that overrides it drops the `&self`. The default is still the path of the type, which moves when the type does, so pin it on any job that can be sitting in a durable queue across a refactor.

- `Worker` dispatches, which is a behaviour change for anyone who was polling it as a no-op loop: it now fails what it cannot run instead of completing it. Register every job type a process is meant to work.

- `reclaim` is a required method on `QueueBackend`, not one with a default. A default returning `Ok(0)` is exactly the silent job loss the method exists to remove, so a backend outside this crate has to say what it does. Any external `impl QueueBackend` has to add it.
- The Redis backend holds a dequeued job in an in-flight hash with its lease time in a sorted set, written by the same Lua script as the pop. `dequeue` was a plain `RPOP`, so the job left Redis entirely and a worker that died holding it took the only copy with it, leaving nothing for a reclaimer to find. `complete`, `fail`, `retry`, `move_to_dead_letter` and `reclaim` are scripts as well, so there is no step at which the job is in neither the queue nor the in-flight hash.
- The Redis backend accumulates the attempt count in a hash beside the queue, the way the Postgres backend accumulates it in a column. The payload is written once at enqueue and the count inside it never moved, so a Redis job could be redelivered without limit and never reach the dead letter queue.
- The Redis key the queue is named after is a sorted set, not a list, and the job payloads live in a hash beside it with the jobs that are not due yet in a second sorted set. A queue left over from an earlier version is a list under that name and the backend will not read it: drain it before upgrading.
- `MemoryBackend::complete` and `fail` were no-ops. They release the job's lease, `retry` moves it from in flight back into the heap in one step rather than queueing a second copy, and `clear` drops whatever is in flight.
- `MemoryBackend` lives in `toxi_queue::memory`. It is still re-exported from both `toxi_queue` and `toxi_queue::queue`, so `use toxi_queue::MemoryBackend` is unchanged.
- sqlx uses the ring TLS backend with no default features, so `aws-lc-sys` and sqlx's macro machinery are not built for it.

## 3.1.1 - 2026-09-28

- **toxi-queue** (`3.1.1`): in-memory backend uses priority and delay
  heaps (O(log n)) instead of scans with memmoves (O(n)); worker
  diagnostics go through the `log` facade.
