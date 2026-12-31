# Changelog: `toxi-queue`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-queue](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## Unreleased

### Added

- `Job::perform_with(&self, &JobContext)`, and `Worker::state` to share a pool, a client or app state with every job. `JobContext::get` and `require` read it back by type; `job_id`, `name` and `attempt` describe the run. Jobs with only `perform` work as before.
- `OutboxBackend` (feature `postgres`) works through a table another service writes, with `OutboxMapping` for the column names, what to do with a finished row, the claim order and an optional claim query of your own.
- `JobWrapper::with_interval` runs a job every N seconds. `with_cron("@every 30s")` does the same.

### Changed

- A recurring job whose run ends in the dead letter queue keeps its series: the next occurrence is booked as a new job.

## 4.0.0 - 2026-12-18

Workers run jobs end to end: decode, perform, retry with backoff and dead letter.

### Fixed

- `Worker` runs jobs: it decodes the payload, calls `perform` through a `JobRegistry`, and completes, retries or dead letters the job based on the result.
- `Job::backoff` sets the delay before the next attempt. The default backoff saturates instead of overflowing on large attempt counts.
- `Queue::retry` and `Queue::move_to_dead_letter` update `running_count`.
- `Queue::clear` keeps `dead_letter_count`, since it does not empty the dead letter queue.
- Attempts are counted once per delivery on every backend, and every backend dead letters a job past its `max_retries`.
- `PostgresBackend`: `fail`, `retry`, `list_dead_letter` and `retry_from_dead_letter` keep the attempt count, error and status; retrying a job out of the dead letter queue twice works.
- `PostgresBackend::new` is safe to call from many instances starting at once.
- `RedisBackend` supports priority and delayed jobs, dead letters with the error and attempt count, caps the `<queue>_failed` log (1000 by default, see `failure_log_len`), and keeps one reconnecting connection.

### Added

- `JobRegistry`, `Worker::register::<J>()` and `Worker::registry`. A job with an unregistered name fails with `no job type is registered under "..."`. `JobRegistry::with`, `knows`, `names` and `is_empty`.
- A job that panics counts as a failure and does not stop the worker.
- `Worker::spawn` and `WorkerHandle` with `shutdown` and `stop`. `shutdown` lets running jobs finish.
- Recurring jobs queue their next run when they complete.
- `QueueBackend::reclaim` and `Queue::reclaim` put back jobs left running by a crashed worker. `Worker` does this every so often (window 15 minutes by default; `reclaim_after`, `no_reclaim`, `reclaim_window`).
- `Queue::count_pending` and `count_running` ask the backend for whole-queue counts.
- `PostgresBackend::connect`, `MemoryBackend::in_flight_count`, `RedisBackend::in_flight_count`.
- `QueueStats::total_reclaimed`.
- An index on pending Postgres jobs for fast dequeue.

### Changed

- **Breaking:** `PostgresBackend` and `RedisBackend` are behind the new `postgres` and `redis` features, both off by default. A default build is `MemoryBackend` only and compiles neither sqlx nor the `redis` crate. Turn on the backend you use, or `queue-postgres` / `queue-redis` on the facade.
- tokio is taken with only the features the crate uses.
- **Breaking:** `JobWrapper::with_cron` returns `Result<Self>`; an invalid expression is `QueueError::InvalidCron`.
- **Breaking:** `QueueBackend::fail` returns `Failure` (`Requeued`, `DeadLettered` or `Unknown`). A backend outside this crate reports where the job went.
- **Breaking:** `QueueBackend::reclaim` is required. A backend outside this crate implements it (return `Ok(0)` yourself if it truly cannot hand jobs back).
- **Breaking:** `Job::name` is an associated function, `fn name() -> &'static str`. An override drops the `&self`.
- **Breaking:** register every job type on the worker with `Worker::register::<J>()`, or its jobs fail as unregistered.
- `Worker` hands a job that has been running for 15 minutes to another worker. If your jobs run longer, raise it with `reclaim_after` or turn it off with `no_reclaim`.
- **Breaking:** the Redis backend uses a new key layout. Drain 3.x Redis queues before upgrading.
- `MemoryBackend` lives in `toxi_queue::memory` and is still re-exported at the crate root.
- sqlx is built with rustls (ring) and no default features.
- The minimum supported Rust version is now 1.89.

## 3.1.1 - 2026-09-28

- **toxi-queue** (`3.1.1`): in-memory backend uses priority and delay
  heaps (O(log n)) instead of scans with memmoves (O(n)); worker
  diagnostics go through the `log` facade.
