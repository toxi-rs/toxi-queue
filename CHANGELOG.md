# Changelog: `toxi-queue`

Per-crate history extracted from the monolith changelog
([toxi-rs/toxi-queue](https://github.com/toxi-rs/toxi-queue/blob/main/CHANGELOG.md)),
which remains the full documentation hub.

## 4.0.0 - 2026-12-18

### Fixed

- `PostgresBackend::fail` read a `max_retries` column, and the table it creates has `max_attempts`. Every call returned a backend error, so a job that failed was never retried and never reached the dead letter queue: it stayed `running` in the table and no worker could see it again.
- The attempt count never accumulated. `dequeue` returned the payload written at enqueue time, which is frozen with the count it had then, and `retry` deleted the row and reinserted it with the count reset. A caller that stops after N attempts therefore never stopped: measured as `[1, 1, 1]` over three dequeues of the same job, which is an unbounded retry loop costing a round trip per poll per poisoned job. `dequeue` now reports the column, which is where the count actually lives, and `retry` updates the row in place, which also keeps its position in its priority instead of sending it to the back.
- `move_to_dead_letter` copied the row out of the main queue and returned `Ok(())` having written nothing when there was no row to copy, which is the case for a worker holding a job it has already completed or one whose payload will not decode. It now falls back to the wrapper it was handed.
- A job retried out of the dead letter queue and failing again collided with its own primary key, so the second trip errored and the job was lost. The insert upserts.

### Added

- A partial index on `(priority DESC, COALESCE(scheduled_at, created_at))` over pending rows, created with the table. Without it every `dequeue` was a sequential scan and a sort of the whole table, by every worker, several times a second: 96 ms a poll against a million rows, against 0.07 ms with the index. `dequeue` orders and filters on the same expression so the first index entry under each priority is either due or nothing there is.

### Changed

- sqlx uses the ring TLS backend with no default features, so `aws-lc-sys` and sqlx's macro machinery are not built for it.

## 3.1.1 - 2026-09-28

- **toxi-queue** (`3.1.1`): in-memory backend uses priority and delay
  heaps (O(log n)) instead of scans with memmoves (O(n)); worker
  diagnostics go through the `log` facade.
