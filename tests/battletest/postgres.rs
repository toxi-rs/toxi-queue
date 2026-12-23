//! The Postgres backend against a real Postgres, in the ways only a real
//! server fails: a worker that dies holding a job, a server that drops
//! every connection, a payload that will not decode, a backlog.

use crate::common::{expect, fixture, job, tag_of, wrap, Fixture, Kind, Probe};
use sqlx::Row;
use std::sync::Arc;
use std::time::{Duration, Instant};
use toxi_queue::{PostgresBackend, QueueBackend};

async fn pg(slot: &str) -> Option<Fixture> {
    fixture(Kind::Postgres, slot).await
}

/// How many rows are sitting in each state.
async fn count(f: &Fixture, status: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*) FROM {} WHERE status = $1",
        f.slot
    ))
    .bind(status)
    .fetch_one(f.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn a_worker_that_dies_holding_a_job_does_not_strand_it_forever() {
    let Some(f) = pg("pg_crash").await else { return };
    expect(
        Kind::Postgres,
        "a_worker_that_dies_holding_a_job_does_not_strand_it_forever",
        body_worker_death(f),
    )
    .await
}

async fn body_worker_death(f: Fixture) {
    f.b().enqueue(job("in flight")).await.unwrap();

    // The worker claims it and is then killed: no complete, no fail, no
    // retry. Everything it knew is gone.
    let claimed = f.b().dequeue().await.unwrap().expect("a job to claim");
    drop(claimed);

    assert_eq!(count(&f, "running").await, 1, "the row is marked in flight");

    // Something has to give the job back. A queue where a kill -9 costs a
    // job is not a queue.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut recovered = None;
    while Instant::now() < deadline {
        // What a worker's own sweep does, on a window short enough that
        // the test does not sit here for fifteen minutes.
        f.b().reclaim(Duration::from_millis(50)).await.unwrap();
        if let Some(j) = f.b().dequeue().await.unwrap() {
            recovered = Some(j);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let j = recovered.expect(
        "a job claimed by a worker that never came back has to become runnable again",
    );
    assert_eq!(tag_of(&j), "in flight");
    assert!(j.attempts >= 2, "and the redelivery counts as an attempt");
}

/// A database of this test's own. `pg_terminate_backend` cannot be aimed
/// at one pool, so cutting connections on the shared database would cut
/// every other test in the run with it.
async fn disrupt_db() -> Option<(sqlx::PgPool, toxi_queue::PostgresBackend)> {
    let url = Kind::Postgres.url()?;
    let name = format!("tq_disrupt_{}", std::process::id());
    let admin = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("the configured database is reachable");
    sqlx::query(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        .execute(&admin)
        .await
        .expect("drop the previous run's database");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&admin)
        .await
        .expect("create a database for the disruption test");
    admin.close().await;

    // Same server, different database. Everything up to the last slash is
    // the server; what follows it is the database name.
    let cut = url.rfind('/').expect("a database url has a path");
    let target = format!("{}/{name}", &url[..cut]);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .test_before_acquire(true)
        .connect(&target)
        .await
        .expect("connect to the disruption database");
    let backend = toxi_queue::PostgresBackend::new(pool.clone(), "jobs")
        .await
        .expect("create the queue tables");
    Some((pool, backend))
}

#[tokio::test]
async fn the_queue_keeps_working_after_the_server_drops_every_connection() {
    let Some((pool, b)) = disrupt_db().await else {
        eprintln!("SKIP postgres: set TOXI_QUEUE_TEST_DATABASE_URL to run this");
        return;
    };
    b.enqueue(job("before")).await.unwrap();
    // Warm the pool so there are live connections to kill.
    assert!(b.dequeue().await.unwrap().is_some());

    let killed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (
             SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE datname = current_database() AND pid <> pg_backend_pid()
         ) t",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(killed > 0, "the test needs to actually have cut something");

    // Everything the pool held is now dead. The next call has to notice and
    // reconnect rather than hand the caller a corpse.
    let mut last = None;
    for _ in 0..10 {
        match b.enqueue(job("after")).await {
            Ok(()) => {
                last = None;
                break;
            }
            Err(e) => {
                last = Some(e.to_string());
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    assert!(
        last.is_none(),
        "the backend never recovered from the server cutting its connections: {last:?}"
    );
    let j = b.dequeue().await.unwrap().expect("the new job is there");
    assert_eq!(tag_of(&j), "after");
}

#[tokio::test]
async fn a_payload_that_will_not_decode_does_not_wedge_the_queue() {
    let Some(f) = pg("pg_poison").await else { return };

    // Something else wrote this row: an older schema, a different service,
    // a hand-run INSERT. It is not a JobWrapper.
    sqlx::query(&format!(
        "INSERT INTO {} (id, payload, priority, attempts, max_attempts, status)
         VALUES ('poison', '{{\"not\":\"a job\"}}'::jsonb, 50, 0, 3, 'pending')",
        f.slot
    ))
    .execute(f.pool())
    .await
    .unwrap();
    f.b().enqueue(job("good")).await.unwrap();

    // The poison row has the higher priority so it is seen first. The
    // backend may refuse it, but it must not refuse everything after it.
    let mut good = None;
    for _ in 0..5 {
        match f.b().dequeue().await {
            Ok(Some(j)) => {
                good = Some(tag_of(&j));
                break;
            }
            Ok(None) => break,
            Err(_) => continue,
        }
    }
    assert_eq!(
        good.as_deref(),
        Some("good"),
        "one undecodable row must not stop every job behind it"
    );
}

#[tokio::test]
async fn dequeue_does_not_read_the_whole_table() {
    let Some(f) = pg("pg_plan").await else { return };
    sqlx::query(&format!(
        "INSERT INTO {} (id, payload, priority, attempts, max_attempts, scheduled_at, status)
         SELECT gen_random_uuid()::text, '{{}}'::jsonb, 0, 0, 3, now() + interval '1 year', 'pending'
         FROM generate_series(1, 20000)",
        f.slot
    ))
    .execute(f.pool())
    .await
    .unwrap();
    sqlx::query(&format!("ANALYZE {}", f.slot))
        .execute(f.pool())
        .await
        .unwrap();

    let plan: String = sqlx::query_scalar::<_, String>(&format!(
        "EXPLAIN (FORMAT TEXT) SELECT id FROM {}
         WHERE status = 'pending' AND COALESCE(scheduled_at, created_at) <= NOW()
         ORDER BY priority DESC, COALESCE(scheduled_at, created_at) ASC
         LIMIT 1 FOR UPDATE SKIP LOCKED",
        f.slot
    ))
    .fetch_all(f.pool())
    .await
    .unwrap()
    .join("\n");

    assert!(
        !plan.contains("Seq Scan"),
        "every poll scanning the whole table is the queue's own cost: {plan}"
    );
    assert!(f.b().dequeue().await.unwrap().is_none());
}

#[tokio::test]
async fn a_backlog_does_not_slow_the_next_dequeue_down() {
    if std::env::var("TOXI_QUEUE_TEST_BACKLOG").is_err() {
        eprintln!("SKIP backlog: set TOXI_QUEUE_TEST_BACKLOG=1 (it writes a million rows)");
        return;
    }
    let Some(f) = pg("pg_backlog").await else { return };

    let rows: i64 = std::env::var("TOXI_QUEUE_TEST_BACKLOG")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 1)
        .unwrap_or(1_000_000);

    sqlx::query(&format!(
        "INSERT INTO {} (id, payload, priority, attempts, max_attempts, status)
         SELECT gen_random_uuid()::text, '{{}}'::jsonb, 0, 0, 3, 'pending'
         FROM generate_series(1, $1)",
        f.slot
    ))
    .bind(rows)
    .execute(f.pool())
    .await
    .unwrap();
    sqlx::query(&format!("ANALYZE {}", f.slot))
        .execute(f.pool())
        .await
        .unwrap();

    // The one job we can actually read back sits at the top by priority.
    f.b().enqueue(wrap(Probe::new("needle").prio(10)))
        .await
        .unwrap();

    let t = Instant::now();
    let j = f.b().dequeue().await.unwrap().expect("the needle");
    let took = t.elapsed();
    assert_eq!(tag_of(&j), "needle");
    assert!(
        took < Duration::from_millis(250),
        "one dequeue behind {rows} rows took {took:?}; the backlog is being scanned"
    );
}

#[tokio::test]
async fn completing_a_job_leaves_no_row_behind() {
    let Some(f) = pg("pg_tidy").await else { return };
    for i in 0..20 {
        f.b().enqueue(job(&format!("j{i}"))).await.unwrap();
    }
    while let Some(j) = f.b().dequeue().await.unwrap() {
        f.b().complete(&j.id).await.unwrap();
    }
    let left: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {}", f.slot))
        .fetch_one(f.pool())
        .await
        .unwrap();
    assert_eq!(left, 0, "a drained queue should not be a growing table");
}

#[tokio::test]
async fn a_dead_letter_row_records_the_attempts_and_the_error_in_its_own_columns() {
    let Some(f) = pg("pg_dlqcols").await else { return };
    f.b().enqueue(wrap(Probe::new("burned").retries(2)))
        .await
        .unwrap();
    for _ in 0..8 {
        let Some(j) = f.b().dequeue().await.unwrap() else {
            break;
        };
        f.b().fail(&j.id, "disk on fire".into()).await.unwrap();
    }

    let row = sqlx::query(&format!(
        "SELECT attempts, error FROM {}_dlq LIMIT 1",
        f.slot
    ))
    .fetch_one(f.pool())
    .await
    .expect("one dead letter row");
    let attempts: i32 = row.try_get("attempts").unwrap();
    let error: Option<String> = row.try_get("error").unwrap();
    assert!(attempts >= 2, "attempts column says {attempts}");
    assert_eq!(error.as_deref(), Some("disk on fire"));
}

#[tokio::test]
async fn a_job_the_queue_no_longer_holds_is_still_recorded() {
    let Some(f) = pg("pg_orphan").await else { return };
    // A worker that decoded a payload it cannot run has the wrapper in hand
    // but the row may already be gone.
    let mut w = job("poison");
    w.status = toxi_queue::job::JobStatus::Failed;
    w.error = Some("undecodable payload".into());
    f.b().move_to_dead_letter(w).await.unwrap();

    let dead = f.b().list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1, "move_to_dead_letter must not drop the job");
    assert_eq!(dead[0].error.as_deref(), Some("undecodable payload"));
}

/// Several instances of an application booting against one database at the
/// same moment, which is what a rolling deploy is.
#[tokio::test]
async fn a_whole_deployment_can_boot_at_once() {
    let Some(url) = Kind::Postgres.url() else { return };
    expect(
        Kind::Postgres,
        "a_whole_deployment_can_boot_at_once",
        body_concurrent_boot(url),
    )
    .await
}

async fn body_concurrent_boot(url: String) {
    const BOOTS: usize = 10;

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(BOOTS as u32)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await
        .expect("postgres reachable");

    for round in 0..6 {
        let table = format!("tq_boot_{}_{round}", std::process::id());
        for t in [table.clone(), format!("{table}_dlq")] {
            sqlx::query(&format!("DROP TABLE IF EXISTS {t}"))
                .execute(&pool)
                .await
                .unwrap();
        }

        // Nothing staggered. They all hit the catalog together or the race
        // never opens.
        let gate = Arc::new(tokio::sync::Barrier::new(BOOTS));
        let mut booting = Vec::new();
        for _ in 0..BOOTS {
            let pool = pool.clone();
            let table = table.clone();
            let gate = gate.clone();
            booting.push(tokio::spawn(async move {
                gate.wait().await;
                PostgresBackend::new(pool, &table).await.map(|_| ())
            }));
        }

        for b in booting {
            if let Err(e) = b.await.unwrap() {
                panic!("round {round}: a boot could not create its tables: {e}");
            }
        }

        // The tables have to be usable afterwards, not merely created.
        let backend = PostgresBackend::new(pool.clone(), &table).await.unwrap();
        backend.enqueue(job("after the stampede")).await.unwrap();
        let j = backend.dequeue().await.unwrap().expect("the job back");
        assert_eq!(tag_of(&j), "after the stampede");

        for t in [table.clone(), format!("{table}_dlq")] {
            sqlx::query(&format!("DROP TABLE IF EXISTS {t}"))
                .execute(&pool)
                .await
                .unwrap();
        }
    }
}
