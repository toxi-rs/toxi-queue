//! Fixtures shared by the queue battletest.
//!
//! A fixture is one backend with a namespace of its own, so the tests can
//! run in parallel against the same server without treading on each other.
//! When the service a backend needs is not configured the fixture returns
//! `None` and the test passes after saying which one it skipped.

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::sync::Arc;
use toxi_queue::job::JobWrapper;
use toxi_queue::{Job, JobResult, MemoryBackend, PostgresBackend, QueueBackend, RedisBackend};

/// Which backend a test is running against.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Memory,
    Postgres,
    Redis,
}

impl Kind {
    pub fn label(self) -> &'static str {
        match self {
            Kind::Memory => "memory",
            Kind::Postgres => "postgres",
            Kind::Redis => "redis",
        }
    }

    /// The environment variable that points at the service, if it needs one.
    pub fn env(self) -> Option<&'static str> {
        match self {
            Kind::Memory => None,
            Kind::Postgres => Some("TOXI_QUEUE_TEST_DATABASE_URL"),
            Kind::Redis => Some("TOXI_QUEUE_TEST_REDIS_URL"),
        }
    }

    pub fn url(self) -> Option<String> {
        std::env::var(self.env()?).ok().filter(|u| !u.is_empty())
    }
}

/// One backend, plus a direct handle to the service behind it so a test can
/// reach past the API and do the things a real outage does.
pub struct Fixture {
    pub kind: Kind,
    pub backend: Arc<dyn QueueBackend>,
    /// Table name (Postgres) or key prefix (Redis) this fixture owns.
    pub slot: String,
    pub pool: Option<sqlx::PgPool>,
    pub client: Option<redis::Client>,
}

impl Fixture {
    pub fn b(&self) -> &dyn QueueBackend {
        self.backend.as_ref()
    }

    pub fn pool(&self) -> &sqlx::PgPool {
        self.pool.as_ref().expect("a postgres fixture")
    }

    pub async fn conn(&self) -> redis::aio::MultiplexedConnection {
        self.client
            .as_ref()
            .expect("a redis fixture")
            .get_multiplexed_async_connection()
            .await
            .expect("redis reachable")
    }

    /// A second, independent handle on the same storage. Two workers in one
    /// process share nothing but the server, and that is the only place a
    /// race can be settled.
    pub async fn second_worker(&self) -> Arc<dyn QueueBackend> {
        match self.kind {
            Kind::Memory => self.backend.clone(),
            Kind::Postgres => {
                let pool = connect_pg(&Kind::Postgres.url().unwrap()).await;
                Arc::new(
                    PostgresBackend::new(pool, &self.slot)
                        .await
                        .expect("second postgres backend"),
                )
            }
            Kind::Redis => Arc::new(
                RedisBackend::new(&Kind::Redis.url().unwrap(), &self.slot)
                    .expect("second redis backend"),
            ),
        }
    }
}

async fn connect_pg(url: &str) -> sqlx::PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .acquire_timeout(std::time::Duration::from_secs(10))
        .connect(url)
        .await
        .unwrap_or_else(|e| {
            // Configured but unreachable is a failure, not a skip. A suite
            // that goes quiet when the server is down is worth nothing.
            panic!("TOXI_QUEUE_TEST_DATABASE_URL is set but unusable: {e}")
        })
}

/// Build a fixture, or return `None` after saying why it is being skipped.
pub async fn fixture(kind: Kind, slot: &str) -> Option<Fixture> {
    let slot = format!("tq_{slot}");
    match kind {
        Kind::Memory => Some(Fixture {
            kind,
            backend: Arc::new(MemoryBackend::new()),
            slot,
            pool: None,
            client: None,
        }),
        Kind::Postgres => {
            let Some(url) = kind.url() else {
                skip(kind);
                return None;
            };
            let pool = connect_pg(&url).await;
            for t in [slot.clone(), format!("{slot}_dlq")] {
                sqlx::query(&format!("DROP TABLE IF EXISTS {t}"))
                    .execute(&pool)
                    .await
                    .expect("drop the previous run's table");
            }
            let backend = PostgresBackend::new(pool.clone(), &slot)
                .await
                .expect("create the queue tables");
            Some(Fixture {
                kind,
                backend: Arc::new(backend),
                slot,
                pool: Some(pool),
                client: None,
            })
        }
        Kind::Redis => {
            let Some(url) = kind.url() else {
                skip(kind);
                return None;
            };
            let client = redis::Client::open(url.as_str())
                .unwrap_or_else(|e| panic!("TOXI_QUEUE_TEST_REDIS_URL is not a redis url: {e}"));
            let mut conn = client
                .get_multiplexed_async_connection()
                .await
                .unwrap_or_else(|e| {
                    panic!("TOXI_QUEUE_TEST_REDIS_URL is set but unusable: {e}")
                });
            let _: () = redis::cmd("DEL")
                .arg(&slot)
                .arg(format!("{slot}_dlq"))
                .arg(format!("{slot}_failed"))
                .query_async(&mut conn)
                .await
                .expect("clear the previous run's keys");
            let backend = RedisBackend::new(&url, &slot).expect("create the redis backend");
            Some(Fixture {
                kind,
                backend: Arc::new(backend),
                slot,
                pool: None,
                client: Some(client),
            })
        }
    }
}

fn skip(kind: Kind) {
    eprintln!(
        "SKIP {}: set {} to run this against a real server",
        kind.label(),
        kind.env().unwrap_or("nothing")
    );
}

/// A job with knobs for the things the queue is supposed to respect.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Probe {
    pub tag: String,
    pub prio: i32,
    pub retries: u32,
}

impl Probe {
    pub fn new(tag: &str) -> Self {
        Self {
            tag: tag.to_string(),
            prio: 0,
            retries: 3,
        }
    }
    pub fn prio(mut self, p: i32) -> Self {
        self.prio = p;
        self
    }
    pub fn retries(mut self, r: u32) -> Self {
        self.retries = r;
        self
    }
}

#[async_trait::async_trait]
impl Job for Probe {
    async fn perform(&self) -> JobResult {
        Ok(())
    }
    fn max_retries(&self) -> u32 {
        self.retries
    }
    fn priority(&self) -> i32 {
        self.prio
    }
    fn name(&self) -> &'static str {
        "probe"
    }
}

pub fn wrap(p: Probe) -> JobWrapper {
    JobWrapper::new(&p).expect("a probe serialises")
}

pub fn job(tag: &str) -> JobWrapper {
    wrap(Probe::new(tag))
}

/// The tag a wrapper is carrying, read back out of the payload the way a
/// dispatcher would.
pub fn tag_of(j: &JobWrapper) -> String {
    serde_json::from_value::<Probe>(j.payload.clone())
        .expect("the payload still decodes")
        .tag
}

/// Drain the queue, returning the tags in the order they came out.
pub async fn drain(b: &dyn QueueBackend) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(j) = b.dequeue().await.expect("dequeue must not error") {
        out.push(tag_of(&j));
    }
    out
}

/// Behaviours that are asserted here and are not true yet.
///
/// A test on this list still runs, and still has to fail. If it starts
/// passing the harness fails instead, with a note to take it off the list,
/// so the list cannot quietly go stale. Nothing is skipped and nothing is
/// commented out: the suite is the record of where the queue is blind.
///
/// Each entry is (backend, test name, what is actually wrong).
pub const KNOWN_GAPS: &[(Kind, &str, &str)] = &[
    (
        Kind::Memory,
        "a_job_past_its_limit_lands_in_the_dead_letter_queue",
        "MemoryBackend::fail is a no-op, so no number of failures ever retires a job",
    ),
    (
        Kind::Memory,
        "the_dead_letter_queue_keeps_the_attempt_count_and_the_error",
        "same cause: nothing reaches the memory dead letter queue through fail()",
    ),
    (
        Kind::Memory,
        "a_job_retried_out_of_the_dead_letter_queue_runs_again",
        "same cause: the memory dead letter queue is only ever written by an explicit move",
    ),
    (
        Kind::Postgres,
        "a_worker_that_dies_holding_a_job_does_not_strand_it_forever",
        "dequeue marks the row running and nothing ever marks it back. A worker that \
         is killed, OOMed or redeployed between the claim and the complete leaves the \
         job as 'running' for ever: no visibility timeout, no lease, no reaper.",
    ),
    (
        Kind::Redis,
        "a_worker_that_dies_holding_a_job_does_not_lose_it",
        "dequeue is a plain RPOP, so the job leaves the list with nowhere to put it. A \
         worker killed between the pop and the work destroys the job outright: there is \
         no in-flight set to recover it from. Worse than Postgres, which at least keeps \
         the row.",
    ),
    (
        Kind::Postgres,
        "the_dead_letter_queue_keeps_the_attempt_count_and_the_error",
        "PostgresBackend::list_dead_letter reads only the payload column, which is the \
         wrapper as it was enqueued, so every dead letter entry reports Pending, zero \
         attempts and no error. The _dlq table has all three in columns of its own.",
    ),
    (
        Kind::Redis,
        "an_enqueued_job_comes_back_out",
        "RedisBackend::dequeue returns the stored wrapper untouched, still marked Pending",
    ),
    (
        Kind::Redis,
        "attempts_are_counted_across_redeliveries",
        "RedisBackend::dequeue does not increment attempts, so a failing job retries for ever",
    ),
    (
        Kind::Redis,
        "priority_decides_what_runs_first",
        "the Redis backend is a plain LPUSH/RPOP list: JobWrapper::priority is ignored",
    ),
    (
        Kind::Redis,
        "a_scheduled_job_stays_invisible_until_its_time",
        "the Redis backend ignores scheduled_at: a job scheduled for next week runs now",
    ),
    (
        Kind::Redis,
        "a_job_past_its_limit_lands_in_the_dead_letter_queue",
        "RedisBackend::fail appends to a _failed list and never consults max_attempts",
    ),
    (
        Kind::Redis,
        "the_dead_letter_queue_keeps_the_attempt_count_and_the_error",
        "same cause: nothing reaches the Redis dead letter queue through fail()",
    ),
    (
        Kind::Redis,
        "a_job_retried_out_of_the_dead_letter_queue_runs_again",
        "same cause",
    ),
];

pub fn known_gap(kind: Kind, name: &str) -> Option<&'static str> {
    KNOWN_GAPS
        .iter()
        .find(|(k, n, _)| *k == kind && *n == name)
        .map(|(_, _, why)| *why)
}

/// Run a test body, honouring the known-gap list.
///
/// A body that is not on the list must pass. A body that is on it must
/// fail, and the moment it stops failing the entry has to go.
pub async fn expect<Fut>(kind: Kind, name: &str, body: Fut)
where
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let gap = known_gap(kind, name);
    let outcome = tokio::spawn(body).await;
    match (gap, outcome) {
        (None, Ok(())) => {}
        (None, Err(e)) => std::panic::resume_unwind(e.into_panic()),
        (Some(why), Err(_)) => {
            // Loud on purpose. A gap that scrolls past as a silent pass is
            // the same absence of signal that let the last batch of bugs
            // through, so this goes to stdout and the runner reprints it.
            println!("KNOWN GAP [{}] {name}\n    {why}", kind.label());
        }
        (Some(why), Ok(())) => panic!(
            "{} / {name} passes now. It is recorded as a known gap ({why}); \
             take it off KNOWN_GAPS in tests/battletest/common.rs.",
            kind.label()
        ),
    }
}
