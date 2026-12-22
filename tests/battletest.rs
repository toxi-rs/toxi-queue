//! Adversarial harness for the queue, against real backing services.
//!
//! Run everything with `tests/battletest.sh`, or on its own with
//! `cargo test --test battletest`. Without `TOXI_QUEUE_TEST_DATABASE_URL`
//! and `TOXI_QUEUE_TEST_REDIS_URL` the backends that need a server skip
//! themselves and say so, so the suite still passes on a laptop.
//!
//! The modules:
//!   contract   the same behaviours asserted against all three backends
//!   worker     the same, driven through Worker rather than the backend
//!   postgres   crash, connection loss, poison rows, backlog, query plan
//!   redis      crash, connection loss, dead letter round trip, bursts

#[path = "battletest/common.rs"]
mod common;
#[path = "battletest/contract.rs"]
mod contract;
#[path = "battletest/jobs.rs"]
mod jobs;
#[path = "battletest/worker.rs"]
mod worker;
#[path = "battletest/postgres.rs"]
mod postgres;
#[path = "battletest/redis.rs"]
mod redis;
