//! Jobs that write down what happened to them.
//!
//! A `Job` is deserialised fresh for every attempt, so it cannot remember
//! anything itself. The ledger is keyed on a tag the job carries, which is
//! the test's own slot, so the three backends can run the same test at the
//! same time without reading each other's notes.

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use toxi_queue::{Job, JobResult, QueueError};

#[derive(Default, Clone, Debug)]
pub struct Ledger {
    /// How many times a job under this tag started.
    pub runs: u32,
    /// How many are inside `perform` right now.
    pub live: i32,
    /// The most that were ever inside `perform` at once.
    pub peak: i32,
    /// Whatever the jobs wrote down, in order.
    pub notes: Vec<String>,
}

fn book() -> &'static Mutex<HashMap<String, Ledger>> {
    static BOOK: OnceLock<Mutex<HashMap<String, Ledger>>> = OnceLock::new();
    BOOK.get_or_init(|| Mutex::new(HashMap::new()))
}

fn with<T>(tag: &str, f: impl FnOnce(&mut Ledger) -> T) -> T {
    let mut book = book().lock().expect("the ledger is not poisoned");
    f(book.entry(tag.to_string()).or_default())
}

/// Count a run starting, and report which run it is.
pub fn started(tag: &str) -> u32 {
    with(tag, |l| {
        l.runs += 1;
        l.live += 1;
        l.peak = l.peak.max(l.live);
        l.runs
    })
}

pub fn ended(tag: &str) {
    with(tag, |l| l.live -= 1);
}

pub fn note(tag: &str, what: &str) {
    with(tag, |l| l.notes.push(what.to_string()));
}

pub fn ledger(tag: &str) -> Ledger {
    with(tag, |l| l.clone())
}

/// Wait for the ledger to satisfy `done`, or give up and return it anyway.
pub async fn until(tag: &str, within: Duration, done: impl Fn(&Ledger) -> bool) -> Ledger {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let l = ledger(tag);
        if done(&l) || tokio::time::Instant::now() >= deadline {
            return l;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Succeeds, and leaves its mark.
#[derive(Serialize, Deserialize, Clone)]
pub struct Flag {
    pub tag: String,
    pub mark: String,
    pub prio: i32,
}

impl Flag {
    pub fn new(tag: &str) -> Self {
        Self {
            tag: tag.to_string(),
            mark: "ran".to_string(),
            prio: 0,
        }
    }
    pub fn mark(mut self, mark: &str) -> Self {
        self.mark = mark.to_string();
        self
    }
    pub fn prio(mut self, prio: i32) -> Self {
        self.prio = prio;
        self
    }
}

#[async_trait::async_trait]
impl Job for Flag {
    async fn perform(&self) -> JobResult {
        started(&self.tag);
        note(&self.tag, &self.mark);
        ended(&self.tag);
        Ok(())
    }
    fn priority(&self) -> i32 {
        self.prio
    }
    fn name() -> &'static str {
        "wt_flag"
    }
}

/// Fails its first `fail_first` attempts and then works. With `panics` it
/// panics rather than returning an error, which is the same failure as far
/// as anything outside the job can tell.
#[derive(Serialize, Deserialize, Clone)]
pub struct Shaky {
    pub tag: String,
    pub fail_first: u32,
    pub panics: bool,
    pub retries: u32,
}

impl Shaky {
    pub fn new(tag: &str, fail_first: u32, retries: u32) -> Self {
        Self {
            tag: tag.to_string(),
            fail_first,
            panics: false,
            retries,
        }
    }
    pub fn panicking(mut self) -> Self {
        self.panics = true;
        self
    }
}

#[async_trait::async_trait]
impl Job for Shaky {
    async fn perform(&self) -> JobResult {
        let run = started(&self.tag);
        if run <= self.fail_first {
            if self.panics {
                panic!("shaky panicked on run {run}");
            }
            ended(&self.tag);
            return Err(QueueError::JobFailed(format!("shaky failed on run {run}")));
        }
        note(&self.tag, "worked");
        ended(&self.tag);
        Ok(())
    }
    fn max_retries(&self) -> u32 {
        self.retries
    }
    // Straight back into the queue: the point here is the retry, not the wait.
    fn backoff(&self, _attempt: u32) -> Duration {
        Duration::ZERO
    }
    fn name() -> &'static str {
        "wt_shaky"
    }
}

/// Holds on to the worker for a while, so the number running at once can
/// be watched.
#[derive(Serialize, Deserialize, Clone)]
pub struct Busy {
    pub tag: String,
    pub millis: u64,
}

impl Busy {
    pub fn new(tag: &str, millis: u64) -> Self {
        Self {
            tag: tag.to_string(),
            millis,
        }
    }
}

#[async_trait::async_trait]
impl Job for Busy {
    async fn perform(&self) -> JobResult {
        started(&self.tag);
        tokio::time::sleep(Duration::from_millis(self.millis)).await;
        note(&self.tag, "finished");
        ended(&self.tag);
        Ok(())
    }
    fn name() -> &'static str {
        "wt_busy"
    }
}
