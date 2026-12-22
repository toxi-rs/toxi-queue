//! The smallest thing that runs a job.
//!
//! `cargo run --example worker` registers the job and the flag comes back
//! set. `-- bare` leaves it unregistered, and the job says so from the dead
//! letter queue rather than disappearing.

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use toxi_queue::{job::JobWrapper, Job, JobResult, Queue, Worker};

static RAN: AtomicBool = AtomicBool::new(false);

#[derive(Serialize, Deserialize)]
struct SetsAFlag;

#[async_trait::async_trait]
impl Job for SetsAFlag {
    async fn perform(&self) -> JobResult {
        RAN.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn max_retries(&self) -> u32 {
        0
    }
}

#[tokio::main]
async fn main() {
    let bare = std::env::args().any(|a| a == "bare");
    let queue = Arc::new(Queue::memory());
    let id = queue
        .enqueue(JobWrapper::new(&SetsAFlag).unwrap())
        .await
        .unwrap();
    println!("enqueued {id} (registered: {})", !bare);

    let mut worker = Worker::new(queue.clone())
        .worker_count(1)
        .poll_interval(Duration::from_millis(20))
        .no_reclaim();
    if !bare {
        worker = worker.register::<SetsAFlag>();
    }
    let handle = worker.spawn();
    tokio::time::sleep(Duration::from_secs(2)).await;
    handle.shutdown().await;

    let stats = queue.get_stats().await;
    println!("perform() ran: {}", RAN.load(Ordering::SeqCst));
    println!(
        "queue says processed={} pending={} running={} dead_letter={}",
        stats.total_processed, stats.pending_count, stats.running_count, stats.dead_letter_count
    );
    for d in queue.list_dead_letter().await.unwrap() {
        println!("dead letter: {} {:?}", d.id, d.error);
    }
}
