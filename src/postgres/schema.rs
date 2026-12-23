//! Creating the two tables and the index the backend reads.
//!
//! `CREATE TABLE IF NOT EXISTS` looks in the catalog and then writes to
//! it, and the two are not one step. Connections arriving together all
//! see nothing there and all go on to create it, and every one but the
//! winner comes back with a unique violation on `pg_class_relname_nsp_index`
//! or `pg_type_typname_nsp_index`. Several instances of an application
//! booting against one database is the ordinary case of that, so it is the
//! first boot after a rolling deploy that pays.
//!
//! The three statements therefore run in one transaction behind an
//! advisory lock keyed on the queue's table name. Whoever takes the lock
//! creates the objects; the rest wait a moment and find them already
//! there, which is the outcome they were asking for. The lock covers the
//! index and the dead letter table too, which catching the duplicate
//! errors one statement at a time would not: an aborted transaction has to
//! be started over, and the collision shows up under three different
//! SQLSTATEs depending on which catalog index the loser hit first.

use crate::{QueueError, Result};
use sqlx::PgPool;

/// First half of the advisory key, so a collision with some other
/// application's lock needs both halves to match. "toxq".
const LOCK_CLASS: i32 = 0x746f_7871;

/// Create what the backend needs, once, however many callers ask at once.
pub(super) async fn create(pool: &PgPool, table: &str, dlq: &str, index: &str) -> Result<()> {
    let mut tx = pool.begin().await.map_err(backend)?;

    // Released on commit.
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(LOCK_CLASS)
        .bind(lock_key(table))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;

    for statement in [queue_table(table), ready_index(index, table), dlq_table(dlq)] {
        sqlx::query(&statement)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
    }

    tx.commit().await.map_err(backend)?;
    Ok(())
}

/// FNV-1a over the table name, so every process arrives at the same key
/// without asking the server for one.
fn lock_key(table: &str) -> i32 {
    let mut h: u32 = 2_166_136_261;
    for b in table.as_bytes() {
        h ^= *b as u32;
        h = h.wrapping_mul(16_777_619);
    }
    h as i32
}

fn backend(e: sqlx::Error) -> QueueError {
    QueueError::BackendError(e.to_string())
}

fn queue_table(table: &str) -> String {
    format!(
        r#"CREATE TABLE IF NOT EXISTS {table} (
            id TEXT PRIMARY KEY,
            payload JSONB NOT NULL,
            priority INTEGER DEFAULT 0,
            attempts INTEGER DEFAULT 0,
            max_attempts INTEGER DEFAULT 3,
            scheduled_at TIMESTAMP WITH TIME ZONE,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            status VARCHAR(20) DEFAULT 'pending'
        )"#
    )
}

// Without this every dequeue is a sequential scan and a sort of the whole
// table, by every worker, several times a second. Partial on pending so it
// holds only the work that is left, and ordered the way dequeue reads it so
// the first index entry is the answer.
fn ready_index(index: &str, table: &str) -> String {
    format!(
        r#"CREATE INDEX IF NOT EXISTS {index} ON {table} (
            priority DESC, (COALESCE(scheduled_at, created_at)) ASC
        ) WHERE status = 'pending'"#
    )
}

fn dlq_table(dlq: &str) -> String {
    format!(
        r#"CREATE TABLE IF NOT EXISTS {dlq} (
            id TEXT PRIMARY KEY,
            payload JSONB NOT NULL,
            priority INTEGER DEFAULT 0,
            attempts INTEGER DEFAULT 0,
            error TEXT,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            status VARCHAR(20) DEFAULT 'dead_letter'
        )"#
    )
}

