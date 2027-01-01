//! Persisted monitor state: the `monitor_state` table (migration
//! `004_monitor_state`).
//!
//! Two facts live here today, both shared by every `StorageSqlx` opened on
//! the same database file, in every process:
//!
//! - the proof LAG gate (`max_acceptable_proof_height`): the highest block
//!   height whose merkle proofs may be stored. Absent or `0` is CLOSED:
//!   every proof is deferred until the monitor's header task has processed
//!   a header (one that stayed the chain tip for a full cycle). The reorg
//!   review of 2026-09-08 found the previous in-memory gate set only on the
//!   monitor's own storage instance while the webhook and relay ingested on
//!   a second instance whose gate was 0 = open forever; a persisted row
//!   closes that (F3).
//! - the header tracker's state (`header_tracker`): the last observed tip,
//!   the queued header and the ring of recent tips, as JSON, so a one-shot
//!   process conforms to the same "survived a cycle" rule across runs.
//!
//! Divergences from the reference are recorded in `docs/REORG-DIVERGENCES.md`.

use sqlx::{Pool, Sqlite, SqliteConnection};

use crate::error::{Error, Result};
use crate::storage::sqlx::stored_rows::{get, readable, shown, whole};
use crate::storage::traits::{HeaderTrackerState, TaskTurn};

/// Migration `004_monitor_state` (additive, idempotent).
pub const MIGRATION_004_MONITOR_STATE_SQL: &str = include_str!("migrations/004_monitor_state.sql");

/// Name of migration 004, as `StorageSqlx::migrate` reports it.
pub const MIGRATION_004_MONITOR_STATE_NAME: &str = "004_monitor_state";

/// The proof LAG gate's row key.
pub const MONITOR_STATE_KEY_PROOF_GATE: &str = "max_acceptable_proof_height";

/// The highest processed header that has already counted a proof attempt
/// (Calgooon/zanaadu-v2#368: one attempt per header, as the reference).
pub const MONITOR_STATE_KEY_PROOF_ATTEMPT_HEIGHT: &str = "proof_attempt_height";

/// The header tracker's row key (JSON in `text_value`).
pub const MONITOR_STATE_KEY_HEADER_TRACKER: &str = "header_tracker";

/// Where the status review's pass over held proofs stopped when it met a
/// bound: the proof row number it looked at last (`value`). The next pass
/// starts after it and comes round. The key is the stable line's.
pub(crate) const MONITOR_STATE_KEY_REVIEW_CURSOR: &str = "invalid_beside_proof_cursor";

/// A proof the proof pass wrote on a root it did not ask about again, the
/// rest of the key its txid and `value` its proof row's number: written with
/// the proof, gone once the header service confirmed the root after it
/// (`storage_sqlx/pass_roots.rs`). It is a question owed, never an answer.
const MONITOR_STATE_PREFIX_PROOF_TO_CONFIRM: &str = "proof_to_confirm:";

/// When a monitor task last ran, the rest of the key its name and `value` the
/// time in milliseconds since 1970: written once a run did what it is for, and
/// as a run begins, so long before now that it is due again soon.
const MONITOR_STATE_PREFIX_TASK_LAST_RUN: &str = "task_last_run:";

/// Make sure the `monitor_state` table exists (migration 004; idempotent).
pub(crate) async fn ensure_monitor_state_schema(pool: &Pool<Sqlite>) -> Result<()> {
    super::broadcast_seen::apply_migration_sql(
        pool,
        MIGRATION_004_MONITOR_STATE_NAME,
        MIGRATION_004_MONITOR_STATE_SQL,
    )
    .await
}

/// The proof LAG gate as stored, on an open connection: `0` when the row is
/// absent (CLOSED).
pub(crate) async fn read_proof_gate_on(conn: &mut SqliteConnection) -> Result<u32> {
    read_height_on(conn, MONITOR_STATE_KEY_PROOF_GATE).await
}

/// The header that last counted a proof attempt: `0` when absent.
pub(crate) async fn read_proof_attempt_height_on(conn: &mut SqliteConnection) -> Result<u32> {
    read_height_on(conn, MONITOR_STATE_KEY_PROOF_ATTEMPT_HEIGHT).await
}

/// The height the row `key` holds: `0` when absent, an error that names the
/// row where what it holds is none.
async fn read_height_on(conn: &mut SqliteConnection, key: &str) -> Result<u32> {
    let row = sqlx::query("SELECT value FROM monitor_state WHERE key = ?")
        .bind(key)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = row else {
        return Ok(0);
    };
    let height = whole(&row, "value")?.and_then(|height| u32::try_from(height).ok());
    height.ok_or_else(|| {
        let held = shown(&row, "value");
        Error::StorageError(format!(
            "the row of monitor_state {key} cannot be read: it holds {held} as a height"
        ))
    })
}

/// Record the header that counted a proof attempt.
pub(crate) async fn write_proof_attempt_height_on(
    conn: &mut SqliteConnection,
    height: u32,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(MONITOR_STATE_KEY_PROOF_ATTEMPT_HEIGHT)
    .bind(i64::from(height))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The status review's cursor: `0` when absent (the pass starts at the
/// lowest proof row number).
pub(crate) async fn read_review_cursor_on(conn: &mut SqliteConnection) -> Result<i64> {
    let row: Option<(i64,)> = sqlx::query_as("SELECT value FROM monitor_state WHERE key = ?")
        .bind(MONITOR_STATE_KEY_REVIEW_CURSOR)
        .fetch_optional(&mut *conn)
        .await?;
    Ok(row.map_or(0, |(v,)| v))
}

/// Record where the status review's pass over held proofs stopped.
pub(crate) async fn write_review_cursor_on(
    conn: &mut SqliteConnection,
    proven_tx_id: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(MONITOR_STATE_KEY_REVIEW_CURSOR)
    .bind(proven_tx_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The proof row of `txid` is to be confirmed, in the write that stores it.
pub(crate) async fn owe_proof_check_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value, updated_at) \
         SELECT ?1 || txid, proven_tx_id, CURRENT_TIMESTAMP FROM proven_txs \
           WHERE txid IN (?2, lower(?2)) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(MONITOR_STATE_PREFIX_PROOF_TO_CONFIRM)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The proofs to confirm: each one's txid and proof row number.
pub(crate) async fn owed_proof_checks_on(
    conn: &mut SqliteConnection,
) -> Result<Vec<(String, i64)>> {
    // `;` is the character after `:`.
    let rows = sqlx::query(
        "SELECT substr(key, length(?1) + 1) AS txid, value FROM monitor_state \
         WHERE key > ?1 AND key < 'proof_to_confirm;' ORDER BY key",
    )
    .bind(MONITOR_STATE_PREFIX_PROOF_TO_CONFIRM)
    .fetch_all(&mut *conn)
    .await?;
    readable(&rows, |row| Ok((get(row, "txid")?, get(row, "value")?)))
}

/// The proof row `proven_tx_id` of `txid` is confirmed, or gone.
pub(crate) async fn settle_proof_check_on(
    conn: &mut SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
) -> Result<()> {
    sqlx::query("DELETE FROM monitor_state WHERE key = ? || ? AND value = ?")
        .bind(MONITOR_STATE_PREFIX_PROOF_TO_CONFIRM)
        .bind(txid)
        .bind(proven_tx_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// The run of `task`, due once in `every`, taken now where its last one is absent
/// or that long ago, and due next after `again`; one ahead of the clock says
/// nothing of when it was, and is written over.
pub(crate) async fn claim_task_run_on(
    conn: &mut SqliteConnection,
    task: &str,
    every: std::time::Duration,
    again: std::time::Duration,
) -> Result<TaskTurn> {
    let now = chrono::Utc::now().timestamp_millis();
    let last: Option<i64> = sqlx::query_scalar(
        "SELECT value FROM monitor_state WHERE key = ? || ? AND typeof(value) = 'integer'",
    )
    .bind(MONITOR_STATE_PREFIX_TASK_LAST_RUN)
    .bind(task)
    .fetch_optional(&mut *conn)
    .await?;
    let since = last.and_then(|last| u64::try_from(now.saturating_sub(last)).ok());
    let left = since.and_then(|since| every.checked_sub(std::time::Duration::from_millis(since)));
    if let Some(left) = left.filter(|left| !left.is_zero()) {
        return Ok(TaskTurn::DueIn(left));
    }
    let before = i64::try_from(every.saturating_sub(again).as_millis()).unwrap_or(i64::MAX);
    write_task_run_on(conn, task, now.saturating_sub(before)).await?;
    Ok(TaskTurn::Taken)
}

/// `at` is written as the last run of `task`, in milliseconds since 1970.
pub(crate) async fn write_task_run_on(
    conn: &mut SqliteConnection,
    task: &str,
    at: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value, updated_at) VALUES (? || ?, ?, CURRENT_TIMESTAMP) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(MONITOR_STATE_PREFIX_TASK_LAST_RUN)
    .bind(task)
    .bind(at)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Write the proof LAG gate on an open connection.
pub(crate) async fn write_proof_gate_on(conn: &mut SqliteConnection, height: u32) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(MONITOR_STATE_KEY_PROOF_GATE)
    .bind(i64::from(height))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The header tracker's persisted state, if any.
pub(crate) async fn read_header_tracker_on(
    conn: &mut SqliteConnection,
) -> Result<Option<HeaderTrackerState>> {
    let row: Option<(Option<String>,)> =
        sqlx::query_as("SELECT text_value FROM monitor_state WHERE key = ?")
            .bind(MONITOR_STATE_KEY_HEADER_TRACKER)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((Some(text),)) = row else {
        return Ok(None);
    };
    match serde_json::from_str::<HeaderTrackerState>(&text) {
        Ok(state) => Ok(Some(state)),
        Err(e) => {
            // An unreadable row is a fresh start, never a fault: the tracker
            // re-queues the tip and the gate opens one cycle later.
            tracing::warn!(error = %e, "monitor_state: header tracker state unreadable; starting fresh");
            Ok(None)
        }
    }
}

/// Persist the header tracker's state.
pub(crate) async fn write_header_tracker_on(
    conn: &mut SqliteConnection,
    state: &HeaderTrackerState,
) -> Result<()> {
    let text = serde_json::to_string(state)
        .map_err(|e| crate::error::Error::StorageError(format!("header tracker state: {e}")))?;
    let last_height = state.last.as_ref().map(|(h, _)| i64::from(*h)).unwrap_or(0);
    sqlx::query(
        "INSERT INTO monitor_state (key, value, text_value, updated_at) VALUES (?, ?, ?, CURRENT_TIMESTAMP) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, text_value = excluded.text_value, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(MONITOR_STATE_KEY_HEADER_TRACKER)
    .bind(last_height)
    .bind(text)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MonitorStorage;
    use crate::{StorageSqlx, WalletStorageWriter};

    async fn table_exists(pool: &Pool<Sqlite>, name: &str) -> bool {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
                .bind(name)
                .fetch_optional(pool)
                .await
                .unwrap();
        row.is_some()
    }

    /// Migration 004 lands on `migrate()` and, for a database created before
    /// it, on `make_available()` (the way every CLI command opens a wallet).
    /// A fresh table reads as a CLOSED gate.
    #[tokio::test]
    async fn migration_004_applies_on_open_of_an_existing_003_database_and_reads_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db");
        let path = path.to_str().unwrap().to_string();
        {
            let storage = StorageSqlx::open(&path).await.unwrap();
            let version = storage
                .migrate("old-wallet", &"1".repeat(64))
                .await
                .unwrap();
            assert_eq!(
                version,
                super::super::recovery_records::MIGRATION_010_RECOVERY_RECORDS_NAME
            );
            sqlx::query("DROP TABLE monitor_state")
                .execute(storage.writer())
                .await
                .unwrap();
            assert!(!table_exists(storage.pool(), "monitor_state").await);
            storage.pool().close().await;
        }
        let storage = StorageSqlx::open(&path).await.unwrap();
        assert!(!table_exists(storage.pool(), "monitor_state").await);
        storage.make_available().await.unwrap();
        assert!(table_exists(storage.pool(), "monitor_state").await);
        assert_eq!(
            storage.max_acceptable_proof_height().await.unwrap(),
            0,
            "closed"
        );
        storage
            .set_max_acceptable_proof_height(965771)
            .await
            .unwrap();
        assert_eq!(storage.max_acceptable_proof_height().await.unwrap(), 965771);
        assert!(storage.load_header_tracker_state().await.unwrap().is_none());
    }

    /// F3: ONE persisted gate. Two `StorageSqlx` opened on the same file
    /// (the daemon's monitor instance and its wallet/webhook instance) read
    /// the same row: set on one, seen by the other; and the tracker state
    /// rides the same table.
    #[tokio::test]
    async fn two_storages_on_one_file_share_the_gate_and_the_tracker_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db");
        let path = path.to_str().unwrap().to_string();
        let monitor_side = StorageSqlx::open(&path).await.unwrap();
        monitor_side
            .migrate("shared-wallet", &"2".repeat(64))
            .await
            .unwrap();
        monitor_side.make_available().await.unwrap();
        let webhook_side = StorageSqlx::open(&path).await.unwrap();
        webhook_side.make_available().await.unwrap();

        assert_eq!(webhook_side.max_acceptable_proof_height().await.unwrap(), 0);
        monitor_side
            .set_max_acceptable_proof_height(500)
            .await
            .unwrap();
        assert_eq!(
            webhook_side.max_acceptable_proof_height().await.unwrap(),
            500
        );
        webhook_side
            .set_max_acceptable_proof_height(501)
            .await
            .unwrap();
        assert_eq!(
            monitor_side.max_acceptable_proof_height().await.unwrap(),
            501
        );

        let state = HeaderTrackerState {
            last: Some((501, "aa".into())),
            queued: Some((501, "aa".into())),
            ring: vec![(500, "bb".into()), (501, "aa".into())],
        };
        monitor_side
            .save_header_tracker_state(&state)
            .await
            .unwrap();
        assert_eq!(
            webhook_side.load_header_tracker_state().await.unwrap(),
            Some(state)
        );
    }

    /// An unreadable tracker row is a fresh start, never a fault.
    #[tokio::test]
    async fn a_garbled_tracker_row_reads_as_none() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("w", &"3".repeat(64)).await.unwrap();
        storage.make_available().await.unwrap();
        sqlx::query("INSERT INTO monitor_state (key, value, text_value) VALUES (?, 0, 'not json')")
            .bind(MONITOR_STATE_KEY_HEADER_TRACKER)
            .execute(storage.writer())
            .await
            .unwrap();
        assert!(storage.load_header_tracker_state().await.unwrap().is_none());
    }

    /// A task's run is taken once in its interval, whichever handle of the file
    /// asks; each task for itself; and a last run ahead of the clock holds none
    /// up. One not kept is due after the shorter time, one kept after the whole.
    #[tokio::test]
    async fn a_run_is_taken_once_in_its_interval() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db");
        let path = path.to_str().unwrap().to_string();
        let one = StorageSqlx::open(&path).await.unwrap();
        one.migrate("runs", &"3".repeat(64)).await.unwrap();
        let other = StorageSqlx::open(&path).await.unwrap();
        let hour = std::time::Duration::from_secs(60 * 60);
        let day = 24 * hour;

        let claim = |store: &StorageSqlx, task: &'static str| {
            let store = store.clone();
            async move { store.claim_task_run(task, day, hour).await.unwrap() }
        };
        assert_eq!(claim(&one, "a").await, TaskTurn::Taken);
        for store in [&one, &other] {
            let turn = claim(store, "a").await;
            assert!(matches!(turn, TaskTurn::DueIn(left) if left <= hour && left > hour / 2));
        }
        one.keep_task_run("a").await.unwrap();
        let turn = claim(&other, "a").await;
        assert!(matches!(turn, TaskTurn::DueIn(left) if left <= day && left > day / 2));
        assert_eq!(claim(&other, "b").await, TaskTurn::Taken);
        let ahead = "UPDATE monitor_state SET value = value * 2 WHERE key = 'task_last_run:a'";
        sqlx::query(ahead).execute(one.writer()).await.unwrap();
        assert_eq!(claim(&one, "a").await, TaskTurn::Taken);
    }
}
