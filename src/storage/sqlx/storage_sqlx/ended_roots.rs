//! THE ENDED PAYMENTS THAT SOMETHING STILL STANDS ON, and the records of what
//! stands there (`contested_change`), read for two callers: the status
//! review's check 4, which ends what nobody holds, and the opening of a store
//! ([`StorageSqlx::record_what_stands_on_the_ended`]), which writes the
//! records alone.
//!
//! This version writes a record in the write that ends a payment or in which
//! one comes to stand. A version from before 0.14 wrote none, and offers the
//! change of a payment built on an ended one, over which no action can be
//! posted. So the opening writes what is missing ahead of the first call, and
//! where it could not, the first write that picks a coin does
//! ([`StorageSqlx::write_tx_to_pick`]).

use std::collections::HashSet;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use sqlx::{Connection, Sqlite, SqliteConnection, Transaction};

use super::super::super::one_wallet::{refusal_on, Asks};
use super::super::super::stored_rows::{get, Unreadable};
use super::super::super::{abort_action, contested_change, held, poisoned_chain, spends};
use super::{commit, Result, StorageSqlx};
use crate::error::{Error, StoreBusyReason};

/// How long an opening waits for the writer, and again for the write lock, to
/// write what it owes: long enough for a write of another process to end, and
/// half a second at the most for both.
const LOCK_WAIT: Duration = Duration::from_millis(250);

/// Whether `c`, a transaction that spends a coin of `p`, stands on an ended
/// payment: `p` failed, and `c` neither `failed` nor `completed` (one not
/// signed yet among them). The last is spelt as ranges, which the index of
/// the statuses answers. Beside it the request of `p` reads `invalid` or
/// `doubleSpend`.
macro_rules! stands_on_an_ended_one {
    () => {
        "p.status = 'failed' AND p.txid IS NOT NULL \
         AND (c.status < 'completed' OR (c.status > 'completed' AND c.status < 'failed') \
              OR c.status > 'failed')"
    };
}

/// The ended payments something stands on: by the coin's row, or by its
/// bytes, as the records have it.
const ROOTS: &str = concat!(
    "WITH spent(maker, child) AS ( \
       SELECT o.transaction_id, o.spent_by FROM outputs o WHERE o.spent_by IS NOT NULL \
       UNION ALL \
       SELECT o.transaction_id, json_extract(e.details, '$.transactionId') \
       FROM monitor_events e \
       CROSS JOIN outputs o ON o.output_id = json_extract(e.details, '$.outputId') \
       WHERE e.event = 'inputHeldByAnother' AND json_valid(e.details)) \
     SELECT DISTINCT p.transaction_id, p.txid \
     FROM transactions p \
     JOIN proven_tx_reqs r ON r.txid = p.txid \
     JOIN spent ON spent.maker = p.transaction_id \
     JOIN transactions c ON c.transaction_id = spent.child \
     WHERE ",
    stands_on_an_ended_one!(),
    " AND r.status IN ('invalid', 'doubleSpend') ORDER BY p.transaction_id"
);

/// Those of them with a coin whose row names one that stands and that no
/// record does. Every opening asks it, so it reads from the transactions that
/// stand on, which are few however old the store is. An ended payment whose
/// txid is no text names no request and is among them: it is left by name.
///
/// NOT FOUND, here or by [`ROOTS`]: one whose coins' rows name no payment that
/// stands, though the bytes of one that does spend them (`tx_inputs`). That
/// index is keyed by the coin, so to ask it is to read every failed payment at
/// every opening.
const NOT_RECORDED: &str = concat!(
    "SELECT p.transaction_id, p.txid \
     FROM transactions c \
     CROSS JOIN outputs o ON o.spent_by = c.transaction_id \
     CROSS JOIN transactions p ON p.transaction_id = o.transaction_id \
     WHERE ",
    stands_on_an_ended_one!(),
    " AND (typeof(p.txid) <> 'text' OR EXISTS (SELECT 1 FROM proven_tx_reqs r \
        WHERE r.txid = p.txid AND r.status IN ('invalid', 'doubleSpend'))) \
      AND (c.transaction_id, o.output_id) NOT IN ( \
        SELECT json_extract(details, '$.transactionId'), json_extract(details, '$.outputId') \
        FROM monitor_events WHERE event = 'inputHeldByAnother' AND json_valid(details) \
          AND json_extract(details, '$.transactionId') IS NOT NULL \
          AND json_extract(details, '$.outputId') IS NOT NULL)"
);

impl StorageSqlx {
    /// The ended payments something stands on, each with its txid.
    pub(super) async fn ended_roots(&self) -> Result<Vec<(i64, String)>> {
        Ok(sqlx::query_as(ROOTS).fetch_all(self.pool()).await?)
    }

    /// The chain evidence held for `txid`, but where another transaction's
    /// checked proof has beaten it (`held.rs`).
    async fn standing_evidence_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
    ) -> Result<Option<String>> {
        let evidence = abort_action::chain_evidence_on(self, conn, txid).await?;
        let Some(evidence) = evidence else {
            return Ok(None);
        };
        let beaten = held::beaten_at_depth_on(conn, txid).await?;
        Ok((!beaten).then_some(evidence))
    }

    /// Whether the ended payment `txid` is over as far as the store can tell:
    /// not where chain evidence of it is held, or of one built on it (a
    /// broadcaster's mined word, a proof), unless a competitor's proof has
    /// beaten that one, nor where one built on it is `completed`. The chain
    /// then disagrees with its end, the unfail canary judges it, and what is
    /// built on it is left as it is. No service is asked.
    pub(super) async fn root_is_over(&self, txid: &str) -> Result<bool> {
        self.root_is_over_on(&mut *self.pool().acquire().await?, txid)
            .await
    }

    /// [`Self::root_is_over`], read on `conn`.
    async fn root_is_over_on(&self, conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
        if let Some(evidence) = self.standing_evidence_on(conn, txid).await? {
            tracing::warn!(
                txid = %txid,
                evidence = %evidence,
                "a failed root with unproven descendants has chain evidence; descendants left"
            );
            return Ok(false);
        }
        let descendants = poisoned_chain::poisoned_descendants_on(conn, txid).await?;
        if descendants.iter().any(|d| d.status == "completed") {
            tracing::debug!(
                txid = %txid,
                "a failed root has a completed descendant; descendants left"
            );
            return Ok(false);
        }
        for descendant in &descendants {
            if let Some(evidence) = self.standing_evidence_on(conn, &descendant.txid).await? {
                tracing::debug!(
                    txid = %txid,
                    descendant = %descendant.txid,
                    evidence = %evidence,
                    "a descendant of a failed root has chain evidence; descendants left"
                );
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// At an opening: the records an earlier version did not write of what
    /// stands on an ended payment, whose change is withheld from here on. No
    /// payment ends, no coin moves and no service is asked: the review does
    /// the rest. The records themselves say what was written, so the next
    /// opening finds none missing and writes nothing.
    ///
    /// A HELP, NEVER A CONDITION OF OPENING: it answers no error, whatever it
    /// meets. An ended payment on whose way a row does not read is left, named
    /// in one warning, and the others go on. Where the records cannot be
    /// written (another process holds the write lock past [`LOCK_WAIT`], the
    /// store was opened read-only, a fault of the file, which the next call
    /// meets itself) another warning says so, and the next write that picks a
    /// coin writes them ([`Self::write_tx_to_pick`]).
    pub(in crate::storage::sqlx) async fn record_what_stands_on_the_ended(&self) {
        let mut left = Unreadable::default();
        let recorded = self.record_what_is_owed(&mut left).await;
        self.say_what_is_left(left, recorded.err());
    }

    /// The write in which a coin is picked. Where an opening left its records
    /// owed ([`Self::say_what_is_left`]) the same pass runs in it first and is
    /// committed for itself, so that the end of the action does not undo it:
    /// `None`, and the caller reads again what is offered, which this process
    /// or another has changed. An error of the pass is a warning, and the write
    /// is begun anew without it.
    pub(in crate::storage::sqlx) async fn write_tx_to_pick(
        &self,
    ) -> Result<Option<Transaction<'static, Sqlite>>> {
        let mut write = self.write_tx().await?;
        if !self.owes_records.load(SeqCst) {
            return Ok(Some(write));
        }
        let mut left = Unreadable::default();
        let recorded = match self.record_owed_on(&mut write, &mut left).await {
            Ok(()) => commit(write).await,
            Err(why) => {
                drop(write);
                Err(why)
            }
        };
        let fault = recorded.err();
        let cut_short = fault.is_some();
        self.say_what_is_left(left, fault);
        if cut_short {
            return self.write_tx().await.map(Some);
        }
        Ok(None)
    }

    /// The warnings of one pass, and whether the next pick runs it again:
    /// where it was cut short by `fault`, and not for a payment it looked at
    /// and could not judge, whose rows read the same at every call.
    fn say_what_is_left(&self, left: Unreadable, fault: Option<Error>) {
        self.owes_records.store(fault.is_some(), SeqCst);
        if let Some((payments, why)) = left.told() {
            tracing::warn!(
                payments,
                why = %why,
                marker = "ended_parent_left_unread",
                "what stands on an ended payment is not recorded where a row does not read"
            );
        }
        if let Some(why) = fault {
            tracing::warn!(
                error = %why,
                marker = "ended_parent_records_not_written",
                "what stands on the ended payments is not recorded yet: the next action that picks a coin, the next opening or the status review does it"
            );
        }
    }

    /// The lock is asked for only where a record is owed. A coin whose row
    /// gives no whole number for its `vout` stays owed: its record is not
    /// written, so each opening asks again, and it is not named (#1116).
    async fn record_what_is_owed(&self, left: &mut Unreadable) -> Result<()> {
        if self.owed(left).await?.is_empty() {
            return Ok(());
        }
        self.record_over(left).await
    }

    /// The ended payments with a record missing that are over, each with what
    /// is built on it. One that cannot be judged goes to `left`.
    async fn owed(&self, left: &mut Unreadable) -> Result<Vec<(i64, spends::Line)>> {
        self.owed_on(&mut *self.pool().acquire().await?, left).await
    }

    /// [`Self::owed`], read on `conn`.
    async fn owed_on(
        &self,
        conn: &mut SqliteConnection,
        left: &mut Unreadable,
    ) -> Result<Vec<(i64, spends::Line)>> {
        let roots = sqlx::query(NOT_RECORDED).fetch_all(&mut *conn).await?;
        let (mut owed, mut judged) = (Vec::new(), HashSet::new());
        for row in &roots {
            let id: i64 = get(row, "transaction_id")?;
            // One row a coin: a payment is judged once.
            if !judged.insert(id) {
                continue;
            }
            match self.line_over(conn, id, get(row, "txid")).await {
                Ok(line) => owed.extend(line.map(|line| (id, line))),
                Err(why) => left.leave(format!("the ended payment {id} is left: {why}")),
            }
        }
        Ok(owed)
    }

    /// What is owed, read and recorded in `write`, a write that has begun. It
    /// is READ UNDER THE LOCK, so a pair another process settled, or recorded,
    /// before it is given nothing, and on `write` itself: nothing waits for a
    /// reader while the lock is held.
    async fn record_owed_on(
        &self,
        write: &mut SqliteConnection,
        left: &mut Unreadable,
    ) -> Result<()> {
        let now = chrono::Utc::now();
        for (root, line) in self.owed_on(write, left).await? {
            contested_change::record_standing_over(write, &line, &[root], now).await?;
        }
        Ok(())
    }

    /// The opening's write, in which what is owed is read again.
    ///
    /// It is on the store's one writer, which waits for the lock no
    /// longer than [`LOCK_WAIT`] here. Its connection is not used again: the
    /// next write opens one that waits as every write does.
    async fn record_over(&self, left: &mut Unreadable) -> Result<()> {
        let writer = tokio::time::timeout(LOCK_WAIT, self.writer_conn()).await;
        let mut writer = writer.map_err(|_| Error::StoreBusy {
            reason: StoreBusyReason::WriterNotAcquired,
        })??;
        writer.close_on_drop();
        let wait = format!("PRAGMA busy_timeout = {}", LOCK_WAIT.as_millis());
        sqlx::query(sqlx::AssertSqlSafe(wait))
            .execute(&mut *writer)
            .await?;
        let mut write = writer.begin_with("BEGIN IMMEDIATE").await?;
        if !matches!(self.one_wallet.ask(&mut write, None).await?, Asks::Open) {
            return Err(refusal_on(&mut write, None).await?);
        }
        *left = Unreadable::default();
        self.record_owed_on(&mut write, left).await?;
        commit(write).await
    }

    /// What is built on the ended payment `id`, where it is over
    /// ([`Self::root_is_over`]).
    async fn line_over(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
        txid: Result<String>,
    ) -> Result<Option<spends::Line>> {
        if !self.root_is_over_on(conn, &txid?).await? {
            return Ok(None);
        }
        Ok(Some(spends::built_on(conn, &[id]).await?))
    }
}

#[cfg(test)]
#[path = "ended_roots_tests.rs"]
mod tests;
