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
//! where it could not, the first `createAction` does, ahead of picking its
//! coins ([`StorageSqlx::write_tx_to_pick`]). The public allocator
//! (`output_selection.rs`), called directly, does not.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::{Connection, Sqlite, SqliteConnection, Transaction};

use super::super::super::one_wallet::{refusal_on, Asks};
use super::super::super::stored_rows::{get, vout, Unreadable};
use super::super::super::{abort_action, contested_change, held, poisoned_chain, spends};
use super::super::write_tx_error;
use super::{commit, Result, StorageSqlx};
use crate::error::{Error, StoreBusyReason};

/// How long an opening waits for the writer, and again for the write lock, to
/// write what it owes: long enough for a write of another process to end, and
/// half a second at the most for both.
const LOCK_WAIT: Duration = Duration::from_millis(250);

/// WHETHER THE STORE OWES RECORDS, for every handle of it, as a number that no
/// change gives twice: odd while they are owed. A pass that ran whole lowers it
/// with the writer still held, so a call that waits for the writer behind the
/// pass finds it down; an opening that failed raises it, and not over a pass
/// that ran whole since the opening began. Two equal numbers say that no pass
/// has ended between them.
#[derive(Default)]
pub(in crate::storage::sqlx) struct Owed(AtomicU64);

impl Owed {
    fn now(&self) -> u64 {
        self.0.load(SeqCst)
    }

    fn says_owed(number: u64) -> bool {
        number % 2 == 1
    }

    /// A pass ran whole. Called with the writer held.
    fn settled(&self) {
        let mut seen = self.now();
        while let Err(now) = self.move_on(seen, (seen | 1).wrapping_add(1)) {
            seen = now;
        }
    }

    /// An opening that began at `since` found nothing owed.
    fn none_found(&self, since: u64) {
        if Self::says_owed(since) {
            // Moved meanwhile: whoever moved it knows better.
            let _ = self.move_on(since, since.wrapping_add(1));
        }
    }

    /// An opening that began at `since` failed: whether records are owed now.
    fn left(&self, since: u64) -> bool {
        let _ = self.move_on(since, since | 1);
        Self::says_owed(self.now())
    }

    fn move_on(&self, from: u64, to: u64) -> std::result::Result<u64, u64> {
        self.0.compare_exchange(from, to, SeqCst, SeqCst)
    }
}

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
    "SELECT p.transaction_id, p.txid, o.output_id, o.vout, c.transaction_id AS child \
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

/// Whether a record says by a coin of the payment `?2` that `?1` spends it.
/// Asked of a coin whose row gives no index for its `vout` alone: the writer of
/// the records finds such a coin by its spender, and gives one of the two's
/// coins a record that way, so the others stay without.
const RECORDED_BESIDE: &str = "\
    SELECT EXISTS (SELECT 1 FROM monitor_events e \
      CROSS JOIN outputs o ON o.output_id = json_extract(e.details, '$.outputId') \
      WHERE e.event = 'inputHeldByAnother' AND json_valid(e.details) \
        AND json_extract(e.details, '$.transactionId') = ?1 AND o.transaction_id = ?2)";

impl StorageSqlx {
    /// The ended payments something stands on, each with its txid. One whose
    /// txid cannot be read goes to `left`.
    pub(super) async fn ended_roots(&self, left: &mut Unreadable) -> Result<Vec<(i64, String)>> {
        let roots = sqlx::query(ROOTS).fetch_all(self.pool()).await?;
        left.each(&roots, |row| {
            Ok((get(row, "transaction_id")?, get(row, "txid")?))
        })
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
    pub(in crate::storage::sqlx) async fn root_is_over_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
    ) -> Result<bool> {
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
    /// meets itself) another warning says so, and the next `createAction`
    /// writes them ([`Self::write_tx_to_pick`]).
    pub(in crate::storage::sqlx) async fn record_what_stands_on_the_ended(&self) {
        let since = self.owes_records.now();
        let mut left = Unreadable::default();
        let recorded = self.record_what_is_owed(&mut left).await;
        #[cfg(test)]
        self.paused_after_a_pass().await;
        match recorded {
            Ok(written) => {
                if !written {
                    self.owes_records.none_found(since);
                }
                say_what_is_left(left);
            }
            Err(why) if self.owes_records.left(since) => say_not_written(&why),
            Err(_) => {}
        }
    }

    /// The moment an action reads what it is offered, taken ahead of the reads
    /// and given to the write that picks of it.
    pub(in crate::storage::sqlx) fn records_at(&self) -> u64 {
        self.owes_records.now()
    }

    /// The write in which a coin is picked of those read at `seen`. Where an
    /// opening left its records owed the same pass is run first
    /// ([`Self::record_what_was_left`]). `None` where one ran whole since, this
    /// call's or another's, or an opening has left one to run: the caller
    /// reads again what is offered.
    pub(in crate::storage::sqlx) async fn write_tx_to_pick(
        &self,
        seen: u64,
    ) -> Result<Option<Transaction<'static, Sqlite>>> {
        if self.record_what_was_left().await? {
            return Ok(None);
        }
        let write = self.write_tx().await?;
        Ok((self.owes_records.now() == seen).then_some(write))
    }

    /// For an action that picks a coin: the pass an opening left, where one did.
    /// Whether it ran whole, here or in a call this one waited behind. It is
    /// committed for itself, so that the end of the action does not undo it,
    /// and THE WRITER IS HELD UNTIL [`Owed`] SAYS SO: no call gets the writer
    /// between the two. A fault of the pass is a warning and no error of the
    /// call; a writer or a lock not had is the call's error, as it is of its
    /// own write.
    async fn record_what_was_left(&self) -> Result<bool> {
        if !Owed::says_owed(self.owes_records.now()) {
            return Ok(false);
        }
        let mut writer = self.writer_conn().await?;
        if !Owed::says_owed(self.owes_records.now()) {
            return Ok(true);
        }
        let write = writer.begin_with("BEGIN IMMEDIATE").await;
        let write = write.map_err(write_tx_error)?;
        let mut left = Unreadable::default();
        let Err(why) = self.pass(write, &mut left).await else {
            say_what_is_left(left);
            return Ok(true);
        };
        // It is up as it was: a pick only lowers it.
        say_not_written(&why);
        drop(writer);
        #[cfg(test)]
        self.paused_after_a_pass().await;
        Ok(false)
    }

    /// Tests only: the wait a test asked for, once.
    #[cfg(test)]
    async fn paused_after_a_pass(&self) {
        let pause = Duration::from_millis(self.pause_after_a_pass.swap(0, SeqCst));
        if !pause.is_zero() {
            tokio::time::sleep(pause).await;
        }
    }

    /// The lock is asked for only where a record is owed: not for a coin that
    /// goes to `left`. Whether there was anything to write.
    async fn record_what_is_owed(&self, left: &mut Unreadable) -> Result<bool> {
        if self.owed(left).await?.is_empty() {
            return Ok(false);
        }
        self.record_over(left).await?;
        Ok(true)
    }

    /// The ended payments with a record missing that are over, each with what
    /// is built on it. One that cannot be judged goes to `left`, and so does a
    /// coin whose `vout` is no whole number where what spends it is on record
    /// beside it: its change is withheld by that record.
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
        // One row a coin: a payment is judged once.
        let mut judged: BTreeMap<i64, Option<spends::Line>> = BTreeMap::new();
        let mut owing = BTreeSet::new();
        for row in &roots {
            let id: i64 = get(row, "transaction_id")?;
            if let Entry::Vacant(new) = judged.entry(id) {
                let line = self.line_over(conn, id, get(row, "txid")).await;
                new.insert(line.unwrap_or_else(|why| {
                    left.leave(format!("the ended payment {id} is left: {why}"));
                    None
                }));
            }
            if judged[&id].is_none() {
                continue;
            }
            if let Err(why) = vout(row) {
                let beside = sqlx::query_scalar(RECORDED_BESIDE)
                    .bind(get::<i64>(row, "child")?)
                    .bind(id);
                if beside.fetch_one(&mut *conn).await? {
                    left.leave(format!("a coin of the ended payment {id} is left: {why}"));
                    continue;
                }
            }
            owing.insert(id);
        }
        judged.retain(|id, _| owing.contains(id));
        let owed = judged.into_iter();
        let owed = owed.filter_map(|(id, line)| Some((id, line?))).collect();
        Ok(owed)
    }

    /// The pass: what is owed, read and recorded in `write`, and committed. It
    /// is READ UNDER THE LOCK, so a pair another process settled, or recorded,
    /// before it is given nothing, and on `write` itself: nothing waits for a
    /// reader while the lock is held. `write` is begun on a connection the
    /// caller holds until this returns.
    async fn pass(&self, mut write: Transaction<'_, Sqlite>, left: &mut Unreadable) -> Result<()> {
        self.refuse_several_on(&mut write).await?;
        *left = Unreadable::default();
        let now = chrono::Utc::now();
        let mut no_index = false;
        for (root, line) in self.owed_on(&mut write, left).await? {
            no_index |= line.children(root).any(|(vout, _)| vout.is_none());
            contested_change::record_standing_over(&mut write, &line, &[root], now).await?;
        }
        if no_index {
            // Which of such coins were given no record is known now.
            *left = Unreadable::default();
            self.owed_on(&mut write, left).await?;
        }
        commit(write).await?;
        #[cfg(test)]
        self.paused_after_a_pass().await;
        self.owes_records.settled();
        Ok(())
    }

    /// The opening's write, in which what is owed is read again.
    ///
    /// It is on the store's one writer ([`Self::impatient_writer`]).
    async fn record_over(&self, left: &mut Unreadable) -> Result<()> {
        let mut writer = self.impatient_writer().await?;
        let write = writer.begin_with("BEGIN IMMEDIATE").await?;
        self.pass(write, left).await
    }

    /// The store's one writer, which waits for the lock no longer than
    /// [`LOCK_WAIT`]. Its connection is not used again: the next write opens
    /// one that waits as every write does.
    pub(in crate::storage::sqlx) async fn impatient_writer(
        &self,
    ) -> Result<PoolConnection<Sqlite>> {
        let writer = tokio::time::timeout(LOCK_WAIT, self.writer_conn()).await;
        let mut writer = writer.map_err(|_| Error::StoreBusy {
            reason: StoreBusyReason::WriterNotAcquired,
        })??;
        writer.close_on_drop();
        let wait = format!("PRAGMA busy_timeout = {}", LOCK_WAIT.as_millis());
        sqlx::query(sqlx::AssertSqlSafe(wait))
            .execute(&mut *writer)
            .await?;
        Ok(writer)
    }

    /// A write of an opening on that writer, refused where the store holds
    /// several wallets.
    pub(in crate::storage::sqlx) async fn begin_at_opening<'a>(
        &self,
        writer: &'a mut PoolConnection<Sqlite>,
    ) -> Result<Transaction<'a, Sqlite>> {
        let mut write = writer.begin_with("BEGIN IMMEDIATE").await?;
        self.refuse_several_on(&mut write).await?;
        Ok(write)
    }

    async fn refuse_several_on(&self, write: &mut SqliteConnection) -> Result<()> {
        match self.one_wallet.ask(write, self.writes_for).await? {
            Asks::Open => Ok(()),
            _ => Err(refusal_on(write, None).await?),
        }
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

/// The payments a whole pass looked at and could not judge, and the coins it
/// gave no record, in one warning. No pick runs it again for them, whose rows
/// read the same at every call; one that was cut short names none, and the next
/// names them.
fn say_what_is_left(left: Unreadable) {
    if let Some((left, why)) = left.told() {
        tracing::warn!(
            left,
            why = %why,
            marker = "ended_parent_left_unread",
            "what stands on an ended payment is not recorded where a row does not read"
        );
    }
}

fn say_not_written(why: &Error) {
    tracing::warn!(
        error = %why,
        marker = "ended_parent_records_not_written",
        "what stands on the ended payments is not recorded yet: the next createAction, the next opening or the status review does it"
    );
}

#[cfg(test)]
#[path = "ended_roots_tests.rs"]
mod tests;
