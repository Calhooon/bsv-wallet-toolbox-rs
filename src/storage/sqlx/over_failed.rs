//! NOTHING STANDS ON A PAYMENT THAT IS `failed` IN THIS WALLET. An action is
//! built on what its bundle carries: the transactions it spends from and, of
//! each that has no proof, those that one spends from. Where one of them is
//! `failed` here, the action can never be mined as far as this wallet knows,
//! so no road signs it, hands it out, queues it or posts it.
//!
//! ONE FUNCTION SAYS SO, [`failed_in`], of a bundle that holds what its roots
//! need and no more. Who asks:
//!
//! - the assembly of `createAction`, ahead of its action's signing, whatever
//!   its options (`create_action::beef`);
//! - the pick and the must-spend list, of each coin's own bundle
//!   (`change_coin_gap`), once an assembly was refused: a coin is offered and
//!   left out whether or not a record withholds it (`contested_change`);
//! - `signAction` and a `sendWith` that queues, of the bundle the action was
//!   stored with ([`refuse_over_failed_on`]);
//! - the status review, of an action no broadcaster was given
//!   ([`StorageSqlx::end_unsent_over_failed`]).
//!
//! A post asks the same of what its bytes carry, in the write of its start
//! (`post_record`).
//!
//! It reads the word `failed` alone. A proof outranks it: what is proven needs
//! none of its ancestors, so they are not in the bundle. No other word does,
//! and none stands for it: neither a broadcaster's nor a request's.

use bsv_rs::transaction::{Beef, BeefTx};
use chrono::Utc;
use sqlx::SqliteConnection;

use super::create_action::{compact_stored_beef, parse_input_txids, prune_beef_to_roots};
use super::end_record::{EndCause, Why};
use super::ended_line::{end_rows_on, ending_of, With};
use super::StorageSqlx;
use crate::error::{Error, Result};
use crate::services::WalletServices;
use crate::txid_text::BeefText;

/// Whether the store holds a failed payment at all: one seek.
const ANY_FAILED_SQL: &str = "SELECT EXISTS (SELECT 1 FROM transactions WHERE status = 'failed')";

/// Those of the txids `?1` this wallet holds as `failed`, with no row of it that
/// is not, in the order given.
const FAILED_SQL: &str = "\
    SELECT c.value FROM json_each(+?1) c \
      CROSS JOIN transactions t ON t.txid IN (c.value, upper(c.value)) \
    GROUP BY c.key HAVING MIN(t.status = 'failed') = 1 ORDER BY c.key";

/// The payment `failed` in this wallet that `beef` carries with no proof, the
/// first in its order. `beef` is pruned to what its roots need
/// ([`prune_beef_to_roots`]), so one of them stands on it. An entry by its txid
/// alone is one a path of the bundle proves. A bundle of proven transactions
/// asks the store nothing, and a store with no failed payment is asked no more
/// than that.
pub(super) async fn failed_in(conn: &mut SqliteConnection, beef: &Beef) -> Result<Option<String>> {
    Ok(every_failed_in(conn, beef).await?.into_iter().next())
}

/// [`failed_in`], each of them.
async fn every_failed_in(conn: &mut SqliteConnection, beef: &Beef) -> Result<Vec<String>> {
    let unproven = beef.txs().iter();
    let unproven = unproven.filter(|tx| tx.bump_index().is_none() && !tx.is_txid_only());
    let unproven: Vec<String> = unproven.map(BeefTx::id).collect();
    if unproven.is_empty() || !any_failed(conn).await? {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(FAILED_SQL)
        .bind(serde_json::to_string(&unproven)?)
        .fetch_all(&mut *conn)
        .await?)
}

async fn any_failed(conn: &mut SqliteConnection) -> Result<bool> {
    let any = sqlx::query_scalar(ANY_FAILED_SQL);
    Ok(any.fetch_one(&mut *conn).await?)
}

/// [`every_failed_in`] of a bundle stored earlier, for an action that spends from
/// `roots`: with the proofs that came since, which end what it needs. A bundle
/// that does not read, or that carries none of `roots`, says nothing here, and
/// is refused where it is used.
async fn failed_under(
    conn: &mut SqliteConnection,
    stored: &[u8],
    roots: &[String],
) -> Result<Vec<String>> {
    if !any_failed(conn).await? {
        return Ok(Vec::new());
    }
    let Ok(mut beef) = Beef::from_binary(stored) else {
        return Ok(Vec::new());
    };
    let carries = |root: &String| beef.find_txid_text(root).is_some();
    if !roots.iter().any(carries) {
        return Ok(Vec::new());
    }
    // Nothing in all it carries, nothing in the part of it that is needed.
    if every_failed_in(conn, &beef).await?.is_empty() {
        return Ok(Vec::new());
    }
    compact_stored_beef(&mut *conn, None, &mut beef, None).await?;
    prune_beef_to_roots(&mut beef, roots)?;
    every_failed_in(conn, &beef).await
}

/// Refuses the action whose signed bytes are `raw_tx` and whose stored bundle
/// is `stored`, where it stands on a failed payment
/// (`Error::FailedAncestor`), on the caller's connection: nothing is written.
pub(super) async fn refuse_over_failed_on(
    conn: &mut SqliteConnection,
    stored: Option<&[u8]>,
    raw_tx: &[u8],
) -> Result<()> {
    let (Some(stored), Ok(roots)) = (stored, parse_input_txids(raw_tx)) else {
        return Ok(());
    };
    match failed_under(conn, stored, &roots).await?.into_iter().next() {
        Some(txid) => Err(Error::FailedAncestor { txid }),
        None => Ok(()),
    }
}

/// An action that waits to be signed or sent, as the review reads it.
type Waiting = (i64, Option<Vec<u8>>, Option<Vec<u8>>);

/// The actions of this wallet that wait to be signed or sent. One a caller
/// holds with `noSend` is not among them: its host sends it or aborts it.
const WAITING_SQL: &str = "\
    SELECT transaction_id FROM transactions \
    WHERE status IN ('unsigned', 'unprocessed', 'sending') AND is_outgoing = 1 \
      AND EXISTS (SELECT 1 FROM transactions WHERE status = 'failed') \
    ORDER BY transaction_id";

/// One of them, with its bytes and its bundle, while it still waits.
const WAITS_SQL: &str = "\
    SELECT t.transaction_id, t.raw_tx, COALESCE(t.input_beef, r.input_beef) \
    FROM transactions t LEFT JOIN proven_tx_reqs r ON r.txid = t.txid \
    WHERE t.transaction_id = ? AND t.status IN ('unsigned', 'unprocessed', 'sending')";

/// The transactions an action not signed yet spends from: the coins it holds,
/// and those it names from outside the store.
const SOURCES_SQL: &str = "\
    SELECT lower(COALESCE(NULLIF(o.txid, ''), m.txid)) FROM outputs o \
      JOIN transactions m ON m.transaction_id = o.transaction_id \
      WHERE o.spent_by = ?1 AND COALESCE(NULLIF(o.txid, ''), m.txid) IS NOT NULL \
    UNION SELECT other_txid FROM action_relations \
      WHERE transaction_id = ?1 AND kind LIKE 'names:%' AND holds = 1";

impl StorageSqlx {
    /// Ends each action that waits to be signed or sent and stands on a failed
    /// payment, with what is built on it, each in a write of its own: how
    /// many. One a broadcaster may hold is left (`held.rs`), and so is one that
    /// is built on something `completed` or that something `completed` is
    /// built on. The coins it held are asked after as
    /// every ended action's are (`ended_line`).
    pub(super) async fn end_unsent_over_failed(
        &self,
        services: Option<&dyn WalletServices>,
    ) -> Result<usize> {
        let waiting: Vec<i64> = sqlx::query_scalar(WAITING_SQL)
            .fetch_all(self.pool())
            .await?;
        let mut count = 0usize;
        for id in waiting {
            let Some(failed) = self.waits_over_failed(id).await? else {
                continue;
            };
            count = count.saturating_add(self.end_unsent(services, id, &failed).await?);
        }
        Ok(count)
    }

    /// The failed payment the action `id` stands on, read ahead of any write.
    async fn waits_over_failed(&self, id: i64) -> Result<Option<String>> {
        let mut conn = self.pool().acquire().await?;
        waits_over_failed_on(&mut conn, id).await
    }

    async fn end_unsent(
        &self,
        services: Option<&dyn WalletServices>,
        id: i64,
        failed: &str,
    ) -> Result<usize> {
        let mut write = self.write_tx().await?;
        // Read again in this write: it may have moved, or the payment come back.
        if waits_over_failed_on(&mut write, id).await?.is_none() {
            return Ok(0);
        }
        let mut line = super::spends::built_on(&mut write, &[id]).await?;
        let walked = line.walk(&[id]).into_iter().map(|(id, _)| id);
        let these: Vec<i64> = std::iter::once(id).chain(walked).collect();
        let with = With::WhatNobodyHolds;
        let ending = ending_of(self, &mut write, &line, &[], &these, with).await?;
        // Held itself, it stands, and what is built on it with it.
        if !ending.standing.contains(&id) {
            return Ok(0);
        }
        let why = Why {
            root: Some(failed),
            ..Why::of(EndCause::NotKnown)
        };
        let ended = end_rows_on(&mut write, &mut line, &[], ending, why, Utc::now()).await?;
        super::storage_sqlx::commit(write).await?;
        let settled = self.settle_ended(services, &ended).await;
        tracing::warn!(
            transaction_id = id,
            failed = %failed,
            ended = ended.with_it.len(),
            restored = settled.restored,
            kept_locked = settled.kept,
            marker = "unsent_over_failed_ended",
            "an action no broadcaster was given is built on a payment that failed in this wallet: it is ended"
        );
        Ok(ended.with_it.len())
    }
}

async fn waits_over_failed_on(conn: &mut SqliteConnection, id: i64) -> Result<Option<String>> {
    let waits: Option<Waiting> = sqlx::query_as(WAITS_SQL)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?;
    let Some((id, raw_tx, Some(stored))) = waits else {
        return Ok(None);
    };
    let roots = match raw_tx.filter(|raw| !raw.is_empty()) {
        Some(raw) => parse_input_txids(&raw).unwrap_or_default(),
        None => {
            sqlx::query_scalar(SOURCES_SQL)
                .bind(id)
                .fetch_all(&mut *conn)
                .await?
        }
    };
    if roots.is_empty() {
        return Ok(None);
    }
    for failed in failed_under(conn, &stored, &roots).await? {
        if stands_below_none_completed(conn, id, &failed).await? {
            return Ok(Some(failed));
        }
    }
    Ok(None)
}

/// Whether the action `id` is built on `failed` with nothing `completed`
/// between them. What stands on a `completed` one is not ended, by this or any
/// road: its proof settles it.
async fn stands_below_none_completed(
    conn: &mut SqliteConnection,
    id: i64,
    failed: &str,
) -> Result<bool> {
    let rows = "SELECT transaction_id FROM transactions \
                WHERE txid IN (?1, upper(?1)) AND status = 'failed'";
    let rows: Vec<i64> = sqlx::query_scalar(rows)
        .bind(failed)
        .fetch_all(&mut *conn)
        .await?;
    let line = super::spends::built_on(conn, &rows).await?;
    Ok(line.members.contains_key(&id))
}
