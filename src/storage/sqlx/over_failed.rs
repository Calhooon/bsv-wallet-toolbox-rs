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
//! - `signAction` and every action a `sendWith` names, of the bundle the action
//!   was stored with ([`refuse_over_failed_on`]);
//! - the status review, of an action no broadcaster was given
//!   ([`StorageSqlx::end_unsent_over_failed`]).
//!
//! `createAction` asks twice, and needs both. Asked ahead of the write lock, a
//! refusal waits for no writer and the pick may take another coin; asked again
//! under it, a payment that failed between the two is not signed over.
//!
//! A post asks the same of what its bytes carry, in the write of its start
//! (`post_record`).
//!
//! It reads the word `failed` alone. A proof outranks it: what is proven needs
//! none of its ancestors, so a bundle written before the proof came is cut at
//! it ([`cut_at_proofs`]) before anything is refused, and a checked proof that
//! waits for its depth counts with no cut ([`failed_below`]). No other word does,
//! and none stands for it: neither a broadcaster's nor a request's.

use std::collections::HashSet;

use bsv_rs::transaction::{Beef, BeefTx, ChainTracker};
use chrono::Utc;
use sqlx::{SqliteConnection, SqlitePool};

use super::beaten::proof_checked;
use super::create_action::{
    compact_stored_beef, drop_unnamed_paths, parse_input_txids, prune_beef_to_roots,
    stored_bump_refuted,
};
use super::end_record::{EndCause, Why};
use super::ended_line::{end_rows_on, ending_of, Ending, With};
use super::spends::Line;
use super::stored_rows::Unreadable;
use super::unread_bytes::bytes_of_row_on;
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

/// Those of the txids `?1` whose proof was checked and that the store holds no
/// proof row of: the proof waits for the depth the store asks (`beaten.rs`).
const KEPT_FOR_LATER_SQL: &str = "\
    SELECT value FROM json_each(+?1) \
    WHERE EXISTS (SELECT 1 FROM proof_root_checks c WHERE c.txid = value) \
      AND NOT EXISTS (SELECT 1 FROM proven_txs p WHERE p.txid = value)";

/// The payment `failed` in this wallet that `roots` stand on, the first in the
/// order of `beef`, the bundle that carries what they need and no more
/// ([`prune_beef_to_roots`]). An entry by its txid alone is one a path of the
/// bundle proves. A bundle of proven transactions asks the store nothing, and a
/// store with no failed payment is asked no more than that.
///
/// A bundle may have been written before a proof this store holds now, so where
/// it carries a failed payment it is first cut at those proofs, and is left so
/// ([`cut_at_proofs`]).
pub(super) async fn failed_in(
    conn: &mut SqliteConnection,
    proofs: Proofs<'_>,
    beef: &mut Beef,
    roots: &[String],
) -> Result<Option<String>> {
    let unproven = |tx: &BeefTx| tx.bump_index().is_none() && !tx.is_txid_only();
    if !beef.txs().iter().any(unproven) || !any_failed(conn).await? {
        return Ok(None);
    }
    if failed_among(conn, beef).await?.is_empty() {
        return Ok(None);
    }
    cut_at_proofs(conn, proofs, beef, roots).await?;
    Ok(failed_below(conn, beef, roots).await?.into_iter().next())
}

/// How a proof the store holds is read: against `tracker`, and with `writer`
/// the answer on one never checked is recorded.
#[derive(Clone, Copy, Default)]
pub(super) struct Proofs<'a> {
    pub(super) writer: Option<&'a SqlitePool>,
    pub(super) tracker: Option<&'a dyn ChainTracker>,
}

/// Cuts `beef` at every proof the store holds of what it carries: a proven
/// payment needs nothing of what it was built on. A proof whose root the
/// headers refuse cuts nothing, as in the ancestor walk (`beef_walk`), and its
/// path is in no bundle.
async fn cut_at_proofs(
    conn: &mut SqliteConnection,
    proofs: Proofs<'_>,
    beef: &mut Beef,
    roots: &[String],
) -> Result<()> {
    let before = beef.unproven_txids();
    let mut refuted = false;
    compact_stored_beef(&mut *conn, proofs.writer, beef, proofs.tracker).await?;
    for txid in &before {
        let entry = beef.find_txid_text(txid);
        let Some(path) = entry.and_then(BeefTx::bump_index) else {
            continue;
        };
        let path = beef.bumps()[path].clone();
        if stored_bump_refuted(proofs.tracker, &path, txid).await {
            let _ = beef.set_bump_index(bsv_rs::Txid::from_hex(txid)?, None);
            refuted = true;
        }
    }
    if refuted {
        drop_unnamed_paths(beef)?;
    }
    prune_beef_to_roots(beef, roots)
}

/// Cuts the caller's bundle `beef` ([`cut_at_proofs`]) where it names a failed
/// payment by its txid alone: what the store proves above that one needs
/// nothing of it, and what is left of the bundle asks the store for no bytes of
/// a failed payment.
pub(super) async fn cut_what_is_named(
    conn: &mut SqliteConnection,
    proofs: Proofs<'_>,
    beef: &mut Beef,
    roots: &[String],
) -> Result<()> {
    let named = beef.txs().iter().filter(|tx| tx.is_txid_only());
    let named: Vec<String> = named.map(|tx| tx.txid().to_string()).collect();
    if named.is_empty() || !any_failed(conn).await? || failed_of(conn, &named).await?.is_empty() {
        return Ok(());
    }
    cut_at_proofs(conn, proofs, beef, roots).await
}

/// Each payment `failed` in this wallet that `beef` carries with no proof.
async fn failed_among(conn: &mut SqliteConnection, beef: &Beef) -> Result<Vec<String>> {
    failed_of(conn, &beef.unproven_txids()).await
}

/// Those of `txids` this wallet holds as `failed` ([`FAILED_SQL`]).
async fn failed_of(conn: &mut SqliteConnection, txids: &[String]) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(FAILED_SQL)
        .bind(serde_json::to_string(txids)?)
        .fetch_all(&mut *conn)
        .await?)
}

/// Those of `txids`, in lower case, that are over in this wallet, as what is
/// built on one is: held as `failed` ([`FAILED_SQL`]), and no proof of it was
/// checked, which outranks that word.
pub(super) async fn ended_among(
    conn: &mut SqliteConnection,
    txids: impl Iterator<Item = &str>,
) -> Result<HashSet<String>> {
    let txids: HashSet<String> = txids.map(str::to_ascii_lowercase).collect();
    if txids.is_empty() {
        return Ok(txids);
    }
    let ended = format!(
        "WITH failed (txid) AS ({FAILED_SQL}) SELECT txid FROM failed WHERE NOT {}",
        proof_checked("failed.txid")
    );
    let ended = sqlx::query_scalar(sqlx::AssertSqlSafe(ended))
        .bind(serde_json::to_string(&txids)?)
        .fetch_all(&mut *conn)
        .await?;
    Ok(ended.into_iter().collect())
}

/// Those of [`failed_among`] that `roots` stand on, once `beef` is cut. A payment
/// whose checked proof waits for its depth is proven, though the store holds no
/// path to cut the bundle at: it is no failed one, and nothing below it is
/// needed.
async fn failed_below(
    conn: &mut SqliteConnection,
    beef: &Beef,
    roots: &[String],
) -> Result<Vec<String>> {
    let mut failed = failed_among(conn, beef).await?;
    if failed.is_empty() {
        return Ok(failed);
    }
    let kept: Vec<String> = sqlx::query_scalar(KEPT_FOR_LATER_SQL)
        .bind(serde_json::to_string(&beef.unproven_txids())?)
        .fetch_all(&mut *conn)
        .await?;
    if kept.is_empty() {
        return Ok(failed);
    }
    let mut reached: HashSet<String> = HashSet::new();
    let mut next: Vec<String> = roots.iter().map(|root| root.to_ascii_lowercase()).collect();
    while let Some(txid) = next.pop() {
        let Some(entry) = beef.find_txid_text(&txid) else {
            continue;
        };
        let can_prove = entry
            .raw_tx()
            .is_some_and(crate::proof_leaf::path_can_prove);
        let proven = entry.bump_index().is_some() || (can_prove && kept.contains(&txid));
        if !proven && reached.insert(txid) {
            next.extend(entry.input_txids().iter().map(ToString::to_string));
        }
    }
    failed.retain(|txid| reached.contains(txid));
    Ok(failed)
}

async fn any_failed(conn: &mut SqliteConnection) -> Result<bool> {
    let any = sqlx::query_scalar(ANY_FAILED_SQL);
    Ok(any.fetch_one(&mut *conn).await?)
}

/// What the store says of a bundle stored earlier.
#[derive(Default)]
struct Under {
    /// Each failed payment its action stands on.
    failed: Vec<String>,
    /// The bundle, where a proof that came since cut it.
    cut: Option<Beef>,
}

/// [`Under`], of the bundle `stored` of an action that spends from `roots`.
/// `read`: the same bundle where the caller has parsed it. One that does not
/// read, or that carries none of `roots`, says nothing here, and is refused
/// where it is used.
async fn failed_under(
    conn: &mut SqliteConnection,
    stored: &[u8],
    read: Option<Beef>,
    roots: &[String],
) -> Result<Under> {
    if !any_failed(conn).await? {
        return Ok(Under::default());
    }
    let Some(mut beef) = read.or_else(|| Beef::from_binary(stored).ok()) else {
        return Ok(Under::default());
    };
    let carries = |root: &String| beef.find_txid_text(root).is_some();
    // Nothing in all it carries, nothing in the part of it that is needed.
    if !roots.iter().any(carries) || failed_among(conn, &beef).await?.is_empty() {
        return Ok(Under::default());
    }
    let unproven = beef.unproven_txids().len();
    cut_at_proofs(conn, Proofs::default(), &mut beef, roots).await?;
    let failed = failed_below(conn, &beef, roots).await?;
    let is_cut = failed.is_empty() && beef.unproven_txids().len() < unproven;
    Ok(Under {
        failed,
        cut: is_cut.then_some(beef),
    })
}

/// Refuses the action whose signed bytes are `raw_tx` and whose stored bundle
/// is `stored` (`read` where the caller has parsed it), where it stands on a
/// failed payment (`Error::FailedAncestor`), on the caller's connection:
/// nothing is written. The bundle to use in its place, where proofs that came
/// since it was stored cut a failed payment off it.
pub(super) async fn refuse_over_failed_on(
    conn: &mut SqliteConnection,
    stored: Option<&[u8]>,
    read: Option<Beef>,
    raw_tx: &[u8],
) -> Result<Option<Vec<u8>>> {
    let Some(stored) = stored else {
        return Ok(None);
    };
    let Ok(roots) = parse_input_txids(raw_tx) else {
        return Ok(None);
    };
    let Under { failed, cut } = failed_under(conn, stored, read, &roots).await?;
    if let Some(txid) = failed.into_iter().next() {
        return Err(Error::FailedAncestor { txid });
    }
    let Some(mut cut) = cut else {
        return Ok(None);
    };
    cut.sort_txs();
    Ok(Some(cut.to_binary()?))
}

/// An action that waits to be signed or sent, as the review reads it.
type Waiting = (i64, Option<String>, Option<Vec<u8>>, Option<Vec<u8>>);

/// The actions of this wallet that wait to be signed or sent. One signed with
/// `noSend` is not among them: its host sends it or aborts it.
const WAITING_SQL: &str = "\
    SELECT transaction_id FROM transactions \
    WHERE status IN ('unsigned', 'unprocessed', 'sending') AND is_outgoing = 1 \
      AND EXISTS (SELECT 1 FROM transactions WHERE status = 'failed') \
    ORDER BY transaction_id";

/// One of them, with its txid, its row's bytes and its bundle, while it still
/// waits.
const WAITS_SQL: &str = "\
    SELECT t.transaction_id, t.txid, t.raw_tx, COALESCE(t.input_beef, r.input_beef) \
    FROM transactions t LEFT JOIN proven_tx_reqs r ON r.txid = t.txid \
    WHERE t.transaction_id = ? AND t.status IN ('unsigned', 'unprocessed', 'sending')";

/// The transactions an action spends from where the store holds no bytes of it
/// (not signed yet, or none that hash to its txid): the coins it holds, and
/// those it names from outside the store.
const SOURCES_SQL: &str = "\
    SELECT lower(COALESCE(NULLIF(o.txid, ''), m.txid)) FROM outputs o \
      JOIN transactions m ON m.transaction_id = o.transaction_id \
      WHERE o.spent_by = ?1 AND COALESCE(NULLIF(o.txid, ''), m.txid) IS NOT NULL \
    UNION SELECT other_txid FROM action_relations \
      WHERE transaction_id = ?1 AND kind LIKE 'names:%' AND holds = 1";

/// Whether a request of the txid `?1` has not ended.
const REQUEST_WAITS_SQL: &str = "\
    SELECT EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid IN (?1, upper(?1)) \
      AND status NOT IN ('failed', 'invalid', 'doubleSpend'))";

impl StorageSqlx {
    /// Ends each action that waits to be signed or sent and stands on a failed
    /// payment that is over ([`Self::is_over_on`]), with what is built on it,
    /// each in a write of its own: how many. Where the payment may come back
    /// the action is left as it is, its coins held: nothing signs, queues or
    /// posts it meanwhile, the send pass posts it once the payment is back, and
    /// its host may abort it. One a broadcaster may hold is left (`held.rs`),
    /// and so is one that is built on something `completed` or that something
    /// `completed` is built on. The coins it held are asked after as every
    /// ended action's are (`ended_line`). One whose rows do not read is left,
    /// named in one warning, and the others have their turn. So they have where
    /// an end cannot be written: that action stays whole, with what is built on
    /// it, and the first such fault is answered once the pass is over. A busy
    /// store ends the pass at once. The next pass begins again.
    ///
    /// An action is seen here by the rows of what it is built on: one over a
    /// payment that its caller's `inputBEEF` alone brought, with no row of its
    /// own (`spends::built_on`), is left with its coins to its host.
    pub(super) async fn end_unsent_over_failed(
        &self,
        services: Option<&dyn WalletServices>,
    ) -> Result<usize> {
        let waiting: Vec<i64> = sqlx::query_scalar(WAITING_SQL)
            .fetch_all(self.pool())
            .await?;
        let (mut count, mut left) = (0usize, Unreadable::default());
        let (mut fault, mut with_it) = (None, HashSet::new());
        for id in waiting {
            if with_it.contains(&id) {
                continue;
            }
            let read = self.waits_over_failed(id).await;
            let Some(failed) = or_left(&mut left, id, read)? else {
                continue;
            };
            match self.end_unsent(services, id, &failed, &mut left).await {
                Ok(ended) => count = count.saturating_add(ended),
                Err(busy @ Error::StoreBusy { .. }) => return Err(busy),
                Err(why) => {
                    fault = fault.or(Some(why));
                    // What is built on it ends in its write, or not at all:
                    // where that cannot be told the pass is over.
                    let Ok(line) = self.what_is_built_on(id).await else {
                        break;
                    };
                    with_it.extend(line.members.into_keys());
                }
            }
        }
        if let Some((actions, why)) = left.told() {
            tracing::warn!(
                actions,
                why = %why,
                marker = "unsent_over_failed_left_unread",
                "an action that waits to be signed or sent is left as it is where the store cannot tell what it stands on"
            );
        }
        fault.map_or(Ok(count), Err)
    }

    /// The failed payment the action `id` stands on, read ahead of any write.
    async fn waits_over_failed(&self, id: i64) -> Result<Option<String>> {
        let mut conn = self.pool().acquire().await?;
        self.waits_over_failed_on(&mut conn, id).await
    }

    async fn what_is_built_on(&self, id: i64) -> Result<Line> {
        let mut conn = self.pool().acquire().await?;
        super::spends::built_on(&mut conn, &[id]).await
    }

    async fn end_unsent(
        &self,
        services: Option<&dyn WalletServices>,
        id: i64,
        failed: &str,
        left: &mut Unreadable,
    ) -> Result<usize> {
        let mut write = self.write_tx().await?;
        let read = self.what_ends_with(&mut write, id).await;
        let Some((mut line, ending)) = or_left(left, id, read)? else {
            return Ok(0);
        };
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

    /// What ends with the action `id`, read again in the write that ends it: it
    /// may have moved, or the payment come back. Held itself, it stands, and
    /// what is built on it with it.
    async fn what_ends_with(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
    ) -> Result<Option<(Line, Ending)>> {
        if self.waits_over_failed_on(conn, id).await?.is_none() {
            return Ok(None);
        }
        let line = super::spends::built_on(conn, &[id]).await?;
        let walked = line.walk(&[id]).into_iter().map(|(id, _)| id);
        let these: Vec<i64> = std::iter::once(id).chain(walked).collect();
        let with = With::WhatNobodyHolds;
        let ending = ending_of(self, conn, &line, &[], &these, with).await?;
        Ok(ending.standing.contains(&id).then_some((line, ending)))
    }

    /// The payment the action `id` stands on that is over, while it waits.
    async fn waits_over_failed_on(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
    ) -> Result<Option<String>> {
        let waits: Option<Waiting> = sqlx::query_as(WAITS_SQL)
            .bind(id)
            .fetch_optional(&mut *conn)
            .await?;
        let Some((id, txid, held, Some(stored))) = waits else {
            return Ok(None);
        };
        let raw_tx = bytes_of_row_on(conn, txid.as_deref(), held).await?;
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
        for failed in failed_under(conn, &stored, None, &roots).await?.failed {
            if self.is_over_on(conn, &failed).await?
                && stands_below_none_completed(conn, id, &failed).await?
            {
                return Ok(Some(failed));
            }
        }
        Ok(None)
    }

    /// Whether the failed payment `txid` is over, by the test the records use
    /// (`ended_roots.rs`): no word of the chain says otherwise of it or of what
    /// is built on it, and no request of it still waits for one. One with no
    /// request is asked about no more.
    async fn is_over_on(&self, conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
        let waits: bool = sqlx::query_scalar(REQUEST_WAITS_SQL)
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?;
        Ok(!waits && self.root_is_over_on(conn, txid).await?)
    }
}

/// What was read of the action `id`; `None`, noted in `left`, where it does not
/// read. A store that does not answer would read no other: that is answered.
fn or_left<T>(left: &mut Unreadable, id: i64, read: Result<Option<T>>) -> Result<Option<T>> {
    match read {
        Ok(read) => Ok(read),
        Err(busy @ Error::StoreBusy { .. }) => Err(busy),
        Err(why) => {
            left.leave(format!("the action {id} is left: {why}"));
            Ok(None)
        }
    }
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

#[cfg(test)]
#[path = "over_failed_tests.rs"]
mod tests;
