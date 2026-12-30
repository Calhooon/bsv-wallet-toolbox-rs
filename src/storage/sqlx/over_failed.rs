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
//!   stored with ([`refuse_over_failed_on`]).
//!
//! A post asks the same of what its bytes carry, in the write of its start
//! (`post_record`).
//!
//! It reads the word `failed` alone. A proof outranks it: what is proven needs
//! none of its ancestors, so they are not in the bundle. No other word does,
//! and none stands for it: neither a broadcaster's nor a request's.

use bsv_rs::transaction::{Beef, BeefTx};
use sqlx::SqliteConnection;

use super::create_action::{compact_stored_beef, parse_input_txids, prune_beef_to_roots};
use crate::error::{Error, Result};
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
