//! WHICH CHANGE IS WITHHELD: that of a standing payment only one side of
//! whose coin can be mined, and that of one built on an ended payment.
//!
//! Two transactions of the wallet that both stand and spend one coin cannot
//! both be mined. Offering the change of both would count one coin twice,
//! and a payment funded by the loser's change is lost with it. So of all
//! that share a coin one is offered: the one that is mined, else the one the
//! coin's row names, else (the row names one that ended) the oldest. In the
//! same way what is built on a transaction that is ended is not offered while
//! that one is, whatever a mined sibling shows of it: a mined child says
//! nothing of the others. What is built on a withheld change is withheld with
//! it. Both stop at a transaction that is `completed`.
//!
//! A CHILD THAT IS MINED SHOWS ITS PARENTS. A transaction with a descendant
//! `completed` on a proof this store checked is in the chain ahead of it,
//! whatever the wallet did to it since: it counts as mined here, and
//! [`shown_mined_on`] is asked by every write that would end it or free a
//! coin it spends.
//!
//! What a transaction spends is read from its bytes (`spends`): a coin's row
//! names one spender of it, and may name the wrong one. Each write in which a
//! transaction COMES TO STAND calls [`record_standing_on`] and each in which
//! one ENDS calls [`record_ended_on`]; between them they keep one
//! `monitor_events` row for each transaction and coin that may be withheld.
//! Everything else is read when a coin is looked for
//! ([`withheld_change_on`]), so nothing has to be opened again and no
//! provider is asked. A store with no such row pays one seek of an index.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use sqlx::{Row, SqliteConnection};

use super::spends::{Line, Outpoint, Spends};
use crate::error::Result;

/// The `monitor_events` name of the record. Its details:
/// `{"transactionId":<a transaction that stands>,"outputId":<a coin it
/// spends, which another holds or whose maker is ended>}`. Neither purge
/// deletes it; the end of the transaction does.
pub(crate) const CONTESTED_INPUT_EVENT: &str = "inputHeldByAnother";

/// The records of the user `?1`: the transaction, the coin's own row (its
/// id, its place in the chain, who it names) and its maker. The records are
/// read first, and the rows they name by key.
const RECORDED_SQL: &str = "\
    WITH pair(tx, coin) AS MATERIALIZED (SELECT \
      CASE WHEN json_valid(details) THEN json_extract(details, '$.transactionId') END, \
      CASE WHEN json_valid(details) THEN json_extract(details, '$.outputId') END \
      FROM monitor_events WHERE event = 'inputHeldByAnother') \
    SELECT pair.tx, o.output_id, o.spent_by, o.vout, maker.transaction_id AS maker, \
           lower(COALESCE(NULLIF(o.txid, ''), maker.txid)) AS source \
    FROM pair CROSS JOIN outputs o ON o.output_id = pair.coin \
      CROSS JOIN transactions maker ON maker.transaction_id = o.transaction_id \
    WHERE o.user_id = ?1 AND pair.tx IS NOT NULL";

/// The free change of the user `?1` that the transactions `?2` made.
const FREE_CHANGE_SQL: &str = "\
    SELECT o.output_id FROM json_each(?2) made \
      CROSS JOIN outputs o ON o.transaction_id = made.value \
    WHERE o.user_id = ?1 AND o.change = 1 AND +o.spendable = 1 ORDER BY o.output_id";

/// A coin a record names.
struct Coin {
    outpoint: Outpoint,
    named: Option<i64>,
    /// Who spends it, as the records and the bytes say.
    by: BTreeSet<i64>,
}

/// Whether the store holds any record: one seek of the event's index.
pub(crate) const ANY_RECORD: &str =
    "EXISTS (SELECT 1 FROM monitor_events WHERE event = 'inputHeldByAnother')";

/// The free change of `user_id` that no pick takes and no listing shows, by
/// `output_id`, read ahead of a pick, a count or a listing on its own
/// connection; nothing is written. Its cost grows with the records and with
/// what is built on the transactions they name, never with the coins.
pub(crate) async fn withheld_change_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<Vec<i64>> {
    let any: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {ANY_RECORD}")))
        .fetch_one(&mut *conn)
        .await?;
    if !any {
        return Ok(Vec::new());
    }
    let records = sqlx::query(RECORDED_SQL)
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
    let mut line_of: BTreeSet<i64> = BTreeSet::new();
    let mut coins: BTreeMap<i64, Coin> = BTreeMap::new();
    for row in &records {
        let coin = coins.entry(row.get("output_id")).or_insert_with(|| Coin {
            outpoint: (
                row.get::<Option<String>, _>("source").unwrap_or_default(),
                row.get("vout"),
            ),
            named: row.get("spent_by"),
            by: row.get::<Option<i64>, _>("spent_by").into_iter().collect(),
        });
        coin.by.insert(row.get("tx"));
        line_of.insert(row.get("maker"));
    }
    let spends = Spends::on_read(conn).await?;
    let outpoints: Vec<Outpoint> = coins.values().map(|c| c.outpoint.clone()).collect();
    let by_bytes = spends.named_at(conn, user_id, &outpoints).await?;
    for (coin, by_bytes) in coins.values_mut().zip(by_bytes) {
        coin.by.extend(by_bytes);
        line_of.extend(&coin.by);
    }
    let line = spends.line_from(conn, &line_of).await?;
    let mined = line.mined();
    let mut withheld: HashSet<i64> = HashSet::new();
    for coin in coins.values() {
        let mut standing: Vec<i64> = coin.by.iter().copied().collect();
        standing.retain(|id| line.stands(*id, &mined));
        standing.sort_by_key(|id| (!mined.contains(id), Some(*id) != coin.named, *id));
        let others = standing.into_iter().skip(1);
        withheld.extend(others.filter(|id| !mined.contains(id)));
    }
    let ended = line.members.iter().filter(|(_, m)| m.status == "failed");
    let from = ended.map(|(id, _)| *id).chain(withheld.iter().copied());
    let open = |id| {
        line.members
            .get(&id)
            .is_some_and(|m| m.status != "completed")
    };
    let made_by: BTreeSet<i64> = line.built_on(from, open).into_iter().collect();
    Ok(sqlx::query_scalar(FREE_CHANGE_SQL)
        .bind(user_id)
        .bind(serde_json::to_string(&made_by)?)
        .fetch_all(&mut *conn)
        .await?)
}

/// The condition, over `outputs o`, that leaves `withheld` out: no text at
/// all where nothing is, so an ordinary wallet's queries are as they were.
pub(crate) fn leaving_out(withheld: &[i64]) -> String {
    if withheld.is_empty() {
        return String::new();
    }
    let ids: Vec<String> = withheld.iter().map(i64::to_string).collect();
    format!("AND o.output_id NOT IN ({})", ids.join(","))
}

/// Which of `ids` are shown to be in the chain by a transaction built on
/// them: some descendant `completed` on a proof this store checked.
pub(crate) async fn shown_mined_on(
    conn: &mut SqliteConnection,
    ids: &[i64],
) -> Result<HashSet<i64>> {
    let line = Spends::on_read(conn).await?.built_on(conn, ids).await?;
    let shown = line.shown();
    let by_another = |id: &i64| line.shown_by_another(*id, &shown);
    Ok(ids.iter().copied().filter(by_another).collect())
}

/// [`shown_mined_on`] of any row of `txid`.
pub(crate) async fn shown_mined_txid_on(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let rows: Vec<i64> =
        sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_all(&mut *conn)
            .await?;
    Ok(!rows.is_empty() && !shown_mined_on(conn, &rows).await?.is_empty())
}

/// A coin of the wallet that a transaction spends, as its row reads.
#[derive(Debug)]
struct Input {
    output_id: i64,
    outpoint: Outpoint,
    spent_by: Option<i64>,
    /// The spender the row names, not ended.
    held: bool,
    maker: i64,
    maker_txid: Option<String>,
    maker_status: String,
}

/// The coins of `user_id` at `tx`'s inputs, each found by its maker's txid
/// (`idx_transactions_txid`, then the outputs' own key).
async fn inputs_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    tx: &bsv_rs::transaction::Transaction,
) -> Result<Vec<Input>> {
    let mut inputs = Vec::new();
    for (source, vout) in super::internalize_action::extract_input_outpoints(tx) {
        inputs.extend(
            sqlx::query(
                "SELECT o.output_id, o.spent_by, COALESCE(by.status <> 'failed', 0) AS held, \
                        maker.transaction_id AS maker, maker.txid AS maker_txid, \
                        maker.status AS maker_status \
                 FROM transactions maker \
                 JOIN outputs o ON o.transaction_id = maker.transaction_id AND o.vout = ?2 \
                 LEFT JOIN transactions by ON by.transaction_id = o.spent_by \
                 WHERE maker.txid IN (?1, upper(?1)) AND maker.user_id = ?3 AND o.user_id = ?3",
            )
            .bind(&source)
            .bind(i64::from(vout))
            .bind(user_id)
            .fetch_all(&mut *conn)
            .await?
            .iter()
            .map(|row| Input {
                output_id: row.get("output_id"),
                outpoint: (source.clone(), vout),
                spent_by: row.get("spent_by"),
                held: row.get("held"),
                maker: row.get("maker"),
                maker_txid: row.get("maker_txid"),
                maker_status: row.get("maker_status"),
            }),
        );
    }
    Ok(inputs)
}

/// THE ONE FUNCTION OF A TRANSACTION THAT COMES TO STAND, called at the end
/// of each write that moves a row of `txid` from an ended word to one that
/// stands, stores a new row that stands, or completes one: a take (a status
/// frame, a post's answer, the unfail task), a checked proof, a row a sync
/// brings, a payment received. For each row of the txid that stands, each
/// coin it spends that another standing transaction spends too, or whose
/// maker is ended, is recorded for it, and for each of the others. A row
/// `completed` on a checked proof then shows its parents
/// ([`show_parents_on`]).
pub(crate) async fn record_standing_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let standing = standing_on(conn, txid).await?;
    if standing.iter().all(|(.., inputs)| inputs.is_empty()) {
        return Ok(());
    }
    let spends = Spends::on_write(conn).await?;
    record_rows_on(conn, &spends, txid, standing, now).await?;
    Ok(())
}

/// [`record_standing_on`] for a row a sync brought, `spends` read once for
/// the chunk: each coin it spends that is free is closed as spent by it.
/// Answers whether it is `completed` on a proof this store has yet to check
/// and would show a parent.
pub(crate) async fn record_brought_on(
    conn: &mut SqliteConnection,
    spends: &Spends,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let standing = standing_on(conn, txid).await?;
    let coins: Vec<i64> = standing
        .iter()
        .flat_map(|(.., inputs)| inputs.iter().map(|i| i.output_id))
        .collect();
    super::stored_spenders::close_spent_on(conn, spends, &coins, None).await?;
    record_rows_on(conn, spends, txid, standing, now).await
}

/// A row that stands: its id, its user, its word and the coins it spends.
type Standing = (i64, i64, String, Vec<Input>);

async fn standing_on(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<Standing>> {
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT transaction_id, user_id, status FROM transactions \
         WHERE txid = ? AND status <> 'failed'",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let mut standing = Vec::new();
    if rows.is_empty() {
        return Ok(standing);
    }
    let Some(tx) = super::abort_recovery::held_transaction_on(conn, txid).await? else {
        return Ok(standing);
    };
    for (id, user_id, status) in rows {
        standing.push((id, user_id, status, inputs_on(conn, user_id, &tx).await?));
    }
    Ok(standing)
}

async fn record_rows_on(
    conn: &mut SqliteConnection,
    spends: &Spends,
    txid: &str,
    standing: Vec<Standing>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let mut to_check = false;
    for (id, user_id, status, inputs) in standing {
        record_inputs_of(conn, spends, user_id, id, &inputs, now).await?;
        if status != "completed" || inputs.iter().all(|i| i.maker_status == "completed") {
            continue;
        }
        if has_checked_proof(conn, txid).await? {
            show_parents_on(conn, spends, user_id, inputs, now).await?;
        } else {
            to_check = true;
        }
    }
    Ok(to_check)
}

async fn has_checked_proof(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let checked = super::held_receipts::checked_proof_condition("?1");
    Ok(
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {checked}")))
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?,
    )
}

/// The records of `id` for `inputs`, the coins its bytes spend, and those of
/// each other transaction that stands and spends one of them: by its bytes,
/// or, with none yet, as the coin's row names it.
async fn record_inputs_of(
    conn: &mut SqliteConnection,
    spends: &Spends,
    user_id: i64,
    id: i64,
    inputs: &[Input],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let coins: Vec<Outpoint> = inputs.iter().map(|i| i.outpoint.clone()).collect();
    let others = spends.who_spends(conn, user_id, &coins, Some(id)).await?;
    for (input, others) in inputs.iter().zip(others) {
        let holder = input.spent_by.filter(|by| input.held && *by != id);
        let others: BTreeSet<i64> = others
            .iter()
            .map(|other| other.transaction_id)
            .chain(holder)
            .collect();
        if !others.is_empty() || input.maker_status == "failed" {
            record_on(conn, id, input.output_id, now).await?;
        }
        for other in others {
            record_on(conn, other, input.output_id, now).await?;
        }
    }
    Ok(())
}

/// THE PARENTS OF A MINED CHILD, from `inputs`, the coins it spends: each
/// maker the store does not hold as `completed` was in the chain ahead of
/// the child, and so was each one that is built on. Its coins are spent,
/// whatever ended it: those free are closed as spent by it, and one another
/// payment holds is recorded, so that payment's change is withheld. Its
/// word stays; its own proof is asked for ([`ask_for_proof_on`]) and
/// completes it, as any ended transaction with a checked proof.
///
/// THE CHILD'S OWN CHANGE is offered from here on, and does not wait for
/// its parents' proofs: the checked proof is evidence that its outputs
/// exist, and evidence outranks what the wallet did to a parent. (The other
/// choice, to withhold it until each parent is proven too, would keep money
/// back that the chain has already shown.)
async fn show_parents_on(
    conn: &mut SqliteConnection,
    spends: &Spends,
    user_id: i64,
    inputs: Vec<Input>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let mut seen = HashSet::new();
    let mut to_show = inputs;
    while let Some(input) = to_show.pop() {
        if input.maker_status == "completed" || !seen.insert(input.maker) {
            continue;
        }
        let Some(txid) = input.maker_txid.filter(|t| !t.is_empty()) else {
            continue;
        };
        // Of bytes the store does not hold, or that are not this
        // transaction's, nothing is known to be spent, and a proof of it
        // could not be stored.
        let Some(tx) = super::abort_recovery::held_transaction_on(conn, &txid).await? else {
            continue;
        };
        ask_for_proof_on(conn, &txid, now).await?;
        super::abort_recovery::remark_inputs_spent_on(conn, &txid, &[], now).await?;
        let parents = inputs_on(conn, user_id, &tx).await?;
        record_inputs_of(conn, spends, user_id, input.maker, &parents, now).await?;
        tracing::warn!(
            txid = %txid,
            was = %input.maker_status,
            marker = "parent_shown_by_mined_child",
            "a transaction built on this one is proven: its coins are spent and its own proof is asked for"
        );
        to_show.extend(parents);
    }
    Ok(())
}

/// Puts the request of `txid` where the proof task asks at its own pace,
/// `unmined`, until a proof is stored: a fetch, never a post (the send task
/// reads no such request). One that is asked already keeps its word and its
/// count; a purged one is made again from the bytes the store holds.
pub(crate) async fn ask_for_proof_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unmined', attempts = 0, updated_at = ?1 \
         WHERE txid = ?2 AND status NOT IN \
           ('completed', 'unmined', 'unknown', 'callback', 'unconfirmed')",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO proven_tx_reqs \
           (txid, status, attempts, notified, history, notify, raw_tx, created_at, updated_at) \
         SELECT txid, 'unmined', 0, 0, '{}', '{}', raw_tx, ?1, ?1 FROM transactions \
         WHERE txid = ?2 AND length(raw_tx) > 0 \
           AND NOT EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid = ?2) LIMIT 1",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// THE ONE FUNCTION OF A TRANSACTION THAT ENDS, called in the write that
/// ends `transaction_id`: its records go (they are written again if it comes
/// to stand again), and each transaction that stands on one of its outputs
/// is recorded, whose change is withheld from here on.
pub(crate) async fn record_ended_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let spends = Spends::on_write(conn).await?;
    let line = spends.built_on(conn, &[transaction_id]).await?;
    record_ended_with(conn, &spends, &line, transaction_id, now).await
}

/// [`record_ended_on`], `spends` and `line`, what is built on it, read by
/// the caller.
pub(crate) async fn record_ended_with(
    conn: &mut SqliteConnection,
    spends: &Spends,
    line: &Line,
    transaction_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    if spends.recorded {
        sqlx::query(
            "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother' \
             AND CASE WHEN json_valid(details) THEN json_extract(details, '$.transactionId') END = ?",
        )
        .bind(transaction_id)
        .execute(&mut *conn)
        .await?;
    }
    let mined = line.mined();
    for (vout, child) in line.children(transaction_id) {
        if !line.stands(child, &mined) {
            continue;
        }
        let coin: Option<i64> = sqlx::query_scalar(
            "SELECT output_id FROM outputs WHERE transaction_id = ? AND vout = ?",
        )
        .bind(transaction_id)
        .bind(i64::from(vout))
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(coin) = coin {
            record_on(conn, child, coin, now).await?;
        }
    }
    Ok(())
}

/// The coin `output_id` names another spender than `holder`, or none, after a
/// row a sync brought: recorded for `holder`, which spends it still. For one
/// with no bytes yet nothing else says so ([`unsigned_holder_on`]).
pub(crate) async fn record_displaced_on(
    conn: &mut SqliteConnection,
    holder: i64,
    output_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let stands: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM transactions WHERE transaction_id = ? AND status <> 'failed')",
    )
    .bind(holder)
    .fetch_one(&mut *conn)
    .await?;
    if stands {
        record_on(conn, holder, output_id, now).await?;
    }
    Ok(())
}

/// The transaction with no bytes yet (an action not signed), but `except`,
/// that stands and holds the coin `output_id` as the records have it, where the
/// coin's row names no other that stands: what it spends is in no index.
pub(crate) async fn unsigned_holder_on(
    conn: &mut SqliteConnection,
    output_id: i64,
    except: Option<i64>,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT t.transaction_id FROM monitor_events e \
         CROSS JOIN transactions t ON t.transaction_id = \
           CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.transactionId') END \
         WHERE e.event = 'inputHeldByAnother' \
           AND CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.outputId') END = ?1 \
           AND t.transaction_id IS NOT ?2 AND t.status <> 'failed' \
           AND COALESCE(length(t.raw_tx), 0) = 0 AND t.proven_tx_id IS NULL \
           AND NOT EXISTS (SELECT 1 FROM outputs o JOIN transactions h ON h.transaction_id = o.spent_by \
                           WHERE o.output_id = ?1 AND h.transaction_id IS NOT ?2 AND h.status <> 'failed') \
         ORDER BY t.transaction_id LIMIT 1",
    )
    .bind(output_id)
    .bind(except)
    .fetch_optional(&mut *conn)
    .await?)
}

/// One record, once.
async fn record_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    output_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let details =
        serde_json::json!({ "transactionId": transaction_id, "outputId": output_id }).to_string();
    sqlx::query(
        "INSERT INTO monitor_events (event, details, created_at, updated_at) \
         SELECT ?1, ?2, ?3, ?3 WHERE NOT EXISTS \
           (SELECT 1 FROM monitor_events WHERE event = ?1 AND details = ?2)",
    )
    .bind(CONTESTED_INPUT_EVENT)
    .bind(details)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[cfg(test)]
#[path = "contested_change_tests.rs"]
mod tests;
