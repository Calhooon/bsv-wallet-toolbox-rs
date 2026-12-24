//! WHICH CHANGE IS WITHHELD: that of a standing payment only one side of
//! whose coin can be mined, and that of one built on an ended payment.
//!
//! Two transactions of the wallet that both stand and spend one coin cannot
//! both be mined. Offering the change of both would count one coin twice,
//! and a payment funded by the loser's change is lost with it. So of all
//! that share a coin one is offered: the one that is mined, else the one the
//! coin's row names, else (the row names one that ended) the oldest. In the
//! same way a transaction built on an output of one that is ended is not
//! offered while that one is. What is built on a withheld change is withheld
//! with it.
//!
//! A CHILD THAT IS MINED SHOWS ITS PARENTS. A transaction with a descendant
//! `completed` on a proof this store checked is in the chain ahead of it,
//! whatever the wallet did to it since: it counts as mined here, and
//! [`shown_mined_on`] is asked by every write that would end it or free a
//! coin it spends.
//!
//! What a transaction spends is in its bytes, which no index reads. So each
//! write in which a transaction COMES TO STAND calls [`record_standing_on`]
//! and each in which one ENDS calls [`record_ended_on`]; between them they
//! keep one `monitor_events` row for each transaction and coin that may be
//! withheld. Everything else is read when a coin is looked for
//! ([`withheld_change_on`]), so nothing has to be opened again and no
//! provider is asked. A store with no such row pays one seek of an index.

use sqlx::{Row, SqliteConnection};

use crate::error::Result;

/// The `monitor_events` name of the record. Its details:
/// `{"transactionId":<a transaction that stands>,"outputId":<a coin it
/// spends, which another holds or whose maker is ended>}`. Neither purge
/// deletes it; the end of the transaction does.
pub(crate) const CONTESTED_INPUT_EVENT: &str = "inputHeldByAnother";

/// The records as rows `(tx, coin)`.
const PAIRS: &str = "SELECT \
       CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.transactionId') END AS tx, \
       CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.outputId') END AS coin \
     FROM monitor_events e WHERE e.event = 'inputHeldByAnother'";

/// The free change of the user `?1` that no pick takes and no listing shows,
/// by `output_id`. Its cost grows with the records and with what is built on
/// the transactions they name, never with the coins:
///
/// - `line`: every transaction a record names, every spender and maker of
///   its coin, and what is built on them, no further than a `completed` one;
/// - `mined`: those of the line `completed`, and each that one is built on
///   where that proof is checked;
/// - `member`: what stands or is mined and spends a recorded coin;
/// - `ranked`: each coin's members in order, the one whose change is offered
///   first;
/// - `withheld`: the others, what is built on an ended one, and what is
///   built on either.
///
/// A `CROSS JOIN` and a unary plus here hold the planner to the order written:
/// from the records to the rows they name, by key.
fn withheld_sql() -> String {
    let checked = super::held_receipts::checked_proof_condition("t.txid");
    format!(
        "WITH RECURSIVE \
         pair(tx, coin) AS MATERIALIZED ({PAIRS}), \
         line(id) AS ( \
           SELECT tx FROM pair \
           UNION SELECT o.spent_by FROM pair JOIN outputs o ON o.output_id = pair.coin \
                 WHERE o.spent_by IS NOT NULL \
           UNION SELECT o.transaction_id FROM pair JOIN outputs o ON o.output_id = pair.coin \
           UNION SELECT made.spent_by FROM line \
                 JOIN transactions t ON t.transaction_id = line.id AND t.status <> 'completed' \
                 JOIN outputs made ON made.transaction_id = line.id \
                 WHERE made.spent_by IS NOT NULL), \
         shown(id) AS ( \
           SELECT t.transaction_id FROM line JOIN transactions t ON t.transaction_id = line.id \
             WHERE t.status = 'completed' AND {checked} \
           UNION SELECT o.transaction_id FROM shown JOIN outputs o ON o.spent_by = shown.id \
             WHERE o.transaction_id IN (SELECT id FROM line)), \
         mined(id) AS ( \
           SELECT id FROM shown \
           UNION SELECT t.transaction_id FROM line \
             CROSS JOIN transactions t ON t.transaction_id = line.id \
             WHERE +t.status = 'completed'), \
         member(coin, id, named) AS ( \
           SELECT DISTINCT pair.coin, t.transaction_id, t.transaction_id IS o.spent_by \
             FROM pair JOIN outputs o ON o.output_id = pair.coin \
             JOIN transactions t ON t.transaction_id IN (pair.tx, o.spent_by) \
             WHERE t.user_id = ?1 \
               AND (t.status <> 'failed' OR t.transaction_id IN (SELECT id FROM mined))), \
         ranked(id, place) AS ( \
           SELECT id, ROW_NUMBER() OVER (PARTITION BY coin \
             ORDER BY id IN (SELECT id FROM mined) DESC, named DESC, id) FROM member), \
         withheld(id) AS ( \
           SELECT id FROM ranked WHERE place > 1 AND id NOT IN (SELECT id FROM mined) \
           UNION SELECT pair.tx FROM pair JOIN outputs o ON o.output_id = pair.coin \
             JOIN transactions maker ON maker.transaction_id = o.transaction_id \
             WHERE maker.status = 'failed' AND maker.user_id = ?1 \
               AND maker.transaction_id NOT IN (SELECT id FROM mined) \
               AND pair.tx NOT IN (SELECT id FROM mined) \
           UNION SELECT made.spent_by FROM withheld \
             JOIN outputs made ON made.transaction_id = withheld.id \
             WHERE made.spent_by IS NOT NULL AND made.spent_by NOT IN (SELECT id FROM mined)) \
         SELECT o.output_id FROM withheld CROSS JOIN outputs o ON o.transaction_id = withheld.id \
         WHERE o.user_id = ?1 AND o.change = 1 AND +o.spendable = 1 ORDER BY o.output_id"
    )
}

/// Whether the store holds any record: one seek of the event's index.
pub(crate) const ANY_RECORD: &str =
    "EXISTS (SELECT 1 FROM monitor_events WHERE event = 'inputHeldByAnother')";

/// The change of `user_id` withheld now ([`withheld_sql`]), read ahead of a
/// pick, a count or a listing on its own connection.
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
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(withheld_sql()))
        .bind(user_id)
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

/// Is `transaction_id` shown to be in the chain by a transaction built on
/// it: some descendant `completed` on a proof this store checked? Read down
/// the coins' recorded spenders, through what is not `completed`.
pub(crate) async fn shown_mined_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
) -> Result<bool> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(shown_mined_sql()))
        .bind(transaction_id)
        .fetch_one(&mut *conn)
        .await?)
}

fn shown_mined_sql() -> String {
    let checked = super::held_receipts::checked_proof_condition("t.txid");
    format!(
        "WITH RECURSIVE built(id) AS ( \
           SELECT spent_by FROM outputs WHERE transaction_id = ?1 AND spent_by IS NOT NULL \
           UNION SELECT o.spent_by FROM built \
             CROSS JOIN transactions t ON t.transaction_id = built.id AND +t.status <> 'completed' \
             CROSS JOIN outputs o ON o.transaction_id = built.id WHERE o.spent_by IS NOT NULL) \
         SELECT EXISTS (SELECT 1 FROM built CROSS JOIN transactions t ON t.transaction_id = built.id \
                        WHERE +t.status = 'completed' AND {checked})"
    )
}

/// [`shown_mined_on`] of any row of `txid`.
pub(crate) async fn shown_mined_txid_on(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let rows: Vec<i64> =
        sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_all(&mut *conn)
            .await?;
    for id in rows {
        if shown_mined_on(conn, id).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A coin of the wallet that a transaction spends, as its row reads.
#[derive(Debug)]
struct Input {
    output_id: i64,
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
            .bind(source)
            .bind(i64::from(vout))
            .bind(user_id)
            .fetch_all(&mut *conn)
            .await?
            .iter()
            .map(|row| Input {
                output_id: row.get("output_id"),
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
/// coin it spends whose row names another, or whose maker is ended, is
/// recorded for it, and for the other too while that one stands, since the
/// row of a coin may come to name either. A row `completed` on a checked
/// proof then shows its parents ([`show_parents_on`]).
pub(crate) async fn record_standing_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT transaction_id, user_id, status FROM transactions \
         WHERE txid = ? AND status <> 'failed'",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }
    let Some(tx) = super::abort_recovery::held_transaction_on(conn, txid).await? else {
        return Ok(());
    };
    for (id, user_id, status) in rows {
        let inputs = inputs_on(conn, user_id, &tx).await?;
        record_inputs_of(conn, id, &inputs, now).await?;
        let proven = status == "completed"
            && inputs.iter().any(|i| i.maker_status != "completed")
            && has_checked_proof(conn, txid).await?;
        if proven {
            show_parents_on(conn, user_id, inputs, now).await?;
        }
    }
    Ok(())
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

/// The records of `id` for `inputs`, the coins its bytes spend.
async fn record_inputs_of(
    conn: &mut SqliteConnection,
    id: i64,
    inputs: &[Input],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    for input in inputs {
        let named = input.spent_by.filter(|by| *by != id);
        if named.is_some() || input.maker_status == "failed" {
            record_on(conn, id, input.output_id, now).await?;
        }
        if let Some(holder) = named.filter(|_| input.held) {
            record_on(conn, holder, input.output_id, now).await?;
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
    user_id: i64,
    inputs: Vec<Input>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    let mut to_show = inputs;
    while let Some(input) = to_show.pop() {
        if input.maker_status == "completed" || !seen.insert(input.maker) {
            continue;
        }
        let Some(txid) = input.maker_txid.filter(|t| !t.is_empty()) else {
            continue;
        };
        ask_for_proof_on(conn, &txid, now).await?;
        // Of bytes the store does not hold, or that are not this
        // transaction's, nothing is known to be spent.
        let Some(tx) = super::abort_recovery::held_transaction_on(conn, &txid).await? else {
            continue;
        };
        super::abort_recovery::remark_inputs_spent_on(conn, &txid, &[], now).await?;
        let parents = inputs_on(conn, user_id, &tx).await?;
        record_inputs_of(conn, input.maker, &parents, now).await?;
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
/// count; a purged one is made again from the bytes the store holds. A
/// transaction the store has no bytes of is not asked for: its proof could
/// not be stored.
async fn ask_for_proof_on(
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
    sqlx::query(
        "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother' \
         AND CASE WHEN json_valid(details) THEN json_extract(details, '$.transactionId') END = ?",
    )
    .bind(transaction_id)
    .execute(&mut *conn)
    .await?;
    let children: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT t.transaction_id, o.output_id FROM outputs o \
         JOIN transactions t ON t.transaction_id = o.spent_by \
         WHERE o.transaction_id = ? AND t.status <> 'failed'",
    )
    .bind(transaction_id)
    .fetch_all(&mut *conn)
    .await?;
    for (child, coin) in children {
        record_on(conn, child, coin, now).await?;
    }
    Ok(())
}

/// The coin `output_id` came to name another spender than `holder` (a row a
/// sync brought): recorded for `holder`, which spends it still.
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
