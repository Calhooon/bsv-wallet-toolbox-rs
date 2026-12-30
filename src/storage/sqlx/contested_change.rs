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
//! one ENDS goes through
//! `ended_line`, which calls [`record_ended_with`]; between them they keep one
//! `monitor_events` row for each transaction and coin that may be withheld.
//! Everything else is read when a coin is looked for
//! ([`withheld_change_on`]), so nothing has to be opened again and no
//! provider is asked. A store with no such row pays one seek of an index.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use sqlx::SqliteConnection;

use super::competitor_proof::inputs_of;
use super::spends::{self, Line, Outpoint};
use crate::error::{Error, Result};
use crate::storage::sqlx::stored_rows::{fits, flag, get, whole};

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
    /// `None` where its row holds no index: the bytes of no transaction name it.
    outpoint: Option<Outpoint>,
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
    Ok(withheld_from_on(conn, user_id).await?.0)
}

/// WHAT THE ANSWER WAS READ FROM: the rows and the coins that, unchanged,
/// leave it as it is ([`Self::holds`]).
#[derive(Default)]
pub(crate) struct ReadFrom {
    /// The transactions looked at, and their txids.
    members: HashSet<i64>,
    txids: HashSet<String>,
    /// Those of them that are not `completed`: what spends their outputs,
    /// and the outputs themselves, matter.
    open: HashSet<i64>,
    open_txids: HashSet<String>,
    /// The coins the records name.
    coins: HashSet<i64>,
    outpoints: HashSet<Outpoint>,
    /// Who was known to spend one of those, by the outpoint.
    spends: HashSet<(Outpoint, String)>,
}

/// Rows of the store that were written, by their row numbers; of the
/// transactions, those deleted too.
#[derive(Default)]
pub(crate) struct Written {
    pub transactions: Vec<i64>,
    pub outputs: Vec<i64>,
    pub monitor_events: Vec<i64>,
    pub proven_txs: Vec<i64>,
    pub proven_tx_reqs: Vec<i64>,
    pub proof_root_checks: Vec<i64>,
}

/// What rows [`Written`] say now.
#[derive(Default)]
pub(crate) struct Said {
    /// One is a record of a coin two transactions want.
    record: bool,
    transactions: Vec<i64>,
    /// Each output and its maker.
    outputs: Vec<(i64, i64)>,
    /// The txids of the proofs and of their checks.
    proofs: Vec<String>,
    /// What each transaction spends whose bytes, or whose row, were written;
    /// `None` where no copy of its bytes can be read.
    spends: Vec<(String, Option<Vec<Outpoint>>)>,
}

/// One statement, since a listing waits for it: SQLite's `data_version` (0),
/// then the rows of [`Written`]: a record (1), an output and its maker (2),
/// a proof's check (3), a proof (4), a transaction (5) and a request (6), the
/// last three with their bytes.
const WRITTEN_SQL: &str = "\
    SELECT 0, data_version, NULL, NULL, NULL FROM pragma_data_version \
    UNION ALL SELECT 1, event_id, NULL, NULL, NULL FROM json_each(?1) CROSS JOIN monitor_events \
      ON event_id = value WHERE +event = 'inputHeldByAnother' \
    UNION ALL SELECT 2, output_id, transaction_id, NULL, NULL FROM json_each(?2) \
      CROSS JOIN outputs ON output_id = value \
    UNION ALL SELECT 3, 0, NULL, lower(txid), NULL FROM json_each(?3) \
      CROSS JOIN proof_root_checks c ON c.rowid = value \
    UNION ALL SELECT 4, 0, NULL, lower(txid), raw_tx FROM json_each(?4) \
      CROSS JOIN proven_txs ON proven_tx_id = value \
    UNION ALL SELECT 5, 0, NULL, lower(txid), raw_tx FROM json_each(?5) \
      CROSS JOIN transactions ON transaction_id = value \
    UNION ALL SELECT 6, 0, NULL, lower(txid), raw_tx FROM json_each(?6) \
      CROSS JOIN proven_tx_reqs ON proven_tx_req_id = value";

/// What `written` says now, and the store's `data_version` on `conn`.
pub(crate) async fn said_on(conn: &mut SqliteConnection, written: Written) -> Result<(i64, Said)> {
    type Row = (i64, i64, Option<i64>, Option<String>, Option<Vec<u8>>);
    let rows: Vec<Row> = sqlx::query_as(WRITTEN_SQL)
        .bind(serde_json::to_string(&written.monitor_events)?)
        .bind(serde_json::to_string(&written.outputs)?)
        .bind(serde_json::to_string(&written.proof_root_checks)?)
        .bind(serde_json::to_string(&written.proven_txs)?)
        .bind(serde_json::to_string(&written.transactions)?)
        .bind(serde_json::to_string(&written.proven_tx_reqs)?)
        .fetch_all(&mut *conn)
        .await?;
    let mut version = 0;
    let mut said = Said {
        transactions: written.transactions,
        ..Said::default()
    };
    let mut spends: BTreeMap<String, Option<Vec<Outpoint>>> = BTreeMap::new();
    for (what, id, maker, txid, raw) in rows {
        let txid = txid.filter(|txid| !txid.is_empty());
        match (what, maker, txid) {
            (0, ..) => version = id,
            (1, ..) => said.record = true,
            (2, Some(maker), _) => said.outputs.push((id, maker)),
            (3, _, Some(txid)) => said.proofs.push(txid),
            (4..=6, _, Some(txid)) => {
                if what == 4 {
                    said.proofs.push(txid.clone());
                }
                let raw = raw.unwrap_or_default();
                let read = |txid: &str| super::abort_recovery::transaction_of(txid, &raw);
                match spends.get_mut(&txid) {
                    Some(Some(_)) => {}
                    Some(none) => *none = read(&txid).map(|tx| inputs_of(&tx)),
                    None => {
                        let inputs = read(&txid).map(|tx| inputs_of(&tx));
                        spends.insert(txid, inputs);
                    }
                }
            }
            _ => {}
        }
    }
    for (txid, inputs) in spends {
        let inputs = match inputs {
            Some(inputs) => Some(inputs),
            None => {
                let held = super::abort_recovery::held_transaction_on(conn, &txid).await?;
                held.map(|tx| inputs_of(&tx))
            }
        };
        said.spends.push((txid, inputs));
    }
    Ok((version, said))
}

impl ReadFrom {
    fn of(line: &Line, coins: &BTreeMap<i64, Coin>) -> Self {
        let txid = |id: &i64| {
            let txid = line.members.get(id)?.txid.as_deref()?;
            (!txid.is_empty()).then(|| txid.to_ascii_lowercase())
        };
        let still = line.members.iter().filter(|(_, m)| m.status != "completed");
        let open: HashSet<i64> = still.map(|(id, _)| *id).collect();
        let built = line.spends.iter();
        let built =
            built.filter_map(|(maker, vout, by)| Some(((txid(maker)?, (*vout)?), txid(by)?)));
        let at_coins = coins.values().flat_map(|coin| {
            let by = coin.by.iter().filter_map(txid);
            by.filter_map(|by| Some((coin.outpoint.clone()?, by)))
        });
        Self {
            members: line.members.keys().copied().collect(),
            txids: line.members.keys().filter_map(txid).collect(),
            open_txids: open.iter().filter_map(txid).collect(),
            open,
            coins: coins.keys().copied().collect(),
            outpoints: coins
                .values()
                .filter_map(|coin| coin.outpoint.clone())
                .collect(),
            spends: built.chain(at_coins).collect(),
        }
    }

    /// Whether nothing written since the answer was read can change it. A no
    /// may be more than there is.
    pub fn holds(&self, said: &Said) -> bool {
        let known = |by: &String, coin: &Outpoint| {
            let looked_at = self.open_txids.contains(&coin.0) || self.outpoints.contains(coin);
            !looked_at || self.spends.contains(&(coin.clone(), by.clone()))
        };
        !said.record
            && !said.transactions.iter().any(|id| self.members.contains(id))
            && !said.proofs.iter().any(|txid| self.txids.contains(txid))
            && !said
                .outputs
                .iter()
                .any(|(id, maker)| self.coins.contains(id) || self.open.contains(maker))
            // One more that spends a coin looked at.
            && said.spends.iter().all(|(by, coins)| {
                let mut coins = coins.iter().flatten();
                coins.all(|coin| known(by, coin))
            })
            && said.spends.iter().all(|(_, coins)| coins.is_some())
    }
}

/// [`withheld_change_on`], and what it was read from: `None` where the store
/// holds no record.
pub(crate) async fn withheld_from_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<(Vec<i64>, Option<ReadFrom>)> {
    let any: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {ANY_RECORD}")))
        .fetch_one(&mut *conn)
        .await?;
    if !any {
        return Ok((Vec::new(), None));
    }
    let records = sqlx::query(RECORDED_SQL)
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
    let mut line_of: BTreeSet<i64> = BTreeSet::new();
    let mut coins: BTreeMap<i64, Coin> = BTreeMap::new();
    for row in &records {
        let vout = whole(row, "vout")?.and_then(|vout| u32::try_from(vout).ok());
        let source: Option<String> = get(row, "source")?;
        let named: Option<i64> = get(row, "spent_by")?;
        let coin = coins.entry(get(row, "output_id")?).or_insert_with(|| Coin {
            outpoint: vout.map(|vout| (source.unwrap_or_default(), vout)),
            named,
            by: named.into_iter().collect(),
        });
        coin.by.insert(get(row, "tx")?);
        line_of.insert(get(row, "maker")?);
    }
    let indexed: Vec<Outpoint> = coins.values().filter_map(|c| c.outpoint.clone()).collect();
    let mut by_bytes = spends::named_at(conn, user_id, &indexed).await?.into_iter();
    for coin in coins.values_mut() {
        let by_bytes = coin.outpoint.is_some().then(|| by_bytes.next()).flatten();
        let by_bytes = by_bytes.into_iter().flatten();
        coin.by.extend(by_bytes.map(|(id, _)| id));
        line_of.extend(&coin.by);
    }
    let line = spends::line_from(conn, &line_of).await?;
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
    let read_from = ReadFrom::of(&line, &coins);
    let open = |id| read_from.open.contains(&id);
    let made_by: BTreeSet<i64> = line.built_on(from, open).into_iter().collect();
    let withheld = sqlx::query_scalar(FREE_CHANGE_SQL)
        .bind(user_id)
        .bind(serde_json::to_string(&made_by)?)
        .fetch_all(&mut *conn)
        .await?;
    Ok((withheld, Some(read_from)))
}

/// The free change of `user_id` built on the payments `failed`, by txid, each
/// `failed` in this wallet: what a pick leaves out with the coin it met, so
/// that it does not meet the rest one by one. No further than a transaction
/// that is `completed` or that a proof the store holds shows, so a coin it
/// leaves in may stand on one, and the pick asks each it takes.
pub(crate) async fn free_change_over(
    conn: &mut SqliteConnection,
    user_id: i64,
    failed: &BTreeSet<String>,
) -> Result<Vec<i64>> {
    let failed: Vec<i64> = sqlx::query_scalar(
        "SELECT t.transaction_id FROM json_each(?1) f \
         CROSS JOIN transactions t ON t.txid IN (f.value, upper(f.value)) \
         WHERE +t.user_id = ?2 AND t.status = 'failed'",
    )
    .bind(serde_json::to_string(failed)?)
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    let line = spends::built_on(conn, &failed).await?;
    let members: Vec<i64> = line.members.keys().copied().collect();
    let proven: HashSet<i64> = sqlx::query_scalar(
        "SELECT t.transaction_id FROM json_each(?) m \
         CROSS JOIN transactions t ON t.transaction_id = m.value \
         CROSS JOIN proven_txs p ON p.txid = lower(t.txid)",
    )
    .bind(serde_json::to_string(&members)?)
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .collect();
    let open = |id: i64| {
        let word = line.members.get(&id).map(|m| m.status.as_str());
        word != Some("completed") && !proven.contains(&id)
    };
    let made_by: BTreeSet<i64> = line
        .built_on(failed.iter().copied(), open)
        .into_iter()
        .collect();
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

/// The SQL condition "change of the transaction `t` is among `withheld`".
pub(crate) fn withheld_of(withheld: &[i64]) -> String {
    if withheld.is_empty() {
        return "0".to_string();
    }
    let ids: Vec<String> = withheld.iter().map(i64::to_string).collect();
    format!(
        "EXISTS (SELECT 1 FROM outputs o WHERE o.transaction_id = t.transaction_id \
         AND o.output_id IN ({}))",
        ids.join(",")
    )
}

/// Which of `ids` are shown to be in the chain by a transaction built on
/// them: some descendant `completed` on a proof this store checked.
pub(crate) async fn shown_mined_on(
    conn: &mut SqliteConnection,
    ids: &[i64],
) -> Result<HashSet<i64>> {
    let line = spends::built_on(conn, ids).await?;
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
    spendable: bool,
    spent_by: Option<i64>,
    /// The spender the row names, not ended.
    held: bool,
    maker: i64,
    maker_txid: Option<String>,
    maker_status: String,
}

/// The coins of `user_id` at the outpoints `?1`, each found by its maker's
/// txid (`idx_transactions_txid`, then the outputs' own key).
const INPUTS_SQL: &str = "\
    SELECT c.key AS at, o.output_id, o.spendable, o.spent_by, COALESCE(by.status <> 'failed', 0) AS held, \
           maker.transaction_id AS maker, maker.txid AS maker_txid, maker.status AS maker_status \
    FROM json_each(?1) c \
    CROSS JOIN transactions maker ON maker.txid IN (c.value ->> 0, upper(c.value ->> 0)) \
    CROSS JOIN outputs o ON o.transaction_id = maker.transaction_id AND o.vout = c.value ->> 1 \
    LEFT JOIN transactions by ON by.transaction_id = o.spent_by \
    WHERE +maker.user_id = ?2 AND +o.user_id = ?2 ORDER BY c.key";

/// The coins of `user_id` at the inputs of each of `txs`, in their order.
async fn inputs_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    txs: &[bsv_rs::transaction::Transaction],
) -> Result<Vec<Vec<Input>>> {
    let mut of = Vec::new();
    let mut outpoints: Vec<Outpoint> = Vec::new();
    for (at, tx) in txs.iter().enumerate() {
        outpoints.extend(super::internalize_action::extract_input_outpoints(tx));
        of.resize(outpoints.len(), at);
    }
    let mut inputs: Vec<Vec<Input>> = txs.iter().map(|_| Vec::new()).collect();
    let rows = sqlx::query(INPUTS_SQL)
        .bind(serde_json::to_string(&outpoints)?)
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
    for row in rows {
        let at = fits::<usize>("the coins asked for", "key", get(&row, "at")?)?;
        inputs[of[at]].push(Input {
            output_id: get(&row, "output_id")?,
            outpoint: outpoints[at].clone(),
            spendable: flag(&row, "spendable")?,
            spent_by: get(&row, "spent_by")?,
            held: get(&row, "held")?,
            maker: get(&row, "maker")?,
            maker_txid: get(&row, "maker_txid")?,
            maker_status: get(&row, "maker_status")?,
        });
    }
    Ok(inputs)
}

/// The coins of the wallet that `tx`, the bytes the action `id` is about to
/// be stored with, spends: one that another transaction which stands holds by
/// its row, or spends by its bytes, refuses `tx`; one still free is the
/// action's from here on.
pub(crate) async fn take_inputs_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    id: i64,
    tx: bsv_rs::transaction::Transaction,
) -> Result<()> {
    let inputs = inputs_on(conn, user_id, &[tx]).await?.remove(0);
    let coins: Vec<Outpoint> = inputs.iter().map(|i| i.outpoint.clone()).collect();
    let spenders = spends::who_spends(conn, user_id, &coins, Some(id)).await?;
    for (input, spenders) in inputs.iter().zip(spenders) {
        let holder = input.spent_by.filter(|by| input.held && *by != id);
        let signed = spenders.iter().find(|spender| spender.signed);
        if let Some(by) = signed.map(|spender| spender.transaction_id).or(holder) {
            let reference: String =
                sqlx::query_scalar("SELECT reference FROM transactions WHERE transaction_id = ?")
                    .bind(by)
                    .fetch_one(&mut *conn)
                    .await?;
            let (txid, vout) = &input.outpoint;
            return Err(Error::ValidationError(format!(
                "the input {txid}.{vout} is spent by another action of this wallet (reference {reference})"
            )));
        }
        if input.spendable {
            sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
                .bind(id)
                .bind(input.output_id)
                .execute(&mut *conn)
                .await?;
        }
    }
    Ok(())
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
    let tx = [tx];
    for (id, user_id, status) in rows {
        let inputs = inputs_on(conn, user_id, &tx).await?.remove(0);
        if inputs.is_empty() {
            continue;
        }
        let standing = Standing {
            id,
            txid: txid.to_string(),
            status,
            inputs,
        };
        record_rows_on(conn, user_id, vec![standing], now).await?;
    }
    Ok(())
}

/// [`record_standing_on`] for the rows a sync brought or whose coins it
/// brought, `(id, txid, status)` each that stands: each coin they spend that
/// is free is closed as spent by one that spends it. Answers the txids of those
/// `completed` on a proof this store has yet to check and that would show a
/// parent.
pub(crate) async fn record_brought_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    rows: Vec<(i64, String, String)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<String>> {
    let (mut held, mut txs) = (Vec::new(), Vec::new());
    for row in rows {
        if let Some(tx) = super::abort_recovery::held_transaction_on(conn, &row.1).await? {
            held.push(row);
            txs.push(tx);
        }
    }
    let inputs = inputs_on(conn, user_id, &txs).await?;
    let coins: Vec<i64> = inputs.iter().flatten().map(|i| i.output_id).collect();
    super::stored_spenders::close_if_spent_here(conn, &coins, None).await?;
    let standing = held
        .into_iter()
        .zip(inputs)
        .map(|((id, txid, status), inputs)| Standing {
            id,
            txid,
            status,
            inputs,
        });
    record_rows_on(conn, user_id, standing.collect(), now).await
}

/// A row that stands, and the coins it spends.
struct Standing {
    id: i64,
    txid: String,
    status: String,
    inputs: Vec<Input>,
}

async fn record_rows_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    standing: Vec<Standing>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<String>> {
    let spending: Vec<(i64, &Input)> = standing
        .iter()
        .flat_map(|row| row.inputs.iter().map(|input| (row.id, input)))
        .collect();
    record_inputs_of(conn, user_id, &spending, now).await?;
    let mut to_check = Vec::new();
    for row in standing {
        if row.status != "completed" || row.inputs.iter().all(|i| i.maker_status == "completed") {
            continue;
        }
        if has_checked_proof(conn, &row.txid).await? {
            show_parents_on(conn, user_id, row.inputs, now).await?;
        } else {
            to_check.push(row.txid);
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

/// The records of each of `spending`, a transaction that stands and a coin
/// its bytes spend, and those of each other that stands and spends that coin:
/// by its bytes, or, with none yet, as the coin's row names it.
async fn record_inputs_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    spending: &[(i64, &Input)],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let coins: Vec<Outpoint> = spending.iter().map(|(_, i)| i.outpoint.clone()).collect();
    let spenders = spends::who_spends(conn, user_id, &coins, None).await?;
    for ((id, input), spenders) in spending.iter().zip(spenders) {
        let holder = input.spent_by.filter(|_| input.held);
        let others: BTreeSet<i64> = spenders
            .iter()
            .map(|spender| spender.transaction_id)
            .chain(holder)
            .filter(|other| other != id)
            .collect();
        if !others.is_empty() || input.maker_status == "failed" {
            record_on(conn, *id, input.output_id, now).await?;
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
        let tx = [tx];
        let mut parents = inputs_on(conn, user_id, &tx).await?.remove(0);
        // One not ended holds its coins as a rule, and to mark them passes
        // over every coin of the store: asked for only where one is not held.
        if parents.iter().any(|i| i.spendable || i.spent_by.is_none()) {
            super::abort_recovery::remark_inputs_spent_on(conn, &txid, &[], now).await?;
            parents = inputs_on(conn, user_id, &tx).await?.remove(0);
        }
        let spending: Vec<(i64, &Input)> = parents.iter().map(|i| (input.maker, i)).collect();
        record_inputs_of(conn, user_id, &spending, now).await?;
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

/// THE RECORDS OF TRANSACTIONS THAT END, `ids`, in the write that ends them
/// (`ended_line::end_on`, its one caller): their own go (they are written
/// again if one comes to stand again), and each transaction that stands on one
/// of their outputs is recorded, whose change is withheld from here on. `line`
/// is what is built on them, and says already that they have ended.
pub(crate) async fn record_ended_with(
    conn: &mut SqliteConnection,
    line: &Line,
    ids: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother' \
         AND CASE WHEN json_valid(details) THEN json_extract(details, '$.transactionId') END \
             IN (SELECT value FROM json_each(?))",
    )
    .bind(serde_json::to_string(ids)?)
    .execute(&mut *conn)
    .await?;
    record_standing_over(conn, line, ids, now).await?;
    // It may be the last one whose bytes could not be read.
    super::unread_bytes::one_ended_on(conn).await
}

/// Each transaction that stands on an output of one of `ids`, which have
/// ended, is recorded. `line` is what is built on them. Called in the write
/// that ends them, and at the opening of a store for those an earlier version
/// ended with no record (`ended_roots`).
pub(crate) async fn record_standing_over(
    conn: &mut SqliteConnection,
    line: &Line,
    ids: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let mined = line.mined();
    for id in ids {
        for (vout, child) in line.children(*id) {
            if !line.stands(child, &mined) {
                continue;
            }
            let coin: Option<i64> = sqlx::query_scalar(
                "SELECT output_id FROM outputs WHERE transaction_id = ?1 \
                 AND (vout = ?2 OR (?2 IS NULL AND spent_by = ?3))",
            )
            .bind(id)
            .bind(vout)
            .bind(child)
            .fetch_optional(&mut *conn)
            .await?;
            if let Some(coin) = coin {
                record_on(conn, child, coin, now).await?;
            }
        }
    }
    Ok(())
}

/// The coin `output_id` names another spender than `holder`, or none, after a
/// row a sync brought: recorded for `holder`, which spends it still. For one
/// with no bytes yet nothing else says so ([`unsigned_holders_on`]).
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

/// By coin of `outputs`, the transaction with no bytes yet (an action not
/// signed), but `except`, that stands and holds it as the records have it,
/// where the coin's row names no other that stands: what such a one spends is
/// in no index.
pub(crate) async fn unsigned_holders_on(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    except: Option<i64>,
) -> Result<HashMap<i64, i64>> {
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT o.output_id, MIN(t.transaction_id) FROM monitor_events e \
         CROSS JOIN transactions t ON t.transaction_id = \
           CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.transactionId') END \
         CROSS JOIN outputs o ON o.output_id = \
           CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.outputId') END \
         LEFT JOIN transactions h ON h.transaction_id = o.spent_by \
         WHERE e.event = 'inputHeldByAnother' \
           AND t.transaction_id IS NOT ?2 AND t.status <> 'failed' \
           AND COALESCE(length(t.raw_tx), 0) = 0 AND t.proven_tx_id IS NULL \
           AND (h.transaction_id IS NULL OR h.transaction_id IS ?2 OR h.status = 'failed') \
           AND o.output_id IN (SELECT value FROM json_each(?1)) \
         GROUP BY o.output_id",
    )
    .bind(serde_json::to_string(outputs)?)
    .bind(except)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().collect())
}

/// One record, once: `transaction_id` stands and spends `output_id`, which
/// another holds or whose maker is ended.
pub(crate) async fn record_on(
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
