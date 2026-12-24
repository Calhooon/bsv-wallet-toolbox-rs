//! Process Action Implementation
//!
//! This module contains the full implementation of the `process_action` method
//! for the `StorageSqlx` wallet storage backend.
//!
//! process_action is called AFTER create_action, when the user has signed the transaction.
//! It receives the signed raw_tx and txid, then:
//! 1. Updates the transaction record with txid and raw_tx
//! 2. Updates output records with script offsets
//! 3. Updates transaction status based on args
//! 4. Creates proven_tx_req record for broadcast tracking (if needed)
//!
//! ## Crash Safety
//!
//! Completion of a new transaction uses one write transaction. The stored `sendWith`
//! path resolves and verifies BEEF before a short preparation transaction, releases
//! the writer before posting, then records the outcomes in short writes. A crash
//! after preparation leaves `unsent` requests for the monitor to retry.

use crate::error::{Error, Result};
use crate::storage::entities::TransactionStatus;
use crate::storage::traits::{
    SendWithResult, StorageProcessActionArgs, StorageProcessActionResults, WalletStorageReader,
};
use bsv_rs::primitives::sha256d;
use chrono::Utc;
use sqlx::{Row, SqliteConnection};

use super::competitor_proof::waits_for_another_on;
use super::recovery_records;
use super::storage_sqlx::{
    holds_another_user_on, is_past_the_post, request_need_on, Beside, RequestNeed,
};
use super::StorageSqlx;
use crate::services::traits::TX_STATUS_ORPHAN;
use crate::services::PostBeefResult;
#[cfg(test)]
use crate::storage::broadcast::classify_broadcast_results;
use crate::storage::broadcast::BroadcastOutcome;
use crate::storage::traits::StorageCreateTransactionInput;
use bsv_rs::transaction::{Beef, BeefTx, ScriptOffset, ScriptOffsets, Transaction};
use std::collections::HashSet;

// =============================================================================
// Constants
// =============================================================================

mod proven_tx_req_status {
    pub const NOSEND: &str = "nosend";
    pub const UNSENT: &str = "unsent";
    pub const UNPROCESSED: &str = "unprocessed";
    #[allow(dead_code)]
    pub const SENDING: &str = "sending";
}

// =============================================================================
// Internal Types
// =============================================================================

#[derive(Debug)]
struct TransactionRecord {
    transaction_id: i64,
    #[allow(dead_code)]
    user_id: i64,
    status: String,
    is_outgoing: bool,
    input_beef: Option<Vec<u8>>,
    #[allow(dead_code)]
    txid: Option<String>,
}

#[derive(Debug)]
struct OutputRecord {
    output_id: i64,
    vout: i32,
    locking_script: Option<Vec<u8>>,
    change: bool,
}

// =============================================================================
// Validation
// =============================================================================

fn validate_process_action_args(args: &StorageProcessActionArgs) -> Result<()> {
    if !args.is_new_tx {
        if args.txid.is_none() {
            return Err(Error::ValidationError(
                "txid is required when is_new_tx is false".to_string(),
            ));
        }
        return Ok(());
    }

    if args.reference.is_none() {
        return Err(Error::ValidationError(
            "reference is required for new transactions".to_string(),
        ));
    }

    if args.txid.is_none() {
        return Err(Error::ValidationError(
            "txid is required for new transactions".to_string(),
        ));
    }

    if args.raw_tx.is_none() {
        return Err(Error::ValidationError(
            "raw_tx is required for new transactions".to_string(),
        ));
    }

    let raw_tx = args.raw_tx.as_ref().unwrap();
    if raw_tx.is_empty() {
        return Err(Error::ValidationError("raw_tx cannot be empty".to_string()));
    }
    script_offsets_of(raw_tx)?;

    Ok(())
}

fn compute_txid(raw_tx: &[u8]) -> String {
    let mut reversed = sha256d(raw_tx).to_vec();
    reversed.reverse();
    hex::encode(reversed)
}

fn validate_txid_matches_raw_tx(txid: &str, raw_tx: &[u8]) -> Result<()> {
    let computed = compute_txid(raw_tx);
    if computed != txid {
        return Err(Error::TransactionRefused(format!(
            "txid mismatch: provided {}, computed from raw_tx: {}",
            txid, computed
        )));
    }
    Ok(())
}

// =============================================================================
// Transaction Parsing
// =============================================================================

/// Where the scripts of `raw_tx` stand, read by `bsv-rs`'s own reader, which
/// takes exactly one transaction: a count or a length past the bytes that are
/// there, bytes that end early and bytes left over are each refused, and
/// nothing is allocated from a number the bytes claim.
fn script_offsets_of(raw_tx: &[u8]) -> Result<ScriptOffsets> {
    Transaction::parse_script_offsets(raw_tx)
        .map_err(|e| Error::TransactionRefused(format!("raw_tx is not one whole transaction: {e}")))
}

/// The bytes of one script of `raw_tx`.
fn script_at<'a>(raw_tx: &'a [u8], script: &ScriptOffset) -> Result<&'a [u8]> {
    script
        .offset
        .checked_add(script.length)
        .and_then(|end| raw_tx.get(script.offset..end))
        .ok_or_else(|| Error::TransactionRefused("a script is not inside raw_tx".to_string()))
}

/// The script of output `vout`, if the transaction has that output.
fn output_script(scripts: &ScriptOffsets, vout: i32) -> Option<&ScriptOffset> {
    usize::try_from(vout)
        .ok()
        .and_then(|vout| scripts.outputs.get(vout))
}

/// A script's offset or length as the `outputs` table keeps it.
fn stored_place(place: usize) -> Result<i32> {
    i32::try_from(place).map_err(|_| {
        Error::ValidationError(format!(
            "a script place of {place} is past the outputs table"
        ))
    })
}

// =============================================================================
// Database Operations
//
// All helper functions accept `&mut SqliteConnection` so they can participate
// in a caller-managed SQL transaction. The caller begins the transaction and
// passes `&mut tx` to each helper.
// =============================================================================

async fn find_transaction_by_reference(
    conn: &mut SqliteConnection,
    user_id: i64,
    reference: &str,
) -> Result<Option<TransactionRecord>> {
    let row = sqlx::query(
        "SELECT transaction_id, user_id, status, is_outgoing, input_beef, txid FROM transactions WHERE user_id = ? AND reference = ?",
    )
    .bind(user_id)
    .bind(reference)
    .fetch_optional(&mut *conn)
    .await?;

    match row {
        Some(row) => Ok(Some(TransactionRecord {
            transaction_id: row.get("transaction_id"),
            user_id: row.get("user_id"),
            status: row.get("status"),
            is_outgoing: row.get("is_outgoing"),
            input_beef: row.get("input_beef"),
            txid: row.get("txid"),
        })),
        None => Ok(None),
    }
}

#[allow(dead_code)]
async fn find_transaction_by_txid(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<TransactionRecord>> {
    let row = sqlx::query(
        "SELECT transaction_id, user_id, status, is_outgoing, input_beef, txid FROM transactions WHERE txid = ?",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;

    match row {
        Some(row) => Ok(Some(TransactionRecord {
            transaction_id: row.get("transaction_id"),
            user_id: row.get("user_id"),
            status: row.get("status"),
            is_outgoing: row.get("is_outgoing"),
            input_beef: row.get("input_beef"),
            txid: row.get("txid"),
        })),
        None => Ok(None),
    }
}

async fn find_outputs_for_transaction(
    conn: &mut SqliteConnection,
    transaction_id: i64,
) -> Result<Vec<OutputRecord>> {
    let rows = sqlx::query(
        "SELECT output_id, vout, locking_script, change FROM outputs WHERE transaction_id = ? ORDER BY vout",
    )
    .bind(transaction_id)
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .iter()
        .map(|row| OutputRecord {
            output_id: row.get("output_id"),
            vout: row.get("vout"),
            locking_script: row.get("locking_script"),
            change: row.get("change"),
        })
        .collect())
}

async fn update_transaction_with_signed_data(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: &str,
    status: &str,
    raw_tx: &[u8],
) -> Result<()> {
    let now = Utc::now();
    // Store raw_tx on the transaction record so child transactions can find it
    // during BEEF construction. Go/TS store raw_tx at create time; we store it
    // at process time because the Rust flow separates create (unsigned template)
    // from process (signed tx). input_beef is cleared because the proven_tx_req
    // record now holds the authoritative copy.
    sqlx::query(
        "UPDATE transactions SET txid = ?, status = ?, raw_tx = ?, input_beef = NULL, updated_at = ? WHERE transaction_id = ?",
    )
    .bind(txid)
    .bind(status)
    .bind(raw_tx)
    .bind(now)
    .bind(transaction_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn update_output_with_script_offset(
    conn: &mut SqliteConnection,
    output_id: i64,
    txid: &str,
    script_offset: i32,
    script_length: i32,
    max_output_script: i32,
    spendable: bool,
) -> Result<()> {
    let now = Utc::now();
    let spendable_val: i32 = if spendable { 1 } else { 0 };
    let clear_script = script_length > max_output_script;

    if clear_script {
        sqlx::query(
            "UPDATE outputs SET txid = ?, script_offset = ?, script_length = ?, locking_script = NULL, spendable = ?, updated_at = ? WHERE output_id = ?",
        )
        .bind(txid).bind(script_offset).bind(script_length).bind(spendable_val).bind(now).bind(output_id)
        .execute(&mut *conn).await?;
    } else {
        sqlx::query(
            "UPDATE outputs SET txid = ?, script_offset = ?, script_length = ?, spendable = ?, updated_at = ? WHERE output_id = ?",
        )
        .bind(txid).bind(script_offset).bind(script_length).bind(spendable_val).bind(now).bind(output_id)
        .execute(&mut *conn).await?;
    }
    Ok(())
}

/// Updates a change output with its locking script from the signed transaction.
///
/// Change outputs are created with empty locking scripts during create_action
/// because key derivation happens at sign time. This function stores the
/// actual locking script after signing so it can be used when spending.
async fn update_change_output_with_locking_script(
    conn: &mut SqliteConnection,
    output_id: i64,
    txid: &str,
    script_offset: i32,
    script_length: i32,
    locking_script: &[u8],
    spendable: bool,
) -> Result<()> {
    let now = Utc::now();
    let spendable_val: i32 = if spendable { 1 } else { 0 };
    sqlx::query(
        "UPDATE outputs SET txid = ?, script_offset = ?, script_length = ?, locking_script = ?, spendable = ?, updated_at = ? WHERE output_id = ?",
    )
    .bind(txid)
    .bind(script_offset)
    .bind(script_length)
    .bind(locking_script)
    .bind(spendable_val)
    .bind(now)
    .bind(output_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The proof request of a transaction this write signs. The users of a txid
/// share one request, so one that stands is united with: the ids it notifies
/// gain this row's, it holds the signed bytes, which are the txid's own (a
/// sync may have left it none), and its word, input BEEF and clock stay while
/// another row of the txid needs them ([`request_need_on`]), or once a
/// broadcaster took it; an input BEEF that does not read gives way to this one.
/// A word that asks nothing (`nosend`, or an ended one) gives way to a send,
/// and to a `noSend` only beside rows that are kept from sending too: beside
/// one that needs it asked it is sent. In a store of one user nobody shares
/// it, and it is written anew.
async fn create_or_update_proven_tx_req(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    input_beef: Option<&[u8]>,
    status: &str,
    (user_id, transaction_id): (i64, i64),
) -> Result<()> {
    let now = Utc::now();
    let existing: Option<(i64, String, String)> = sqlx::query_as(
        "SELECT proven_tx_req_id, status, notify FROM proven_tx_reqs WHERE txid = ?",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((id, word, notify)) = existing else {
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef, history, notify, created_at, updated_at) VALUES (?, ?, ?, ?, '{}', ?, ?, ?)",
        )
        .bind(txid).bind(status).bind(raw_tx).bind(input_beef)
        .bind(notify_with("{}", transaction_id)).bind(now).bind(now)
        .execute(&mut *conn).await?;
        return Ok(());
    };
    let shared = holds_another_user_on(&mut *conn, user_id).await?;
    let notify = notify_with(if shared { &notify } else { "{}" }, transaction_id);
    let asks_nothing = matches!(
        word.as_str(),
        "nosend" | "invalid" | "doubleSpend" | "failed"
    );
    let need = if shared {
        request_need_on(&mut *conn, txid, Beside::Row(transaction_id)).await?
    } else {
        RequestNeed::Nothing
    };
    let stands =
        (shared && is_past_the_post(&word)) || (need != RequestNeed::Nothing && !asks_nothing);
    let status = match need {
        RequestNeed::Asked if status == proven_tx_req_status::NOSEND => {
            proven_tx_req_status::UNSENT
        }
        _ => status,
    };
    if stands {
        let standing: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT input_beef FROM proven_tx_reqs WHERE proven_tx_req_id = ?")
                .bind(id)
                .fetch_one(&mut *conn)
                .await?;
        let standing = standing.filter(|beef| Beef::from_binary(beef).is_ok());
        sqlx::query(
            "UPDATE proven_tx_reqs SET notify = ?, raw_tx = ?, input_beef = ? WHERE proven_tx_req_id = ?",
        )
        .bind(&notify).bind(raw_tx).bind(standing.as_deref().or(input_beef)).bind(id)
        .execute(&mut *conn).await?;
    } else {
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = ?, raw_tx = ?, input_beef = ?, notify = ?, updated_at = ? WHERE proven_tx_req_id = ?",
        )
        .bind(status).bind(raw_tx).bind(input_beef).bind(&notify).bind(now).bind(id)
        .execute(&mut *conn).await?;
    }
    Ok(())
}

/// A request's `notify` with `transaction_id` among its `transactionIds`,
/// everything else in it kept. A text that is no object holds nothing.
fn notify_with(notify: &str, transaction_id: i64) -> String {
    let mut notify: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(notify).unwrap_or_default();
    let ids = notify
        .entry("transactionIds")
        .or_insert_with(|| serde_json::json!([]));
    match ids {
        serde_json::Value::Array(ids) if ids.contains(&transaction_id.into()) => {}
        serde_json::Value::Array(ids) => ids.push(transaction_id.into()),
        other => *other = serde_json::json!([transaction_id]),
    }
    serde_json::Value::Object(notify).to_string()
}

async fn find_proven_tx_req_by_txid(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<(i64, String)>> {
    let row = sqlx::query("SELECT proven_tx_req_id, status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;

    match row {
        Some(row) => Ok(Some((row.get("proven_tx_req_id"), row.get("status")))),
        None => Ok(None),
    }
}

/// `txid`'s request queued for the post, `unsent`. One already on its way
/// that another user's transaction needs is left to that send.
async fn queue_request(
    conn: &mut SqliteConnection,
    txid: &str,
    user_id: i64,
    batch: Option<&str>,
) -> Result<()> {
    if waits_for_another_on(&mut *conn, txid, user_id).await? {
        return Ok(());
    }
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unsent', batch = COALESCE(?, batch), \
         attempts = attempts + 1, updated_at = ? WHERE txid = ?",
    )
    .bind(batch)
    .bind(Utc::now())
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The caller's coin at an outpoint an action names or holds.
struct CallersCoin {
    output_id: i64,
    txid: String,
    vout: u32,
    satoshis: i64,
    change: bool,
    free: bool,
    held: bool,
}

/// The caller's coins that the signed transaction `spends` or that `action`
/// holds (`spent_by`), in one read keyed by txid: no index leads to a
/// spender's coins. Every coin an action holds is an output of a transaction
/// its input BEEF carries (`sources`, that BEEF's txids; `createAction`
/// stores it whole), so the read grows with the action, not with the store.
/// With no BEEF that reads, the store's outputs are walked for them.
async fn coins_of_action(
    conn: &mut SqliteConnection,
    action: &TransactionRecord,
    spends: &[(String, u32)],
    sources: &HashSet<String>,
) -> Result<Vec<CallersCoin>> {
    let walked: Vec<String> = if sources.is_empty() {
        sqlx::query_scalar(
            "SELECT t.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
             WHERE o.spent_by = ? AND t.txid IS NOT NULL",
        )
        .bind(action.transaction_id)
        .fetch_all(&mut *conn)
        .await?
    } else {
        Vec::new()
    };
    let named = spends.iter().map(|(txid, _)| txid);
    let txids: HashSet<&String> = named.chain(sources).chain(&walked).collect();
    let rows = sqlx::query(
        "SELECT o.output_id, COALESCE(NULLIF(o.txid, ''), t.txid) AS txid, o.vout, \
                o.satoshis, o.change, \
                o.spendable = 1 AND o.spent_by IS NULL AS free, o.spent_by IS ?2 AS held \
         FROM json_each(?1) j CROSS JOIN transactions t ON t.txid = j.value \
         CROSS JOIN outputs o ON o.transaction_id = t.transaction_id \
         WHERE t.user_id = ?3 AND o.user_id = ?3",
    )
    .bind(serde_json::to_string(&txids)?)
    .bind(action.transaction_id)
    .bind(action.user_id)
    .fetch_all(&mut *conn)
    .await?;
    let spends: HashSet<(&str, u32)> = spends.iter().map(|(t, v)| (t.as_str(), *v)).collect();
    let named = |coin: &CallersCoin| spends.contains(&(coin.txid.as_str(), coin.vout));
    let coins = rows.iter().map(|row| CallersCoin {
        output_id: row.get("output_id"),
        txid: row.get("txid"),
        vout: row.get("vout"),
        satoshis: row.get("satoshis"),
        change: row.get("change"),
        free: row.get("free"),
        held: row.get("held"),
    });
    Ok(coins.filter(|coin| coin.held || named(coin)).collect())
}

/// The signed transaction spends the inputs its action recorded when it was
/// made: those of the `template` in the create step's own write; else every
/// coin the store holds for the action, and beside them outputs of the
/// transactions its input BEEF carries. One that is a coin of the caller's
/// is the action's only while it is free, and becomes it in this write
/// ([`take_free_coin`]); any other spend is refused, nothing written. The
/// references check no input here (ts-stack 4d0ea63c8 `processAction.ts`
/// carries a TODO).
async fn take_recorded_inputs(
    conn: &mut SqliteConnection,
    action: &TransactionRecord,
    raw_tx: &[u8],
    template: Option<&[StorageCreateTransactionInput]>,
) -> Result<()> {
    let spends = {
        let tx = Transaction::from_binary(raw_tx)?;
        super::internalize_action::extract_input_outpoints(&tx)
    };
    let mut sources = HashSet::new();
    let mut coins = Vec::new();
    let mut held: HashSet<(String, u32)> = match template {
        Some(inputs) => inputs
            .iter()
            .map(|input| (input.source_txid.clone(), input.source_vout))
            .collect(),
        None => {
            let beef = action.input_beef.as_deref().map(Beef::from_binary);
            if let Some(Ok(beef)) = beef {
                sources.extend(beef.txs().iter().map(BeefTx::id));
            }
            coins = coins_of_action(&mut *conn, action, &spends, &sources).await?;
            let held = coins.iter().filter(|coin| coin.held);
            held.map(|coin| (coin.txid.clone(), coin.vout)).collect()
        }
    };
    let mut others = Vec::new();
    for spend in spends {
        if !held.remove(&spend) {
            others.push(spend);
        }
    }
    if let Some((txid, vout)) = held.into_iter().next() {
        return Err(Error::TransactionRefused(format!(
            "The rawTx parameter must be the transaction of its action: it does not spend {txid}.{vout}, which the action holds"
        )));
    }
    if let (Some(_), Some((txid, vout))) = (template, others.first()) {
        return Err(not_its_actions(txid, *vout));
    }
    for (txid, vout) in &others {
        // None of them: an outside input.
        let own = coins.iter().filter(|c| c.txid == *txid && c.vout == *vout);
        let own: Vec<_> = own.collect();
        if !sources.contains(txid) || !take_free_coin(&mut *conn, action, &own).await? {
            return Err(not_its_actions(txid, *vout));
        }
    }
    Ok(())
}

/// The caller's coin that `action` spends and did not reserve, its `rows`
/// all of one outpoint, made the action's: closed with the action its
/// spender, whatever its own transaction reads, as `createAction` takes an
/// input it names. The action's amount is change made less change spent, so
/// a coin that is change takes its value out of it and any other leaves it:
/// the amount `createAction` records for the same inputs. `false`, nothing
/// written, for one that is not free: not spendable, or spent by a
/// transaction of the caller's, on record or by the bytes of a pending one.
async fn take_free_coin(
    conn: &mut SqliteConnection,
    action: &TransactionRecord,
    rows: &[&CallersCoin],
) -> Result<bool> {
    let Some(coin) = rows.first() else {
        return Ok(true);
    };
    let outpoint = (coin.txid.clone(), coin.vout);
    let spender = (action.user_id, action.transaction_id);
    if rows.iter().any(|coin| !coin.free)
        || super::stored_spenders::another_spends(&mut *conn, spender, &outpoint).await?
    {
        return Ok(false);
    }
    let now = Utc::now();
    for coin in rows {
        sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? WHERE output_id = ?",
        )
        .bind(action.transaction_id)
        .bind(now)
        .bind(coin.output_id)
        .execute(&mut *conn)
        .await?;
        if !coin.change {
            continue;
        }
        sqlx::query(
            "UPDATE transactions SET satoshis = satoshis - ?, updated_at = ? WHERE transaction_id = ?",
        )
        .bind(coin.satoshis)
        .bind(now)
        .bind(action.transaction_id)
        .execute(&mut *conn)
        .await?;
    }
    Ok(true)
}

fn not_its_actions(txid: &str, vout: u32) -> Error {
    Error::TransactionRefused(format!(
        "The rawTx parameter must be the transaction of its action: it spends {txid}.{vout}, which the action does not"
    ))
}

/// The caller's own rows of `txid` to `status`: the caller's send moves
/// the caller's rows, never another user's row of the txid (a word ends
/// only the rows of the user whose word it is, `word_scope`).
async fn update_transaction_status_by_txid(
    conn: &mut SqliteConnection,
    txid: &str,
    user_id: i64,
    status: &str,
) -> Result<()> {
    let now = Utc::now();
    sqlx::query(
        "UPDATE transactions SET status = ?, updated_at = ? WHERE txid = ? AND user_id = ?",
    )
    .bind(status)
    .bind(now)
    .bind(txid)
    .bind(user_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// =============================================================================
// Status Determination
// =============================================================================

fn determine_statuses(args: &StorageProcessActionArgs) -> (&'static str, &'static str) {
    if args.is_no_send && !args.is_send_with {
        (
            TransactionStatus::NoSend.as_str(),
            proven_tx_req_status::NOSEND,
        )
    } else if args.is_delayed {
        (
            TransactionStatus::Unprocessed.as_str(),
            proven_tx_req_status::UNSENT,
        )
    } else {
        (
            TransactionStatus::Unprocessed.as_str(),
            proven_tx_req_status::UNPROCESSED,
        )
    }
}

// =============================================================================
// Main Implementation
// =============================================================================

/// Process a signed transaction action.
///
/// A new signed transaction is committed atomically. A stored `sendWith` action
/// prepares its statuses, posts without the writer, then records each outcome.
pub async fn process_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: StorageProcessActionArgs,
) -> Result<StorageProcessActionResults> {
    if !args.is_new_tx && (args.is_send_with || args.is_no_send) {
        return post_stored_actions(storage, user_id, &args).await;
    }
    validate_process_action_args(&args)?;
    if args.is_new_tx {
        judge_signed_action(storage, user_id, &args).await?;
    }

    // Begin SQL transaction - all DB mutations go through `tx`.
    // On drop without commit, sqlx automatically rolls back.
    let mut tx = storage.write_tx().await?;
    let results = process_action_writes(storage, &mut tx, user_id, &args, None, &[]).await?;
    super::storage_sqlx::commit(tx).await?;
    Ok(results)
}

/// `signAction`'s signed transaction under the node's word (#450), before
/// the writer: the tip from the storage's tracker, else its header
/// service, the sources from the action's stored input BEEF (the untrimmed
/// assembly: `knownTxids` trims only create's response), else the store.
/// The reference judges after `processAction` (`signAction.ts:76`,
/// :90), so after its post; here processAction's writes are one transaction
/// and the post is the wallet's after it, so a refusal comes before both:
/// nothing written, nothing posted, the action as it was. An action
/// this call does not find is left to processAction's own refusal.
async fn judge_signed_action(
    storage: &StorageSqlx,
    user_id: i64,
    args: &StorageProcessActionArgs,
) -> Result<()> {
    let (Some(reference), Some(raw_tx)) = (args.reference.as_deref(), args.raw_tx.as_deref())
    else {
        return Ok(());
    };
    let input_beef: Option<Option<Vec<u8>>> = {
        let mut conn = storage.pool().acquire().await?;
        sqlx::query_scalar(
            "SELECT input_beef FROM transactions WHERE user_id = ? AND reference = ? AND status IN ('unsigned', 'unprocessed')",
        )
        .bind(user_id)
        .bind(reference)
        .fetch_optional(&mut *conn)
        .await?
    };
    let Some(input_beef) = input_beef else {
        return Ok(());
    };
    let tracker = storage.get_chain_tracker().await;
    let tip = super::create_action::own_word_tip(tracker.as_deref(), storage.get_services().ok());
    let Some(tip) = tip.await? else {
        return Ok(());
    };
    let mut conn = storage.pool().acquire().await?;
    super::create_action::judge_own_tx(
        &mut conn,
        user_id,
        input_beef.as_deref(),
        raw_tx,
        tip,
        &storage.get_settings().chain,
        storage.script_verifier(),
    )
    .await
}

// The reference's sendWith path. These are owned bytes and row identifiers;
// neither a reader nor the writer is held across a broadcaster await.
struct StoredPost {
    txid: String,
    transaction_id: Option<i64>,
    request_id: Option<i64>,
    status: &'static str,
    /// The caller's row reads `nosend`.
    kept: bool,
    raw_tx: Option<Vec<u8>>,
    input_beef: Option<Vec<u8>>,
}

async fn find_stored_post(
    conn: &mut SqliteConnection,
    user_id: i64,
    handle: &str,
) -> Result<StoredPost> {
    let row = sqlx::query(
        "SELECT t.transaction_id, t.txid, t.status, r.proven_tx_req_id, \
         r.status AS request_status, r.raw_tx, r.input_beef \
         FROM transactions t LEFT JOIN proven_tx_reqs r ON r.txid = t.txid \
         WHERE t.user_id = ? AND (t.reference = ? OR t.txid = ?)",
    )
    .bind(user_id)
    .bind(handle)
    .bind(handle)
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else {
        return Ok(StoredPost {
            txid: handle.to_string(),
            transaction_id: None,
            request_id: None,
            status: "failed",
            kept: false,
            raw_tx: None,
            input_beef: None,
        });
    };
    let transaction_status: String = row.try_get("status")?;
    if transaction_status == "unsigned" {
        return Err(Error::InvalidTransactionStatus(
            "process_action cannot post an unsigned template".to_string(),
        ));
    }
    let request_status: Option<String> = row.try_get("request_status")?;
    let raw_tx: Option<Vec<u8>> = row.try_get("raw_tx")?;
    let input_beef: Option<Vec<u8>> = row.try_get("input_beef")?;
    let status = match request_status.as_deref() {
        _ if transaction_status == "failed" => "failed",
        Some("unmined" | "callback" | "unconfirmed" | "completed" | "unproven") => "unproven",
        _ if transaction_status == "completed" => "unproven",
        Some("nosend" | "unsent" | "sending" | "unprocessed")
            if raw_tx.is_some() && input_beef.is_some() =>
        {
            "sending"
        }
        _ => "failed",
    };
    Ok(StoredPost {
        txid: row
            .try_get::<Option<String>, _>("txid")?
            .unwrap_or_else(|| handle.to_string()),
        transaction_id: row.try_get("transaction_id")?,
        request_id: row.try_get("proven_tx_req_id")?,
        status,
        kept: transaction_status == TransactionStatus::NoSend.as_str(),
        raw_tx,
        input_beef,
    })
}

async fn resolve_stored_posts(
    conn: &mut SqliteConnection,
    user_id: i64,
    handles: &[String],
) -> Result<Vec<StoredPost>> {
    let mut posts = Vec::new();
    let mut seen = HashSet::new();
    for handle in handles {
        let post = find_stored_post(conn, user_id, handle).await?;
        if seen.insert(post.txid.clone()) {
            posts.push(post);
        }
    }
    // Like classifyReqDetails at the reference pin: a bad member prevents
    // the ready subset from being posted or scheduled.
    if posts.iter().any(|post| post.status == "failed") {
        for post in &mut posts {
            if post.status == "sending" {
                post.status = "failed";
            }
        }
    }
    Ok(posts)
}

fn stored_post_result(posts: &[StoredPost]) -> StorageProcessActionResults {
    StorageProcessActionResults {
        send_with_results: Some(
            posts
                .iter()
                .map(|post| SendWithResult {
                    txid: post.txid.clone(),
                    status: post.status.to_string(),
                })
                .collect(),
        ),
        not_delayed_results: None,
        log: None,
    }
}

/// `carried_whole`: the transactions the post after this write carries the
/// bytes of; none where the set is only queued.
async fn prepare_stored_posts(
    storage: &StorageSqlx,
    user_id: i64,
    handles: &[String],
    carried_whole: &[String],
) -> Result<Vec<StoredPost>> {
    let mut tx = storage.write_tx().await?;
    let posts = resolve_stored_posts(&mut tx, user_id, handles).await?;
    if posts.iter().any(|post| post.status == "failed") {
        return Ok(posts);
    }
    let batch = (posts.len() > 1).then(|| storage.rng.base64(16));
    for post in posts.iter().filter(|post| post.status == "sending") {
        if post.request_id.is_none() {
            return Err(Error::Internal("missing post request".into()));
        }
        queue_request(&mut tx, &post.txid, user_id, batch.as_deref()).await?;
        sqlx::query("UPDATE transactions SET status = 'sending', updated_at = ? WHERE transaction_id = ? AND user_id = ?")
            .bind(Utc::now()).bind(post.transaction_id).bind(user_id).execute(&mut *tx).await?;
    }
    if posts.iter().any(|post| post.status == "sending") {
        recovery_records::record_posted_on(&mut tx, carried_whole).await?;
    }
    super::storage_sqlx::commit(tx).await?;
    Ok(posts)
}

/// The caller's `nosend` rows named here whose request was already posted
/// (for another user's row of the txid, so in no store of one user) follow
/// it: `unproven`. A set with a `failed` member sends nothing and moves
/// nothing.
async fn follow_sent_requests(
    storage: &StorageSqlx,
    user_id: i64,
    posts: &[StoredPost],
) -> Result<()> {
    if posts.iter().any(|post| post.status == "failed") {
        return Ok(());
    }
    for post in posts.iter().filter(|p| p.kept && p.status == "unproven") {
        sqlx::query("UPDATE transactions SET status = 'unproven', updated_at = ?1 WHERE transaction_id = ?2 AND user_id = ?3 AND status = 'nosend' AND EXISTS (SELECT 1 FROM users WHERE user_id <> ?3)")
            .bind(Utc::now()).bind(post.transaction_id).bind(user_id)
            .execute(&mut *storage.writer_conn().await?).await?;
    }
    Ok(())
}

/// The BEEF that posts the set, and the transactions it carries whole.
async fn stored_post_beef(
    storage: &StorageSqlx,
    user_id: i64,
    posts: &[StoredPost],
) -> Result<(Vec<u8>, Vec<String>)> {
    let mut beef = Beef::new();
    let mut roots = Vec::new();
    for post in posts.iter().filter(|post| post.status == "sending") {
        let input = post
            .input_beef
            .as_deref()
            .ok_or_else(|| Error::Internal("missing input BEEF".into()))?;
        let raw = post
            .raw_tx
            .as_ref()
            .ok_or_else(|| Error::Internal("missing signed transaction".into()))?;
        validate_txid_matches_raw_tx(&post.txid, raw)?;
        beef.merge_beef(&Beef::from_binary(input)?)?;
        beef.merge_raw_tx(raw.clone(), None)?;
        roots.push(post.txid.clone());
    }
    super::create_action::prune_beef_to_roots(&mut beef, &roots)?;
    // bsv-rs 0.9.0 judges the order held: BRC-62 requires parents ahead of children.
    beef.sort_txs();
    // A proven txid-only entry validates, but a broadcaster still needs its
    // bytes. Only the caller of the build declared those ancestors known.
    if beef.txs().iter().any(BeefTx::is_txid_only) || !beef.verify_valid(true).valid {
        let mut missing = beef.sort_txs().missing_inputs;
        missing.extend(
            beef.txs()
                .iter()
                .filter(|tx| tx.is_txid_only())
                .map(BeefTx::txid),
        );
        let missing = crate::txid_text::texts(&missing);
        let mut conn = storage.pool().acquire().await?;
        let ancestors = super::create_action::rebuild_beef_for(
            &mut conn,
            super::create_action::Whose::Payment(user_id),
            storage.writer(),
            &missing,
            Some(storage),
        )
        .await?;
        beef.merge_beef(&ancestors)?;
        // Restoring ancestors can append them after the children already merged.
        beef.sort_txs();
    }
    verify_stored_post_beef(storage, &mut beef).await?;
    if beef.txs().iter().all(|tx| !tx.is_txid_only()) {
        beef.version = bsv_rs::transaction::BEEF_V1;
    }
    // Last, after every merge: a merge names a path on an entry no path
    // proves (BRC-237).
    crate::proof_leaf::unlink_unprovable(&mut beef);
    Ok((beef.to_binary()?, recovery_records::carried_whole(&beef)))
}

async fn verify_stored_post_beef(storage: &StorageSqlx, beef: &mut Beef) -> Result<()> {
    let configured = storage.get_chain_tracker().await;
    let services = storage.get_services()?;
    let tracker = match configured.as_deref() {
        Some(tracker) => tracker,
        None => services.get_chain_tracker().await?,
    };
    super::beef_verification::verify_beef_merkle_proofs(
        beef,
        tracker,
        crate::storage::BeefVerificationMode::Strict,
        &HashSet::new(),
    )
    .await?;
    // No script is judged here: under the one-door rule (#454, the judged
    // set's statement on create's `judged_set`) every transaction a post
    // carries is the store's, judged at its own door, so no word and no
    // mining tip is asked.
    Ok(())
}

async fn post_stored_actions(
    storage: &StorageSqlx,
    user_id: i64,
    args: &StorageProcessActionArgs,
) -> Result<StorageProcessActionResults> {
    // A noSend-only call shares nothing, so no handle is resolved (and none
    // refused): the reference shares `[...args.sendWith]`, empty here.
    if args.is_no_send && !args.is_send_with {
        return Ok(stored_post_result(&[]));
    }
    let mut handles = args.send_with.clone();
    handles.extend(args.reference.iter().chain(args.txid.iter()).cloned());
    let posts = {
        let mut conn = storage.pool().acquire().await?;
        resolve_stored_posts(&mut conn, user_id, &handles).await?
    };
    follow_sent_requests(storage, user_id, &posts).await?;
    if !posts.iter().any(|post| post.status == "sending") {
        return Ok(stored_post_result(&posts));
    }
    if args.is_delayed {
        return Ok(stored_post_result(
            &prepare_stored_posts(storage, user_id, &handles, &[]).await?,
        ));
    }
    let services = storage.get_services()?;
    let (beef, carried_whole) = stored_post_beef(storage, user_id, &posts).await?;
    let posts = prepare_stored_posts(storage, user_id, &handles, &carried_whole).await?;
    if posts.iter().any(|post| post.status == "failed") {
        return Ok(stored_post_result(&posts));
    }
    let txids: Vec<_> = posts
        .iter()
        .filter(|post| post.status == "sending")
        .map(|post| post.txid.clone())
        .collect();
    let mut result = stored_post_result(&posts);
    if txids.is_empty() {
        return Ok(result);
    }
    let posted = services.post_beef(&beef, &txids).await;
    finish_stored_posts(storage, user_id, &txids, posted, &mut result).await;
    Ok(result)
}

fn stored_post_outcome(words: &[PostBeefResult], txid: &str) -> BroadcastOutcome {
    crate::storage::broadcast::classify_for_txid(words, txid)
}

async fn finish_stored_posts(
    storage: &StorageSqlx,
    user_id: i64,
    txids: &[String],
    posted: Result<Vec<PostBeefResult>>,
    result: &mut StorageProcessActionResults,
) {
    let (words, fault) = match posted {
        Ok(words) => (words, None),
        Err(error) => (Vec::new(), Some(error.to_string())),
    };
    if let Err(error) = record_stored_post_words(storage, txids, &words, fault.as_deref()).await {
        for txid in txids {
            crate::storage::broadcast::post_broadcast_status_write_failed(txid, &error);
        }
    }
    for txid in txids {
        let outcome = fault.as_ref().map_or_else(
            || stored_post_outcome(&words, txid),
            |fault| BroadcastOutcome::ServiceError {
                details: vec![fault.clone()],
            },
        );
        if let Err(error) =
            update_transaction_status_after_post_words(storage, user_id, txid, &outcome, &words)
                .await
        {
            crate::storage::broadcast::post_broadcast_status_write_failed(txid, &error);
        }
        if matches!(outcome, BroadcastOutcome::Success) {
            if let Some(results) = &mut result.send_with_results {
                for entry in results.iter_mut().filter(|entry| &entry.txid == txid) {
                    entry.status = "unproven".to_string();
                }
            }
        }
    }
}

/// The reference's tally of one txid's per-instance results
/// (attemptToPostReqsToNetwork.ts 113-128). A word carrying no per-txid
/// result is its own word for the txid, as `classify_broadcast_results`
/// reads it: an acceptance, or else a service fault.
fn post_note_counts(words: &[PostBeefResult], txid: &str) -> [(&'static str, u32); 4] {
    let (mut success, mut double_spend, mut status_error, mut service_error) = (0, 0, 0, 0);
    for word in words {
        if word.txid_results.is_empty() {
            if word.is_success() {
                success += 1;
            } else {
                service_error += 1;
            }
            continue;
        }
        let Some(result) = word.txid_results.iter().find(|r| r.txid == txid) else {
            continue;
        };
        if result.is_success() {
            success += 1;
        } else if result.double_spend {
            double_spend += 1;
        } else if result.service_error {
            service_error += 1;
        } else {
            status_error += 1;
        }
    }
    [
        ("successCount", success),
        ("doubleSpendCount", double_spend),
        ("statusErrorCount", status_error),
        ("serviceErrorCount", service_error),
    ]
}

/// The post note on each request's history, written before the post's
/// status writes as the reference's `aggregateResults` note is
/// (attemptToPostReqsToNetwork.ts 258-271): `reqStatus` and `attempts` as
/// the request stands, the four counts over the per-instance `words` (each
/// broadcaster's own result, whose notes the reference transfers at 90-111),
/// and `serviceError` when no broadcaster answered. Both posts write it: the
/// door's post path and the one-call composition
/// (`update_transaction_status_after_post`).
pub(crate) async fn record_stored_post_words(
    storage: &StorageSqlx,
    txids: &[String],
    words: &[PostBeefResult],
    fault: Option<&str>,
) -> Result<()> {
    let mut tx = storage.write_tx().await?;
    for txid in txids {
        let (history, req_status, attempts): (String, String, i64) =
            sqlx::query_as("SELECT history, status, attempts FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_one(&mut *tx)
                .await?;
        let mut history: serde_json::Value = serde_json::from_str(&history)
            .unwrap_or_else(|_| serde_json::json!({"previous": history}));
        if !history.is_object() {
            history = serde_json::json!({"previous": history});
        }
        let mut note = serde_json::json!({"what": "processActionPost", "when": Utc::now().to_rfc3339(),
            "reqStatus": req_status, "attempts": attempts, "words": words});
        for (count, value) in post_note_counts(words, txid) {
            note[count] = value.into();
        }
        if let Some(fault) = fault {
            note["serviceError"] = fault.into();
        }
        if let Some(serde_json::Value::Array(notes)) = history.get_mut("notes") {
            notes.push(note);
            let excess = notes.len().saturating_sub(32);
            notes.drain(..excess);
        } else {
            history["notes"] = serde_json::json!([note]);
        }
        sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
            .bind(history.to_string())
            .bind(txid)
            .execute(&mut *tx)
            .await?;
    }
    super::storage_sqlx::commit(tx).await
}

/// The refusal of a signed transaction that serializes to exactly 64 bytes.
pub(crate) const SIXTY_FOUR_BYTE_ACTION: &str =
    "a transaction of exactly 64 bytes cannot be created: a merkle path can never complete it";

/// processAction's writes on `conn`, a connection inside a write transaction
/// the caller opened and commits: `process_action_internal`'s own, or
/// `createAction`'s one transaction when it signs and processes in the same
/// step (bsv-wallet-cli #44), which passes the `template` it had signed.
/// Nothing here begins, commits or awaits anything but the database.
/// `trimmed`: the ancestors the caller's post names by txid alone
/// (`knownTxids`), where this write knows of them.
pub(super) async fn process_action_writes(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    user_id: i64,
    args: &StorageProcessActionArgs,
    template: Option<&[StorageCreateTransactionInput]>,
    trimmed: &[String],
) -> Result<StorageProcessActionResults> {
    validate_process_action_args(args)?;

    // Tests: a busy answer at the process step's first write.
    #[cfg(test)]
    if storage.take_busy_next_process_action() {
        return Err(Error::StoreBusy {
            reason: crate::error::StoreBusyReason::SqliteBusy { code: 5 },
        });
    }

    let tx = conn;
    let txids_to_broadcast: Vec<String>;
    let mut own_beef = None;

    if args.is_new_tx {
        let reference = args.reference.as_ref().unwrap();
        let txid = args.txid.as_ref().unwrap();
        let raw_tx = args.raw_tx.as_ref().unwrap();

        validate_txid_matches_raw_tx(txid, raw_tx)?;
        // The wallet never makes a transaction no merkle path can complete
        // (BRC-237, `proof_leaf`): refused by name before any row of it is
        // written, on the one write `createAction` and `signAction` share.
        if !crate::proof_leaf::path_can_prove(raw_tx) {
            return Err(Error::TransactionRefused(SIXTY_FOUR_BYTE_ACTION.into()));
        }
        let script_offsets = script_offsets_of(raw_tx)?;

        let found_tx = find_transaction_by_reference(&mut *tx, user_id, reference).await?;
        let found_tx = found_tx.ok_or_else(|| Error::NotFound {
            entity: "Transaction".to_string(),
            id: format!("reference={}", reference),
        })?;

        if !found_tx.is_outgoing {
            return Err(Error::ValidationError(format!(
                "transaction with reference ({}) is not outgoing",
                reference
            )));
        }

        // Validate inputBEEF exists - if missing, tx may have already been processed
        if found_tx.input_beef.is_none()
            || found_tx
                .input_beef
                .as_ref()
                .map(|b| b.is_empty())
                .unwrap_or(true)
        {
            return Err(Error::ValidationError(format!(
                "transaction with reference ({}) has no inputBEEF. This suggests the transaction may have already been processed. Try with (is_new_tx = false)",
                reference
            )));
        }

        if found_tx.status != TransactionStatus::Unsigned.as_str()
            && found_tx.status != TransactionStatus::Unprocessed.as_str()
        {
            return Err(Error::InvalidTransactionStatus(format!(
                "transaction with reference ({}) is not in a valid status for processing (status: {})",
                reference, found_tx.status
            )));
        }

        let outputs = find_outputs_for_transaction(&mut *tx, found_tx.transaction_id).await?;

        for output in &outputs {
            if output.change {
                continue;
            }
            if let Some(ref db_script) = output.locking_script {
                let vout = output.vout;
                let script = output_script(&script_offsets, vout).ok_or_else(|| {
                    Error::TransactionRefused(format!("Output vout {vout} is out of range"))
                })?;
                let raw_script = script_at(raw_tx, script)?;
                if raw_script != db_script.as_slice() {
                    return Err(Error::TransactionRefused(format!(
                        "Locking script mismatch at vout {}",
                        vout
                    )));
                }
            }
        }

        take_recorded_inputs(&mut *tx, &found_tx, raw_tx, template).await?;

        let (tx_status, req_status) = determine_statuses(args);
        update_transaction_with_signed_data(
            &mut *tx,
            found_tx.transaction_id,
            txid,
            tx_status,
            raw_tx,
        )
        .await?;
        recovery_records::record_inputs_on(&mut *tx, txid, raw_tx).await?;

        // The reference marks every signed output spendable, including noSend.
        // Its transaction status gates allocation until the action is posted.
        let mark_spendable = true;

        let settings = storage.get_settings();
        for output in &outputs {
            if let Some(script) = output_script(&script_offsets, output.vout) {
                if output.change {
                    // For change outputs, extract and store the locking script from the
                    // signed transaction. Change outputs are created with empty locking
                    // scripts during create_action, but we need them stored for later spending.
                    let locking_script = script_at(raw_tx, script)?;
                    update_change_output_with_locking_script(
                        &mut *tx,
                        output.output_id,
                        txid,
                        stored_place(script.offset)?,
                        stored_place(script.length)?,
                        locking_script,
                        mark_spendable,
                    )
                    .await?;
                } else {
                    // For non-change outputs, just update the offset/length info
                    update_output_with_script_offset(
                        &mut *tx,
                        output.output_id,
                        txid,
                        stored_place(script.offset)?,
                        stored_place(script.length)?,
                        settings.max_output_script,
                        mark_spendable,
                    )
                    .await?;
                }
            }
        }

        // The outputs have their outpoint from here on. One another action of
        // the caller's, signed first, already spends is that action's. At the
        // create door (`template`) the txid is this write's own.
        if template.is_none() {
            let own = (user_id, found_tx.transaction_id);
            super::stored_spenders::close_spent_coins(&mut *tx, own, txid).await?;
        }

        create_or_update_proven_tx_req(
            &mut *tx,
            txid,
            raw_tx,
            found_tx.input_beef.as_deref(),
            req_status,
            (user_id, found_tx.transaction_id),
        )
        .await?;
        own_beef = found_tx.input_beef;

        if args.is_no_send && !args.is_send_with {
            txids_to_broadcast = Vec::new();
        } else {
            let mut txids = args.send_with.clone();
            txids.push(txid.clone());
            txids_to_broadcast = txids;
        }
    } else {
        let txid = args.txid.as_ref().unwrap();
        txids_to_broadcast = vec![txid.clone()];
    }

    if txids_to_broadcast.is_empty() {
        return Ok(StorageProcessActionResults {
            send_with_results: Some(Vec::new()),
            not_delayed_results: None,
            log: None,
        });
    }

    let own = (own_beef.as_deref(), trimmed);
    queue_sends(storage, tx, user_id, args, &txids_to_broadcast, own).await
}

/// The send of each txid of a processed action's set, in call order: its
/// request and transaction rows moved toward the post and its
/// `sendWithResults` entry. Called by [`process_action_writes`] on its
/// connection, in its write. `own_beef` is the input BEEF of the action it
/// signs, with the ancestors `trimmed` from its post.
async fn queue_sends(
    storage: &StorageSqlx,
    tx: &mut SqliteConnection,
    user_id: i64,
    args: &StorageProcessActionArgs,
    txids_to_broadcast: &[String],
    (own_beef, trimmed): (Option<&[u8]>, &[String]),
) -> Result<StorageProcessActionResults> {
    let mut send_with_results: Vec<SendWithResult> = Vec::new();
    // What the bundle the caller posts once this write commits carries.
    let mut posted: Vec<String> = Vec::new();
    let batch = if txids_to_broadcast.len() > 1 {
        Some(storage.rng.base64(16))
    } else {
        None
    };

    // The action this write signs is sent by its own rows; every other txid
    // (one `sendWith` names, or the txid of a re-send) is sent only when
    // the caller's own transaction row of it reads `nosend`. For any other
    // nothing is written, and the answer says what that row reads.
    let own = args.txid.as_deref().filter(|_| args.is_new_tx);
    let shared = holds_another_user_on(&mut *tx, user_id).await?;
    for txid in txids_to_broadcast {
        if own != Some(txid.as_str()) {
            let word: Option<String> = sqlx::query_scalar(
                "SELECT status FROM transactions WHERE txid = ? AND user_id = ? \
                 ORDER BY transaction_id LIMIT 1",
            )
            .bind(txid)
            .bind(user_id)
            .fetch_optional(&mut *tx)
            .await?;
            if word.as_deref() != Some(TransactionStatus::NoSend.as_str()) {
                send_with_results.push(SendWithResult {
                    txid: txid.clone(),
                    status: named_txid_not_sent(word.as_deref()).to_string(),
                });
                continue;
            }
        }
        let req = find_proven_tx_req_by_txid(&mut *tx, txid).await?;

        if let Some((_, current_status)) = req {
            // A request already posted: where another user may have posted
            // it, this caller's rows follow it. The monitor completes them
            // beside a proof.
            let already_sent = match current_status.as_str() {
                "unmined" | "unproven" | "completed" => true,
                "callback" | "unconfirmed" => shared,
                _ => false,
            };
            // The wallet posts the action it signs whatever its request
            // reads; a named transaction, only one this write moves.
            let is_own = own == Some(txid.as_str());
            if let (true, Some(batch)) = (is_own, &batch) {
                // The wallet posts beside its action what carries the
                // action's batch: this call's, never an earlier call's.
                sqlx::query("UPDATE proven_tx_reqs SET batch = ? WHERE txid = ?")
                    .bind(batch)
                    .bind(txid)
                    .execute(&mut *tx)
                    .await?;
            }
            if !args.is_delayed && (is_own || !already_sent) {
                let own = if is_own {
                    (own_beef, trimmed)
                } else {
                    (None, &[][..])
                };
                posted.extend(posted_bundle_on(&mut *tx, txid, own).await?);
            }
            let word = if already_sent {
                TransactionStatus::Unproven
            } else {
                // `unsent`, not `unprocessed`, and the rows `sending`, not
                // `unproven`: the wallet's own post records its outcome
                // after it, and the send-waiting task retries one that never
                // does.
                queue_request(&mut *tx, txid, user_id, batch.as_deref()).await?;
                TransactionStatus::Sending
            };
            if shared || !already_sent {
                update_transaction_status_by_txid(&mut *tx, txid, user_id, word.as_str()).await?;
            }
            send_with_results.push(SendWithResult {
                txid: txid.clone(),
                status: word.as_str().to_string(),
            });
        } else {
            send_with_results.push(SendWithResult {
                txid: txid.clone(),
                status: "failed".to_string(),
            });
        }
    }

    recovery_records::record_posted_on(&mut *tx, &posted).await?;

    Ok(StorageProcessActionResults {
        send_with_results: Some(send_with_results),
        not_delayed_results: None,
        log: None,
    })
}

/// The transactions the wallet's post carries whole for `txid`
/// (`wallet::send_set`): itself and its request's input BEEF, which the
/// assembly pruned to its ancestors; past an ancestor of `trimmed` the post
/// carries nothing. None where the request holds no BEEF: the wallet does
/// not post it. The action this write signs is posted with its own BEEF
/// (`own`), read too where its request, made for another action of the
/// txid, holds another.
async fn posted_bundle_on(
    conn: &mut SqliteConnection,
    txid: &str,
    (own, trimmed): (Option<&[u8]>, &[String]),
) -> Result<Vec<String>> {
    let stored: Option<(Vec<u8>, Option<Vec<u8>>)> =
        sqlx::query_as("SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(conn)
            .await?;
    let Some((raw_tx, stored)) = stored else {
        return Ok(Vec::new());
    };
    let other = own.filter(|own| stored.as_deref() != Some(*own));
    let mut carried = Vec::new();
    for input_beef in stored.as_deref().into_iter().chain(other) {
        let Ok(mut beef) = Beef::from_binary(input_beef) else {
            continue;
        };
        if beef.merge_raw_tx(raw_tx.clone(), None).is_err() {
            continue;
        }
        if !trimmed.is_empty() {
            crate::txid_text::BeefText::make_txids_only(&mut beef, trimmed);
            crate::wallet::keep_ancestor_closure(&mut beef, &[txid.to_string()]);
        }
        carried.extend(recovery_records::carried_whole(&beef));
    }
    Ok(carried)
}

/// The answer for a txid named to be sent whose caller's row does not read
/// `nosend`, from that row's word, in the reference's `sendWithResults`
/// words: on its way (`sending`), already sent (`unproven`, for an
/// `unproven` or `completed` row), else not sent (`failed`): a row the
/// wallet ended, a row not yet signed, or no row of the caller's, the same
/// answer whatever the store holds for anyone else.
fn named_txid_not_sent(word: Option<&str>) -> &'static str {
    match word {
        Some("sending") => "sending",
        Some("unproven" | "completed") => "unproven",
        _ => "failed",
    }
}

// =============================================================================
// Post-Broadcast Status Update
// =============================================================================

/// What the status sources answered of one transaction (the alive check).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AliveCheck {
    /// A source that answered says the network holds it or it is mined.
    Alive,
    /// Every source answered that it does not know it.
    NotAlive,
    /// Every source answered, and a node holds it as an orphan: its parent
    /// is missing. Held, so nothing is retired or ended on it; not on the
    /// network, so nothing is raised. An offer may still be made: it brings
    /// the parent.
    Orphan,
    /// A source could not look and none holds it, or the call erred: no
    /// answer. Nothing is retired, failed or released on it; the next pass
    /// asks again.
    CouldNotLook,
}

impl AliveCheck {
    /// The refusal of a retire on this answer: not every status source
    /// answered (or the call erred), or a node holds it as an orphan.
    /// Nothing was retired.
    pub(crate) fn refuse_unless_answered(self, txid: &str) -> Result<()> {
        let why = match self {
            Self::Alive | Self::NotAlive => return Ok(()),
            Self::Orphan => format!("a status source holds {txid} as an orphan"),
            Self::CouldNotLook => format!("not every status source answered for {txid}"),
        };
        Err(crate::Error::ServiceError(format!(
            "{why}: nothing retired, ask again"
        )))
    }

    /// What `answer` says of `txid`: the one place that decides a
    /// transaction is absent, read by the check made at each block and by
    /// every alive check.
    ///
    /// Absent ([`Self::NotAlive`]) is an answer: a detail for `txid` reading
    /// `unknown` in an answer that succeeded. The status ladder gives
    /// that word only where every source answered it. A source that erred or
    /// was not reached answers nothing, so a txid with no detail, any other
    /// word or a failed answer is could-not-look, never absent.
    pub(crate) fn of(
        answer: &Result<crate::services::GetStatusForTxidsResult>,
        txid: &str,
    ) -> Self {
        let detail = answer
            .iter()
            .flat_map(|a| &a.results)
            .find(|d| d.txid == txid);
        Self::from_detail(answer, detail)
    }

    /// [`Self::of`] with the transaction's own detail in hand: a pass over
    /// many finds each in a map, not in the list.
    pub(crate) fn from_detail(
        answer: &Result<crate::services::GetStatusForTxidsResult>,
        detail: Option<&crate::services::TxStatusDetail>,
    ) -> Self {
        let Ok(answer) = answer else {
            return Self::CouldNotLook;
        };
        match detail.map(|d| d.status.as_str()) {
            Some("known" | "mined") => Self::Alive,
            Some("unknown") if answer.status == "success" => Self::NotAlive,
            Some(TX_STATUS_ORPHAN) if answer.status == "success" => Self::Orphan,
            _ => Self::CouldNotLook,
        }
    }

    /// Whether a source holds it.
    pub(crate) fn is_alive(self) -> bool {
        self == Self::Alive
    }
}

/// After a refusal or an orphan hold on the immediate post, read the status
/// sources: does a miner's mempool or a block hold the tx? No services is
/// [`AliveCheck::CouldNotLook`].
async fn reconcile_tx_status(storage: &StorageSqlx, txid: &str) -> AliveCheck {
    use crate::storage::traits::WalletStorageReader;

    let services = match storage.get_services() {
        Ok(s) => s,
        Err(e) => {
            tracing::debug!(
                txid = %txid,
                error = %e,
                "Reconciliation skipped: services unavailable"
            );
            return AliveCheck::CouldNotLook;
        }
    };

    reconcile_tx_status_via_services(&*services, txid).await
}

/// The alive check: what the status sources answer of `txid`, three ways
/// ([`AliveCheck::of`]). The shared implementation of the immediate
/// broadcast path, the internalize door, `send_waiting_transactions`, the
/// retire path and the poisoned-chain retire.
pub(super) async fn reconcile_tx_status_via_services(
    services: &dyn crate::services::WalletServices,
    txid: &str,
) -> AliveCheck {
    let txids = vec![txid.to_string()];
    let answer = services.get_status_for_txids(&txids, false).await;
    let check = AliveCheck::of(&answer, txid);
    match check {
        AliveCheck::Alive => tracing::info!(
            txid = %txid,
            "Reconciliation: tx found alive despite broadcast failure — treating as success"
        ),
        AliveCheck::NotAlive => tracing::debug!(
            txid = %txid,
            "Reconciliation: tx not found in mempool or chain"
        ),
        AliveCheck::Orphan => tracing::debug!(
            txid = %txid,
            "Reconciliation: a node holds the tx as an orphan; not in a mempool or the chain"
        ),
        AliveCheck::CouldNotLook => tracing::warn!(
            txid = %txid,
            answer = ?answer.map(|a| a.error),
            "Reconciliation: not every status source answered for the tx: could not look"
        ),
    }
    check
}

/// The outcome of a post for `txid`, read from its per-instance `words`
/// where the outcome given claims a take no entry of theirs bears out, and
/// whether `txid`'s own status is to be read because an instance's success
/// names nothing of it.
fn outcome_by_words(
    outcome: &BroadcastOutcome,
    words: &[PostBeefResult],
    txid: &str,
) -> (BroadcastOutcome, bool) {
    let claims = matches!(
        outcome,
        BroadcastOutcome::Success | BroadcastOutcome::ServiceError { .. }
    );
    if words.is_empty()
        || !claims
        || !super::internalize_answer::accepting_instances(words, txid).is_empty()
    {
        return (outcome.clone(), false);
    }
    (
        crate::storage::broadcast::classify_for_txid(words, txid),
        super::internalize_answer::unnamed_success(words, txid),
    )
}

/// Update transaction status after a broadcast attempt.
///
/// This function is called by the wallet layer after the immediate post of
/// `createAction` / `signAction`.
///
/// `user_id` is the caller: that user's rows of `txid` move and no other
/// user's, and a txid the caller has no transaction of is `NotFound`
/// ([`refuse_unheld`]). The proof request the users of the txid share moves
/// forward only: one another user's row waits on is `unmined` on a
/// named instance's take or a status source, and is else left to its send.
///
/// Behavior varies by `BroadcastOutcome`:
/// - **Success**: tx->'unproven', req->'unmined', the take on record where an
///   instance or a status source is named; with none to name, beside another
///   user's row that needs the request, req->'unsent'.
/// - **Every other outcome** (a broadcaster's refusal, a 465 and every other
///   `is_rejection` code, Arcade's REJECTED, a double-spend word named or
///   not, an orphan-mempool hold, a transient word, no broadcaster reached):
///   a hint, as in `send_waiting_transactions` (bsv-stack-lean #66). The
///   status sources are read once for a refusal or an orphan hold; a
///   transaction they hold is promoted as for a success. Otherwise the word
///   is recorded on the request's history, the request is left `unsent` for
///   the re-ask on the cadence, and a competitor the word names is queued
///   for a proof ask. The transaction stays `sending`, its inputs locked and
///   its change kept, until a proof, a competitor's checked proof or the
///   host's explicit retire (`StorageSqlx::retire_undeliverable_txid`).
///   Until 0.7.4 a refusal or a double-spend word wrote tx `failed` and req
///   `invalid` / `doubleSpend` here.
pub async fn update_transaction_status_after_broadcast_internal(
    storage: &StorageSqlx,
    user_id: i64,
    txid: &str,
    outcome: &BroadcastOutcome,
) -> Result<()> {
    update_transaction_status_after_post_words(storage, user_id, txid, outcome, &[]).await
}

/// A call about a post names a transaction of its caller's: with no row of
/// `txid` of `user_id`'s it is not found, whatever else the store holds.
pub(super) async fn refuse_unheld(storage: &StorageSqlx, user_id: i64, txid: &str) -> Result<()> {
    let held: i64 = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM transactions WHERE txid = ? AND user_id = ?)",
    )
    .bind(txid)
    .bind(user_id)
    .fetch_one(storage.pool())
    .await?;
    if held == 0 {
        return Err(Error::NotFound {
            entity: "Transaction".to_string(),
            id: txid.to_string(),
        });
    }
    Ok(())
}

/// Does the transaction of a user other than `user_id` need `txid`'s request?
async fn another_needs_request(storage: &StorageSqlx, user_id: i64, txid: &str) -> Result<bool> {
    let mut conn = storage.pool().acquire().await?;
    let need = request_need_on(&mut conn, txid, Beside::User(user_id)).await?;
    Ok(need != RequestNeed::Nothing)
}

/// [`update_transaction_status_after_broadcast_internal`] with the post's
/// per-instance `words`: a success records the take in the same write as
/// the status moves (`held_receipts::record_take_on`), each accepting
/// instance's name with `accepted`, or `chain` with `seen` when a status
/// source holds a refused transaction, as the internalize door and
/// send-waiting record theirs. So a later receipt of the txid by another
/// user reads the take whichever services a host built (DECISIONS 29.1, the held word). With
/// no words (a host's bare success) nothing is asked or recorded, and the
/// request is `unmined`; where another user's row needs it the status sources
/// are read once, and with none holding the transaction the monitor sends it.
pub(crate) async fn update_transaction_status_after_post_words(
    storage: &StorageSqlx,
    user_id: i64,
    txid: &str,
    outcome: &BroadcastOutcome,
    words: &[PostBeefResult],
) -> Result<()> {
    refuse_unheld(storage, user_id, txid).await?;
    // A take is lifted only on an entry naming `txid` with an accepting
    // word: with the per-instance words in hand, a success none of whose
    // entries names `txid` (a bundle accepted with no word about it) is no
    // word about `txid` (`broadcast::classify_for_txid`), and its own
    // status is read once, as after a refusal. With no words at all (a
    // host's own call, a remote client's) the outcome given stands; it is
    // read only where another user's row needs the request, which then waits
    // for a take with a name.
    // So is a take one entry names beside another's double-spend word.
    let (outcome, unnamed) = outcome_by_words(outcome, words, txid);
    let outcome = &outcome;
    let bare = words.is_empty() && outcome.is_success();
    let ask = unnamed
        || (bare && another_needs_request(storage, user_id, txid).await?)
        || matches!(
            outcome,
            BroadcastOutcome::DoubleSpend { .. }
                | BroadcastOutcome::InvalidTx { .. }
                | BroadcastOutcome::OrphanMempool { .. }
        );
    let reconciled = ask && reconcile_tx_status(storage, txid).await.is_alive();
    let effective_outcome = if reconciled {
        &BroadcastOutcome::Success
    } else {
        outcome
    };

    let (word, details, competitors): (&str, &[String], &[String]) = match effective_outcome {
        BroadcastOutcome::Success => {
            // The one write that applies a take (`competitor_proof.rs`): the
            // request `unmined` from every word but `completed`, every row of
            // the caller's neither `failed` nor `completed` `unproven`, the take
            // recorded in the same write: each accepting instance's name, or
            // `chain` with `seen` when a status source holds a refused
            // transaction. Never while a competitor's checked proof stands.
            let check = storage.competitor_check(txid, None).await?;
            let chain = [(
                crate::services::broadcast_memory::BROADCAST_PROVIDER_CHAIN,
                crate::services::broadcast_memory::BROADCAST_STATUS_SEEN,
            )];
            let named: Vec<(&str, &str)> =
                super::internalize_answer::accepting_instances(words, txid)
                    .into_iter()
                    .map(|p| {
                        (
                            p,
                            crate::services::broadcast_memory::BROADCAST_STATUS_ACCEPTED,
                        )
                    })
                    .collect();
            let takers: &[(&str, &str)] = if reconciled { &chain } else { &named };
            let mut tx = storage.write_tx().await?;
            super::competitor_proof::apply_take_on(
                &mut tx,
                &check,
                takers,
                super::competitor_proof::TakeRows::HeldOf(user_id),
                Utc::now(),
            )
            .await?;
            super::storage_sqlx::commit(tx).await?;
            return Ok(());
        }
        BroadcastOutcome::ServiceError { details } => ("serviceError", details, &[]),
        BroadcastOutcome::OrphanMempool { details } => ("orphanMempool", details, &[]),
        BroadcastOutcome::InvalidTx { details } => ("invalidTx", details, &[]),
        BroadcastOutcome::DoubleSpend {
            competing_txs,
            details,
        } => ("doubleSpend", details, competing_txs),
    };

    storage
        .record_immediate_broadcast_hint(
            user_id,
            txid,
            word,
            serde_json::Value::from(details.to_vec()),
            competitors,
        )
        .await?;
    tracing::warn!(
        txid = %txid,
        outcome = word,
        details = ?details,
        "immediate broadcast drew no accepting word: a hint; the transaction stays 'sending', its inputs locked, re-asked on the cadence"
    );
    Ok(())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
#[path = "tests/post_beef_order.rs"]
mod post_beef_order_tests;

#[cfg(test)]
#[path = "tests/script_word_routes.rs"]
mod script_word_route_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// The call of the user whose transaction `txid` is.
    async fn after_broadcast(
        storage: &StorageSqlx,
        txid: &str,
        outcome: &BroadcastOutcome,
    ) -> Result<()> {
        let user_id = sqlx::query_scalar("SELECT user_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await?;
        update_transaction_status_after_broadcast_internal(storage, user_id, txid, outcome).await
    }

    #[test]
    fn test_compute_txid() {
        let raw_tx = hex::decode("01000000000000000000").unwrap();
        let txid = compute_txid(&raw_tx);
        assert_eq!(txid.len(), 64);
        assert!(txid.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn test_validate_txid_matches_raw_tx_success() {
        let raw_tx = hex::decode("01000000000000000000").unwrap();
        let txid = compute_txid(&raw_tx);
        assert!(validate_txid_matches_raw_tx(&txid, &raw_tx).is_ok());
    }

    #[test]
    fn test_validate_txid_matches_raw_tx_failure() {
        let raw_tx = hex::decode("01000000000000000000").unwrap();
        let wrong_txid = "0000000000000000000000000000000000000000000000000000000000000000";
        let result = validate_txid_matches_raw_tx(wrong_txid, &raw_tx);
        assert!(
            matches!(result, Err(Error::TransactionRefused(text)) if text.contains("txid mismatch"))
        );
    }

    /// The client of a remote store reads each refusal of the transaction
    /// itself back from this store's own sentence (#980).
    #[cfg(feature = "remote")]
    #[test]
    fn a_client_reads_each_transaction_refusal_back() {
        let raw_tx = hex::decode("01000000000000000000").unwrap();
        let past = ScriptOffset {
            index: 0,
            offset: 9,
            length: 9,
        };
        for refused in [
            validate_txid_matches_raw_tx(&"00".repeat(32), &raw_tx).unwrap_err(),
            script_offsets_of(&[1]).unwrap_err(),
            script_at(&raw_tx, &past).unwrap_err(),
            Error::TransactionRefused(SIXTY_FOUR_BYTE_ACTION.into()),
            not_its_actions(&"ab".repeat(32), 1),
        ] {
            let read = crate::error::from_wire::refusal("processAction", &refused.to_string());
            let (Error::TransactionRefused(was), Some(Error::TransactionRefused(is))) =
                (&refused, &read)
            else {
                panic!("{refused:?} read as {read:?}")
            };
            assert_eq!(was, is);
        }
    }

    #[test]
    fn test_parse_tx_script_offsets_minimal() {
        let raw_tx = hex::decode("01000000000000000000").unwrap();
        let result = script_offsets_of(&raw_tx).unwrap();
        assert_eq!(result.inputs.len(), 0);
        assert_eq!(result.outputs.len(), 0);
    }

    #[test]
    fn test_validate_process_action_args_new_tx_missing_reference() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: None,
            txid: Some("abc".to_string()),
            raw_tx: Some(vec![1, 2, 3]),
            send_with: vec![],
        };
        assert!(validate_process_action_args(&args)
            .unwrap_err()
            .to_string()
            .contains("reference is required"));
    }

    #[test]
    fn test_validate_process_action_args_new_tx_missing_txid() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some("ref123".to_string()),
            txid: None,
            raw_tx: Some(vec![1, 2, 3]),
            send_with: vec![],
        };
        assert!(validate_process_action_args(&args)
            .unwrap_err()
            .to_string()
            .contains("txid is required"));
    }

    #[test]
    fn test_validate_process_action_args_new_tx_missing_raw_tx() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some("ref123".to_string()),
            txid: Some("abc".to_string()),
            raw_tx: None,
            send_with: vec![],
        };
        assert!(validate_process_action_args(&args)
            .unwrap_err()
            .to_string()
            .contains("raw_tx is required"));
    }

    #[test]
    fn test_validate_process_action_args_new_tx_empty_raw_tx() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some("ref123".to_string()),
            txid: Some("abc".to_string()),
            raw_tx: Some(vec![]),
            send_with: vec![],
        };
        assert!(validate_process_action_args(&args)
            .unwrap_err()
            .to_string()
            .contains("raw_tx cannot be empty"));
    }

    #[test]
    fn test_validate_process_action_args_not_new_tx_missing_txid() {
        let args = StorageProcessActionArgs {
            is_new_tx: false,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: None,
            txid: None,
            raw_tx: None,
            send_with: vec![],
        };
        assert!(validate_process_action_args(&args)
            .unwrap_err()
            .to_string()
            .contains("txid is required"));
    }

    #[test]
    fn test_validate_process_action_args_success() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some("ref123".to_string()),
            txid: Some("abc".to_string()),
            raw_tx: Some(hex::decode("01000000000000000000").unwrap()),
            send_with: vec![],
        };
        assert!(validate_process_action_args(&args).is_ok());
    }

    #[test]
    fn test_determine_statuses_no_send() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: true,
            is_delayed: false,
            reference: None,
            txid: None,
            raw_tx: None,
            send_with: vec![],
        };
        let (tx_status, req_status) = determine_statuses(&args);
        assert_eq!(tx_status, "nosend");
        assert_eq!(req_status, "nosend");
    }

    #[test]
    fn test_determine_statuses_delayed() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: true,
            reference: None,
            txid: None,
            raw_tx: None,
            send_with: vec![],
        };
        let (tx_status, req_status) = determine_statuses(&args);
        assert_eq!(tx_status, "unprocessed");
        assert_eq!(req_status, "unsent");
    }

    #[test]
    fn test_determine_statuses_immediate() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: None,
            txid: None,
            raw_tx: None,
            send_with: vec![],
        };
        let (tx_status, req_status) = determine_statuses(&args);
        assert_eq!(tx_status, "unprocessed");
        assert_eq!(req_status, "unprocessed");
    }

    #[test]
    fn test_determine_statuses_send_with_overrides_no_send() {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: true,
            is_no_send: true,
            is_delayed: false,
            reference: None,
            txid: None,
            raw_tx: None,
            send_with: vec![],
        };
        let (tx_status, req_status) = determine_statuses(&args);
        assert_eq!(tx_status, "unprocessed");
        assert_eq!(req_status, "unprocessed");
    }

    #[test]
    fn test_parse_tx_script_offsets_single_input_output() {
        let raw_tx = hex::decode(
            "0100000001\
             0000000000000000000000000000000000000000000000000000000000000000\
             00000000\
             02aabb\
             ffffffff\
             01\
             0100000000000000\
             03ccddee\
             00000000",
        )
        .unwrap();

        let result = script_offsets_of(&raw_tx).unwrap();

        assert_eq!(result.inputs.len(), 1);
        assert_eq!(result.outputs.len(), 1);
        assert_eq!(result.inputs[0].length, 2);
        assert_eq!(result.outputs[0].length, 3);
    }

    // =========================================================================
    // Integration Tests
    // =========================================================================

    use super::super::StorageSqlx;
    use crate::storage::traits::WalletStorageWriter;
    use bsv_rs::wallet::CreateActionOutput;

    /// The coin `seed_change_output` stores, which every action of these
    /// tests holds.
    const SEED_TXID: &str = "0e3e2357e806b6cdb1f70b54c3a3a17b6714ee1f0e68bebb44a74b1efd512098";

    fn create_raw_transaction(output_scripts: &[&[u8]]) -> Vec<u8> {
        let mut tx = Vec::new();
        tx.extend_from_slice(&[0x01, 0x00, 0x00, 0x00]);
        tx.push(0x01);
        let mut source = hex::decode(SEED_TXID).unwrap();
        source.reverse();
        tx.extend_from_slice(&source);
        tx.extend_from_slice(&[0x00, 0x00, 0x00, 0x00, 0x00]);
        tx.extend_from_slice(&[0xff; 4]);
        tx.push(output_scripts.len() as u8);
        for script in output_scripts {
            tx.extend_from_slice(&[0xe8, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
            tx.push(script.len() as u8);
            tx.extend_from_slice(script);
        }
        tx.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]);
        tx
    }

    async fn setup_storage_with_action() -> (StorageSqlx, i64, String) {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("test-wallet", "02test_key").await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage
            .find_or_insert_user("02user_identity_key")
            .await
            .unwrap();
        seed_change_output(&storage, user.user_id, 100_000).await;

        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let args = bsv_rs::wallet::CreateActionArgs {
            description: "Test transaction for process_action".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script,
                satoshis: 1000,
                output_description: "Test output".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: None,
            options: None,
        };

        let result = storage
            .create_action(
                &crate::storage::traits::AuthId::with_user_id("02user_identity_key", user.user_id),
                args,
            )
            .await
            .unwrap();

        // NOTE: create_action returns input_beef in result but doesn't store it in DB.
        // For process_action to work, we need to populate input_beef on the transaction.
        // In production, this would happen as part of a complete create_action impl.
        // Here we simulate it with a minimal valid BEEF (just a version byte).
        let dummy_input_beef = vec![0x00, 0x01, 0x00]; // minimal BEEF: version 0 with no content
        sqlx::query("UPDATE transactions SET input_beef = ? WHERE reference = ?")
            .bind(&dummy_input_beef)
            .bind(&result.reference)
            .execute(storage.writer())
            .await
            .unwrap();

        (storage, user.user_id, result.reference)
    }

    async fn seed_change_output(storage: &StorageSqlx, user_id: i64, satoshis: i64) {
        let now = Utc::now();
        let basket = storage
            .find_or_create_default_basket(user_id)
            .await
            .unwrap();
        // Store a coinbase-like raw_tx so BEEF construction can find this transaction
        let raw_tx = hex::decode(
            "01000000010000000000000000000000000000000000000000000000000000000000000000\
             ffffffff0704ffff001d0104ffffffff\
             0100f2052a0100000043410496b538e853519c726a2c91e61ec11600ae1390813a627c66\
             fb8be7947be63c52da7589379515d4e0a604f8141781e62294721166bf621e73a82cbf23\
             42c858eeac00000000",
        )
        .unwrap();
        let txid = compute_txid(&raw_tx);
        let bump = bsv_rs::transaction::MerklePath::from_coinbase_txid(crate::tid(&txid), 100_000);
        sqlx::query("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) VALUES (?, 100000, 0, ?, ?, ?, ?, ?, ?)")
            .bind(&txid).bind("aa".repeat(32)).bind(&txid).bind(bump.to_binary().unwrap())
            .bind(&raw_tx).bind(now).bind(now).execute(storage.writer()).await.unwrap();
        let tx_result = sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) VALUES (?, 'completed', 'seed_ref', 0, ?, 1, 0, 'Seed transaction', ?, ?, ?, ?)",
        )
        .bind(user_id).bind(satoshis)
        .bind(&txid)
        .bind(&raw_tx)
        .bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();

        let transaction_id = tx_result.last_insert_rowid();
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();

        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, locking_script, txid, type, spendable, change, derivation_prefix, derivation_suffix, provided_by, purpose, output_description, created_at, updated_at) VALUES (?, ?, ?, 0, ?, ?, ?, 'P2PKH', 1, 1, 'prefix123', 'suffix456', 'storage', 'change', 'seeded change', ?, ?)",
        )
        .bind(user_id).bind(transaction_id).bind(basket.basket_id).bind(satoshis).bind(&locking_script)
        .bind(&txid)
        .bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();
    }

    #[tokio::test]
    async fn test_process_action_missing_reference() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("test-wallet", "02test_key").await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage
            .find_or_insert_user("02user_identity_key")
            .await
            .unwrap();

        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some("nonexistent_ref".to_string()),
            txid: Some(txid),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user.user_id, args).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[tokio::test]
    async fn test_process_action_invalid_txid() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let wrong_txid = "0000000000000000000000000000000000000000000000000000000000000000";

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(wrong_txid.to_string()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("txid mismatch"));
    }

    #[tokio::test]
    async fn test_process_action_with_nosend() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: true,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.send_with_results.is_some());
        assert!(result.send_with_results.unwrap().is_empty());
    }

    /// A noSend-only call on a stored action shares nothing, so a handle
    /// naming an unsigned template is never resolved: the reference's
    /// `processActionCore` shares `[...args.sendWith]`, empty here, and
    /// `shareReqsWithWorld` returns `{ swr: [] }` (issue #187).
    #[tokio::test]
    async fn test_no_send_only_call_naming_a_template_answers_unchanged() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let args = StorageProcessActionArgs {
            is_new_tx: false,
            is_send_with: false,
            is_no_send: true,
            is_delayed: false,
            reference: Some(reference.clone()),
            txid: None,
            raw_tx: None,
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.send_with_results.is_some_and(|sent| sent.is_empty()));
        assert!(result.not_delayed_results.is_none());
        let status: String =
            sqlx::query_scalar("SELECT status FROM transactions WHERE reference = ?")
                .bind(&reference)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert_eq!(status, "unsigned");
    }

    #[tokio::test]
    async fn test_process_action_with_delayed() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: true,
            reference: Some(reference),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.send_with_results.is_some());
        let send_results = result.send_with_results.unwrap();
        assert_eq!(send_results.len(), 1);
        assert_eq!(send_results[0].txid, txid);
        assert_eq!(send_results[0].status, "sending");
    }

    #[tokio::test]
    async fn test_process_action_immediate_broadcast() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.send_with_results.is_some());
        let send_results = result.send_with_results.unwrap();
        assert_eq!(send_results.len(), 1);
        assert_eq!(send_results[0].txid, txid);
        assert_eq!(send_results[0].status, "sending");
    }

    #[tokio::test]
    async fn test_process_action_verify_tx_updated() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: true,
            is_delayed: false,
            reference: Some(reference.clone()),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        process_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        let row = sqlx::query("SELECT txid, status FROM transactions WHERE reference = ?")
            .bind(&reference)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let db_txid: String = row.get("txid");
        let db_status: String = row.get("status");
        assert_eq!(db_txid, txid);
        assert_eq!(db_status, "nosend");
    }

    #[tokio::test]
    async fn test_process_action_verify_proven_tx_req_created() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx.clone()),
            send_with: vec![],
        };

        process_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        let row = sqlx::query("SELECT txid, raw_tx FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let db_raw_tx: Vec<u8> = row.get("raw_tx");
        assert_eq!(db_raw_tx, raw_tx);
    }

    #[tokio::test]
    async fn test_process_action_already_processed() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        sqlx::query("UPDATE transactions SET status = 'completed' WHERE reference = ?")
            .bind(&reference)
            .execute(storage.writer())
            .await
            .unwrap();

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("status"));
    }

    /// Test re-processing a transaction with is_new_tx=false (Go: TestProcessActionTwice)
    #[tokio::test]
    async fn test_process_action_twice_with_is_new_tx_false() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        // First process with is_new_tx=true
        let args1 = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference.clone()),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };
        let result1 = process_action_internal(&storage, user_id, args1)
            .await
            .unwrap();
        assert!(result1.send_with_results.is_some());
        assert_eq!(result1.send_with_results.as_ref().unwrap().len(), 1);
        assert_eq!(
            result1.send_with_results.as_ref().unwrap()[0].status,
            "sending"
        );

        // Second process with is_new_tx=false (re-broadcast)
        let args2 = StorageProcessActionArgs {
            is_new_tx: false,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: None,
            txid: Some(txid.clone()),
            raw_tx: None,
            send_with: vec![],
        };
        let result2 = process_action_internal(&storage, user_id, args2)
            .await
            .unwrap();
        assert!(result2.send_with_results.is_some());
        let send_results = result2.send_with_results.unwrap();
        assert_eq!(send_results.len(), 1);
        assert_eq!(send_results[0].txid, txid);
        // Already sent tx should return "sending" status
        assert_eq!(send_results[0].status, "sending");
    }

    /// Test error when is_new_tx=false for non-existent tx (Go: TestProcessActionErrorCases)
    #[tokio::test]
    async fn test_process_action_is_new_tx_false_for_unstored_tx() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("test-wallet", "02test_key").await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage
            .find_or_insert_user("02user_identity_key")
            .await
            .unwrap();

        let nonexistent_txid = "0000000000000000000000000000000000000000000000000000000000000001";
        let args = StorageProcessActionArgs {
            is_new_tx: false,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: None,
            txid: Some(nonexistent_txid.to_string()),
            raw_tx: None,
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user.user_id, args)
            .await
            .unwrap();
        // Non-existent tx should return "failed" status
        assert!(result.send_with_results.is_some());
        let send_results = result.send_with_results.unwrap();
        assert_eq!(send_results.len(), 1);
        assert_eq!(send_results[0].status, "failed");
    }

    /// Test error when inputBEEF is missing (Go: validateStateOfTableTx)
    #[tokio::test]
    async fn test_process_action_missing_input_beef() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        // Clear the input_beef to simulate already processed state
        sqlx::query("UPDATE transactions SET input_beef = NULL WHERE reference = ?")
            .bind(&reference)
            .execute(storage.writer())
            .await
            .unwrap();

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args).await;
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("inputBEEF") || err.contains("already been processed"));
    }

    /// Test error when transaction is not outgoing (Go: validateStateOfTableTx)
    #[tokio::test]
    async fn test_process_action_not_outgoing() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        // Set is_outgoing to false
        sqlx::query("UPDATE transactions SET is_outgoing = 0 WHERE reference = ?")
            .bind(&reference)
            .execute(storage.writer())
            .await
            .unwrap();

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference.clone()),
            txid: Some(txid),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args).await;
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("not outgoing"));
    }

    /// Test send_with with multiple txids creates batch (Go: setBatchForTxs)
    #[tokio::test]
    async fn test_process_action_with_send_with_batch() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        // Create another proven_tx_req to use in send_with
        let other_txid = "1111111111111111111111111111111111111111111111111111111111111111";
        let now = Utc::now();
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, history, notify, created_at, updated_at) VALUES (?, 'unprocessed', X'01', '{}', '{}', ?, ?)",
        )
        .bind(other_txid).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: true,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![other_txid.to_string()],
        };

        let result = process_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.send_with_results.is_some());
        let send_results = result.send_with_results.unwrap();
        // Should have results for both txids
        assert_eq!(send_results.len(), 2);

        // Verify batch was set (multiple txs get a batch)
        let row = sqlx::query("SELECT batch FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let batch: Option<String> = row.get("batch");
        assert!(batch.is_some(), "Batch should be set for multiple txs");
    }

    /// Test send_with overrides no_send (Go: SendWith overrides IsNoSend)
    #[tokio::test]
    async fn test_process_action_send_with_overrides_no_send() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        // is_no_send=true but is_send_with=true should still broadcast
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: true,
            is_no_send: true,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.send_with_results.is_some());
        let send_results = result.send_with_results.unwrap();
        // Should still have broadcast result since send_with overrides no_send
        assert_eq!(send_results.len(), 1);
        assert_eq!(send_results[0].txid, txid);
        // Status should be sending (immediate broadcast) not nosend
        assert_eq!(send_results[0].status, "sending");
    }

    /// Test locking script mismatch error (Go: validateNewTxOutputs)
    #[tokio::test]
    async fn test_process_action_locking_script_mismatch() {
        let (storage, user_id, reference) = setup_storage_with_action().await;

        // Use a different locking script than what's stored
        let different_script =
            hex::decode("76a914000000000000000000000000000000000000000088ac").unwrap();
        let raw_tx = create_raw_transaction(&[&different_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference),
            txid: Some(txid),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        let result = process_action_internal(&storage, user_id, args).await;
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("mismatch") || err.contains("script"));
    }

    /// Test that outputs get updated with script offset/length (verify DB state)
    #[tokio::test]
    async fn test_process_action_outputs_updated_with_offsets() {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: true,
            is_delayed: false,
            reference: Some(reference.clone()),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        process_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        // Find the transaction to get its ID
        let tx_row = sqlx::query("SELECT transaction_id FROM transactions WHERE reference = ?")
            .bind(&reference)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let transaction_id: i64 = tx_row.get("transaction_id");

        // Verify outputs have script_offset and script_length set
        let output_row = sqlx::query("SELECT txid, script_offset, script_length, spendable FROM outputs WHERE transaction_id = ?")
            .bind(transaction_id).fetch_one(storage.pool()).await.unwrap();

        let output_txid: String = output_row.get("txid");
        let script_offset: Option<i32> = output_row.get("script_offset");
        let script_length: Option<i32> = output_row.get("script_length");
        let spendable: bool = output_row.get("spendable");

        assert_eq!(output_txid, txid);
        assert!(script_offset.is_some(), "script_offset should be set");
        assert!(script_length.is_some(), "script_length should be set");
        assert_eq!(script_length.unwrap(), 25); // P2PKH script length
        assert!(
            spendable,
            "signed noSend outputs follow the reference's flag"
        );
    }

    /// Test proven_tx_req status based on different modes
    #[tokio::test]
    async fn test_process_action_proven_tx_req_status_modes() {
        // Test nosend mode
        {
            let (storage, user_id, reference) = setup_storage_with_action().await;
            let locking_script =
                hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
            let raw_tx = create_raw_transaction(&[&locking_script]);
            let txid = compute_txid(&raw_tx);

            let args = StorageProcessActionArgs {
                is_new_tx: true,
                is_send_with: false,
                is_no_send: true,
                is_delayed: false,
                reference: Some(reference),
                txid: Some(txid.clone()),
                raw_tx: Some(raw_tx),
                send_with: vec![],
            };
            process_action_internal(&storage, user_id, args)
                .await
                .unwrap();

            let row = sqlx::query("SELECT status FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
            let status: String = row.get("status");
            assert_eq!(status, "nosend");
        }

        // Test delayed mode
        {
            let (storage, user_id, reference) = setup_storage_with_action().await;
            let locking_script =
                hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
            let raw_tx = create_raw_transaction(&[&locking_script]);
            let txid = compute_txid(&raw_tx);

            let args = StorageProcessActionArgs {
                is_new_tx: true,
                is_send_with: false,
                is_no_send: false,
                is_delayed: true,
                reference: Some(reference),
                txid: Some(txid.clone()),
                raw_tx: Some(raw_tx),
                send_with: vec![],
            };
            process_action_internal(&storage, user_id, args)
                .await
                .unwrap();

            let row = sqlx::query("SELECT status FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
            let status: String = row.get("status");
            // After broadcast phase, delayed should be 'unsent' (ready for background broadcaster)
            assert_eq!(status, "unsent");
        }

        // Test immediate mode
        {
            let (storage, user_id, reference) = setup_storage_with_action().await;
            let locking_script =
                hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
            let raw_tx = create_raw_transaction(&[&locking_script]);
            let txid = compute_txid(&raw_tx);

            let args = StorageProcessActionArgs {
                is_new_tx: true,
                is_send_with: false,
                is_no_send: false,
                is_delayed: false,
                reference: Some(reference),
                txid: Some(txid.clone()),
                raw_tx: Some(raw_tx),
                send_with: vec![],
            };
            process_action_internal(&storage, user_id, args)
                .await
                .unwrap();

            let row = sqlx::query("SELECT status FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
            let status: String = row.get("status");
            // BUG-004 FIX: immediate mode now uses 'unsent' instead of 'unprocessed'
            // so send_waiting_transactions() can retry on broadcast failure.
            assert_eq!(status, "unsent");
        }
    }

    // =========================================================================
    // Broadcast Status Update Tests
    // =========================================================================

    /// Helper: set up a fully processed transaction ready for broadcast status update.
    /// Returns (storage, txid, transaction_id) where:
    /// - The seed (input) output has spendable=0, spent_by=transaction_id
    /// - The transaction's own output has spendable=1 (immediate mode)
    /// - proven_tx_req exists with status 'unsent' (BUG-004: was 'unprocessed')
    async fn setup_processed_transaction() -> (StorageSqlx, String, i64) {
        let (storage, user_id, reference) = setup_storage_with_action().await;
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();
        let raw_tx = create_raw_transaction(&[&locking_script]);
        let txid = compute_txid(&raw_tx);

        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: false,
            is_delayed: false,
            reference: Some(reference.clone()),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx),
            send_with: vec![],
        };

        process_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        let tx_row = sqlx::query("SELECT transaction_id FROM transactions WHERE reference = ?")
            .bind(&reference)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let transaction_id: i64 = tx_row.get("transaction_id");

        (storage, txid, transaction_id)
    }

    /// The hint kept (bsv-stack-lean #66): the tx `sending`, its req `unsent`
    /// with the word on its history, the seed input locked by the tx, the
    /// tx's own output spendable.
    async fn assert_kept_as_hint(
        storage: &StorageSqlx,
        txid: &str,
        transaction_id: i64,
        outcome: &str,
    ) {
        let tx_status: String =
            sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
                .bind(transaction_id)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let (req_status, history): (String, String) =
            sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert_eq!(
            (tx_status.as_str(), req_status.as_str()),
            ("sending", "unsent"),
            "{outcome}: no word written"
        );
        let history: serde_json::Value = serde_json::from_str(&history).unwrap();
        assert!(
            history["notes"].as_array().is_some_and(|notes| notes
                .iter()
                .any(|n| n["what"] == "immediateBroadcastHint" && n["outcome"] == outcome)),
            "{outcome}: the word is on the history: {history}"
        );
        let input = sqlx::query(
            "SELECT spendable, spent_by FROM outputs WHERE txid = '0e3e2357e806b6cdb1f70b54c3a3a17b6714ee1f0e68bebb44a74b1efd512098'",
        )
        .fetch_one(storage.pool())
        .await
        .unwrap();
        assert!(
            !input.get::<bool, _>("spendable"),
            "{outcome}: the input stays locked"
        );
        assert_eq!(
            input.get::<Option<i64>, _>("spent_by"),
            Some(transaction_id),
            "{outcome}: the input stays spent by the tx"
        );
        let own =
            sqlx::query("SELECT spendable FROM outputs WHERE transaction_id = ? AND txid = ?")
                .bind(transaction_id)
                .bind(txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(
            own.get::<bool, _>("spendable"),
            "{outcome}: the change is kept"
        );
    }

    /// A refusal on the immediate post (bsv-stack-lean #66; until 0.7.4 this
    /// restored the inputs, wrote the change off and wrote `failed` /
    /// `invalid`): a hint that keeps the inputs locked and the change.
    #[tokio::test]
    async fn test_broadcast_refusal_is_a_hint_that_keeps_inputs_and_change() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        // --- Act: a broadcaster's refusal (InvalidTx) ---
        let outcome = BroadcastOutcome::InvalidTx {
            details: vec!["test: ARC rejected transaction".to_string()],
        };
        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        assert_kept_as_hint(&storage, &txid, transaction_id, "invalidTx").await;
    }

    /// Test that broadcast success keeps outputs spendable and sets
    /// transaction status to 'unproven'.
    #[tokio::test]
    async fn test_broadcast_success_keeps_outputs_spendable() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        // --- Act: broadcast succeeded ---
        after_broadcast(&storage, &txid, &BroadcastOutcome::Success)
            .await
            .unwrap();

        // --- Verify: transaction's own output remains spendable ---
        let own_output =
            sqlx::query("SELECT spendable FROM outputs WHERE transaction_id = ? AND txid = ?")
                .bind(transaction_id)
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let spendable: bool = own_output.get("spendable");
        assert!(
            spendable,
            "transaction's own output should remain spendable after broadcast success"
        );

        // --- Verify: transaction status is 'unproven' ---
        let tx_row = sqlx::query("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let status: String = tx_row.get("status");
        assert_eq!(status, "unproven");

        // --- Verify: proven_tx_req status is 'unmined' ---
        let req_row = sqlx::query("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let req_status: String = req_row.get("status");
        assert_eq!(req_status, "unmined");
    }

    // =========================================================================
    // BroadcastOutcome classification tests
    // =========================================================================

    use crate::services::traits::{PostBeefResult, PostTxResultForTxid};

    fn make_success_result(name: &str) -> PostBeefResult {
        PostBeefResult {
            name: name.to_string(),
            status: "success".to_string(),
            txid_results: vec![PostTxResultForTxid {
                txid: "abc123".to_string(),
                status: "success".to_string(),
                double_spend: false,
                orphan_mempool: false,
                competing_txs: None,
                data: None,
                service_error: false,
                block_hash: None,
                block_height: None,
                notes: vec![],
            }],
            error: None,
            notes: vec![],
        }
    }

    fn make_error_result(
        name: &str,
        double_spend: bool,
        service_error: bool,
        status: &str,
    ) -> PostBeefResult {
        PostBeefResult {
            name: name.to_string(),
            status: "error".to_string(),
            txid_results: vec![PostTxResultForTxid {
                txid: "abc123".to_string(),
                status: status.to_string(),
                double_spend,
                orphan_mempool: false,
                competing_txs: if double_spend {
                    Some(vec!["competing_txid_1".to_string()])
                } else {
                    None
                },
                data: Some(format!("Error from {}", name)),
                service_error,
                block_hash: None,
                block_height: None,
                notes: vec![],
            }],
            error: None,
            notes: vec![],
        }
    }

    #[test]
    fn test_classify_success() {
        let results = vec![make_success_result("taal")];
        let outcome = classify_broadcast_results(&results);
        assert!(outcome.is_success());
        assert!(!outcome.is_transient());
    }

    #[test]
    fn test_classify_double_spend() {
        let results = vec![make_error_result("taal", true, false, "error")];
        let outcome = classify_broadcast_results(&results);
        assert!(matches!(outcome, BroadcastOutcome::DoubleSpend { .. }));
        if let BroadcastOutcome::DoubleSpend { competing_txs, .. } = &outcome {
            assert_eq!(competing_txs, &["competing_txid_1"]);
        }
    }

    #[test]
    fn test_classify_invalid_tx() {
        let results = vec![make_error_result("taal", false, false, "460")];
        let outcome = classify_broadcast_results(&results);
        assert!(matches!(outcome, BroadcastOutcome::InvalidTx { .. }));
    }

    #[test]
    fn test_classify_service_error() {
        let results = vec![make_error_result("taal", false, true, "error")];
        let outcome = classify_broadcast_results(&results);
        assert!(matches!(outcome, BroadcastOutcome::ServiceError { .. }));
        assert!(outcome.is_transient());
    }

    #[test]
    fn test_classify_mixed_double_spend_takes_priority() {
        // One provider says double-spend, another says service error
        let results = vec![
            make_error_result("taal", true, false, "error"),
            make_error_result("gorilla", false, true, "error"),
        ];
        let outcome = classify_broadcast_results(&results);
        assert!(matches!(outcome, BroadcastOutcome::DoubleSpend { .. }));
    }

    #[test]
    fn test_classify_success_overrides_errors() {
        // One provider succeeds, another fails
        let results = vec![
            make_success_result("taal"),
            make_error_result("gorilla", false, true, "error"),
        ];
        let outcome = classify_broadcast_results(&results);
        assert!(outcome.is_success());
    }

    #[test]
    fn test_classify_empty_results() {
        let results: Vec<PostBeefResult> = vec![];
        let outcome = classify_broadcast_results(&results);
        // No results = no success, no double spend, no invalid → service error
        assert!(matches!(outcome, BroadcastOutcome::ServiceError { .. }));
    }

    fn make_orphan_result(name: &str) -> PostBeefResult {
        PostBeefResult {
            name: name.to_string(),
            status: "error".to_string(),
            txid_results: vec![PostTxResultForTxid {
                txid: "abc123".to_string(),
                status: "error".to_string(),
                double_spend: false,
                orphan_mempool: true,
                competing_txs: None,
                data: Some(format!("orphan mempool from {}", name)),
                service_error: false,
                block_hash: None,
                block_height: None,
                notes: vec![],
            }],
            error: None,
            notes: vec![],
        }
    }

    #[test]
    fn test_classify_orphan_mempool() {
        let results = vec![make_orphan_result("taal")];
        let outcome = classify_broadcast_results(&results);
        assert!(
            matches!(outcome, BroadcastOutcome::OrphanMempool { .. }),
            "Expected OrphanMempool but got {:?}",
            outcome
        );
        assert!(
            outcome.is_transient(),
            "OrphanMempool should be classified as transient"
        );
    }

    #[test]
    fn test_classify_orphan_mempool_vs_double_spend_priority() {
        // When both orphan_mempool and double_spend are reported by different
        // providers, double_spend must take priority because it is a permanent
        // failure. Orphan mempool is transient.
        let results = vec![
            make_orphan_result("gorilla"),
            make_error_result("taal", true, false, "error"),
        ];
        let outcome = classify_broadcast_results(&results);
        assert!(
            matches!(outcome, BroadcastOutcome::DoubleSpend { .. }),
            "DoubleSpend should take priority over OrphanMempool, got {:?}",
            outcome
        );
    }

    #[test]
    fn test_classify_orphan_mempool_vs_success_priority() {
        // When one provider reports success and another reports orphan mempool,
        // success must take priority (the tx was accepted somewhere).
        let results = vec![make_orphan_result("gorilla"), make_success_result("taal")];
        let outcome = classify_broadcast_results(&results);
        assert!(
            outcome.is_success(),
            "Success should take priority over OrphanMempool, got {:?}",
            outcome
        );
    }

    #[test]
    fn test_error_message_includes_details() {
        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec!["tx1".to_string(), "tx2".to_string()],
            details: vec!["taal: error [DOUBLE_SPEND]".to_string()],
        };
        let msg = outcome.error_message("abc123").unwrap();
        assert!(msg.contains("abc123"));
        assert!(msg.contains("double spend"));
        assert!(msg.contains("tx1"));
        assert!(msg.contains("tx2"));
    }

    // =========================================================================
    // Differentiated broadcast outcome status update tests
    // =========================================================================

    /// Test that ServiceError keeps inputs locked and leaves the req 'unsent'
    /// for the monitor's re-ask (the same hint as send-waiting's, 0.7.4).
    #[tokio::test]
    async fn test_service_error_keeps_inputs_locked() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        // Verify inputs are currently locked (spendable=0)
        let input_before = sqlx::query("SELECT spendable FROM outputs WHERE spent_by = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert!(!input_before.get::<bool, _>("spendable"));

        // --- Act: service error (transient) ---
        let outcome = BroadcastOutcome::ServiceError {
            details: vec!["taal: timeout".to_string()],
        };
        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        // --- Verify: inputs stay LOCKED (not restored) ---
        let input_after = sqlx::query("SELECT spendable FROM outputs WHERE spent_by = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert!(
            !input_after.get::<bool, _>("spendable"),
            "inputs must stay locked on service error for retry"
        );

        // --- Verify: proven_tx_req status is 'unsent' (the monitor's re-ask) ---
        let req_row = sqlx::query("SELECT status, attempts FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(req_row.get::<String, _>("status"), "unsent");
        // Attempts should have been incremented (initial value from process_action + 1)
        assert!(
            req_row.get::<i32, _>("attempts") >= 1,
            "attempts should be bumped on service error"
        );

        // --- Verify: transaction stays in 'sending' (not 'failed') ---
        let tx_row = sqlx::query("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        // Transaction was set to 'sending' by process_action; service error doesn't change it
        assert_eq!(tx_row.get::<String, _>("status"), "sending");
    }

    /// A double-spend word naming a competitor (until 0.7.4: inputs released
    /// on `is_utxo`, `failed` / `doubleSpend`): a hint; the inputs stay
    /// locked whatever `is_utxo` would say, and the competitor is queued.
    ///
    /// Mock services are configured so:
    /// - get_status_for_txids returns empty (no status source holds it)
    /// - is_utxo returns true (and is never asked)
    #[tokio::test]
    async fn test_double_spend_word_keeps_inputs_and_queues_the_competitor() {
        use crate::services::mock::{MockResponse, MockWalletServices};
        use crate::services::traits::{GetStatusForTxidsResult, TxStatusDetail};
        use crate::storage::traits::WalletStorageProvider;

        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        // Configure mock services: is_utxo returns true (default),
        // get_status_for_txids returns no results (reconcile won't override)
        let mock = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "MockProvider".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: "no_match".to_string(),
                    status: "unknown".to_string(),
                    depth: None,
                    ..Default::default()
                }],
            }))
            .build();
        let mock = std::sync::Arc::new(mock);
        storage.set_services(mock.clone());

        // --- Act: a double-spend word naming a competitor ---
        let competitor = "cd".repeat(32);
        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec![competitor.clone()],
            details: vec!["taal: DOUBLE_SPEND_ATTEMPTED".to_string()],
        };
        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        assert_kept_as_hint(&storage, &txid, transaction_id, "doubleSpend").await;
        assert_eq!(mock.call_count("is_utxo"), 0, "no input is asked about");
        let history: String =
            sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let history: serde_json::Value = serde_json::from_str(&history).unwrap();
        assert_eq!(
            history["competitorsQueued"],
            serde_json::json!([competitor])
        );
    }

    /// Test that DoubleSpend WITHOUT services configured is the same hint.
    #[tokio::test]
    async fn test_double_spend_no_services_keeps_inputs_locked() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec!["competing_abc".to_string()],
            details: vec!["taal: DOUBLE_SPEND_ATTEMPTED".to_string()],
        };
        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        assert_kept_as_hint(&storage, &txid, transaction_id, "doubleSpend").await;
    }

    /// Test that ServiceError does NOT mark own outputs as unspendable.
    #[tokio::test]
    async fn test_service_error_keeps_own_outputs_spendable() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        let outcome = BroadcastOutcome::ServiceError {
            details: vec!["network timeout".to_string()],
        };
        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        // Own outputs (change) should stay spendable — the tx may still succeed
        let own =
            sqlx::query("SELECT spendable FROM outputs WHERE transaction_id = ? AND txid = ?")
                .bind(transaction_id)
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(
            own.get::<bool, _>("spendable"),
            "own outputs must stay spendable on service error"
        );
    }

    // =========================================================================
    // Broadcast Reconciliation Tests
    // =========================================================================

    use crate::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
    use crate::services::traits::{GetStatusForTxidsResult, TxStatusDetail};
    use crate::storage::traits::WalletStorageProvider;
    use std::sync::Arc;

    /// Helper: set up a processed transaction with mock services configured.
    async fn setup_with_mock_services(mock: MockWalletServices) -> (StorageSqlx, String, i64) {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;
        storage.set_services(Arc::new(mock));
        (storage, txid, transaction_id)
    }

    /// DoubleSpend but tx is found in mempool ("known") — should treat as success.
    #[tokio::test]
    async fn test_reconciliation_double_spend_found_in_mempool() {
        let mock = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "MockProvider".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: String::new(), // will be matched by txid field below
                    status: "known".to_string(),
                    depth: None,
                    ..Default::default()
                }],
            }))
            .build();

        let (storage, txid, transaction_id) = setup_with_mock_services(mock).await;

        // Patch the mock result to contain the actual txid
        // (We need to re-set services because we now know the txid)
        let mock2 = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "MockProvider".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: txid.clone(),
                    status: "known".to_string(),
                    depth: None,
                    ..Default::default()
                }],
            }))
            .build();
        storage.set_services(Arc::new(mock2));

        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec!["competing_abc".to_string()],
            details: vec!["taal: DOUBLE_SPEND_ATTEMPTED".to_string()],
        };

        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        // Should be treated as success: tx→'unproven', req→'unmined'
        let tx_row = sqlx::query("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            tx_row.get::<String, _>("status"),
            "unproven",
            "tx should be 'unproven' when reconciliation finds it in mempool"
        );

        let req_row = sqlx::query("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            req_row.get::<String, _>("status"),
            "unmined",
            "req should be 'unmined' when reconciliation finds tx in mempool"
        );

        // Inputs should NOT be restored (still locked by the successful tx)
        let input = sqlx::query("SELECT spendable FROM outputs WHERE spent_by = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert!(
            !input.get::<bool, _>("spendable"),
            "inputs must stay locked when reconciliation overrides to success"
        );
    }

    /// DoubleSpend but tx is found mined — should treat as success.
    #[tokio::test]
    async fn test_reconciliation_double_spend_found_mined() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        let mock = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "MockProvider".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: txid.clone(),
                    status: "mined".to_string(),
                    depth: Some(3),
                    ..Default::default()
                }],
            }))
            .build();
        storage.set_services(Arc::new(mock));

        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec!["competing_abc".to_string()],
            details: vec!["taal: DOUBLE_SPEND_ATTEMPTED".to_string()],
        };

        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        // Should be treated as success
        let tx_row = sqlx::query("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            tx_row.get::<String, _>("status"),
            "unproven",
            "tx should be 'unproven' when reconciliation finds it mined"
        );

        let req_row = sqlx::query("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            req_row.get::<String, _>("status"),
            "unmined",
            "req should be 'unmined' when reconciliation finds tx mined"
        );
    }

    /// DoubleSpend and no status source holds the tx: the hint (until 0.7.4,
    /// the rollback).
    #[tokio::test]
    async fn test_reconciliation_tx_truly_not_found() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        let mock = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "MockProvider".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: txid.clone(),
                    status: "unknown".to_string(),
                    depth: None,
                    ..Default::default()
                }],
            }))
            .build();
        storage.set_services(Arc::new(mock));

        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec!["competing_abc".to_string()],
            details: vec!["taal: DOUBLE_SPEND_ATTEMPTED".to_string()],
        };

        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        assert_kept_as_hint(&storage, &txid, transaction_id, "doubleSpend").await;
    }

    /// Status check returns error: the hint (until 0.7.4, the rollback).
    #[tokio::test]
    async fn test_reconciliation_status_check_fails_falls_through() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        let mock = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Error(
                MockErrorKind::NetworkError,
                "connection refused".to_string(),
            ))
            .build();
        storage.set_services(Arc::new(mock));

        let outcome = BroadcastOutcome::InvalidTx {
            details: vec!["ARC rejected".to_string()],
        };

        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        assert_kept_as_hint(&storage, &txid, transaction_id, "invalidTx").await;
    }

    /// No services set: the hint (until 0.7.4, the rollback).
    #[tokio::test]
    async fn test_reconciliation_no_services_falls_through() {
        // setup_processed_transaction does NOT set services
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec!["competing_abc".to_string()],
            details: vec!["taal: DOUBLE_SPEND_ATTEMPTED".to_string()],
        };

        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        assert_kept_as_hint(&storage, &txid, transaction_id, "doubleSpend").await;
    }

    /// ServiceError outcome should NOT trigger reconciliation — it's transient.
    #[tokio::test]
    async fn test_reconciliation_does_not_affect_service_error() {
        let (storage, txid, _transaction_id) = setup_processed_transaction().await;

        // Set up mock that would return "known" if called — but it should NOT be called
        let mock = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "MockProvider".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: txid.clone(),
                    status: "known".to_string(),
                    depth: None,
                    ..Default::default()
                }],
            }))
            .build();
        storage.set_services(Arc::new(mock));

        let outcome = BroadcastOutcome::ServiceError {
            details: vec!["timeout".to_string()],
        };

        after_broadcast(&storage, &txid, &outcome).await.unwrap();

        // ServiceError path: tx stays 'sending', req→'sending'
        let tx_row = sqlx::query("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            tx_row.get::<String, _>("status"),
            "sending",
            "ServiceError should keep tx in 'sending', not trigger reconciliation"
        );
    }

    // =========================================================================
    // No input released on a broadcaster's word
    // =========================================================================

    /// A double-spend word on a transaction with 2 inputs (until 0.7.4: the
    /// input `is_utxo` called unspent was released, the other kept): no input
    /// is asked about and none is released; the change is kept.
    #[tokio::test]
    async fn test_double_spend_word_releases_no_input() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("test-wallet", "02test_key").await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage
            .find_or_insert_user("02user_identity_key")
            .await
            .unwrap();
        let user_id = user.user_id;
        let now = Utc::now();
        let basket = storage
            .find_or_create_default_basket(user_id)
            .await
            .unwrap();
        let locking_script =
            hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap();

        // --- Create source transaction 1 (will be input 1) ---
        let source_txid1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let source_raw_tx1 = hex::decode(
            "01000000010000000000000000000000000000000000000000000000000000000000000000\
             ffffffff0704ffff001d0104ffffffff\
             0100f2052a0100000043410496b538e853519c726a2c91e61ec11600ae1390813a627c66\
             fb8be7947be63c52da7589379515d4e0a604f8141781e62294721166bf621e73a82cbf23\
             42c858eeac00000000",
        )
        .unwrap();
        let r1 = sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) VALUES (?, 'completed', 'source_ref1', 0, 50000, 1, 0, 'Source tx 1', ?, ?, ?, ?)",
        )
        .bind(user_id).bind(source_txid1).bind(&source_raw_tx1).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();
        let source_tx_id1 = r1.last_insert_rowid();

        let r_out1 = sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, locking_script, txid, type, spendable, change, derivation_prefix, derivation_suffix, provided_by, purpose, output_description, created_at, updated_at) VALUES (?, ?, ?, 0, 50000, ?, ?, 'P2PKH', 0, 1, 'prefix1', 'suffix1', 'storage', 'change', 'source output 1', ?, ?)",
        )
        .bind(user_id).bind(source_tx_id1).bind(basket.basket_id).bind(&locking_script)
        .bind(source_txid1).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();
        let output_id1 = r_out1.last_insert_rowid();

        // --- Create source transaction 2 (will be input 2) ---
        let source_txid2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let r2 = sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) VALUES (?, 'completed', 'source_ref2', 0, 30000, 1, 0, 'Source tx 2', ?, ?, ?, ?)",
        )
        .bind(user_id).bind(source_txid2).bind(&source_raw_tx1).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();
        let source_tx_id2 = r2.last_insert_rowid();

        let r_out2 = sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, locking_script, txid, type, spendable, change, derivation_prefix, derivation_suffix, provided_by, purpose, output_description, created_at, updated_at) VALUES (?, ?, ?, 0, 30000, ?, ?, 'P2PKH', 0, 1, 'prefix2', 'suffix2', 'storage', 'change', 'source output 2', ?, ?)",
        )
        .bind(user_id).bind(source_tx_id2).bind(basket.basket_id).bind(&locking_script)
        .bind(source_txid2).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();
        let output_id2 = r_out2.last_insert_rowid();

        // --- Create the spending transaction ---
        let spending_txid = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        let spending_raw_tx = create_raw_transaction(&[&locking_script]);
        let r_spend = sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) VALUES (?, 'sending', 'spend_ref', 1, 80000, 1, 0, 'Spending tx', ?, ?, ?, ?)",
        )
        .bind(user_id).bind(spending_txid).bind(&spending_raw_tx).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();
        let spending_tx_id = r_spend.last_insert_rowid();

        // Mark both source outputs as spent by the spending transaction
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(spending_tx_id)
            .bind(output_id1)
            .execute(storage.writer())
            .await
            .unwrap();
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(spending_tx_id)
            .bind(output_id2)
            .execute(storage.writer())
            .await
            .unwrap();

        // Create a change output for the spending transaction
        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, locking_script, txid, type, spendable, change, derivation_prefix, derivation_suffix, provided_by, purpose, output_description, created_at, updated_at) VALUES (?, ?, ?, 0, 79000, ?, ?, 'P2PKH', 1, 1, 'prefix_c', 'suffix_c', 'storage', 'change', 'change output', ?, ?)",
        )
        .bind(user_id).bind(spending_tx_id).bind(basket.basket_id).bind(&locking_script)
        .bind(spending_txid).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();

        // Create proven_tx_req for the spending transaction
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, raw_tx, status, attempts, history, notify, created_at, updated_at) VALUES (?, ?, 'unprocessed', 0, '{}', '{}', ?, ?)",
        )
        .bind(spending_txid).bind(&spending_raw_tx).bind(now).bind(now)
        .execute(storage.writer()).await.unwrap();

        // --- Configure mock services ---
        // is_utxo Sequence: first call returns true, second returns false.
        // This simulates: input 1 is still a UTXO, input 2 was consumed by competitor.
        let mock = MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "MockProvider".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: "no_match".to_string(),
                    status: "unknown".to_string(),
                    depth: None,
                    ..Default::default()
                }],
            }))
            .is_utxo_response(MockResponse::Sequence(vec![
                MockResponse::Success(true),
                MockResponse::Success(false),
            ]))
            .build();
        let mock = Arc::new(mock);
        storage.set_services(mock.clone());

        // --- Act: a double-spend word ---
        let outcome = BroadcastOutcome::DoubleSpend {
            competing_txs: vec!["competing_xyz".to_string()],
            details: vec!["double spend detected".to_string()],
        };
        after_broadcast(&storage, spending_txid, &outcome)
            .await
            .unwrap();

        assert_eq!(mock.call_count("is_utxo"), 0, "no input is asked about");
        for output_id in [output_id1, output_id2] {
            let row = sqlx::query("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
                .bind(output_id)
                .fetch_one(storage.pool())
                .await
                .unwrap();
            assert!(!row.get::<bool, _>("spendable"), "the input stays locked");
            assert_eq!(row.get::<Option<i64>, _>("spent_by"), Some(spending_tx_id));
        }
        let own =
            sqlx::query("SELECT spendable FROM outputs WHERE transaction_id = ? AND txid = ?")
                .bind(spending_tx_id)
                .bind(spending_txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(own.get::<bool, _>("spendable"), "the change is kept");
        let (tx_status, req_status): (String, String) = sqlx::query_as(
            "SELECT t.status, r.status FROM transactions t JOIN proven_tx_reqs r ON r.txid = t.txid WHERE t.transaction_id = ?",
        )
        .bind(spending_tx_id)
        .fetch_one(storage.pool())
        .await
        .unwrap();
        assert_eq!(
            (tx_status.as_str(), req_status.as_str()),
            ("sending", "unsent")
        );
    }

    /// Success outcome should NOT trigger reconciliation — it's already success.
    #[tokio::test]
    async fn test_reconciliation_does_not_affect_success() {
        let (storage, txid, transaction_id) = setup_processed_transaction().await;

        // No mock services needed — reconciliation should not be called for Success

        after_broadcast(&storage, &txid, &BroadcastOutcome::Success)
            .await
            .unwrap();

        // Success path: tx→'unproven'
        let tx_row = sqlx::query("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            tx_row.get::<String, _>("status"),
            "unproven",
            "Success should go straight to 'unproven', not trigger reconciliation"
        );
    }

    // =========================================================================
    // OrphanMempool classification and handling tests
    // =========================================================================

    /// ARC returns orphan_mempool=true, double_spend=false → OrphanMempool outcome.
    #[test]
    fn test_classify_orphan_mempool_from_arc() {
        let results = vec![PostBeefResult {
            name: "arc".to_string(),
            status: "error".to_string(),
            txid_results: vec![PostTxResultForTxid {
                txid: "abc123".to_string(),
                status: "error".to_string(),
                double_spend: false,
                orphan_mempool: true,
                competing_txs: None,
                data: Some("orphan mempool: parent not found".to_string()),
                service_error: false,
                block_hash: None,
                block_height: None,
                notes: vec![],
            }],
            error: None,
            notes: vec![],
        }];
        let outcome = classify_broadcast_results(&results);
        assert!(matches!(outcome, BroadcastOutcome::OrphanMempool { .. }));
    }

    /// double_spend=true and orphan_mempool=false → DoubleSpend outcome.
    #[test]
    fn test_classify_real_double_spend_not_orphan() {
        let results = vec![PostBeefResult {
            name: "arc".to_string(),
            status: "error".to_string(),
            txid_results: vec![PostTxResultForTxid {
                txid: "abc123".to_string(),
                status: "error".to_string(),
                double_spend: true,
                orphan_mempool: false,
                competing_txs: Some(vec!["competing_txid_1".to_string()]),
                data: Some("double spend".to_string()),
                service_error: false,
                block_hash: None,
                block_height: None,
                notes: vec![],
            }],
            error: None,
            notes: vec![],
        }];
        let outcome = classify_broadcast_results(&results);
        assert!(matches!(outcome, BroadcastOutcome::DoubleSpend { .. }));
    }

    /// Multiple results: one orphan_mempool, one double_spend → DoubleSpend wins.
    #[test]
    fn test_classify_double_spend_overrides_orphan() {
        let results = vec![
            PostBeefResult {
                name: "arc1".to_string(),
                status: "error".to_string(),
                txid_results: vec![PostTxResultForTxid {
                    txid: "abc123".to_string(),
                    status: "error".to_string(),
                    double_spend: false,
                    orphan_mempool: true,
                    competing_txs: None,
                    data: Some("orphan mempool".to_string()),
                    service_error: false,
                    block_hash: None,
                    block_height: None,
                    notes: vec![],
                }],
                error: None,
                notes: vec![],
            },
            PostBeefResult {
                name: "arc2".to_string(),
                status: "error".to_string(),
                txid_results: vec![PostTxResultForTxid {
                    txid: "abc123".to_string(),
                    status: "error".to_string(),
                    double_spend: true,
                    orphan_mempool: false,
                    competing_txs: Some(vec!["competing_txid_1".to_string()]),
                    data: Some("double spend".to_string()),
                    service_error: false,
                    block_hash: None,
                    block_height: None,
                    notes: vec![],
                }],
                error: None,
                notes: vec![],
            },
        ];
        let outcome = classify_broadcast_results(&results);
        assert!(
            matches!(outcome, BroadcastOutcome::DoubleSpend { .. }),
            "DoubleSpend should take priority over OrphanMempool"
        );
    }

    /// Multiple results: one orphan_mempool, one success → Success wins.
    #[test]
    fn test_classify_success_overrides_orphan() {
        let results = vec![
            PostBeefResult {
                name: "arc1".to_string(),
                status: "error".to_string(),
                txid_results: vec![PostTxResultForTxid {
                    txid: "abc123".to_string(),
                    status: "error".to_string(),
                    double_spend: false,
                    orphan_mempool: true,
                    competing_txs: None,
                    data: Some("orphan mempool".to_string()),
                    service_error: false,
                    block_hash: None,
                    block_height: None,
                    notes: vec![],
                }],
                error: None,
                notes: vec![],
            },
            make_success_result("arc2"),
        ];
        let outcome = classify_broadcast_results(&results);
        assert!(
            outcome.is_success(),
            "Success should take priority over OrphanMempool"
        );
    }

    /// OrphanMempool is classified as transient (should be retried).
    #[test]
    fn test_orphan_mempool_is_transient() {
        let outcome = BroadcastOutcome::OrphanMempool { details: vec![] };
        assert!(
            outcome.is_transient(),
            "OrphanMempool should be transient (eligible for retry)"
        );
    }

    /// OrphanMempool error_message returns a non-empty string with relevant info.
    #[test]
    fn test_orphan_mempool_error_message() {
        let outcome = BroadcastOutcome::OrphanMempool {
            details: vec!["test".to_string()],
        };
        let msg = outcome.error_message("abc123");
        assert!(
            msg.is_some(),
            "OrphanMempool should produce an error message"
        );
        let msg = msg.unwrap();
        assert!(!msg.is_empty(), "Error message should not be empty");
        assert!(
            msg.contains("orphan"),
            "Error message should mention orphan: got '{}'",
            msg
        );
        assert!(
            msg.contains("abc123"),
            "Error message should contain the txid: got '{}'",
            msg
        );
        assert!(
            msg.contains("test"),
            "Error message should contain the detail text: got '{}'",
            msg
        );
    }

    /// The wallet never makes a transaction no merkle path can complete
    /// (BRC-237): a signed transaction of exactly 64 bytes is refused by
    /// name on the write `createAction` and `signAction` share, before any
    /// row of it is read or written. One byte longer goes on to the
    /// write's own checks.
    #[tokio::test]
    async fn a_signed_transaction_of_exactly_64_bytes_is_refused_by_name() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("sixty-four", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage.find_or_insert_user(&"02".repeat(33)).await.unwrap();
        let answer = |len: usize| {
            let raw = crate::proof_leaf::tx_of_len(len, 0x67);
            let args = StorageProcessActionArgs {
                is_new_tx: true,
                is_send_with: false,
                is_no_send: false,
                is_delayed: false,
                reference: Some("no-such-action".to_string()),
                txid: Some(crate::proof_leaf::txid_of(&raw)),
                raw_tx: Some(raw),
                send_with: vec![],
            };
            let storage = storage.clone();
            async move { process_action_internal(&storage, user.user_id, args).await }
        };
        match answer(64).await {
            Err(Error::TransactionRefused(text)) => assert_eq!(text, SIXTY_FOUR_BYTE_ACTION),
            other => panic!("expected the refusal by name, got {other:?}"),
        }
        assert!(
            matches!(answer(65).await, Err(Error::NotFound { .. })),
            "65 bytes reaches the write's own checks"
        );
    }
}
