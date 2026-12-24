//! A refuted proof row beside a `failed` row of its txid, in the status
//! review's pass: 0.13.10's table of the same name on this line. The proof
//! is linked by a `completed` request, or by the row itself beside a request
//! no task asks or none.
//!
//! In every cell the row stays `failed`, its output closed and its input
//! where it was. The request of the wallet's own outgoing row reads
//! `unfail`, the unfail task's to ask a provider about, unless it reads
//! `doubleSpend`, an input is still spent by the row, or an input is spent by
//! another action the store holds that is not `failed`. Then nothing is
//! asked here: `invalid` beside a `completed` request, else its own word, or
//! none; a received row's the same. Another user's coin at the same outpoint
//! is left in every cell.
//!
//! 0.13.10 recovers the row on the refuted proof itself, where this line
//! waits for a provider's word (`tests/refuted_failed_row_ask_tests.rs`).
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_rs::transaction::MerklePath;
use bsv_rs::wallet::{AbortActionArgs, ListOutputsArgs};
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, LostProofReask, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    BroadcastStatus, GetMerklePathResult, GetStatusForTxidsResult, TxStatusDetail,
};
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::StorageSqlx;

mod proof_fixture;

use proof_fixture::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// A `completed` request links the proof row (check 3's kind).
    Check3,
    /// The row links the proof row; its request reads `invalid`.
    Linked,
    /// The row links the proof row; its request reads `doubleSpend`.
    LinkedDoubleSpend,
    /// The row links the proof row; the txid holds no request.
    LinkedNoRequest,
    /// The same, the proof removed by `demote_stale_proof`, as the reorg
    /// path and a bundle's read do, ahead of the first review.
    DemotedNoRequest,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Row {
    /// An outgoing row whose input the failure released.
    Released,
    /// An outgoing row whose input is still spent by it.
    Locked,
    /// An outgoing row whose released input an `unsigned` action has taken.
    Taken,
    /// The same, the action with no txid yet.
    TakenNoTxid,
    /// The same, the action `completed` on a proof this store checked.
    TakenProven,
    /// The same, the coin's row naming no txid: its transaction's row does.
    TakenCoinWithoutTxid,
    /// The same, the coin's row naming its txid in upper case.
    TakenCoinUpperCase,
    /// The same, the action itself `failed`.
    TakenFailed,
    /// A received row, a coin of its user's free at its input outpoint.
    Received,
    /// An outgoing row with a released input whose bytes do not parse.
    NoBytes,
    /// An outgoing row with a released input whose bytes are another
    /// transaction's.
    OtherBytes,
    /// An outgoing row with a released input; another user of the store
    /// holds a free output row at the same outpoint.
    TwoUsers,
    /// The same, the outgoing row's input still spent by it.
    TwoUsersLocked,
}

const ROWS: [Row; 13] = [
    Row::Released,
    Row::Locked,
    Row::Taken,
    Row::TakenNoTxid,
    Row::TakenProven,
    Row::TakenCoinWithoutTxid,
    Row::TakenCoinUpperCase,
    Row::TakenFailed,
    Row::Received,
    Row::NoBytes,
    Row::OtherBytes,
    Row::TwoUsers,
    Row::TwoUsersLocked,
];

/// The outpoint `n`'s bytes spend.
fn input_of(n: u8) -> (String, u32) {
    let (_, raw, _, _) = mined(n);
    let tx = bsv_rs::transaction::Transaction::from_binary(&raw).unwrap();
    let i = &tx.inputs()[0];
    (i.source_txid.unwrap().to_string(), i.source_output_index)
}

/// The other action that has taken the input, as `row` names it (`n`, its
/// own transaction, spends the same outpoint).
async fn taker(w: &StorageSqlx, row: Row, n: u8) -> i64 {
    let (txid, raw, _, _) = mined(n);
    let raw = hex::encode(raw);
    let (status, txid, proof) = match row {
        Row::TakenNoTxid => ("unsigned", "NULL".to_string(), None),
        Row::TakenProven => (
            "completed",
            format!("'{txid}'"),
            Some(checked_proof_row(w, n).await),
        ),
        Row::TakenFailed => ("failed", format!("'{txid}'"), None),
        _ => ("unsigned", format!("'{txid}'"), None),
    };
    let link = proof.map_or("NULL".to_string(), |p| p.to_string());
    if proof.is_some() {
        proof_request(w, n, "completed", proof).await;
    }
    exec(w, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,proven_tx_id,created_at,updated_at) VALUES (1,'{status}','other',1,-1,1,0,'other',{txid},X'{raw}',{link},{NOW},{NOW})")).await
}

/// W, with a refuting tracker, holding `n` `failed` as `row`, beside its
/// proof row (no record) as `kind`. Returns W, the headers, the failed
/// row's id, the input coin's id and the other user's coin's id.
async fn shape(
    kind: Kind,
    row: Row,
    n: u8,
) -> (
    Arc<StorageSqlx>,
    Arc<Headers>,
    i64,
    Option<i64>,
    Option<i64>,
) {
    let headers = Arc::new(Headers::default());
    let w = w_store(Tracker::Refutes, &headers).await;
    let (txid, raw, _, _) = mined(n);
    let outgoing = i64::from(row != Row::Received);
    let stored = match row {
        Row::NoBytes => vec![0xff, 0xff],
        Row::OtherBytes => mined(n + 100).1,
        _ => raw.clone(),
    };
    let t = exec(&w, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES (1,'failed','wf',{outgoing},-1000,1,0,'pay','{txid}',X'{}',{NOW},{NOW})", hex::encode(&stored))).await;
    // Its own output, as the failure left it.
    exec(&w, &format!("INSERT INTO outputs (user_id,transaction_id,spendable,change,vout,satoshis,provided_by,purpose,type,txid,script_length,script_offset,locking_script,created_at,updated_at) VALUES (1,{t},0,1,0,1000,'storage','change','P2PKH','{txid}',1,0,X'51',{NOW},{NOW})")).await;
    let mut other_user_coin = None;
    let coin = {
        let (src, vout) = input_of(n);
        let s = exec(&w, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,created_at,updated_at) VALUES (1,'completed','src',0,2000,1,0,'in','{src}',{NOW},{NOW})")).await;
        let (spendable, spent_by) = match row {
            Row::Released | Row::Received | Row::NoBytes | Row::OtherBytes | Row::TwoUsers => {
                ("1", "NULL".to_string())
            }
            Row::Locked | Row::TwoUsersLocked => ("0", t.to_string()),
            Row::Taken
            | Row::TakenNoTxid
            | Row::TakenProven
            | Row::TakenCoinWithoutTxid
            | Row::TakenCoinUpperCase
            | Row::TakenFailed => ("0", taker(&w, row, n + 100).await.to_string()),
        };
        if matches!(row, Row::TwoUsers | Row::TwoUsersLocked) {
            let (bob, _) = w.find_or_insert_user(BOB).await.unwrap();
            let b = bob.user_id;
            let bs = exec(&w, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,created_at,updated_at) VALUES ({b},'completed','bsrc',0,2000,1,0,'in','{src}',{NOW},{NOW})")).await;
            other_user_coin = Some(exec(&w, &format!("INSERT INTO outputs (user_id,transaction_id,spendable,change,vout,satoshis,provided_by,purpose,type,txid,script_length,script_offset,locking_script,created_at,updated_at) VALUES ({b},{bs},1,1,{vout},2000,'storage','change','P2PKH','{src}',1,0,X'51',{NOW},{NOW})")).await);
        }
        let named = match row {
            Row::TakenCoinWithoutTxid => "NULL".to_string(),
            Row::TakenCoinUpperCase => format!("'{}'", src.to_uppercase()),
            _ => format!("'{src}'"),
        };
        Some(exec(&w, &format!("INSERT INTO outputs (user_id,transaction_id,spendable,spent_by,change,vout,satoshis,provided_by,purpose,type,txid,script_length,script_offset,locking_script,created_at,updated_at) VALUES (1,{s},{spendable},{spent_by},1,{vout},2000,'storage','change','P2PKH',{named},1,0,X'51',{NOW},{NOW})")).await)
    };
    let p = proof_row(&w, n, OLD).await;
    match kind {
        Kind::Check3 => proof_request(&w, n, "completed", Some(p)).await,
        Kind::Linked => proof_request(&w, n, "invalid", None).await,
        Kind::LinkedDoubleSpend => proof_request(&w, n, "doubleSpend", None).await,
        Kind::LinkedNoRequest | Kind::DemotedNoRequest => {}
    }
    exec(
        &w,
        &format!("UPDATE transactions SET proven_tx_id = {p} WHERE transaction_id = {t}"),
    )
    .await;
    (w, headers, t, coin, other_user_coin)
}

/// An output row as `spendable <0|1> spent_by <none|it|other>`.
async fn coin_state(w: &StorageSqlx, c: i64, t: i64) -> String {
    let (sp, by): (i64, Option<i64>) =
        ::sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
            .bind(c)
            .fetch_one(w.pool())
            .await
            .unwrap();
    let by = match by {
        None => "none".to_string(),
        Some(b) if b == t => "it".to_string(),
        Some(_) => "other".to_string(),
    };
    format!("spendable {sp} spent_by {by}")
}

/// The failed row, its own output, the input coin and the request.
async fn state(w: &StorageSqlx, t: i64, coin: Option<i64>) -> String {
    let (status, link): (String, Option<i64>) =
        ::sqlx::query_as("SELECT status, proven_tx_id FROM transactions WHERE transaction_id = ?")
            .bind(t)
            .fetch_one(w.pool())
            .await
            .unwrap();
    let own: i64 = ::sqlx::query_scalar("SELECT spendable FROM outputs WHERE transaction_id = ?")
        .bind(t)
        .fetch_one(w.pool())
        .await
        .unwrap();
    let coin = match coin {
        None => "none".to_string(),
        Some(c) => coin_state(w, c, t).await,
    };
    let req: Option<String> = ::sqlx::query_scalar(
        "SELECT r.status FROM proven_tx_reqs r JOIN transactions t ON t.txid = r.txid WHERE t.transaction_id = ?",
    )
    .bind(t)
    .fetch_optional(w.pool())
    .await
    .unwrap();
    let req = req.unwrap_or_else(|| "none".to_string());
    format!(
        "row {status}:{} | own output spendable {own} | input {coin} | req {req}",
        if link.is_some() { "linked" } else { "-" }
    )
}

/// The rule's answer for one cell: the row, its own output, its input and
/// the request after the pass.
fn expected(kind: Kind, row: Row) -> String {
    let taken = matches!(
        row,
        Row::Taken
            | Row::TakenNoTxid
            | Row::TakenProven
            | Row::TakenCoinWithoutTxid
            | Row::TakenCoinUpperCase
    );
    let locked = matches!(row, Row::Locked | Row::TwoUsersLocked);
    let input = if locked {
        "spendable 0 spent_by it"
    } else if taken || row == Row::TakenFailed {
        "spendable 0 spent_by other"
    } else {
        "spendable 1 spent_by none"
    };
    let asked = !taken && !locked && row != Row::Received;
    let req = match kind {
        Kind::LinkedDoubleSpend => "doubleSpend",
        _ if asked => "unfail",
        Kind::Check3 | Kind::Linked => "invalid",
        Kind::LinkedNoRequest | Kind::DemotedNoRequest => "none",
    };
    format!("row failed:- | own output spendable 0 | input {input} | req {req}")
}

#[tokio::test]
async fn a_refuted_proof_leaves_the_row_failed_and_asks_of_a_released_one() {
    let mut n = 0u8;
    let mut wrong = Vec::new();
    for kind in [
        Kind::Check3,
        Kind::Linked,
        Kind::LinkedDoubleSpend,
        Kind::LinkedNoRequest,
    ] {
        for row in ROWS {
            n += 1;
            let (w, headers, t, coin, other_user_coin) = shape(kind, row, n).await;
            let start = state(&w, t, coin).await;
            // A second pass reads no header and moves nothing.
            for pass in 1..=2 {
                MonitorStorage::review_status(&*w).await.unwrap();
                let after = state(&w, t, coin).await;
                println!("TABLE {kind:?} {row:?} pass {pass}: {start} => {after}");
                let want = expected(kind, row);
                if after != want {
                    wrong.push(format!("{kind:?} {row:?}: got {after}, want {want}"));
                }
            }
            if let Some(c) = other_user_coin {
                let other = coin_state(&w, c, t).await;
                if other != "spendable 1 spent_by none" {
                    wrong.push(format!(
                        "{kind:?} {row:?}: the other user's coin reads {other}"
                    ));
                }
            }
            if headers.reads() != 1 || proof_state(&w, n).await != "proof rows 0 record none" {
                wrong.push(format!(
                    "{kind:?} {row:?}: {} header reads, {}",
                    headers.reads(),
                    proof_state(&w, n).await
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "cells off the rule:\n{}",
        wrong.join("\n")
    );
}

/// `n` `failed` as `row` beside its refuted proof as `kind`, and another
/// user's row of the txid, `outgoing` or received, at `word`: the review
/// leaves that row live beside a request that asks for the proof, its next
/// pass moves nothing, and a proof the headers carry completes it. One still
/// to be sent (`sending`, no take on record) is beside a request to send,
/// which asks for the proof once the network is heard to hold it.
async fn a_live_row_is_asked_for(kind: Kind, row_kind: Row, word: &str, outgoing: i64, n: u8) {
    let cell = format!("{kind:?} {row_kind:?} live {word} outgoing {outgoing}");
    let (w, headers, _, _, _) = shape(kind, row_kind, n).await;
    let (txid, raw, _, _) = mined(n);
    let hashes = row_kind != Row::OtherBytes;
    let bytes = hex::encode(if hashes { raw } else { mined(n + 100).1 });
    let (bob, _) = w.find_or_insert_user(BOB).await.unwrap();
    let b = bob.user_id;
    let live = exec(&w, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES ({b},'{word}','live',{outgoing},1000,1,0,'live','{txid}',X'{bytes}',{NOW},{NOW})")).await;
    exec(&w, &format!("INSERT INTO outputs (user_id,transaction_id,spendable,change,vout,satoshis,provided_by,purpose,type,txid,script_length,script_offset,locking_script,created_at,updated_at) VALUES ({b},{live},1,1,0,1000,'storage','change','P2PKH','{txid}',1,0,X'51',{NOW},{NOW})")).await;
    for table in ["proven_txs", "proven_tx_reqs"] {
        exec(
            &w,
            &format!("UPDATE {table} SET raw_tx = X'{bytes}' WHERE txid = '{txid}'"),
        )
        .await;
    }
    // A row that read `completed` has lost its proof.
    let left = if word == "completed" {
        "unproven"
    } else {
        word
    };
    let to_send = word == "sending";
    let asks = if to_send { "unsent" } else { "unmined" };
    for pass in 1..=2 {
        MonitorStorage::review_status(&*w).await.unwrap();
        assert_eq!(
            view(&w, n).await,
            format!("wf:failed:- live:{left}:- | req {asks} | checked 0"),
            "{cell} pass {pass}"
        );
    }
    assert_eq!(
        history(&w, n).await.contains("noHeldBytesHashToTxid"),
        !hashes,
        "{cell}"
    );

    headers.carry(n);
    w.set_services(Arc::new(chain_holds(n)));
    if to_send {
        w.mark_transaction_seen_on_network(&txid).await.unwrap();
    }
    w.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(row(&w, "live").await, "completed:linked", "{cell}");
    let open = count(
        &w,
        &format!("SELECT spendable FROM outputs WHERE transaction_id = {live}"),
    )
    .await;
    assert_eq!(open, 1, "{cell}");
}

/// Another user's live row of the txid keeps the request that asks for its
/// proof when no copy the store holds hashes to the txid: received or
/// outgoing, linked by a `completed` request, beside an `invalid` one or
/// beside none.
#[tokio::test]
async fn a_live_row_keeps_its_request_where_no_held_copy_hashes_to_the_txid() {
    let mut n = 60u8;
    for kind in [Kind::Check3, Kind::Linked, Kind::LinkedNoRequest] {
        for outgoing in [0, 1] {
            n += 1;
            a_live_row_is_asked_for(kind, Row::OtherBytes, "unproven", outgoing, n).await;
        }
    }
}

/// The same beside an `invalid` request where the stored bytes hash to the
/// txid, at every word a live row holds, the wallet's own `failed` row
/// released or still holding its input.
#[tokio::test]
async fn a_live_row_brings_an_invalid_request_back_to_asking() {
    let mut n = 70u8;
    for row_kind in [Row::Released, Row::Locked] {
        for word in ["unproven", "sending", "completed"] {
            for outgoing in [0, 1] {
                n += 1;
                a_live_row_is_asked_for(Kind::Linked, row_kind, word, outgoing, n).await;
            }
        }
    }
}

/// Providers that answer and know nothing of `n`.
fn chain_knows_nothing_of(n: u8) -> MockWalletServices {
    MockWalletServices::builder()
        .post_beef_service_unavailable()
        .is_utxo_response(MockResponse::Success(false))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "status".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: mined(n).0,
                status: "unknown".to_string(),
                ..Default::default()
            }],
        }))
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("path".to_string()),
            merkle_path: None,
            header: None,
            error: None,
            notes: vec![],
        }))
        .build()
}

/// How many times the monitor's passes run ahead of an abort.
const PASSES: usize = 3;

/// One cell of the never-broadcast table: `n`'s refuted proof as `kind`,
/// beside an action of the same txid at `word`, never broadcast, that holds
/// its user's coin of 2000.
#[derive(Clone, Copy, Debug)]
struct Never {
    kind: Kind,
    /// The wallet's own `failed` row of the txid, or none.
    failed: Option<Row>,
    /// The action links the refuted proof itself.
    links: bool,
    /// The action is of the user whose row is `failed`, else another's.
    one_user: bool,
    word: &'static str,
}

/// The cell `c` on a store of its own: the store, its services, the action's
/// user, its row and the coin it holds.
async fn never_broadcast(
    c: Never,
    n: u8,
) -> (Arc<StorageSqlx>, Arc<MockWalletServices>, AuthId, i64, i64) {
    let (w, _, t, own, _) = shape(c.kind, c.failed.unwrap_or(Row::Released), n).await;
    let (txid, raw, _, _) = mined(n);
    let (src, vout) = input_of(n);
    let raw = hex::encode(raw);
    let identity = if c.one_user { ALICE } else { BOB };
    let (user, _) = w.find_or_insert_user(identity).await.unwrap();
    let u = user.user_id;
    let basket = w.find_or_create_default_basket(u).await.unwrap().basket_id;
    let word = c.word;
    let action = exec(&w, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES ({u},'{word}','action',1,-1000,1,0,'pay','{txid}',X'{raw}',{NOW},{NOW})")).await;
    let coin = if c.one_user {
        let own = own.unwrap();
        exec(&w, &format!("UPDATE outputs SET basket_id = {basket}, spendable = 0, spent_by = {action} WHERE output_id = {own}")).await;
        own
    } else {
        let source = exec(&w, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,created_at,updated_at) VALUES ({u},'completed','bsrc',0,2000,1,0,'in','{src}',{NOW},{NOW})")).await;
        exec(&w, &format!("INSERT INTO outputs (user_id,transaction_id,basket_id,spendable,spent_by,change,vout,satoshis,provided_by,purpose,type,txid,script_length,script_offset,locking_script,created_at,updated_at) VALUES ({u},{source},{basket},0,{action},1,{vout},2000,'storage','change','P2PKH','{src}',1,0,X'51',{NOW},{NOW})")).await
    };
    exec(&w, &format!("INSERT INTO outputs (user_id,transaction_id,basket_id,spendable,change,vout,satoshis,provided_by,purpose,type,txid,script_length,script_offset,locking_script,created_at,updated_at) VALUES ({u},{action},{basket},1,1,0,1000,'storage','change','P2PKH','{txid}',1,0,X'51',{NOW},{NOW})")).await;
    if c.links {
        exec(&w, &format!("UPDATE transactions SET proven_tx_id = (SELECT proven_tx_id FROM proven_txs WHERE txid = '{txid}') WHERE transaction_id = {action}")).await;
    }
    if c.failed.is_none() {
        for table in ["outputs", "transactions"] {
            exec(
                &w,
                &format!("DELETE FROM {table} WHERE transaction_id = {t}"),
            )
            .await;
        }
    }
    let services = Arc::new(chain_knows_nothing_of(n));
    w.set_services(services.clone());
    (w, services, AuthId::with_user_id(identity, u), action, coin)
}

/// The cell through [`PASSES`] rounds of the status review with the proof,
/// send, unfail and locked-input passes between: after each the action reads
/// its own word with no link, holds its coin, and no request asks for the
/// proof; then the abort is honoured, the user counts the coin again and
/// nothing of the action, one more round moves none of it, and nothing was
/// posted. Returns what is off.
async fn a_never_broadcast_row_is_let_go(c: Never, n: u8) -> Vec<String> {
    let (w, services, auth, action, coin) = never_broadcast(c, n).await;
    let (txid, _, _, _) = mined(n);
    let mut wrong = Vec::new();
    if c.kind == Kind::DemotedNoRequest {
        assert!(w.demote_stale_proof(&txid).await.unwrap());
        // Only the unfail task's question makes a request here.
        let after = view(&w, n).await;
        let want = if c.failed == Some(Row::Released) {
            "req unfail"
        } else {
            "req none"
        };
        if !after.contains(want) {
            wrong.push(format!("the demotion, want {want}: {after}"));
        }
    }
    for pass in 1..=PASSES {
        a_round_of_passes(&w, &txid).await;
        let after = view(&w, n).await;
        println!("NEVER {c:?} pass {pass}: {after}");
        if !after.contains(&format!("action:{}:-", c.word)) {
            wrong.push(format!("pass {pass}, the action's own word: {after}"));
        }
        if after.contains("req unmined") {
            wrong.push(format!("pass {pass}, the request asks: {after}"));
        }
        let held = coin_state(&w, coin, action).await;
        if held != "spendable 0 spent_by it" {
            wrong.push(format!("pass {pass}, the input: {held}"));
        }
    }
    let abort = AbortActionArgs {
        reference: "action".to_string(),
    };
    if let Err(e) = w.abort_action(&auth, abort).await {
        wrong.push(format!("the abort: {e}"));
    }
    for when in ["after the abort", "a round later"] {
        let held = coin_state(&w, coin, action).await;
        if held != "spendable 1 spent_by none" {
            wrong.push(format!("{when}, the input: {held}"));
        }
        let listed = listed(&w, &auth).await;
        if listed != [2000] {
            wrong.push(format!("{when}, listOutputs: {listed:?}"));
        }
        a_round_of_passes(&w, &txid).await;
    }
    let posts = services.call_count("post_beef");
    if posts != 0 {
        wrong.push(format!("{posts} posts"));
    }
    wrong.into_iter().map(|e| format!("{c:?}: {e}")).collect()
}

/// The monitor's passes once, the status review first, with the hour an
/// ended request waits for its next check gone by.
async fn a_round_of_passes(w: &StorageSqlx, txid: &str) {
    MonitorStorage::review_status(w).await.unwrap();
    w.synchronize_transaction_statuses().await.unwrap();
    w.send_waiting_transactions(std::time::Duration::ZERO)
        .await
        .unwrap();
    exec(
        w,
        &format!("UPDATE proven_tx_reqs SET updated_at = {OLD} WHERE txid = '{txid}'"),
    )
    .await;
    w.un_fail().await.unwrap();
    let services = w.get_services().unwrap();
    w.recheck_locked_inputs(services.as_ref(), 50, true)
        .await
        .unwrap();
}

/// The satoshis of `auth`'s listed outputs.
async fn listed(w: &StorageSqlx, auth: &AuthId) -> Vec<u64> {
    let listed = w
        .list_outputs(
            auth,
            ListOutputsArgs {
                basket: "default".to_string(),
                tags: None,
                tag_query_mode: None,
                include: None,
                include_custom_instructions: None,
                include_tags: None,
                include_labels: None,
                limit: None,
                offset: None,
                seek_permission: None,
            },
        )
        .await
        .unwrap();
    listed.outputs.iter().map(|o| o.satoshis).collect()
}

/// `kind` by the `failed` row (released, still holding its input, none), by
/// one user or two, by the four words no broadcaster was given. One user has
/// no cell where the `failed` row holds the coin the action holds.
async fn never_broadcast_rows_are_let_go(kind: Kind, links: bool, mut n: u8) {
    let mut wrong = Vec::new();
    let mut cells = 0;
    for (failed, one_user) in [
        (Some(Row::Released), false),
        (Some(Row::Locked), false),
        (None, false),
        (Some(Row::Released), true),
        (None, true),
    ] {
        for word in ["nosend", "unsigned", "unprocessed", "nonfinal"] {
            n += 1;
            let c = Never {
                kind,
                failed,
                // With no request and no `failed` row a proof is a candidate
                // by the action's link alone.
                links: links || (failed.is_none() && kind == Kind::LinkedNoRequest),
                one_user,
                word,
            };
            let off = a_never_broadcast_row_is_let_go(c, n).await;
            cells += usize::from(!off.is_empty());
            wrong.extend(off);
        }
    }
    assert!(
        wrong.is_empty(),
        "{cells} of 20 cells off the rule:\n{}",
        wrong.join("\n")
    );
}

#[tokio::test]
async fn a_never_broadcast_row_is_let_go_beside_a_completed_request() {
    never_broadcast_rows_are_let_go(Kind::Check3, false, 110).await;
}

#[tokio::test]
async fn a_never_broadcast_row_is_let_go_beside_an_invalid_request() {
    never_broadcast_rows_are_let_go(Kind::Linked, false, 130).await;
}

#[tokio::test]
async fn a_never_broadcast_row_is_let_go_beside_no_request() {
    never_broadcast_rows_are_let_go(Kind::LinkedNoRequest, false, 150).await;
}

#[tokio::test]
async fn a_never_broadcast_row_is_let_go_beside_no_request_when_the_store_demotes() {
    never_broadcast_rows_are_let_go(Kind::DemotedNoRequest, false, 170).await;
}

/// The same where the action links the refuted proof itself.
#[tokio::test]
async fn a_never_broadcast_row_that_links_the_proof_is_let_go_beside_a_completed_request() {
    never_broadcast_rows_are_let_go(Kind::Check3, true, 110).await;
}

#[tokio::test]
async fn a_never_broadcast_row_that_links_the_proof_is_let_go_beside_an_invalid_request() {
    never_broadcast_rows_are_let_go(Kind::Linked, true, 130).await;
}

#[tokio::test]
async fn a_never_broadcast_row_that_links_the_proof_is_let_go_beside_no_request() {
    never_broadcast_rows_are_let_go(Kind::LinkedNoRequest, true, 150).await;
}

#[tokio::test]
async fn a_never_broadcast_row_that_links_the_proof_is_let_go_when_the_store_demotes() {
    never_broadcast_rows_are_let_go(Kind::DemotedNoRequest, true, 170).await;
}

/// The transaction whose output `mined`'s spend, the coinbase of block 9.
const PARENT_HEX: &str = "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff0704ffff001d0134ffffffff0100f2052a0100000043410411db93e1dcdb8a016b49840f8c53bc1eb68a382e97b1482ecad7b148a6909a5cb2e0eaddfb84ccf9744464f82e160bfa9b8b64f9d4c03f999b8643f656b412a3ac00000000";

/// The parent's proof on `w`, its root carried by `headers`: a bundle over
/// it can be built.
async fn proven_parent(w: &StorageSqlx, headers: &Headers) {
    const AT: u32 = 9;
    let raw = hex::decode(PARENT_HEX).unwrap();
    let txid = bsv_rs::transaction::Transaction::from_binary(&raw)
        .unwrap()
        .id();
    let id = bsv_rs::Txid::from_hex(&txid).unwrap();
    let path = MerklePath::from_coinbase_txid(id, AT);
    let root = path.compute_root(Some(id)).unwrap().to_string();
    let path = hex::encode(path.to_binary().unwrap());
    exec(w, &format!("INSERT INTO proven_txs (txid,height,idx,block_hash,merkle_root,merkle_path,raw_tx,created_at,updated_at) VALUES ('{txid}',{AT},0,'{h}','{root}',X'{path}',X'{PARENT_HEX}',{NOW},{NOW})", h = "d".repeat(64))).await;
    headers.roots.lock().unwrap().insert((AT, root));
}

/// The posts of `n`, whose row at `word` links a proof the headers do not
/// carry, once that proof is lost: `beside_failed`, another user's row of the
/// txid is `failed`. No broadcaster knows the transaction and each takes it.
/// Returns the posts and what the re-proof answered.
async fn posts_of_a_lost_proof(word: &str, beside_failed: bool, n: u8) -> (usize, ReproveOutcome) {
    let headers = Arc::new(Headers::default());
    let w = w_store(Tracker::Refutes, &headers).await;
    proven_parent(&w, &headers).await;
    if beside_failed {
        let failed = held_at(&w, n, "failed", "failed", NOW).await;
        let (bob, _) = w.find_or_insert_user(BOB).await.unwrap();
        for table in ["transactions", "outputs"] {
            exec(
                &w,
                &format!(
                    "UPDATE {table} SET user_id = {} WHERE transaction_id = {failed}",
                    bob.user_id
                ),
            )
            .await;
        }
    }
    held_at(&w, n, word, "action", NOW).await;
    let p = proof_row(&w, n, OLD).await;
    proof_request(&w, n, "completed", Some(p)).await;
    let (txid, _, _, merkle_root) = mined(n);
    exec(
        &w,
        &format!("UPDATE transactions SET proven_tx_id = {p} WHERE txid = '{txid}'"),
    )
    .await;
    let services = Arc::new(
        MockWalletServices::builder()
            .post_beef_success()
            .broadcaster_statuses(vec![("arc".to_string(), BroadcastStatus::Unknown)])
            .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
                name: Some("path".to_string()),
                merkle_path: None,
                header: None,
                error: None,
                notes: vec![],
            }))
            .build(),
    );
    w.set_services(services.clone());
    let anchor = ProvenTxAnchor {
        txid,
        height: HEIGHT,
        block_hash: "e".repeat(64),
        merkle_root,
    };
    let outcome = reprove_anchor(&*w, services.as_ref(), &anchor).await;
    let posts = services.call_count("post_beef");
    println!(
        "POSTS {word} beside failed {beside_failed}: {posts}, {outcome:?}, {}",
        view(&w, n).await
    );
    (posts, outcome)
}

/// A transaction whose proof is lost is posted once where a row of it is one
/// a broadcaster may have taken, whatever another user's row reads, and never
/// where its rows are `failed` or were never broadcast.
#[tokio::test]
async fn a_lost_proof_posts_only_what_a_broadcaster_may_have_taken() {
    let mut n = 210u8;
    let mut wrong = Vec::new();
    for (word, want) in [
        ("nosend", 0),
        ("unsigned", 0),
        ("unprocessed", 0),
        ("nonfinal", 0),
        ("unproven", 1),
        ("sending", 1),
        ("completed", 1),
    ] {
        for beside_failed in [false, true] {
            n += 1;
            let (posts, outcome) = posts_of_a_lost_proof(word, beside_failed, n).await;
            let answered = match &outcome {
                ReproveOutcome::Demoted {
                    reask: LostProofReask::Announced,
                } => want == 1,
                ReproveOutcome::Demoted {
                    reask: LostProofReask::AnnounceFailed(why),
                } => want == 0 && why.contains("not announced"),
                _ => false,
            };
            if posts != want || !answered {
                wrong.push(format!(
                    "{word} beside failed {beside_failed}: {posts} posts, want {want}; {outcome:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "off the rule:\n{}", wrong.join("\n"));
}
