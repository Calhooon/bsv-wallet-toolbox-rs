//! WHAT A STORE LEARNS LATE OF THE COINS OF ITS STANDING PAYMENTS (#967): a
//! coin that arrives after its spender, a payment whose stored bytes cannot
//! be read, and an abort an earlier version made.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/internalize_payment.rs"]
mod payments;
#[path = "common/standing.rs"]
mod standing;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx};
use standing::*;

/// A payment that stands and spends output 0 of `source`, which the store
/// need not hold: its row, as an input from outside leaves it. Its bytes
/// are on the row where `on_row`, else nowhere yet.
async fn spends_from_outside(store: &StorageSqlx, source: &str, on_row: bool) -> Transaction {
    let tx = payments::competitor_of(source, 0);
    sqlx::query(
        "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
           version, lock_time, is_outgoing, raw_tx, created_at, updated_at) \
         VALUES (1, ?1, 'unproven', 'outside', 'an outside input', 0, 1, 0, 1, ?2, \
           '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')",
    )
    .bind(tx.id())
    .bind(on_row.then(|| tx.to_binary()))
    .execute(store.writer())
    .await
    .unwrap();
    tx
}

/// Every output listed in `basket`.
async fn in_basket(w: &W, basket: &str) -> usize {
    let args = serde_json::from_value(serde_json::json!({ "basket": basket })).unwrap();
    w.list_outputs(args, APP).await.unwrap().outputs.len()
}

// ---- 1. a coin that arrives after its spender

#[tokio::test]
async fn a_payment_received_after_its_spender_is_not_offered() {
    for caught_up in [false, true] {
        let root = PrivateKey::random();
        let (store, w) = open(&root, "1").await;
        let sender = PrivateKey::random().public_key();
        let (tx, m) = common::paying_derived(&root, &sender, PREFIX, SUFFIXES[0]);
        let t = spends_from_outside(&store, &m, true).await;
        if caught_up {
            store.synchronize_transaction_statuses().await.unwrap();
        }
        let args = InternalizeActionArgs {
            tx,
            outputs: vec![common::payment(0, PREFIX, SUFFIXES[0], &sender.to_hex())],
            description: "a payment in".into(),
            labels: None,
            seek_permission: None,
        };
        w.internalize_action(args, APP).await.unwrap();
        seen(&store, &m).await;
        assert!(listed(&w).await.is_empty(), "caught up: {caught_up}");
        assert!(!offered(&store, &w, &m).await);
        assert_eq!(coin(&store, &m).await, (false, Some(t.id())));
    }
}

#[tokio::test]
async fn an_output_inserted_after_its_spender_is_not_listed() {
    let (store, w, _) = funded(1).await;
    let (tx, m) = payments::spend_beef(5, common::anyone_lock());
    let t = spends_from_outside(&store, &m, true).await;
    let args = InternalizeActionArgs {
        tx,
        outputs: vec![InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "tokens".into(),
                custom_instructions: None,
                tags: None,
            }),
        }],
        description: "a token in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
    seen(&store, &m).await;
    assert_eq!(in_basket(&w, "tokens").await, 0);
    assert_eq!(coin(&store, &m).await, (false, Some(t.id())));
}

/// The coin, and the spender's bytes, by a sync; the bytes on the spender's
/// row or, as the reference sends a payment not proven, on its request alone.
#[tokio::test]
async fn a_coin_a_sync_brings_beside_its_spender_is_not_offered() {
    for (spender_first, on_request, chunk_later) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (false, true, true),
    ] {
        let root = PrivateKey::random();
        let who = root.public_key().to_hex();
        let (from, from_w) = open(&root, "1").await;
        let (to, to_w) = open(&root, "2").await;
        let m = fund(&root, &from_w, SUFFIXES[0]).await;
        seen(&from, &m).await;
        let t = if spender_first {
            spends_from_outside(&to, &m, true).await
        } else {
            sync(&from, &to, &who).await;
            assert_eq!(listed(&to_w).await, only(&[&m]));
            spends_from_outside(&from, &m, !on_request).await
        };
        if chunk_later {
            sync(&from, &to, &who).await;
            assert_eq!(listed(&to_w).await, only(&[&m]), "no bytes say so yet");
        }
        if on_request {
            sqlx::query(
                "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, \
                   raw_tx, created_at, updated_at) \
                 VALUES (?1, 'unmined', 0, '{}', 0, '{}', ?2, '2026-01-01T00:00:00+00:00', \
                   '2026-01-01T00:00:00+00:00')",
            )
            .bind(t.id())
            .bind(t.to_binary())
            .execute(from.writer())
            .await
            .unwrap();
        }
        sync(&from, &to, &who).await;
        let case = format!(
            "spender first {spender_first}, on its request {on_request}, later {chunk_later}"
        );
        assert_eq!(coin(&to, &m).await, (false, Some(t.id())), "{case}");
        assert!(listed(&to_w).await.is_empty(), "{case}");
    }
}

// ---- 6. the bytes a proof's row alone holds

/// The proof of X is taken away while the index has not reached its row, and
/// has passed the request that takes its bytes: X spends its coin still.
#[tokio::test]
async fn a_proof_taken_away_ahead_of_the_index_leaves_what_it_spends_known() {
    let (store, w, funds) = funded(1).await;
    let x = pay(&w, 1000).await;
    abort(&w, &x).await;
    let y = pay(&w, 3000).await;
    seen(&store, &x).await;
    mined(&store, &x).await;
    for statement in [
        "UPDATE transactions SET raw_tx = NULL WHERE txid = ?",
        "UPDATE proven_tx_reqs SET raw_tx = x'' WHERE txid = ?",
        "DELETE FROM tx_inputs WHERE ? <> ''",
        "DELETE FROM monitor_state WHERE key LIKE 'tx_inputs_read_to:%' AND ? <> ''",
        "INSERT INTO monitor_state (key, value) \
         SELECT 'tx_inputs_read_to:transactions', MAX(transaction_id) FROM transactions WHERE ? <> ''",
        "INSERT INTO monitor_state (key, value) \
         SELECT 'tx_inputs_read_to:proven_tx_reqs', MAX(proven_tx_req_id) FROM proven_tx_reqs WHERE ? <> ''",
    ] {
        sql(&store, statement, &x).await;
    }
    MonitorStorage::demote_stale_proof(&store, &x)
        .await
        .unwrap();
    assert_eq!(word(&store, &x).await, "unproven");
    abort(&w, &y).await;
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(x)));
}
