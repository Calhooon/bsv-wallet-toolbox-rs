//! WHAT A STORE LEARNS LATE OF THE COINS OF ITS STANDING PAYMENTS (#967): a
//! coin that arrives after its spender, a payment whose stored bytes cannot
//! be read, and an abort an earlier version made.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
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
    let tx = common::competitor_of(source, 0);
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
    let (tx, m) = common::spend_beef(5, common::anyone_lock());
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

// ---- 2. a standing payment whose bytes cannot be read

/// X stands and spends the coin, whose row names Y, kept after X was given
/// up. X's bytes read as nothing, in every place that holds them; the store
/// is one no index was made of.
async fn beside_an_unreadable() -> (StorageSqlx, W, String, [String; 2], Vec<u8>) {
    let (store, w, funds) = funded(1).await;
    let x = pay(&w, 1000).await;
    abort(&w, &x).await;
    let y = pay(&w, 3000).await;
    seen(&store, &x).await;
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(&x)
        .fetch_one(store.pool())
        .await
        .unwrap();
    for statement in [
        "UPDATE transactions SET raw_tx = x'010203' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET raw_tx = x'010203' WHERE txid = ?",
        "DELETE FROM tx_inputs WHERE ? <> ''",
        "DELETE FROM monitor_state WHERE key LIKE 'tx_inputs_read_to:%' AND ? <> ''",
    ] {
        sql(&store, statement, &x).await;
    }
    (store, w, funds[0].clone(), [x, y], raw)
}

/// The passes that ask a provider of a closed coin, all due.
async fn ask(store: &StorageSqlx) {
    for _ in 0..2 {
        sqlx::query("UPDATE locked_input_checks SET next_check_at = '2000-01-01T00:00:00+00:00'")
            .execute(store.writer())
            .await
            .unwrap();
        MonitorStorage::un_fail(store).await.unwrap();
    }
}

#[tokio::test]
async fn a_coin_beside_an_unreadable_payment_is_asked_of_before_it_opens() {
    for caught_up in [false, true] {
        let (store, w, fund, [x, y], _) = beside_an_unreadable().await;
        if caught_up {
            store.synchronize_transaction_statuses().await.unwrap();
        }
        abort(&w, &y).await;
        let held = (false, Some(y.clone()));
        assert_eq!(coin(&store, &fund).await, held, "caught up: {caught_up}");
        assert!(!offered(&store, &w, &fund).await);
        let history: String =
            sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
                .bind(&y)
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert!(history.contains("heldBesideUnreadable") && history.contains(&x));
        // The review's: a provider that answers it unspent opens it.
        ask(&store).await;
        assert_eq!(coin(&store, &fund).await, (true, None));
    }
}

/// It holds no more than what an abort would have opened, and nothing once
/// the unreadable payment itself has ended.
#[tokio::test]
async fn an_unreadable_payment_holds_nothing_else() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, SUFFIXES[0]).await;
    let x = pay(&w, 1000).await;
    for table in ["transactions", "proven_tx_reqs"] {
        let bad = format!("UPDATE {table} SET raw_tx = x'010203' WHERE txid = ?");
        sqlx::query(sqlx::AssertSqlSafe(bad))
            .bind(&x)
            .execute(store.writer())
            .await
            .unwrap();
    }
    let other = fund(&root, &w, SUFFIXES[1]).await;
    assert!(listed(&w).await.contains(&other));
    abort(&w, &x).await;
    let z = pay(&w, 12_000).await;
    abort(&w, &z).await;
    assert_eq!(coin(&store, &other).await, (true, None));
}

#[tokio::test]
async fn a_payment_whose_bytes_a_bundle_carries_is_read_from_it() {
    for caught_up in [false, true] {
        let (store, w, fund, [x, y], raw) = beside_an_unreadable().await;
        let mut bundle = Beef::new();
        bundle.merge_raw_tx(raw.clone(), None).unwrap();
        sqlx::query("UPDATE transactions SET input_beef = ? WHERE txid = ?")
            .bind(bundle.to_binary().unwrap())
            .bind(&x)
            .execute(store.writer())
            .await
            .unwrap();
        if caught_up {
            store.synchronize_transaction_statuses().await.unwrap();
        }
        abort(&w, &y).await;
        assert_eq!(coin(&store, &fund).await, (false, Some(x.clone())));
        let read: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(&x)
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(read, raw, "the row holds its own bytes again");
    }
}

// ---- 3. an abort an earlier version made

/// The abort's mark as an earlier version left it: naming no output.
const NAMES_NONE: &str = "UPDATE proven_tx_reqs SET \
     history = json_set(history, '$.abort.closed', json('[]')) WHERE txid = ?";

#[tokio::test]
async fn an_earlier_versions_abort_gives_the_change_back() {
    for reviewed in [false, true] {
        let (store, w, _) = funded(1).await;
        let x = pay(&w, 1000).await;
        abort(&w, &x).await;
        sql(&store, NAMES_NONE, &x).await;
        if reviewed {
            MonitorStorage::review_status(&store).await.unwrap();
        }
        seen(&store, &x).await;
        assert_eq!(listed(&w).await, only(&[&x]), "reviewed: {reviewed}");
        mined(&store, &x).await;
        assert_eq!(listed(&w).await, only(&[&x]), "reviewed: {reviewed}");
    }
}

/// The payment taken by the earlier version too: its mark is used, its row
/// stands, its change is closed. A pass of the Monitor gives it back, once.
#[tokio::test]
async fn change_an_earlier_version_left_closed_comes_back_once() {
    for proven in [false, true] {
        let (store, w, _) = funded(1).await;
        let x = pay(&w, 1000).await;
        abort(&w, &x).await;
        MonitorStorage::review_status(&store).await.unwrap();
        seen(&store, &x).await;
        if proven {
            mined(&store, &x).await;
        }
        sql(&store, NAMES_NONE, &x).await;
        let close = "UPDATE outputs SET spendable = 0 WHERE txid = ?";
        sql(&store, close, &x).await;
        assert!(listed(&w).await.is_empty());

        store.synchronize_transaction_statuses().await.unwrap();
        MonitorStorage::un_fail(&store).await.unwrap();
        assert_eq!(listed(&w).await, only(&[&x]), "proven: {proven}");
        // Once: what closes it after that is not undone.
        sql(&store, close, &x).await;
        store.synchronize_transaction_statuses().await.unwrap();
        MonitorStorage::un_fail(&store).await.unwrap();
        assert!(listed(&w).await.is_empty(), "proven: {proven}");
    }
}

// ---- 4. a page of a listing

/// Page by page, from either end, a listing shows what the whole of it does:
/// a withheld coin takes nobody's place.
#[tokio::test]
async fn every_page_leaves_the_withheld_change_out() {
    let (store, w, _) = funded(2).await;
    let x = pay(&w, 1000).await;
    abort(&w, &x).await;
    let y = pay(&w, 3000).await;
    seen(&store, &y).await;
    seen(&store, &x).await;
    let list = async |limit: i64, offset: i64| {
        let args = serde_json::json!({ "basket": "default", "limit": limit, "offset": offset });
        let page = w.list_outputs(serde_json::from_value(args).unwrap(), APP);
        let page = page.await.unwrap();
        let coins = page.outputs.iter().map(|o| o.outpoint.to_string());
        (page.total_outputs as usize, coins.collect::<Vec<_>>())
    };
    let (total, whole) = list(1000, 0).await;
    let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outputs WHERE spendable = 1")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(total, whole.len());
    assert!(
        !whole.is_empty() && total < open as usize,
        "some are withheld"
    );
    for from_the_end in [false, true] {
        let mut shown = Vec::new();
        for page in 0..open {
            let offset = if from_the_end { -page - 1 } else { page };
            let (counted, coins) = list(1, offset).await;
            assert_eq!(counted, total);
            shown.extend(coins);
        }
        if from_the_end {
            shown.reverse();
        }
        assert_eq!(shown, whole, "from the end: {from_the_end}");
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
