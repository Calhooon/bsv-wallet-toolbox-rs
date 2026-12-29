//! WHO SPENDS A COIN AND WHAT IS BUILT ON A TRANSACTION ARE READ FROM THE
//! BYTES (#967): a coin's row names one spender, and the bytes of several
//! transactions of the wallet can name one coin.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, WalletStorageWriter};
use standing::*;

async fn retire(store: &StorageSqlx, txid: &str) -> String {
    let report = store
        .retire_poisoned_chain(&unspent(), txid, "invalid", true)
        .await
        .unwrap();
    format!("{:?}", report.outcome)
}

/// The passes that ask a provider of a locked input, all due; every coin
/// reads unspent.
async fn recheck(store: &StorageSqlx) {
    for _ in 0..2 {
        sqlx::query("UPDATE locked_input_checks SET next_check_at = '2000-01-01T00:00:00+00:00'")
            .execute(store.writer())
            .await
            .unwrap();
        MonitorStorage::un_fail(store).await.unwrap();
        MonitorStorage::review_status(store).await.unwrap();
    }
}

async fn records(store: &StorageSqlx) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM monitor_events WHERE event = 'inputHeldByAnother'")
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// P spends the received coin. C, on P's change, is given up, and D takes
/// that change after it: the change's row names D.
async fn beside_a_sibling() -> (StorageSqlx, W, String, [String; 3]) {
    let (store, w, funds) = funded(1).await;
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    let c = pay(&w, 1100).await;
    abort(&w, &c).await;
    let d = pay(&w, 1200).await;
    (store, w, funds[0].clone(), [p, c, d])
}

// ---- 1. a mined child shows its parent, whoever its coin's row names

#[tokio::test]
async fn a_mined_child_beside_a_sibling_keeps_its_parents_coin_closed() {
    let (store, w, fund, [p, c, d]) = beside_a_sibling().await;
    not_yet_answered(&store, &p).await;
    assert_eq!(retire(&store, &p).await, "Retired");
    assert_eq!(word(&store, &d).await, "failed");
    mined(&store, &c).await;
    recheck(&store).await;
    assert_eq!(coin(&store, &fund).await, (false, Some(p.clone())));
    assert_eq!(listed(&w).await, only(&[&c]));
    assert!(!offered(&store, &w, &fund).await);
    assert_eq!(request(&store, &p).await.as_deref(), Some("unmined"));
}

#[tokio::test]
async fn the_payment_that_took_the_parents_coin_loses_it_to_the_mined_child() {
    let (store, w, fund, [p, c, d]) = beside_a_sibling().await;
    not_yet_answered(&store, &p).await;
    assert_eq!(retire(&store, &p).await, "Retired");
    assert_eq!(word(&store, &d).await, "failed");
    let e = pay(&w, 5000).await;
    mined(&store, &c).await;
    assert_eq!(listed(&w).await, only(&[&c]), "E's change is worth nothing");
    abort(&w, &e).await;
    assert_eq!(coin(&store, &fund).await, (false, Some(p)));
}

// ---- 2. and refuses its parent's end

#[tokio::test]
async fn a_mined_child_beside_a_sibling_refuses_its_parents_end() {
    for by in ["refusal", "retire", "abort", "invalid request"] {
        let (store, w, fund, [p, c, _]) = beside_a_sibling().await;
        mined(&store, &c).await;
        match by {
            "refusal" => {
                MonitorStorage::mark_transaction_rejected(&store, &p, false)
                    .await
                    .unwrap();
            }
            "retire" => assert!(retire(&store, &p).await.starts_with("Refused")),
            "abort" => assert!(try_abort(&w, &p).await.is_err()),
            _ => {
                let end = "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?";
                sql(&store, end, &p).await;
            }
        }
        recheck(&store).await;
        assert_eq!(word(&store, &p).await, "unproven", "{by}");
        assert_eq!(
            request(&store, &p).await.as_deref(),
            Some("unmined"),
            "{by}"
        );
        assert_eq!(coin(&store, &fund).await, (false, Some(p)), "{by}");
    }
}

/// C is mined between the walk of a refused chain and the write that ends P:
/// the request keeps asking, as the row keeps standing.
#[tokio::test]
async fn a_parent_shown_mined_keeps_its_request_when_the_chain_is_retired() {
    let (store, w, _) = funded(1).await;
    let g = pay(&w, 1000).await;
    seen(&store, &g).await;
    let p = pay(&w, 1100).await;
    seen(&store, &p).await;
    let c = pay(&w, 1200).await;
    abort(&w, &c).await;
    mined(&store, &c).await;
    // The refusal is G's; P and G are both shown by C.
    MonitorStorage::mark_transaction_rejected(&store, &g, true)
        .await
        .unwrap();
    for txid in [&g, &p] {
        assert_eq!(word(&store, txid).await, "unproven");
        assert_eq!(request(&store, txid).await.as_deref(), Some("unmined"));
    }
}

// ---- 3. nothing mined: one of the two changes

/// C given up; D, on the same change, made; P refused, and D ends with it; C
/// and D seen after that; E takes P's coin; P taken after all, by the late
/// answer to its own post.
#[tokio::test]
async fn a_child_come_back_beside_a_sibling_is_withheld_with_its_parent() {
    let (store, w, _) = funded(2).await;
    takes_received_coins_as_any(&store).await;
    let p = pay(&w, 1100).await;
    seen(&store, &p).await;
    let c = pay(&w, 5000).await;
    abort(&w, &c).await;
    let d = pay(&w, 3000).await;
    not_yet_answered(&store, &p).await;
    assert_eq!(retire(&store, &p).await, "Retired");
    seen(&store, &d).await;
    seen(&store, &c).await;
    let e = pay(&w, 9000).await;
    taken(&store, &p).await;
    seen(&store, &e).await;
    assert!(spends(&store, &c, &p).await && share_a_coin(&store, &p, &e).await);
    assert_eq!(word(&store, &c).await, "unproven");
    assert_eq!(listed(&w).await, only(&[&e]), "P lost its coin to E");
}

/// The answer to its own post: taken.
async fn taken(store: &StorageSqlx, txid: &str) {
    store
        .update_transaction_status_after_broadcast(txid, &BroadcastOutcome::Success)
        .await
        .unwrap();
}

async fn inputs(store: &StorageSqlx, txid: &str) -> Vec<(String, u32)> {
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let tx = bsv_rs::transaction::Transaction::from_binary(&raw).unwrap();
    let at = |i: &bsv_rs::transaction::TransactionInput| {
        (
            i.get_source_txid().unwrap().to_string(),
            i.source_output_index,
        )
    };
    tx.inputs().iter().map(at).collect()
}

async fn spends(store: &StorageSqlx, child: &str, parent: &str) -> bool {
    inputs(store, child).await.iter().any(|(t, _)| t == parent)
}

async fn share_a_coin(store: &StorageSqlx, a: &str, b: &str) -> bool {
    let of_b = inputs(store, b).await;
    inputs(store, a).await.iter().any(|i| of_b.contains(i))
}

// ---- 4. a row a sync brings

/// A gives X up after B, which never heard of it, paid Y with the coin. Y's
/// row reaches A, whose row of the coin is the newer: the coin is Y's.
#[tokio::test]
async fn a_synced_payment_closes_the_free_coin_it_spends() {
    for how in ["sent", "seen", "mined"] {
        let (a, wa, b, wb, who, fund) = two_devices().await;
        let x = pay(&wa, 1000).await;
        let y = pay(&wb, 1100).await;
        match how {
            "seen" => seen(&b, &y).await,
            "mined" => mined(&b, &y).await,
            _ => {}
        }
        pass(&b, 5).await;
        abort(&wa, &x).await;
        sync(&b, &a, &who).await;
        assert_eq!(coin(&a, &fund).await, (false, Some(y.clone())), "{how}");
        assert!(!offered(&a, &wa, &fund).await, "{how}");
    }
}

/// The same, the coin already in another payment's hands here.
#[tokio::test]
async fn a_synced_payment_is_recorded_beside_the_holder_of_its_coin() {
    let (a, wa, b, wb, who, fund) = two_devices().await;
    let y = pay(&wb, 1100).await;
    seen(&b, &y).await;
    pass(&b, 5).await;
    let z = pay(&wa, 5000).await;
    seen(&a, &z).await;
    sync(&b, &a, &who).await;
    assert_eq!(coin(&a, &fund).await, (false, Some(z.clone())));
    assert!(records(&a).await > 0);
    assert_eq!(listed(&wa).await, only(&[&z]));
}

/// An action not signed has no bytes to tell what it holds: made on B with
/// the coin A gave back, or on both, its coin stays closed on A.
#[tokio::test]
async fn a_coin_an_unsigned_action_holds_is_opened_by_no_sync_and_no_abort() {
    let (a, wa, b, wb, who, fund) = two_devices().await;
    let x = pay(&wa, 1000).await;
    unsigned(&wb, 1100).await;
    pass(&b, 5).await;
    abort(&wa, &x).await;
    assert_eq!(coin(&a, &fund).await, (true, None));
    sync(&b, &a, &who).await;
    assert!(!coin(&a, &fund).await.0);
    assert!(!offered(&a, &wa, &fund).await);

    let (a, wa, b, wb, who, fund) = two_devices().await;
    unsigned(&wa, 1000).await;
    pass(&a, 5).await;
    let theirs = unsigned(&wb, 1100).await;
    sync(&b, &a, &who).await;
    abort(&wa, &to_base64(&theirs)).await;
    assert!(!coin(&a, &fund).await.0, "A's own action holds it");
    assert!(!offered(&a, &wa, &fund).await);

    // B made and gave up a payment with the coin: its row reads it free.
    let (a, wa, b, wb, who, fund) = two_devices().await;
    unsigned(&wa, 1000).await;
    pass(&a, 5).await;
    let y = pay(&wb, 1100).await;
    abort(&wb, &y).await;
    sync(&b, &a, &who).await;
    assert!(!coin(&a, &fund).await.0, "A's own action holds it");
    assert!(!offered(&a, &wa, &fund).await);
}

/// Two devices of one wallet that hold the same received coin.
async fn two_devices() -> (StorageSqlx, W, StorageSqlx, W, String, String) {
    let root = PrivateKey::random();
    let who = root.public_key().to_hex();
    let (a, wa) = open(&root, "1").await;
    let (b, wb) = open(&root, "2").await;
    let fund = fund(&root, &wa, SUFFIXES[0]).await;
    sync(&a, &b, &who).await;
    // A node's word is this store's own: a sync carries none.
    seen(&b, &fund).await;
    pass(&a, 30).await;
    pass(&b, 30).await;
    (a, wa, b, wb, who, fund)
}

// ---- 5. a coin whose row names nobody

/// A holds Y, `completed` on the coin, whose row names no spender (a store
/// that sends none brought it). X, made elsewhere with the coin, arrives:
/// its change is worth nothing, whether or not Y's inputs were ever written
/// to the index, and with the coin's row naming nobody a record is kept.
#[tokio::test]
async fn a_synced_payment_loses_to_the_mined_one_its_coins_row_does_not_name() {
    for from_before_the_index in [false, true] {
        let (a, wa, b, wb, who, _) = two_devices().await;
        let y = pay(&wa, 1000).await;
        mined(&a, &y).await;
        sql(&a, NAME_NOBODY, &y).await;
        if from_before_the_index {
            index_again(&a).await;
        }
        pass(&a, 5).await;
        let x = pay(&wb, 5000).await;
        seen(&b, &x).await;
        sync(&b, &a, &who).await;
        assert_eq!(word(&a, &x).await, "unproven");
        assert!(records(&a).await > 0, "{from_before_the_index}");
        assert_eq!(listed(&wa).await, only(&[&y]), "{from_before_the_index}");
    }
}

const NAME_NOBODY: &str = "UPDATE outputs SET spent_by = NULL WHERE spent_by = \
    (SELECT transaction_id FROM transactions WHERE txid = ?)";

// ---- 6. a mined child that arrived

/// C, mined, arrives by a sync beside P, given up here: P's coin closes and
/// its proof is asked for once this store has checked C's.
#[tokio::test]
async fn a_mined_child_a_sync_brings_shows_its_parent() {
    let (a, wa, b, wb, who, fund) = two_devices().await;
    let p = pay(&wa, 1000).await;
    seen(&a, &p).await;
    sync(&a, &b, &who).await;
    let c = pay(&wb, 1100).await;
    mined(&b, &c).await;
    not_yet_answered(&a, &p).await;
    abort(&wa, &p).await;
    assert_eq!(coin(&a, &fund).await, (true, None));
    pass(&b, 5).await;
    sync(&b, &a, &who).await;
    // Its proof is checked as it arrives, since it shows a parent.
    assert_eq!(coin(&a, &fund).await, (false, Some(p.clone())));
    assert_eq!(word(&a, &c).await, "completed");
    recheck(&a).await;
    assert_eq!(word(&a, &p).await, "failed", "its own proof raises it");
    assert_eq!(coin(&a, &fund).await, (false, Some(p.clone())));
    assert_eq!(request(&a, &p).await.as_deref(), Some("unmined"));
}

/// Nothing is asked of a parent the store holds no bytes of, or none that are
/// its own: a proof of it could not be stored.
#[tokio::test]
async fn no_proof_is_asked_of_a_parent_whose_bytes_are_not_held() {
    for bytes in ["NULL", "x'00'"] {
        let (store, _, _, [p, c, _]) = beside_a_sibling().await;
        not_yet_answered(&store, &p).await;
        assert_eq!(retire(&store, &p).await, "Retired");
        for table in ["transactions", "proven_tx_reqs"] {
            let bytes = if table == "transactions" {
                bytes
            } else {
                "x'00'"
            };
            let lose = format!("UPDATE {table} SET raw_tx = {bytes} WHERE txid = ?");
            sqlx::query(sqlx::AssertSqlSafe(lose))
                .bind(&p)
                .execute(store.writer())
                .await
                .unwrap();
        }
        mined(&store, &c).await;
        assert_eq!(request(&store, &p).await.as_deref(), Some("invalid"));
    }
}

// ---- 7. below a mined child

/// P spends the first coin and is given up; C, on P's change, is mined; N
/// spends C's change while P's own proof has not come.
async fn below_a_mined_child(ended_by: &str, coins: usize) -> (StorageSqlx, W, [String; 3]) {
    let (store, w, _) = funded(coins).await;
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    let c = pay(&w, 1100).await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    if ended_by == "abort" {
        abort(&w, &p).await;
    } else {
        assert_eq!(retire(&store, &p).await, "Retired");
    }
    mined(&store, &c).await;
    assert_eq!(word(&store, &p).await, "failed");
    let n = pay(&w, if coins == 2 { 12000 } else { 1200 }).await;
    assert!(spends(&store, &n, &c).await);
    (store, w, [p, c, n])
}

#[tokio::test]
async fn a_payment_below_a_mined_child_stands_while_the_parent_reads_ended() {
    for ended_by in ["abort", "refusal"] {
        let (store, w, [p, c, n]) = below_a_mined_child(ended_by, 1).await;
        for _ in 0..3 {
            recheck(&store).await;
            MonitorStorage::abort_abandoned(&store, std::time::Duration::ZERO)
                .await
                .unwrap();
            MonitorStorage::synchronize_transaction_statuses(&store)
                .await
                .unwrap();
        }
        assert_eq!(word(&store, &p).await, "failed", "{ended_by}");
        assert_eq!(word(&store, &n).await, "nosend", "{ended_by}");
        let of_c =
            "SELECT COUNT(*) FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
                    WHERE o.txid = ? AND t.txid = ? AND o.spendable = 0";
        let held: i64 = sqlx::query_scalar(of_c)
            .bind(&c)
            .bind(&n)
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert!(held > 0, "N keeps the coin it took");
        assert_eq!(listed(&w).await, only(&[&n]), "{ended_by}");
        seen(&store, &n).await;
        assert_eq!(sources(&store, &w, 100).await.unwrap(), only(&[&n]));
    }
}

/// A host writes `txid` ended under a payment a broadcaster took, and the
/// review meets it.
async fn a_host_ended(store: &StorageSqlx, txid: &str) {
    for statement in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?",
    ] {
        sql(store, statement, txid).await;
    }
    MonitorStorage::review_status(store).await.unwrap();
}

/// Q is built on N, which is ended: C, mined above both, does not bring it
/// back.
#[tokio::test]
async fn a_mined_ancestor_brings_back_no_payment_on_an_ended_one() {
    let (store, w, [_, c, n]) = below_a_mined_child("abort", 1).await;
    seen(&store, &n).await;
    let q = pay(&w, 1300).await;
    assert!(spends(&store, &q, &n).await);
    seen(&store, &q).await;
    a_host_ended(&store, &n).await;
    seen(&store, &q).await;
    assert_eq!(word(&store, &n).await, "failed");
    assert_eq!(word(&store, &q).await, "unproven");
    assert!(!listed(&w).await.contains(&q));
    assert!(!offered(&store, &w, &q).await);
    assert_eq!(word(&store, &c).await, "completed");
}

/// N spends C's change and that of T2, which is ended.
#[tokio::test]
async fn a_payment_with_one_input_from_an_ended_one_is_withheld() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    let second = fund(&root, &w, SUFFIXES[1]).await;
    let t2 = pay(&w, 8800).await;
    assert_eq!(inputs(&store, &t2).await, vec![(second, 0)]);
    seen(&store, &p).await;
    let c = pay(&w, 7000).await;
    assert!(spends(&store, &c, &p).await);
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    mined(&store, &c).await;
    seen(&store, &t2).await;
    let n = pay(&w, 1700).await;
    assert!(spends(&store, &n, &c).await && spends(&store, &n, &t2).await);
    seen(&store, &n).await;
    assert!(listed(&w).await.contains(&n));
    a_host_ended(&store, &t2).await;
    assert_eq!(word(&store, &n).await, "unproven");
    assert!(!listed(&w).await.contains(&n));
    assert!(!offered(&store, &w, &n).await);
}

/// C's block is taken back: C, and N on its change, are built on P, which is
/// ended. C mined again, N has its place.
#[tokio::test]
async fn a_mined_child_that_loses_its_block_loses_its_place() {
    let (store, w, [_, c, n]) = below_a_mined_child("abort", 1).await;
    seen(&store, &n).await;
    assert_eq!(listed(&w).await, only(&[&n]));
    MonitorStorage::demote_stale_proof(&store, &c)
        .await
        .unwrap();
    assert_eq!(word(&store, &c).await, "unproven");
    assert_eq!(listed(&w).await, only(&[]));
    assert!(!offered(&store, &w, &c).await && !offered(&store, &w, &n).await);
    mined(&store, &c).await;
    assert_eq!(listed(&w).await, only(&[&n]));
    assert!(offered(&store, &w, &n).await);
}

/// D takes the change of P that C does not: C, mined, says nothing of D,
/// whose own line is P, ended here.
#[tokio::test]
async fn a_mined_child_says_nothing_of_its_sibling() {
    let (store, w, _) = funded(1).await;
    sqlx::query(TWO_COINS_OF_CHANGE)
        .execute(store.writer())
        .await
        .unwrap();
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    sqlx::query(ONE_COIN_OF_CHANGE)
        .execute(store.writer())
        .await
        .unwrap();
    let c = pay(&w, 1500).await;
    let d = pay(&w, 1000).await;
    let (of_c, of_d) = (inputs(&store, &c).await, inputs(&store, &d).await);
    assert!(
        of_c.iter().all(|i| i.0 == p && !of_d.contains(i)),
        "{of_c:?} {of_d:?}"
    );
    assert!(of_d.iter().all(|i| i.0 == p));
    seen(&store, &d).await;
    seen(&store, &c).await;
    seen(&store, &p).await;
    a_host_ended(&store, &p).await;
    assert_eq!(word(&store, &d).await, "unproven");
    assert!(!listed(&w).await.contains(&d));
    mined(&store, &c).await;
    assert_eq!(word(&store, &p).await, "failed");
    assert!(listed(&w).await.contains(&c));
    assert!(!listed(&w).await.contains(&d), "its own line is ended");
    mined(&store, &p).await;
    assert!(listed(&w).await.contains(&d));
}

const TWO_COINS_OF_CHANGE: &str =
    "UPDATE output_baskets SET number_of_desired_utxos = 2, minimum_desired_utxo_value = 3000";
const ONE_COIN_OF_CHANGE: &str =
    "UPDATE output_baskets SET number_of_desired_utxos = 1, minimum_desired_utxo_value = 3000";
