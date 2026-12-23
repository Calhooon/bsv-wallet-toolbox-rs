//! A CHECKED PROOF COMPLETES EVERY ROW OF ITS TXID IN THE STORE, A
//! `failed` ONE INCLUDED (the keeper's readings 19 and 20 of section 30).
//!
//! The state: X's action reads `failed` (the host's abort with its mark; a
//! release with no mark; the retire path's `failed`, its inputs locked; a
//! release with a competitor's checked proof on record; the abort with an
//! input spent meanwhile by another action of X), or another user's
//! received row of the txid reads `failed`; its request was raised
//! `unmined` (another user's presentation), so the proof path asks; a
//! checked proof arrives (`ingest_merkle_proof`).
//!
//! The rule: every row of the txid `completed` with its proof, its inputs
//! marked spent by it (they are, on chain), an input another action spent
//! left with that action and the proven txid queued on that action's
//! request as its competitor (the competitor proof ask retires it), its own
//! outputs that nothing spent recorded as withheld (closed until the unfail
//! task hears them unspent, below and in `nosend_mined_tests.rs`), the cause
//! on the request's history (`provenOverFailed`).

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

#[path = "common/abort_take.rs"]
mod abort_take;

use std::sync::Arc;

use abort_take::*;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{MerklePath, Transaction};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetMerklePathResult, GetRawTxResult};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, WalletStorageProvider, WalletStorageWriter,
};

/// The rows' states the proof meets.
const STATES: [Cause; 6] = [
    Cause::AbortFree,
    Cause::Unmarked,
    Cause::Refusal,
    Cause::Evidence,
    Cause::AbortSpentByOther,
    Cause::Received,
];

/// One state's reading after the proof.
#[derive(Debug)]
struct Proved {
    reading: Reading,
    /// The other action's request names the proven txid as its competitor.
    loser_queued: bool,
    proven_over_failed: bool,
    /// The action's own output has a withheld record.
    withheld: bool,
}

async fn proved(cause: Cause) -> Proved {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, "cHJvb2Y=", "ZmFpbGVk");
    let parts =
        common::beef_paying_parts(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let store = StorageSqlx::in_memory().await.unwrap();
    store
        .migrate("proof-failed", &root.public_key().to_hex())
        .await
        .unwrap();
    store.make_available().await.unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
        .await
        .unwrap();
    let fixture = seed(&store, &parts, cause).await;
    if cause.aborts() {
        abort_now(&fixture, cause).await;
    }
    if cause == Cause::AbortSpentByOther {
        // The meanwhile spender's own request, which the proof's loser
        // queue writes to.
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, \
             raw_tx, created_at, updated_at) VALUES (?, 'sending', 0, '{}', 0, '{}', X'01', ?, ?)",
        )
        .bind("0d".repeat(32))
        .bind(chrono::Utc::now())
        .bind(chrono::Utc::now())
        .execute(store.writer())
        .await
        .unwrap();
    }
    // Raised by another user's presentation: the proof path asks for it.
    sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?")
        .bind(&fixture.txid)
        .execute(store.writer())
        .await
        .unwrap();
    let path = MerklePath::from_coinbase_txid(
        bsv_rs::Txid::from_hex(&fixture.txid).unwrap(),
        PROVEN_HEIGHT,
    );
    let outcome = store
        .ingest_merkle_proof(
            &fixture.txid,
            &path.to_binary().unwrap(),
            PROVEN_HEIGHT,
            &"cc".repeat(32),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            outcome,
            bsv_wallet_toolbox_rs::ProofIngestOutcome::Ingested(_)
        ),
        "{cause:?}: the checked proof is stored: {outcome:?}"
    );
    let reading = read(&fixture, cause == Cause::Received).await;
    let other: Option<String> =
        sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
            .bind("0d".repeat(32))
            .fetch_optional(store.pool())
            .await
            .unwrap();
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(&fixture.txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let withheld: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM monitor_events \
         WHERE event = 'outputWithheld' AND details LIKE 'outputId=' || ? || ' %')",
    )
    .bind(fixture.own_output)
    .fetch_one(store.pool())
    .await
    .unwrap();
    Proved {
        withheld,
        reading,
        loser_queued: other.is_some_and(|h| h.contains(&fixture.txid)),
        proven_over_failed: history.contains("provenOverFailed"),
    }
}

fn judge(cause: Cause, got: &Proved) -> Option<String> {
    let r = &got.reading;
    let own = |zero: &str| vec![(false, zero.to_string()), (false, "own".to_string())];
    let ok = match cause {
        Cause::Received => {
            r.row.as_deref() == Some("completed")
                && r.request.as_deref() == Some("completed")
                && got.proven_over_failed
        }
        Cause::AbortSpentByOther => {
            r.row.as_deref() == Some("completed")
                && r.request.as_deref() == Some("completed")
                && r.inputs == own("other")
                && r.own_output_spendable == Some(false)
                && got.withheld
                && got.loser_queued
                && got.proven_over_failed
        }
        _ => {
            r.row.as_deref() == Some("completed")
                && r.request.as_deref() == Some("completed")
                && r.inputs == own("own")
                && r.own_output_spendable == Some(false)
                && got.withheld
                && r.balance == 0
                && got.proven_over_failed
        }
    };
    (!ok).then(|| format!("{cause:?}: {got:?}"))
}

#[tokio::test]
async fn a_checked_proof_completes_a_failed_row_in_every_state() {
    let mut wrong = Vec::new();
    for cause in STATES {
        let got = proved(cause).await;
        let r = &got.reading;
        println!(
            "PROOF {cause:?} -> row {:?} request {:?} inputs {:?} own output {:?} balance {} provenOverFailed {} loser queued {}",
            r.row, r.request, r.inputs, r.own_output_spendable, r.balance, got.proven_over_failed, got.loser_queued
        );
        if let Some(w) = judge(cause, &got) {
            wrong.push(w);
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// A store of one state of [`STATES`], its services answering `txid` (the
/// action's or the competitor's) with a path at [`PROVEN_HEIGHT`].
async fn served(cause: Cause, of_competitor: bool) -> Fixture {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, "cHJvb2Y=", "c2VydmVk");
    let parts =
        common::beef_paying_parts(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let store = StorageSqlx::in_memory().await.unwrap();
    store
        .migrate("proof-served", &root.public_key().to_hex())
        .await
        .unwrap();
    store.make_available().await.unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
        .await
        .unwrap();
    let fixture = seed(&store, &parts, cause).await;
    if cause.aborts() {
        abort_now(&fixture, cause).await;
    }
    let raw = if of_competitor {
        fixture.competitor.clone()
    } else {
        parts.raw.clone()
    };
    let txid = Transaction::from_binary(&raw).unwrap().id();
    let path = MerklePath::from_coinbase_txid(txid.parse().unwrap(), PROVEN_HEIGHT);
    let services = MockWalletServices::builder()
        .get_raw_tx_response(MockResponse::Success(GetRawTxResult {
            name: "mock".to_string(),
            txid,
            raw_tx: Some(raw),
            error: None,
            could_not_look: false,
        }))
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("mock".to_string()),
            merkle_path: Some(path.to_hex().unwrap()),
            header: None,
            error: None,
            notes: vec![],
        }))
        .is_utxo_response(MockResponse::Success(true))
        .build();
    WalletStorageProvider::set_services(&store, Arc::new(services));
    fixture
}

/// The unfail task asks a provider about a `failed` transaction and is
/// served its proof. A take is refused beside the verdict on record against
/// the transaction; the proof is not a take, and it is kept.
#[tokio::test]
async fn the_unfail_task_keeps_the_proof_it_is_served() {
    for word in ["invalid", "unfail"] {
        let f = served(Cause::Evidence, false).await;
        sqlx::query("UPDATE proven_tx_reqs SET status = ?, updated_at = ? WHERE txid = ?")
            .bind(word)
            .bind(chrono::Utc::now() - chrono::Duration::hours(2))
            .bind(&f.txid)
            .execute(f.store.writer())
            .await
            .unwrap();

        f.store.un_fail().await.unwrap();

        let r = read(&f, false).await;
        assert_eq!(r.row.as_deref(), Some("completed"), "{word}: {r:?}");
        assert_eq!(r.request.as_deref(), Some("completed"), "{word}: {r:?}");
        assert_eq!(r.own_output_spendable, Some(true), "{word}: {r:?}");
    }
}

/// The proof of the competitor that ends an action completes the store's own
/// `failed` row of that competitor, which no request asks about any more.
#[tokio::test]
async fn a_competitors_proof_completes_its_own_failed_row() {
    let f = served(Cause::Unmarked, true).await;
    let user = f.x.user_id.unwrap();
    let id = Transaction::from_binary(&f.competitor).unwrap().id();
    let row = insert_tx(&f.store, user, &id, "failed", &f.competitor, true).await;
    let output = insert_output(&f.store, user, row, &id, 0, 500, (false, None)).await;
    sqlx::query("UPDATE transactions SET status = 'unproven' WHERE txid = ?")
        .bind(&f.txid)
        .execute(f.store.writer())
        .await
        .unwrap();
    sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined', history = ? WHERE txid = ?")
        .bind(serde_json::json!({ "competitorsQueued": [id] }).to_string())
        .bind(&f.txid)
        .execute(f.store.writer())
        .await
        .unwrap();

    f.store.synchronize_transaction_statuses().await.unwrap();
    f.store.un_fail().await.unwrap();

    let word = |txid: String| {
        let store = f.store.clone();
        async move {
            sqlx::query_scalar::<_, String>("SELECT status FROM transactions WHERE txid = ?")
                .bind(txid)
                .fetch_one(store.pool())
                .await
                .unwrap()
        }
    };
    assert_eq!(word(f.txid.clone()).await, "failed", "it lost its coin");
    assert_eq!(word(id).await, "completed", "its own proof was served");
    let spendable: bool = sqlx::query_scalar("SELECT spendable FROM outputs WHERE output_id = ?")
        .bind(output)
        .fetch_one(f.store.pool())
        .await
        .unwrap();
    assert!(spendable, "a provider answered it unspent");
}
