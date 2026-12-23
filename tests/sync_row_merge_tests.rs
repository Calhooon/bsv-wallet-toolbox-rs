//! What a chunk's row does to the row of it this store holds: a held row's
//! evidence is never lost to an incoming row that knows less. The status of a
//! transaction beside a proof has its own tables (`sync_merge_table_tests`,
//! `sync_merge_no_link_tests`, `sync_merge_completed_tests`).
#![cfg(feature = "sqlite")]

use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::StorageSqlx;

mod sync_support;
use sync_support::*;

const THEN: &str = "'2026-01-01 00:00:00'";

/// Alice's transaction `reference` of `txid` on `s`, `status`, bytes `aa`
/// and bundle `bb`, stamped day 10; its id.
async fn held_tx(s: &StorageSqlx, user: i64, reference: &str, txid: &str, status: &str) -> i64 {
    let day = "'2026-01-11 00:00:00'";
    exec(s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,txid,raw_tx,input_beef,created_at,updated_at) VALUES ({user},'{status}','{reference}',0,0,'held','{txid}',X'aa',X'bb',{day},{day})")).await
}

/// Alice's store and her id there.
async fn alices() -> (std::sync::Arc<StorageSqlx>, i64) {
    let s = store(DST).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    (s, u.user_id)
}

async fn apply(s: &StorageSqlx, chunk: SyncChunk) -> bsv_wallet_toolbox_rs::Result<()> {
    s.process_sync_chunk(args_for(ALICE), chunk)
        .await
        .map(|_| ())
}

async fn status_of(s: &StorageSqlx, reference: &str) -> String {
    ::sqlx::query_scalar("SELECT status FROM transactions WHERE reference = ?")
        .bind(reference)
        .fetch_one(s.pool())
        .await
        .unwrap()
}

/// An older transaction row that links a proof where the held one links none
/// brings its proof evidence alone, `completed` only beside a proof this
/// store has checked; an older row without a link changes nothing.
#[tokio::test]
async fn an_older_transaction_row_merges_only_its_proof_evidence() {
    let (s, user) = alices().await;
    let p = proof(7, 'a');
    let quiet = "b".repeat(64);
    held_tx(&s, user, "r-proof", &p.txid, "unproven").await;
    held_tx(&s, user, "r-quiet", &quiet, "unproven").await;
    let mut proven = transaction(5, "r-proof", Some(&p.txid));
    proven.status = TransactionStatus::Completed;
    proven.proof_txid = Some(p.txid.clone());
    proven.raw_tx = Some(p.raw_tx.clone());
    proven.description = "theirs".to_string();
    proven.updated_at = at(5);
    let mut quiet_row = transaction(6, "r-quiet", Some(&quiet));
    quiet_row.status = TransactionStatus::Failed;
    quiet_row.updated_at = at(5);
    let mut chunk = chunk_for(ALICE);
    chunk.proven_txs = Some(vec![p.clone()]);
    chunk.transactions = Some(vec![proven, quiet_row]);
    apply(&s, chunk).await.unwrap();
    let rows: Vec<(String, String, Option<String>, Vec<u8>)> = ::sqlx::query_as(
        "SELECT t.status, t.description, p.txid, t.raw_tx FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id ORDER BY t.reference",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    let row = |link| ("unproven".to_string(), "held".to_string(), link, vec![0xaa]);
    assert_eq!(rows, [row(Some(p.txid)), row(None)]);
}

/// A newer row that says `completed` and names a proof this store does not
/// hold leaves a held `failed`.
#[tokio::test]
async fn a_completed_row_without_its_proof_leaves_a_held_failed() {
    let (s, user) = alices().await;
    let t = proof(7, 'a').txid;
    held_tx(&s, user, "r", &t, "failed").await;
    let mut theirs = transaction(5, "r", Some(&t));
    theirs.status = TransactionStatus::Completed;
    theirs.proof_txid = Some(t.clone());
    theirs.updated_at = at(30);
    let mut chunk = chunk_for(ALICE);
    chunk.transactions = Some(vec![theirs]);
    apply(&s, chunk).await.unwrap();
    assert_eq!(status_of(&s, "r").await, "failed");
}

/// A newer row of the same transaction that carries no bytes leaves the held
/// ones; one of another transaction does not.
#[tokio::test]
async fn a_newer_row_without_bytes_leaves_the_held_ones() {
    let (s, user) = alices().await;
    let (same, moved, next) = ("a".repeat(64), "b".repeat(64), "c".repeat(64));
    held_tx(&s, user, "r1", &same, "unproven").await;
    held_tx(&s, user, "r2", &moved, "unproven").await;
    let rows = [(5, "r1", &same), (6, "r2", &next)].map(|(id, reference, txid)| {
        let mut t = transaction(id, reference, Some(txid));
        t.updated_at = at(30);
        t
    });
    let mut chunk = chunk_for(ALICE);
    chunk.transactions = Some(rows.to_vec());
    apply(&s, chunk).await.unwrap();
    type Bytes = Option<Vec<u8>>;
    let bytes: Vec<(String, Bytes, Bytes)> = ::sqlx::query_as(
        "SELECT description, raw_tx, input_beef FROM transactions ORDER BY reference",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    assert_eq!(
        bytes,
        [
            ("synced".to_string(), Some(vec![0xaa]), Some(vec![0xbb])),
            ("synced".to_string(), None, None)
        ]
    );
}

/// A newer output row that carries no `purpose` says nothing of it: a
/// received coin stays one. One that carries it is taken.
#[tokio::test]
async fn a_newer_output_without_a_purpose_keeps_the_stored_one() {
    let (s, user) = alices().await;
    let t = "a".repeat(64);
    let tx = held_tx(&s, user, "r", &t, "completed").await;
    exec(&s, &format!("INSERT INTO outputs (user_id,transaction_id,spendable,change,vout,satoshis,provided_by,purpose,type,txid,locking_script,created_at,updated_at) VALUES ({user},{tx},1,1,0,1000,'storage','receive','P2PKH','{t}',X'51',{THEN},{THEN})")).await;
    for (day, purpose, want) in [
        (9, None, ("storage", "receive")),
        (10, Some("change"), ("you", "change")),
    ] {
        let mut out = output_row(9, 5, &t);
        out.purpose = purpose.map(str::to_string);
        out.updated_at = at(day);
        let mut chunk = chunk_for(ALICE);
        chunk.outputs = Some(vec![out]);
        apply(&s, chunk).await.unwrap();
        let got: (String, String) = ::sqlx::query_as("SELECT provided_by, purpose FROM outputs")
            .fetch_one(s.pool())
            .await
            .unwrap();
        assert_eq!((got.0.as_str(), got.1.as_str()), want, "day {day}");
    }
}
