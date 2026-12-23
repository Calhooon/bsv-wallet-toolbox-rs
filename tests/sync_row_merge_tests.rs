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
