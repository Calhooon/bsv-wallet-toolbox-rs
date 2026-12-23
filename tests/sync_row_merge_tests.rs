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

/// A request of `txid` on `s` with these JSON columns, stamped day 0.
async fn held_req(s: &StorageSqlx, txid: &str, history: &str, notify: &str, batch: Option<&str>) {
    let batch = batch.map_or("NULL".to_string(), |b| format!("'{b}'"));
    exec(s, &format!("INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,input_beef,batch,created_at,updated_at) VALUES ('{txid}','unmined',2,'{history}',1,'{notify}',X'aa',X'bb',{batch},{THEN},{THEN})")).await;
}

/// Alice's store and her id there.
async fn alices() -> (std::sync::Arc<StorageSqlx>, i64) {
    let s = store(DST).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    (s, u.user_id)
}

/// The sender's user row for Alice, whose number there is `user_id`.
fn sender(user_id: i64) -> TableUser {
    TableUser {
        user_id,
        identity_key: ALICE.to_string(),
        active_storage: None,
        created_at: at(0),
        updated_at: at(0),
    }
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

/// A held request keeps its status, attempts, link and bytes whatever the
/// chunk's says; the notes and the notify ids are united; a batch is taken
/// where none is held.
#[tokio::test]
async fn an_existing_request_is_merged_not_replaced() {
    let (s, user) = alices().await;
    let p = proof(7, 'a');
    let t = p.txid.clone();
    let mine = held_tx(&s, user, "held", &t, "unproven").await;
    held_req(
        &s,
        &t,
        r#"{"notes":[{"what":"a","when":"2026-01-01T00:00:00Z"}]}"#,
        &format!(r#"{{"transactionIds":[{mine}]}}"#),
        None,
    )
    .await;
    let mut theirs = request(3, &t, Some(7));
    theirs.status = ProvenTxReqStatus::Invalid;
    theirs.attempts = 99;
    theirs.raw_tx = Some(vec![]);
    theirs.history = r#"{"notes":[{"what":"a","when":"2026-01-01T00:00:00Z"},{"what":"b","when":"2026-01-02T00:00:00Z"}]}"#.to_string();
    theirs.notify = r#"{"transactionIds":[50]}"#.to_string();
    theirs.notified = true;
    theirs.batch = Some("B1".to_string());
    theirs.updated_at = at(30);
    let mut chunk = chunk_for(ALICE);
    chunk.proven_txs = Some(vec![p]);
    chunk.transactions = Some(vec![transaction(50, "theirs", Some(&"b".repeat(64)))]);
    chunk.proven_tx_reqs = Some(vec![theirs]);
    // The same chunk again adds nothing.
    apply(&s, chunk.clone()).await.unwrap();
    apply(&s, chunk).await.unwrap();
    let brought = count(
        &s,
        "SELECT transaction_id FROM transactions WHERE reference = 'theirs'",
    )
    .await;
    assert_eq!(
        req_row(&s, &t).await,
        (
            "unmined".to_string(),
            2,
            vec![0xaa],
            Some(vec![0xbb]),
            None,
            r#"{"notes":[{"what":"a","when":"2026-01-01T00:00:00Z"},{"what":"b","when":"2026-01-02T00:00:00Z"}]}"#.to_string(),
            format!(r#"{{"transactionIds":[{mine},{brought}]}}"#),
            Some("B1".to_string()),
        )
    );
    assert_eq!(count(&s, "SELECT notified FROM proven_tx_reqs").await, 0);
}

/// An older request's notes and notify ids are united too, and the held
/// stamp stands.
#[tokio::test]
async fn an_older_request_still_adds_its_notes() {
    let (s, _) = alices().await;
    let t = "a".repeat(64);
    let note = r#"{"notes":[{"what":"b","when":"2026-01-02T00:00:00Z"}]}"#;
    held_req(&s, &t, "{}", "{}", None).await;
    let mut theirs = request(3, &t, None);
    theirs.history = note.to_string();
    theirs.updated_at = at(-5);
    let mut chunk = chunk_for(ALICE);
    chunk.proven_tx_reqs = Some(vec![theirs]);
    apply(&s, chunk).await.unwrap();
    assert_eq!(req_row(&s, &t).await.5, note);
    let kept = "SELECT COUNT(*) FROM proven_tx_reqs WHERE updated_at LIKE '2026-01-01%'";
    assert_eq!(count(&s, kept).await, 1);
}

/// A request whose batch differs from the held one refuses the chunk.
#[tokio::test]
async fn a_request_with_another_batch_is_refused() {
    let (s, _) = alices().await;
    let t = "a".repeat(64);
    held_req(&s, &t, "{}", "{}", Some("B0")).await;
    let mut theirs = request(3, &t, None);
    theirs.batch = Some("B1".to_string());
    let mut chunk = chunk_for(ALICE);
    chunk.proven_tx_reqs = Some(vec![theirs]);
    assert_eq!(
        refusal(&apply(&s, chunk).await),
        format!("Sync error: sync chunk request {t} batch B1 differs from the held batch B0")
    );
    assert_eq!(req_row(&s, &t).await.7.as_deref(), Some("B0"));
}

/// A new request's status is stored in the reference's own words.
#[tokio::test]
async fn a_new_requests_status_is_stored_in_the_references_words() {
    use ProvenTxReqStatus::*;
    let (s, _) = alices().await;
    let mut chunk = chunk_for(ALICE);
    let rows = [DoubleSpend, InProgress, NotFound, NoSend, NonFinal]
        .into_iter()
        .enumerate()
        .map(|(i, status)| {
            let mut r = request(i as i64 + 1, &format!("{i}").repeat(64), None);
            r.status = status;
            r
        });
    chunk.proven_tx_reqs = Some(rows.collect());
    apply(&s, chunk).await.unwrap();
    let words: Vec<String> =
        ::sqlx::query_scalar("SELECT status FROM proven_tx_reqs ORDER BY txid")
            .fetch_all(s.pool())
            .await
            .unwrap();
    assert_eq!(
        words,
        [
            "doubleSpend",
            "inProgress",
            "notFound",
            "nosend",
            "nonfinal"
        ]
    );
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

/// The notes of `t` on `s` as (what, user, userId).
async fn note_users(s: &StorageSqlx, t: &str) -> Vec<(String, Option<i64>, Option<i64>)> {
    ::sqlx::query_as("SELECT n.value ->> 'what', n.value ->> 'user', n.value ->> 'userId' FROM proven_tx_reqs r, json_each(r.history, '$.notes') n WHERE r.txid = ? ORDER BY n.key")
        .bind(t)
        .fetch_all(s.pool())
        .await
        .unwrap()
}

/// A note names the sender's user by the sender's number; here it names the
/// same user by this store's. A user this sync does not bring has no number
/// here, so that note names none. The request comes in a later chunk than
/// the user row, as it does in a long sync.
#[tokio::test]
async fn a_notes_user_is_named_by_this_stores_number() {
    for held in [false, true] {
        let s = store(DST).await;
        s.find_or_insert_user(BOB).await.unwrap();
        s.find_or_insert_user(BOB.replace('b', "c").as_str())
            .await
            .unwrap();
        let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
        let t = "a".repeat(64);
        if held {
            held_req(&s, &t, "{}", "{}", None).await;
        }
        let mut first = chunk_for(ALICE);
        first.user = Some(sender(7));
        first.output_baskets = Some(vec![basket(1, "b")]);
        let mut r = request(3, &t, None);
        r.history = r#"{"notes":[{"when":"2026-01-01T00:00:00Z","what":"doorPost","user":7},{"when":"2026-01-02T00:00:00Z","what":"internalizeAction","userId":7},{"when":"2026-01-03T00:00:00Z","what":"doorPost","user":1}]}"#.to_string();
        let mut second = chunk_for(ALICE);
        second.proven_tx_reqs = Some(vec![r]);
        let mut later = args_for(ALICE);
        later.offsets[1].offset = 1;
        apply(&s, first).await.unwrap();
        // Twice: a note already here is not added again.
        for _ in 0..2 {
            s.process_sync_chunk(later.clone(), second.clone())
                .await
                .unwrap();
        }
        assert_eq!(
            note_users(&s, &t).await,
            [
                ("doorPost".to_string(), Some(u.user_id), None),
                ("internalizeAction".to_string(), None, Some(u.user_id)),
                ("doorPost".to_string(), None, None),
            ],
            "held {held}"
        );
    }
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

/// A `completed` transaction of `len` bytes that links no proof, its bytes
/// only in its request, which comes in the next chunk (or, `held`, that this
/// store already holds when the request comes): its status after each.
async fn bytes_in_the_request(len: usize, held: bool) -> [String; 2] {
    let (s, user) = alices().await;
    let raw = sixty_four::tx_of_len(len, 0x51);
    let txid = sixty_four::txid_of(&raw);
    if held {
        exec(&s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,txid,created_at,updated_at) VALUES ({user},'completed','r',0,0,'held','{txid}',{THEN},{THEN})")).await;
    } else {
        let mut t = transaction(5, "r", Some(&txid));
        t.status = TransactionStatus::Completed;
        let mut first = chunk_for(ALICE);
        first.transactions = Some(vec![t]);
        apply(&s, first).await.unwrap();
    }
    let before = status_of(&s, "r").await;
    let mut r = request(3, &txid, None);
    r.status = ProvenTxReqStatus::Completed;
    r.raw_tx = Some(raw);
    let mut second = chunk_for(ALICE);
    second.proven_tx_reqs = Some(vec![r]);
    apply(&s, second).await.unwrap();
    [before, status_of(&s, "r").await]
}

/// No path proves a transaction of exactly 64 bytes, so it is not
/// `completed` once its bytes are here, whichever row brought them.
#[tokio::test]
async fn a_64_byte_transaction_is_unproven_once_its_request_brings_its_bytes() {
    for held in [false, true] {
        assert_eq!(
            bytes_in_the_request(64, held).await,
            ["completed", "unproven"],
            "held {held}"
        );
        assert_eq!(
            bytes_in_the_request(65, held).await,
            ["completed", "completed"],
            "held {held}"
        );
    }
}
