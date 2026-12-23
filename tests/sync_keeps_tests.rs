//! A sync never takes back what a store established for itself, and never
//! stops a backup: a checked proof, one row a txid, a request's batch, a
//! spent coin, a purpose and a history. The status of a transaction has its
//! own tables (`sync_merge_table_tests`).
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_wallet_toolbox_rs::managers::WalletStorageManager;
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::StorageSqlx;

mod proof_fixture;
mod sync_support;
use proof_fixture::{checked_proof_row, held_at, mined, mined_at, row, w_store, Headers, Tracker};
use sync_support::*;

const D1: &str = "'2026-01-02T00:00:00.000Z'";
const D9: &str = "'2026-01-10T00:00:00.000Z'";

async fn alices(sik: &str) -> (Arc<StorageSqlx>, i64) {
    let s = store(sik).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    s.update_user_active_storage(u.user_id, SRC).await.unwrap();
    (s, u.user_id)
}

async fn sync(from: &Arc<StorageSqlx>, to: &Arc<StorageSqlx>) {
    let from = from.clone() as Arc<dyn MonitorStorage>;
    WalletStorageManager::new(ALICE.into(), Some(from), None)
        .sync_to_writer(ALICE, to.clone() as Arc<dyn MonitorStorage>)
        .await
        .unwrap();
}

/// The first chunk of a run.
async fn apply(s: &StorageSqlx, chunk: SyncChunk) {
    s.process_sync_chunk(args_for(ALICE), chunk).await.unwrap();
}

/// A later chunk of the same run.
async fn apply_later(s: &StorageSqlx, chunk: SyncChunk) {
    let mut args = args_for(ALICE);
    args.offsets[4].offset = 1;
    s.process_sync_chunk(args, chunk).await.unwrap();
}

/// A coin of 1000 received in transaction `n` under `reference`: the
/// transaction's id and the output's.
async fn received(s: &StorageSqlx, u: i64, n: u8, reference: &str, day: &str) -> (i64, i64) {
    let (txid, raw, _, _) = mined(n);
    let b = s
        .find_or_create_default_basket(u)
        .await
        .unwrap()
        .basket_id;
    let raw = hex::encode(raw);
    let t = exec(s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES ({u},'completed','{reference}',0,1000,1,0,'recv','{txid}',X'{raw}',{day},{day})")).await;
    let o = exec(s, &format!("INSERT INTO outputs (user_id,transaction_id,basket_id,spendable,change,vout,satoshis,provided_by,purpose,type,txid,derivation_prefix,derivation_suffix,script_length,script_offset,locking_script,created_at,updated_at) VALUES ({u},{t},{b},1,1,0,1000,'storage','receive','P2PKH','{txid}','cA==','cw==',1,0,X'51',{day},{day})")).await;
    (t, o)
}

/// A transaction `status` under `reference` that spends output 0 of `n`: its
/// row to send, its bytes naming the coin.
fn spend_of(n: u8, id: i64, reference: &str, status: TransactionStatus) -> TableTransaction {
    let mut raw = mined(200).1;
    let mut source = hex::decode(mined(n).0).unwrap();
    source.reverse();
    raw[5..37].copy_from_slice(&source);
    raw[37..41].copy_from_slice(&0u32.to_le_bytes());
    let mut t = transaction(id, reference, Some(&sixty_four::txid_of(&raw)));
    t.raw_tx = Some(raw);
    t.status = status;
    t.is_outgoing = true;
    t.updated_at = at(8);
    t
}

/// How many coins `listOutputs` answers.
async fn listed(s: &StorageSqlx, u: i64) -> u32 {
    let args = serde_json::from_value(serde_json::json!({"basket": "default"})).unwrap();
    let auth = AuthId::with_user_id(ALICE, u);
    let r = s.list_outputs(&auth, args).await.unwrap();
    assert_eq!(r.total_outputs as usize, r.outputs.len());
    r.total_outputs as u32
}

/// Each output as (spendable, its spender's reference).
async fn coins(s: &StorageSqlx) -> Vec<(bool, Option<String>)> {
    ::sqlx::query_as("SELECT o.spendable, t.reference FROM outputs o LEFT JOIN transactions t ON t.transaction_id = o.spent_by ORDER BY o.output_id")
        .fetch_all(s.pool())
        .await
        .unwrap()
}

/// The coin's row of the sender for transaction `n` (its number there 5).
fn coin(n: u8, day: i64, spendable: bool, spent_by: Option<i64>) -> TableOutput {
    let mut o = output_row(9, 5, &mined(n).0);
    o.spendable = spendable;
    o.spent_by = spent_by;
    o.updated_at = at(day);
    o
}

fn outputs(row: TableOutput) -> SyncChunk {
    let mut c = chunk_for(ALICE);
    c.outputs = Some(vec![row]);
    c
}

fn transactions(rows: Vec<TableTransaction>) -> SyncChunk {
    let mut c = chunk_for(ALICE);
    c.transactions = Some(rows);
    c
}

// 2. A proof this store checked.

/// A newer proof row of another block replaces a held one this store has not
/// checked, and leaves one it has.
#[tokio::test]
async fn a_checked_proof_is_not_written_over() {
    for (checked, height) in [(true, 100), (false, 101)] {
        let w = w_store(Tracker::None, &Arc::new(Headers::default())).await;
        checked_proof_row(&w, 1).await;
        if !checked {
            exec(&w, "DELETE FROM proof_root_checks").await;
        }
        let (txid, raw_tx, merkle_path, merkle_root) = mined_at(1, 101);
        let mut p = proof(7, 'a');
        p.height = 101;
        p.updated_at = at(30);
        (p.txid, p.raw_tx, p.merkle_path, p.merkle_root) = (txid, raw_tx, merkle_path, merkle_root);
        let mut chunk = chunk_for(ALICE);
        chunk.proven_txs = Some(vec![p]);
        apply(&w, chunk).await;
        let (got, path): (i64, Vec<u8>) =
            ::sqlx::query_as("SELECT height, merkle_path FROM proven_txs")
                .fetch_one(w.pool())
                .await
                .unwrap();
        assert_eq!(got, height, "checked {checked}");
        assert_eq!(path, mined_at(1, height as u32).2, "checked {checked}");
    }
}

// 3. One txid, one row a user.

/// Two stores that each received a txid under a reference of their own hold
/// one row of it after a sync either way, under the reference each held, and
/// its coin once.
#[tokio::test]
async fn a_txid_under_two_references_is_one_row_and_one_coin() {
    let (a, ua) = alices(SRC).await;
    let (b, ub) = alices(DST).await;
    received(&a, ua, 1, "refA", D1).await;
    received(&b, ub, 1, "refB", D9).await;
    for (from, to, u, stands) in [(&a, &b, ub, "refB"), (&b, &a, ua, "refA")] {
        sync(from, to).await;
        let references: Vec<String> = ::sqlx::query_scalar("SELECT reference FROM transactions")
            .fetch_all(to.pool())
            .await
            .unwrap();
        assert_eq!(references, [stands]);
        assert_eq!(count(to, "SELECT COUNT(*) FROM outputs").await, 1);
        assert_eq!(listed(to, u).await, 1);
    }
}

/// A store that already holds two rows of one txid keeps both: each of the
/// sender's rows goes to the one of its reference, else to the first.
#[tokio::test]
async fn a_store_that_holds_a_txid_twice_keeps_its_two_rows() {
    let (b, ub) = alices(DST).await;
    received(&b, ub, 1, "refA", D1).await;
    received(&b, ub, 1, "refB", D1).await;
    let rows = [(5, "refB"), (6, "refC")].map(|(id, reference)| {
        let mut t = transaction(id, reference, Some(&mined(1).0));
        t.description = format!("from {reference}");
        t.updated_at = at(20);
        t
    });
    apply(&b, transactions(rows.to_vec())).await;
    let held: Vec<(String, String)> =
        ::sqlx::query_as("SELECT reference, description FROM transactions ORDER BY reference")
            .fetch_all(b.pool())
            .await
            .unwrap();
    let want = [("refA", "from refC"), ("refB", "from refB")];
    assert_eq!(held, want.map(|(r, d)| (r.to_string(), d.to_string())));
}

// 4. A backup never stops for a batch.

/// A request sent again in a second group send is backed up with its new
/// batch, and so is what comes after it.
#[tokio::test]
async fn a_request_sent_again_in_a_new_batch_is_backed_up() {
    let (a, ua) = alices(SRC).await;
    let (b, _) = alices(DST).await;
    let mut ids = vec![];
    for n in 1..=3u8 {
        let (txid, raw, _, _) = mined(n);
        let raw = hex::encode(raw);
        exec(&a, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES ({ua},'nosend','r{n}',1,-1,1,0,'pay','{txid}',X'{raw}',{D1},{D1})")).await;
        exec(&a, &format!("INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,input_beef,created_at,updated_at) VALUES ('{txid}','nosend',0,'{{}}',0,'{{}}',X'{raw}',X'0100beef0000',{D1},{D1})")).await;
        ids.push(txid);
    }
    let batch = "SELECT batch FROM proven_tx_reqs ORDER BY txid";
    for set in [[0, 1], [0, 2]] {
        let args = StorageProcessActionArgs {
            is_new_tx: false,
            is_send_with: true,
            is_no_send: false,
            is_delayed: true,
            reference: None,
            txid: None,
            raw_tx: None,
            send_with: set.map(|i: usize| ids[i].clone()).to_vec(),
        };
        let auth = AuthId::with_user_id(ALICE, ua);
        a.process_action(&auth, args).await.unwrap();
        sync(&a, &b).await;
        let [sent, held] = [&a, &b].map(|s| async {
            let rows: Vec<Option<String>> =
                ::sqlx::query_scalar(batch).fetch_all(s.pool()).await.unwrap();
            rows
        });
        assert_eq!(held.await, sent.await);
    }
    received(&a, ua, 9, "later", D9).await;
    sync(&a, &b).await;
    let later = "SELECT COUNT(*) FROM transactions WHERE reference = 'later'";
    assert_eq!(count(&b, later).await, 1);
}

/// The newer row's batch stands; a row that names none, or an empty one,
/// changes none.
#[tokio::test]
async fn the_newer_rows_batch_stands() {
    let t = "a".repeat(64);
    for (held, theirs, day, want) in [
        (Some("B0"), Some("B1"), 30, Some("B1")),
        (Some("B0"), Some("B1"), -5, Some("B0")),
        (Some("B0"), None, 30, Some("B0")),
        (Some("B0"), Some(""), 30, Some("B0")),
        (None, Some("B1"), -5, Some("B1")),
        (Some(""), Some("B1"), -5, Some("B1")),
        (None, Some(""), 30, None),
    ] {
        let (s, _) = alices(DST).await;
        let batch = held.map_or("NULL".to_string(), |b| format!("'{b}'"));
        exec(&s, &format!("INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,batch,created_at,updated_at) VALUES ('{t}','unmined',2,'{{}}',1,'{{}}',X'aa',{batch},{D1},{D1})")).await;
        let mut r = request(3, &t, None);
        r.batch = theirs.map(str::to_string);
        r.updated_at = at(day);
        let mut chunk = chunk_for(ALICE);
        chunk.proven_tx_reqs = Some(vec![r]);
        apply(&s, chunk).await;
        let got = req_row(&s, &t).await.7;
        assert_eq!(got.as_deref(), want, "{held:?} {theirs:?} day {day}");
    }
}

/// A request with no batch is read, and sent, as one with none.
#[tokio::test]
async fn a_request_with_no_batch_reads_as_none() {
    for stored in ["NULL", "''"] {
        let (s, u) = alices(SRC).await;
        let (txid, ..) = mined(1);
        received(&s, u, 1, "r", D1).await;
        exec(&s, &format!("INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,batch,created_at,updated_at) VALUES ('{txid}','unmined',0,'{{}}',0,'{{}}',X'aa',{stored},{D1},{D1})")).await;
        let sent = s.get_sync_chunk(args_for(ALICE)).await.unwrap();
        assert_eq!(sent.proven_tx_reqs.unwrap()[0].batch, None, "{stored}");
        let read = s
            .find_proven_tx_reqs(FindProvenTxReqsArgs::default())
            .await
            .unwrap();
        assert_eq!(read[0].batch, None, "{stored}");
    }
}

// 6. A purpose and a history.

/// An empty purpose is no purpose: the stored one stays, and `provided_by`.
#[tokio::test]
async fn an_empty_purpose_keeps_the_stored_one() {
    let (s, u) = alices(DST).await;
    received(&s, u, 1, "r", D1).await;
    let mut o = coin(1, 9, true, None);
    o.purpose = Some(String::new());
    apply(&s, outputs(o)).await;
    let got: (String, String) = ::sqlx::query_as("SELECT provided_by, purpose FROM outputs")
        .fetch_one(s.pool())
        .await
        .unwrap();
    assert_eq!(got, ("storage".to_string(), "receive".to_string()));
}

/// Every note of a history that arrives is kept beside the held ones, a
/// second time adding none.
#[tokio::test]
async fn a_history_with_more_notes_is_united() {
    const A: &str = r#"{"what":"a","when":"2026-01-01T00:00:00Z"}"#;
    const A_MORE: &str = r#"{"what":"a","when":"2026-01-01T00:00:00Z","x":1}"#;
    const B: &str = r#"{"what":"b","when":"2026-01-02T00:00:00Z"}"#;
    let of = |notes: &[&str]| format!(r#"{{"notes":[{}]}}"#, notes.join(","));
    for (held, theirs, want) in [
        (of(&[A]), of(&[A, A_MORE, B]), of(&[A, A_MORE, B])),
        (of(&[A]), of(&[A_MORE]), of(&[A_MORE])),
        (of(&[A_MORE]), of(&[A]), of(&[A_MORE])),
        (String::new(), of(&[A, B]), of(&[A, B])),
        (r#"{"notes":null}"#.to_string(), of(&[A, B]), of(&[A, B])),
        (
            "[]".to_string(),
            of(&[A]),
            format!(r#"{{"notes":[{A}],"previous":"[]"}}"#),
        ),
    ] {
        let (s, _) = alices(DST).await;
        let t = "a".repeat(64);
        exec(&s, &format!("INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,created_at,updated_at) VALUES ('{t}','unmined',2,'{held}',1,'{{}}',X'aa',{D1},{D1})")).await;
        let mut r = request(3, &t, None);
        r.history = theirs;
        let mut chunk = chunk_for(ALICE);
        chunk.proven_tx_reqs = Some(vec![r]);
        for _ in 0..2 {
            apply(&s, chunk.clone()).await;
            let got: serde_json::Value =
                serde_json::from_str(&req_row(&s, &t).await.5).expect(&held);
            assert_eq!(got, serde_json::from_str::<serde_json::Value>(&want).unwrap());
        }
    }
}
