//! A sync never takes back what a store established for itself, and never
//! stops a backup: a checked proof, one row a txid, a request's batch, a
//! spent coin, a purpose and a history. The status of a transaction has its
//! own tables (`sync_merge_table_tests`).
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::managers::WalletStorageManager;
use bsv_wallet_toolbox_rs::monitor::Monitor;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::StorageSqlx;

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/insertion.rs"]
mod insertion;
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

/// The first chunk of a run of the sender `from`.
async fn apply_from(s: &StorageSqlx, from: &str, mut chunk: SyncChunk) {
    let mut args = args_for(ALICE);
    args.from_storage_identity_key = from.to_string();
    chunk.from_storage_identity_key = from.to_string();
    s.process_sync_chunk(args, chunk).await.unwrap();
}

/// The chunk that ends a run of the sender `from`.
async fn end_run(s: &StorageSqlx, from: &str) {
    apply_from(s, from, chunk_for(ALICE)).await;
}

/// One pass of the `Monitor`, a provider answering every outpoint `unspent`,
/// or spent with proof.
async fn monitor_pass(s: &StorageSqlx, unspent: bool) {
    let services = MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(unspent))
        .spends_are_proven(true)
        .build();
    Monitor::new(Arc::new(s.clone()), Arc::new(services))
        .run_once()
        .await
        .unwrap();
}

/// A coin of 1000 received in transaction `n` under `reference`: the
/// transaction's id and the output's.
async fn received(s: &StorageSqlx, u: i64, n: u8, reference: &str, day: &str) -> (i64, i64) {
    let (txid, raw, _, _) = mined(n);
    let b = s.find_or_create_default_basket(u).await.unwrap().basket_id;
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

/// A transaction not signed yet has no txid, sent empty or not at all: each
/// is a row of its own, found again by its reference, and an output that
/// names an empty txid belongs to none of them.
#[tokio::test]
async fn an_empty_txid_is_no_txid() {
    let (s, _) = alices(DST).await;
    let unsigned = |id, reference, txid| {
        let mut t = transaction(id, reference, txid);
        t.status = TransactionStatus::Unsigned;
        t
    };
    for day in [1, 2] {
        let mut rows = vec![
            unsigned(5, "u1", Some("")),
            unsigned(6, "u2", Some("")),
            unsigned(7, "u3", None),
        ];
        rows.iter_mut().for_each(|t| t.updated_at = at(day));
        let mut chunk = transactions(rows);
        chunk.outputs = Some(vec![output_row(9, 99, "")]);
        apply(&s, chunk).await;
        let held: Vec<(String, Option<String>)> =
            ::sqlx::query_as("SELECT reference, txid FROM transactions ORDER BY reference")
                .fetch_all(s.pool())
                .await
                .unwrap();
        let want = ["u1", "u2", "u3"].map(|r| (r.to_string(), None));
        assert_eq!(held, want, "day {day}");
        assert_eq!(count(&s, "SELECT COUNT(*) FROM outputs").await, 0);
    }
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
            let rows: Vec<Option<String>> = ::sqlx::query_scalar(batch)
                .fetch_all(s.pool())
                .await
                .unwrap();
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

// 5. A spent coin stays spent.

/// The sender spent the coin; the receiver holds it unspent, under the same
/// reference or its own, its row older or newer than the spend.
#[tokio::test]
async fn a_coin_the_sender_spent_is_not_listed() {
    for reference in ["refA", "refB"] {
        for held_day in [D1, "'2026-01-20T00:00:00.000Z'"] {
            let (a, ua) = alices(SRC).await;
            let (b, ub) = alices(DST).await;
            let (_, o) = received(&a, ua, 1, "refA", D1).await;
            received(&b, ub, 1, reference, held_day).await;
            let sp = exec(&a, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,txid,created_at,updated_at) VALUES ({ua},'unproven','spend',1,-1,'x','{}',{D9},{D9})", "d".repeat(64))).await;
            exec(&a, &format!("UPDATE outputs SET spendable=0, spent_by={sp}, updated_at={D9} WHERE output_id={o}")).await;
            sync(&a, &b).await;
            assert_eq!((listed(&a, ua).await, listed(&b, ub).await), (0, 0));
            let spent = (false, Some("spend".to_string()));
            assert_eq!(coins(&b).await, [spent], "{reference} {held_day}");
        }
    }
}

/// A coin this store spent stays spent by the same transaction whatever a
/// row that names no spender known here says, and once that transaction is
/// failed here too: the chain opens it, no row does.
#[tokio::test]
async fn a_held_spender_is_not_cleared() {
    for (spender, day, spendable, spent_by, want) in [
        ("unproven", 30, false, None, (false, Some("mine"))),
        ("unproven", 30, false, Some(999), (false, Some("mine"))),
        ("unproven", 30, true, None, (false, Some("mine"))),
        ("unproven", -5, false, Some(999), (false, Some("mine"))),
        ("failed", 30, false, None, (false, Some("mine"))),
        ("failed", 30, true, None, (false, Some("mine"))),
        ("failed", -5, true, None, (false, Some("mine"))),
    ] {
        let (s, u) = alices(DST).await;
        let (_, o) = received(&s, u, 1, "r", D1).await;
        let sp = exec(&s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,txid,created_at,updated_at) VALUES ({u},'{spender}','mine',1,-1,'x','{}',{D1},{D1})", "c".repeat(64))).await;
        exec(
            &s,
            &format!("UPDATE outputs SET spendable=0, spent_by={sp} WHERE output_id={o}"),
        )
        .await;
        apply(&s, outputs(coin(1, day, spendable, spent_by))).await;
        let want = (want.0, want.1.map(str::to_string));
        let case = format!("{spender} {day} {spendable} {spent_by:?}");
        assert_eq!(coins(&s).await, [want], "{case}");
    }
}

/// The sender offers a coin again while its spender is still live here: the
/// coin stays spent. Once the spender is failed here the same row, of the
/// date the coin's row has by then, does not open it: the chain does.
#[tokio::test]
async fn a_coin_offered_again_on_the_same_date_returns_on_the_chains_word() {
    let (s, u) = alices(DST).await;
    received(&s, u, 1, "r", D1).await;
    let mut spender = transaction(6, "spend", None);
    let mut first = transactions(vec![spender.clone()]);
    first.outputs = Some(vec![coin(1, 5, false, Some(6))]);
    apply(&s, first).await;
    let spent = [(false, Some("spend".to_string()))];
    let offered = outputs(coin(1, 9, true, None));
    for _ in 0..2 {
        apply(&s, offered.clone()).await;
        assert_eq!(coins(&s).await, spent);
    }
    spender.status = TransactionStatus::Failed;
    spender.updated_at = at(9);
    let mut next = transactions(vec![spender]);
    next.outputs = offered.outputs;
    apply(&s, next).await;
    end_run(&s, SRC).await;
    assert_eq!(coins(&s).await, spent);
    monitor_pass(&s, true).await;
    assert_eq!(coins(&s).await, [(true, None)]);
}

/// An older row whose spender has not come closes a coin offered here; one
/// that names none leaves it, for this store may have released it since.
#[tokio::test]
async fn an_older_row_closes_an_offered_coin_only_by_a_named_spender() {
    for (spent_by, offered) in [(Some(999), false), (None, true)] {
        let (s, u) = alices(DST).await;
        received(&s, u, 1, "r", D9).await;
        apply(&s, outputs(coin(1, 5, false, spent_by))).await;
        assert_eq!(coins(&s).await, [(offered, None)], "{spent_by:?}");
    }
}

/// A coin that names a spender not sent yet is stored closed, new or held,
/// and takes its spender when that transaction comes, in a later chunk or
/// after a run that starts over. One that is failed here is recorded too: it
/// holds the coin until the chain answers (the test below).
#[tokio::test]
async fn a_coin_takes_its_spender_when_it_arrives() {
    for held in [false, true] {
        for spendable in [false, true] {
            let (s, u) = alices(DST).await;
            let parent = transaction(5, "r", Some(&mined(1).0));
            if held {
                received(&s, u, 1, "r", D1).await;
            }
            apply(&s, transactions(vec![parent.clone()])).await;
            let row = coin(1, 9, spendable, Some(6));
            apply_later(&s, outputs(row.clone())).await;
            assert_eq!(coins(&s).await, [(false, None)], "held {held}");
            let mut spender = transaction(6, "spend", None);
            spender.status = TransactionStatus::Failed;
            apply_later(&s, transactions(vec![spender.clone()])).await;
            let spent = [(false, Some("spend".to_string()))];
            assert_eq!(coins(&s).await, spent, "held {held}");
            assert_eq!(waiting(&s).await, 0, "held {held}");
            spender.status = TransactionStatus::Unsigned;
            spender.updated_at = at(1);
            if held {
                apply_later(&s, transactions(vec![spender])).await;
            } else {
                // The next run sends every row again.
                let mut again = transactions(vec![parent, spender]);
                again.outputs = Some(vec![coin(1, 9, false, Some(6))]);
                apply(&s, again).await;
            }
            assert_eq!(coins(&s).await, spent, "held {held}");
        }
    }
}

/// A coin whose spender arrives failed, after it, returns on the chain's word.
#[tokio::test]
async fn a_coin_whose_spender_arrives_failed_returns_on_the_chains_word() {
    let (s, u) = alices(DST).await;
    received(&s, u, 1, "r", D1).await;
    apply(&s, outputs(coin(1, 9, false, Some(6)))).await;
    let mut spender = spend_of(1, 6, "spend", TransactionStatus::Failed);
    spender.updated_at = at(9);
    apply_later(&s, transactions(vec![spender])).await;
    end_run(&s, SRC).await;
    assert_eq!(listed(&s, u).await, 0);
    monitor_pass(&s, true).await;
    assert_eq!(coins(&s).await, [(true, None)]);
}

/// A completed spender whose own bytes were purged is matched to its coin by
/// those of its proof row.
#[tokio::test]
async fn a_held_coin_takes_a_spender_whose_bytes_only_its_proof_row_has() {
    let (s, u) = alices(DST).await;
    received(&s, u, 1, "r", D9).await;
    let mut spend = spend_of(1, 6, "spend", TransactionStatus::Completed);
    let txid = spend.txid.clone().unwrap();
    let (path, merkle_root) = sixty_four::path_of(&txid);
    let mut p = proof(7, 'a');
    (p.merkle_path, p.merkle_root) = (path.to_binary().unwrap(), merkle_root);
    p.raw_tx = spend.raw_tx.take().unwrap();
    p.txid = txid.clone();
    spend.proof_txid = Some(txid);
    let mut chunk = transactions(vec![spend]);
    chunk.proven_txs = Some(vec![p]);
    apply(&s, chunk).await;
    end_run(&s, SRC).await;
    assert_eq!(coins(&s).await, [(false, Some("spend".to_string()))]);
}

/// A sender that names no spender (0.13.10) still sends the spending
/// transaction's bytes: the held coin it spends takes it.
#[tokio::test]
async fn a_held_coin_takes_the_spender_whose_bytes_spend_it() {
    for (status, want) in [
        (TransactionStatus::Unproven, (false, Some("spend"))),
        (TransactionStatus::Failed, (true, None)),
    ] {
        let (s, u) = alices(DST).await;
        received(&s, u, 1, "r", D9).await;
        let mut chunk = transactions(vec![spend_of(1, 6, "spend", status)]);
        chunk.outputs = Some(vec![coin(1, 5, status == TransactionStatus::Failed, None)]);
        apply(&s, chunk).await;
        let open = status == TransactionStatus::Failed;
        assert_eq!(coins(&s).await, [(open, None)], "within the run");
        end_run(&s, SRC).await;
        let want = (want.0, want.1.map(str::to_string));
        assert_eq!(coins(&s).await, [want], "{status:?}");
    }
}

/// This store holds the coin's transaction `failed`; the sender holds it
/// live, the coin spent. The status review completes the transaction on its
/// proof and leaves the coin closed, its spender named or not. A coin the
/// sender closed for its own `failed` transaction is opened by the review.
#[tokio::test]
async fn the_review_does_not_open_a_coin_the_sender_spent() {
    for (theirs, spent_by, open) in [
        (TransactionStatus::Completed, Some(999), false),
        (TransactionStatus::Completed, None, false),
        (TransactionStatus::Failed, None, true),
    ] {
        for held_day in [D1, "'2026-01-20T00:00:00.000Z'"] {
            let headers = Arc::new(Headers::default());
            headers.carry(1);
            let w = w_store(Tracker::Confirms, &headers).await;
            held_at(&w, 1, "failed", "r", held_day).await;
            exec(&w, "UPDATE outputs SET spendable = 0").await;
            let (txid, raw_tx, merkle_path, merkle_root) = mined(1);
            let mut p = proof(7, 'a');
            p.height = 100;
            (p.txid, p.raw_tx, p.merkle_path, p.merkle_root) =
                (txid.clone(), raw_tx.clone(), merkle_path, merkle_root);
            let mut t = transaction(5, "r", Some(&txid));
            t.status = theirs;
            t.proof_txid = Some(txid.clone());
            t.updated_at = at(8);
            let mut first = transactions(vec![t]);
            first.proven_txs = Some(vec![p]);
            apply(&w, first).await;
            let mut second = outputs(coin(1, 8, false, spent_by));
            let mut r = request(3, &txid, Some(7));
            r.status = ProvenTxReqStatus::Completed;
            r.raw_tx = Some(raw_tx);
            second.proven_tx_reqs = Some(vec![r]);
            apply_later(&w, second).await;
            MonitorStorage::review_status(&*w).await.unwrap();
            let case = format!("{theirs:?} {spent_by:?} held {held_day}");
            assert_eq!(row(&w, "r").await, "completed:linked", "{case}");
            assert_eq!(coins(&w).await, [(open, None)], "{case}");
        }
    }
}

/// A coin the sender closed and names no spender of takes the one whose
/// bytes come in the same run, in the coin's own chunk or in an earlier one,
/// at the end of the run.
#[tokio::test]
async fn a_new_coin_takes_the_spender_whose_bytes_came_before_it() {
    for one_chunk in [true, false] {
        let (s, _) = alices(DST).await;
        let parent = transaction(5, "r", Some(&mined(1).0));
        let spend = spend_of(1, 6, "spend", TransactionStatus::Unproven);
        let mut first = transactions(vec![parent, spend]);
        let coins_chunk = outputs(coin(1, 8, false, None));
        if one_chunk {
            first.outputs = coins_chunk.outputs;
            apply(&s, first).await;
        } else {
            apply(&s, first).await;
            apply_later(&s, coins_chunk).await;
        }
        assert_eq!(coins(&s).await, [(false, None)], "one chunk {one_chunk}");
        end_run(&s, SRC).await;
        let spent = (false, Some("spend".to_string()));
        assert_eq!(coins(&s).await, [spent], "one chunk {one_chunk}");
        assert_eq!(waiting(&s).await, 0, "one chunk {one_chunk}");
    }
}

/// Bytes that are not the row's transaction say nothing of what it spends.
#[tokio::test]
async fn bytes_of_another_txid_spend_nothing() {
    for txid in [Some("d".repeat(64)), Some(String::new()), None] {
        let (s, u) = alices(DST).await;
        received(&s, u, 1, "r", D1).await;
        let mut spend = spend_of(1, 6, "spend", TransactionStatus::Unproven);
        spend.txid = txid.clone();
        apply(&s, transactions(vec![spend])).await;
        apply_later(&s, chunk_for(ALICE)).await;
        assert_eq!(coins(&s).await, [(true, None)], "{txid:?}");
    }
}

/// How many coins the stored maps of all senders say await a spender.
async fn waiting(s: &StorageSqlx) -> i64 {
    count(
        s,
        "SELECT COUNT(*) FROM sync_states s, json_each(s.sync_map, '$.awaitedSpender.idMap')",
    )
    .await
}

/// A coin one sender closed without its spender awaits it no more once
/// another sender offers it or brings the spender, by name or by bytes.
#[tokio::test]
async fn a_coin_resolved_by_another_sender_awaits_no_spender() {
    let other = "3".repeat(64);
    let spend = || spend_of(1, 6, "spend", TransactionStatus::Unproven);
    for (row, spender, want) in [
        (Some(coin(1, 9, true, None)), None, (true, None)),
        (
            Some(coin(1, 9, false, Some(6))),
            Some(transaction(6, "spend", None)),
            (false, Some("spend")),
        ),
        (None, Some(spend()), (false, Some("spend"))),
    ] {
        let (s, u) = alices(DST).await;
        received(&s, u, 1, "r", D1).await;
        apply(&s, outputs(coin(1, 5, false, None))).await;
        assert_eq!(
            (coins(&s).await, waiting(&s).await),
            (vec![(false, None)], 1)
        );
        let mut chunk = transactions(spender.into_iter().collect());
        chunk.outputs = row.map(|row| vec![row]);
        apply_from(&s, &other, chunk).await;
        end_run(&s, &other).await;
        let want = (want.0, want.1.map(str::to_string));
        assert_eq!(waiting(&s).await, 0, "{want:?}");
        assert_eq!(coins(&s).await, [want]);
    }
}

/// C spends a coin, backs up to A and gives the spend up. B received the
/// coin itself, later. A's older row closes it at B, and the release, dated
/// before B's own row, leaves it to the chain: one pass returns it, whichever
/// of the two B hears first.
#[tokio::test]
async fn a_release_older_than_the_coins_row_returns_it_on_the_chains_word() {
    for (with_bytes, from_a_first) in [(true, true), (true, false), (false, true), (false, false)] {
        let case = format!("bytes {with_bytes}, A first {from_a_first}");
        let (a, ua) = alices(SRC).await;
        let (b, ub) = alices(DST).await;
        let (c, uc) = alices(&"3".repeat(64)).await;
        let (_, o) = received(&c, uc, 1, "r", D1).await;
        let t = spend_of(1, 6, "c3BlbmQ=", TransactionStatus::NoSend);
        let raw = match with_bytes {
            true => format!("X'{}'", hex::encode(t.raw_tx.unwrap())),
            false => "NULL".to_string(),
        };
        let sp = exec(&c, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES ({uc},'nosend','c3BlbmQ=',1,-1000,1,0,'spend','{}',{raw},{D9},{D9})", t.txid.unwrap())).await;
        exec(&c, &format!("UPDATE outputs SET spendable=0, spent_by={sp}, updated_at={D9} WHERE output_id={o}")).await;
        sync(&c, &a).await;
        let abort = serde_json::from_value(serde_json::json!({"reference": "c3BlbmQ="})).unwrap();
        c.abort_action(&AuthId::with_user_id(ALICE, uc), abort)
            .await
            .unwrap();
        received(&b, ub, 1, "rB", "'2099-01-01T00:00:00.000Z'").await;
        sync(&a, &b).await;
        assert_eq!(listed(&b, ub).await, 0, "the older spend closes it, {case}");
        sync(&c, &a).await;
        assert_eq!(listed(&a, ua).await, 0, "the chain's to open, {case}");
        monitor_pass(&a, true).await;
        assert_eq!(listed(&a, ua).await, 1, "{case}");
        let senders = if from_a_first { [&a, &c] } else { [&c, &a] };
        for _ in 0..2 {
            for sender in senders {
                sync(sender, &b).await;
            }
            assert_eq!(listed(&b, ub).await, 0, "{case}");
        }
        assert_eq!(coin_date(&b).await, "2099-01-01", "no merge dates it");
        assert_eq!(queued(&b).await, 1, "once, however many syncs, {case}");
        monitor_pass(&b, true).await;
        assert_eq!(coins(&b).await, [(true, None)], "{case}");
        for sender in senders {
            sync(sender, &b).await;
        }
        assert_eq!(listed(&b, ub).await, 1, "no sender takes it back, {case}");
    }
}

/// B internalizes a coin again between A's release of it and the sync that
/// brings the release, or does not: the sync opens the coin in neither case,
/// and the chain returns it.
#[tokio::test]
async fn a_coin_internalized_again_returns_on_the_chains_word() {
    const NOW: &str = "strftime('%Y-%m-%dT%H:%M:%fZ','now')";
    let tick = || tokio::time::sleep(std::time::Duration::from_millis(20));
    for repeat in [false, true] {
        let root = PrivateKey::random();
        let id = root.public_key().to_hex();
        let (bytes, txid) = common::beef_paying(common::other_lock());
        let internalize = || common::args(bytes.clone(), insertion::insertion(0, "tokens"));
        let mut wallets = vec![];
        for key in [SRC, DST] {
            let w = insertion::wallet(&root, &txid).await;
            exec(
                w.storage(),
                &format!("UPDATE settings SET storage_identity_key='{key}'"),
            )
            .await;
            w.storage().make_available().await.unwrap();
            exec(
                w.storage(),
                &format!("UPDATE users SET active_storage='{SRC}'"),
            )
            .await;
            wallets.push(w);
        }
        let [a, b] = [&wallets[0], &wallets[1]];
        let sync = || async {
            let from = Arc::new(a.storage().clone()) as Arc<dyn MonitorStorage>;
            WalletStorageManager::new(id.clone(), Some(from), None)
                .sync_to_writer(
                    &id,
                    Arc::new(b.storage().clone()) as Arc<dyn MonitorStorage>,
                )
                .await
                .unwrap();
            tick().await;
        };
        insertion::at_storage(a, internalize()).await.unwrap();
        let auth = insertion::storage_auth(a).await;
        tick().await;
        let sp = exec(a.storage(), &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,created_at,updated_at) VALUES ({},'nosend','c3BlbmQ=',1,-1000,1,0,'spend','{}',{NOW},{NOW})", auth.user_id.unwrap(), "c".repeat(64))).await;
        exec(
            a.storage(),
            &format!("UPDATE outputs SET spendable=0, spent_by={sp}, updated_at={NOW}"),
        )
        .await;
        tick().await;
        insertion::at_storage(b, internalize()).await.unwrap();
        tick().await;
        sync().await;
        let spent = [(false, Some("c3BlbmQ=".to_string()))];
        assert_eq!(coins(b.storage()).await, spent, "repeat {repeat}");
        let abort = serde_json::from_value(serde_json::json!({"reference": "c3BlbmQ="})).unwrap();
        a.storage().abort_action(&auth, abort).await.unwrap();
        tick().await;
        if repeat {
            insertion::at_storage(b, internalize()).await.unwrap();
            tick().await;
        }
        for _ in 0..3 {
            sync().await;
        }
        // Older than A's release or newer, the coin's row waits for the chain.
        assert_eq!(coins(b.storage()).await, spent, "repeat {repeat}");
        assert_eq!(queued(b.storage()).await, 1, "repeat {repeat}");
        monitor_pass(b.storage(), true).await;
        assert_eq!(coins(b.storage()).await, [(true, None)], "repeat {repeat}");
    }
}

/// A backup that waits for the chain to return a coin sends its own closed
/// row back to the active store, which released the coin: it stays open there.
#[tokio::test]
async fn a_backup_that_waits_for_the_chain_closes_nothing_at_its_source() {
    let (a, ua) = alices(SRC).await;
    let (b, ub) = alices(DST).await;
    funded_by(&a, ua, &[1]).await;
    let x = unsigned_action(&a, ua, 500, false).await;
    sync(&a, &b).await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    abort(&a, ua, &x).await;
    sync(&a, &b).await;
    assert_eq!(coin_of(&b, 1).await, (false, Some(x)));
    for _ in 0..2 {
        sync(&b, &a).await;
        assert_eq!(coin_of(&a, 1).await, (true, None));
    }
    monitor_pass(&b, true).await;
    assert_eq!(coin_of(&b, 1).await, (true, None));
    assert_eq!((listed(&a, ua).await, listed(&b, ub).await), (1, 1));
}

/// How many coins are queued for the locked-input re-check.
async fn queued(s: &StorageSqlx) -> i64 {
    count(s, "SELECT COUNT(*) FROM locked_input_checks").await
}

/// The day the first coin's row was last written.
async fn coin_date(s: &StorageSqlx) -> String {
    ::sqlx::query_scalar("SELECT substr(updated_at, 1, 10) FROM outputs ORDER BY output_id")
        .fetch_one(s.pool())
        .await
        .unwrap()
}

/// What closes the coin of the test below.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Closer {
    /// The sender's output row, which names the spender it sent.
    Named,
    /// The sender's output row, which names a spender it never sends.
    Unsent,
    /// The spender's bytes.
    Bytes,
}

/// What this store did with the coin since.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Since {
    Nothing,
    /// A live transaction here spends the coin by its bytes.
    Live,
    /// A second transaction of this store spent it, and failed.
    Second,
}

/// A coin of day 9 an older row of day 5 closed is opened by no row older
/// than its own, whoever sends it. Once its spender is failed here the
/// chain's word returns it; not while a transaction held here spends it, nor
/// while its spender has not come.
#[tokio::test]
async fn an_older_release_leaves_a_closed_coin_to_the_chain() {
    older_release(&[
        (Closer::Named, Since::Nothing, true),
        (Closer::Named, Since::Live, false),
        (Closer::Unsent, Since::Nothing, false),
        (Closer::Bytes, Since::Nothing, true),
        (Closer::Bytes, Since::Live, false),
    ])
    .await;
}

/// The same behind a second spender that failed and still holds the coin.
#[tokio::test]
async fn a_release_of_the_first_spender_leaves_a_second_ones_coin_to_the_chain() {
    older_release(&[
        (Closer::Named, Since::Second, true),
        (Closer::Bytes, Since::Second, true),
    ])
    .await;
}

/// For each case, the closing, what came since, and the release of day 7 by
/// either sender; whether a pass of the monitor then returns the coin.
async fn older_release(cases: &[(Closer, Since, bool)]) {
    let other = "3".repeat(64);
    for &(closer, since, returns) in cases {
        for from in [SRC, other.as_str()] {
            let case = format!("{closer:?} {since:?} {from:.1}");
            let (s, u) = alices(DST).await;
            let (_, o) = received(&s, u, 1, "r", D9).await;
            let mut spender = spend_of(1, 6, "spend", TransactionStatus::NoSend);
            spender.updated_at = at(5);
            if closer != Closer::Bytes {
                spender.raw_tx = None;
            }
            let mut first = transactions(vec![spender.clone()]);
            first.outputs = match closer {
                Closer::Named => Some(vec![coin(1, 5, false, Some(6))]),
                Closer::Unsent => Some(vec![coin(1, 5, false, Some(99))]),
                Closer::Bytes => None,
            };
            apply(&s, first).await;
            end_run(&s, SRC).await;
            assert_eq!(listed(&s, u).await, 0, "{case}");
            if since == Since::Live {
                let mut raw = spend_of(1, 8, "live", TransactionStatus::NoSend)
                    .raw_tx
                    .unwrap();
                *raw.last_mut().unwrap() ^= 1;
                exec(&s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,txid,raw_tx,created_at,updated_at) VALUES ({u},'unproven','live',1,-1,'x','{}',X'{}',{D1},{D1})", sixty_four::txid_of(&raw), hex::encode(&raw))).await;
            }
            if since == Since::Second {
                let second = exec(&s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,txid,created_at,updated_at) VALUES ({u},'failed','second',1,-1,'x','{}',{D9},{D9})", "c".repeat(64))).await;
                exec(
                    &s,
                    &format!(
                        "UPDATE outputs SET spendable=0, spent_by={second} WHERE output_id={o}"
                    ),
                )
                .await;
            }
            let closed = match since {
                // The end of the run gives the coin to the one that stands.
                Since::Live => vec![(false, Some("live".to_string()))],
                _ => coins(&s).await,
            };
            spender.status = TransactionStatus::Failed;
            spender.updated_at = at(7);
            let mut release = transactions(vec![spender]);
            release.outputs = Some(vec![coin(1, 7, true, None)]);
            for _ in 0..2 {
                apply_from(&s, from, release.clone()).await;
                end_run(&s, from).await;
                assert_eq!(coins(&s).await, closed, "{case}");
            }
            monitor_pass(&s, true).await;
            assert_eq!(coins(&s).await[0].0, returns, "{case}");
            assert_eq!(listed(&s, u).await, u32::from(returns), "{case}");
        }
    }
}

/// A coin a sync left closed that a provider answers spent, with proof, stays
/// closed: no sender's row opens it, however new, nor a later unspent word.
#[tokio::test]
async fn a_coin_the_chain_shows_spent_is_opened_by_no_sender() {
    let (s, u) = alices(DST).await;
    received(&s, u, 1, "r", D9).await;
    let mut spender = spend_of(1, 6, "spend", TransactionStatus::NoSend);
    let mut first = transactions(vec![spender.clone()]);
    first.outputs = Some(vec![coin(1, 5, false, Some(6))]);
    apply(&s, first).await;
    spender.status = TransactionStatus::Failed;
    spender.updated_at = at(9);
    apply(&s, transactions(vec![spender])).await;
    end_run(&s, SRC).await;
    monitor_pass(&s, false).await;
    for (from, day) in [(SRC, 7), (SRC, 30), (&*"3".repeat(64), 40)] {
        apply_from(&s, from, outputs(coin(1, day, true, None))).await;
        end_run(&s, from).await;
        assert_eq!(listed(&s, u).await, 0, "{from:.1} {day}");
    }
    monitor_pass(&s, true).await;
    assert_eq!(coins(&s).await, [(false, Some("spend".to_string()))]);
}

/// This store's own live spend L of the coin, `status`, made now, so that no
/// monitor ends it as abandoned, with its bytes unless it is `unsigned`; the
/// coin's row names it since the day `day`.
async fn live_spend(s: &StorageSqlx, u: i64, reference: &str, status: &str, day: &str) {
    const NOW: &str = "strftime('%Y-%m-%dT%H:%M:%fZ','now')";
    let bytes = if status == "unsigned" {
        "NULL,NULL".to_string()
    } else {
        let mut raw = spend_of(1, 8, "live", TransactionStatus::NoSend)
            .raw_tx
            .unwrap();
        *raw.last_mut().unwrap() ^= 1;
        format!("'{}',X'{}'", sixty_four::txid_of(&raw), hex::encode(&raw))
    };
    let live = exec(s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES ({u},'{status}','{reference}',1,-1000,1,0,'spend',{bytes},{NOW},{NOW})")).await;
    exec(
        s,
        &format!("UPDATE outputs SET spendable=0, spent_by={live}, updated_at={day}"),
    )
    .await;
}

/// A spends the coin with X, syncs to B, aborts X and syncs again, twice. B
/// holds the coin spent by a live transaction of its own, or by one that came
/// from C: at every step the coin stays closed under that one, is not queued
/// for the re-check, and a pass of the monitor does not list it, whatever the
/// provider answers.
///
/// Two stores both made transactions on one coin: outside what the sync
/// promises (`sync_spends.rs`). What it does there: it opens nothing.
async fn a_sync_leaves_the_live_spender(three_stores: bool, status: &str) {
    const LIVE: &str = "bGl2ZQ==";
    const X: &str = "c3BlbmQ=";
    for unspent in [true, false] {
        let case = format!("three {three_stores}, L {status}, unspent {unspent}");
        let (a, ua) = alices(SRC).await;
        let (b, ub) = alices(DST).await;
        received(&a, ua, 1, "r", D1).await;
        if three_stores {
            let (c, uc) = alices(&"3".repeat(64)).await;
            received(&c, uc, 1, "r", D1).await;
            live_spend(&c, uc, LIVE, status, D9).await;
            sync(&c, &b).await;
        } else {
            received(&b, ub, 1, "r", D1).await;
            live_spend(&b, ub, LIVE, status, D9).await;
        }
        let held = [(false, Some(LIVE.to_string()))];
        assert_eq!(coins(&b).await, held, "{case}");
        let later = "'2026-01-20T00:00:00.000Z'";
        let x = exec(&a, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,created_at,updated_at) VALUES ({ua},'nosend','{X}',1,-1000,1,0,'spend','{}',{later},{later})", "c".repeat(64))).await;
        exec(
            &a,
            &format!("UPDATE outputs SET spendable=0, spent_by={x}, updated_at={later}"),
        )
        .await;
        sync(&a, &b).await;
        assert_eq!(coins(&b).await, held, "A's spend, {case}");
        let abort = serde_json::from_value(serde_json::json!({"reference": X})).unwrap();
        a.abort_action(&AuthId::with_user_id(ALICE, ua), abort)
            .await
            .unwrap();
        assert_eq!(listed(&a, ua).await, 1, "{case}");
        for _ in 0..2 {
            sync(&a, &b).await;
            assert_eq!(queued(&b).await, 0, "{case}");
            monitor_pass(&b, unspent).await;
            let of_l = format!("SELECT COUNT(*) FROM transactions WHERE reference = '{LIVE}' AND status = '{status}'");
            assert_eq!(count(&b, &of_l).await, 1, "L stays {case}");
            assert_eq!(coins(&b).await, held, "A's release, {case}");
            assert_eq!(listed(&b, ub).await, 0, "{case}");
        }
    }
}

#[tokio::test]
async fn an_unsigned_spend_of_its_own_stays_the_coins() {
    a_sync_leaves_the_live_spender(false, "unsigned").await;
}

#[tokio::test]
async fn an_unproven_spend_of_its_own_stays_the_coins() {
    a_sync_leaves_the_live_spender(false, "unproven").await;
}

#[tokio::test]
async fn an_unsigned_spend_of_a_third_store_stays_the_coins() {
    a_sync_leaves_the_live_spender(true, "unsigned").await;
}

#[tokio::test]
async fn an_unproven_spend_of_a_third_store_stays_the_coins() {
    a_sync_leaves_the_live_spender(true, "unproven").await;
}

/// B hears X, A's spend of the coin, then L, C's spend of it, then A's release
/// of X. The sync opens nothing: the coin is spent by L where L has bytes, else
/// it stays closed under X, `failed`, queued once, and the re-check leaves it
/// so while L lives. Once L has failed the coin returns, on an unspent word
/// where X held it.
///
/// Two stores both made transactions on one coin: outside what the sync
/// promises (`sync_spends.rs`). The chain's word decides.
#[tokio::test]
async fn a_release_opens_no_coin_a_second_live_transaction_spends() {
    const LIVE: &str = "bGl2ZQ==";
    const X: &str = "c3BlbmQ=";
    for status in ["unsigned", "nosend", "unproven"] {
        for unspent in [true, false] {
            let case = format!("L {status}, unspent {unspent}");
            let (a, ua) = alices(SRC).await;
            let (b, ub) = alices(DST).await;
            let (c, uc) = alices(&"3".repeat(64)).await;
            for (s, u) in [(&a, ua), (&c, uc)] {
                received(s, u, 1, "r", D1).await;
            }
            live_spend(&c, uc, LIVE, status, D9).await;
            let later = "'2026-01-20T00:00:00.000Z'";
            let x = exec(&a, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,created_at,updated_at) VALUES ({ua},'nosend','{X}',1,-1000,1,0,'spend','{}',{later},{later})", "c".repeat(64))).await;
            exec(
                &a,
                &format!("UPDATE outputs SET spendable=0, spent_by={x}, updated_at={later}"),
            )
            .await;
            sync(&a, &b).await;
            sync(&c, &b).await;
            assert_eq!(coins(&b).await, [(false, Some(X.to_string()))], "{case}");
            let abort = serde_json::from_value(serde_json::json!({"reference": X})).unwrap();
            a.abort_action(&AuthId::with_user_id(ALICE, ua), abort)
                .await
                .unwrap();
            let signed = status != "unsigned";
            let held = [(false, Some(if signed { LIVE } else { X }.to_string()))];
            for _ in 0..2 {
                sync(&a, &b).await;
                assert_eq!(coins(&b).await, held, "{case}");
                assert_eq!(queued(&b).await, i64::from(!signed), "{case}");
                monitor_pass(&b, unspent).await;
                assert_eq!(coins(&b).await, held, "after a pass, {case}");
                assert_eq!(listed(&b, ub).await, 0, "{case}");
            }
            if status != "unproven" && unspent {
                let abort = serde_json::from_value(serde_json::json!({"reference": LIVE})).unwrap();
                b.abort_action(&AuthId::with_user_id(ALICE, ub), abort)
                    .await
                    .unwrap();
                exec(
                    &b,
                    "UPDATE locked_input_checks SET next_check_at='2020-01-01 00:00:00'",
                )
                .await;
                monitor_pass(&b, true).await;
                assert_eq!(coins(&b).await, [(true, None)], "{case}");
            }
        }
    }
}

/// No row changes a coin a live transaction holds here: older or newer, it
/// names the sender's own spender (live or `failed` here), one not sent yet,
/// or none, and offers the coin or not. A named one that arrives later, live
/// or `failed`, does not take it either.
///
/// Two stores both made transactions on one coin: outside what the sync
/// promises (`sync_spends.rs`). What it does there: it leaves the coin to
/// this store's own transaction.
#[tokio::test]
async fn no_row_changes_a_coin_a_live_transaction_holds() {
    let held = [(false, Some("live".to_string()))];
    for theirs in [TransactionStatus::NoSend, TransactionStatus::Failed] {
        for (day, spendable) in [(5, false), (5, true), (30, false), (30, true)] {
            for (spent_by, arrives_later) in [(Some(6), false), (Some(6), true), (None, false)] {
                let case = format!("{theirs:?} {day} {spendable} {spent_by:?} {arrives_later}");
                let (s, u) = alices(DST).await;
                received(&s, u, 1, "r", D1).await;
                live_spend(&s, u, "live", "unsigned", D9).await;
                let mut x = transaction(6, "x", Some(&"c".repeat(64)));
                x.status = theirs;
                let row = outputs(coin(1, day, spendable, spent_by));
                if arrives_later {
                    apply(&s, row).await;
                    assert_eq!(coins(&s).await, held, "{case}");
                    apply_later(&s, transactions(vec![x])).await;
                } else {
                    let mut chunk = transactions(vec![x]);
                    chunk.outputs = row.outputs;
                    apply(&s, chunk).await;
                }
                end_run(&s, SRC).await;
                assert_eq!(coins(&s).await, held, "{case}");
                assert_eq!((queued(&s).await, waiting(&s).await), (0, 0), "{case}");
            }
        }
    }
}

/// This store's own live transaction spends an outpoint it holds no coin of,
/// or a coin closed here with no spender. A sync brings that coin as
/// spendable, new here or on a newer row: it is stored closed, spent by that
/// transaction. A `failed` one spends nothing, and another user's is not this
/// user's spender.
#[tokio::test]
async fn a_coin_a_held_transaction_spends_by_its_bytes_is_stored_spent() {
    for (status, whose, open) in [
        ("unproven", ALICE, false),
        ("nosend", ALICE, false),
        ("failed", ALICE, true),
        ("unproven", BOB, true),
    ] {
        for held in [false, true] {
            let case = format!("{status} of {whose:.3}, held {held}");
            let (s, u) = alices(DST).await;
            let owner = s.find_or_insert_user(whose).await.unwrap().0.user_id;
            if held {
                received(&s, u, 1, "r", D1).await;
                exec(&s, "UPDATE outputs SET spendable = 0").await;
            }
            let own = spend_of(1, 8, "own", TransactionStatus::Unproven);
            exec(&s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,txid,raw_tx,created_at,updated_at) VALUES ({owner},'{status}','own',1,-1,'x','{}',X'{}',{D1},{D1})", own.txid.unwrap(), hex::encode(own.raw_tx.unwrap()))).await;
            let mut chunk = transactions(vec![transaction(5, "r", Some(&mined(1).0))]);
            chunk.outputs = Some(vec![coin(1, 9, true, None)]);
            apply(&s, chunk).await;
            end_run(&s, SRC).await;
            let spender = (!open).then(|| "own".to_string());
            assert_eq!(coins(&s).await, [(open, spender)], "{case}");
            assert_eq!(waiting(&s).await, 0, "{case}");
        }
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
            assert_eq!(
                got,
                serde_json::from_str::<serde_json::Value>(&want).unwrap()
            );
        }
    }
}

// 7. An unsigned action that spends two coins.

/// Alice's coins `ns` on `s`, each of 1000 with its checked proof in a block
/// of its own, and the services `createAction` asks.
async fn funded_by(s: &Arc<StorageSqlx>, u: i64, ns: &[u8]) {
    let headers = Headers::default();
    for n in [1, 2] {
        let height = 100 + u32::from(n);
        let (txid, raw, path, root) = mined_at(n, height);
        headers.roots.lock().unwrap().insert((height, root.clone()));
        if !ns.contains(&n) {
            continue;
        }
        received(s, u, n, &format!("cmVj{n:04}"), D1).await;
        let (block, path, raw) = ("e".repeat(64), hex::encode(path), hex::encode(raw));
        let p = exec(s, &format!("INSERT INTO proven_txs (txid,height,idx,block_hash,merkle_root,merkle_path,raw_tx,created_at,updated_at) VALUES ('{txid}',{height},0,'{block}','{root}',X'{path}',X'{raw}',{D1},{D1})")).await;
        exec(s, &format!("INSERT INTO proof_root_checks (txid,height,merkle_root,checked_at) VALUES ('{txid}',{height},'{root}',{D1})")).await;
        exec(
            s,
            &format!("UPDATE transactions SET proven_tx_id={p} WHERE txid='{txid}'"),
        )
        .await;
    }
    s.set_chain_tracker(Arc::new(headers)).await;
    s.set_services(Arc::new(MockWalletServices::new()));
}

/// An unsigned action of `createAction` that pays `satoshis`, and spends coin
/// 1 from an `inputBEEF` where it is `outside` the store: its reference.
async fn unsigned_action(s: &StorageSqlx, u: i64, satoshis: u64, outside: bool) -> String {
    let mut args = serde_json::json!({
        "description": "a payment",
        "outputs": [{"lockingScript": "51", "satoshis": satoshis, "outputDescription": "a payment"}],
        "options": {"signAndProcess": false, "randomizeOutputs": false},
    });
    if outside {
        let (txid, raw, path, _) = mined_at(1, 101);
        let mut beef = bsv_rs::transaction::Beef::new();
        let path = bsv_rs::transaction::MerklePath::from_binary(&path).unwrap();
        let bump = beef.merge_bump(path);
        beef.merge_raw_tx(raw, Some(bump)).unwrap();
        args["inputBEEF"] = serde_json::json!(beef.to_binary().unwrap());
        args["inputs"] = serde_json::json!([{
            "outpoint": format!("{txid}.0"),
            "inputDescription": "an outside coin",
            "unlockingScriptLength": 108,
        }]);
    }
    let args = serde_json::from_value(args).unwrap();
    s.create_action(&AuthId::with_user_id(ALICE, u), args)
        .await
        .unwrap()
        .reference
}

/// Coin `n` as (spendable, its spender's reference).
async fn coin_of(s: &StorageSqlx, n: u8) -> (bool, Option<String>) {
    ::sqlx::query_as("SELECT o.spendable, t.reference FROM outputs o LEFT JOIN transactions t ON t.transaction_id = o.spent_by WHERE o.txid = ? AND o.vout = 0")
        .bind(mined(n).0)
        .fetch_one(s.pool())
        .await
        .unwrap()
}

async fn abort(s: &StorageSqlx, u: i64, reference: &str) {
    let args = serde_json::from_value(serde_json::json!({"reference": reference})).unwrap();
    s.abort_action(&AuthId::with_user_id(ALICE, u), args)
        .await
        .unwrap();
}

/// A monitor's pass with every queued coin due.
async fn due_pass(s: &StorageSqlx, unspent: bool) {
    exec(
        s,
        "UPDATE locked_input_checks SET next_check_at='2020-01-01 00:00:00'",
    )
    .await;
    monitor_pass(s, unspent).await;
}

/// How L, unsigned, ends.
#[derive(Clone, Copy, Debug)]
enum Ends {
    Aborted,
    /// Signed: its bytes spend coin 2 alone.
    SignedWithoutTheCoin,
}

/// A's X spends coin 1; B holds L, an unsigned action that spends coins 1 and
/// 2 and is named on coin 2 alone: from C (`three_stores`), or its own, coin 1
/// given by an `inputBEEF`. A aborts X. No sync opens coin 1 at B: it is
/// queued, and a provider's word decides. An unspent one returns it, at once
/// where L came from C, for nothing here says that L spends it; once L is
/// aborted, or signed by bytes that do not spend it, where L is B's own.
///
/// Two stores both made transactions on one coin: outside what the sync
/// promises (`sync_spends.rs`). The chain's word decides.
async fn an_unsigned_spend_of_two_coins_leaves_one_to_the_chain(three_stores: bool) {
    for (unspent, ends) in [
        (true, Ends::Aborted),
        (true, Ends::SignedWithoutTheCoin),
        (false, Ends::Aborted),
    ] {
        let case = format!("three {three_stores}, unspent {unspent}, {ends:?}");
        let (a, ua) = alices(SRC).await;
        let (b, ub) = alices(DST).await;
        funded_by(&a, ua, &[1]).await;
        let x = unsigned_action(&a, ua, 500, false).await;
        let l = if three_stores {
            let (c, uc) = alices(&"3".repeat(64)).await;
            funded_by(&c, uc, &[1, 2]).await;
            let l = unsigned_action(&c, uc, 1500, false).await;
            sync(&a, &b).await;
            sync(&c, &b).await;
            l
        } else {
            funded_by(&b, ub, &[2]).await;
            // The bytes of coin 1 carry 1,000,000,000: L needs coin 2 too.
            let l = unsigned_action(&b, ub, 1_000_000_500, true).await;
            sync(&a, &b).await;
            l
        };
        assert_eq!(coin_of(&b, 1).await, (false, Some(x.clone())), "{case}");
        assert_eq!(coin_of(&b, 2).await, (false, Some(l.clone())), "{case}");

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        abort(&a, ua, &x).await;
        let mut now = (false, Some(x));
        for pass in 0..2 {
            sync(&a, &b).await;
            assert_eq!(coin_of(&b, 1).await, now, "synced, {pass}, {case}");
            due_pass(&b, unspent).await;
            if three_stores && unspent {
                now = (true, None);
            }
            assert_eq!(coin_of(&b, 1).await, now, "a pass, {pass}, {case}");
            assert_eq!(coin_of(&b, 2).await, (false, Some(l.clone())), "{case}");
        }
        let live = format!(
            "SELECT COUNT(*) FROM transactions WHERE reference='{l}' AND status='unsigned'"
        );
        assert_eq!(count(&b, &live).await, 1, "{case}");
        if !unspent {
            // Spent by proof: no later word opens it.
            continue;
        }
        match ends {
            Ends::Aborted => abort(&b, ub, &l).await,
            Ends::SignedWithoutTheCoin => {
                let signed = spend_of(2, 1, &l, TransactionStatus::NoSend);
                exec(&b, &format!("UPDATE transactions SET status='nosend', txid='{}', raw_tx=X'{}' WHERE reference='{l}'", signed.txid.unwrap(), hex::encode(signed.raw_tx.unwrap()))).await;
            }
        }
        due_pass(&b, true).await;
        assert_eq!(coin_of(&b, 1).await, (true, None), "{case}");
    }
}

#[tokio::test]
async fn an_unsigned_spend_from_a_third_store_leaves_a_coin_to_the_chain() {
    an_unsigned_spend_of_two_coins_leaves_one_to_the_chain(true).await;
}

#[tokio::test]
async fn an_unsigned_spend_of_an_outside_coin_leaves_it_to_the_chain() {
    an_unsigned_spend_of_two_coins_leaves_one_to_the_chain(false).await;
}
