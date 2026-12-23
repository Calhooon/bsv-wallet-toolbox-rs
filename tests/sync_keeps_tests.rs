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
