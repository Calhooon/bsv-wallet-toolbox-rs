//! A sync chunk on a store that holds two users writes its own user's rows.
//! The request and the proof of a txid another user's transaction names are
//! the store's: the chunk leaves them, and joins its user's transactions to
//! the request's `notify`. The other user's transaction is sent, proven and
//! completed by the monitor as if no chunk had come.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

#[path = "common/roads.rs"]
mod roads;

use std::sync::Arc;
use std::time::Duration;

use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, GetMerklePathResult, GetStatusForTxidsResult, PostBeefResult, PostTxResultForTxid,
    TxStatusDetail,
};
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use chrono::Utc;
use roads::*;
use two_users::*;

const FROM: &str = "2222222222222222222222222222222222222222222222222222222222222222";
/// The id of the caller's transaction in the store the chunk comes from.
const THERE: i64 = 77;

fn request(t: &Tx, status: ProvenTxReqStatus) -> TableProvenTxReq {
    TableProvenTxReq {
        proven_tx_req_id: 5,
        txid: t.0.clone(),
        status,
        attempts: 9,
        history: "{\"from\":\"the chunk\"}".into(),
        notified: true,
        notify: format!("{{\"transactionIds\":[{THERE}]}}"),
        raw_tx: Some(t.1.clone()),
        input_beef: None,
        proven_tx_id: None,
        batch: Some("the chunk's".into()),
        created_at: Utc::now(),
        updated_at: Utc::now(),
    }
}

/// A row that proves its own bytes, at another height than this store's.
fn proof(t: &Tx) -> TableProvenTx {
    TableProvenTx {
        proven_tx_id: 6,
        txid: t.0.clone(),
        height: 900_050,
        index: 0,
        block_hash: "cd".repeat(32),
        merkle_root: t.0.clone(),
        merkle_path: bump(&t.0, 900_050).to_binary().unwrap(),
        raw_tx: t.1.clone(),
        created_at: Utc::now(),
        updated_at: Utc::now(),
    }
}

/// Services that take `t` and hold its proof.
fn network(t: &Tx) -> Arc<MockWalletServices> {
    let took = PostBeefResult {
        name: "an-instance".into(),
        status: "success".into(),
        error: None,
        notes: vec![],
        txid_results: vec![PostTxResultForTxid {
            txid: t.0.clone(),
            status: "success".into(),
            double_spend: false,
            competing_txs: None,
            data: None,
            service_error: false,
            orphan_mempool: false,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }],
    };
    let path = GetMerklePathResult {
        name: Some("a-source".into()),
        merkle_path: Some(bump(&t.0, 900_002).to_hex().unwrap()),
        header: Some(BlockHeader {
            height: 900_002,
            hash: "ab".repeat(32),
            merkle_root: t.0.clone(),
            ..Default::default()
        }),
        error: None,
        notes: vec![],
    };
    let status = GetStatusForTxidsResult {
        name: "a-source".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail {
            txid: t.0.clone(),
            status: "mined".into(),
            depth: Some(3),
            merkle_path: None,
            block_height: None,
            block_hash: None,
        }],
    };
    let services = MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(status))
        .post_beef_response(MockResponse::Success(vec![took]))
        .get_merkle_path_response(MockResponse::Success(path));
    Arc::new(services.build())
}

impl Fixture {
    /// A's chunk: its transaction of `t` reading `status`, and the shared
    /// rows it carries.
    async fn chunk_of_a(
        &self,
        t: &Tx,
        status: TransactionStatus,
        request: Option<TableProvenTxReq>,
        proof: Option<TableProvenTx>,
    ) {
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: FROM.into(),
            to_storage_identity_key: STORE_KEY.into(),
            identity_key: key("aa"),
            since: None,
            max_rough_size: 10_000_000,
            max_items: 1_000,
            offsets: vec![],
        };
        let transaction = TableTransaction {
            transaction_id: THERE,
            user_id: 1,
            txid: Some(t.0.clone()),
            status,
            reference: "a-synced".into(),
            description: "synced".into(),
            satoshis: 0,
            version: 1,
            lock_time: 0,
            raw_tx: Some(t.1.clone()),
            input_beef: None,
            is_outgoing: true,
            proof_txid: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let chunk = SyncChunk {
            from_storage_identity_key: FROM.into(),
            to_storage_identity_key: STORE_KEY.into(),
            user_identity_key: key("aa"),
            proven_txs: proof.map(|p| vec![p]),
            transactions: Some(vec![transaction]),
            proven_tx_reqs: request.map(|r| vec![r]),
            ..Default::default()
        };
        self.store.process_sync_chunk(args, chunk).await.unwrap();
    }

    async fn id_of_a(&self, t: &Tx) -> i64 {
        let sql = "SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?";
        let query = ::sqlx::query_scalar(sql).bind(&t.0).bind(self.a);
        query.fetch_one(self.store.writer()).await.unwrap()
    }

    /// The row of `table` for `t`, without its `notify`.
    async fn shared(&self, table: &str, t: &Tx) -> Option<Row> {
        let txid = format!("'{}'", t.0);
        let rows = self.rows().await.into_iter();
        let mut rows = rows.filter(|((name, _), row)| name == table && row["txid"] == txid);
        rows.next().map(|(_, mut row)| {
            row.remove("notify");
            row
        })
    }

    async fn monitor_passes(&self) {
        for _ in 0..3 {
            for table in ["proven_tx_reqs", "transactions"] {
                let sql = format!("UPDATE {table} SET updated_at = datetime('now', '-1 day')");
                let query = ::sqlx::query(::sqlx::AssertSqlSafe(sql));
                query.execute(self.store.writer()).await.unwrap();
            }
            let store = &self.store;
            store
                .send_waiting_transactions(Duration::ZERO)
                .await
                .unwrap();
            store.synchronize_transaction_statuses().await.unwrap();
            MonitorStorage::review_status(store).await.unwrap();
            store.un_fail().await.unwrap();
        }
    }
}

/// B's `sending` transaction and its request, on a proven parent; and the
/// tracker and services that prove it.
async fn sending_of_b(request: bool) -> (Fixture, Tx, i64) {
    let f = Fixture::with_tracker().await;
    let gate = f.store.set_max_acceptable_proof_height(900_090);
    gate.await.unwrap();
    let parent = open(&"77".repeat(32), &[50_000]);
    let t = open(&parent.0, &[40_000]);
    let inputs = beef(&[(&parent, Some(900_001))], None);
    let b = f.tx(f.b, &t, "sending", "b-payment", true).await;
    if request {
        f.req(&t, "unsent", &[b], 1).await;
    }
    for table in ["proven_tx_reqs", "transactions"] {
        let sql = format!("UPDATE {table} SET input_beef = ? WHERE txid = ?");
        ::sqlx::query(::sqlx::AssertSqlSafe(sql))
            .bind(inputs.clone().to_binary().unwrap())
            .bind(&t.0)
            .execute(f.store.writer())
            .await
            .unwrap();
    }
    (f, t, b)
}

/// A's chunk carries the request B's transaction waits on, newer than the
/// one held and unlike it: the held one keeps every column, A's transaction
/// joins its `notify`, and B's is sent, proven and completed.
#[tokio::test]
async fn a_chunk_leaves_the_request_another_users_transaction_names() {
    use ProvenTxReqStatus as Word;
    let mut wrong = Vec::new();
    for (case, change) in [
        (
            "invalid",
            (|r| r.status = Word::Invalid) as fn(&mut TableProvenTxReq),
        ),
        ("nosend", |r| r.status = Word::NoSend),
        ("doubleSpend", |r| r.status = Word::DoubleSpend),
        ("completed", |r| r.status = Word::Completed),
        ("other bytes", |r| r.raw_tx = Some(vec![1, 2, 3])),
        ("no bytes", |r| r.raw_tx = None),
        ("another input BEEF", |r| r.input_beef = Some(vec![1, 2, 3])),
        ("no notify", |r| r.notify = "{}".into()),
    ] {
        let (f, t, b) = sending_of_b(true).await;
        let before = f.shared("proven_tx_reqs", &t).await;
        let mut carried = request(&t, Word::Unsent);
        change(&mut carried);
        f.chunk_of_a(&t, TransactionStatus::NoSend, Some(carried), None)
            .await;
        let (_, _, notify) = f.request(&t.0).await;
        if f.shared("proven_tx_reqs", &t).await != before {
            wrong.push(format!("{case}: the request moved"));
        }
        if notify != [b, f.id_of_a(&t).await] {
            wrong.push(format!("{case}: notify {notify:?}"));
        }
        f.store.set_services(network(&t));
        f.monitor_passes().await;
        let word = f.word(b).await;
        if word != "completed" {
            wrong.push(format!("{case}: B's transaction reads {word}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// B's transaction has no request here, and A's chunk brings one: it is
/// written as B's transaction needs it, with bytes of the transaction.
#[tokio::test]
async fn a_request_a_chunk_brings_serves_another_users_transaction() {
    let mut wrong = Vec::new();
    for word in [
        ProvenTxReqStatus::Invalid,
        ProvenTxReqStatus::NoSend,
        ProvenTxReqStatus::Unsent,
    ] {
        for bytes in ["its", "other"] {
            let (f, t, b) = sending_of_b(false).await;
            let mut carried = request(&t, word);
            carried.input_beef = f.input_beef(&t).await;
            if bytes == "other" {
                carried.raw_tx = Some(vec![1, 2, 3]);
            }
            f.chunk_of_a(&t, TransactionStatus::NoSend, Some(carried), None)
                .await;
            f.store.set_services(network(&t));
            f.monitor_passes().await;
            let now = f.word(b).await;
            if now != "completed" {
                wrong.push(format!("{word:?}, {bytes} bytes: B's reads {now}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

impl Fixture {
    async fn input_beef(&self, t: &Tx) -> Option<Vec<u8>> {
        let sql = "SELECT input_beef FROM transactions WHERE txid = ? AND user_id = ?";
        let query = ::sqlx::query_scalar(sql).bind(&t.0).bind(self.b);
        query.fetch_one(self.store.writer()).await.unwrap()
    }
}

/// A's chunk carries a newer proof row, never checked, of a transaction B
/// completed on a proof this store checked: the held row stands, checked,
/// and B's transaction stays completed. Of one A's transactions alone name,
/// the newer row is written.
#[tokio::test]
async fn a_chunk_leaves_the_proof_another_users_transaction_names() {
    for (shared, height) in [(true, 900_002), (false, 900_050)] {
        let (f, t, b) = sending_of_b(true).await;
        f.store.set_services(network(&t));
        f.monitor_passes().await;
        assert_eq!(f.word(b).await, "completed");
        if !shared {
            let sql = "UPDATE transactions SET user_id = ? WHERE transaction_id = ?";
            let query = ::sqlx::query(sql).bind(f.a).bind(b);
            query.execute(f.store.writer()).await.unwrap();
        }
        let before = f.shared("proven_txs", &t).await.unwrap();
        f.chunk_of_a(&t, TransactionStatus::Completed, None, Some(proof(&t)))
            .await;
        let after = f.shared("proven_txs", &t).await.unwrap();
        assert_eq!(after["height"], height.to_string(), "shared {shared}");
        assert_eq!(after == before, shared, "shared {shared}");
        f.monitor_passes().await;
        assert_eq!(f.word(b).await, "completed", "shared {shared}");
    }
}

/// A request only the caller's transactions name is merged by the newer
/// clock, as before.
#[tokio::test]
async fn a_chunk_moves_the_request_its_user_alone_names() {
    let (f, t, b) = sending_of_b(true).await;
    let sql = "UPDATE transactions SET user_id = ? WHERE transaction_id = ?";
    let query = ::sqlx::query(sql).bind(f.a).bind(b);
    query.execute(f.store.writer()).await.unwrap();
    let carried = request(&t, ProvenTxReqStatus::NoSend);
    f.chunk_of_a(&t, TransactionStatus::NoSend, Some(carried), None)
        .await;
    let (word, attempts, _) = f.request(&t.0).await;
    assert_eq!((word.as_str(), attempts), ("nosend", 9));
}

/// The chunk a user reads names that user's transactions alone in a shared
/// request's `notify`.
#[tokio::test]
async fn a_sync_read_names_the_callers_transactions_alone() {
    let f = Fixture::new().await;
    let t = raw(None, 0x71, 5_000);
    let a = f.tx(f.a, &t, "nosend", "a-payment", true).await;
    let b = f.tx(f.b, &t, "sending", "b-payment", true).await;
    f.req(&t, "unsent", &[a, b], 0).await;
    for (who, id) in [("aa", a), ("bb", b)] {
        let names = ["provenTx", "transaction", "provenTxReq"];
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: STORE_KEY.into(),
            to_storage_identity_key: FROM.into(),
            identity_key: key(who),
            since: None,
            max_rough_size: 10_000_000,
            max_items: 1_000,
            offsets: names
                .map(|name| SyncOffset {
                    name: name.into(),
                    offset: 0,
                })
                .into(),
        };
        let chunk = f.store.get_sync_chunk(args).await.unwrap();
        let requests = chunk.proven_tx_reqs.unwrap();
        let notify: Vec<_> = requests.iter().map(|r| r.notify.as_str()).collect();
        assert_eq!(notify, [format!("{{\"transactionIds\":[{id}]}}")], "{who}");
    }
}
