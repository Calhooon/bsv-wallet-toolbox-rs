//! What ends with a payment that ended, and what a proof gives back.
//!
//! The fixture: `P`, a payment of the wallet's, with two change outputs.
//! `C` spends one of them and a coin from outside; `X` spends the other and
//! a coin from outside; `E` spends the change of both. A broadcaster took
//! `C` (the broadcast memory says so); nobody took `X` or `E`.
//!
//! 1. Every road that retires what is built on `P` leaves `C`, its coin, its
//!    change and `E`, and ends `X`.
//! 2. A failed payment a source shows is raised, and the status review
//!    leaves it raised.
//! 3. A checked proof of a payment that read failed locks its coins and
//!    gives its change back, whichever path completes it.
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use async_trait::async_trait;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    ChainTracker, ChainTrackerError, MerklePath, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::AbortActionArgs;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, BroadcastStatus, GetMerklePathResult, GetStatusForTxidsResult, TxStatusDetail,
};
use bsv_wallet_toolbox_rs::{
    AuthId, MonitorStorage, StorageSqlx, WalletStorageProvider, WalletStorageWriter,
    BROADCAST_PROVIDER_CHAIN, PROVIDER_ARCADE_V2, PROVIDER_TAAL_ARC,
};

const LOCK: &str = "76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac";
const HEIGHT: u32 = 900;

struct AnyRoot;
#[async_trait]
impl ChainTracker for AnyRoot {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Ok(true)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 100)
    }
}

/// A transaction of the store: its row and its txid.
#[derive(Clone)]
struct Tx {
    id: i64,
    txid: String,
}

struct World {
    s: StorageSqlx,
    auth: AuthId,
    p: Tx,
    c: Tx,
    x: Tx,
    e: Tx,
    /// The outside coins of C and X.
    coin_c: i64,
    coin_x: i64,
    change_c: i64,
    /// C's second change, which nothing spends.
    spare_c: i64,
    change_x: i64,
}

fn spending(inputs: &[(&str, u32)], outputs: u32, satoshis: u64) -> (String, Vec<u8>) {
    let mut t = Transaction::new();
    for (txid, vout) in inputs {
        let mut input = TransactionInput::new(txid.to_string(), *vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        t.inputs.push(input);
    }
    for i in 0..outputs {
        t.outputs.push(TransactionOutput {
            satoshis: Some(satoshis + u64::from(i)),
            locking_script: LockingScript::from_hex(LOCK).unwrap(),
            change: false,
        });
    }
    (t.id(), t.to_binary())
}

async fn row(s: &StorageSqlx, user: i64, made: (String, Vec<u8>), status: &str, req: &str) -> Tx {
    let (txid, raw) = made;
    let old = chrono::Utc::now() - chrono::Duration::days(2);
    let id = sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) \
         VALUES (?, ?, ?, 1, 0, 1, 0, 'a payment', ?, ?, ?, ?)",
    )
    .bind(user)
    .bind(status)
    .bind(&txid[..12])
    .bind(&txid)
    .bind(&raw)
    .bind(old)
    .bind(old)
    .execute(s.writer())
    .await
    .unwrap()
    .last_insert_rowid();
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at) \
         VALUES (?, ?, 0, '{}', 0, '{}', ?, ?, ?)",
    )
    .bind(&txid)
    .bind(req)
    .bind(&raw)
    .bind(old)
    .bind(old)
    .execute(s.writer())
    .await
    .unwrap();
    Tx { id, txid }
}

async fn output(
    s: &StorageSqlx,
    user: i64,
    basket: i64,
    of: &Tx,
    vout: u32,
    spent_by: Option<i64>,
) -> i64 {
    let old = chrono::Utc::now() - chrono::Duration::days(2);
    sqlx::query(
        "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, locking_script, txid, type, spendable, change, spent_by, provided_by, purpose, output_description, created_at, updated_at) \
         VALUES (?, ?, ?, ?, 5000, ?, ?, 'P2PKH', ?, 1, ?, 'storage', 'change', 'coin', ?, ?)",
    )
    .bind(user)
    .bind(of.id)
    .bind(basket)
    .bind(vout)
    .bind(hex::decode(LOCK).unwrap())
    .bind(&of.txid)
    .bind(spent_by.is_none())
    .bind(spent_by)
    .bind(old)
    .bind(old)
    .execute(s.writer())
    .await
    .unwrap()
    .last_insert_rowid()
}

impl World {
    async fn made() -> World {
        let s = StorageSqlx::in_memory().await.unwrap();
        s.migrate("taken", &("02".to_string() + &"ab".repeat(32)))
            .await
            .unwrap();
        s.make_available().await.unwrap();
        let identity = "02".to_string() + &"cd".repeat(32);
        let (user, _) = s.find_or_insert_user(&identity).await.unwrap();
        let user = user.user_id;
        let basket = s
            .find_or_create_default_basket(user)
            .await
            .unwrap()
            .basket_id;
        let zero = "00".repeat(32);
        let source = spending(&[(&zero, u32::MAX)], 3, 5000);
        let source = row(&s, user, source, "completed", "completed").await;
        let p = spending(&[(&source.txid, 0)], 2, 4000);
        let p = row(&s, user, p, "unproven", "unmined").await;
        let c = spending(&[(&p.txid, 0), (&source.txid, 1)], 2, 3000);
        let c = row(&s, user, c, "unproven", "unmined").await;
        let x = spending(&[(&p.txid, 1), (&source.txid, 2)], 1, 3100);
        let x = row(&s, user, x, "sending", "unsent").await;
        let e = spending(&[(&c.txid, 0), (&x.txid, 0)], 1, 2000);
        let e = row(&s, user, e, "sending", "unsent").await;
        output(&s, user, basket, &source, 0, Some(p.id)).await;
        let coin_c = output(&s, user, basket, &source, 1, Some(c.id)).await;
        let coin_x = output(&s, user, basket, &source, 2, Some(x.id)).await;
        output(&s, user, basket, &p, 0, Some(c.id)).await;
        output(&s, user, basket, &p, 1, Some(x.id)).await;
        let change_c = output(&s, user, basket, &c, 0, None).await;
        let spare_c = output(&s, user, basket, &c, 1, None).await;
        let change_x = output(&s, user, basket, &x, 0, None).await;
        output(&s, user, basket, &e, 0, None).await;
        s.record_broadcast_status(&c.txid, PROVIDER_ARCADE_V2, "accepted")
            .await
            .unwrap();
        s.set_services(Arc::new(MockWalletServices::new()));
        s.set_chain_tracker(Arc::new(AnyRoot)).await;
        MonitorStorage::set_max_acceptable_proof_height(&s, HEIGHT)
            .await
            .unwrap();
        World {
            auth: AuthId::with_user_id(&identity, user),
            s,
            p,
            c,
            x,
            e,
            coin_c,
            coin_x,
            change_c,
            spare_c,
            change_x,
        }
    }

    /// E spends the change of C and X.
    async fn with_e(self) -> World {
        for change in [self.change_c, self.change_x] {
            self.sql(&format!(
                "UPDATE outputs SET spendable = 0, spent_by = {} WHERE output_id = {change}",
                self.e.id
            ))
            .await;
        }
        self
    }

    async fn sql(&self, sql: &str) {
        sqlx::query(sql).execute(self.s.writer()).await.unwrap();
    }

    /// `transaction/request`.
    async fn words(&self, t: &Tx) -> String {
        sqlx::query_scalar(
            "SELECT t.status || '/' || r.status FROM transactions t \
             JOIN proven_tx_reqs r ON r.txid = t.txid WHERE t.transaction_id = ?",
        )
        .bind(t.id)
        .fetch_one(self.s.pool())
        .await
        .unwrap()
    }

    /// `(spendable, spent_by)`.
    async fn coin(&self, id: i64) -> (bool, Option<i64>) {
        sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
            .bind(id)
            .fetch_one(self.s.pool())
            .await
            .unwrap()
    }

    /// The request's count and stamp, which every write of it moves.
    async fn marks(&self, t: &Tx) -> (i64, String) {
        sqlx::query_as("SELECT attempts, updated_at FROM proven_tx_reqs WHERE txid = ?")
            .bind(&t.txid)
            .fetch_one(self.s.pool())
            .await
            .unwrap()
    }

    async fn checks_of(&self, output_id: i64) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM locked_input_checks WHERE output_id = ?")
            .bind(output_id)
            .fetch_one(self.s.pool())
            .await
            .unwrap()
    }

    async fn review(&self) -> String {
        MonitorStorage::review_status(&self.s).await.unwrap().log
    }

    async fn abort(&self, t: &Tx) -> bool {
        self.s
            .abort_action(
                &self.auth,
                AbortActionArgs {
                    reference: t.txid.clone(),
                },
            )
            .await
            .unwrap()
            .aborted
    }

    /// `t` as an ended payment reads: failed, its request `invalid`, the
    /// memory's rows `rejected`, `coin` offered again, `change` dead, and
    /// `E`, which would spend that change, failed with it.
    async fn ended(&self, t: &Tx, coin: i64, change: i64) {
        assert!(self
            .s
            .mark_transaction_rejected(&t.txid, false)
            .await
            .unwrap());
        self.sql(&format!(
            "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = {coin}"
        ))
        .await;
        self.sql(&format!(
            "UPDATE transactions SET status = 'failed' WHERE transaction_id = {}",
            self.e.id
        ))
        .await;
        self.sql("UPDATE proven_tx_reqs SET updated_at = '2020-01-01T00:00:00+00:00'")
            .await;
        assert_eq!(self.words(t).await, "failed/invalid");
        assert!(!self.coin(change).await.0);
    }

    async fn push_proof(&self, t: &Tx) {
        let path = MerklePath::from_coinbase_txid(&t.txid, HEIGHT).to_binary();
        let said = self
            .s
            .ingest_push_proof(&t.txid, &path, HEIGHT, &"cc".repeat(32))
            .await
            .unwrap();
        assert!(format!("{said:?}").contains("Ingested"), "{said:?}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Road {
    Review,
    Abort,
    RetireTxid,
    RetireChain,
}
const ROADS: [Road; 4] = [
    Road::Review,
    Road::Abort,
    Road::RetireTxid,
    Road::RetireChain,
];

async fn end_p(w: &World, road: Road) {
    let services = MockWalletServices::new();
    match road {
        Road::Review => {
            assert!(w
                .s
                .mark_transaction_rejected(&w.p.txid, false)
                .await
                .unwrap());
            w.review().await;
        }
        Road::Abort => assert!(w.abort(&w.p).await),
        Road::RetireTxid => {
            w.s.retire_undeliverable_txid(&services, &w.p.txid, "invalid")
                .await
                .unwrap();
        }
        Road::RetireChain => {
            let dry =
                w.s.retire_poisoned_chain(&services, &w.p.txid, "invalid", false)
                    .await
                    .unwrap();
            let report =
                w.s.retire_poisoned_chain_from(&services, &w.p.txid, "invalid", true, 30)
                    .await
                    .unwrap();
            assert_eq!(
                dry.retirable_txids(),
                report.retirable_txids(),
                "the dry run names what the retire ends"
            );
        }
    }
    assert_eq!(w.words(&w.p).await, "failed/invalid", "{road:?}");
}

/// Every road: what a broadcaster took is left, with its coin and its
/// change; the sibling nobody took ends.
#[tokio::test]
async fn a_descendant_a_broadcaster_took_is_left_and_its_sibling_ends() {
    for road in ROADS {
        let w = World::made().await;
        let before = w.marks(&w.c).await;
        end_p(&w, road).await;
        assert_eq!(w.words(&w.c).await, "unproven/unmined", "{road:?}");
        assert_eq!(w.marks(&w.c).await, before, "{road:?}");
        assert_eq!(w.coin(w.coin_c).await, (false, Some(w.c.id)), "{road:?}");
        assert_eq!(w.checks_of(w.coin_c).await, 0, "{road:?}");
        assert_eq!(w.coin(w.change_c).await, (true, None), "{road:?}");

        assert_eq!(w.words(&w.x).await, "failed/invalid", "{road:?}");
        assert_eq!(w.coin(w.change_x).await, (false, None), "{road:?}");
        let coin_x = match road {
            Road::RetireTxid => (false, Some(w.x.id)),
            _ => (true, None),
        };
        assert_eq!(w.coin(w.coin_x).await, coin_x, "{road:?}");
    }
}

/// What is built on a taken payment is left, though it is built on one
/// nobody took as well.
#[tokio::test]
async fn what_is_built_on_a_taken_payment_is_left() {
    for road in ROADS {
        let w = World::made().await.with_e().await;
        end_p(&w, road).await;
        assert_eq!(w.words(&w.c).await, "unproven/unmined", "{road:?}");
        assert_eq!(w.words(&w.e).await, "sending/unsent", "{road:?}");
        assert_eq!(w.coin(w.change_c).await, (false, Some(w.e.id)), "{road:?}");
        assert_eq!(w.words(&w.x).await, "failed/invalid", "{road:?}");
    }
}

/// A later review writes nothing of a root whose live descendants are all
/// left, and does not say it retired any.
#[tokio::test]
async fn a_later_review_writes_nothing_of_what_ended() {
    let w = World::made().await;
    end_p(&w, Road::Abort).await;
    let ended = w.marks(&w.x).await;
    let log = w.review().await;
    assert!(!log.contains("Retired"), "{log}");
    assert_eq!(w.marks(&w.x).await, ended);
    assert_eq!(w.words(&w.c).await, "unproven/unmined");
}

/// What counts as taken: the memory's word of a take, or the wallet's own
/// request at `unmined` where the memory holds no refusal of it.
#[tokio::test]
async fn a_take_is_the_memorys_word_or_the_own_requests() {
    for (memory, request, outgoing, left) in [
        (Some((PROVIDER_TAAL_ARC, "accepted")), "unsent", 1, true),
        (Some((PROVIDER_TAAL_ARC, "seen")), "sending", 1, true),
        (Some(("network", "seen")), "unsent", 0, true),
        (None, "unmined", 1, true),
        (Some((PROVIDER_ARCADE_V2, "unknown")), "unmined", 1, true),
        (Some((PROVIDER_ARCADE_V2, "rejected")), "unmined", 1, false),
        (Some((PROVIDER_ARCADE_V2, "unknown")), "sending", 1, false),
        (None, "unmined", 0, false),
        (None, "unsent", 1, false),
        (None, "sending", 1, false),
    ] {
        let case = format!("memory {memory:?}, request {request}, outgoing {outgoing}");
        let w = World::made().await;
        w.sql("DELETE FROM broadcast_seen").await;
        w.sql(&format!(
            "UPDATE proven_tx_reqs SET status = '{request}' WHERE txid = '{}'",
            w.c.txid
        ))
        .await;
        w.sql(&format!(
            "UPDATE transactions SET is_outgoing = {outgoing} WHERE transaction_id = {}",
            w.c.id
        ))
        .await;
        if let Some((provider, word)) = memory {
            w.s.record_broadcast_status(&w.c.txid, provider, word)
                .await
                .unwrap();
        }
        end_p(&w, Road::Review).await;
        if left {
            assert_eq!(w.words(&w.c).await, format!("unproven/{request}"), "{case}");
            assert_eq!(w.coin(w.coin_c).await, (false, Some(w.c.id)), "{case}");
        } else {
            assert_eq!(w.words(&w.c).await, "failed/invalid", "{case}");
            assert_eq!(w.coin(w.coin_c).await, (true, None), "{case}");
        }
    }
}

fn shows(txid: &str, status: &str) -> MockResponse<GetStatusForTxidsResult> {
    MockResponse::Success(GetStatusForTxidsResult {
        name: "status".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail::new(txid.to_string(), status, Some(3))],
    })
}

fn path_of(txid: &str) -> MockResponse<GetMerklePathResult> {
    MockResponse::Success(GetMerklePathResult {
        name: Some("path".into()),
        merkle_path: Some(hex::encode(
            MerklePath::from_coinbase_txid(txid, HEIGHT).to_binary(),
        )),
        header: Some(BlockHeader {
            version: 1,
            previous_hash: "bb".repeat(32),
            merkle_root: txid.into(),
            time: 1_700_000_000,
            bits: 0,
            nonce: 0,
            hash: "cc".repeat(32),
            height: HEIGHT,
        }),
        error: None,
        notes: vec![],
    })
}

/// A failed payment built on a failed one, shown by the status source: the
/// review of the round that raised it leaves it, and its proof completes it.
#[tokio::test]
async fn a_raised_payment_stays_raised_and_completes() {
    let w = World::made().await;
    w.ended(&w.c, w.coin_c, w.change_c).await;
    assert!(w
        .s
        .mark_transaction_rejected(&w.p.txid, false)
        .await
        .unwrap());
    w.s.set_services(Arc::new(
        MockWalletServices::builder()
            .get_status_for_txids_response(shows(&w.c.txid, "mined"))
            .get_merkle_path_response(path_of(&w.c.txid))
            .build(),
    ));
    w.s.un_fail().await.unwrap();
    assert_eq!(w.words(&w.c).await, "unproven/unmined");
    w.review().await;
    assert_eq!(w.words(&w.c).await, "unproven/unmined", "the same round");
    assert_eq!(w.coin(w.coin_c).await, (false, Some(w.c.id)));
    w.s.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(w.words(&w.c).await, "completed/completed");
    assert_eq!(w.coin(w.coin_c).await, (false, Some(w.c.id)));
    assert_eq!(w.coin(w.change_c).await, (true, None));
}

/// The raise records who showed the payment: the chain index for a status
/// source, the broadcaster itself for a broadcaster's own word.
#[tokio::test]
async fn the_raise_records_the_source_that_showed_the_payment() {
    for by_status in [true, false] {
        let w = World::made().await;
        w.ended(&w.c, w.coin_c, w.change_c).await;
        assert!(w
            .s
            .mark_transaction_rejected(&w.p.txid, false)
            .await
            .unwrap());
        let services = if by_status {
            MockWalletServices::builder()
                .get_status_for_txids_response(shows(&w.c.txid, "known"))
                .build()
        } else {
            MockWalletServices::builder()
                .broadcaster_statuses(vec![(PROVIDER_TAAL_ARC.to_string(), BroadcastStatus::Seen)])
                .build()
        };
        w.s.set_services(Arc::new(services));
        w.s.un_fail().await.unwrap();
        w.review().await;
        assert_eq!(w.words(&w.c).await, "unproven/unmined");
        let word = |provider: &'static str| {
            let (s, txid) = (w.s.clone(), w.c.txid.clone());
            async move {
                s.broadcast_status_of(&txid, provider)
                    .await
                    .unwrap()
                    .map(|r| r.status)
            }
        };
        let (chain, taal) = if by_status {
            (Some("seen"), None)
        } else {
            (None, Some("seen"))
        };
        assert_eq!(word(BROADCAST_PROVIDER_CHAIN).await.as_deref(), chain);
        assert_eq!(word(PROVIDER_TAAL_ARC).await.as_deref(), taal);
    }
}

/// A pushed proof of a payment that read failed: its coins read spent by it
/// again and its change is spendable again.
#[tokio::test]
async fn a_proof_makes_a_payment_that_read_failed_whole() {
    let w = World::made().await;
    w.ended(&w.c, w.coin_c, w.change_c).await;
    w.push_proof(&w.c).await;
    assert_eq!(w.words(&w.c).await, "completed/completed");
    assert_eq!(w.coin(w.coin_c).await, (false, Some(w.c.id)));
    assert_eq!(w.coin(w.change_c).await, (true, None));
}

/// The coin another live payment took meanwhile stays that payment's, and
/// nothing of that payment is written. One a failed payment still names is
/// the proven payment's.
#[tokio::test]
async fn a_coin_another_payment_took_meanwhile_stays_as_it_reads() {
    for (status, request) in [("sending", "unsent"), ("failed", "invalid")] {
        let w = World::made().await;
        w.ended(&w.c, w.coin_c, w.change_c).await;
        let source: String = sqlx::query_scalar("SELECT txid FROM outputs WHERE output_id = ?")
            .bind(w.coin_c)
            .fetch_one(w.s.pool())
            .await
            .unwrap();
        let user = w.auth.user_id.unwrap();
        let d = spending(&[(&source, 1)], 1, 900);
        let d = row(&w.s, user, d, status, request).await;
        w.sql(&format!(
            "UPDATE outputs SET spendable = 0, spent_by = {} WHERE output_id = {}",
            d.id, w.coin_c
        ))
        .await;
        let before = w.marks(&d).await;
        w.push_proof(&w.c).await;
        assert_eq!(w.words(&w.c).await, "completed/completed");
        let holder = if status == "failed" { w.c.id } else { d.id };
        assert_eq!(w.coin(w.coin_c).await, (false, Some(holder)), "{status}");
        assert_eq!(w.words(&d).await, format!("{status}/{request}"));
        assert_eq!(w.marks(&d).await, before);
        assert_eq!(w.coin(w.change_c).await, (true, None));
    }
}

/// An output of the proven payment that names a spender, that a held
/// transaction spends by its bytes, or that is in no basket is not offered.
#[tokio::test]
async fn an_output_already_spent_is_not_offered_by_the_proof() {
    for case in ["names a spender", "spent by its bytes", "in no basket"] {
        let w = World::made().await;
        w.ended(&w.c, w.coin_c, w.change_c).await;
        let sql = match case {
            "names a spender" => format!(
                "UPDATE outputs SET spent_by = {} WHERE output_id = {}",
                w.e.id, w.change_c
            ),
            "in no basket" => format!(
                "UPDATE outputs SET basket_id = NULL WHERE output_id = {}",
                w.change_c
            ),
            _ => format!(
                "UPDATE transactions SET status = 'sending' WHERE transaction_id = {}",
                w.e.id
            ),
        };
        w.sql(&sql).await;
        w.push_proof(&w.c).await;
        assert_eq!(w.words(&w.c).await, "completed/completed", "{case}");
        assert!(!w.coin(w.change_c).await.0, "{case}");
        assert_eq!(w.coin(w.coin_c).await, (false, Some(w.c.id)), "{case}");
    }
}

/// The paths that complete a payment that read failed on a checked proof,
/// beside the pushed one: the status review's three (the proof this store
/// checked beside a `completed` request; the same not checked yet; a row that
/// links a proof not checked yet beside an `invalid` request), and the walk
/// that builds the bundle of a payment built on it, where another user of
/// the store holds the same transaction and it does not read failed there.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Completes {
    ReviewChecked,
    ReviewUnchecked,
    ReviewLinked,
    Walk,
}
const COMPLETES: [Completes; 4] = [
    Completes::ReviewChecked,
    Completes::ReviewUnchecked,
    Completes::ReviewLinked,
    Completes::Walk,
];

impl World {
    /// C reads failed, its coin is offered (or `taken` by another payment)
    /// and its change is dead, and `path` finds its proof.
    async fn failed_beside_a_proof(&self, path: Completes, taken: Option<&Tx>) {
        if path == Completes::Walk {
            self.ended(&self.c, self.coin_c, self.change_c).await;
            // The walk carries no transaction that reads failed for every
            // user that holds it: another user holds C, unproven.
            let other = "02".to_string() + &"ef".repeat(32);
            let (other, _) = self.s.find_or_insert_user(&other).await.unwrap();
            self.sql(&format!(
                "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) \
                 SELECT {}, 'unproven', 'other ' || reference, 0, 0, 1, 0, 'received', txid, raw_tx, created_at, updated_at \
                 FROM transactions WHERE transaction_id = {}",
                other.user_id, self.c.id
            ))
            .await;
            // E, which spends C's change and X's, is due for a post.
            self.sql(&format!(
                "UPDATE transactions SET status = 'sending' WHERE transaction_id = {}",
                self.e.id
            ))
            .await;
            self.s.set_services(Arc::new(
                MockWalletServices::builder()
                    .get_merkle_path_response(path_of(&self.c.txid))
                    .build(),
            ));
        } else {
            self.push_proof(&self.c).await;
            self.sql(&format!(
                "UPDATE transactions SET status = 'failed' WHERE transaction_id IN ({}, {})",
                self.c.id, self.e.id
            ))
            .await;
            self.sql(&format!(
                "UPDATE outputs SET spendable = 0 WHERE transaction_id = {}",
                self.c.id
            ))
            .await;
            self.sql(&format!(
                "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = {}",
                self.coin_c
            ))
            .await;
            if path != Completes::ReviewChecked {
                self.sql("DELETE FROM proof_root_checks").await;
            }
            if path == Completes::ReviewLinked {
                self.sql(&format!(
                    "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = '{}'",
                    self.c.txid
                ))
                .await;
            }
        }
        if let Some(d) = taken {
            self.sql(&format!(
                "UPDATE outputs SET spendable = 0, spent_by = {} WHERE output_id = {}",
                d.id, self.coin_c
            ))
            .await;
        }
        assert!(self.words(&self.c).await.starts_with("failed/"), "{path:?}");
        assert_eq!(self.coin(self.spare_c).await, (false, None), "{path:?}");
    }

    async fn complete_c(&self, path: Completes) {
        if path == Completes::Walk {
            self.s
                .send_waiting_transactions(std::time::Duration::from_secs(1))
                .await
                .unwrap();
        } else {
            self.review().await;
        }
        assert_eq!(self.words(&self.c).await, "completed/completed", "{path:?}");
    }
}

/// Every path that completes a payment that read failed makes it whole, as
/// the pushed proof does.
#[tokio::test]
async fn every_path_that_completes_a_failed_payment_makes_it_whole() {
    let mut read = Vec::new();
    for path in COMPLETES {
        let w = World::made().await.with_e().await;
        w.failed_beside_a_proof(path, None).await;
        w.complete_c(path).await;
        read.push((
            path,
            w.coin(w.coin_c).await == (false, Some(w.c.id)),
            w.coin(w.spare_c).await == (true, None),
        ));
        assert_eq!(w.coin(w.change_c).await, (false, Some(w.e.id)), "{path:?}");
    }
    let whole: Vec<_> = COMPLETES.iter().map(|path| (*path, true, true)).collect();
    assert_eq!(read, whole, "(path, coin spent by C, change spendable)");
}

/// On each of those paths a coin another live payment took meanwhile keeps
/// that payment's name, and nothing of that payment is written.
#[tokio::test]
async fn on_every_path_a_coin_another_payment_took_stays_that_payments() {
    for path in COMPLETES {
        let w = World::made().await.with_e().await;
        let source: String = sqlx::query_scalar("SELECT txid FROM outputs WHERE output_id = ?")
            .bind(w.coin_c)
            .fetch_one(w.s.pool())
            .await
            .unwrap();
        let d = spending(&[(&source, 1)], 1, 900);
        let d = row(&w.s, w.auth.user_id.unwrap(), d, "unproven", "unmined").await;
        w.failed_beside_a_proof(path, Some(&d)).await;
        let before = w.marks(&d).await;
        w.complete_c(path).await;
        assert_eq!(w.coin(w.coin_c).await, (false, Some(d.id)), "{path:?}");
        assert_eq!(w.words(&d).await, "unproven/unmined", "{path:?}");
        assert_eq!(w.marks(&d).await, before, "{path:?}");
        assert_eq!(w.coin(w.spare_c).await, (true, None), "{path:?}");
    }
}

/// An abort of a payment raised on the chain index's word is refused with
/// the words it is refused with for any payment the chain index has seen.
#[tokio::test]
async fn an_abort_of_a_raised_payment_is_refused_as_of_any_the_index_has_seen() {
    let said = |w: &World| {
        let (s, auth, txid) = (w.s.clone(), w.auth.clone(), w.c.txid.clone());
        async move {
            s.abort_action(&auth, AbortActionArgs { reference: txid })
                .await
        }
    };
    let raised = World::made().await;
    raised
        .ended(&raised.c, raised.coin_c, raised.change_c)
        .await;
    raised.s.set_services(Arc::new(
        MockWalletServices::builder()
            .get_status_for_txids_response(shows(&raised.c.txid, "known"))
            .build(),
    ));
    raised.s.un_fail().await.unwrap();
    assert_eq!(raised.words(&raised.c).await, "unproven/unmined");

    let seen = World::made().await;
    seen.s
        .mark_transaction_seen_on_network_by(&seen.c.txid, BROADCAST_PROVIDER_CHAIN)
        .await
        .unwrap();
    let (raised, seen) = (said(&raised).await, said(&seen).await);
    let (raised, seen) = (raised.unwrap_err(), seen.unwrap_err());
    println!("REFUSED raised: {raised}\nREFUSED seen:   {seen}");
    assert!(
        matches!(
            raised,
            bsv_wallet_toolbox_rs::Error::InvalidTransactionStatus(_)
        ),
        "{raised:?}"
    );
    assert_eq!(raised.to_string(), seen.to_string());
}
