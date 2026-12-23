//! A store that holds two users: a call made by one with its own `AuthId`
//! reads and changes its own rows, and the proof request the two share keeps
//! the word a live row of either needs.
#![cfg(feature = "sqlite")]
use std::collections::BTreeMap;

use bsv_rs::transaction::{Beef, MerklePath, MerklePathLeaf, MockChainTracker, Transaction};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput,
    Outpoint, TrustSelf,
};
use bsv_wallet_toolbox_rs::services::{PostBeefResult, PostTxResultForTxid};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::storage::entities::{TableCertificate, TableCertificateField};
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx};
use chrono::Utc;

const STORE_KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const LOCK: &str = "76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac";

type Tx = (String, Vec<u8>);
type Row = BTreeMap<String, String>;
type Rows = BTreeMap<(String, i64), Row>;

fn key(byte: &str) -> String {
    format!("02{}", byte.repeat(32))
}

/// One input (`parent:0`, or a made-up outpoint), one output of `sats`.
fn raw(parent: Option<&str>, tag: u8, sats: u64) -> Tx {
    let source = parent.map_or_else(|| hex::encode([tag; 32]), str::to_string);
    signed(&[(source, 0)], &[(sats, hex::decode(LOCK).unwrap())], tag)
}

fn signed(inputs: &[(String, u32)], outputs: &[(u64, Vec<u8>)], tag: u8) -> Tx {
    let mut bytes = vec![1, 0, 0, 0, u8::try_from(inputs.len()).unwrap()];
    for (txid, vout) in inputs {
        let mut source = hex::decode(txid).unwrap();
        source.reverse();
        bytes.extend(source);
        bytes.extend(vout.to_le_bytes());
        bytes.extend([1, tag, 0xff, 0xff, 0xff, 0xff]);
    }
    bytes.push(u8::try_from(outputs.len()).unwrap());
    for (sats, script) in outputs {
        bytes.extend(sats.to_le_bytes());
        bytes.push(u8::try_from(script.len()).unwrap());
        bytes.extend(script);
    }
    bytes.extend([0, 0, 0, 0]);
    (Transaction::from_binary(&bytes).unwrap().id(), bytes)
}

fn bump(txid: &str, height: u32) -> MerklePath {
    let leaf = MerklePathLeaf::new_txid(0, bsv_rs::Txid::from_hex(txid).unwrap());
    MerklePath::new(height, vec![vec![leaf]]).unwrap()
}

struct Fixture {
    store: StorageSqlx,
    a: i64,
    b: i64,
    cert_a: i64,
    cert_b: i64,
    coin_a: Tx,
    coin_b: Tx,
}

impl Fixture {
    async fn new() -> Self {
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("store", STORE_KEY).await.unwrap();
        store.make_available().await.unwrap();
        let a = store.find_or_insert_user(&key("aa")).await.unwrap().0;
        let b = store.find_or_insert_user(&key("bb")).await.unwrap().0;
        let mut f = Self {
            store,
            a: a.user_id,
            b: b.user_id,
            cert_a: 0,
            cert_b: 0,
            coin_a: raw(None, 0xa1, 100_000),
            coin_b: raw(None, 0xb1, 100_000),
        };
        for (user, who, coin, height) in [
            (f.a, "aa", f.coin_a.clone(), 900),
            (f.b, "bb", f.coin_b.clone(), 901),
        ] {
            f.store.find_or_create_default_basket(user).await.unwrap();
            let proof = f.proven(&coin, height).await;
            let tx = f.tx(user, &coin, "completed", who, false).await;
            ::sqlx::query("UPDATE transactions SET proven_tx_id = ? WHERE transaction_id = ?")
                .bind(proof)
                .bind(tx)
                .execute(f.store.writer())
                .await
                .unwrap();
            f.out(user, tx, &coin.0, 100_000, true, None).await;
            let auth = AuthId::with_user_id(key(who), user);
            let certificate = TableCertificate {
                certificate_id: 0,
                user_id: user,
                cert_type: "dHlwZQ==".into(),
                serial_number: format!("serial-{who}"),
                certifier: key("cc"),
                subject: key(who),
                verifier: None,
                revocation_outpoint: String::new(),
                signature: String::new(),
                created_at: Utc::now(),
                updated_at: Utc::now(),
            };
            let id = f
                .store
                .insert_certificate(&auth, certificate)
                .await
                .unwrap();
            if user == f.a {
                f.cert_a = id;
            } else {
                f.cert_b = id;
            }
        }
        f
    }

    fn auth_a(&self) -> AuthId {
        AuthId::with_user_id(key("aa"), self.a)
    }

    async fn tx(&self, user: i64, t: &Tx, status: &str, reference: &str, outgoing: bool) -> i64 {
        let old = Utc::now() - chrono::Duration::days(2);
        ::sqlx::query(
            "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, is_outgoing, satoshis, version, lock_time, description, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, 1000, 1, 0, 'an action', ?, ?)",
        )
        .bind(user)
        .bind(&t.0)
        .bind(&t.1)
        .bind(status)
        .bind(reference)
        .bind(outgoing)
        .bind(old)
        .bind(old)
        .execute(self.store.writer())
        .await
        .unwrap()
        .last_insert_rowid()
    }

    async fn out(
        &self,
        user: i64,
        tx: i64,
        txid: &str,
        sats: i64,
        spendable: bool,
        spent_by: Option<i64>,
    ) -> i64 {
        ::sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, spendable, change, vout, satoshis, provided_by, purpose, type, txid, spent_by, locking_script, derivation_prefix, derivation_suffix) \
             SELECT ?, ?, basket_id, ?, 1, 0, ?, 'storage', 'change', 'P2PKH', ?, ?, ?, 'p', 's' FROM output_baskets WHERE user_id = ? AND name = 'default'",
        )
        .bind(user)
        .bind(tx)
        .bind(spendable)
        .bind(sats)
        .bind(txid)
        .bind(spent_by)
        .bind(hex::decode(LOCK).unwrap())
        .bind(user)
        .execute(self.store.writer())
        .await
        .unwrap()
        .last_insert_rowid()
    }

    async fn req(&self, t: &Tx, status: &str, notify: &[i64], days: i64) -> i64 {
        let old = Utc::now() - chrono::Duration::days(days);
        ::sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, raw_tx, status, notify, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&t.0)
        .bind(&t.1)
        .bind(status)
        .bind(format!("{{\"transactionIds\":{notify:?}}}"))
        .bind(old)
        .bind(old)
        .execute(self.store.writer())
        .await
        .unwrap()
        .last_insert_rowid()
    }

    async fn proven(&self, t: &Tx, height: u32) -> i64 {
        ::sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) VALUES (?, ?, 0, ?, ?, ?, ?)",
        )
        .bind(&t.0)
        .bind(height)
        .bind("ab".repeat(32))
        .bind(&t.0)
        .bind(bump(&t.0, height).to_binary().unwrap())
        .bind(&t.1)
        .execute(self.store.writer())
        .await
        .unwrap()
        .last_insert_rowid()
    }

    /// Every row of every table, by table and rowid.
    async fn rows(&self) -> Rows {
        let mut all = Rows::new();
        let tables: Vec<String> = ::sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )
        .fetch_all(self.store.writer())
        .await
        .unwrap();
        for table in tables {
            let columns: Vec<String> =
                ::sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
                    .bind(&table)
                    .fetch_all(self.store.writer())
                    .await
                    .unwrap();
            for column in &columns {
                let sql = format!("SELECT rowid, quote(\"{column}\") FROM \"{table}\"");
                let cells: Vec<(i64, String)> = ::sqlx::query_as(::sqlx::AssertSqlSafe(sql))
                    .fetch_all(self.store.writer())
                    .await
                    .unwrap();
                for (id, cell) in cells {
                    let row = all.entry((table.clone(), id)).or_default();
                    row.insert(column.clone(), cell);
                }
            }
        }
        all
    }

    /// The rows of `rows` that are not A's own: B's, and the shared ones.
    fn not_a(&self, rows: Rows) -> Rows {
        let a = self.a.to_string();
        let own = |row: &Row| row.get("user_id") == Some(&a);
        rows.into_iter().filter(|(_, row)| !own(row)).collect()
    }

    /// B's rows alone.
    async fn of_b(&self) -> Rows {
        let b = self.b.to_string();
        let rows = self.rows().await.into_iter();
        rows.filter(|(_, row)| row.get("user_id") == Some(&b))
            .collect()
    }

    /// The word, the attempts and the notify ids of `txid`'s request.
    async fn request(&self, txid: &str) -> (String, i64, Vec<i64>) {
        let (word, attempts, notify): (String, i64, String) =
            ::sqlx::query_as("SELECT status, attempts, notify FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_one(self.store.writer())
                .await
                .unwrap();
        let notify: serde_json::Value = serde_json::from_str(&notify).unwrap();
        let ids = notify["transactionIds"].as_array().cloned();
        let ids = ids.unwrap_or_default();
        (
            word,
            attempts,
            ids.iter().filter_map(|id| id.as_i64()).collect(),
        )
    }

    async fn word(&self, transaction_id: i64) -> String {
        ::sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(self.store.writer())
            .await
            .unwrap()
    }

    /// A's new action and its signed transaction: the coins it holds spent,
    /// its outputs as asked, a change output to `LOCK`.
    async fn action_of_a(&self) -> (StorageCreateActionResult, Tx, i64) {
        let args = create(None, None, None);
        let made = self
            .store
            .create_action(&self.auth_a(), args)
            .await
            .unwrap();
        let inputs: Vec<_> = made
            .inputs
            .iter()
            .map(|i| (i.source_txid.clone(), i.source_vout))
            .collect();
        let mut outputs: Vec<_> = made.outputs.iter().collect();
        outputs.sort_by_key(|o| o.vout);
        let outputs: Vec<_> = outputs
            .iter()
            .map(|o| match o.locking_script.as_str() {
                "" => (o.satoshis, hex::decode(LOCK).unwrap()),
                script => (o.satoshis, hex::decode(script).unwrap()),
            })
            .collect();
        let id =
            ::sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE reference = ?")
                .bind(&made.reference)
                .fetch_one(self.store.writer())
                .await
                .unwrap();
        (made, signed(&inputs, &outputs, 0x41), id)
    }

    async fn process(
        &self,
        reference: &str,
        t: &Tx,
        no_send: bool,
        delayed: bool,
    ) -> Result<StorageProcessActionResults, Error> {
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: no_send,
            is_delayed: delayed,
            reference: Some(reference.into()),
            txid: Some(t.0.clone()),
            raw_tx: Some(t.1.clone()),
            send_with: vec![],
        };
        self.store.process_action(&self.auth_a(), args).await
    }
}

fn create(
    inputs: Option<Vec<CreateActionInput>>,
    beef: Option<Vec<u8>>,
    options: Option<CreateActionOptions>,
) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment".into(),
        input_beef: beef,
        inputs,
        outputs: Some(vec![CreateActionOutput {
            locking_script: hex::decode(LOCK).unwrap(),
            satoshis: 1_000,
            output_description: "an output".into(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options,
    }
}

// --- abortAction ------------------------------------------------------------

/// The caller's transaction is aborted; the other user's row of the txid,
/// what is built on it and the request the two share stay, at the abort and
/// at the status reviews after it.
#[tokio::test]
async fn an_abort_changes_the_callers_transaction_alone() {
    for (b_first, child_word) in [(true, "sending"), (true, "unproven"), (false, "sending")] {
        let f = Fixture::new().await;
        let t = raw(Some(&f.coin_a.0), 0x11, 5_000);
        let child = raw(Some(&t.0), 0x12, 4_000);
        let (ours, theirs);
        if b_first {
            theirs = f.tx(f.b, &t, "sending", "b-received", false).await;
            ours = f.tx(f.a, &t, "sending", "a-made", true).await;
        } else {
            ours = f.tx(f.a, &t, "sending", "a-made", true).await;
            theirs = f.tx(f.b, &t, "sending", "b-received", false).await;
        }
        let built = f.tx(f.b, &child, child_word, "b-child", true).await;
        f.out(f.b, theirs, &t.0, 5_000, false, Some(built)).await;
        f.out(f.b, built, &child.0, 4_000, true, None).await;
        f.req(&t, "unsent", &[ours, theirs], 0).await;
        f.req(&child, "unsent", &[built], 0).await;
        let before = f.of_b().await;
        let args = AbortActionArgs {
            reference: "a-made".into(),
        };
        let answer = f.store.abort_action(&f.auth_a(), args).await.unwrap();
        assert!(answer.aborted);
        for pass in 0..3 {
            let case = format!("b first {b_first}, child {child_word}, review {pass}");
            assert_eq!(f.word(ours).await, "failed", "{case}");
            assert_eq!(f.of_b().await, before, "{case}");
            assert_eq!(
                f.request(&t.0).await,
                ("unsent".into(), 0, vec![ours, theirs]),
                "{case}"
            );
            assert_eq!(f.request(&child.0).await.0, "unsent", "{case}");
            let memory: i64 = ::sqlx::query_scalar("SELECT COUNT(*) FROM broadcast_seen")
                .fetch_one(f.store.writer())
                .await
                .unwrap();
            assert_eq!(memory, 0, "{case}");
            MonitorStorage::review_status(&f.store).await.unwrap();
        }
    }
}

/// What the caller built on the aborted transaction ends with it; a request
/// another user's live row shares keeps its word there too.
#[tokio::test]
async fn an_abort_ends_the_callers_descendants_and_no_other_users_request() {
    let f = Fixture::new().await;
    let t = raw(Some(&f.coin_a.0), 0x11, 5_000);
    let child = raw(Some(&t.0), 0x12, 4_000);
    let alone = raw(Some(&child.0), 0x13, 3_000);
    let theirs = f.tx(f.b, &child, "sending", "b-received", false).await;
    let ours = f.tx(f.a, &t, "sending", "a-made", true).await;
    let ours_child = f.tx(f.a, &child, "sending", "a-child", true).await;
    let ours_alone = f.tx(f.a, &alone, "sending", "a-grandchild", true).await;
    f.out(f.a, ours, &t.0, 5_000, false, Some(ours_child)).await;
    f.out(f.a, ours_child, &child.0, 4_000, false, Some(ours_alone))
        .await;
    f.req(&t, "unsent", &[ours], 0).await;
    f.req(&child, "unsent", &[ours_child, theirs], 0).await;
    f.req(&alone, "unsent", &[ours_alone], 0).await;
    let before = f.of_b().await;
    let args = AbortActionArgs {
        reference: "a-made".into(),
    };
    f.store.abort_action(&f.auth_a(), args).await.unwrap();
    for id in [ours, ours_child, ours_alone] {
        assert_eq!(f.word(id).await, "failed");
    }
    assert_eq!(f.request(&t.0).await.0, "invalid");
    assert_eq!(f.request(&child.0).await.0, "unsent");
    assert_eq!(f.request(&alone.0).await.0, "invalid");
    assert_eq!(f.of_b().await, before);
}

// --- insertCertificateField ------------------------------------------------

#[tokio::test]
async fn a_certificate_field_goes_on_the_callers_certificate_alone() {
    let f = Fixture::new().await;
    let field = |certificate_id| TableCertificateField {
        certificate_field_id: 0,
        certificate_id,
        user_id: f.a,
        field_name: "email".into(),
        field_value: "value".into(),
        master_key: String::new(),
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let before = f.rows().await;
    for certificate in [f.cert_b, 9_999] {
        let refused = f
            .store
            .insert_certificate_field(&f.auth_a(), field(certificate))
            .await;
        assert!(
            matches!(refused, Err(Error::AccessDenied(_))),
            "{refused:?}"
        );
        assert_eq!(f.rows().await, before);
    }
    f.store
        .insert_certificate_field(&f.auth_a(), field(f.cert_a))
        .await
        .unwrap();
}

// --- purgeData -------------------------------------------------------------

/// Of the old ended requests a user's purge deletes the one only its own
/// rows name; the monitor's events are the store's and stay.
#[tokio::test]
async fn a_purge_deletes_what_is_the_callers_alone() {
    let f = Fixture::new().await;
    let [own, shared, theirs, nobodys] = [0x31, 0x32, 0x33, 0x34].map(|tag| raw(None, tag, 1_000));
    let mut ids = Vec::new();
    for (n, (user, t)) in [(f.a, &own), (f.a, &shared), (f.b, &shared), (f.b, &theirs)]
        .into_iter()
        .enumerate()
    {
        ids.push(f.tx(user, t, "failed", &format!("ended-{n}"), true).await);
    }
    f.req(&own, "invalid", &ids[..1], 200).await;
    f.req(&shared, "invalid", &ids[1..3], 200).await;
    f.req(&theirs, "doubleSpend", &ids[3..], 200).await;
    f.req(&nobodys, "invalid", &[], 200).await;
    ::sqlx::query("INSERT INTO monitor_events (event, details, created_at) VALUES ('an-event', '', '2020-01-01T00:00:00Z')")
        .execute(f.store.writer())
        .await
        .unwrap();
    let mut before = f.not_a(f.rows().await);
    let params = PurgeParams {
        max_age_days: 1,
        purge_completed: true,
        purge_failed: true,
    };
    WalletStorageWriter::purge_data(&f.store, &f.auth_a(), params.clone())
        .await
        .unwrap();
    let own_txid = format!("'{}'", own.0);
    before.retain(|(table, _), row| table != "proven_tx_reqs" || row["txid"] != own_txid);
    assert_eq!(f.not_a(f.rows().await), before);

    // The monitor's own purge is the one that takes the rest.
    let params = PurgeParams {
        purge_completed: false,
        ..params
    };
    MonitorStorage::purge_data(&f.store, params).await.unwrap();
    before.retain(|(table, _), _| table != "proven_tx_reqs" && table != "monitor_events");
    assert_eq!(f.not_a(f.rows().await), before);
}

// --- reviewStatus ----------------------------------------------------------

/// A user's status review names that user's transactions: the count of aged
/// requests is of those the caller has a transaction of, and a line of a row
/// it moved is of the caller's row.
#[tokio::test]
async fn a_status_review_counts_the_callers_requests() {
    let f = Fixture::new().await;
    let none = f.store.find_or_insert_user(&key("ee")).await.unwrap().0;
    let [own, shared, theirs, more, nobodys] =
        [0x35, 0x36, 0x37, 0x38, 0x39].map(|tag| raw(None, tag, 1_000));
    for (n, (user, t)) in [
        (f.a, &own),
        (f.a, &shared),
        (f.b, &shared),
        (f.b, &theirs),
        (f.b, &more),
    ]
    .into_iter()
    .enumerate()
    {
        f.tx(user, t, "sending", &format!("aged-{n}"), true).await;
    }
    for t in [&own, &shared, &theirs, &more, &nobodys] {
        f.req(t, "sending", &[], 10).await;
    }
    let aged = Utc::now() - chrono::Duration::days(1);
    let review = |auth: AuthId| {
        let store = &f.store;
        async move {
            WalletStorageWriter::review_status(store, &auth, aged)
                .await
                .unwrap()
                .log
        }
    };
    let auth_b = AuthId::with_user_id(key("bb"), f.b);
    let auth_none = AuthId::with_user_id(none.identity_key, none.user_id);
    let line = |n| format!("Found {n} aged proven_tx_reqs needing attention.\n");
    assert_eq!(review(f.auth_a()).await, line(2));
    assert_eq!(review(auth_b.clone()).await, line(3));
    assert_eq!(review(auth_none.clone()).await, "No issues found.\n");

    // Each user's own transaction, its request taken: the caller's review
    // moves and names the caller's row, and no other.
    for t in [&own, &theirs] {
        ::sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?")
            .bind(&t.0)
            .execute(f.store.writer())
            .await
            .unwrap();
    }
    let fixed = |n, t: &Tx| {
        format!(
            "{}Fixed tx {}: sending -> unproven (req=unmined).\nFixed 1 status mismatches.\n",
            line(n),
            t.0
        )
    };
    assert_eq!(review(auth_none).await, "No issues found.\n");
    assert_eq!(review(f.auth_a()).await, fixed(2, &own));
    assert_eq!(review(auth_b).await, fixed(3, &theirs));
}

/// The monitor's status review is the store's: it counts every user's rows.
#[tokio::test]
async fn the_monitors_status_review_counts_the_stores_rows() {
    let f = Fixture::new().await;
    let mut ids = Vec::new();
    for (n, user) in [f.a, f.a, f.b, f.b, f.b].into_iter().enumerate() {
        let t = raw(None, 0x51 + u8::try_from(n).unwrap(), 1_000);
        let id = f.tx(user, &t, "sending", &format!("ended-{n}"), true).await;
        f.req(&t, "invalid", &[id], 10).await;
        ids.push(id);
    }
    let log = MonitorStorage::review_status(&f.store).await.unwrap().log;
    assert!(
        log.contains("Marked 5 transactions as failed (proven_tx_req invalid)\n"),
        "{log}"
    );
    for id in ids {
        assert_eq!(f.word(id).await, "failed");
    }
}

// --- processAction ---------------------------------------------------------

/// The signed transaction spends the coins the action holds: one that
/// leaves a held coin out, or spends another, is refused and writes nothing.
#[tokio::test]
async fn a_signed_transaction_spends_the_coins_its_action_holds() {
    let f = Fixture::new().await;
    let (made, right, id) = f.action_of_a().await;
    let outputs: Vec<_> = Transaction::from_binary(&right.1)
        .unwrap()
        .outputs()
        .iter()
        .map(|o| (o.satoshis.unwrap(), o.locking_script.to_binary()))
        .collect();
    let held = (f.coin_a.0.clone(), 0);
    let other = (f.coin_b.0.clone(), 0);
    let before = f.rows().await;
    for inputs in [vec![other.clone()], vec![held.clone(), other]] {
        let wrong = signed(&inputs, &outputs, 0x41);
        let refused = f.process(&made.reference, &wrong, false, true).await;
        assert!(
            matches!(refused, Err(Error::ValidationError(_))),
            "{refused:?}"
        );
        assert_eq!(f.rows().await, before);
    }
    f.process(&made.reference, &right, false, true)
        .await
        .unwrap();
    assert_eq!(f.word(id).await, "sending");
}

/// Processing a transaction another user's live row already names keeps the
/// request's word and unites the ids it notifies; the caller's row reads
/// what the request says.
#[tokio::test]
async fn processing_a_shared_txid_unites_the_request() {
    for (word, b_word) in [
        ("unsent", "sending"),
        ("sending", "sending"),
        ("unmined", "unproven"),
        ("callback", "unproven"),
        ("completed", "completed"),
    ] {
        for (no_send, delayed) in [(true, false), (false, true), (false, false)] {
            let case = format!("{word} beside {b_word}, noSend {no_send}, delayed {delayed}");
            let f = Fixture::new().await;
            let (made, t, ours) = f.action_of_a().await;
            let theirs = f.tx(f.b, &t, b_word, "b-received", false).await;
            f.out(f.b, theirs, &t.0, 1_000, true, None).await;
            f.req(&t, word, &[theirs], 0).await;
            let before = f.of_b().await;
            let answer = f.process(&made.reference, &t, no_send, delayed).await;
            let answer = answer.unwrap().send_with_results.unwrap();
            assert_eq!(f.of_b().await, before, "{case}");
            assert_eq!(
                f.request(&t.0).await,
                (word.into(), 0, vec![theirs, ours]),
                "{case}"
            );
            let sent = matches!(word, "unmined" | "callback" | "completed");
            let expected = match (no_send, sent) {
                (true, _) => "nosend",
                (false, true) => "unproven",
                (false, false) => "sending",
            };
            assert_eq!(f.word(ours).await, expected, "{case}");
            let answered: Vec<_> = answer.iter().map(|r| r.status.as_str()).collect();
            let expected: &[&str] = if no_send { &[] } else { &[expected] };
            assert_eq!(answered, expected, "{case}");
        }
    }
}

/// A caller's `noSend` action named in a later `sendWith`: beside a request
/// another user's live row has asking, nothing goes back, and the caller's
/// row follows the request.
#[tokio::test]
async fn sending_a_stored_action_never_takes_a_shared_request_back() {
    for (word, b_word, expected) in [
        ("sending", "sending", "sending"),
        ("unmined", "unproven", "unproven"),
        ("completed", "completed", "unproven"),
    ] {
        for beside_new in [false, true] {
            let case = format!("{word} beside {b_word}, with a new action {beside_new}");
            let f = Fixture::new().await;
            let t = raw(Some(&f.coin_b.0), 0x51, 1_000);
            let ours = f.tx(f.a, &t, "nosend", "a-kept", true).await;
            let theirs = f.tx(f.b, &t, b_word, "b-row", false).await;
            f.req(&t, word, &[ours, theirs], 0).await;
            ::sqlx::query("UPDATE proven_tx_reqs SET input_beef = ?")
                .bind(Beef::new().to_binary().unwrap())
                .execute(f.store.writer())
                .await
                .unwrap();
            let before = f.of_b().await;
            if beside_new {
                let (made, own, _) = f.action_of_a().await;
                let args = StorageProcessActionArgs {
                    is_new_tx: true,
                    is_send_with: true,
                    is_no_send: false,
                    is_delayed: true,
                    reference: Some(made.reference),
                    txid: Some(own.0),
                    raw_tx: Some(own.1),
                    send_with: vec![t.0.clone()],
                };
                f.store.process_action(&f.auth_a(), args).await.unwrap();
            } else {
                let args = StorageProcessActionArgs {
                    is_new_tx: false,
                    is_send_with: true,
                    is_no_send: false,
                    is_delayed: true,
                    reference: None,
                    txid: None,
                    raw_tx: None,
                    send_with: vec![t.0.clone()],
                };
                f.store.process_action(&f.auth_a(), args).await.unwrap();
            }
            assert_eq!(f.request(&t.0).await.0, word, "{case}");
            assert_eq!(f.word(ours).await, expected, "{case}");
            assert_eq!(f.of_b().await, before, "{case}");
        }
    }
}

// --- createAction ----------------------------------------------------------

/// `trustSelf: "known"` vouches for the caller's own transactions and for
/// proven ones: a txid only another user holds unsent answers as one the
/// store does not hold.
#[tokio::test]
async fn a_known_txid_is_one_the_caller_holds_or_a_proven_one() {
    let known = || {
        Some(CreateActionOptions {
            trust_self: Some(TrustSelf::Known),
            ..Default::default()
        })
    };
    let input = |txid: &str| {
        Some(vec![CreateActionInput {
            outpoint: Outpoint::from_string(&format!("{txid}.0")).unwrap(),
            input_description: "an input".into(),
            unlocking_script: None,
            unlocking_script_length: Some(107),
            sequence_number: None,
        }])
    };
    // An output `OP_NOP`, spent by `OP_1`.
    let open = |source: &str, sats| {
        let lock = vec![(sats, vec![0x61])];
        signed(&[(source.to_string(), 0)], &lock, 0x51)
    };
    let child_naming = |parent: &str| {
        let child = open(parent, 20_000);
        let mut beef = Beef::new();
        beef.merge_raw_tx(child.1.clone(), None).unwrap();
        let bare = beef.to_binary().unwrap();
        beef.merge_txid_only(bsv_rs::Txid::from_hex(parent).unwrap());
        (child, beef.to_binary().unwrap(), bare)
    };
    let holds = |bytes: &[u8], t: &Tx| bytes.windows(t.1.len()).any(|w| w == t.1);

    // The other user's unsent transaction, named two ways.
    let f = Fixture::new().await;
    let tracker = || std::sync::Arc::new(MockChainTracker::always_valid(900_100));
    f.store.set_chain_tracker(tracker()).await;
    let kept = open(&f.coin_b.0, 50_000);
    let theirs = f.tx(f.b, &kept, "nosend", "b-kept", true).await;
    f.req(&kept, "nosend", &[theirs], 0).await;
    let nowhere = open(&hex::encode([0x53; 32]), 50_000);
    // The tracker's answers are the store's record, no user's row.
    let users_rows = |mut rows: Rows| {
        rows.retain(|(table, _), _| table != "proof_root_checks");
        rows
    };
    let before = users_rows(f.rows().await);
    let mut answers = Vec::new();
    for parent in [&kept.0, &nowhere.0] {
        let (child, named, bare) = child_naming(parent);
        for beef in [named, bare] {
            let args = create(input(&child.0), Some(beef), known());
            let refused = f.store.create_action(&f.auth_a(), args).await;
            let text = refused.map(|made| holds(&made.input_beef.unwrap(), &kept));
            let text = text
                .expect_err("answered; the other user's bytes in it")
                .to_string();
            let text = text.split("; roots").next().unwrap();
            answers.push(text.replace(parent, "P"));
        }
    }
    assert_eq!(answers[..2], answers[2..], "the same as an unknown txid");
    assert_eq!(users_rows(f.rows().await), before);

    // The caller's own, and a proven one.
    let f = Fixture::new().await;
    f.store.set_chain_tracker(tracker()).await;
    let own = open(&f.coin_a.0, 50_000);
    let id = f.tx(f.a, &own, "unproven", "a-made", true).await;
    f.req(&own, "unmined", &[id], 0).await;
    let mined = open(&f.coin_b.0, 50_000);
    f.proven(&mined, 900_002).await;
    for parent in [&own, &mined] {
        let (child, named, _) = child_naming(&parent.0);
        let args = create(input(&child.0), Some(named), known());
        let made = f.store.create_action(&f.auth_a(), args).await.unwrap();
        assert!(holds(&made.input_beef.unwrap(), parent));
    }
}

// --- the two calls after the wallet's post ----------------------------------

/// What the maker's post heard, by the word this file names it by.
fn heard(name: &str, txid: &str) -> (BroadcastOutcome, Vec<PostBeefResult>) {
    let details = vec!["a word".to_string()];
    let taken = PostTxResultForTxid {
        txid: txid.into(),
        status: "success".into(),
        double_spend: false,
        competing_txs: None,
        data: None,
        service_error: false,
        orphan_mempool: false,
        block_hash: None,
        block_height: None,
        notes: vec![],
    };
    let word = PostBeefResult {
        name: "an-instance".into(),
        status: "success".into(),
        txid_results: vec![taken],
        error: None,
        notes: vec![],
    };
    match name {
        "taken" => (BroadcastOutcome::Success, vec![word]),
        "taken, unnamed" => (BroadcastOutcome::Success, vec![]),
        "refused" => (BroadcastOutcome::InvalidTx { details }, vec![]),
        "double spend" => (
            BroadcastOutcome::DoubleSpend {
                competing_txs: vec!["cd".repeat(32)],
                details,
            },
            vec![],
        ),
        "orphan" => (BroadcastOutcome::OrphanMempool { details }, vec![]),
        _ => (BroadcastOutcome::ServiceError { details }, vec![]),
    }
}

impl Fixture {
    /// A user's call after the post of `txid`: `update_transaction_status_after_post`
    /// where `with_words`, else `update_transaction_status_after_broadcast`.
    async fn after(
        &self,
        auth: &AuthId,
        with_words: bool,
        txid: &str,
        name: &str,
    ) -> Result<(), Error> {
        let (outcome, words) = heard(name, txid);
        let store = &self.store;
        if with_words {
            let fault = (name == "nothing sent").then_some("no instance answered");
            store
                .update_transaction_status_after_post(auth, txid, &outcome, &words, fault)
                .await
        } else {
            store
                .update_transaction_status_after_broadcast(auth, txid, &outcome)
                .await
        }
    }

    /// `txid`'s request: its word, its attempts and its re-ask clock.
    async fn clock(&self, txid: &str) -> (String, i64, String) {
        ::sqlx::query_as(
            "SELECT status, attempts, CAST(updated_at AS TEXT) FROM proven_tx_reqs WHERE txid = ?",
        )
        .bind(txid)
        .fetch_one(self.store.writer())
        .await
        .unwrap()
    }
}

/// Each cell of `rows` that differs in `now`.
fn moved(rows: &Rows, now: &Rows) -> Vec<String> {
    let mut all = Vec::new();
    for (at, row) in rows {
        let new = now.get(at).cloned().unwrap_or_default();
        for (column, was) in row {
            let is = new.get(column).map_or("gone", String::as_str);
            if is != was && column != "updated_at" {
                all.push(format!("{}.{column} {was} -> {is}", at.0));
            }
        }
    }
    if now.len() != rows.len() {
        all.push(format!("{} rows -> {}", rows.len(), now.len()));
    }
    all
}

const HEARD: [&str; 6] = [
    "taken",
    "taken, unnamed",
    "refused",
    "double spend",
    "orphan",
    "nothing sent",
];

/// The maker's call moves the maker's transaction; the receiver's row, its
/// coins and the re-ask of the request the two share stay. An instance's
/// take is the request's word.
#[tokio::test]
async fn the_word_of_a_post_moves_the_callers_transaction_alone() {
    let mut wrong = Vec::new();
    for with_words in [false, true] {
        for name in HEARD {
            for b_word in ["sending", "unproven", "nosend", "failed"] {
                let f = Fixture::new().await;
                let t = raw(Some(&f.coin_a.0), 0x11, 5_000);
                let ours = f.tx(f.a, &t, "sending", "a-made", true).await;
                // B received it, or made it too and gave it up, its own row
                // of the coin the transaction spends free again.
                let theirs = f
                    .tx(
                        f.b,
                        &t,
                        b_word,
                        "b-row",
                        b_word == "failed" || b_word == "nosend",
                    )
                    .await;
                f.out(f.b, theirs, &t.0, 5_000, b_word == "unproven", None)
                    .await;
                let coin = f.tx(f.b, &f.coin_a, "completed", "b-coin", false).await;
                f.out(f.b, coin, &f.coin_a.0, 100_000, true, None).await;
                f.req(&t, "unsent", &[ours, theirs], 1).await;
                let before = f.of_b().await;
                let clock = f.clock(&t.0).await;
                f.after(&f.auth_a(), with_words, &t.0, name).await.unwrap();

                let case = format!("with words {with_words}, {name}, B's row {b_word}");
                let b_moved = moved(&before, &f.of_b().await);
                if !b_moved.is_empty() {
                    wrong.push(format!("{case}: {b_moved:?}"));
                }
                let taken = name.starts_with("taken");
                let ours = f.word(ours).await;
                if ours != if taken { "unproven" } else { "sending" } {
                    wrong.push(format!("{case}: A's row {ours}"));
                }
                let now = f.clock(&t.0).await;
                let b_live = ["sending", "unproven"].contains(&b_word);
                let named = with_words && name == "taken";
                let right = match (taken, b_live) {
                    (true, _) if named || !b_live => now.0 == "unmined",
                    (false, false) => (now.0.as_str(), now.1) == ("unsent", 1),
                    _ => now == clock,
                };
                if !right {
                    wrong.push(format!("{case}: the request {clock:?} -> {now:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A take heard after the caller gave its transaction up brings the caller's
/// back, with its coin; the other user's row that was given up too, and its
/// own row of that coin, stay.
#[tokio::test]
async fn a_take_after_a_release_recovers_the_callers_transaction_alone() {
    let mut wrong = Vec::new();
    for with_words in [false, true] {
        let f = Fixture::new().await;
        let t = raw(Some(&f.coin_a.0), 0x11, 5_000);
        let ours = f.tx(f.a, &t, "failed", "a-made", true).await;
        let theirs = f.tx(f.b, &t, "failed", "b-made", true).await;
        f.out(f.a, ours, &t.0, 5_000, false, None).await;
        f.out(f.b, theirs, &t.0, 5_000, false, None).await;
        let coin = f.tx(f.b, &f.coin_a, "completed", "b-coin", false).await;
        f.out(f.b, coin, &f.coin_a.0, 100_000, true, None).await;
        f.req(&t, "invalid", &[ours, theirs], 1).await;
        let before = f.of_b().await;
        f.after(&f.auth_a(), with_words, &t.0, "taken")
            .await
            .unwrap();
        let b_moved = moved(&before, &f.of_b().await);
        if !b_moved.is_empty() {
            wrong.push(format!("with words {with_words}: {b_moved:?}"));
        }
        assert_eq!(f.word(ours).await, "unproven");
        assert_eq!(f.clock(&t.0).await.0, "unmined");
        let coin: (bool, Option<i64>) = ::sqlx::query_as(
            "SELECT spendable, spent_by FROM outputs WHERE user_id = ? AND txid = ?",
        )
        .bind(f.a)
        .bind(&f.coin_a.0)
        .fetch_one(f.store.writer())
        .await
        .unwrap();
        assert_eq!(coin, (false, Some(ours)));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The other user's transaction follows the request the take moved by the
/// monitor: a status frame about the txid lifts it, and brings back one that
/// was given up.
#[tokio::test]
async fn the_other_users_transaction_follows_by_the_monitor() {
    for (b_word, made) in [("sending", false), ("failed", true)] {
        let f = Fixture::new().await;
        let t = raw(Some(&f.coin_a.0), 0x11, 5_000);
        let ours = f.tx(f.a, &t, "sending", "a-made", true).await;
        let theirs = f.tx(f.b, &t, b_word, "b-row", made).await;
        f.req(&t, "unsent", &[ours, theirs], 1).await;
        f.after(&f.auth_a(), true, &t.0, "taken").await.unwrap();
        assert_eq!(f.word(ours).await, "unproven");
        assert_eq!(f.word(theirs).await, b_word);
        f.store
            .mark_transaction_seen_on_network(&t.0)
            .await
            .unwrap();
        assert_eq!(f.word(theirs).await, "unproven", "{b_word}");
        assert_eq!(f.clock(&t.0).await.0, "unmined");
    }
}

/// A txid the caller has no transaction of is not found, whether the store
/// holds it or not, and nothing is written.
#[tokio::test]
async fn the_word_of_a_post_needs_a_transaction_of_the_callers() {
    let mut wrong = Vec::new();
    for with_words in [false, true] {
        for name in HEARD {
            let f = Fixture::new().await;
            let t = raw(Some(&f.coin_b.0), 0x11, 5_000);
            let theirs = f.tx(f.b, &t, "sending", "b-made", true).await;
            f.req(&t, "unsent", &[theirs], 1).await;
            let before = f.rows().await;
            for txid in [t.0.clone(), "ef".repeat(32)] {
                let answer = f.after(&f.auth_a(), with_words, &txid, name).await;
                let changed = moved(&before, &f.rows().await);
                if !matches!(answer, Err(Error::NotFound { .. })) || !changed.is_empty() {
                    wrong.push(format!(
                        "with words {with_words}, {name}: {answer:?} {changed:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
