//! A store file of two wallets with history, as a version before 0.14.0 made
//! one: Alice pays Bob, one txid that both of them hold.
#![allow(dead_code)]

use std::sync::Arc;

use ::sqlx::{Connection, SqliteConnection};
use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::transaction::{Beef, MerklePath};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::storage::entities::{TableCertificate, TableCertificateField};
use bsv_wallet_toolbox_rs::*;
use chrono::Utc;

use crate::common::{derived_key, p2pkh_bytes, payment};
use crate::standing::*;

pub const SHARED: &str = "2222222222222222222222222222222222222222222222222222222222222222";

/// The received coins each wallet starts with.
const COINS: u32 = 12;

pub struct Owner {
    pub root: PrivateKey,
    pub identity: String,
    pub user_id: i64,
}

impl Owner {
    pub fn auth(&self) -> AuthId {
        AuthId::with_user_id(&self.identity, self.user_id)
    }
}

pub struct Several {
    pub dir: tempfile::TempDir,
    pub path: String,
    pub owners: Vec<Owner>,
    /// Alice's payment to Bob, mined: both hold it.
    pub mined: String,
    /// A payment of Alice's that waits for its proof.
    pub waits: String,
}

pub async fn wallet_of(root: &PrivateKey, store: &StorageSqlx) -> W {
    let w: W = Wallet::new(Some(root.clone()), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(store, u32::MAX)
        .await
        .unwrap();
    w
}

pub async fn close(store: StorageSqlx) {
    store.pool().close().await;
    store.writer().close().await;
}

/// A proof the store checks, each at a height of its own.
async fn mined_at(store: &StorageSqlx, txid: &str, height: u32) {
    let leaf = bsv_rs::Txid::from_hex(txid).unwrap();
    let path = MerklePath::from_coinbase_txid(leaf, height).to_binary();
    let stored = store
        .ingest_merkle_proof(txid, &path.unwrap(), height, &"cc".repeat(32), None)
        .await
        .unwrap();
    assert!(
        matches!(stored, ProofIngestOutcome::Ingested(_)),
        "{stored:?}"
    );
}

/// A signed payment of 1000 satoshis to the key `to` derives, with a coin of
/// the payer's own in the basket `kept`; its atomic BEEF and txid.
async fn pay_to(w: &W, from: &PrivateKey, to: &PrivateKey, suffix: &str) -> (Vec<u8>, String) {
    let mut args = payment_of(1_000, true, true);
    let outputs = args.outputs.as_mut().unwrap();
    let theirs = derived_key(to, &from.public_key(), PREFIX, suffix);
    outputs[0].locking_script = p2pkh_bytes(&theirs);
    let mut own = outputs[0].clone();
    own.locking_script = p2pkh_bytes(&from.public_key());
    own.satoshis = 500;
    own.basket = Some("kept".into());
    own.tags = Some(vec!["own".into()]);
    outputs.push(own);
    args.options.as_mut().unwrap().randomize_outputs = Some(false);
    let paid = w.create_action(args, APP).await.unwrap();
    let txid = paid.txid.unwrap().to_string();
    let held: Vec<u8> =
        ::sqlx::query_scalar("SELECT input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(w.storage().pool())
            .await
            .unwrap();
    let mut beef = Beef::from_binary(&held).unwrap();
    beef.merge_raw_tx(paid.tx.unwrap(), None).unwrap();
    let subject = bsv_rs::Txid::from_hex(&txid).unwrap();
    (beef.to_binary_atomic(subject).unwrap(), txid)
}

async fn take(w: &W, from: &PrivateKey, tx: Vec<u8>, suffix: &str) {
    let args = InternalizeActionArgs {
        tx,
        outputs: vec![payment(0, PREFIX, suffix, &from.public_key().to_hex())],
        description: "a payment in".into(),
        labels: Some(vec!["received".into()]),
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
}

/// A certificate of the owner's, not stored yet, and its field.
pub fn certificate_of(owner: &Owner) -> (TableCertificate, TableCertificateField) {
    let now = Utc::now();
    let certificate = TableCertificate {
        certificate_id: 0,
        user_id: owner.user_id,
        cert_type: "dHlwZQ==".into(),
        serial_number: format!("serial of {}", owner.identity),
        certifier: format!("02{}", "cc".repeat(32)),
        subject: owner.identity.clone(),
        verifier: None,
        revocation_outpoint: String::new(),
        signature: String::new(),
        created_at: now,
        updated_at: now,
        fields: None,
    };
    let field = TableCertificateField {
        certificate_field_id: 0,
        certificate_id: 0,
        user_id: owner.user_id,
        field_name: "name".into(),
        field_value: format!("name of {}", owner.identity),
        master_key: "key".into(),
        created_at: now,
        updated_at: now,
    };
    (certificate, field)
}

/// The users of the file, all of them or one: this version serves a store
/// that holds one, so each wallet has the file to itself while it acts, and
/// the file holds them all in the end, as an earlier version's did.
pub struct Users(pub SqliteConnection);

impl Users {
    pub async fn of(path: &str) -> Self {
        let mut conn = connect(path).await;
        ::sqlx::raw_sql("PRAGMA foreign_keys = OFF")
            .execute(&mut conn)
            .await
            .unwrap();
        Self(conn)
    }

    pub async fn are(&mut self, owners: &[Owner]) {
        let conn = &mut self.0;
        ::sqlx::raw_sql("BEGIN IMMEDIATE; DELETE FROM users")
            .execute(&mut *conn)
            .await
            .unwrap();
        for owner in owners {
            add_user(conn, owner.user_id, &owner.identity).await;
        }
        ::sqlx::raw_sql("COMMIT").execute(conn).await.unwrap();
    }
}

/// A `users` row, as an earlier version's `find_or_insert_user` wrote it.
pub async fn add_user(conn: &mut SqliteConnection, user_id: i64, identity: &str) {
    ::sqlx::query("INSERT INTO users (user_id, identity_key, active_storage) VALUES (?, ?, ?)")
        .bind(user_id)
        .bind(identity)
        .bind(SHARED)
        .execute(conn)
        .await
        .unwrap();
}

/// A connection of the test's own to the file at `path`.
pub async fn connect(path: &str) -> SqliteConnection {
    let options = ::sqlx::sqlite::SqliteConnectOptions::new().filename(path);
    SqliteConnection::connect_with(&options).await.unwrap()
}

impl Several {
    pub async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("several.db").to_str().unwrap().to_string();
        let store = StorageSqlx::open(&path).await.unwrap();
        store.migrate("several", SHARED).await.unwrap();
        close(store).await;
        let mut users = Users::of(&path).await;

        let mut owners = Vec::new();
        let mut wallets = Vec::new();
        for (at, byte) in (0u32..).zip(["11", "12"]) {
            let root = PrivateKey::from_hex(&byte.repeat(32)).unwrap();
            let owner = Owner {
                identity: root.public_key().to_hex(),
                root,
                user_id: i64::from(at) + 1,
            };
            users.are(std::slice::from_ref(&owner)).await;
            let store = StorageSqlx::open(&path).await.unwrap();
            store.make_available().await.unwrap();
            store
                .find_or_create_default_basket(owner.user_id)
                .await
                .unwrap();
            let w = wallet_of(&owner.root, &store).await;
            for number in 0..COINS {
                let suffix = to_base64(format!("a coin, number {number}").as_bytes());
                let coin = fund(&owner.root, &w, &suffix).await;
                mined_at(&store, &coin, HEIGHT + COINS * at + number).await;
            }
            let (certificate, field) = certificate_of(&owner);
            store
                .insert_certificate_with_fields(&owner.auth(), certificate, vec![field])
                .await
                .unwrap();
            owners.push(owner);
            wallets.push(w);
        }
        let [alice, bob] = &owners[..] else {
            unreachable!()
        };

        users.are(&owners[..1]).await;
        let (tx, mined) = pay_to(&wallets[0], &alice.root, &bob.root, SUFFIXES[0]).await;
        let waits = pay(&wallets[0], 700).await;
        unsigned(&wallets[0], 600).await;
        users.are(&owners[1..]).await;
        take(&wallets[1], &alice.root, tx, SUFFIXES[0]).await;
        mined_at(wallets[1].storage(), &mined, HEIGHT + 50).await;

        users.are(&owners).await;
        for w in wallets {
            close(w.storage().clone()).await;
        }
        users.0.close().await.unwrap();
        Self {
            dir,
            path,
            owners,
            mined,
            waits,
        }
    }

    /// A connection of the test's own to the file.
    pub async fn file(&self) -> SqliteConnection {
        connect(&self.path).await
    }
}

/// Every cell of every table, and the schema.
pub async fn dump(conn: &mut SqliteConnection) -> String {
    let mut all = String::new();
    let tables: Vec<(String, Option<String>)> = ::sqlx::query_as(
        "SELECT name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    for (table, sql) in tables {
        all.push_str(&format!("{sql:?}\n"));
        if !sql.is_some_and(|sql| sql.starts_with("CREATE TABLE")) {
            continue;
        }
        let columns: Vec<String> = ::sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
            .bind(&table)
            .fetch_all(&mut *conn)
            .await
            .unwrap();
        let cells: Vec<String> = columns.iter().map(|c| format!("quote(\"{c}\")")).collect();
        let sql = format!(
            "SELECT {} FROM \"{table}\" ORDER BY 1",
            cells.join(" || '|' || ")
        );
        let rows: Vec<String> = ::sqlx::query_scalar(::sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await
            .unwrap();
        all.push_str(&format!("{table}: {rows:#?}\n"));
    }
    all
}
