//! A store that holds two users, A and B, each with a proven coin and a
//! certificate; its rows read whole, so a test can say whose moved.
#![allow(dead_code)]

use std::collections::BTreeMap;

use bsv_rs::transaction::{MerklePath, MerklePathLeaf, Transaction};
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput,
};
use bsv_wallet_toolbox_rs::storage::entities::TableCertificate;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx};
use chrono::Utc;

pub const STORE_KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";
pub const LOCK: &str = "76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac";

pub type Tx = (String, Vec<u8>);
pub type Row = BTreeMap<String, String>;
pub type Rows = BTreeMap<(String, i64), Row>;

pub fn key(byte: &str) -> String {
    format!("02{}", byte.repeat(32))
}

/// One input (`parent:0`, or a made-up outpoint), one output of `sats`.
pub fn raw(parent: Option<&str>, tag: u8, sats: u64) -> Tx {
    let source = parent.map_or_else(|| hex::encode([tag; 32]), str::to_string);
    signed(&[(source, 0)], &[(sats, hex::decode(LOCK).unwrap())], tag)
}

pub fn signed(inputs: &[(String, u32)], outputs: &[(u64, Vec<u8>)], tag: u8) -> Tx {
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

pub fn bump(txid: &str, height: u32) -> MerklePath {
    let leaf = MerklePathLeaf::new_txid(0, bsv_rs::Txid::from_hex(txid).unwrap());
    MerklePath::new(height, vec![vec![leaf]]).unwrap()
}

pub struct Fixture {
    pub store: StorageSqlx,
    pub a: i64,
    pub b: i64,
    pub cert_a: i64,
    pub cert_b: i64,
    pub coin_a: Tx,
    pub coin_b: Tx,
}

impl Fixture {
    pub async fn new() -> Self {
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

    pub fn auth_a(&self) -> AuthId {
        AuthId::with_user_id(key("aa"), self.a)
    }

    pub fn auth_b(&self) -> AuthId {
        AuthId::with_user_id(key("bb"), self.b)
    }

    pub async fn tx(
        &self,
        user: i64,
        t: &Tx,
        status: &str,
        reference: &str,
        outgoing: bool,
    ) -> i64 {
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

    pub async fn out(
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

    pub async fn req(&self, t: &Tx, status: &str, notify: &[i64], days: i64) -> i64 {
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

    pub async fn proven(&self, t: &Tx, height: u32) -> i64 {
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

    /// Every row of every table, by table and rowid. A table with none
    /// (migration 010's `tx_inputs` and `action_relations`) says what a
    /// transaction's own bytes say, no user's word, and is left out.
    pub async fn rows(&self) -> Rows {
        let mut all = Rows::new();
        let tables: Vec<String> = ::sqlx::query_scalar(
            "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type = 'table' \
             AND NOT wr AND name NOT LIKE 'sqlite_%'",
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
    pub fn not_a(&self, rows: Rows) -> Rows {
        let a = self.a.to_string();
        let own = |row: &Row| row.get("user_id") == Some(&a);
        rows.into_iter().filter(|(_, row)| !own(row)).collect()
    }

    /// B's rows alone.
    pub async fn of_b(&self) -> Rows {
        let b = self.b.to_string();
        let rows = self.rows().await.into_iter();
        rows.filter(|(_, row)| row.get("user_id") == Some(&b))
            .collect()
    }

    /// The word, the attempts and the notify ids of `txid`'s request.
    pub async fn request(&self, txid: &str) -> (String, i64, Vec<i64>) {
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

    pub async fn word(&self, transaction_id: i64) -> String {
        ::sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(self.store.writer())
            .await
            .unwrap()
    }

    /// A's new action and its signed transaction: the coins it holds spent,
    /// its outputs as asked, a change output to `LOCK`.
    pub async fn action_of_a(&self) -> (StorageCreateActionResult, Tx, i64) {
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

    pub async fn process(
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

pub fn create(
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
