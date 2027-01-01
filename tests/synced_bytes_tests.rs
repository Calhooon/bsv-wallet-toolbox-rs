//! WHAT A SYNC STORES AND SENDS WHERE A ROW'S BYTES ARE NOT ITS TXID'S (#977).
//!
//! A chunk brings a transaction in three rows: its action's, its request's and
//! its proof's. X is a received coin, proven; P is a payment of the wallet's
//! that waits to be sent. A test puts another transaction's bytes in one of the
//! rows a chunk brings of them, or in all, for a store that holds nothing of
//! the transaction and for one that does: what the rows hold after, what the
//! sender is told, and what each reader then makes of it, recorded in
//! `vectors/stored_bytes.txt`.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/kept_net.rs"]
mod kept_net;
#[path = "common/recorded.rs"]
mod recorded;
#[path = "common/standing.rs"]
mod standing;

use std::fmt::Write;
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::storage::entities::{
    ProvenTxReqStatus, TableProvenTx, TransactionStatus,
};
use bsv_wallet_toolbox_rs::storage::{RequestSyncChunkArgs, SyncChunk, SyncOffset};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageSync,
    WalletStorageWriter,
};
use chrono::{DateTime, Utc};
use kept_net::Net;
use recorded::recorded;
use standing::{each_mined, fund, mined_at, open, payment_of, Headers, APP, HEIGHT, SUFFIXES};

const TABLES: [&str; 3] = ["transactions", "proven_tx_reqs", "proven_txs"];

/// The rows a chunk brings with another transaction's bytes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Wrong {
    Action,
    Request,
    Proof,
    Every,
    /// Every row, and with no bytes at all.
    EveryEmpty,
}

impl Wrong {
    fn has(self, row: Wrong) -> bool {
        self == row || matches!(self, Wrong::Every | Wrong::EveryEmpty)
    }

    fn brings(self) -> Option<Vec<u8>> {
        (self != Wrong::EveryEmpty).then(anothers)
    }
}

/// What the store that is given the chunk holds of the transaction, in every
/// row it has of it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    NoRow,
    Own,
    Anothers,
    Nothing,
}

const HELD: [Held; 4] = [Held::NoRow, Held::Own, Held::Anothers, Held::Nothing];

fn anothers() -> Vec<u8> {
    common::competitor_of(&"22".repeat(32), 0).to_binary()
}

/// The wallet whose rows travel.
struct Source {
    root: PrivateKey,
    store: StorageSqlx,
    x: String,
    p: String,
}

fn asked(from: &StorageSqlx, to: &str, identity: &str) -> RequestSyncChunkArgs {
    let names = "provenTx outputBasket outputTag txLabel transaction output txLabelMap \
                 outputTagMap certificate certificateField commission provenTxReq";
    let offsets = names.split_whitespace().map(|name| SyncOffset {
        name: name.into(),
        offset: 0,
    });
    RequestSyncChunkArgs {
        from_storage_identity_key: from.storage_identity_key().to_string(),
        to_storage_identity_key: to.to_string(),
        identity_key: identity.into(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: offsets.collect(),
    }
}

impl Source {
    async fn new() -> Self {
        let root = PrivateKey::random();
        let (store, w) = open(&root, "1").await;
        let paid_from = fund(&root, &w, SUFFIXES[0]).await;
        each_mined(&store, &[paid_from]).await;
        let paid = w.create_action(payment_of(1000, false, true), APP).await;
        let p = paid.unwrap().txid.unwrap().to_string();
        let x = fund(&root, &w, SUFFIXES[1]).await;
        mined_at(&store, &x, HEIGHT + 2).await;
        // The bundle X came in carries its bytes: the rows alone are to.
        for table in &TABLES[..2] {
            let strip = format!("UPDATE {table} SET input_beef = NULL WHERE txid = ?");
            let strip = sqlx::query(sqlx::AssertSqlSafe(strip)).bind(&x);
            strip.execute(store.writer()).await.unwrap();
        }
        Self { root, store, x, p }
    }

    fn args(&self) -> RequestSyncChunkArgs {
        asked(
            &self.store,
            &"2".repeat(64),
            &self.root.public_key().to_hex(),
        )
    }

    async fn chunk(&self) -> SyncChunk {
        self.store.get_sync_chunk(self.args()).await.unwrap()
    }
}

/// The store a chunk is given to, and its wallet.
struct Given<'a> {
    source: &'a Source,
    store: StorageSqlx,
    w: Wallet<StorageSqlx, Net>,
}

async fn raw_of(store: &StorageSqlx, table: &str, txid: &str) -> Option<Option<Vec<u8>>> {
    let read = format!("SELECT raw_tx FROM {table} WHERE txid = ?");
    let read = sqlx::query_scalar(sqlx::AssertSqlSafe(read)).bind(txid);
    read.fetch_optional(store.pool()).await.unwrap()
}

/// What bytes are, asked of `txid`.
fn whose(raw: Option<&[u8]>, txid: &str) -> &'static str {
    match raw {
        None => "none",
        Some([]) => "empty",
        Some(raw) => match Transaction::from_binary(raw) {
            Ok(tx) if tx.id().eq_ignore_ascii_case(txid) => "its own",
            Ok(_) => "another's",
            Err(_) => "no transaction's",
        },
    }
}

impl<'a> Given<'a> {
    async fn new(source: &'a Source) -> Self {
        Self::named(source, "2").await
    }

    async fn named(source: &'a Source, key: &str) -> Self {
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("given", &key.repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        // The services have the bytes of both.
        let mut bytes = Vec::new();
        for txid in [&source.x, &source.p] {
            let raw = raw_of(&source.store, "transactions", txid).await;
            bytes.push((txid.clone(), raw.flatten().unwrap()));
        }
        let w = Wallet::new(Some(source.root.clone()), store.clone(), Net::with(bytes));
        let w = w.await.unwrap();
        store.set_chain_tracker(Arc::new(Headers)).await;
        MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
            .await
            .unwrap();
        Self { source, store, w }
    }

    /// The rows of `txid` as `held` says, then a chunk that brings them a day
    /// newer with other bytes where `wrong` says: what the sender is told.
    async fn take(&self, txid: &str, held: Held, wrong: Wrong) -> String {
        let mut chunk = self.source.chunk().await;
        if held != Held::NoRow {
            let first = self.store.process_sync_chunk(self.source.args(), chunk);
            first.await.unwrap();
            chunk = self.source.chunk().await;
        }
        if matches!(held, Held::Anothers | Held::Nothing) {
            for table in TABLES {
                let none = if table == "transactions" {
                    "NULL"
                } else {
                    "x''"
                };
                let put =
                    format!("UPDATE {table} SET raw_tx = COALESCE(?1, {none}) WHERE txid = ?2");
                sqlx::query(sqlx::AssertSqlSafe(put))
                    .bind((held == Held::Anothers).then(anothers))
                    .bind(txid)
                    .execute(self.store.writer())
                    .await
                    .unwrap();
            }
        }
        let newer = chrono::Duration::days(1);
        let of_it = |held: &Option<String>| held.as_deref() == Some(txid);
        for row in chunk.transactions.iter_mut().flatten() {
            if of_it(&row.txid) {
                row.updated_at += newer;
                if wrong.has(Wrong::Action) {
                    row.raw_tx = wrong.brings();
                }
            }
        }
        for row in chunk.proven_tx_reqs.iter_mut().flatten() {
            if row.txid == txid {
                row.updated_at += newer;
                if wrong.has(Wrong::Request) {
                    row.raw_tx = wrong.brings();
                }
            }
        }
        for row in chunk.proven_txs.iter_mut().flatten() {
            if row.txid == txid {
                row.updated_at += newer;
                if wrong.has(Wrong::Proof) {
                    row.raw_tx = wrong.brings().unwrap_or_default();
                }
            }
        }
        let told = self.store.process_sync_chunk(self.source.args(), chunk);
        match told.await {
            Ok(told) => format!(
                "{} new, {} held, error {:?}",
                told.inserts, told.updates, told.error
            ),
            Err(e) => format!("REFUSED {e}"),
        }
    }

    /// Whose bytes each row of `txid` holds: the action's, the request's, the
    /// proof's.
    async fn rows(&self, txid: &str) -> String {
        let mut rows = Vec::new();
        for table in TABLES {
            rows.push(match raw_of(&self.store, table, txid).await {
                None => "no row",
                Some(raw) => whose(raw.as_deref(), txid),
            });
        }
        rows.join(", ")
    }

    /// The word of its action and of its request, and what the index says it
    /// spends.
    async fn said(&self, txid: &str) -> String {
        let request = standing::request(&self.store, txid).await;
        let (inputs, noted): (i64, i64) = sqlx::query_as(
            "SELECT COALESCE(SUM(source_txid <> ''), 0), COALESCE(SUM(source_txid = ''), 0) \
             FROM tx_inputs WHERE txid = ?",
        )
        .bind(txid)
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        // What another transaction's bytes spend is of no txid here.
        let wrong: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tx_inputs WHERE source_txid = ?")
            .bind("22".repeat(32))
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        assert_eq!(wrong, 0);
        format!(
            "{}, its request {}, {inputs} input on record, noted as unreadable {}",
            standing::word(&self.store, txid).await,
            request.unwrap_or_else(|| "none".into()),
            noted > 0
        )
    }

    fn name(&self, text: &str) -> String {
        text.replace(&self.source.x, "X")
            .replace(&self.source.p, "P")
    }

    /// An action over X, kept with `noSend`, and its abort: what it was built
    /// of, and X's coin after.
    async fn built_and_aborted(&self) -> String {
        let made = self.w.create_action(payment_of(5_000, true, true), APP);
        let made = match made.await {
            Ok(made) => made.txid.unwrap().to_string(),
            Err(e) => return self.name(&e.to_string()),
        };
        let raw = raw_of(&self.store, "transactions", &made).await;
        let raw = Transaction::from_binary(&raw.flatten().unwrap()).unwrap();
        let inputs = raw.inputs().iter();
        let of: Vec<String> = inputs
            .map(|input| self.name(&input.get_source_txid().unwrap().to_string()))
            .collect();
        let reference = made;
        let aborted = self.w.abort_action(AbortActionArgs { reference }, APP);
        let aborted = aborted
            .await
            .map_or_else(|e| e.to_string(), |_| "done".into());
        let (free, _) = standing::coin(&self.store, &self.source.x).await;
        format!(
            "built of {}; its abort {}, X's coin {}",
            of.join("+"),
            self.name(&aborted),
            if free { "free" } else { "held" }
        )
    }

    /// The default basket listed with its transactions.
    async fn listing(&self) -> String {
        let args = r#"{"basket":"default","include":"entire transactions"}"#;
        let args: ListOutputsArgs = serde_json::from_str(args).unwrap();
        let listed = match self.w.list_outputs(args, APP).await {
            Ok(listed) => listed,
            Err(e) => return self.name(&e.to_string()),
        };
        let bundle = listed.beef.map(|beef| Beef::from_binary(&beef).unwrap());
        let x = bundle
            .as_ref()
            .and_then(|b| b.find_txid(self.source.x.parse().unwrap()));
        let x = whose(x.and_then(|tx| tx.raw_tx()), &self.source.x);
        let asked = self.w.services().asked(&self.source.x);
        format!("carries {x} for X, the services asked {asked} times")
    }

    /// P listed with its inputs.
    async fn action(&self) -> String {
        let args = r#"{"labels":[],"includeInputs":true,"includeInputUnlockingScripts":true}"#;
        let args: ListActionsArgs = serde_json::from_str(args).unwrap();
        let listed = self.w.list_actions(args, APP).await.unwrap();
        let p: bsv_rs::Txid = self.source.p.parse().unwrap();
        let action = listed.actions.into_iter().find(|action| action.txid == p);
        let inputs = action.unwrap().inputs.unwrap_or_default();
        let scripts = inputs.iter().map(|input| {
            let script = input.unlocking_script.as_ref().map_or(0, Vec::len);
            match script {
                0 => "no script",
                // A signature and a key.
                100.. => "its own script",
                _ => "another's script",
            }
        });
        let scripts: Vec<&str> = scripts.collect();
        format!("inputs [{}]", scripts.join(", "))
    }

    /// The send-waiting pass, two days later: what left.
    async fn pass(&self) -> String {
        standing::pass(&self.store, 2 * 24 * 60).await;
        let pass = self.store.send_waiting_transactions(Duration::ZERO).await;
        pass.unwrap();
        let p = &self.source.p;
        let mut left = Vec::new();
        for (bundle, named) in self.w.services().take_posted() {
            let bundle = Beef::from_binary(&bundle).unwrap();
            let raw = bundle
                .find_txid(p.parse().unwrap())
                .and_then(|tx| tx.raw_tx());
            let named = self.name(&named.join("+"));
            left.push(format!("{} bytes for {named}", whose(raw, p)));
        }
        if left.is_empty() {
            return "nothing left".into();
        }
        left.join("; ")
    }
}

/// X by `wrong`, for a store in each state; each reader has a store of its own.
async fn of_x(test: &str, wrong: Wrong) {
    let source = Source::new().await;
    let x = &source.x;
    let mut said = String::new();
    for held in HELD {
        let given = Given::new(&source).await;
        let told = given.take(x, held, wrong).await;
        writeln!(said, "HELD {held:?}: told {told}").unwrap();
        writeln!(said, "  rows: {}", given.rows(x).await).unwrap();
        writeln!(said, "  X {}", given.said(x).await).unwrap();
        writeln!(said, "  an action: {}", given.built_and_aborted().await).unwrap();
        let given = Given::new(&source).await;
        given.take(x, held, wrong).await;
        let (listing, rows) = (given.listing().await, given.rows(x).await);
        writeln!(said, "  a listing {listing}; rows then: {rows}").unwrap();
        let given = Given::new(&source).await;
        given.take(x, held, wrong).await;
        given.store.un_fail().await.unwrap();
        let (rows, x) = (given.rows(x).await, given.said(x).await);
        writeln!(said, "  the unfail pass: rows then: {rows}; X {x}").unwrap();
    }
    recorded(test, &said);
}

/// P by `wrong`, for a store in each state; each reader has a store of its own.
async fn of_p(test: &str, wrong: Wrong) {
    let source = Source::new().await;
    let p = &source.p;
    let mut said = String::new();
    for held in HELD {
        let given = Given::new(&source).await;
        let told = given.take(p, held, wrong).await;
        writeln!(said, "HELD {held:?}: told {told}").unwrap();
        writeln!(said, "  rows: {}", given.rows(p).await).unwrap();
        writeln!(said, "  P {}", given.said(p).await).unwrap();
        writeln!(said, "  listed with {}", given.action().await).unwrap();
        let beside = given.built_and_aborted().await;
        writeln!(said, "  an action beside it: {beside}").unwrap();
        given.store.un_fail().await.unwrap();
        let (free, _) = standing::coin(&given.store, &source.x).await;
        let (rows, free) = (given.rows(p).await, if free { "free" } else { "held" });
        writeln!(
            said,
            "  the unfail pass: rows then: {rows}; X's coin {free}"
        )
        .unwrap();
        writeln!(said, "  the send pass after it: {}", given.pass().await).unwrap();
        let given = Given::new(&source).await;
        given.take(p, held, wrong).await;
        writeln!(said, "  the send pass alone: {}", given.pass().await).unwrap();
        let (rows, said_of_p) = (given.rows(p).await, given.said(p).await);
        writeln!(said, "  rows then: {rows}; P {said_of_p}").unwrap();
    }
    recorded(test, &said);
}

macro_rules! chunks {
    ($($name:ident: $of:ident $wrong:ident;)*) => {$(
        #[tokio::test]
        async fn $name() {
            $of(&stringify!($name).replace('_', " "), Wrong::$wrong).await;
        }
    )*};
}

chunks! {
    a_chunk_with_anothers_bytes_in_a_coins_action: of_x Action;
    a_chunk_with_anothers_bytes_in_a_coins_request: of_x Request;
    a_chunk_with_anothers_bytes_in_a_coins_proof: of_x Proof;
    a_chunk_with_anothers_bytes_in_every_row_of_a_coin: of_x Every;
    a_chunk_with_no_bytes_in_any_row_of_a_coin: of_x EveryEmpty;
    a_chunk_with_anothers_bytes_in_a_payments_action: of_p Action;
    a_chunk_with_anothers_bytes_in_a_payments_request: of_p Request;
    a_chunk_with_anothers_bytes_in_every_row_of_a_payment: of_p Every;
    a_chunk_with_no_bytes_in_any_row_of_a_payment: of_p EveryEmpty;
}

/// The bytes the chunk of `store` carries of `txid`, as [`Given::rows`] has
/// those of a store.
async fn carried(source: &Source, txid: &str) -> String {
    let chunk = source.chunk().await;
    let of_it = |held: &str| held.eq_ignore_ascii_case(txid);
    let mut actions = chunk.transactions.iter().flatten();
    let action = actions.find(|row| row.txid.as_deref().is_some_and(of_it));
    let request = chunk.proven_tx_reqs.iter().flatten();
    let request = request.into_iter().find(|row| of_it(&row.txid));
    let mut proofs = chunk.proven_txs.iter().flatten();
    let proof: Option<&TableProvenTx> = proofs.find(|row| of_it(&row.txid));
    let rows = [
        action.map(|row| whose(row.raw_tx.as_deref(), txid)),
        request.map(|row| whose(row.raw_tx.as_deref(), txid)),
        proof.map(|row| whose(Some(&row.raw_tx), txid)),
    ];
    rows.map(|row| row.unwrap_or("no row")).join(", ")
}

/// A store whose own rows hold another's bytes, or none, in one table, in all
/// but one or in all, X's proof spelled as it is and in capitals: what its chunk
/// carries.
#[tokio::test]
async fn a_chunk_sent_from_rows_with_anothers_bytes() {
    let source = Source::new().await;
    let store = &source.store;
    let mut said = String::new();
    for (name, txid, tables) in [
        ("X", &source.x, &TABLES[..]),
        ("P", &source.p, &TABLES[..2]),
    ] {
        let own = raw_of(store, "transactions", txid).await.flatten().unwrap();
        let spellings = if name == "X" {
            &[false, true][..]
        } else {
            &[false]
        };
        for upper in spellings.iter().copied() {
            for raw in [Some(anothers()), None] {
                for planted in 1..1u32 << tables.len() {
                    let mut rows = Vec::new();
                    for (at, table) in tables.iter().enumerate() {
                        let here = planted & (1 << at) != 0;
                        let none = if at == 0 { "NULL" } else { "x''" };
                        let spelled = if upper && at == 2 { "upper" } else { "lower" };
                        let put = format!(
                            "UPDATE {table} SET raw_tx = COALESCE(?1, {none}), \
                             txid = {spelled}(txid) WHERE txid IN (?2, upper(?2))"
                        );
                        let bytes = if here { raw.clone() } else { Some(own.clone()) };
                        rows.push(match (here, &raw) {
                            (false, _) => "its own",
                            (true, Some(_)) => "another's",
                            (true, None) => "none",
                        });
                        let put = sqlx::query(sqlx::AssertSqlSafe(put)).bind(bytes).bind(txid);
                        put.execute(store.writer()).await.unwrap();
                    }
                    let spelled = if upper { ", the proof in capitals" } else { "" };
                    let (rows, carried) = (rows.join(", "), carried(&source, txid).await);
                    writeln!(said, "{name} holds {rows}{spelled}: sends {carried}").unwrap();
                }
            }
        }
    }
    recorded("a chunk sent from rows with anothers bytes", &said);
}

/// Every row `from` holds of the source's wallet stamped after `since`, given to `to`.
async fn synced(
    source: &Source,
    from: &StorageSqlx,
    to: &StorageSqlx,
    since: Option<DateTime<Utc>>,
) {
    let identity = source.root.public_key().to_hex();
    let mut args = asked(from, &to.storage_identity_key(), &identity);
    args.since = since;
    let chunk = from.get_sync_chunk(args.clone()).await.unwrap();
    to.process_sync_chunk(args, chunk).await.unwrap();
}

/// P's rows in `store` with `raw` where its bytes belong.
async fn put(store: &StorageSqlx, p: &str, raw: Vec<u8>) {
    for table in &TABLES[..2] {
        let put = format!("UPDATE {table} SET raw_tx = ?1 WHERE txid = ?2");
        let put = sqlx::query(sqlx::AssertSqlSafe(put)).bind(&raw).bind(p);
        put.execute(store.writer()).await.unwrap();
    }
}

/// P, whose own bytes the first of three stores does not hold, goes to the
/// second and from there to the third. In both it is one whose bytes cannot be
/// read: a coin it may spend is not given back beside it, the unfail pass asks
/// for its bytes and keeps those that hash to its txid, and it is then sent.
#[tokio::test]
async fn a_payment_no_store_holds_the_bytes_of_is_noted_in_each_it_reaches() {
    let source = Source::new().await;
    let p = &source.p;
    let b = Given::named(&source, "2").await;
    let c = Given::named(&source, "3").await;
    put(&source.store, p, anothers()).await;
    synced(&source, &source.store, &b.store, None).await;
    synced(&source, &b.store, &c.store, None).await;
    for (name, given) in [("the second", &b), ("the third", &c)] {
        let said = given.said(p).await;
        assert!(said.ends_with("noted as unreadable true"), "{name}: {said}");
        let beside = given.built_and_aborted().await;
        assert!(beside.ends_with("X's coin held"), "{name}: {beside}");
        given.store.un_fail().await.unwrap();
        assert_eq!(given.w.services().asked(p), 1, "{name}");
        assert_eq!(given.rows(p).await, "its own, its own, no row", "{name}");
        let said = given.said(p).await;
        assert!(
            said.ends_with("noted as unreadable false"),
            "{name}: {said}"
        );
        let (free, _) = standing::coin(&given.store, &source.x).await;
        assert!(free, "{name}");
        assert_eq!(given.pass().await, "its own bytes for P", "{name}");
    }
}

/// Two stores that hold no bytes of P; the first is given them by a service,
/// which moves no stamp. A sync that asks for every row brings them to the
/// second; one that asks for those stamped since the last does not.
#[tokio::test]
async fn bytes_a_service_gave_one_store_reach_the_next_where_it_asks_for_every_row() {
    for ask_since in [false, true] {
        let source = Source::new().await;
        let p = &source.p;
        let a = Given::named(&source, "2").await;
        let b = Given::named(&source, "3").await;
        put(&source.store, p, Vec::new()).await;
        synced(&source, &source.store, &a.store, None).await;
        synced(&source, &a.store, &b.store, None).await;
        let last = Utc::now();
        let before = (
            every_other_column(&a, p).await,
            every_other_column(&b, p).await,
        );
        a.store.un_fail().await.unwrap();
        assert!(a.rows(p).await.contains("its own"));
        synced(&source, &a.store, &b.store, ask_since.then_some(last)).await;
        let after = (
            every_other_column(&a, p).await,
            every_other_column(&b, p).await,
        );
        assert_eq!(after, before, "{ask_since}");
        let (rows, said) = (b.rows(p).await, b.said(p).await);
        if ask_since {
            assert!(!rows.contains("its own"), "{rows}");
            assert!(said.ends_with("noted as unreadable true"), "{said}");
            continue;
        }
        assert_eq!(rows, "its own, its own, no row");
        assert!(said.ends_with("noted as unreadable false"), "{said}");
        assert_eq!(b.w.services().asked(p), 0);
        assert_eq!(b.pass().await, "its own bytes for P");
    }
}

/// Every column of the rows of `txid` but their bytes, as its store sends
/// them, and the record of its end.
async fn every_other_column(of: &Given<'_>, txid: &str) -> Vec<serde_json::Value> {
    let identity = of.source.root.public_key().to_hex();
    let chunk = of
        .store
        .get_sync_chunk(asked(&of.store, &"1".repeat(64), &identity));
    let chunk = chunk.await.unwrap();
    let mut rows = Vec::new();
    let actions = chunk.transactions.iter().flatten();
    rows.extend(
        actions
            .filter(|row| row.txid.as_deref() == Some(txid))
            .map(beside_its_bytes),
    );
    let requests = chunk.proven_tx_reqs.iter().flatten();
    rows.extend(
        requests
            .filter(|row| row.txid == txid)
            .map(beside_its_bytes),
    );
    let proofs = chunk.proven_txs.iter().flatten();
    rows.extend(proofs.filter(|row| row.txid == txid).map(beside_its_bytes));
    let end: Option<String> = sqlx::query_scalar(
        "SELECT json_array(r.ended_from, r.end_cause, r.ended_at, r.end_detail) \
         FROM action_records r JOIN transactions t USING (transaction_id) WHERE t.txid = ?",
    )
    .bind(txid)
    .fetch_optional(of.store.pool())
    .await
    .unwrap();
    rows.push(serde_json::json!(end));
    rows
}

/// P reads `sending` in the first store, and in the second, where it holds no
/// bytes, a later word: `completed` on its proof, or `failed`. The first is
/// given the bytes by a service; a sync brings the second those bytes and
/// nothing else.
#[tokio::test]
async fn a_sync_brings_healed_bytes_and_no_older_word() {
    for word in ["completed", "failed"] {
        let source = Source::new().await;
        let p = &source.p;
        let a = Given::named(&source, "2").await;
        let b = Given::named(&source, "3").await;
        put(&source.store, p, Vec::new()).await;
        synced(&source, &source.store, &a.store, None).await;
        synced(&source, &source.store, &b.store, None).await;
        if word == "completed" {
            mined_at(&b.store, p, HEIGHT + 3).await;
        } else {
            let reference = p.clone();
            let aborted = b.w.abort_action(AbortActionArgs { reference }, APP);
            aborted.await.unwrap();
        }
        assert_eq!(standing::word(&b.store, p).await, word);
        assert!(!b.rows(p).await.contains("its own"));
        let before = every_other_column(&b, p).await;
        a.store.un_fail().await.unwrap();
        assert_eq!(a.rows(p).await, "its own, its own, no row");
        synced(&source, &a.store, &b.store, None).await;
        let rows = b.rows(p).await;
        assert!(rows.starts_with("its own, its own, "), "{word}: {rows}");
        assert_eq!(every_other_column(&b, p).await, before, "{word}");
    }
}

/// Each row that is newer than the chunk's and holds no bytes of its txid, or
/// others, takes the chunk's alone. An action whose bytes were left to its
/// proof's row is one that holds them.
#[tokio::test]
async fn a_newer_row_without_its_bytes_takes_them_from_an_older_chunk_row() {
    for held in [Vec::new(), anothers()] {
        let source = Source::new().await;
        let given = Given::new(&source).await;
        synced(&source, &source.store, &given.store, None).await;
        for table in TABLES {
            let newer = format!("UPDATE {table} SET updated_at = ?1, raw_tx = ?2");
            sqlx::query(sqlx::AssertSqlSafe(newer))
                .bind(Utc::now() + chrono::Duration::days(1))
                .bind(&held)
                .execute(given.store.writer())
                .await
                .unwrap();
        }
        let none = "UPDATE transactions SET raw_tx = NULL WHERE length(raw_tx) = 0";
        let none = sqlx::query(none).execute(given.store.writer());
        none.await.unwrap();
        let (x, p) = (&source.x, &source.p);
        let before = (
            every_other_column(&given, x).await,
            every_other_column(&given, p).await,
        );
        synced(&source, &source.store, &given.store, None).await;
        let of_x = if held.is_empty() {
            "none, its own, its own"
        } else {
            "its own, its own, its own"
        };
        assert_eq!(given.rows(x).await, of_x);
        assert_eq!(given.rows(p).await, "its own, its own, no row");
        let after = (
            every_other_column(&given, x).await,
            every_other_column(&given, p).await,
        );
        assert_eq!(after, before);
        assert!(given.said(p).await.contains("1 input on record"));
    }
}

/// A chunk of `source` that carries the requests alone.
async fn requests_alone(source: &Source) -> SyncChunk {
    let mut chunk = source.chunk().await;
    (chunk.proven_txs, chunk.transactions, chunk.outputs) = (None, None, None);
    for row in chunk.proven_tx_reqs.iter_mut().flatten() {
        row.updated_at += chrono::Duration::days(1);
    }
    chunk
}

/// A store whose request of `txid` holds no bytes, and its action `held`.
async fn with_no_bytes_in_the_request<'a>(
    source: &'a Source,
    txid: &str,
    held: Option<Vec<u8>>,
) -> Given<'a> {
    let given = Given::new(source).await;
    synced(source, &source.store, &given.store, None).await;
    for (table, bytes) in [("transactions", held), ("proven_tx_reqs", Some(Vec::new()))] {
        let put = format!("UPDATE {table} SET raw_tx = COALESCE(?1, raw_tx) WHERE txid = ?2");
        let put = sqlx::query(sqlx::AssertSqlSafe(put)).bind(bytes).bind(txid);
        put.execute(given.store.writer()).await.unwrap();
    }
    given
}

/// A chunk of requests alone that brings other bytes: a payment whose action's
/// row holds the right copy, and one whose proof's row does, are not noted.
#[tokio::test]
async fn other_bytes_on_a_request_note_no_payment_another_row_holds_the_bytes_of() {
    let source = Source::new().await;
    for (txid, action) in [(&source.p, None), (&source.x, Some(anothers()))] {
        let given = with_no_bytes_in_the_request(&source, txid, action).await;
        let mut chunk = requests_alone(&source).await;
        for row in chunk.proven_tx_reqs.iter_mut().flatten() {
            row.raw_tx = Some(anothers());
        }
        let told = given.store.process_sync_chunk(source.args(), chunk);
        told.await.unwrap();
        let said = given.said(txid).await;
        assert!(said.ends_with("noted as unreadable false"), "{said}");
    }
}

/// P is noted, and its coin held, in a store whose action's row holds other
/// bytes. Each road that stores the right copy ends both in its write, and the
/// action's row takes the copy.
#[tokio::test]
async fn the_write_that_stores_a_right_copy_ends_the_note() {
    for road in ["a chunk of requests alone", "a listing that fetches them"] {
        let source = Source::new().await;
        let p = &source.p;
        let own = raw_of(&source.store, "transactions", p).await.flatten();
        let given = Given::new(&source).await;
        put(&source.store, p, anothers()).await;
        synced(&source, &source.store, &given.store, None).await;
        let actions = "UPDATE transactions SET raw_tx = ?1 WHERE txid = ?2";
        let actions = sqlx::query(actions).bind(anothers()).bind(p);
        actions.execute(given.store.writer()).await.unwrap();
        assert!(given.said(p).await.ends_with("unreadable true"), "{road}");
        let beside = given.built_and_aborted().await;
        assert!(beside.ends_with("X's coin held"), "{road}: {beside}");
        if road.starts_with("a chunk") {
            put(&source.store, p, own.unwrap()).await;
            let chunk = requests_alone(&source).await;
            let told = given.store.process_sync_chunk(source.args(), chunk);
            told.await.unwrap();
        } else {
            given.listing().await;
            assert_eq!(given.w.services().asked(p), 1);
        }
        let said = given.said(p).await;
        assert!(said.ends_with("unreadable false"), "{road}: {said}");
        assert_eq!(given.rows(p).await, "its own, its own, no row", "{road}");
        let (free, _) = standing::coin(&given.store, &source.x).await;
        assert!(free, "{road}");
    }
}

/// An action that names no txid and holds bytes is sent and stored as it
/// stands: there is no txid they could be another's of, and nothing is noted.
#[tokio::test]
async fn bytes_of_an_action_that_names_no_txid_are_sent_and_stored_as_they_stand() {
    let source = Source::new().await;
    let given = Given::new(&source).await;
    let raw = anothers();
    sqlx::query(
        "UPDATE transactions SET txid = NULL, raw_tx = ?1, status = 'unsigned' WHERE txid = ?2",
    )
    .bind(&raw)
    .bind(&source.p)
    .execute(source.store.writer())
    .await
    .unwrap();
    let sent = source.chunk().await.transactions.unwrap();
    let sent: Vec<_> = sent.iter().filter(|row| row.txid.is_none()).collect();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].raw_tx.as_ref(), Some(&raw));
    synced(&source, &source.store, &given.store, None).await;
    let stored: Vec<(Option<Vec<u8>>, String)> =
        sqlx::query_as("SELECT raw_tx, status FROM transactions WHERE txid IS NULL")
            .fetch_all(given.store.pool())
            .await
            .unwrap();
    assert_eq!(stored, [(Some(raw), "unsigned".to_string())]);
    let noted: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tx_inputs WHERE source_txid = ''")
        .fetch_one(given.store.pool())
        .await
        .unwrap();
    assert_eq!(noted, 0);
}

/// The bytes `store` holds in the rows of `table` that name no txid.
async fn of_no_txid(store: &StorageSqlx, table: &str) -> Vec<Option<Vec<u8>>> {
    let read = format!("SELECT raw_tx FROM {table} WHERE COALESCE(txid, '') = ''");
    let read = sqlx::query_scalar(sqlx::AssertSqlSafe(read)).fetch_all(store.pool());
    read.await.unwrap()
}

/// An action that names no txid, and an action and a request whose txid is
/// empty, are merged whole and by their stamps: the same chunk again changes
/// nothing, a newer held row keeps its bytes, and a newer one of the chunk gives
/// its own. The chunk's other rows are stored each time.
#[tokio::test]
async fn a_row_that_names_no_txid_is_merged_whole_by_its_stamp() {
    for txid in [None, Some("")] {
        let source = Source::new().await;
        let (p, x) = (&source.p, &source.x);
        let given = Given::new(&source).await;
        let brought = anothers();
        let unnamed = "UPDATE transactions SET txid = ?1, raw_tx = ?2, status = 'unsigned' \
                       WHERE txid = ?3";
        let unnamed = sqlx::query(unnamed).bind(txid).bind(&brought).bind(p);
        unnamed.execute(source.store.writer()).await.unwrap();
        let mut chunk = source.chunk().await;
        let mut tables = vec!["transactions"];
        if let Some(txid) = txid {
            tables.push("proven_tx_reqs");
            let requests = chunk.proven_tx_reqs.as_mut().unwrap();
            let mut request = requests.iter().find(|row| row.txid == *x).unwrap().clone();
            request.txid = txid.into();
            request.proven_tx_req_id += 1_000;
            request.proven_tx_id = None;
            request.status = ProvenTxReqStatus::Unmined;
            request.raw_tx = Some(brought.clone());
            requests.push(request);
        }
        let take = |chunk: &SyncChunk| {
            let told = given.store.process_sync_chunk(source.args(), chunk.clone());
            async move { told.await.map(|told| told.error) }
        };
        for time in ["the first time", "again"] {
            assert_eq!(take(&chunk).await.unwrap(), None, "{txid:?} {time}");
            for table in &tables {
                let held = of_no_txid(&given.store, table).await;
                assert_eq!(held, [Some(brought.clone())], "{txid:?} {table} {time}");
            }
        }

        let day = chrono::Duration::days(1);
        for (at, held) in [Some(vec![1, 2, 3]), Some(Vec::new()), None]
            .into_iter()
            .enumerate()
        {
            for table in &tables {
                // A request's bytes are never NULL.
                let put = format!(
                    "UPDATE {table} SET updated_at = ?1, raw_tx = ?2 \
                     WHERE COALESCE(txid, '') = ''"
                );
                let bytes = match *table {
                    "transactions" => held.clone(),
                    _ => Some(held.clone().unwrap_or_default()),
                };
                let put = sqlx::query(sqlx::AssertSqlSafe(put)).bind(Utc::now() + day);
                let put = put.bind(bytes).execute(given.store.writer());
                put.await.unwrap();
            }
            let said = format!("brought {at}");
            let mut actions = chunk.transactions.iter_mut().flatten();
            let of_x = actions.find(|row| row.txid.as_ref() == Some(x)).unwrap();
            of_x.description = said.clone();
            of_x.updated_at += chrono::Duration::seconds(1);
            let told = take(&chunk).await;
            assert!(
                matches!(told, Ok(None)),
                "{txid:?} beside {held:?}: {told:?}"
            );
            for table in &tables {
                let now = of_no_txid(&given.store, table).await;
                let now: Vec<_> = now.into_iter().map(|raw| raw.unwrap_or_default()).collect();
                assert_eq!(now, [held.clone().unwrap_or_default()], "{txid:?} {table}");
            }
            let stored: String =
                sqlx::query_scalar("SELECT description FROM transactions WHERE txid = ?")
                    .bind(x)
                    .fetch_one(given.store.pool())
                    .await
                    .unwrap();
            assert_eq!(stored, said, "{txid:?}");
        }

        for row in chunk.transactions.iter_mut().flatten() {
            row.updated_at += day * 2;
        }
        for row in chunk.proven_tx_reqs.iter_mut().flatten() {
            row.updated_at += day * 2;
        }
        assert_eq!(take(&chunk).await.unwrap(), None, "{txid:?}");
        for table in &tables {
            let held = of_no_txid(&given.store, table).await;
            assert_eq!(held, [Some(brought.clone())], "{txid:?} {table} newer");
        }
    }
}

/// `row` but for its bytes and what each store has of its own: its ids, and
/// when it was made there.
fn beside_its_bytes(row: &impl serde::Serialize) -> serde_json::Value {
    let mut row = serde_json::to_value(row).unwrap();
    for own in "transactionId userId provenTxReqId notify rawTx createdAt".split(' ') {
        row.as_object_mut().unwrap().remove(own);
    }
    row
}

/// A held action and request, given other bytes and another value in every
/// other column, hold each of those values and no bytes.
#[tokio::test]
async fn a_row_stored_without_its_bytes_has_every_other_column_as_the_chunk_gives_it() {
    let source = Source::new().await;
    let p = &source.p;
    let given = Given::new(&source).await;
    put(&source.store, p, Vec::new()).await;
    synced(&source, &source.store, &given.store, None).await;

    let mut chunk = source.chunk().await;
    let newer = chrono::Duration::days(1);
    let mut actions = chunk.transactions.iter_mut().flatten();
    let action = actions.find(|row| row.txid.as_ref() == Some(p)).unwrap();
    let was = beside_its_bytes(action);
    action.status = TransactionStatus::NoSend;
    action.description = "another description".into();
    action.satoshis -= 1;
    action.version += 1;
    action.lock_time += 1;
    action.input_beef = Some(vec![1]);
    action.is_outgoing = !action.is_outgoing;
    action.raw_tx = Some(anothers());
    action.updated_at += newer;
    let action = beside_its_bytes(action);
    let mut requests = chunk.proven_tx_reqs.iter_mut().flatten();
    let request = requests.find(|row| row.txid == *p).unwrap();
    let request_was = beside_its_bytes(request);
    request.status = ProvenTxReqStatus::NoSend;
    request.attempts += 1;
    request.history = r#"{"notes":[{"what":"another"}]}"#.into();
    request.notified = !request.notified;
    request.input_beef = Some(vec![2]);
    request.batch = Some("another batch".into());
    request.raw_tx = Some(anothers());
    request.updated_at += newer;
    let request = beside_its_bytes(request);
    // Each column but the two that name the row, and the proof P has none of.
    let same = |was: &serde_json::Value, is: &serde_json::Value| -> Vec<String> {
        let was = was.as_object().unwrap().iter();
        let same = was.filter(|(name, held)| is[name.as_str()] == **held);
        same.map(|(name, _)| name.clone()).collect()
    };
    assert_eq!(same(&was, &action), ["proofTxid", "reference", "txid"]);
    assert_eq!(same(&request_was, &request), ["provenTxId", "txid"]);

    let told = given.store.process_sync_chunk(source.args(), chunk);
    told.await.unwrap();
    assert_eq!(given.rows(p).await, "empty, empty, no row");
    let identity = source.root.public_key().to_hex();
    let held = given
        .store
        .get_sync_chunk(asked(&given.store, &"1".repeat(64), &identity));
    let held = held.await.unwrap();
    let mut actions = held.transactions.iter().flatten();
    let stored = actions.find(|row| row.txid.as_ref() == Some(p)).unwrap();
    assert_eq!(beside_its_bytes(stored), action);
    let mut requests = held.proven_tx_reqs.iter().flatten();
    let stored = requests.find(|row| row.txid == *p).unwrap();
    assert_eq!(beside_its_bytes(stored), request);
}
