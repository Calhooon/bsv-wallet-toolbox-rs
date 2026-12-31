//! WHERE A BUNDLE IS BUILT, A STORED ROW'S BYTES ARE USED ONLY IF THEY HASH TO
//! ITS TXID (#977). Bytes that are another transaction's say nothing of the
//! row's own, and a copy that hashes to it in another row of the txid is used.
//!
//! What the store answers is recorded in `vectors/stored_bytes.txt`, a section a
//! test: every road of `createAction` to a coin, and one scene for each other
//! place that builds a bundle, or keeps bytes for one, from stored rows.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, MerklePath, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::GetRawTxResult;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, WalletStorageProvider};
use common::{anyone_lock, anyone_unlock};
use standing::*;

/// What the store's rows of a txid hold where its bytes were.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    /// No bytes in any of the three tables.
    Nothing,
    /// Another transaction's bytes in all three.
    Anothers,
    /// Another's, but for one row, which holds its own.
    OwnInOneRow,
}

const HELD: [Held; 3] = [Held::Nothing, Held::Anothers, Held::OwnInOneRow];

/// The answers of a test are the ones recorded under its name.
fn recorded(test: &str, answers: &str) {
    let all = include_str!("vectors/stored_bytes.txt");
    let mut sections = all.split("## ").skip(1);
    let section = sections.find_map(|section| section.strip_prefix(&format!("{test}\n")));
    let section = section.unwrap_or_default().trim_end();
    assert_eq!(answers.trim_end(), section, "{test}");
}

/// The bytes of a transaction that is no row's here.
fn anothers() -> Vec<u8> {
    common::competitor_of(&"22".repeat(32), 0).to_binary()
}

async fn put(store: &StorageSqlx, statement: &'static str, raw: Option<Vec<u8>>, txid: &str) {
    let write = sqlx::query(statement).bind(raw).bind(txid);
    write.execute(store.writer()).await.unwrap();
}

/// The rows of `txid` hold what `held` says, and no bundle.
async fn hold(store: &StorageSqlx, txid: &str, held: Held) {
    let raw = (held != Held::Nothing).then(anothers);
    for statement in [
        "UPDATE transactions SET raw_tx = ?1, input_beef = NULL WHERE txid = ?2",
        "UPDATE proven_txs SET raw_tx = COALESCE(?1, x'') WHERE txid = ?2",
    ] {
        put(store, statement, raw.clone(), txid).await;
    }
    let request = "UPDATE proven_tx_reqs SET raw_tx = COALESCE(?1, x''), input_beef = NULL \
                   WHERE txid = ?2";
    if held != Held::OwnInOneRow {
        put(store, request, raw, txid).await;
    }
}

async fn raw_of(store: &StorageSqlx, table: &str, txid: &str) -> Option<Vec<u8>> {
    let read = format!("SELECT raw_tx FROM {table} WHERE txid = ?");
    let read = sqlx::query_scalar::<_, Option<Vec<u8>>>(sqlx::AssertSqlSafe(read)).bind(txid);
    let row = read.fetch_optional(store.pool()).await.unwrap();
    row.flatten()
}

/// A wallet of three coins, each of a transaction mined in a block of its own:
/// X, change, whose rows a test changes; G, change and good; and N, kept in a
/// basket, whose rows are changed as X's are.
struct Coins {
    store: StorageSqlx,
    w: W,
    x: String,
    g: String,
    n: String,
    /// N's transaction with its path, as a caller holds it.
    bundle: Beef,
}

impl Coins {
    async fn new() -> Self {
        let root = PrivateKey::random();
        let (store, w) = open(&root, "1").await;
        // X stood first: of two coins of one amount it is picked first.
        let x = fund(&root, &w, SUFFIXES[0]).await;
        let g = fund(&root, &w, SUFFIXES[1]).await;
        let (tx, n) = common::base::spend_beef(10, anyone_lock());
        let kept = InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "kept".into(),
                custom_instructions: None,
                tags: None,
            }),
        };
        let brought = w.internalize_action(common::base::args(tx, kept), APP);
        brought.await.unwrap();
        each_mined(&store, &[x.clone(), g.clone(), n.clone()]).await;
        let mut bundle = Beef::new();
        let path = MerklePath::from_binary(
            &sqlx::query_scalar::<_, Vec<u8>>("SELECT merkle_path FROM proven_txs WHERE txid = ?")
                .bind(&n)
                .fetch_one(store.pool())
                .await
                .unwrap(),
        );
        let path = bundle.merge_bump(path.unwrap());
        let raw = raw_of(&store, "proven_txs", &n).await.unwrap();
        bundle.merge_raw_tx(raw, Some(path)).unwrap();
        Self {
            store,
            w,
            x,
            g,
            n,
            bundle,
        }
    }

    async fn holding(held: Held) -> Self {
        let coins = Self::new().await;
        for txid in [&coins.x, &coins.n] {
            hold(&coins.store, txid, held).await;
        }
        coins
    }

    async fn id(&self, txid: &str) -> i64 {
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? ORDER BY change DESC")
            .bind(txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }

    /// How many rows a call may have left.
    async fn rows(&self) -> [i64; 3] {
        let read = "SELECT (SELECT COUNT(*) FROM transactions), (SELECT COUNT(*) FROM outputs), \
                    (SELECT COUNT(*) FROM proven_tx_reqs)";
        let rows: (i64, i64, i64) = sqlx::query_as(read)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        [rows.0, rows.1, rows.2]
    }

    /// One where X's coin is free, as it was.
    async fn x_as_it_was(&self) -> i64 {
        let read = "SELECT COUNT(*) FROM outputs WHERE output_id = ? AND spendable = 1 \
                    AND spent_by IS NULL";
        let read = sqlx::query_scalar(read).bind(self.id(&self.x).await);
        read.fetch_one(self.store.pool()).await.unwrap()
    }

    /// `text` with the names of the coins for their txids.
    fn named(&self, text: &str) -> String {
        let mut text = text.to_string();
        for (txid, name) in [(&self.x, "X"), (&self.g, "G"), (&self.n, "N")] {
            text = text.replace(txid.as_str(), name).replace(&txid[..16], name);
        }
        text
    }

    /// The coins the newest action holds, by their names.
    async fn taken(&self) -> String {
        let read = "SELECT txid FROM outputs WHERE spent_by = \
                    (SELECT MAX(transaction_id) FROM transactions) ORDER BY output_id";
        let taken: Vec<String> = sqlx::query_scalar(read)
            .fetch_all(self.store.pool())
            .await
            .unwrap();
        self.named(&taken.join("+"))
    }
}

/// How an action comes to a coin.
#[derive(Clone, Copy, Debug)]
enum Road {
    /// X and G offered, either covers the action.
    Pick,
    /// X alone offered.
    Only,
    /// X and G offered, and the action needs both.
    Both,
    /// X on the must-spend list, G offered beside it.
    Must,
    /// The same, and the action needs both.
    MustAndMore,
    /// N named in `inputs`, no bundle.
    Named,
    /// N named in `inputs`, and the call's bundle carries it whole.
    Brought,
    /// N named in `inputs`, and the call's bundle carries its path and its
    /// txid, not its bytes.
    ByTxid,
}

const ROADS: [Road; 8] = [
    Road::Pick,
    Road::Only,
    Road::Both,
    Road::Must,
    Road::MustAndMore,
    Road::Named,
    Road::Brought,
    Road::ByTxid,
];

fn said(why: bsv_rs::Error) -> String {
    match why {
        bsv_rs::Error::WalletRefusal { class, message } => format!("{class:?}, {message}"),
        fault => format!("FAULT, {fault}"),
    }
}

/// The answer of `road` in one line, and what the call left. What it built is
/// aborted, so the coins are there for the next.
async fn answer(coins: &Coins, road: Road, sign: bool) -> String {
    let (x, g) = (coins.id(&coins.x).await, coins.id(&coins.g).await);
    let (both, only) = ([x, g], [x]);
    let needs = match road {
        Road::Both | Road::MustAndMore => 12_000,
        _ => 1_000,
    };
    let offer = if matches!(road, Road::Only) {
        &only[..]
    } else {
        &both[..]
    };
    let must = match road {
        Road::Must | Road::MustAndMore => &only[..],
        _ => &[],
    };
    let mut args = payment_of(needs, sign, sign);
    if matches!(road, Road::Named | Road::Brought | Road::ByTxid) {
        args.inputs = Some(vec![CreateActionInput {
            outpoint: Outpoint::new(coins.n.parse().unwrap(), 0),
            input_description: "a coin named".into(),
            unlocking_script: Some(anyone_unlock().to_binary()),
            unlocking_script_length: None,
            sequence_number: None,
        }]);
    }
    let mut bundle = coins.bundle.clone();
    match road {
        Road::Brought => args.input_beef = Some(bundle.to_binary().unwrap()),
        Road::ByTxid => {
            bundle.make_txid_only(coins.n.parse().unwrap());
            args.input_beef = Some(bundle.to_binary().unwrap());
        }
        _ => {}
    }
    let mut second = coins.store.pool().acquire().await.unwrap();
    let version = || sqlx::query_scalar::<_, i64>("PRAGMA data_version");
    let (rows, before) = (
        coins.rows().await,
        version().fetch_one(&mut *second).await.unwrap(),
    );
    let made = coins.w.create_action_offering(args, APP, offer, must).await;
    let wrote = version().fetch_one(&mut *second).await.unwrap() != before;
    let after = coins.rows().await;
    match made {
        Ok(_) => {
            assert!(wrote && after[0] == rows[0] + 1, "{road:?}: an action");
            let taken = coins.taken().await;
            let action = "SELECT reference FROM transactions ORDER BY transaction_id DESC";
            let action = sqlx::query_scalar::<_, String>(action);
            let action = action.fetch_one(coins.store.pool()).await.unwrap();
            abort(&coins.w, &action).await;
            format!("built of {taken}")
        }
        Err(why) => {
            assert_eq!(coins.x_as_it_was().await, 1, "{road:?}: the coin is left");
            let left: Vec<i64> = after.iter().zip(rows).map(|(a, b)| a - b).collect();
            let left = match (&left[..], wrote) {
                ([0, 0, 0], false) => String::new(),
                (left, _) => format!(" LEFT {left:?} rows"),
            };
            format!("{}{left}", coins.named(&said(why)))
        }
    }
}

/// Each of `roads`, signed at once and to be signed later: one line where the
/// two answer alike.
async fn answers(coins: &Coins, held: Held, roads: &[Road]) -> String {
    let mut answers = String::new();
    for &road in roads {
        let at_once = answer(coins, road, true).await;
        let later = answer(coins, road, false).await;
        if at_once == later {
            answers += &format!("{held:?} {road:?}: {at_once}\n");
        } else {
            answers += &format!("{held:?} {road:?}, at once: {at_once}\n");
            answers += &format!("{held:?} {road:?}, later: {later}\n");
        }
    }
    answers
}

#[tokio::test]
async fn an_action_over_a_coin_whose_stored_bytes_are_not_its_own() {
    let mut heard = String::new();
    for held in HELD {
        let coins = Coins::holding(held).await;
        heard += &answers(&coins, held, &ROADS).await;
    }
    recorded("an action over a coin", &heard);
}

/// X is the change of a payment that waits for its proof.
#[tokio::test]
async fn an_action_over_the_change_of_a_payment_with_no_proof() {
    let mut heard = String::new();
    for held in HELD {
        let mut coins = Coins::new().await;
        let offer = [coins.id(&coins.x).await];
        let args = payment_of(1_000, true, true);
        let paid = coins.w.create_action_offering(args, APP, &offer, &[]).await;
        coins.x = paid.unwrap().txid.unwrap().to_string();
        seen(&coins.store, &coins.x).await;
        hold(&coins.store, &coins.x, held).await;
        heard += &answers(&coins, held, &[Road::Pick, Road::Only, Road::Must]).await;
    }
    recorded("the change of a payment with no proof", &heard);
}

/// X and G mined in one block, so that G's path carries X's txid, and an action
/// that needs both.
#[tokio::test]
async fn a_coin_whose_txid_anothers_path_carries_is_not_in_hand_by_that() {
    let mut heard = String::new();
    for held in HELD {
        let coins = Coins::new().await;
        let level = [(&coins.x, 0), (&coins.g, 1)].map(|(txid, at)| {
            bsv_rs::transaction::MerklePathLeaf::new_txid(at, txid.parse().unwrap())
        });
        let path = MerklePath::new(HEIGHT + 40, vec![level.to_vec()]).unwrap();
        let (path, block) = (path.to_binary().unwrap(), "cd".repeat(32));
        for txid in [&coins.x, &coins.g] {
            let store = &coins.store;
            let stored = store.ingest_merkle_proof(txid, &path, HEIGHT + 40, &block, None);
            stored.await.unwrap();
        }
        hold(&coins.store, &coins.x, held).await;
        heard += &answers(&coins, held, &[Road::Both]).await;
    }
    recorded("two makers in one block", &heard);
}

/// What a bundle holds, by the names of the coins; another transaction's bytes
/// are `other`.
fn carried(coins: &Coins, beef: &Beef) -> String {
    let other = Transaction::from_binary(&anothers()).unwrap().id();
    let mut names: Vec<String> = beef
        .txs()
        .iter()
        .map(|tx| {
            let txid = tx.txid().to_string();
            let name = coins.named(&txid).replace(&other, "other");
            let name = if name.len() == 64 {
                "ancestor".into()
            } else {
                name
            };
            format!("{name}{}", if tx.is_txid_only() { " by txid" } else { "" })
        })
        .collect();
    names.sort();
    names.join("+")
}

/// A listing that asks for its bundle, over services that have the bytes of X
/// and over ones that do not.
#[tokio::test]
async fn a_listing_bundles_a_coin_by_its_own_bytes() {
    let mut heard = String::new();
    for held in HELD {
        for found in [false, true] {
            let coins = Coins::new().await;
            let own = raw_of(&coins.store, "proven_txs", &coins.x).await;
            hold(&coins.store, &coins.x, held).await;
            let mut asked = GetRawTxResult {
                name: "one".into(),
                txid: coins.x.clone(),
                raw_tx: None,
                error: None,
                could_not_look: false,
            };
            asked.raw_tx = own.filter(|_| found);
            let services =
                MockWalletServices::builder().get_raw_tx_response(MockResponse::Success(asked));
            coins.store.set_services(Arc::new(services.build()));
            let mut args: ListOutputsArgs =
                serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
            args.include = Some(OutputInclude::EntireTransactions);
            let listed = coins.w.list_outputs(args, APP).await;
            let answer = match listed {
                Ok(listed) => carried(&coins, &Beef::from_binary(&listed.beef.unwrap()).unwrap()),
                Err(why) => coins.named(&said(why)),
            };
            heard += &format!("{held:?}, the services have it: {found}: {answer}\n");
        }
    }
    recorded("a listing that asks for its bundle", &heard);
}

/// The review of a coin an action of the wallet's spent carries that action's
/// bytes, which left the wallet.
#[tokio::test]
async fn a_review_carries_the_competing_transactions_own_bytes() {
    let mut heard = String::new();
    for held in HELD {
        let coins = Coins::new().await;
        let mut args = payment_of(1_000, true, true);
        let name = CreateActionInput {
            outpoint: Outpoint::new(coins.n.parse().unwrap(), 0),
            input_description: "a coin named".into(),
            unlocking_script: Some(anyone_unlock().to_binary()),
            unlocking_script_length: None,
            sequence_number: None,
        };
        args.inputs = Some(vec![name.clone()]);
        let first = coins.w.create_action(args, APP).await.unwrap();
        let first = first.txid.unwrap().to_string();
        seen(&coins.store, &first).await;
        // Its request's row is the one a review reads: another's bytes are put
        // there, and its own stay in the action's row.
        let raw = match held {
            Held::Nothing => Vec::new(),
            _ => anothers(),
        };
        let request = "UPDATE proven_tx_reqs SET raw_tx = ?1 WHERE txid = ?2";
        put(&coins.store, request, Some(raw.clone()), &first).await;
        if held != Held::OwnInOneRow {
            let action = "UPDATE transactions SET raw_tx = ?1 WHERE txid = ?2";
            put(&coins.store, action, Some(raw), &first).await;
        }
        let mut args = payment_of(1_100, true, true);
        args.inputs = Some(vec![name]);
        let refused = coins.w.create_action(args, APP).await.unwrap_err();
        let bsv_rs::Error::WalletReviewActions(refusal) = refused else {
            heard += &format!("{held:?}: {refused}\n");
            continue;
        };
        let [review] = &refusal.review_action_results[..] else {
            panic!("{refusal:?}");
        };
        let beef = Beef::from_binary(review.competing_beef.as_deref().unwrap()).unwrap();
        let answer = carried(&coins, &beef).replace("ancestor", "action");
        heard += &format!("{held:?}: {answer}\n");
    }
    recorded("the review of a coin spent", &heard);
}

/// The compaction cuts the bundle of a completed request at what its own
/// transaction spends.
#[tokio::test]
async fn a_compaction_cuts_a_bundle_by_the_transactions_own_inputs() {
    let mut heard = String::new();
    for held in HELD {
        let coins = Coins::new().await;
        // An action over X and G, whose bundle carries both with no path, and
        // enough beside them to be compacted.
        let mut bundle = Beef::new();
        for txid in [&coins.x, &coins.g] {
            let raw = raw_of(&coins.store, "proven_txs", txid).await.unwrap();
            bundle.merge_raw_tx(raw, None).unwrap();
        }
        // Entries it does not spend, which a cut leaves out.
        for vout in 0..4 {
            let stray = common::competitor_of(&"33".repeat(32), vout).to_binary();
            bundle.merge_raw_tx(stray, None).unwrap();
        }
        let paid = pay(&coins.w, 12_000).await;
        let own = raw_of(&coins.store, "transactions", &paid).await.unwrap();
        // The other transaction spends G alone.
        let other = common::competitor_of(&coins.g, 0).to_binary();
        let bundle = bundle.to_binary().unwrap();
        assert!(bundle.len() > 1_000, "{}", bundle.len());
        let request = "UPDATE proven_tx_reqs SET input_beef = ?1, status = 'completed' \
                       WHERE txid = ?2";
        put(&coins.store, request, Some(bundle), &paid).await;
        let (in_request, in_row) = match held {
            Held::Nothing => (Vec::new(), Vec::new()),
            Held::Anothers => (other.clone(), other),
            Held::OwnInOneRow => (other, own),
        };
        let request = "UPDATE proven_tx_reqs SET raw_tx = ?1 WHERE txid = ?2";
        put(&coins.store, request, Some(in_request), &paid).await;
        let action = "UPDATE transactions SET raw_tx = ?1 WHERE txid = ?2";
        put(&coins.store, action, Some(in_row), &paid).await;
        let count = MonitorStorage::compact_input_beefs(&coins.store).await;
        let kept: Vec<u8> =
            sqlx::query_scalar("SELECT input_beef FROM proven_tx_reqs WHERE txid = ?")
                .bind(&paid)
                .fetch_one(coins.store.pool())
                .await
                .unwrap();
        let kept = carried(&coins, &Beef::from_binary(&kept).unwrap());
        heard += &format!("{held:?}: {} made smaller, {kept}\n", count.unwrap());
    }
    recorded("the compaction", &heard);
}

/// A proof taken back gives its row's bytes to the rows that hold none: the
/// transaction's own, or none.
#[tokio::test]
async fn a_proof_taken_back_leaves_only_the_transactions_own_bytes() {
    let mut heard = String::new();
    for held in HELD {
        let coins = Coins::holding(held).await;
        let own = coins.bundle.txs()[0].raw_tx().unwrap().to_vec();
        // The clean-up left the bytes to the proof's row.
        for statement in [
            "UPDATE transactions SET raw_tx = NULL WHERE txid = ?",
            "DELETE FROM proven_tx_reqs WHERE txid = ?",
        ] {
            if held != Held::OwnInOneRow || statement.starts_with("UPDATE") {
                sql(&coins.store, statement, &coins.n).await;
            }
        }
        let gone = MonitorStorage::demote_stale_proof(&coins.store, &coins.n).await;
        assert!(gone.unwrap());
        let mut kept = Vec::new();
        for table in ["transactions", "proven_tx_reqs"] {
            let raw = raw_of(&coins.store, table, &coins.n).await;
            kept.push(match raw {
                None => "none",
                Some(raw) if raw.is_empty() => "none",
                Some(raw) if raw == own => "its own",
                Some(_) => "another's",
            });
        }
        heard += &format!("{held:?}: {kept:?}\n");
    }
    recorded("a proof taken back", &heard);
}
