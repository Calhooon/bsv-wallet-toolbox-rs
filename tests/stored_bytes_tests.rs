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
#[path = "common/kept_net.rs"]
mod kept_net;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/recorded.rs"]
mod recorded;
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
use kept_net::Net;
use recorded::recorded;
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

/// The two coins a test puts first, by name.
const X: &str = "X";
const G: &str = "G";

const HELD: [Held; 3] = [Held::Nothing, Held::Anothers, Held::OwnInOneRow];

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
    /// The parent of `x`, where a test puts the change of an unproven payment
    /// there: it is X by name then, and the payment C.
    parent: Option<String>,
}

impl Coins {
    async fn new() -> Self {
        Self::first(X).await
    }

    /// Of X and G, two coins of one amount, `first` stood first, and is picked,
    /// listed and walked first.
    async fn first(first: &str) -> Self {
        let root = PrivateKey::random();
        let (store, w) = open(&root, "1").await;
        let one = fund(&root, &w, SUFFIXES[0]).await;
        let two = fund(&root, &w, SUFFIXES[1]).await;
        let (x, g) = if first == X { (one, two) } else { (two, one) };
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
        let mut coins = Self {
            store,
            w,
            x,
            g,
            n,
            bundle: Beef::new(),
            parent: None,
        };
        coins.bundle_n().await;
        coins
    }

    async fn bundle_n(&mut self) {
        let read = "SELECT merkle_path FROM proven_txs WHERE txid = ?";
        let read = sqlx::query_scalar::<_, Vec<u8>>(read).bind(&self.n);
        let path = read.fetch_one(self.store.pool()).await.unwrap();
        let mut bundle = Beef::new();
        let path = bundle.merge_bump(MerklePath::from_binary(&path).unwrap());
        let raw = raw_of(&self.store, "proven_txs", &self.n).await.unwrap();
        bundle.merge_raw_tx(raw, Some(path)).unwrap();
        self.bundle = bundle;
    }

    /// X and `other` are mined in one block, so that the path of each carries
    /// the txid of both.
    async fn in_one_block(&mut self, other: &str) {
        let level = [(self.x.as_str(), 0), (other, 1)].map(|(txid, at)| {
            bsv_rs::transaction::MerklePathLeaf::new_txid(at, txid.parse().unwrap())
        });
        let path = MerklePath::new(HEIGHT + 40, vec![level.to_vec()]).unwrap();
        let (path, block) = (path.to_binary().unwrap(), "cd".repeat(32));
        for txid in [self.x.as_str(), other] {
            let store = &self.store;
            let stored = store.ingest_merkle_proof(txid, &path, HEIGHT + 40, &block, None);
            stored.await.unwrap();
        }
        self.bundle_n().await;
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
        let (x, parent) = match &self.parent {
            Some(parent) => ("C", parent),
            None => (X, &self.x),
        };
        for (txid, name) in [(&self.x, x), (parent, X), (&self.g, G), (&self.n, "N")] {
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
    /// N named in `inputs` and carried whole by the call's bundle, X and G
    /// offered, and the action needs one of them.
    Beside,
    /// The same, X alone offered.
    BesideOnly,
    /// As `Beside`, and the call's bundle names X by its txid.
    BesideNamedByTxid,
    /// The same, X alone offered.
    BesideOnlyNamedByTxid,
}

impl Road {
    fn beside(self) -> bool {
        use Road::{Beside, BesideNamedByTxid, BesideOnly, BesideOnlyNamedByTxid};
        matches!(
            self,
            Beside | BesideOnly | BesideNamedByTxid | BesideOnlyNamedByTxid
        )
    }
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
    answer_to(coins, road, sign, sign).await
}

/// The same, where one signed at once may be queued to be sent too.
async fn answer_to(coins: &Coins, road: Road, no_send: bool, sign: bool) -> String {
    let (x, g) = (coins.id(&coins.x).await, coins.id(&coins.g).await);
    let (both, only) = ([x, g], [x]);
    let needs = match road {
        Road::Both | Road::MustAndMore => 12_000,
        _ if road.beside() => 12_000,
        _ => 1_000,
    };
    let offer = if matches!(
        road,
        Road::Only | Road::BesideOnly | Road::BesideOnlyNamedByTxid
    ) {
        &only[..]
    } else {
        &both[..]
    };
    let must = match road {
        Road::Must | Road::MustAndMore => &only[..],
        _ => &[],
    };
    let mut args = payment_of(needs, no_send, sign);
    if matches!(road, Road::Named | Road::Brought | Road::ByTxid) || road.beside() {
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
        Road::Brought | Road::Beside | Road::BesideOnly => {
            args.input_beef = Some(bundle.to_binary().unwrap());
        }
        Road::BesideNamedByTxid | Road::BesideOnlyNamedByTxid => {
            bundle.merge_txid_only(coins.x.parse().unwrap());
            args.input_beef = Some(bundle.to_binary().unwrap());
        }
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

/// X and G mined in one block, so that G's path carries X's txid, whichever of
/// the two is walked first.
#[tokio::test]
async fn a_coin_whose_txid_anothers_path_carries_is_not_in_hand_by_that() {
    let roads = [
        Road::Pick,
        Road::Only,
        Road::Both,
        Road::Must,
        Road::MustAndMore,
    ];
    let mut heard = String::new();
    for first in [X, G] {
        for held in HELD {
            let mut coins = Coins::first(first).await;
            coins.in_one_block(&coins.g.clone()).await;
            hold(&coins.store, &coins.x, held).await;
            let answers = answers(&coins, held, &roads).await;
            heard += &answers.replace(&format!("{held:?} "), &format!("{first} first, {held:?} "));
        }
    }
    recorded("two makers in one block", &heard);
}

/// X and N mined in one block, N named in `inputs` and so walked first, with its
/// path in the call's bundle, and X the change that pays the rest.
#[tokio::test]
async fn change_whose_txid_the_calls_bundle_carries_is_not_in_hand_by_that() {
    let roads = [
        Road::Beside,
        Road::BesideOnly,
        Road::BesideNamedByTxid,
        Road::BesideOnlyNamedByTxid,
    ];
    let mut heard = String::new();
    for held in HELD {
        let mut coins = Coins::new().await;
        coins.in_one_block(&coins.n.clone()).await;
        hold(&coins.store, &coins.x, held).await;
        heard += &answers(&coins, held, &roads).await;
    }
    recorded("change beside a named coin of its block", &heard);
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

/// The default basket listed with its transactions: what its bundle holds, or
/// why there is none.
async fn listing(coins: &Coins) -> String {
    let mut args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
    args.include = Some(OutputInclude::EntireTransactions);
    match coins.w.list_outputs(args, APP).await {
        Ok(listed) => carried(coins, &Beef::from_binary(&listed.beef.unwrap()).unwrap()),
        Err(why) => coins.named(&said(why)),
    }
}

/// Services that answer `raw` for the bytes of X.
fn with_bytes_of_x(coins: &Coins, raw: Option<Vec<u8>>) {
    let asked = GetRawTxResult {
        name: "one".into(),
        txid: coins.x.clone(),
        raw_tx: raw,
        error: None,
        could_not_look: false,
    };
    let services = MockWalletServices::builder().get_raw_tx_response(MockResponse::Success(asked));
    coins.store.set_services(Arc::new(services.build()));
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
            with_bytes_of_x(&coins, own.filter(|_| found));
            let answer = listing(&coins).await;
            heard += &format!("{held:?}, the services have it: {found}: {answer}\n");
        }
    }
    recorded("a listing that asks for its bundle", &heard);
}

/// The same where X and G are of one block, whichever is walked first.
#[tokio::test]
async fn a_listing_of_two_makers_in_one_block_carries_both_whole() {
    let mut heard = String::new();
    for first in [X, G] {
        for held in HELD {
            for found in [false, true] {
                let mut coins = Coins::first(first).await;
                coins.in_one_block(&coins.g.clone()).await;
                let own = raw_of(&coins.store, "proven_txs", &coins.x).await;
                hold(&coins.store, &coins.x, held).await;
                with_bytes_of_x(&coins, own.filter(|_| found));
                let answer = listing(&coins).await;
                heard +=
                    &format!("{first} first, {held:?}, the services have it: {found}: {answer}\n");
            }
        }
    }
    recorded("a listing of two makers in one block", &heard);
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
        let kept = holds(&coins, &own).await;
        let kept = kept.map(|held| if held == "empty" { "none" } else { held });
        heard += &format!("{held:?}: {kept:?}\n");
    }
    recorded("a proof taken back", &heard);
}

/// What the action's row and the request's hold of N, whose bytes are `own`.
async fn holds(coins: &Coins, own: &[u8]) -> [&'static str; 2] {
    let mut kept = ["none"; 2];
    for (at, table) in ["transactions", "proven_tx_reqs"].into_iter().enumerate() {
        kept[at] = match raw_of(&coins.store, table, &coins.n).await {
            None => "none",
            Some(raw) if raw.is_empty() => "empty",
            Some(raw) if raw == own => "its own",
            Some(_) => "another's",
        };
    }
    kept
}

/// Where the proof's row held the right copy, the rows that held another's, or
/// empty bytes, hold it after; where no row held one, each is left as it was.
#[tokio::test]
async fn a_proof_taken_back_gives_the_right_copy_to_the_rows_that_held_anothers() {
    let mut heard = String::new();
    for in_proof in ["its own", "another's"] {
        for in_action in ["none", "empty", "another's", "its own"] {
            for in_request in ["empty", "another's", "its own"] {
                let coins = Coins::new().await;
                let own = coins.bundle.txs()[0].raw_tx().unwrap().to_vec();
                let raw = |held: &str| match held {
                    "none" => None,
                    "empty" => Some(Vec::new()),
                    "its own" => Some(own.clone()),
                    _ => Some(anothers()),
                };
                for (statement, held) in [
                    (
                        "UPDATE transactions SET raw_tx = ?1 WHERE txid = ?2",
                        in_action,
                    ),
                    (
                        "UPDATE proven_tx_reqs SET raw_tx = ?1 WHERE txid = ?2",
                        in_request,
                    ),
                    (
                        "UPDATE proven_txs SET raw_tx = ?1 WHERE txid = ?2",
                        in_proof,
                    ),
                ] {
                    put(&coins.store, statement, raw(held), &coins.n).await;
                }
                let before = holds(&coins, &own).await;
                assert_eq!(before, [in_action, in_request]);
                let gone = MonitorStorage::demote_stale_proof(&coins.store, &coins.n).await;
                assert!(gone.unwrap());
                let after = holds(&coins, &own).await;
                heard += &format!("the proof's row {in_proof}: {before:?} then {after:?}\n");
            }
        }
    }
    recorded("the rows of a proof taken back", &heard);
}

/// Whose bytes the store serves for the action `paid`, and what a listing with
/// inputs reads of its first input from them.
async fn action_listed(coins: &Coins, paid: &str) -> String {
    let served = coins.store.get_proven_or_raw_tx(paid).await.unwrap();
    let served = served.map(|raw| Transaction::from_binary(&raw).unwrap().id());
    let served = match served {
        None => "none",
        Some(txid) if txid.eq_ignore_ascii_case(paid) => "its own",
        Some(_) => "another's",
    };
    let args = r#"{"labels":[],"includeInputs":true,"includeInputUnlockingScripts":true}"#;
    let args: ListActionsArgs = serde_json::from_str(args).unwrap();
    let listed = coins.w.list_actions(args, APP).await.unwrap();
    let mut actions = listed.actions.into_iter();
    let paid: bsv_rs::Txid = paid.parse().unwrap();
    let action = actions.find(|action| action.txid == paid);
    let input = action.unwrap().inputs.unwrap().remove(0);
    let script = input.unlocking_script.map_or(0, |script| script.len());
    let script = match script {
        0 => "no script",
        // A signature and a key.
        100.. => "its own script",
        _ => "another's script",
    };
    format!("bytes {served}, input with {script}")
}

/// An action's inputs are listed from its own bytes: another transaction's that
/// spends the same coin gives neither its unlocking script nor its sequence.
#[tokio::test]
async fn a_listing_of_actions_reads_an_actions_own_bytes() {
    let mut heard = String::new();
    for held in HELD {
        let coins = Coins::new().await;
        let paid = pay(&coins.w, 1_000).await;
        let spent = "SELECT txid FROM outputs WHERE spent_by IS NOT NULL ORDER BY output_id";
        let spent: String = sqlx::query_scalar(spent)
            .fetch_one(coins.store.pool())
            .await
            .unwrap();
        let other = common::competitor_of(&spent, 0).to_binary();
        let (in_request, in_action) = match held {
            Held::Nothing => (Vec::new(), None),
            Held::Anothers => (other.clone(), Some(other)),
            Held::OwnInOneRow => (other, raw_of(&coins.store, "transactions", &paid).await),
        };
        let request = "UPDATE proven_tx_reqs SET raw_tx = ?1 WHERE txid = ?2";
        put(&coins.store, request, Some(in_request), &paid).await;
        let action = "UPDATE transactions SET raw_tx = ?1 WHERE txid = ?2";
        put(&coins.store, action, in_action, &paid).await;
        let answer = action_listed(&coins, &paid).await;
        heard += &format!("{held:?}: {answer}\n");
    }
    recorded("a listing of actions", &heard);
}

/// Bytes the services gave are kept over the wrong copy the request held: the
/// next listing asks nobody.
#[tokio::test]
async fn bytes_fetched_for_a_listing_are_kept_over_a_wrong_copy() {
    for held in HELD {
        let coins = Coins::new().await;
        let own = raw_of(&coins.store, "proven_txs", &coins.x).await;
        hold(&coins.store, &coins.x, held).await;
        with_bytes_of_x(&coins, own);
        assert_eq!(listing(&coins).await, "G+X", "{held:?}");
        with_bytes_of_x(&coins, None);
        assert_eq!(listing(&coins).await, "G+X", "{held:?}: kept");
    }
}

/// Where the transaction mined in X's block stands, as seen from C, a payment
/// with no proof that spends X.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Neighbour {
    /// There is none.
    None,
    /// It made G, the coin beside C.
    Beside,
    /// It is C's other parent, X the first of the two.
    OtherParent,
    /// The same, X the second: the neighbour is walked ahead of it.
    FirstParent,
}

impl Neighbour {
    fn is_a_parent(self) -> bool {
        matches!(self, Self::OtherParent | Self::FirstParent)
    }
}

const NEIGHBOURS: [Neighbour; 4] = [
    Neighbour::None,
    Neighbour::Beside,
    Neighbour::OtherParent,
    Neighbour::FirstParent,
];

/// A coin C, the change of a payment that waits for its proof and spends X,
/// and a good coin G beside it. The rows of C hold its own bytes and no bundle.
async fn below(neighbour: Neighbour) -> Coins {
    let first = if neighbour == Neighbour::FirstParent {
        G
    } else {
        X
    };
    let mut coins = Coins::first(first).await;
    let mut offer = vec![coins.id(&coins.x).await];
    if neighbour.is_a_parent() {
        offer.push(coins.id(&coins.g).await);
    }
    if neighbour == Neighbour::FirstParent {
        offer.reverse();
    }
    if neighbour != Neighbour::None {
        coins.in_one_block(&coins.g.clone()).await;
    }
    let needs = if offer.len() == 1 { 1_000 } else { 10_000 };
    let args = payment_of(needs, true, true);
    let paid = coins
        .w
        .create_action_offering(args, APP, &offer, &offer)
        .await;
    let paid = paid.unwrap().txid.unwrap().to_string();
    coins.parent = Some(std::mem::replace(&mut coins.x, paid));
    seen(&coins.store, &coins.x).await;
    for statement in [
        "UPDATE transactions SET input_beef = NULL WHERE txid = ?",
        "UPDATE proven_tx_reqs SET input_beef = NULL WHERE txid = ?",
    ] {
        sql(&coins.store, statement, &coins.x).await;
    }
    coins
}

/// `createAction` over C, whose parent X is stored with no right bytes, by each
/// road: signed at once and queued, signed and kept, and to be signed later.
#[tokio::test]
async fn an_action_over_a_coin_whose_parent_only_a_path_names() {
    let mut heard = String::new();
    for neighbour in NEIGHBOURS {
        for held in HELD {
            let coins = below(neighbour).await;
            hold(&coins.store, coins.parent.as_ref().unwrap(), held).await;
            let roads: &[Road] = match neighbour {
                _ if neighbour.is_a_parent() => &[Road::Only],
                _ => &[
                    Road::Pick,
                    Road::Only,
                    Road::Both,
                    Road::Must,
                    Road::MustAndMore,
                ],
            };
            for &road in roads {
                let mut said = Vec::new();
                for (no_send, sign) in [(false, true), (true, true), (false, false)] {
                    said.push(answer_to(&coins, road, no_send, sign).await);
                }
                said.dedup();
                heard += &format!(
                    "neighbour {neighbour:?}, X {held:?}, {road:?}: {}\n",
                    said.join(" | ")
                );
            }
        }
    }
    recorded("a coin whose parent only a path names", &heard);
}

/// What a bundle carries, whether the key library takes its structure, and how
/// often the services were asked for X.
fn judged(coins: &Coins, bundle: &[u8], net: &Net) -> String {
    let mut beef = Beef::from_binary(bundle).unwrap();
    let carried = carried(coins, &beef);
    beef.sort_txs();
    let whole = if beef.verify_valid(true).valid {
        "whole"
    } else {
        "NOT WHOLE"
    };
    let asked = net.asked(coins.parent.as_ref().unwrap());
    format!("{carried}, {whole}, X asked for {asked}")
}

/// Services that have the bytes of X, or not.
async fn net_of_x(coins: &Coins, found: bool) -> Arc<Net> {
    let x = coins.parent.clone().unwrap();
    let own = raw_of(&coins.store, "proven_txs", &x).await.unwrap();
    let net = Arc::new(Net::with(found.then_some((x, own))));
    coins.store.set_services(net.clone());
    net
}

/// The same coins listed with their transactions.
#[tokio::test]
async fn a_listing_of_a_coin_whose_parent_only_a_path_names() {
    let mut heard = String::new();
    for neighbour in NEIGHBOURS {
        for held in HELD {
            for found in [false, true] {
                let coins = below(neighbour).await;
                let net = net_of_x(&coins, found).await;
                hold(&coins.store, coins.parent.as_ref().unwrap(), held).await;
                let mut args: ListOutputsArgs =
                    serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
                args.include = Some(OutputInclude::EntireTransactions);
                let answer = match coins.w.list_outputs(args, APP).await {
                    Ok(listed) => judged(&coins, &listed.beef.unwrap(), &net),
                    Err(why) => coins.named(&said(why)),
                };
                heard += &format!(
                    "neighbour {neighbour:?}, X {held:?}, the services have it: {found}: {answer}\n"
                );
            }
        }
    }
    recorded("a listing of a coin whose parent only a path names", &heard);
}

/// A payment queued over C while X was held whole, sent when it no longer is.
#[tokio::test]
async fn a_queued_payment_over_a_coin_whose_parent_only_a_path_names() {
    let mut heard = String::new();
    for neighbour in NEIGHBOURS {
        for held in HELD {
            for found in [false, true] {
                let coins = below(neighbour).await;
                let net = net_of_x(&coins, found).await;
                let mut offer = vec![coins.id(&coins.x).await];
                if !neighbour.is_a_parent() {
                    offer.push(coins.id(&coins.g).await);
                }
                let args = payment_of(1_000, false, true);
                let paid = coins
                    .w
                    .create_action_offering(args, APP, &offer, &offer)
                    .await;
                let paid = paid.unwrap().txid.unwrap().to_string();
                hold(&coins.store, coins.parent.as_ref().unwrap(), held).await;
                let long_ago = chrono::Utc::now() - chrono::Duration::hours(1);
                offer_clock::last_post_at(&coins.store, &paid, long_ago).await;
                let sent = MonitorStorage::send_waiting_transactions(
                    &coins.store,
                    std::time::Duration::ZERO,
                )
                .await;
                sent.unwrap();
                let posts = net
                    .posted()
                    .iter()
                    .map(|bundle| judged(&coins, bundle, &net))
                    .collect::<Vec<_>>();
                let posts = if posts.is_empty() {
                    "no post".into()
                } else {
                    posts.join(" | ")
                };
                let word = request(&coins.store, &paid).await.unwrap();
                heard += &format!(
                    "neighbour {neighbour:?}, X {held:?}, the services have it: {found}: {posts}, then {word}\n",
                    posts = posts.replace("ancestor", "the payment")
                );
            }
        }
    }
    recorded(
        "a queued payment over a coin whose parent only a path names",
        &heard,
    );
}

/// Services that answer another transaction's bytes for X have nothing of it:
/// a listing refuses the coin as it does where they have none, nothing is
/// written, and a transaction the store has no row of gets none.
#[tokio::test]
async fn fetched_bytes_that_do_not_hash_to_the_txid_are_not_written() {
    let mut heard = String::new();
    for no_rows in [false, true] {
        for held in [Held::Nothing, Held::Anothers] {
            for given in [None, Some(anothers())] {
                let coins = Coins::new().await;
                hold(&coins.store, &coins.x, held).await;
                if no_rows {
                    // The coin's own row is all that names X.
                    for statement in [
                        "UPDATE proven_tx_reqs SET proven_tx_id = NULL WHERE txid = ?",
                        "DELETE FROM proven_tx_reqs WHERE txid = ?",
                    ] {
                        sql(&coins.store, statement, &coins.x).await;
                    }
                }
                let net = Net::with(given.clone().map(|raw| (coins.x.clone(), raw)));
                let net = Arc::new(net);
                coins.store.set_services(net.clone());
                let mut second = coins.store.pool().acquire().await.unwrap();
                let version = || sqlx::query_scalar::<_, i64>("PRAGMA data_version");
                let before = version().fetch_one(&mut *second).await.unwrap();
                let answer = listing(&coins).await;
                let after = version().fetch_one(&mut *second).await.unwrap();
                assert_eq!(net.asked(&coins.x), 1);
                let wrote = if after == before {
                    "nothing written"
                } else {
                    "WRITTEN"
                };
                let given = given.map_or("nothing", |_| "another's");
                let request = if no_rows { "no request" } else { "a request" };
                heard += &format!("{held:?}, {request}, given {given}: {answer}, {wrote}\n");
            }
        }
    }
    recorded("bytes fetched of another transaction", &heard);
}

/// An action whose own row alone holds its bytes: the proof's row and the
/// request's are each there with empty bytes, as a sync writes a request that
/// came without them, or not there. A row there, in a status the listing
/// serves, says that the transaction is held; with none it has no bytes to
/// read (`get_proven_or_raw_tx`, as the reference's `getProvenOrRawTx`).
#[tokio::test]
async fn an_action_is_listed_from_its_own_row_where_a_proof_or_a_request_stands_empty() {
    let mut heard = String::new();
    for proof in ["empty", "not there"] {
        for request in ["empty", "empty and invalid", "not there"] {
            let coins = Coins::new().await;
            let paid = pay(&coins.w, 1_000).await;
            mined(&coins.store, &paid).await;
            let mut statements = vec![
                "UPDATE proven_tx_reqs SET raw_tx = x'' WHERE txid = ?",
                "UPDATE proven_txs SET raw_tx = x'' WHERE txid = ?",
            ];
            if proof == "not there" {
                statements.extend([
                    "UPDATE transactions SET proven_tx_id = NULL WHERE txid = ?",
                    "UPDATE proven_tx_reqs SET proven_tx_id = NULL WHERE txid = ?",
                    "DELETE FROM proven_txs WHERE txid = ?",
                ]);
            }
            match request {
                "not there" => statements.push("DELETE FROM proven_tx_reqs WHERE txid = ?"),
                "empty" => {}
                _ => statements.push("UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?"),
            }
            for statement in statements {
                sql(&coins.store, statement, &paid).await;
            }
            assert!(raw_of(&coins.store, "transactions", &paid).await.is_some());
            let answer = action_listed(&coins, &paid).await;
            heard += &format!("the proof's row {proof}, the request's {request}: {answer}\n");
        }
    }
    recorded("an action whose own row alone holds its bytes", &heard);
}

/// Whether a request of X stands, and in what word.
async fn request_of_x(coins: &Coins) -> String {
    let word = request(&coins.store, &coins.x).await;
    word.unwrap_or_else(|| "no request".to_string())
}

/// The bytes of X fetched for a listing, X with no request: what is written
/// where the store holds X's proof, checked or not, and where it holds none,
/// and what the next proof pass asks for.
#[tokio::test]
async fn bytes_fetched_for_a_transaction_whose_proof_is_held() {
    let mut heard = String::new();
    for proof in ["checked", "not checked", "not held"] {
        for held in [Held::Nothing, Held::Anothers] {
            let coins = Coins::new().await;
            let own = raw_of(&coins.store, "proven_txs", &coins.x).await.unwrap();
            hold(&coins.store, &coins.x, held).await;
            sql(
                &coins.store,
                "DELETE FROM proven_tx_reqs WHERE txid = ?",
                &coins.x,
            )
            .await;
            match proof {
                "not checked" => {
                    let statement = "DELETE FROM proof_root_checks WHERE txid = ?";
                    sql(&coins.store, statement, &coins.x).await;
                }
                "not held" => {
                    for statement in [
                        "UPDATE transactions SET proven_tx_id = NULL WHERE txid = ?",
                        "DELETE FROM proven_txs WHERE txid = ?",
                    ] {
                        sql(&coins.store, statement, &coins.x).await;
                    }
                }
                _ => {}
            }
            let net = Arc::new(Net::with([(coins.x.clone(), own.clone())]));
            coins.store.set_services(net.clone());
            let answer = listing(&coins).await;
            let request = request_of_x(&coins).await;
            let kept = raw_of(&coins.store, "proven_txs", &coins.x).await == Some(own);
            // Two days later, in which nobody heard of X.
            standing::pass(&coins.store, 2 * 24 * 60).await;
            let pass = coins.store.synchronize_transaction_statuses().await;
            pass.unwrap();
            let asked = net.asked_status(&coins.x);
            let then = request_of_x(&coins).await;
            let again = listing(&coins).await;
            heard += &format!(
                "proof {proof}, {held:?}: {answer}, then {request}, bytes in the proof's row: \
                 {kept}; the proof pass asks whether it is mined {asked}, then {then}; listed again \
                 {again}, bytes asked for {}\n",
                net.asked(&coins.x)
            );
        }
    }
    recorded(
        "bytes fetched for a transaction whose proof is held",
        &heard,
    );
}

/// The bytes of X fetched for a listing, where the store holds X's checked
/// proof and its rows spell the txid in capitals: the proof is found as one in
/// small letters is. No request is left and no path is asked for.
#[tokio::test]
async fn a_checked_proof_spelled_in_capitals_is_found_as_bytes_are_fetched() {
    for held in [Held::Nothing, Held::Anothers] {
        let coins = Coins::new().await;
        let own = raw_of(&coins.store, "proven_txs", &coins.x).await.unwrap();
        hold(&coins.store, &coins.x, held).await;
        for statement in [
            "DELETE FROM proven_tx_reqs WHERE txid = ?",
            "UPDATE proven_txs SET txid = upper(txid) WHERE txid = ?",
            "UPDATE proof_root_checks SET txid = upper(txid) WHERE txid = ?",
        ] {
            sql(&coins.store, statement, &coins.x).await;
        }
        let net = Arc::new(Net::with([(coins.x.clone(), own.clone())]));
        coins.store.set_services(net.clone());
        assert_eq!(listing(&coins).await, "G+X", "{held:?}");
        let upper = coins.x.to_ascii_uppercase();
        let kept = raw_of(&coins.store, "proven_txs", &upper).await;
        assert_eq!(kept, Some(own), "{held:?}");
        let left = (request_of_x(&coins).await, net.asked_path(&coins.x));
        assert_eq!(left, ("no request".to_string(), 0), "{held:?}");
    }
}

/// Headers that hold every root but `gone`.
struct Without {
    gone: String,
}

#[async_trait::async_trait]
impl bsv_rs::transaction::ChainTracker for Without {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        _: u32,
    ) -> Result<bool, bsv_rs::transaction::ChainTrackerError> {
        Ok(root != self.gone)
    }
    async fn current_height(&self) -> Result<u32, bsv_rs::transaction::ChainTrackerError> {
        Ok(HEIGHT + 100)
    }
}

/// X's held proof is of a block that is gone. One nobody has checked is taken
/// back by the first listing or action; one checked before is passed over. The
/// services have the path of the block X is in now, or none; the store holds
/// nothing of X's parent.
#[tokio::test]
async fn a_held_proof_taken_back_as_a_bundle_is_built() {
    let mut heard = String::new();
    for (checked, fresh, action) in [
        (false, false, false),
        (false, false, true),
        (false, true, false),
        (false, true, true),
        (true, false, false),
        (true, false, true),
        (true, true, false),
        (true, true, true),
    ] {
        let coins = Coins::new().await;
        if !checked {
            let statement = "DELETE FROM proof_root_checks WHERE txid = ?";
            sql(&coins.store, statement, &coins.x).await;
        }
        standing::pass(&coins.store, 60).await;
        // The path of a block of one transaction: its root is the txid.
        let gone = coins.x.clone();
        coins
            .store
            .set_chain_tracker(Arc::new(Without { gone }))
            .await;
        let mut net = Net::default();
        if fresh {
            let level = [(coins.x.as_str(), 0), (coins.g.as_str(), 1)].map(|(txid, at)| {
                bsv_rs::transaction::MerklePathLeaf::new_txid(at, txid.parse().unwrap())
            });
            let path = MerklePath::new(HEIGHT + 40, vec![level.to_vec()]).unwrap();
            let root = path.compute_root(Some(coins.x.parse().unwrap())).unwrap();
            let header = bsv_wallet_toolbox_rs::BlockHeader {
                version: 1,
                previous_hash: "00".repeat(32),
                merkle_root: root.to_string(),
                time: 0,
                bits: 0,
                nonce: 0,
                hash: "cd".repeat(32),
                height: HEIGHT + 40,
            };
            net = net.and_path(&coins.x, path, header);
        }
        let net = Arc::new(net);
        coins.store.set_services(net.clone());
        let mut said = Vec::new();
        for _ in 0..2 {
            let answer = if action {
                answer(&coins, Road::Only, true).await
            } else {
                listing(&coins).await
            };
            said.push(format!(
                "{answer}, path asked for {}",
                net.asked_path(&coins.x)
            ));
        }
        let what = if action { "an action" } else { "a listing" };
        heard += &format!(
            "checked before: {checked}, a fresh path: {fresh}, {what}: {}; again: {}\n",
            said[0], said[1]
        );
    }
    recorded("a held proof taken back as a bundle is built", &heard);
}

/// An action whose rows spell its txid each in its own way, as a peer's sync
/// may have written them: listed with the input it has.
#[tokio::test]
async fn an_action_is_listed_whichever_way_its_rows_spell_its_txid() {
    let mut heard = String::new();
    let spelled = [
        "UPDATE transactions SET txid = upper(txid) WHERE txid = ?",
        "UPDATE proven_txs SET txid = upper(txid) WHERE txid = ?",
        "UPDATE proven_tx_reqs SET txid = upper(txid) WHERE txid = ?",
    ];
    for upper in [
        &spelled[..0],
        &spelled[..1],
        &spelled[1..],
        &spelled[1..2],
        &spelled[..],
    ] {
        let coins = Coins::new().await;
        let paid = pay(&coins.w, 1_000).await;
        mined(&coins.store, &paid).await;
        for statement in upper {
            sql(&coins.store, statement, &paid).await;
        }
        let tables: Vec<&str> = upper.iter().map(|s| s.split(' ').nth(1).unwrap()).collect();
        let asked = if tables.contains(&"transactions") {
            paid.to_ascii_uppercase()
        } else {
            paid.clone()
        };
        let answer = action_listed(&coins, &asked).await;
        heard += &format!("in capitals {tables:?}: {answer}\n");
    }
    recorded("an action whose rows spell its txid differently", &heard);
}
