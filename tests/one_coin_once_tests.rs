//! ONE COIN IS SPENT ONCE in a bundle a door is given, whoever spends it and
//! however the bundle carries it: the whole table at the three doors that
//! judge one. The receive door of a store, the wallet's own ahead of a store
//! that is not in its process, and `createAction` over its caller's parents.
//!
//! A cell is a coin's maker (its bytes and a proof, its bytes alone, its txid
//! alone), two spenders of the coin, what is built on them, an order of the
//! rows, and which of the two the store holds. With both in the bundle and one
//! of them unproven a cell is refused and nothing is written; what the store
//! alone holds refuses nothing. Nothing touches the network.
#![cfg(feature = "sqlite")]

#[path = "common/forwarding.rs"]
mod forwarding;

use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use bsv_rs::primitives::{PrivateKey, Writer};
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{MerklePath, Transaction, TransactionInput, TransactionOutput, BEEF_V2};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, InternalizeActionArgs, InternalizeOutput, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{AuthId, MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use forwarding::Forwarding;
use serde_json::json;

const TIP: u32 = ProtocolEra::MAINNET_CHRONICLE_HEIGHT + 2_000;
const RULE: &str = "the parent has no unspent output at vout 0";
const WAITS: &str = "spends an input that another transaction of the wallet spends";
const MINED: &str = "which is mined";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Door {
    Store,
    Wallet,
    Create,
}
use Door::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Maker {
    Proven,
    Unproven,
    TxidAlone,
}
const MAKERS: [Maker; 3] = [Maker::Proven, Maker::Unproven, Maker::TxidAlone];

/// A row of a bundle: a transaction, whether a BUMP proves it, whether its
/// bytes are there.
#[derive(Clone)]
struct Row(Transaction, bool, bool);

/// A spend of an output of each of `from`, worth `satoshis`.
fn spend(from: &[(&Transaction, u32)], satoshis: u64) -> Transaction {
    let input = |(tx, vout): &(&Transaction, u32)| {
        let mut input = TransactionInput::new(tx.txid(), *vout);
        input.unlocking_script = Some(UnlockingScript::from_binary(&[]).unwrap());
        input
    };
    let coin = |_| TransactionOutput::new(satoshis, LockingScript::from_hex("51").unwrap());
    let outputs = (0..2).map(coin).collect();
    Transaction::with_params(1, from.iter().map(input).collect(), outputs, 0)
}

/// `rows` as a BEEF, in the order given, its proofs ahead of them.
fn bundle(rows: &[Row]) -> Vec<u8> {
    bundle_naming(rows, &[])
}

/// [`bundle`], where each of `strangers`, a transaction no BUMP proves, names
/// the first BUMP, which is another transaction's.
fn bundle_naming(rows: &[Row], strangers: &[&Transaction]) -> Vec<u8> {
    let mut w = Writer::new();
    w.write_u32_le(BEEF_V2);
    let proven: Vec<&Row> = rows.iter().filter(|row| row.1).collect();
    w.write_var_int(proven.len() as u64);
    for (at, row) in proven.iter().enumerate() {
        let path = MerklePath::from_coinbase_txid(row.0.txid(), TIP - 200 + at as u32);
        w.write_bytes(&path.to_binary().unwrap());
    }
    w.write_var_int(rows.len() as u64);
    let mut bump = 0;
    for Row(tx, proven, whole) in rows {
        match (whole, proven) {
            _ if strangers.iter().any(|of| of.txid() == tx.txid()) => {
                assert!(!*proven && *whole && bump_count(rows) > 0);
                w.write_u8(1).write_var_int(0)
            }
            (false, _) => w.write_u8(2),
            (true, false) => w.write_u8(0),
            (true, true) => w.write_u8(1).write_var_int(bump),
        };
        bump += u64::from(*proven);
        let wire = tx.txid();
        w.write_bytes(&if *whole {
            tx.to_binary()
        } else {
            wire.as_wire_bytes().to_vec()
        });
    }
    w.into_bytes()
}

fn bump_count(rows: &[Row]) -> usize {
    rows.iter().filter(|row| row.1).count()
}

/// Every order of `n` rows.
fn orders(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![vec![]];
    }
    let mut all = Vec::new();
    for shorter in orders(n - 1) {
        for at in 0..n {
            let mut order = shorter.clone();
            order.insert(at, n - 1);
            all.push(order);
        }
    }
    all
}

/// The maker of the coin, in its form, its own parent where it is unproven;
/// two spenders, of one coin or of two.
struct Coin {
    ahead: Vec<Row>,
    two: [Transaction; 2],
}

fn coin(maker: Maker, one_coin: bool) -> Coin {
    let root = Transaction::with_params(
        1,
        vec![{
            let from = bsv_rs::Txid::from_hex(&"11".repeat(32)).unwrap();
            let mut input = TransactionInput::new(from, 0);
            input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
            input
        }],
        vec![TransactionOutput::new(
            50_000,
            LockingScript::from_hex("51").unwrap(),
        )],
        0,
    );
    let made = spend(&[(&root, 0)], 10_000);
    let two = [
        spend(&[(&made, 0)], 4_000),
        spend(&[(&made, u32::from(!one_coin))], 3_999),
    ];
    let ahead = match maker {
        Maker::Proven => vec![Row(made, true, true)],
        Maker::Unproven => vec![Row(root, true, true), Row(made, false, true)],
        Maker::TxidAlone => vec![Row(made, true, false)],
    };
    Coin { ahead, two }
}

struct World {
    store: StorageSqlx,
    local: Option<Wallet<StorageSqlx, MockWalletServices>>,
    far: Option<Wallet<Forwarding, MockWalletServices>>,
    auth: AuthId,
}

async fn store_of(root: &PrivateKey) -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("one-coin", &identity).await.unwrap();
    store.make_available().await.unwrap();
    store
}

impl World {
    async fn new(door: Door) -> Self {
        let root = PrivateKey::random();
        let services = MockWalletServices::builder().height(TIP).build();
        let store = store_of(&root).await;
        let identity = root.public_key().to_hex();
        let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
        let auth = AuthId::with_user_id(&identity, user.user_id);
        let (mut local, mut far) = (None, None);
        if door == Wallet {
            let inner = Forwarding {
                inner: store.clone(),
                internalized: Arc::new(AtomicUsize::new(0)),
            };
            far = Some(Wallet::new(Some(root), inner, services).await.unwrap());
        } else {
            local = Some(
                Wallet::new(Some(root), store.clone(), services)
                    .await
                    .unwrap(),
            );
        }
        Self {
            store,
            local,
            far,
            auth,
        }
    }

    /// The store holds `tx`, as a sync leaves a payment.
    async fn holds(&self, tx: &Transaction, proven: bool) {
        sqlx::query(
            "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
             version, lock_time, raw_tx, is_outgoing, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?2, 'held', 0, 1, 0, ?4, 0, ?5, ?5)",
        )
        .bind(self.auth.user_id)
        .bind(tx.id())
        .bind(if proven { "completed" } else { "unproven" })
        .bind(tx.to_binary())
        .bind(chrono::Utc::now())
        .execute(self.store.writer())
        .await
        .unwrap();
        self.store.index_inputs_again().await.unwrap();
        let read = "SELECT COUNT(*) FROM tx_inputs WHERE txid = ? AND vin IS NOT NULL";
        let read = sqlx::query_scalar(read).bind(tx.id());
        let read: i64 = read.fetch_one(self.store.pool()).await.unwrap();
        assert!(read > 0, "what it spends is indexed");
    }

    async fn status(&self, tx: &Transaction) -> String {
        let read = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?");
        let read = read.bind(tx.id()).fetch_one(self.store.pool());
        read.await.unwrap()
    }

    async fn rows(&self) -> i64 {
        let tables = ["transactions", "outputs", "proven_tx_reqs", "proven_txs"];
        let count = tables.map(|table| format!("(SELECT COUNT(*) FROM {table})"));
        let sql = format!("SELECT {}", count.join(" + "));
        let read = sqlx::query_scalar(sqlx::AssertSqlSafe(sql));
        read.fetch_one(self.store.pool()).await.unwrap()
    }

    /// The door's answer to `rows`, the payment being `subject` or the action
    /// spending an output of each of `parents`: an action is `stored`, a
    /// payment `taken`.
    async fn answer(
        &self,
        rows: &[Row],
        subject: Option<&Transaction>,
        parents: &[&Transaction],
    ) -> Result<&'static str, String> {
        let bytes = bundle(rows);
        let Some(subject) = subject else {
            let input = |tx: &&Transaction| {
                json!({ "outpoint": format!("{}.0", tx.id()),
                    "inputDescription": "a coin", "unlockingScriptLength": 1 })
            };
            let args = json!({
                "description": "a payment of both", "inputBEEF": bytes,
                "inputs": parents.iter().map(input).collect::<Vec<_>>(),
                "outputs": [{ "lockingScript": "51", "satoshis": 1_000,
                    "outputDescription": "the recipient" }],
            });
            let args = serde_json::from_value(args).unwrap();
            let made = self.store.create_action(&self.auth, args).await;
            return made.map(|_| "stored").map_err(|e| e.to_string());
        };
        self.receive(bytes, subject).await
    }

    /// The receive door's answer to the payment `subject` in the bundle `bytes`.
    async fn receive(&self, bytes: Vec<u8>, subject: &Transaction) -> Result<&'static str, String> {
        let mut tx = vec![1, 1, 1, 1];
        tx.extend(subject.txid().as_wire_bytes());
        tx.extend(bytes);
        let args = InternalizeActionArgs {
            tx,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: "basket insertion".into(),
                payment_remittance: None,
                insertion_remittance: Some(BasketInsertion {
                    basket: "coins".into(),
                    custom_instructions: None,
                    tags: None,
                }),
            }],
            description: "a payment".into(),
            labels: None,
            seek_permission: None,
        };
        async fn call<S: MonitorStorage + 'static>(
            wallet: &Wallet<S, MockWalletServices>,
            args: InternalizeActionArgs,
        ) -> Result<&'static str, String> {
            let answer = wallet.internalize_action(args, Some("test.local")).await;
            answer.map(|_| "taken").map_err(|e| e.to_string())
        }
        match (&self.local, &self.far) {
            (Some(wallet), _) => call(wallet, args).await,
            (_, far) => call(far.as_ref().unwrap(), args).await,
        }
    }
}

/// What the cells of a door answered, by their kind.
#[derive(Default)]
struct Tally(BTreeMap<(Door, &'static str), usize>);

impl Tally {
    fn count(&mut self, door: Door, answer: &Result<&'static str, String>) {
        let kind = match answer {
            Ok(kind) => kind,
            Err(text) if text.contains(RULE) => "refused: one coin once",
            // Kept beside the one the store offers of the two (#1090).
            Err(text) if text.contains("The payment is valid and held") => "held",
            // The store holds the other, and this one is the later (#1128).
            Err(text) if text.contains(WAITS) => "refused: a coin that waits",
            Err(text) if text.contains(MINED) => "refused: a coin never mined",
            Err(text) if text.contains("carried by txid alone") => "refused: a txid alone",
            Err(text) if text.contains("DuplicateInput") => "refused: one coin twice",
            Err(text) if text.contains("Invalid BEEF") => "refused: the structure",
            Err(text) if text.contains("BEEF structure is invalid") => "refused: the structure",
            Err(text) if text.contains("the parent is a txid-only entry") => {
                "refused: a parent with no bytes"
            }
            Err(text) => panic!("{door:?}: {text}"),
        };
        *self.0.entry((door, kind)).or_default() += 1;
    }

    /// The cells `door` did not refuse.
    fn let_in(&self, door: Door) -> usize {
        let of_door = self.0.iter().filter(|((at, _), _)| *at == door);
        let let_in = of_door.filter(|((_, kind), _)| !kind.starts_with("refused"));
        let_in.map(|(_, n)| n).sum()
    }
}

/// What is built on the two: the first, the second, or both.
const BUILT: [&[usize]; 3] = [&[0], &[1], &[0, 1]];
const HELD: [&[usize]; 4] = [&[], &[0], &[1], &[0, 1]];

/// Every cell of `door` in which the bundle carries both spenders.
async fn both_carried(door: Door, one_coin: bool, proven: [bool; 2], tally: &mut Tally) {
    for maker in MAKERS {
        let Coin { ahead, two } = coin(maker, one_coin);
        for held in HELD.iter().filter(|held| door != Wallet || held.is_empty()) {
            let mut w = World::new(door).await;
            for at in *held {
                w.holds(&two[*at], proven[*at]).await;
            }
            for built in BUILT {
                let on: Vec<&Transaction> = built.iter().map(|at| &two[*at]).collect();
                let coins: Vec<_> = on.iter().map(|tx| (*tx, 0)).collect();
                let subject = (door != Create).then(|| spend(&coins, 1_000));
                let mut rows = ahead.clone();
                rows.extend([0, 1].map(|at| Row(two[at].clone(), proven[at], true)));
                rows.extend(subject.iter().map(|tx| Row(tx.clone(), false, true)));
                // A cell that is taken needs a store of its own: two orders.
                let mut orders = orders(rows.len());
                if !one_coin || proven == [true; 2] {
                    orders = vec![orders.pop().unwrap(), orders.swap_remove(0)];
                }
                for order in orders {
                    let case = format!(
                        "{door:?} {maker:?} proven {proven:?} held {held:?} built {built:?} \
                         order {order:?}"
                    );
                    let rows: Vec<Row> = order.iter().map(|at| rows[*at].clone()).collect();
                    let before = w.rows().await;
                    let answer = w.answer(&rows, subject.as_ref(), &on).await;
                    let wrote = w.rows().await - before;
                    tally.count(door, &answer);
                    let Err(text) = answer else {
                        assert!(!one_coin || proven == [true; 2], "{case}: taken");
                        // The next cell meets the store this one met.
                        w = World::new(door).await;
                        for at in *held {
                            w.holds(&two[*at], proven[*at]).await;
                        }
                        continue;
                    };
                    assert_eq!(wrote, 0, "{case}: {text}");
                    // A proven spender has the coin: the other is named.
                    let named = proven.iter().position(|proven| !proven);
                    if text.contains(RULE) && proven[0] != proven[1] {
                        assert!(text.contains(&two[named.unwrap()].id()), "{case}: {text}");
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn a_bundle_that_spends_one_coin_twice_is_refused_in_every_cell() {
    let mut tally = Tally::default();
    for door in [Store, Wallet, Create] {
        for proven in [[false, false], [true, false], [false, true]] {
            both_carried(door, true, proven, &mut tally).await;
        }
    }
    println!("ONE COIN {:#?}", tally.0);
    for door in [Store, Wallet, Create] {
        assert_eq!(tally.let_in(door), 0, "{door:?}");
    }
}

/// The same cells with a coin for each: what the structure takes is taken, so
/// the refusals above are the coin's.
#[tokio::test]
async fn a_bundle_of_two_coins_is_taken_where_its_structure_is() {
    let mut tally = Tally::default();
    for door in [Store, Wallet, Create] {
        for proven in [[false, false], [true, false]] {
            both_carried(door, false, proven, &mut tally).await;
        }
    }
    println!("TWO COINS {:#?}", tally.0);
    assert!(!tally.0.keys().any(|(_, kind)| kind.contains("one coin")));
    for door in [Store, Wallet, Create] {
        assert!(tally.let_in(door) > 0, "{door:?}");
    }
}

/// Two proven spenders of one coin: one proof is not true, and which is the
/// headers' to say. The doors ask them of every proof and nothing more, so
/// under headers that carry both the bundle is taken.
#[tokio::test]
async fn two_proven_spenders_of_one_coin_are_the_proofs_own_check() {
    let mut tally = Tally::default();
    for door in [Store, Wallet, Create] {
        both_carried(door, true, [true, true], &mut tally).await;
    }
    println!("TWO PROVEN {:#?}", tally.0);
    assert!(!tally.0.keys().any(|(_, kind)| kind.contains("one coin")));
}

/// The bundle carries one of the two and the store holds the other. No door
/// refuses a payment for that, whatever the store holds of the other: it is in
/// the store after, and the other has not failed; one beside which, or beside
/// whose parent, the store offers the other is held. An action that names a coin
/// of the one it carries with no proof is refused by name, whether or not the
/// store holds that one too; of one its bundle proves it is stored.
#[tokio::test]
async fn a_spender_beside_another_the_store_holds_is_held_and_no_action_is_built_on_it() {
    let mut tally = Tally::default();
    for (door, maker) in [Store, Wallet, Create]
        .into_iter()
        .flat_map(|door| MAKERS.map(|maker| (door, maker)))
    {
        for [ours, theirs] in [[false, false], [false, true], [true, false]] {
            for (built, let_in) in [(false, false), (true, false), (true, true)] {
                let Coin { ahead, two } = coin(maker, true);
                let mut rows = ahead;
                rows.push(Row(two[0].clone(), ours, true));
                let subject = match (door, built) {
                    (Create, _) => None,
                    (_, false) => Some(two[0].clone()),
                    (_, true) => Some(spend(&[(&two[0], 0)], 1_000)),
                };
                if built {
                    rows.extend(subject.iter().map(|tx| Row(tx.clone(), false, true)));
                }
                for order in orders(rows.len()) {
                    let w = World::new(door).await;
                    w.holds(&two[1], theirs).await;
                    if let_in {
                        w.holds(&two[0], ours).await;
                    }
                    let rows: Vec<Row> = order.iter().map(|at| rows[*at].clone()).collect();
                    let before = w.rows().await;
                    let answer = w.answer(&rows, subject.as_ref(), &[&two[0]]).await;
                    let wrote = w.rows().await - before;
                    tally.count(door, &answer);
                    let case = format!(
                        "{door:?} {maker:?} proven {ours}, the store's {theirs}, built {built}, \
                         let in {let_in}, order {order:?}: {answer:?}"
                    );
                    // What a judge needs the bytes of, by its txid alone.
                    let no_bytes =
                        maker == Maker::TxidAlone && (door != Create || (!ours && !let_in));
                    if no_bytes {
                        assert!(answer.is_err_and(|e| !e.contains(RULE)), "{case}");
                        assert_eq!(wrote, 0, "{case}");
                        continue;
                    }
                    // Held where the other is offered: it is proven, or the
                    // store held it first and holds this one's parent beside it.
                    let waits = !ours && if built { let_in } else { theirs };
                    match door {
                        Store if waits => {
                            let held = "The payment is valid and held";
                            assert!(answer.is_err_and(|e| e.contains(held)), "{case}");
                        }
                        // Its coin is named, and the store offers the other.
                        Create if !ours => {
                            let why = if theirs && !let_in { MINED } else { WAITS };
                            assert!(answer.is_err_and(|e| e.contains(why)), "{case}");
                            assert_eq!(wrote, 0, "{case}");
                            continue;
                        }
                        Create => assert_eq!(answer, Ok("stored"), "{case}"),
                        _ => assert_eq!(answer, Ok("taken"), "{case}"),
                    }
                    // The far store of the wallet's own door is a stand-in.
                    assert_eq!(wrote > 0, door != Wallet, "{case}");
                    let other = match theirs {
                        true => "completed",
                        // A checked proof of the payment beside it.
                        false if ours && !built && door == Store => "sending",
                        false => "unproven",
                    };
                    assert_eq!(w.status(&two[1]).await, other, "{case}");
                }
            }
        }
    }
    println!("ONE CARRIED {:#?}", tally.0);
}

/// An action over output 0 of each of `parents`, the caller's bundle `bytes`.
fn action_over(parents: &[&Transaction], bytes: Vec<u8>, trust_self: bool) -> CreateActionArgs {
    let input = |tx: &&Transaction| {
        json!({ "outpoint": format!("{}.0", tx.id()),
            "inputDescription": "a coin", "unlockingScriptLength": 1 })
    };
    let mut args = json!({
        "description": "a payment of both", "inputBEEF": bytes,
        "inputs": parents.iter().map(input).collect::<Vec<_>>(),
        "outputs": [{ "lockingScript": "51", "satoshis": 1_000,
            "outputDescription": "the recipient" }],
    });
    if trust_self {
        args["options"] = json!({ "trustSelf": "known" });
    }
    serde_json::from_value(args).unwrap()
}

impl World {
    /// Output 0 of `tx`, which the store holds, as a coin of the wallet's.
    async fn has_coin(&self, tx: &Transaction) {
        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, locking_script, txid, \
             type, spendable, change, provided_by, purpose, output_description, created_at, \
             updated_at) SELECT user_id, transaction_id, 0, ?2, x'51', txid, 'custom', 1, 0, \
             'you', '', 'a coin', created_at, updated_at FROM transactions WHERE txid = ?1",
        )
        .bind(tx.id())
        .bind(i64::try_from(tx.outputs()[0].satoshis.unwrap()).unwrap())
        .execute(self.store.writer())
        .await
        .unwrap();
        // The wallet's own, not a payment it received.
        sqlx::query("UPDATE transactions SET is_outgoing = 1 WHERE txid = ?")
            .bind(tx.id())
            .execute(self.store.writer())
            .await
            .unwrap();
    }

    /// The coins an action has taken.
    async fn reserved(&self) -> i64 {
        let taken = "SELECT COUNT(*) FROM outputs WHERE spendable = 0 OR spent_by IS NOT NULL";
        let taken = sqlx::query_scalar(taken).fetch_one(self.store.pool());
        taken.await.unwrap()
    }

    /// `Wallet::create_action` refuses `args` by the rule: nothing is written,
    /// no coin is reserved.
    async fn assert_refused(&self, case: &str, args: CreateActionArgs) {
        let before = self.rows().await;
        let wallet = self.local.as_ref().unwrap();
        let answer = wallet.create_action(args, Some("test.local")).await;
        let answer = answer.map(|_| "made").map_err(|e| e.to_string());
        println!("CELL {case}: {answer:?}");
        assert!(
            answer.as_ref().is_err_and(|text| text.contains(RULE)),
            "{case}: {answer:?}"
        );
        assert_eq!(self.rows().await - before, 0, "{case}: rows");
        assert_eq!(self.reserved().await, 0, "{case}: coins");
    }
}

/// A transaction is proven by a path that holds it. Two spenders the store
/// holds with no proof, each under the path of the coin's maker in the
/// caller's bundle, which names the maker by its txid alone, are two unproven
/// spenders.
#[tokio::test]
async fn two_stored_spenders_under_a_path_that_holds_neither_are_refused() {
    let Coin { ahead, two } = coin(Maker::TxidAlone, true);
    for order in orders(3) {
        let w = World::new(Create).await;
        for tx in &two {
            w.holds(tx, false).await;
            w.has_coin(tx).await;
        }
        // With the pair not recorded, as a store an earlier version wrote may
        // be: or the later one's coin is refused ahead of the bundle.
        let pair = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
        sqlx::query(pair).execute(w.store.writer()).await.unwrap();
        let rows = [&ahead[0], &Row(two[0].clone(), false, true)].map(Clone::clone);
        let rows = [rows.as_slice(), &[Row(two[1].clone(), false, true)]].concat();
        let rows: Vec<Row> = order.iter().map(|at| rows[*at].clone()).collect();
        let bytes = bundle_naming(&rows, &[&two[0], &two[1]]);
        let args = action_over(&[&two[0], &two[1]], bytes, true);
        w.assert_refused(&format!("order {order:?}"), args).await;
    }
}

/// The same of a spender that no input of the action reaches, beside the
/// proven spender the action is built on.
#[tokio::test]
async fn a_spender_no_input_reaches_under_a_path_that_does_not_hold_it_is_refused() {
    let Coin { ahead, two } = coin(Maker::Proven, true);
    for order in orders(3) {
        let w = World::new(Create).await;
        let mut rows = ahead.clone();
        rows.push(Row(two[0].clone(), true, true));
        rows.push(Row(two[1].clone(), false, true));
        let rows: Vec<Row> = order.iter().map(|at| rows[*at].clone()).collect();
        let bytes = bundle_naming(&rows, &[&two[1]]);
        let args = action_over(&[&two[0]], bytes, false);
        w.assert_refused(&format!("order {order:?}"), args).await;
    }
}

/// Every cell of a bundle of `rows` at `door`, in every order and by what the
/// store holds of `spenders`: refused, and nothing written. At `Create` the
/// action is over output 0 of each of `parents`, `trustSelf` said and not.
async fn every_order_is_refused(
    door: Door,
    rows: &[Row],
    [strangers, parents]: [&[&Transaction]; 2],
    spenders: &[Row],
    tally: &mut Tally,
) {
    for held in HELD.iter().filter(|held| door != Wallet || held.is_empty()) {
        if held.iter().any(|at| *at >= spenders.len()) {
            continue;
        }
        let w = World::new(door).await;
        for at in *held {
            w.holds(&spenders[*at].0, spenders[*at].1).await;
        }
        for order in orders(rows.len()) {
            let rows: Vec<Row> = order.iter().map(|at| rows[*at].clone()).collect();
            let bytes = bundle_naming(&rows, strangers);
            let said: &[bool] = if door == Create {
                &[false, true]
            } else {
                &[false]
            };
            for trust_self in said {
                let before = w.rows().await;
                let answer = if door == Create {
                    let args = action_over(parents, bytes.clone(), *trust_self);
                    let made = w.store.create_action(&w.auth, args).await;
                    made.map(|_| "stored").map_err(|e| e.to_string())
                } else {
                    w.receive(bytes.clone(), parents[0]).await
                };
                tally.count(door, &answer);
                let case = format!("{door:?} held {held:?} order {order:?} known {trust_self}");
                assert!(answer.is_err(), "{case}: {answer:?}");
                assert_eq!(w.rows().await - before, 0, "{case}: {answer:?}");
            }
        }
    }
}

/// The two spenders where one that no BUMP proves, or each, names a path that
/// holds another transaction.
#[tokio::test]
async fn a_path_that_does_not_hold_a_spender_proves_none_in_every_cell() {
    let mut tally = Tally::default();
    for door in [Store, Wallet, Create] {
        for maker in MAKERS {
            for proven in [[false, false], [true, false], [false, true]] {
                let Coin { ahead, two } = coin(maker, true);
                let spenders = [0, 1].map(|at| Row(two[at].clone(), proven[at], true));
                for strange in [&[0][..], &[1], &[0, 1]] {
                    if strange.iter().any(|at| proven[*at]) {
                        continue;
                    }
                    let strangers: Vec<_> = strange.iter().map(|at| &two[*at]).collect();
                    for built in BUILT {
                        let on: Vec<&Transaction> = built.iter().map(|at| &two[*at]).collect();
                        let coins: Vec<_> = on.iter().map(|tx| (*tx, 0)).collect();
                        let subject = spend(&coins, 1_000);
                        let mut rows = [&ahead[..], &spenders].concat();
                        let parents = if door == Create { on } else { vec![&subject] };
                        if door != Create {
                            rows.push(Row(subject.clone(), false, true));
                        }
                        let named = [&strangers[..], &parents];
                        every_order_is_refused(door, &rows, named, &spenders, &mut tally).await;
                    }
                }
            }
        }
    }
    println!("UNDER ANOTHER'S PATH {:#?}", tally.0);
}

/// The two spenders where no input of the action reaches either: it spends a
/// coin of another proven transaction of the bundle.
#[tokio::test]
async fn two_spenders_no_input_reaches_are_refused_in_every_cell() {
    let mut tally = Tally::default();
    for maker in MAKERS {
        for proven in [[false, false], [true, false], [false, true]] {
            let Coin { ahead, two } = coin(maker, true);
            let spenders = [0, 1].map(|at| Row(two[at].clone(), proven[at], true));
            let apart = spend(&[(&two[0], 1)], 3_000);
            let rows = [&ahead[..], &spenders, &[Row(apart.clone(), true, true)]].concat();
            every_order_is_refused(Create, &rows, [&[], &[&apart]], &spenders, &mut tally).await;
        }
    }
    println!("NO INPUT REACHES {:#?}", tally.0);
}

/// One transaction that names one coin in two of its inputs, proven or not.
#[tokio::test]
async fn a_transaction_that_names_one_coin_twice_is_refused_in_every_cell() {
    let mut tally = Tally::default();
    for door in [Store, Wallet, Create] {
        for maker in MAKERS {
            for proven in [false, true] {
                let Coin { ahead, two } = coin(maker, true);
                let from = &two[0].inputs()[0];
                let mut twice = two[0].clone();
                twice.inputs_mut().push(from.clone());
                let subject = spend(&[(&twice, 0)], 1_000);
                let spender = [Row(twice.clone(), proven, true)];
                let mut rows = [&ahead[..], &spender].concat();
                if door != Create {
                    rows.push(Row(subject.clone(), false, true));
                }
                let parent = if door == Create { &twice } else { &subject };
                let named: [&[&Transaction]; 2] = [&[], &[parent]];
                every_order_is_refused(door, &rows, named, &spender, &mut tally).await;
            }
        }
    }
    println!("ONE COIN TWICE {:#?}", tally.0);
    // The bytes themselves are refused, whatever else the bundle carries.
    let of_the_bytes = |(_, kind): &(Door, &str)| *kind == "refused: one coin twice";
    assert!(tally.0.keys().all(of_the_bytes));
}

/// The same where the store alone holds it: what an action over it answers.
#[tokio::test]
async fn an_action_over_a_stored_transaction_that_names_one_coin_twice_is_refused() {
    let Coin { ahead, two } = coin(Maker::Proven, true);
    let from = two[0].inputs()[0].clone();
    let mut twice = two[0].clone();
    twice.inputs_mut().push(from);
    for trust_self in [false, true] {
        let w = World::new(Create).await;
        w.holds(&twice, false).await;
        w.has_coin(&twice).await;
        let before = w.rows().await;
        let args = action_over(&[&twice], bundle(&ahead), trust_self);
        let wallet = w.local.as_ref().unwrap();
        let answer = wallet.create_action(args, Some("test.local")).await;
        let answer = answer.map(|_| "made").map_err(|e| e.to_string());
        println!("CELL stored, known {trust_self}: {answer:?}");
        assert!(answer.is_err(), "{answer:?}");
        assert_eq!(w.rows().await - before, 0);
        assert_eq!(w.reserved().await, 0);
    }
}

/// An action that names a coin the store holds free, and one built on a
/// transaction of its own bundle that spends that coin, is itself its second
/// spender.
#[tokio::test]
async fn an_action_over_a_free_coin_and_what_spends_it_is_refused() {
    for trust_self in [false, true] {
        let Coin { mut ahead, two } = coin(Maker::Proven, true);
        let made = ahead[0].0.clone();
        let [spends, _] = two;
        ahead.push(Row(spends.clone(), false, true));
        let w = World::new(Create).await;
        w.holds(&made, true).await;
        w.has_coin(&made).await;
        let args = action_over(&[&made, &spends], bundle(&ahead), trust_self);
        w.assert_refused(&format!("free, known {trust_self}"), args)
            .await;
    }
}
