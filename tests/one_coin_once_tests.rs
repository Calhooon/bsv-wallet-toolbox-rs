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
use bsv_rs::wallet::{BasketInsertion, InternalizeActionArgs, InternalizeOutput, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{AuthId, MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use forwarding::Forwarding;
use serde_json::json;

const TIP: u32 = ProtocolEra::MAINNET_CHRONICLE_HEIGHT + 2_000;
const RULE: &str = "the parent has no unspent output at vout 0";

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
        assert_eq!(read, 1, "what it spends is indexed");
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
            Err(text) if text.contains("carried by txid alone") => "refused: a txid alone",
            Err(text) if text.contains("Invalid BEEF") => "refused: the structure",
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

/// The bundle carries one of the two and the store holds the other: no door
/// refuses it for that, whatever the store holds of the other. The payment or
/// the action is in the store after, and the other has not failed.
#[tokio::test]
async fn a_spender_beside_another_the_store_holds_is_answered_by_its_bundle_alone() {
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
                    let said = if door == Create { "stored" } else { "taken" };
                    assert_eq!(answer, Ok(said), "{case}");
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
