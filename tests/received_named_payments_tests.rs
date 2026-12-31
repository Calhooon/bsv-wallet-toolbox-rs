//! THE WORD FOR ONE PAYMENT: an action labelled `underReceivedRule:<txid>`,
//! beside one that names no rule and one that names it whole. Two received
//! payments a node holds, each below its proof, the wallet's own change built
//! on each and on both, and a proven coin: what the action is offered, what it
//! picks, what the must-spend list takes and what a coin named in `inputs` is
//! answered, at every setting, over proven parents and over one with no proof.
//! Real SQLite, a mock broadcaster; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{AbortActionArgs, InternalizeActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, Error, MonitorStorage, ReceivedTake, WalletStorageWriter,
};
use common::{
    args, derived_key, p2pkh_bytes, paying_out, payment, spend_beef_apart, Post, World, ORIGIN,
    RULE,
};
use roads::{insertion, naming, Did};

const NODE: Post = Post::Takes(TakenBy::Node);
const SETTINGS: [ReceivedTake; 3] = [
    ReceivedTake::Node,
    ReceivedTake::NodeCounted,
    ReceivedTake::CheckedProof,
];
/// What an action of a cell pays: each coin covers it alone.
const PAYS: u64 = 500;
/// What each managed coin of a payment is worth.
const COIN: u64 = 1_100;

/// The `nth` payment to `root`, of three managed coins and one for a basket, over a
/// parent of its own, proven or not.
fn paying(root: &PrivateKey, nth: u32, over_unproven: bool) -> (InternalizeActionArgs, String) {
    paying_over(root, &a_parent(nth, over_unproven))
}

/// The `nth` stranger's transaction of one coin, proven or not: its bundle and
/// its txid.
fn a_parent(nth: u32, over_unproven: bool) -> (Vec<u8>, String) {
    let stranger = PrivateKey::random().public_key();
    let anyone = hex::encode(&stranger.to_compressed()[1..21]);
    let anyone = LockingScript::from_hex(&format!("14{anyone}757551")).unwrap();
    let (mut beef, parent) = spend_beef_apart(5, anyone);
    if !over_unproven {
        let id = bsv_rs::Txid::from_hex(&parent).unwrap();
        let of = Beef::from_binary(&beef).unwrap();
        let raw = of.find_txid(id).unwrap().raw_tx().unwrap().to_vec();
        // Each parent in a block of its own.
        let block = ProtocolEra::MAINNET_GENESIS_HEIGHT + 1 + nth;
        let mut proven = Beef::new();
        let bump = proven.merge_bump(MerklePath::from_coinbase_txid(id, block));
        proven.merge_raw_tx(raw, Some(bump)).unwrap();
        beef = proven.to_binary().unwrap();
    }
    (beef, parent)
}

/// A payment as [`paying`] makes, that spends the coin of `parent`: no two of
/// one parent are the same transaction.
fn paying_over(
    root: &PrivateKey,
    (beef, parent): &(Vec<u8>, String),
) -> (InternalizeActionArgs, String) {
    let sender = PrivateKey::random().public_key();
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(parent).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    let mut outputs = Vec::new();
    for (index, suffix) in ["YQ==", "Yg==", "Yw==", "ZA=="].into_iter().enumerate() {
        let key = derived_key(root, &sender, "cHJlZml4", suffix);
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(COIN),
            locking_script: LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap(),
            change: false,
        });
        let mut output = if index == 3 {
            insertion()
        } else {
            payment(&sender, "cHJlZml4", suffix)
        };
        output.output_index = u32::try_from(index).unwrap();
        outputs.push(output);
    }
    let txid = tx.id();
    let mut beef = Beef::from_binary(beef).unwrap();
    beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    let id = bsv_rs::Txid::from_hex(&txid).unwrap();
    let mut paid = args(
        beef.to_binary_atomic(id).unwrap(),
        payment(&sender, "cHJlZml4", "YQ=="),
    );
    paid.outputs = outputs;
    (paid, txid)
}

/// A coin of the scene.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Coin {
    /// Managed, of the payment A or B itself.
    Of(char),
    /// The wallet's own change, two actions above the payment's coin.
    ChangeOn(char),
    /// The change of an action that spent a coin of A and one of B.
    ChangeOnBoth,
    Proven,
}

const COINS: [Coin; 6] = [
    Coin::Of('A'),
    Coin::Of('B'),
    Coin::ChangeOn('A'),
    Coin::ChangeOn('B'),
    Coin::ChangeOnBoth,
    Coin::Proven,
];

struct Scene {
    w: World,
    a: String,
    b: String,
    /// Each coin's row, beside [`COINS`].
    ids: Vec<i64>,
}

impl World {
    async fn ids_of(&self, txid: &str) -> Vec<i64> {
        sqlx::query_scalar(
            "SELECT output_id FROM outputs WHERE txid = ? AND change = 1 ORDER BY vout",
        )
        .bind(txid)
        .fetch_all(self.store().pool())
        .await
        .unwrap()
    }

    /// An action, sent and taken, that spends exactly `coins`; its change.
    async fn builds_on(&self, coins: &[i64]) -> i64 {
        let mut args = paying_out(100, &[RULE]);
        args.options.as_mut().unwrap().no_send = Some(false);
        let made = self
            .wallet
            .create_action_offering(args, Some(ORIGIN), coins, coins);
        let made = made.await.unwrap().txid.unwrap().to_string();
        let taken = BroadcastOutcome::Success;
        self.store()
            .update_transaction_status_after_broadcast(&made, &taken)
            .await
            .unwrap();
        let change = self.ids_of(&made).await;
        assert_eq!(change.len(), 1, "one change coin");
        change[0]
    }

    /// The last action's rows let go of.
    async fn lets_go(&self) {
        let reference: String = sqlx::query_scalar(
            "SELECT reference FROM transactions ORDER BY transaction_id DESC LIMIT 1",
        )
        .fetch_one(self.store().pool())
        .await
        .unwrap();
        let args = AbortActionArgs { reference };
        let over = self.wallet.abort_action(args, Some(ORIGIN)).await;
        assert!(over.unwrap().aborted);
    }
}

impl Scene {
    async fn at(least: ReceivedTake, over_unproven: bool) -> Self {
        let w = World::asking(&[NODE], &["unknown"], least).await;
        let mut paid = Vec::new();
        for nth in 0..3 {
            let (args, txid) = paying(&w.root, nth, over_unproven);
            let _ = w.wallet.internalize_action(args, Some(ORIGIN)).await;
            let seen = w.store().mark_transaction_seen_on_network_by(&txid, "arc");
            seen.await.unwrap();
            paid.push(txid);
        }
        let (a, b, proven) = (paid[0].clone(), paid[1].clone(), paid[2].clone());
        sqlx::query("UPDATE transactions SET status = 'completed' WHERE txid = ?")
            .bind(&proven)
            .execute(w.store().writer())
            .await
            .unwrap();
        // The one proven coin of the scene is one of three.
        let of_proven = w.ids_of(&proven).await;
        for id in &of_proven[1..] {
            sqlx::query("UPDATE outputs SET spendable = 0 WHERE output_id = ?")
                .bind(id)
                .execute(w.store().writer())
                .await
                .unwrap();
        }
        let (of_a, of_b) = (w.ids_of(&a).await, w.ids_of(&b).await);
        let mut on = Vec::new();
        for coin in [of_a[1], of_b[1]] {
            let change = w.builds_on(&[coin]).await;
            on.push(w.builds_on(&[change]).await);
        }
        let both = w.builds_on(&[of_a[2], of_b[2]]).await;
        Self {
            ids: vec![of_a[0], of_b[0], on[0], on[1], both, of_proven[0]],
            w,
            a,
            b,
        }
    }

    /// The labels of `word`, each payment by its txid.
    fn labels(&self, word: Word) -> Vec<String> {
        let one = |txid: &str| format!("{RULE}:{txid}");
        match word {
            Word::None => vec![],
            Word::Whole => vec![RULE.to_string()],
            Word::A => vec![one(&self.a)],
            Word::B => vec![one(&self.b)],
            Word::AAndB => vec![one(&self.b), one(&self.a.to_uppercase())],
            Word::WholeAndA => vec![one(&self.a), RULE.to_string()],
            Word::Stranger => vec![one(&"5a".repeat(32))],
        }
    }

    /// An action made and let go of: the coins it spent, or its refusal.
    async fn did(
        &self,
        made: bsv_rs::Result<bsv_rs::wallet::CreateActionResult>,
    ) -> Result<Vec<i64>, Did> {
        match made.map_err(|e| e.to_string()) {
            Ok(_) => {
                let spent = sqlx::query_scalar(
                    "SELECT output_id FROM outputs WHERE spent_by = \
                     (SELECT MAX(transaction_id) FROM transactions) ORDER BY output_id",
                )
                .fetch_all(self.w.store().pool())
                .await
                .unwrap();
                self.w.lets_go().await;
                Ok(spent)
            }
            Err(e) if e.starts_with("Insufficient funds") => Err(Did::NotOffered),
            Err(e) if e.starts_with("Payment held") => Err(Did::PaymentHeld),
            Err(e) if e.ends_with("the action does not name underReceivedRule") => {
                Err(Did::NotNamed)
            }
            Err(e) if e.ends_with("the action names underReceivedRule for other payments") => {
                Err(Did::NotNamed)
            }
            Err(e) if e.contains("another transaction of the wallet spends") => Err(Did::Withheld),
            Err(e) => panic!("{e}"),
        }
    }

    /// The action of `satoshis` offered `offer`, that must spend `must`.
    async fn offered(
        &self,
        satoshis: u64,
        word: Word,
        offer: &[i64],
        must: &[i64],
    ) -> Result<Vec<i64>, Did> {
        let labels = self.labels(word);
        let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
        let args = paying_out(satoshis, &labels);
        let made = self
            .w
            .wallet
            .create_action_offering(args, Some(ORIGIN), offer, must);
        self.did(made.await).await
    }

    async fn worth(&self, ids: &[i64]) -> u64 {
        let mut total = 0;
        for id in ids {
            let one: i64 = sqlx::query_scalar("SELECT satoshis FROM outputs WHERE output_id = ?")
                .bind(id)
                .fetch_one(self.w.store().pool())
                .await
                .unwrap();
            total += u64::try_from(one).unwrap();
        }
        total
    }
}

/// What the labels of an action say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Word {
    None,
    Whole,
    A,
    B,
    /// One label a payment, one of the two in upper case.
    AAndB,
    /// Both forms on one action.
    WholeAndA,
    /// A txid the store holds no payment of.
    Stranger,
}

const WORDS: [Word; 6] = [
    Word::None,
    Word::Whole,
    Word::A,
    Word::AAndB,
    Word::WholeAndA,
    Word::Stranger,
];

impl Word {
    fn covers(self, payment: char) -> bool {
        match self {
            Self::None | Self::Stranger => false,
            Self::Whole | Self::AAndB | Self::WholeAndA => true,
            Self::A => payment == 'A',
            Self::B => payment == 'B',
        }
    }
}

/// May the action spend the coin, where it reaches it by name?
fn wanted(least: ReceivedTake, over_unproven: bool, word: Word, coin: Coin) -> bool {
    let plain = least == ReceivedTake::Node;
    match coin {
        Coin::Of(payment) => (plain && !over_unproven) || word.covers(payment),
        Coin::ChangeOn(payment) => plain || word.covers(payment),
        Coin::ChangeOnBoth => plain || (word.covers('A') && word.covers('B')),
        Coin::Proven => true,
    }
}

#[tokio::test]
async fn an_action_that_names_payments_is_given_what_stands_on_them_and_no_other() {
    let mut wrong = Vec::new();
    let mut cells = 0;
    for least in SETTINGS {
        for over_unproven in [false, true] {
            let s = Scene::at(least, over_unproven).await;
            let refused = |coin| match coin {
                Coin::Of(_) if over_unproven => Did::PaymentHeld,
                _ => Did::NotNamed,
            };
            for word in WORDS {
                let name = format!("{least:?} over_unproven={over_unproven} {word:?}");
                let mut check = |what: String, is: String, should: String| {
                    println!("CELL {name} {what}: {is}");
                    if is != should {
                        wrong.push(format!("{name} {what}: {is}, not {should}"));
                    }
                    cells += 1;
                };
                let mut offered = Vec::new();
                for (coin, &id) in COINS.into_iter().zip(&s.ids) {
                    let may = wanted(least, over_unproven, word, coin);
                    let should: Result<Vec<i64>, Did> = if may {
                        Ok(vec![id])
                    } else {
                        Err(refused(coin))
                    };
                    let is = s.offered(PAYS, word, &[id], &[id]).await;
                    check(
                        format!("{coin:?} must-spend"),
                        format!("{is:?}"),
                        format!("{should:?}"),
                    );
                    // The pick takes only what is counted.
                    let counted =
                        !(least == ReceivedTake::CheckedProof && matches!(coin, Coin::Of(_)));
                    let should = if may && counted {
                        offered.push(id);
                        Ok(vec![id])
                    } else {
                        Err(Did::NotOffered)
                    };
                    let is = s.offered(PAYS, word, &[id], &[]).await;
                    check(
                        format!("{coin:?} offered"),
                        format!("{is:?}"),
                        format!("{should:?}"),
                    );
                }
                // The wallet's own pick: every coin it is offered covers this,
                // and no fewer; one coin more it does not have.
                offered.sort_unstable();
                let worth = s.worth(&offered).await;
                let labels = s.labels(word);
                let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
                for (satoshis, should) in [
                    (worth - 200, Ok(offered.clone())),
                    (worth + 1, Err(Did::NotOffered)),
                ] {
                    let made = paying_out(satoshis, &labels);
                    let made = s.w.wallet.create_action(made, Some(ORIGIN)).await;
                    let is = s.did(made).await;
                    check(
                        format!("picks for {}", if should.is_ok() { "all" } else { "more" }),
                        format!("{is:?}"),
                        format!("{should:?}"),
                    );
                }
                // Each payment's coin kept in a basket, named in `inputs`.
                for (payment, txid) in [('A', &s.a), ('B', &s.b)] {
                    let made = naming(txid, 3, PAYS, &labels);
                    let made = s.w.wallet.create_action(made, Some(ORIGIN)).await;
                    let is = s.did(made).await.map(|_| "spent");
                    let coin = Coin::Of(payment);
                    let should = if wanted(least, over_unproven, word, coin) {
                        Ok("spent")
                    } else {
                        Err(refused(coin))
                    };
                    check(
                        format!("{coin:?} in inputs"),
                        format!("{is:?}"),
                        format!("{should:?}"),
                    );
                }
            }
        }
    }
    println!("CELLS {cells}, {} wrong", wrong.len());
    assert_eq!(cells, 576);
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
}

/// Every row a call could have written, counted.
async fn rows(w: &World) -> Vec<i64> {
    let mut rows = Vec::new();
    for table in [
        "transactions",
        "outputs",
        "tx_labels",
        "tx_labels_map",
        "output_baskets",
    ] {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        let count = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(w.store().pool())
            .await;
        rows.push(count.unwrap());
    }
    let sql = "SELECT COUNT(*) FROM outputs WHERE spendable = 1";
    let free = sqlx::query_scalar(sql).fetch_one(w.store().pool()).await;
    rows.push(free.unwrap());
    rows
}

/// The form with anything but a txid after it, alone or beside a good label:
/// refused by the wallet and by the store, by name, at every setting, nothing
/// written. A label that only resembles it is a label as any other.
#[tokio::test]
async fn a_form_that_names_no_txid_is_refused_by_name_and_nothing_is_written() {
    for least in SETTINGS {
        let s = Scene::at(least, false).await;
        let good = format!("{RULE}:{}", s.a);
        let auth = s.w.auth().await;
        let before = rows(&s.w).await;
        for label in [
            format!("{RULE}:"),
            format!("{RULE}: "),
            format!("{RULE}:{}", &s.a[1..]),
            format!("{RULE}:{}0", s.a),
            format!("{RULE}: {}", s.a),
            format!("{RULE}:{},{}", s.a, s.b),
            format!("{RULE}:{}.0", s.a),
            format!("{RULE}:{}g", &s.a[1..]),
            format!("{RULE}:0x{}", &s.a[2..]),
            format!("{RULE}:{}\u{e9}", &s.a[2..]),
            format!(" UNDERRECEIVEDRULE:{RULE}"),
        ] {
            for beside in [None, Some(RULE), Some(good.as_str())] {
                let labels: Vec<&str> = beside.into_iter().chain([label.as_str()]).collect();
                let text = format!(
                    "The labels parameter must be underReceivedRule, or underReceivedRule:<txid> \
                     with a txid of 64 hexadecimal digits, not {label:?}"
                );
                let args = paying_out(PAYS, &labels);
                match s.w.wallet.create_action(args.clone(), Some(ORIGIN)).await {
                    Err(bsv_rs::Error::WalletRefusal { class, message }) => {
                        assert_eq!(class, bsv_rs::WalletRefusalClass::InvalidParameter);
                        assert_eq!(message, format!("Validation error: {text}"));
                    }
                    other => panic!("{labels:?}: {other:?}"),
                }
                match s.w.store().create_action(&auth, args).await {
                    Err(Error::ValidationError(message)) => assert_eq!(message, text),
                    other => panic!("{labels:?}: {:?}", other.map(|_| "made")),
                }
            }
        }
        assert_eq!(rows(&s.w).await, before, "{least:?}");

        for label in [
            format!("{RULE}s:{}", s.a),
            format!("{RULE} :"),
            format!("{RULE}.x"),
        ] {
            let made = paying_out(PAYS, &[&label]);
            let made = s.w.wallet.create_action(made, Some(ORIGIN)).await;
            assert!(s.did(made).await.is_ok(), "{label}");
        }
    }
}

/// Of the change of an action over both payments, every payment below its proof
/// is to be named: with B mined, A alone is enough. A payment to the wallet
/// that spends a coin of another one stands on it too: its own coin asks for
/// its own name, and the change over it for both.
#[tokio::test]
async fn change_is_offered_once_every_payment_below_its_proof_under_it_is_named() {
    for least in [ReceivedTake::NodeCounted, ReceivedTake::CheckedProof] {
        let s = Scene::at(least, false).await;
        let both = [s.ids[4]];
        let is = s.offered(PAYS, Word::A, &both, &both).await;
        assert_eq!(is, Err(Did::NotNamed), "{least:?}");

        // A payment B stands on: A, by a coin of A that B is said to spend.
        let on_b = [s.ids[3]];
        let label = |txid: &str| format!("{RULE}:{txid}");
        let asked = |labels: Vec<String>, coin: [i64; 1]| {
            let s = &s;
            async move {
                let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
                let made = paying_out(PAYS, &labels);
                let made =
                    s.w.wallet
                        .create_action_offering(made, Some(ORIGIN), &coin, &coin);
                s.did(made.await).await
            }
        };
        let spent = |coin: [i64; 1]| Ok(coin.to_vec());
        assert_eq!(asked(vec![label(&s.b)], on_b).await, spent(on_b));
        sqlx::query(
            "INSERT INTO tx_inputs (source_txid, source_vout, txid, vin) VALUES (?, 0, ?, 7)",
        )
        .bind(&s.a)
        .bind(&s.b)
        .execute(s.w.store().writer())
        .await
        .unwrap();
        let of_b = [s.ids[1]];
        assert_eq!(asked(vec![label(&s.b)], of_b).await, spent(of_b));
        assert_eq!(asked(vec![label(&s.b)], on_b).await, Err(Did::NotNamed));
        let two = vec![label(&s.a), label(&s.b)];
        assert_eq!(asked(two, on_b).await, spent(on_b));

        // B mined: what stands on it asks for no name of it.
        sqlx::query("UPDATE transactions SET status = 'completed' WHERE txid = ?")
            .bind(&s.b)
            .execute(s.w.store().writer())
            .await
            .unwrap();
        assert_eq!(asked(vec![label(&s.a)], both).await, spent(both));
        assert_eq!(asked(vec![label(&s.b)], both).await, Err(Did::NotNamed));
    }
}

/// B held again, no node's word of it left: nothing on it is offered, named or
/// not, and what stands on A is offered to the action that names A as before.
#[tokio::test]
async fn beside_a_payment_no_node_holds_the_named_one_is_offered_and_it_is_not() {
    for least in SETTINGS {
        let s = Scene::at(least, false).await;
        for sql in [
            "DELETE FROM broadcast_seen WHERE txid = ?",
            "UPDATE transactions SET status = 'sending' WHERE txid = ?",
        ] {
            sqlx::query(sql)
                .bind(&s.b)
                .execute(s.w.store().writer())
                .await
                .unwrap();
        }
        for (coin, id) in COINS.into_iter().zip(&s.ids) {
            let on_a = matches!(coin, Coin::Of('A') | Coin::ChangeOn('A') | Coin::Proven);
            let counted = least != ReceivedTake::CheckedProof || coin != Coin::Of('A');
            let is = s.offered(PAYS, Word::AAndB, &[*id], &[]).await;
            let should = if on_a && counted {
                Ok(vec![*id])
            } else {
                Err(Did::NotOffered)
            };
            assert_eq!(is, should, "{least:?} {coin:?}");
        }
    }
}

impl Scene {
    async fn txid_and_vout(&self, id: i64) -> (String, i64) {
        sqlx::query_as("SELECT txid, vout FROM outputs WHERE output_id = ?")
            .bind(id)
            .fetch_one(self.w.store().pool())
            .await
            .unwrap()
    }

    /// What an action under `labels` does with each coin, by each road, and
    /// with the whole wallet to pick from.
    async fn answers(&self, labels: &[&str]) -> Vec<(String, Result<Vec<i64>, Did>)> {
        let mut answers = Vec::new();
        for (coin, &id) in COINS.into_iter().zip(&self.ids) {
            let offer = [id];
            for (road, must) in [("offered", &[][..]), ("must-spend", &offer)] {
                let args = paying_out(PAYS, labels);
                let wallet = &self.w.wallet;
                let made = wallet.create_action_offering(args, Some(ORIGIN), &offer, must);
                answers.push((format!("{coin:?} {road}"), self.did(made.await).await));
            }
        }
        for satoshis in [PAYS, 2 * COIN] {
            let made = paying_out(satoshis, labels);
            let made = self.w.wallet.create_action(made, Some(ORIGIN)).await;
            answers.push((format!("picks for {satoshis}"), self.did(made).await));
        }
        for (payment, txid) in [('A', &self.a), ('B', &self.b)] {
            let made = naming(txid, 3, PAYS, labels);
            let made = self.w.wallet.create_action(made, Some(ORIGIN)).await;
            let did = self.did(made).await.map(|_| vec![]);
            answers.push((format!("{:?} in inputs", Coin::Of(payment)), did));
        }
        answers
    }
}

/// The label names payments the wallet received. One that names an action of
/// the wallet's own, whose change is built on a payment the label does not
/// name, a proven payment, or a txid the store does not hold, opens nothing:
/// on every road the action is answered as one with no label.
#[tokio::test]
async fn a_label_that_names_no_waiting_payment_answers_as_no_label_does() {
    let mut cells = 0;
    for least in SETTINGS {
        let s = Scene::at(least, false).await;
        let change_on_b = s.ids[3];
        // The action whose change it is, and the one under that.
        let (own, vout) = s.txid_and_vout(change_on_b).await;
        let under: String = sqlx::query_scalar("SELECT source_txid FROM tx_inputs WHERE txid = ?")
            .bind(&own)
            .fetch_one(s.w.store().pool())
            .await
            .unwrap();
        assert!(![&s.a, &s.b].contains(&&under), "an action of the wallet");
        let (proven, _) = s.txid_and_vout(s.ids[5]).await;

        let unlabelled = s.answers(&[]).await;
        for (coin, id) in COINS.into_iter().zip(&s.ids) {
            let may = wanted(least, false, Word::None, coin);
            let is = |road: &str| {
                let name = format!("{coin:?} {road}");
                let found = unlabelled.iter().find(|(what, _)| *what == name);
                found.unwrap().1.clone()
            };
            let spent = |refusal| if may { Ok(vec![*id]) } else { Err(refusal) };
            assert_eq!(is("offered"), spent(Did::NotOffered), "{least:?} {coin:?}");
            assert_eq!(is("must-spend"), spent(Did::NotNamed), "{least:?} {coin:?}");
        }

        // Its change named in `inputs` is refused as managed change is, whatever
        // the label.
        let named_change = |labels: Vec<String>| {
            let (s, own) = (&s, &own);
            async move {
                let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
                let args = naming(own, vout, PAYS, &labels);
                let made = s.w.wallet.create_action(args, Some(ORIGIN)).await;
                made.expect_err("managed change in inputs").to_string()
            }
        };
        let refusal = named_change(vec![]).await;
        assert!(
            refusal.contains("inputs[0] parameter must be an unmanaged input"),
            "{refusal}"
        );

        for (what, txid) in [
            ("own action", own.clone()),
            ("own action under it", under),
            ("proven payment", proven),
            ("txid not held", "5a".repeat(32)),
        ] {
            let label = format!("{RULE}:{txid}");
            let answers = s.answers(&[&label]).await;
            assert_eq!(answers, unlabelled, "{least:?}, the label names the {what}");
            let is = named_change(vec![label]).await;
            assert_eq!(is, refusal, "{least:?}, the label names the {what}");
            cells += answers.len() + 1;
        }
    }
    assert_eq!(cells, 204);
}

impl Scene {
    /// Two payments a node holds that spend one coin: A, whose node's word stood
    /// first, is the one offered and B waits beside it, whichever came in first.
    async fn rivals(least: ReceivedTake, over_unproven: bool, a_first: bool) -> Self {
        let w = World::asking(&[NODE], &["unknown"], least).await;
        let parent = a_parent(0, over_unproven);
        let [a, b] = [(); 2].map(|()| paying_over(&w.root, &parent));
        let arriving = if a_first { [&a, &b] } else { [&b, &a] };
        for (args, txid) in arriving {
            let _ = w
                .wallet
                .internalize_action(args.clone(), Some(ORIGIN))
                .await;
            let seen = w.store().mark_transaction_seen_on_network_by(txid, "arc");
            seen.await.unwrap();
        }
        for (txid, at) in [(&a.1, "2026-01-01 00:00:00"), (&b.1, "2026-01-01 00:01:00")] {
            sqlx::query("UPDATE broadcast_seen SET seen_at = ? WHERE txid = ?")
                .bind(at)
                .bind(txid)
                .execute(w.store().writer())
                .await
                .unwrap();
        }
        let (a, b) = (a.1, b.1);
        let ids = vec![w.ids_of(&a).await[0], w.ids_of(&b).await[0]];
        Self { w, a, b, ids }
    }
}

/// The label is the word about a proof, not about a rival. Of two payments that
/// spend one coin, B waits beside A: an action that names B is given no coin of
/// B by any road, and where the rule for B is met it is refused for the rival;
/// one that names A is given A's as if B were not there; and so with the plain
/// label. The rule is asked first: an action it refuses hears of the rule.
#[tokio::test]
async fn a_label_that_names_a_payment_that_waits_beside_a_rival_opens_no_coin_of_it() {
    let mut wrong = Vec::new();
    let mut cells = 0;
    for least in SETTINGS {
        for (over_unproven, a_first) in [(false, true), (false, false), (true, true), (true, false)]
        {
            let s = Scene::rivals(least, over_unproven, a_first).await;
            let (of_a, of_b) = (s.w.ids_of(&s.a).await, s.w.ids_of(&s.b).await);
            let refused = if over_unproven {
                Did::PaymentHeld
            } else {
                Did::NotNamed
            };
            for word in [Word::None, Word::Whole, Word::A, Word::B, Word::AAndB] {
                let may = |payment| wanted(least, over_unproven, word, Coin::Of(payment));
                // The pick takes only what is counted.
                let picks = may('A') && least != ReceivedTake::CheckedProof;
                let picked = |ids: &[i64]| {
                    if picks {
                        Ok(ids.to_vec())
                    } else {
                        Err(Did::NotOffered)
                    }
                };
                let named = |payment, ids: &[i64]| match (may(payment), payment) {
                    (false, _) => Err(refused.clone()),
                    (true, 'A') => Ok(ids.to_vec()),
                    (true, _) => Err(Did::Withheld),
                };
                let labels = s.labels(word);
                let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
                let mut answers = s.answers(&labels).await;
                // Which of A's coins the whole wallet's pick takes is its own order.
                let (_, some) = answers.remove(4);
                // Every coin of both offered: no more than A's three are there.
                let all = [of_a.clone(), of_b.clone()].concat();
                let more = s.offered(3 * COIN, word, &all, &[]).await;
                answers.push(("offered both for more".to_string(), more));
                let should = [
                    ("Of('A') offered", picked(&of_a[..1])),
                    ("Of('A') must-spend", named('A', &of_a[..1])),
                    ("Of('B') offered", Err(Did::NotOffered)),
                    ("Of('B') must-spend", named('B', &[])),
                    ("picks for 2200", picked(&of_a)),
                    ("Of('A') in inputs", named('A', &[])),
                    ("Of('B') in inputs", named('B', &[])),
                    ("offered both for more", Err(Did::NotOffered)),
                ];
                let name = format!("{least:?} over_unproven={over_unproven} a_first={a_first}");
                println!("CELL {name} {word:?} picks for 500: {some:?}");
                let of_a_alone = match &some {
                    Ok(ids) => picks && !ids.is_empty() && ids.iter().all(|id| of_a.contains(id)),
                    Err(did) => !picks && *did == Did::NotOffered,
                };
                if !of_a_alone {
                    wrong.push(format!("{name} {word:?} picks for 500: {some:?}"));
                }
                assert_eq!(answers.len(), should.len());
                for ((what, is), (road, should)) in answers.into_iter().zip(should) {
                    assert_eq!(what, road);
                    println!("CELL {name} {word:?} {what}: {is:?}");
                    if is != should {
                        wrong.push(format!("{name} {word:?} {what}: {is:?}, not {should:?}"));
                    }
                }
                cells += 9;
            }
        }
    }
    println!("CELLS {cells}, {} wrong", wrong.len());
    assert_eq!(cells, 540);
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
}

/// The label is the word about a proof, not about a payment that failed. Where
/// the payment A was made on is `failed` in this wallet, an action is given no
/// coin of A by any road under any label: where the rule for A is met it is
/// refused by the failed payment, else by the rule, which is asked first. B's
/// coins, over a parent of their own, are given as the label says.
#[tokio::test]
async fn no_label_opens_a_coin_of_a_payment_that_stands_on_a_failed_one() {
    let mut cells = 0;
    for least in SETTINGS {
        let s = Scene::at(least, true).await;
        let store = s.w.store();
        let under: String = sqlx::query_scalar("SELECT source_txid FROM tx_inputs WHERE txid = ?")
            .bind(&s.a)
            .fetch_one(store.pool())
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             description, txid) SELECT user_id, 'failed', 'under A', 1, 0, 'ended', ? \
             FROM transactions LIMIT 1",
        )
        .bind(&under)
        .execute(store.writer())
        .await
        .unwrap();
        let failed = format!(
            "Failed ancestor: {under} is failed in this wallet; nothing built on it is \
             assembled or broadcast"
        );
        let (of_a, of_b) = (s.ids[0], s.ids[1]);
        for word in [Word::None, Word::Whole, Word::A, Word::B, Word::AAndB] {
            let labels = s.labels(word);
            let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
            let name = format!("{least:?} {word:?}");
            let before = rows(&s.w).await;
            // Must-spend, and named in `inputs` from its basket.
            let args = paying_out(PAYS, &labels);
            let wallet = &s.w.wallet;
            let only = [of_a];
            let must = wallet.create_action_offering(args, Some(ORIGIN), &only, &only);
            let must = must.await.map(|_| ());
            let named = naming(&s.a, 3, PAYS, &labels);
            let named = wallet.create_action(named, Some(ORIGIN)).await.map(|_| ());
            for (road, refused) in [("must-spend", must), ("in inputs", named)] {
                let said = refused.expect_err(&name).to_string();
                println!("CELL {name} {road}: {said}");
                if word.covers('A') {
                    assert_eq!(said, failed, "{name} {road}");
                } else {
                    assert!(said.starts_with("Payment held"), "{name} {road}: {said}");
                }
            }
            // The pick leaves it out, and pays from B where the label gives B.
            let alone = s.offered(PAYS, word, &[of_a], &[]).await;
            assert_eq!(alone, Err(Did::NotOffered), "{name}");
            assert_eq!(rows(&s.w).await, before, "{name}: a refusal writes nothing");
            let beside = s.offered(PAYS, word, &[of_a, of_b], &[]).await;
            let gives_b = word.covers('B') && least != ReceivedTake::CheckedProof;
            let should = if gives_b {
                Ok(vec![of_b])
            } else {
                Err(Did::NotOffered)
            };
            assert_eq!(beside, should, "{name}");
            cells += 4;
        }
    }
    assert_eq!(cells, 60);
}
