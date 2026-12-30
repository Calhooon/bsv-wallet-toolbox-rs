//! The roads by which an action reaches a coin, what it did, and an action by
//! each: beside `received_word.rs`, whose [`World`] it extends. Included next
//! to it, as `common` and `roads`.

#![allow(dead_code)]

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, CreateActionInput, InternalizeActionArgs, InternalizeOutput,
    Outpoint, WalletInterface,
};
use bsv_wallet_toolbox_rs::MonitorStorage;

use crate::common::{
    args, beef_paying_parts, derived_key, p2pkh_bytes, paying_out, payment, World, ORIGIN, RULE,
};

/// What an action pays beside the fee.
pub const OUT: u64 = 1_000;
/// The basket a coin is kept in to be named among an action's inputs.
pub const KEPT: &str = "kept";
/// How the action reaches for the coin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Road {
    Pick,
    MustSpend,
    /// The coin is kept in a basket of its own and named in `inputs`.
    Inputs,
    /// The coin is of the default basket, not managed change, and named so.
    InputsDefault,
    /// The store's public allocator, whose signature names no rule: the
    /// transaction it is asked for carries the label where the action has it.
    Allocator,
}

pub const ROADS: [Road; 5] = [
    Road::Pick,
    Road::MustSpend,
    Road::Inputs,
    Road::InputsDefault,
    Road::Allocator,
];

impl Road {
    /// Nobody names the coin: it is offered or it is not.
    pub fn picks(self) -> bool {
        matches!(self, Self::Pick | Self::Allocator)
    }
}

/// What the labels of an action say of the received rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Named {
    Nothing,
    /// `underReceivedRule`.
    Whole,
    /// `underReceivedRule:<txid>`, of the payment itself.
    ThisPayment,
    /// The same, of another payment.
    Another,
}

pub const NAMED: [Named; 4] = [
    Named::Nothing,
    Named::Whole,
    Named::ThisPayment,
    Named::Another,
];

impl Named {
    /// Does the word cover the payment?
    pub fn covers(self) -> bool {
        matches!(self, Self::Whole | Self::ThisPayment)
    }

    /// The labels that say it, the payment being `txid`.
    pub fn labels(self, txid: &str) -> Vec<String> {
        match self {
            Self::Nothing => vec![],
            Self::Whole => vec![RULE.to_string()],
            Self::ThisPayment => vec![format!("{RULE}:{txid}")],
            Self::Another => vec![format!("{RULE}:{}", "5a".repeat(32))],
        }
    }
}

/// What an action did.
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Did {
    /// Spent the coin; whether it carries the rule's label then.
    Spent { labelled: bool },
    /// The coins offered do not cover it.
    NotOffered,
    /// No node holds the payment.
    PaymentHeld,
    /// The action does not name the rule.
    NotNamed,
    /// The coin is built on a received payment that is lost, or held.
    NoGround,
    /// The coin is change the store withholds.
    Withheld,
}

/// A payment to `root` whose bundle carries its parent with no proof.
pub fn over_an_unproven_parent(root: &PrivateKey) -> (InternalizeActionArgs, String) {
    let anyone = LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap();
    let parent = beef_paying_parts(anyone);
    let sender = PrivateKey::random().public_key();
    let key = derived_key(root, &sender, "cHJlZml4", "c3VmZml4");
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(&parent.txid).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_000),
        locking_script: LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap(),
        change: false,
    });
    let txid = tx.id();
    let mut beef = Beef::from_binary(&parent.beef).unwrap();
    beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    let beef = beef
        .to_binary_atomic(bsv_rs::Txid::from_hex(&txid).unwrap())
        .unwrap();
    (args(beef, payment(&sender, "cHJlZml4", "c3VmZml4")), txid)
}

pub fn insertion() -> InternalizeOutput {
    InternalizeOutput {
        output_index: 0,
        protocol: "basket insertion".to_string(),
        payment_remittance: None,
        insertion_remittance: Some(BasketInsertion {
            basket: KEPT.to_string(),
            custom_instructions: None,
            tags: None,
        }),
    }
}

/// An action of `satoshis` that names `txid`.`vout` among its inputs.
pub fn naming(txid: &str, vout: i64, satoshis: u64, labels: &[&str]) -> CreateActionArgs {
    let mut args = paying_out(satoshis, labels);
    args.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint::from_string(&format!("{txid}.{vout}")).unwrap(),
        input_description: "the kept coin".to_string(),
        unlocking_script: None,
        unlocking_script_length: Some(107),
        sequence_number: None,
    }]);
    args
}

impl World {
    /// The coin of `txid` that `road` goes to, its id and its index: managed
    /// change, or one that is not where the road names it among the inputs.
    pub async fn coin_of(&self, txid: &str, road: Road) -> (i64, i64) {
        sqlx::query_as(
            "SELECT output_id, vout FROM outputs WHERE txid = ? AND change = ? \
             ORDER BY vout LIMIT 1",
        )
        .bind(txid)
        .bind(!matches!(road, Road::Inputs | Road::InputsDefault))
        .fetch_one(self.store().pool())
        .await
        .unwrap()
    }

    /// The last action made: the coins it spends by their transactions, and
    /// whether it carries the rule's label.
    pub async fn last_action(&self) -> (Vec<String>, bool) {
        let id: i64 = sqlx::query_scalar("SELECT MAX(transaction_id) FROM transactions")
            .fetch_one(self.store().pool())
            .await
            .unwrap();
        let mut spends: Vec<String> =
            sqlx::query_scalar("SELECT txid FROM outputs WHERE spent_by = ?")
                .bind(id)
                .fetch_all(self.store().pool())
                .await
                .unwrap();
        spends.sort();
        let labelled = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM tx_labels_map m \
             JOIN tx_labels l ON l.tx_label_id = m.tx_label_id \
             WHERE m.transaction_id = ? AND l.label = 'underreceivedrule')",
        )
        .bind(id)
        .fetch_one(self.store().pool())
        .await
        .unwrap();
        (spends, labelled)
    }

    pub async fn run(&self, sql: &'static str) {
        let done = sqlx::query(sql).execute(self.store().writer()).await;
        done.unwrap();
    }

    pub async fn push(&self) {
        let word = self
            .store()
            .mark_transaction_seen_on_network_by(&self.paid.txid, "arc");
        word.await.unwrap();
    }

    /// The public allocator asked for a coin of [`OUT`], and its count.
    pub async fn allocates(&self, labels: &[&str]) -> Did {
        let user = self.auth().await.user_id.unwrap();
        let spender: i64 = sqlx::query_scalar(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, created_at, updated_at) \
             VALUES (?, 'unsigned', 'spender-' || hex(randomblob(8)), 1, 0, 1, 0, 'a spender', \
             CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) RETURNING transaction_id",
        )
        .bind(user)
        .fetch_one(self.store().writer())
        .await
        .unwrap();
        for label in labels {
            sqlx::query(
                "INSERT INTO tx_labels (user_id, label, created_at, updated_at) \
                 VALUES (?, lower(?), CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(user)
            .bind(label)
            .execute(self.store().writer())
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO tx_labels_map (transaction_id, tx_label_id, created_at, updated_at) \
                 SELECT ?, tx_label_id, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP \
                 FROM tx_labels WHERE label = lower(?)",
            )
            .bind(spender)
            .bind(label)
            .execute(self.store().writer())
            .await
            .unwrap();
        }
        let store = self.store();
        let basket = store.find_or_create_default_basket(user).await.unwrap();
        let count = store.count_change_inputs(user, basket.basket_id, false);
        let count = count.await.unwrap();
        let coin = store.allocate_change_input(user, basket.basket_id, OUT as i64, false, spender);
        let coin = coin.await.unwrap();
        assert_eq!(count > 0, coin.is_some(), "the count beside the coin");
        match coin {
            Some(coin) => {
                assert_eq!(coin.txid, self.paid.txid);
                let (_, labelled) = self.last_action().await;
                Did::Spent { labelled }
            }
            None => Did::NotOffered,
        }
    }

    /// [`Self::does`], the action naming the rule so for [`World::paid`].
    pub async fn does_naming(&self, road: Road, named: Named) -> Did {
        let labels = named.labels(&self.paid.txid);
        let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
        self.does(road, &labels).await
    }

    pub async fn does(&self, road: Road, labels: &[&str]) -> Did {
        let txid = &self.paid.txid;
        let made = match road {
            Road::Allocator => return self.allocates(labels).await,
            Road::InputsDefault => {
                // Managed change is refused in `inputs` whatever its word.
                self.run("UPDATE outputs SET change = 0").await;
                let (_, vout) = self.coin_of(txid, road).await;
                let args = naming(txid, vout, OUT, labels);
                self.wallet.create_action(args, Some(ORIGIN)).await
            }
            Road::Pick => {
                let args = paying_out(OUT, labels);
                self.wallet.create_action(args, Some(ORIGIN)).await
            }
            Road::MustSpend => {
                let coin = [self.coin_of(txid, road).await.0];
                let args = paying_out(OUT, labels);
                self.wallet
                    .create_action_offering(args, Some(ORIGIN), &coin, &coin)
                    .await
            }
            Road::Inputs => {
                let (_, vout) = self.coin_of(txid, road).await;
                let args = naming(txid, vout, OUT, labels);
                self.wallet.create_action(args, Some(ORIGIN)).await
            }
        };
        match made.map_err(|e| e.to_string()) {
            Ok(_) => {
                let (spends, labelled) = self.last_action().await;
                // The named coin and the change of the same action may both be.
                assert!(!spends.is_empty() && spends.iter().all(|s| s == txid));
                Did::Spent { labelled }
            }
            Err(e) if e.starts_with("Insufficient funds") => Did::NotOffered,
            Err(e) if e.starts_with("Payment held") => Did::PaymentHeld,
            Err(e) if e.ends_with("the action does not name underReceivedRule") => Did::NotNamed,
            Err(e) if e.ends_with("the action names underReceivedRule for other payments") => {
                Did::NotNamed
            }
            Err(e) if e.ends_with("that the proof of another transaction has beaten") => {
                Did::NoGround
            }
            Err(e) if e.contains("another action of the wallet spends an input") => Did::Withheld,
            Err(e) => panic!("{e}"),
        }
    }
}
