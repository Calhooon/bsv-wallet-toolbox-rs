//! THE READ TELLS THE TRUTH: what `received_standing` and `received_payments`
//! say of a received coin, beside what an action that reaches for it is given.
//! Every setting, by every scene a payment can stand in, by every road to its
//! coin, with the label and without: the read says "offered" where the coin is
//! spent, and "waits", with the reason, where it is refused. Real SQLite, a
//! mock broadcaster; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;
#[path = "common/received_scenes.rs"]
mod scenes;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{AbortActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ReceivedPayment, ReceivedState, ReceivedTake, ReceivedWait, ReceivedWord,
    WalletStorageManager, WalletStorageReader,
};
use common::{
    args, derived_key, p2pkh_bytes, payment, proven_beef_paying, spend_beef_apart, World, ORIGIN,
    RULE, WORTH,
};
use roads::{insertion, naming, over_an_unproven_parent, Did, Road, OUT, ROADS};
use scenes::{Word, NODE};

/// Where the payment stands, and how it came to.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Scene {
    /// Over proven parents, on this word.
    Proven(Word),
    /// Over a parent with no proof, a node holding it.
    OverUnproven,
    /// The same, and no node's word.
    OverUnprovenHeld,
    /// Over proven parents, with no record of it.
    ArrivalNotKnown,
    /// The same, the record there and saying nothing.
    ArrivalNotSaid,
    /// Another transaction's checked proof has beaten it.
    Beaten,
    /// Its proof, checked by nobody, taken away, and no node's word.
    HeldAgain,
    /// It spends a coin of another received payment, which no node holds.
    OnAHeldOne,
    /// Mined, by a proof nobody checked here, as a sync leaves it.
    MinedUnchecked,
}

const SCENES: [Scene; 13] = [
    Scene::Proven(Word::Nobody),
    Scene::Proven(Word::Broadcaster),
    Scene::Proven(Word::Node),
    Scene::Proven(Word::BlockGone),
    Scene::Proven(Word::Proof),
    Scene::OverUnproven,
    Scene::OverUnprovenHeld,
    Scene::ArrivalNotKnown,
    Scene::ArrivalNotSaid,
    Scene::Beaten,
    Scene::HeldAgain,
    Scene::OnAHeldOne,
    Scene::MinedUnchecked,
];

impl Scene {
    async fn world(self, least: ReceivedTake, kept: bool) -> World {
        match self {
            Self::Proven(word) => World::standing_on(least, word, kept).await,
            Self::OverUnproven | Self::OverUnprovenHeld => {
                let mut w = World::asking(&[scenes::BYTES], &["unknown"], least).await;
                let (mut paid, txid) = over_an_unproven_parent(&w.root);
                if kept {
                    paid.outputs = vec![insertion()];
                }
                let _ = w.wallet.internalize_action(paid, Some(ORIGIN)).await;
                w.paid.txid = txid;
                if self == Self::OverUnproven {
                    w.push().await;
                }
                w
            }
            Self::ArrivalNotKnown | Self::ArrivalNotSaid => {
                let w = World::standing_on(least, Word::Node, kept).await;
                w.run(if self == Self::ArrivalNotKnown {
                    "DELETE FROM action_records"
                } else {
                    "UPDATE action_records SET over_unproven = NULL"
                })
                .await;
                w
            }
            Self::Beaten => {
                let mut w = World::asking(&[NODE], &["unknown"], least).await;
                if kept {
                    w.paid.unmined.outputs = vec![insertion()];
                }
                let rival = w.with_a_rival().await;
                w.presented().await;
                w.proves(&rival).await;
                w
            }
            Self::HeldAgain | Self::MinedUnchecked => {
                let w = World::standing_on(least, Word::Proof, kept).await;
                w.run("DELETE FROM proof_root_checks").await;
                w.run("DELETE FROM broadcast_seen").await;
                if self == Self::HeldAgain {
                    let taken = w.store().demote_stale_proof(&w.paid.txid).await;
                    assert!(taken.unwrap());
                }
                w
            }
            Self::OnAHeldOne => {
                let w = World::standing_on(least, Word::Node, kept).await;
                let sender = PrivateKey::random().public_key();
                let key = derived_key(&w.root, &sender, "cHJlZml4", "c3VmZml4");
                let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
                let (beef, under) = spend_beef_apart(5, lock);
                let under_it = args(beef, payment(&sender, "cHJlZml4", "c3VmZml4"));
                let held = w.wallet.internalize_action(under_it, Some(ORIGIN));
                let _ = held.await;
                // The mock broadcaster says a node took it: that word goes.
                for sql in [
                    "DELETE FROM broadcast_seen WHERE txid = ?",
                    "UPDATE transactions SET status = 'sending' WHERE txid = ?",
                    // Its coin is the other's, so the wallet's pick has one.
                    "UPDATE outputs SET spendable = 0 WHERE txid = ?",
                ] {
                    sqlx::query(sql)
                        .bind(&under)
                        .execute(w.store().writer())
                        .await
                        .unwrap();
                }
                sqlx::query(
                    "INSERT INTO tx_inputs (source_txid, source_vout, txid, vin) \
                     SELECT txid, vout, ?, 7 FROM outputs WHERE txid = ?",
                )
                .bind(&w.paid.txid)
                .bind(&under)
                .execute(w.store().writer())
                .await
                .unwrap();
                w
            }
        }
    }

    /// Why an action that names the rule, or none, is not given the coin,
    /// whatever the setting.
    fn waits(self, named: bool) -> Option<ReceivedWait> {
        match self {
            Self::OverUnprovenHeld if named => Some(ReceivedWait::NoNode),
            Self::OverUnproven | Self::ArrivalNotKnown | Self::ArrivalNotSaid if named => None,
            Self::Proven(word) if word < Word::Node => Some(ReceivedWait::NoNode),
            Self::Proven(_) | Self::MinedUnchecked => None,
            Self::OverUnproven | Self::OverUnprovenHeld => Some(ReceivedWait::OverUnproven),
            Self::ArrivalNotKnown | Self::ArrivalNotSaid => Some(ReceivedWait::ArrivalNotKnown),
            Self::Beaten => Some(ReceivedWait::Beaten),
            Self::HeldAgain => Some(ReceivedWait::NoNode),
            Self::OnAHeldOne => Some(ReceivedWait::BuiltOnLost),
        }
    }

    fn is_mined(self) -> bool {
        matches!(self, Self::Proven(Word::Proof) | Self::MinedUnchecked)
    }

    /// The least word an action spends the coin from.
    fn from(self, by_a_nodes_word: bool, named: bool) -> ReceivedWord {
        match self {
            // Any coin, on the word it stands on: none was heard.
            Self::MinedUnchecked => ReceivedWord::NoBroadcaster,
            Self::Proven(_) | Self::HeldAgain if by_a_nodes_word => ReceivedWord::Node,
            // However it arrived, for an action that names the rule alone.
            Self::OverUnproven
            | Self::OverUnprovenHeld
            | Self::ArrivalNotKnown
            | Self::ArrivalNotSaid
                if named =>
            {
                ReceivedWord::Node
            }
            _ => ReceivedWord::CheckedProof,
        }
    }

    fn worth(self) -> u64 {
        match self {
            Self::OverUnproven | Self::OverUnprovenHeld => 4_000,
            // The mined one has the coin.
            Self::Beaten => 0,
            _ => WORTH,
        }
    }
}

/// The refusal an action that names the coin meets, for each reason.
fn refusal(why: ReceivedWait) -> Did {
    match why {
        ReceivedWait::Setting => Did::NotNamed,
        ReceivedWait::BuiltOnLost => Did::NoGround,
        ReceivedWait::Withheld => Did::Withheld,
        _ => Did::PaymentHeld,
    }
}

/// Every cell of `least`: 13 scenes by 5 roads by the label or none.
async fn the_read_beside_the_doors(least: ReceivedTake) {
    let mut differ = Vec::new();
    let mut cells = 0;
    for scene in SCENES {
        for road in ROADS {
            for labels in [&[][..], &[RULE]] {
                let w = scene.world(least, road == Road::Inputs).await;
                let name = format!("{least:?} {scene:?} {road:?} named={}", !labels.is_empty());
                let standing = w.standing().await;
                let auth = w.auth().await;
                let all = w.store().received_payments(&auth).await.unwrap();
                let listed: Vec<&ReceivedPayment> =
                    all.iter().filter(|p| p.txid == w.paid.txid).collect();
                assert_eq!(listed.len(), 1, "{name}");
                assert_eq!(listed[0].standing, standing, "{name}");
                assert_eq!(listed[0].satoshis, scene.worth(), "{name}");

                // The allocator's signature names no rule.
                let named = !labels.is_empty() && road != Road::Allocator;
                let spend = if named {
                    standing.named
                } else {
                    standing.plain
                };
                let says = if road.picks() {
                    standing.pick_waits(named)
                } else {
                    spend.waits
                };
                let did = w.does(road, labels).await;
                let is_true = match (&did, says) {
                    (Did::Spent { .. }, None) => true,
                    (Did::NotOffered, Some(_)) => road.picks(),
                    (did, Some(why)) => *did == refusal(why),
                    (_, None) => false,
                };

                // Beside the doors: the reason and the word, by the scene.
                let by_a_nodes_word = named || least == ReceivedTake::Node;
                let mut why = scene.waits(named);
                if why.is_none() && !scene.is_mined() {
                    if !by_a_nodes_word {
                        why = Some(ReceivedWait::Setting);
                    } else if road.picks() && least == ReceivedTake::CheckedProof {
                        why = Some(ReceivedWait::NotCounted);
                    }
                }
                let from = scene.from(by_a_nodes_word, named);
                let by_the_word = standing.word >= spend.from;
                println!(
                    "CELL {name}: the read {says:?} from {:?}, the door {did:?}",
                    spend.from
                );
                if !is_true
                    || says != why
                    || spend.from != from
                    || by_the_word != spend.waits.is_none()
                {
                    differ.push(format!(
                        "{name}: the read {says:?} {standing:?}, the door {did:?}; not {why:?} {from:?}"
                    ));
                }
                cells += 1;
            }
        }
    }
    println!("CELLS {least:?}: {cells} compared, {} differ", differ.len());
    assert_eq!(cells, 130);
    assert!(differ.is_empty(), "{differ:#?}");
}

#[tokio::test]
async fn the_read_tells_the_truth_where_a_payment_is_spent_on_a_nodes_word() {
    the_read_beside_the_doors(ReceivedTake::Node).await;
}

#[tokio::test]
async fn the_read_tells_the_truth_where_a_payment_is_counted_ahead_of_its_proof() {
    the_read_beside_the_doors(ReceivedTake::NodeCounted).await;
}

#[tokio::test]
async fn the_read_tells_the_truth_where_a_payment_waits_for_its_proof() {
    the_read_beside_the_doors(ReceivedTake::CheckedProof).await;
}

/// A coin kept in a basket, which anyone may spend, taken by an action of the
/// wallet, not sent, and by a payment to the wallet that a node holds, its own
/// coin `kept` in a basket too. Answers the wallet and the action's reference.
async fn beside_an_own_action(least: ReceivedTake, kept: bool) -> (World, String) {
    let mut w = World::asking(&[NODE], &["unknown"], least).await;
    let anyone = LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap();
    let (mined, coin) = proven_beef_paying(anyone);
    let brought = w
        .wallet
        .internalize_action(args(mined.clone(), insertion()), Some(ORIGIN));
    assert!(brought.await.unwrap().accepted);

    let mut own = naming(&coin, 0, OUT, &[]);
    let input = &mut own.inputs.as_mut().unwrap()[0];
    input.unlocking_script = Some(vec![0]);
    input.unlocking_script_length = None;
    let own = w.wallet.create_action(own, Some(ORIGIN)).await.unwrap();
    let own = own.txid.unwrap().to_string();
    let reference = sqlx::query_scalar("SELECT reference FROM transactions WHERE txid = ?")
        .bind(own)
        .fetch_one(w.store().pool())
        .await
        .unwrap();

    let sender = PrivateKey::random().public_key();
    let key = derived_key(&w.root, &sender, "cHJlZml4", "c3VmZml4");
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(&coin).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_000),
        locking_script: LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap(),
        change: false,
    });
    w.paid.txid = tx.id();
    let mut beef = Beef::from_binary(&mined).unwrap();
    beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    let id = bsv_rs::Txid::from_hex(&tx.id()).unwrap();
    let output = if kept {
        insertion()
    } else {
        payment(&sender, "cHJlZml4", "c3VmZml4")
    };
    let paid = args(beef.to_binary_atomic(id).unwrap(), output);
    let _ = w.wallet.internalize_action(paid, Some(ORIGIN)).await;
    w.push().await;
    (w, reference)
}

/// A payment whose change the store holds back, an action of the wallet
/// spending the coin that it spends: the read says so, to an action that names
/// the rule and to one that names none, and no road the wallet picks by reaches
/// its coin; one kept in a basket that a call names is spent as any other. The
/// action over, the payment is read and offered as any other.
#[tokio::test]
async fn a_payment_whose_change_is_held_back_beside_an_own_action_says_why() {
    let mut cells = 0;
    for least in [
        ReceivedTake::Node,
        ReceivedTake::NodeCounted,
        ReceivedTake::CheckedProof,
    ] {
        for road in [Road::Pick, Road::MustSpend, Road::Allocator, Road::Inputs] {
            for labels in [&[][..], &[RULE]] {
                let kept = road == Road::Inputs;
                let named = !labels.is_empty() && road != Road::Allocator;
                let name = format!("{least:?} {road:?} named={named}");
                let (w, reference) = beside_an_own_action(least, kept).await;
                let auth = w.auth().await;
                let read = || async {
                    let standing = w.standing().await;
                    let all = w.store().received_payments(&auth).await.unwrap();
                    let this = all.iter().find(|p| p.txid == w.paid.txid).unwrap();
                    assert_eq!(this.standing, standing, "{name}");
                    let why = if road.picks() {
                        standing.pick_waits(named)
                    } else if named {
                        standing.named.waits
                    } else {
                        standing.plain.waits
                    };
                    (this.satoshis, why, standing)
                };
                let spent_on_a_nodes_word = named || least == ReceivedTake::Node;
                let mut free = (!spent_on_a_nodes_word).then_some(ReceivedWait::Setting);
                if free.is_none() && road.picks() && least == ReceivedTake::CheckedProof {
                    free = Some(ReceivedWait::NotCounted);
                }
                let (satoshis, why, standing) = read().await;
                assert_eq!(standing.word, ReceivedWord::Node, "{name}");
                let held_back = Some(ReceivedWait::Withheld);
                assert_eq!((satoshis, why), (0, held_back), "{name}");
                for spend in [standing.plain, standing.named] {
                    assert_eq!(spend.waits, held_back, "{name}");
                    assert_eq!(spend.from, ReceivedWord::CheckedProof, "{name}");
                }
                let did = w.does(road, labels).await;
                if kept && free.is_none() {
                    // A coin named is not refused for it (#1128).
                    assert!(matches!(did, Did::Spent { .. }), "{name}: {did:?}");
                    cells += 1;
                    continue;
                }
                // The setting is asked ahead of it, in the refusal's words.
                let refused = match free {
                    _ if road.picks() => Did::NotOffered,
                    Some(setting) => refusal(setting),
                    None => Did::Withheld,
                };
                assert_eq!(did, refused, "{name}");
                let over = AbortActionArgs { reference };
                let over = w.wallet.abort_action(over, Some(ORIGIN)).await;
                assert!(over.unwrap().aborted, "{name}");
                let (satoshis, why, _) = read().await;
                assert_eq!((satoshis, why), (4_000, free), "{name}");
                let did = w.does(road, labels).await;
                match free {
                    None => assert!(matches!(did, Did::Spent { .. }), "{name}: {did:?}"),
                    Some(_) if road.picks() => assert_eq!(did, Did::NotOffered, "{name}"),
                    Some(why) => assert_eq!(did, refusal(why), "{name}"),
                }
                cells += 1;
            }
        }
    }
    assert_eq!(cells, 24);
}

/// Every payment that stands, the oldest first: one that ended and the
/// wallet's own are not among them, and one whose coin is spent is, with no
/// amount. A manager answers for its active store.
#[tokio::test]
async fn every_received_payment_that_stands_is_answered_in_one_call() {
    let w = World::new(&[NODE], &["unknown"]).await;
    let auth = w.auth().await;
    let read = || async { w.store().received_payments(&auth).await.unwrap() };
    assert_eq!(read().await, vec![]);

    w.presented().await;
    let (second, waits) = over_an_unproven_parent(&w.root);
    let _ = w.wallet.internalize_action(second, Some(ORIGIN)).await;
    let all = read().await;
    let said: Vec<_> = all.iter().map(|p| (p.txid.as_str(), p.satoshis)).collect();
    assert_eq!(said, [(w.paid.txid.as_str(), WORTH), (&waits, 4_000)]);
    assert_eq!(all[0].standing.plain.waits, None);
    let why = all[1].standing.plain.waits.unwrap();
    assert_eq!(why, ReceivedWait::OverUnproven);
    assert_eq!(
        why.said(),
        "it arrived over a transaction with no proof, so it waits for its own proof"
    );

    let store = Arc::new(w.store().clone());
    let manager = WalletStorageManager::new(auth.identity_key.clone(), Some(store), None);
    manager.make_available().await.unwrap();
    assert_eq!(manager.received_payments(&auth).await.unwrap(), all);

    // The first is spent, by an action of the wallet's own.
    let spent = w.does(Road::Pick, &[]).await;
    assert_eq!(spent, Did::Spent { labelled: true });
    let now = read().await;
    assert_eq!((now.len(), now[0].satoshis), (2, 0));

    w.run("UPDATE transactions SET status = 'failed' WHERE is_outgoing = 0")
        .await;
    assert_eq!(read().await, vec![]);
    let ended = w.standing().await;
    assert_eq!(ended.state, ReceivedState::Ended);
    for named in [false, true] {
        assert_eq!(ended.pick_waits(named), Some(ReceivedWait::Ended));
    }
}

/// A remote store refuses it as it refuses `received_standing`: nothing sent.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_remote_store_refuses_the_call() {
    use bsv_wallet_toolbox_rs::{AuthId, StorageClient};
    let wallet = bsv_rs::wallet::ProtoWallet::new(None);
    let client = StorageClient::new_unauthenticated(wallet, "http://127.0.0.1:9");
    let auth = AuthId::new("02aa");
    let all = client.received_payments(&auth).await.unwrap_err();
    let one = client.received_standing(&auth, "aa").await.unwrap_err();
    assert_eq!(all.to_string(), one.to_string());
}
