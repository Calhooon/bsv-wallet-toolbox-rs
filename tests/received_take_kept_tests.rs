//! THE STORE'S VALUE OF `WalletOptions::received_take` IS THE TRUTH (#1101): a
//! wallet built over a store with no value named leaves the store's as it is.
//! The second wallet is another process's, over the same file, while the first
//! is open; what the store holds, the payment's row and what a plain spend
//! through each wallet is offered are read before and after it.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;
#[path = "common/warnings.rs"]
mod warnings;

use std::path::Path;

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{
    ReceivedTake, StorageSqlx, Wallet, WalletOptions, WalletStorageProvider, WalletStorageWriter,
};
use common::{Payment, Post, World};
use roads::{Did, Road};
use warnings::Warnings;

const NODE: Post = Post::Takes(TakenBy::Node);
const FILE: &str = "RECEIVED_TAKE_FILE";
const KEY: &str = "RECEIVED_TAKE_KEY";
const PAID: &str = "RECEIVED_TAKE_PAID";
const SPENDS: &str = "RECEIVED_TAKE_SPENDS";

/// The stored value as its row holds it, and the status of the payment's.
type Kept = (Option<i64>, String);

/// How the store keeps `least`.
fn row_of(least: ReceivedTake) -> Option<i64> {
    match least {
        ReceivedTake::Node => None,
        ReceivedTake::CheckedProof => Some(1),
        ReceivedTake::NodeCounted => Some(2),
    }
}

async fn kept(w: &World) -> Kept {
    let value = sqlx::query_scalar("SELECT value FROM monitor_state WHERE key = 'received_take'")
        .fetch_optional(w.store().pool())
        .await
        .unwrap();
    let read = w.store().received_take().await.unwrap();
    assert_eq!(row_of(read), value, "the public read");
    (value, w.words().await.0)
}

/// A wallet at `least` over a new file, its payment held by a node and proven
/// by nothing.
async fn first(file: &Path, least: ReceivedTake) -> World {
    let root = PrivateKey::random();
    let paid = Payment::to(&root);
    let store = StorageSqlx::open(file.to_str().unwrap()).await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("received", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let w = World::over(store, root, paid, &[NODE], &["unknown"], least).await;
    w.presented().await;
    w
}

/// Another process opens the file of `w` and builds a wallet over it with the
/// default options; where `spends`, it then makes a plain payment. What that
/// did, as it is printed.
fn second(w: &World, file: &Path, spends: bool) -> String {
    let done = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["the_second_process", "--exact", "--nocapture"])
        .env(FILE, file)
        .env(KEY, w.root.to_hex())
        .env(PAID, &w.paid.txid)
        .env(SPENDS, if spends { "1" } else { "0" })
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&done.stdout).into_owned();
    let errors = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "{said}\n{errors}");
    let did = said.split("SECOND ").nth(1).expect("the worker ran");
    did.lines().next().unwrap().to_string()
}

/// The second process's part; nothing where no test started it.
#[tokio::test]
async fn the_second_process() {
    let Ok(file) = std::env::var(FILE) else {
        return;
    };
    let root = PrivateKey::from_hex(&std::env::var(KEY).unwrap()).unwrap();
    let store = StorageSqlx::open(&file).await.unwrap();
    store.make_available().await.unwrap();
    let services = MockWalletServices::builder().build();
    let options = WalletOptions::default();
    let wallet = Wallet::with_options(Some(root.clone()), store, services, options);
    let wallet = wallet.await.unwrap();
    let paid = Payment {
        txid: std::env::var(PAID).unwrap(),
        ..Payment::to(&root)
    };
    let w = World { root, wallet, paid };
    if std::env::var(SPENDS).unwrap() == "1" {
        println!("SECOND {:?}", w.does(Road::Pick, &[]).await);
    } else {
        println!("SECOND built");
    }
    w.store().close().await;
}

/// A wallet given no value leaves each of the three as it found it, promotes
/// no payment, and neither it nor the first is offered a coin the store's
/// value holds back. Nor does the payment move once the first names its value
/// again.
#[tokio::test]
async fn a_wallet_given_no_value_leaves_the_stores_as_it_is() {
    let mut wrong = Vec::new();
    for (least, status, offered) in [
        (ReceivedTake::CheckedProof, "sending", Did::NotOffered),
        (ReceivedTake::NodeCounted, "unproven", Did::NotOffered),
        (
            ReceivedTake::Node,
            "unproven",
            Did::Spent { labelled: true },
        ),
    ] {
        for second_spends in [false, true] {
            let folder = tempfile::tempdir().unwrap();
            let file = folder.path().join("wallet.db");
            let w = first(&file, least).await;
            let mut is = Vec::new();
            is.push(format!("before {:?}", kept(&w).await));
            if least != ReceivedTake::Node {
                let did = w.does(Road::Pick, &[]).await;
                is.push(format!("first, before: {did:?}"));
            }
            let did = second(&w, &file, second_spends);
            is.push(format!("after {:?}", kept(&w).await));
            if second_spends {
                is.push(format!("second: {did}"));
            } else {
                is.push(format!("first: {:?}", w.does(Road::Pick, &[]).await));
            }
            w.store().set_received_take(least).await.unwrap();
            is.push(format!("named again {:?}", kept(&w).await));

            let holds = (row_of(least), status.to_string());
            let mut should = vec![format!("before {holds:?}")];
            if least != ReceivedTake::Node {
                should.push(format!("first, before: {offered:?}"));
            }
            should.push(format!("after {holds:?}"));
            let who = if second_spends { "second" } else { "first" };
            should.push(format!("{who}: {offered:?}"));
            should.push(format!("named again {holds:?}"));
            println!("RUN {least:?}: {is:#?}");
            if is != should {
                wrong.push(format!("{least:?}: {is:#?}, not {should:#?}"));
            }
            w.store().close().await;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A store no wallet named a value to: a wallet given none writes none, and
/// the store reads the default.
#[tokio::test]
async fn a_store_never_given_a_value_reads_the_default() {
    let root = PrivateKey::random();
    let store = StorageSqlx::in_memory().await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("received", &identity).await.unwrap();
    store.make_available().await.unwrap();
    assert_eq!(WalletOptions::default().received_take, None);
    let (warnings, _guard) = Warnings::heard();
    let services = MockWalletServices::builder().build();
    let wallet = Wallet::new(Some(root), store, services).await.unwrap();
    let read = wallet.storage().received_take().await.unwrap();
    assert_eq!(read, ReceivedTake::Node);
    let rows = "SELECT COUNT(*) FROM monitor_state WHERE key = 'received_take'";
    let rows: i64 = sqlx::query_scalar(rows)
        .fetch_one(wallet.storage().pool())
        .await
        .unwrap();
    assert_eq!(rows, 0);
    assert_eq!(warnings.with("received_take_changed"), [""; 0]);
}

/// A value a host names is written, from each of the three to each, and said
/// once with what stood before; the same value named again says nothing, and
/// a wallet given none says nothing.
#[tokio::test]
async fn a_value_named_is_written_and_a_change_is_said_once() {
    const ALL: [ReceivedTake; 3] = [
        ReceivedTake::Node,
        ReceivedTake::NodeCounted,
        ReceivedTake::CheckedProof,
    ];
    for old in ALL {
        for new in ALL {
            let w = World::asking(&[NODE], &["unknown"], old).await;
            let (warnings, _guard) = Warnings::heard();
            for (named, reads, says) in [
                (None, old, false),
                (Some(new), new, old != new),
                (Some(new), new, false),
                (None, new, false),
            ] {
                let options = WalletOptions {
                    received_take: named,
                    ..Default::default()
                };
                let services = MockWalletServices::builder().build();
                let (root, store) = (Some(w.root.clone()), w.store().clone());
                Wallet::with_options(root, store, services, options)
                    .await
                    .unwrap();
                let name = format!("{old:?}, then {named:?}");
                assert_eq!(w.store().received_take().await.unwrap(), reads, "{name}");
                let said = warnings.with("received_take_changed");
                assert_eq!(said.len(), usize::from(says), "{name}: {said:?}");
                if says {
                    assert!(
                        said[0].contains(&format!("old={old:?} new={new:?} ")),
                        "{said:?}"
                    );
                }
            }
        }
    }
}
