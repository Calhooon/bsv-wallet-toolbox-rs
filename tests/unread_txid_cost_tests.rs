//! WHAT THE CARE FOR A ROW WHOSE `txid` IS STORED AS BYTES COSTS A STORE THAT
//! HOLDS NONE (#1116): no statement. Every statement of the process is counted,
//! so this file holds one test alone.
#![cfg(feature = "sqlite")]

#[path = "common/coins_back.rs"]
mod coins_back;
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter,
};
use coins_back::{Made, Scene};
use ended_parent::*;
use standing::*;

/// The statements sqlx ran, on whichever thread.
struct Statements(Arc<AtomicUsize>);

impl tracing::Subscriber for Statements {
    fn enabled(&self, of: &tracing::Metadata<'_>) -> bool {
        of.target() == "sqlx::query"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, SeqCst);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// The statements of the first opening by this version and of a later one, of
/// an action that picks its coin, of its abort, and of the proof that ends a
/// payment and gives its other coin back.
#[tokio::test]
async fn a_store_with_no_such_row_runs_no_more_statements() {
    let ran = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::set_global_default(Statements(ran.clone())).unwrap();
    let mut counts = Vec::new();
    let mut count = |what| counts.push((what, ran.swap(0, SeqCst)));

    let file = File::left_as(PROVEN).await;
    for opening in ["the first opening", "a later opening"] {
        let store = StorageSqlx::open(&file.path).await.unwrap();
        count("");
        store.make_available().await.unwrap();
        count(opening);
        close(store).await;
    }
    let store = file.opened().await;
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let w: W = Wallet::new(Some(root), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    WalletStorageProvider::set_services(&store, Arc::new(unspent()));
    let gate = MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX);
    gate.await.unwrap();
    // One output: an action with change makes as many as it draws.
    let of_g = [8];
    count("");
    let paid = w.create_action_offering(payment_of(500, true, true), APP, &of_g, &[]);
    let paid = paid.await.unwrap().txid.unwrap().to_string();
    count("a pick");
    abort(&w, &paid).await;
    count("an abort");

    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    let x = s.stranger("X", "A");
    s.net.mines(&x);
    s.event("P", "DOUBLE_SPEND_ATTEMPTED", &["X"]).await;
    count("");
    s.proof_task().await;
    count("an end on a proof");

    counts.retain(|(what, _)| !what.is_empty());
    // A build with `bench-support` reads each verdict of an abort a second time
    // (`abort_verdict_check`).
    let an_abort = if cfg!(feature = "bench-support") {
        46
    } else {
        35
    };
    let line = [
        ("the first opening", 138),
        ("a later opening", 39),
        ("a pick", 52),
        ("an abort", an_abort),
        ("an end on a proof", 80),
    ];
    assert_eq!(counts, line);
}
