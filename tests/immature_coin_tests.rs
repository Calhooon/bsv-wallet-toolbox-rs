//! TODAY'S ANSWER for a coin the chain does not let be spent yet: a
//! coinbase's output inside 100 blocks of its block, and a confiscation
//! transaction's inside 1,000. The wallet asks nothing of its depth: it is
//! counted, listed and offered as any other. The node refuses the payment that
//! spends it, the payment fails by the rule for a refused one, its coin comes
//! back, and the same coin is picked again. #1087 is the change of this; its
//! rows change what is asserted here.
//!
//! The broadcaster is the test's own and stands in for the node. Nothing is
//! sent.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{CreateActionOptions, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    Holding, MonitorStorage, ReceivedWord, StorageSqlx, Wallet, WalletStorageProvider,
    WalletStorageWriter,
};
use common::{accepted, args, derived_key, p2pkh_bytes, paying_out, payment, taken, World, ORIGIN};

/// The block that holds the coin's transaction.
const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 102;
/// What the payment is worth, `common::WORTH`.
const WORTH: u64 = common::WORTH;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Coinbase,
    Confiscation,
}

/// A proven transaction of `kind` that pays the wallet of `root`.
fn paid(root: &PrivateKey, kind: Kind) -> common::Payment {
    let sender = PrivateKey::random().public_key();
    let key = derived_key(root, &sender, "cHJlZml4", "c3VmZml4");
    let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
    let (from, vout, unlock, first) = match kind {
        Kind::Coinbase => ("00", u32::MAX, "5152", "51"),
        Kind::Confiscation => ("11", 0, "00", "006a04636674780101"),
    };
    let from = bsv_rs::Txid::from_hex(&from.repeat(32)).unwrap();
    let mut input = TransactionInput::new(from, vout);
    input.unlocking_script = Some(UnlockingScript::from_hex(unlock).unwrap());
    let first = TransactionOutput::new(0, LockingScript::from_hex(first).unwrap());
    let outputs = vec![first, TransactionOutput::new(WORTH, lock)];
    let tx = Transaction::with_params(1, vec![input], outputs, 0);
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(tx.txid(), HEIGHT));
    beef.merge_raw_tx(tx.to_binary(), Some(bump)).unwrap();
    let mut output = payment(&sender, "cHJlZml4", "c3VmZml4");
    output.output_index = 1;
    let mined = args(beef.to_binary_atomic(tx.txid()).unwrap(), output);
    common::Payment {
        txid: tx.id(),
        unmined: mined.clone(),
        mined,
    }
}

/// A wallet whose headers end `blocks - 1` blocks above the coin's, so the
/// next block is the coin's `blocks`th.
async fn at(kind: Kind, blocks: u32) -> World {
    let root = PrivateKey::random();
    let paid = paid(&root, kind);
    let store = StorageSqlx::in_memory().await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("immature", &identity).await.unwrap();
    store.make_available().await.unwrap();
    store
        .set_max_acceptable_proof_height(u32::MAX)
        .await
        .unwrap();
    let services = MockWalletServices::builder().height(HEIGHT + blocks - 1);
    let wallet = Wallet::new(Some(root.clone()), store, services.build())
        .await
        .unwrap();
    World { root, wallet, paid }
}

/// A payment out, queued for the monitor's pass: its txid.
async fn pays_out(w: &World) -> String {
    let mut args = paying_out(1_000, &[]);
    args.options = Some(CreateActionOptions {
        accept_delayed_broadcast: Some(true),
        ..Default::default()
    });
    let made = w.wallet.create_action(args, Some(ORIGIN)).await.unwrap();
    made.txid.unwrap().to_string()
}

/// The transaction whose coin `txid` holds.
async fn spent_by(w: &World, txid: &str) -> Vec<String> {
    let sql = "SELECT o.txid FROM outputs o JOIN transactions t \
               ON t.transaction_id = o.spent_by WHERE t.txid = ?";
    let read = sqlx::query_scalar(sql).bind(txid);
    read.fetch_all(w.store().pool()).await.unwrap()
}

/// The node's refusal of `txid`: it keeps nothing of it, and the coin it
/// names is not spent.
fn refusing(txid: &str) -> MockWalletServices {
    let mut word = accepted(txid);
    word.status = "error".into();
    let entry = &mut word.txid_results[0];
    entry.status = "error".into();
    entry.holding = Holding::DoesNotHold;
    entry.data = Some("bad-txns-premature-spend-of-coinbase".into());
    MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![word]))
        .is_utxo_response(MockResponse::Success(true))
        .build()
}

#[tokio::test]
async fn todays_answer_an_immature_coin_is_offered_refused_by_the_node_and_offered_again() {
    for (kind, blocks) in [(Kind::Coinbase, 99), (Kind::Confiscation, 999)] {
        let case = format!("{kind:?} at {blocks}");
        let w = at(kind, blocks).await;
        // Counted and listed.
        assert_eq!(w.presented_mined().await, "accepted", "{case}");
        assert_eq!(w.seen().await, taken(ReceivedWord::CheckedProof), "{case}");

        // Offered: a payment out spends it.
        let first = pays_out(&w).await;
        let coin = vec![w.paid.txid.clone()];
        assert_eq!(spent_by(&w, &first).await, coin, "{case}");

        // The node refuses the payment, and its verdict fails it.
        let node = Arc::new(refusing(&first));
        w.store().set_services(node.clone());
        let then = chrono::Utc::now() - chrono::Duration::days(1);
        offer_clock::last_post_at(w.store(), &first, then).await;
        w.store()
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(node.call_count("post_beef"), 1, "{case}");
        let status = |txid: String| {
            let read =
                sqlx::query_scalar::<_, String>("SELECT status FROM transactions WHERE txid = ?");
            read.bind(txid).fetch_one(w.store().pool())
        };
        assert_eq!(status(first.clone()).await.unwrap(), "sending", "{case}");
        let ended = w.store().mark_transaction_rejected(&first, false).await;
        assert!(ended.unwrap(), "{case}");
        assert_eq!(status(first.clone()).await.unwrap(), "failed", "{case}");

        // Its coin comes back at the monitor's pass, counted and listed.
        w.store().un_fail().await.unwrap();
        assert!(spent_by(&w, &first).await.is_empty(), "{case}");
        assert_eq!(w.seen().await, taken(ReceivedWord::CheckedProof), "{case}");

        // And the same coin is picked again.
        let second = pays_out(&w).await;
        assert_ne!(second, first, "{case}");
        assert_eq!(spent_by(&w, &second).await, coin, "{case}");
    }
}
