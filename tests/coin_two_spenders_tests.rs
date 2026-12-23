//! ONE COIN, TWO TRANSACTIONS OF THE WALLET, no sync anywhere: a `noSend`
//! action the wallet gave up is taken by the network after its coin went to
//! another. The coin's row names the second; when that one is aborted the
//! first still spends the coin, and the coin is not offered.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use common::*;

const APP: Option<&str> = Some("test.local");
const PREFIX: &str = "dW5mYWlsLXByZWZpeA==";
const SUFFIX: &str = "dW5mYWlsLXN1ZmZpeA==";

type W = Wallet<StorageSqlx, MockWalletServices>;

async fn pay(w: &W, satoshis: u64, no_send: bool, sign: bool) -> CreateActionResult {
    let output = CreateActionOutput {
        locking_script: other_lock().to_binary(),
        satoshis,
        output_description: "a payment".into(),
        basket: None,
        custom_instructions: None,
        tags: None,
    };
    let args = CreateActionArgs {
        description: "a payment out".into(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![output]),
        lock_time: None,
        version: None,
        labels: Some(vec!["underReceivedRule".into()]),
        options: Some(CreateActionOptions {
            sign_and_process: Some(sign),
            no_send: Some(no_send),
            accept_delayed_broadcast: Some(true),
            ..Default::default()
        }),
    };
    w.create_action(args, APP).await.unwrap()
}

/// The received coin: (spendable, the txid of its spender).
async fn coin(s: &StorageSqlx) -> (bool, Option<String>) {
    sqlx::query_as(
        "SELECT o.spendable, t.txid FROM outputs o \
         LEFT JOIN transactions t ON t.transaction_id = o.spent_by \
         ORDER BY o.output_id LIMIT 1",
    )
    .fetch_one(s.pool())
    .await
    .unwrap()
}

/// The second spender signed and never sent, signed and waiting to be sent,
/// and never signed: each ends by the abort its status calls for.
#[tokio::test]
async fn a_coin_a_standing_transaction_spends_is_opened_by_no_abort() {
    for (no_send, sign) in [(true, true), (false, true), (false, false)] {
        let case = format!("noSend {no_send} signed {sign}");
        let root = PrivateKey::random();
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("two", &"1".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        let services = MockWalletServices::builder()
            .is_utxo_response(MockResponse::Success(true))
            .build();
        let w: W = Wallet::new(Some(root.clone()), store.clone(), services)
            .await
            .unwrap();
        let sender = PrivateKey::random().public_key();
        let (tx, _) = paying_derived(&root, &sender, PREFIX, SUFFIX);
        let args = InternalizeActionArgs {
            tx,
            outputs: vec![payment(0, PREFIX, SUFFIX, &sender.to_hex())],
            description: "a payment in".into(),
            labels: None,
            seek_permission: None,
        };
        w.internalize_action(args, APP).await.unwrap();

        let x = pay(&w, 1000, true, true).await.txid.unwrap().to_string();
        let abort = |reference: String| w.abort_action(AbortActionArgs { reference }, APP);
        abort(x.clone()).await.unwrap();
        assert_eq!(coin(&store).await, (true, None), "{case}");
        let y = pay(&w, 1100, no_send, sign).await;
        let y = match y.signable_transaction {
            Some(s) => bsv_rs::primitives::to_base64(&s.reference),
            None => y.txid.unwrap().to_string(),
        };
        let seen = MonitorStorage::mark_transaction_seen_on_network(&store, &x).await;
        seen.unwrap();
        abort(y).await.unwrap();
        assert_eq!(coin(&store).await, (false, Some(x)), "{case}");
    }
}
