//! `internalizeAction` refuses an AtomicBEEF that carries a transaction by
//! txid alone, whether or not the store holds that transaction and whether
//! or not a transaction of the BEEF spends it, before any row is written.
//! One no BUMP proves is an invalid BEEF, as before
//! (`internalize_wallet_check_tests.rs`). Nothing touches the network.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::wallet::WalletInterface;
use common::*;

const PREFIX: &str = "dGV4dHMtcHJlZml4";
const SUFFIX: &str = "dGV4dHMtc3VmZml4";

#[tokio::test]
async fn an_entry_by_txid_alone_is_refused_and_writes_nothing() {
    for held in [false, true] {
        for proven in [false, true] {
            let (root, sender) = (PrivateKey::random(), PrivateKey::random().public_key());
            let to = p2pkh_bytes(&derived_key(&root, &sender, PREFIX, SUFFIX));
            let to = LockingScript::from_binary(&to).unwrap();
            let wallet = wallet("txid-alone", &root, &"00".repeat(32)).await;
            let receive = |tx: Vec<u8>| {
                let args = args(tx, payment(&sender, PREFIX, SUFFIX));
                wallet.internalize_action(args, Some("test.local"))
            };
            if held {
                let whole = proven_beef_paying(to.clone()).0;
                assert!(receive(whole).await.unwrap().accepted);
            }
            let before = stored_outputs(&wallet).await;
            let case = format!("held {held}, proven payment {proven}");
            let answer = receive(parent_by_txid_alone(to, proven)).await;
            let (class, message) = refusal(answer.map(|r| r.accepted), &case);
            assert_eq!(class, bsv_rs::WalletRefusalClass::InvalidParameter);
            let starts =
                "Validation error: The tx parameter must be valid AtomicBEEF: transaction ";
            assert!(message.starts_with(starts), "{case}: {message}");
            assert!(
                message.ends_with(" is carried by txid alone"),
                "{case}: {message}"
            );
            assert_eq!(stored_outputs(&wallet).await, before, "{case}");
        }
    }
}
