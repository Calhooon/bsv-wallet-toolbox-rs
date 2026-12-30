//! Helpers of the tests that spend a received payment: those of
//! `internalize_payment.rs`, a payment of a named output, a payment locked
//! to the key the wallet derives, a wallet over a `WalletStorageManager`.

#![allow(dead_code, unused_imports)]

#[path = "internalize_payment.rs"]
pub mod base;

use bsv_rs::primitives::{PrivateKey, PublicKey};
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::wallet::{InternalizeOutput, WalletPayment};
use bsv_wallet_toolbox_rs::{Wallet, WalletServices, WalletStorageManager};

pub use base::{
    beef_paying, competitor_of, derived_key, other_lock, p2pkh_bytes, spend_beef, wallet,
};

/// A wallet payment of output `vout` under `prefix` and `suffix` from
/// `sender`.
pub fn payment(vout: u32, prefix: &str, suffix: &str, sender: &str) -> InternalizeOutput {
    InternalizeOutput {
        output_index: vout,
        protocol: "wallet payment".to_string(),
        payment_remittance: Some(WalletPayment {
            derivation_prefix: prefix.to_string(),
            derivation_suffix: suffix.to_string(),
            sender_identity_key: sender.to_string(),
        }),
        insertion_remittance: None,
    }
}

/// An AtomicBEEF of one output of 9500 satoshis locked to the key `root` derives for
/// `sender` under `prefix` and `suffix`, and its txid.
pub fn paying_derived(
    root: &PrivateKey,
    sender: &PublicKey,
    prefix: &str,
    suffix: &str,
) -> (Vec<u8>, String) {
    let derived = derived_key(root, sender, prefix, suffix);
    base::spend_beef(
        10,
        LockingScript::from_binary(&p2pkh_bytes(&derived)).unwrap(),
    )
}

/// [`paying_derived`], of coins no other such payment spends.
pub fn paying_derived_apart(
    root: &PrivateKey,
    sender: &PublicKey,
    prefix: &str,
    suffix: &str,
) -> (Vec<u8>, String) {
    let derived = derived_key(root, sender, prefix, suffix);
    let lock = LockingScript::from_binary(&p2pkh_bytes(&derived)).unwrap();
    base::spend_beef_apart(10, lock)
}

/// A wallet of `root` on `manager` with `services`.
pub async fn wallet_on_manager<V>(
    root: &PrivateKey,
    manager: WalletStorageManager,
    services: V,
) -> Wallet<WalletStorageManager, V>
where
    V: WalletServices + Send + Sync + 'static,
{
    Wallet::new(Some(root.clone()), manager, services)
        .await
        .unwrap()
}

/// A lock the input `00` spends under the node's word: push 20 bytes, drop
/// them, drop the empty push, push one.
pub fn anyone_lock() -> LockingScript {
    LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap()
}

/// The unlocking script that spends `anyone_lock`: one empty push.
pub fn anyone_unlock() -> UnlockingScript {
    UnlockingScript::from_hex("00").unwrap()
}
