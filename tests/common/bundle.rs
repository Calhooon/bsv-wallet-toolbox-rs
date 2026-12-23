//! The bundle the per-transaction take cells post: a proven parent, an
//! unproven A spending it and an unproven T spending A.

#![allow(dead_code)]

use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};

pub fn input(txid: &str, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(txid).unwrap(), vout);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    input
}

/// A lock the input `00` spends under the node's word.
pub fn anyone_lock() -> LockingScript {
    LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap()
}

/// A bundle: a proven parent P, an unproven A spending P, an unproven T
/// spending A paying `lock`; the atomic BEEF of T, A's txid and T's.
pub fn bundle_paying(lock: LockingScript) -> (Vec<u8>, String, String) {
    let mut parent = Transaction::new();
    parent.inputs_mut().push(input(&"11".repeat(32), 0));
    parent.outputs_mut().push(TransactionOutput {
        satoshis: Some(5_000),
        locking_script: anyone_lock(),
        change: false,
    });
    let bump =
        MerklePath::from_coinbase_txid(parent.txid(), ProtocolEra::MAINNET_GENESIS_HEIGHT + 101);
    let mut a = Transaction::new();
    a.inputs_mut().push(input(&parent.id(), 0));
    a.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_500),
        locking_script: anyone_lock(),
        change: false,
    });
    let mut t = Transaction::new();
    t.inputs_mut().push(input(&a.id(), 0));
    t.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_000),
        locking_script: lock,
        change: false,
    });
    let mut beef = Beef::new();
    let bump = beef.merge_bump(bump);
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(a.to_binary(), None).unwrap();
    beef.merge_raw_tx(t.to_binary(), None).unwrap();
    (beef.to_binary_atomic(t.txid()).unwrap(), a.id(), t.id())
}
