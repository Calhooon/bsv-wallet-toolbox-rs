//! Q, another transaction that spends the coin a received payment P spends:
//! the calls that present it to the wallet it pays too, and the headers by
//! which both are checked. Over the fixture of `received_word.rs`.
//!
//! Each test file uses part of this module, hence `dead_code` allowed.
#![allow(dead_code)]

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker, Transaction, TransactionOutput};
use bsv_rs::wallet::InternalizeActionArgs;

use super::common::{self, World};

pub const Q_HEIGHT: u32 = bsv_rs::script::ProtocolEra::MAINNET_GENESIS_HEIGHT + 150;
/// What Q is worth to the wallet, where it pays it.
pub const Q_WORTH: u64 = 500;

/// Q: the call that presents it with its proof, and the one without.
pub struct Other {
    pub tx: Transaction,
    pub path: MerklePath,
    pub mined: InternalizeActionArgs,
    pub unmined: InternalizeActionArgs,
}

pub fn other_of(w: &World) -> Other {
    let of = Beef::from_binary(&w.paid.unmined.tx).unwrap();
    let paid = bsv_rs::Txid::from_hex(&w.paid.txid).unwrap();
    let paid = Transaction::from_binary(of.find_txid(paid).unwrap().raw_tx().unwrap()).unwrap();
    let coin = &paid.inputs()[0];
    let parent = coin.get_source_txid().unwrap().to_string();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&w.root, &sender, "cHJlZml4", "cXFxcQ==");
    let mut tx = common::competitor_of(&parent, coin.source_output_index);
    tx.outputs_mut().clear();
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(Q_WORTH),
        locking_script: LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap(),
        change: false,
    });
    let txid = bsv_rs::Txid::from_hex(&tx.id()).unwrap();
    let path = MerklePath::from_coinbase_txid(txid, Q_HEIGHT);
    let parent = bsv_rs::Txid::from_hex(&parent).unwrap();
    let parent = of.find_txid(parent).unwrap().raw_tx().unwrap().to_vec();
    let call = |proven: bool| {
        let mut beef = Beef::new();
        let at = beef.merge_bump(of.bumps()[0].clone());
        beef.merge_raw_tx(parent.clone(), Some(at)).unwrap();
        let at = proven.then(|| beef.merge_bump(path.clone()));
        beef.merge_raw_tx(tx.to_binary(), at).unwrap();
        let output = common::payment(&sender, "cHJlZml4", "cXFxcQ==");
        common::args(beef.to_binary_atomic(txid).unwrap(), output)
    };
    Other {
        mined: call(true),
        unmined: call(false),
        path,
        tx,
    }
}

/// The headers the store checks a proof it is handed against.
pub async fn headers_of(w: &World, q: &Other) {
    let mut headers = MockChainTracker::new(Q_HEIGHT + 10);
    for call in [&w.paid.mined, &q.mined, &q.unmined] {
        for path in Beef::from_binary(&call.tx).unwrap().bumps() {
            let root = path.compute_root(None).unwrap().to_string();
            headers.add_root(path.block_height, root);
        }
    }
    w.store().set_chain_tracker(Arc::new(headers)).await;
}
