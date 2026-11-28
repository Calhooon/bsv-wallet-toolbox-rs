//! The services' binding of a served path to the bytes it is attached to
//! (BRC-237, `crate::proof_leaf`): the spender bind and the fetched bundle
//! both read `served_path_proves`.

use super::served_path_proves;
use crate::proof_leaf::{honest_path, tx_of_len, txid_of};

fn served(len: usize) -> (Vec<u8>, String, String) {
    let raw = tx_of_len(len, 0x77);
    let txid = txid_of(&raw);
    let (path, _) = honest_path(&txid, 900);
    (raw, txid, path.to_hex().unwrap())
}

#[test]
fn a_served_path_proves_no_64_byte_transaction() {
    let (raw, txid, path) = served(64);
    assert!(!served_path_proves(&raw, &txid, Some(&path)));
    // A path in another wire form is judged by the same bytes.
    assert!(!served_path_proves(&raw, &txid, Some("{}")));
}

#[test]
fn a_served_path_proves_a_65_byte_transaction() {
    let (raw, txid, path) = served(65);
    assert!(served_path_proves(&raw, &txid, Some(&path)));
    assert!(served_path_proves(&raw, &txid, Some("{}")));
    assert!(!served_path_proves(&raw, &txid, None));
}

#[test]
fn a_served_path_proves_no_bytes_of_another_transaction() {
    let (_, txid, path) = served(65);
    assert!(!served_path_proves(
        &tx_of_len(65, 0x78),
        &txid,
        Some(&path)
    ));
}
