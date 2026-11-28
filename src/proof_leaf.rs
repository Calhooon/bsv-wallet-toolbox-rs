//! Can a merkle path prove this transaction?
//!
//! THE RULE (BRC-237's condition; the published bsv-rs 0.8.15 applies it
//! inside its own verifier): a transaction that serializes to exactly 64
//! bytes is never taken as proven by a merkle path. An inner node of a
//! merkle tree is the hash of 64 bytes (two 32-byte hashes), so a path that
//! ends at the hash of 64 bytes does not say whether those bytes are a
//! transaction or two nodes of the tree.
//!
//! This crate reads a path and computes its root itself in many places.
//! Every such place that holds the transaction's bytes asks
//! [`path_can_prove`] (or [`proven_by`], which also computes the root); a
//! place that holds a txid alone proves a txid alone, and its doc names
//! the place that binds the bytes (the proof-row funnel or the stored-proof
//! read check).
//!
//! The answer "no" means "this path proves nothing here", never "this
//! transaction is invalid": the caller goes the way it goes for a
//! transaction with no path. Such a transaction is unproven and is judged
//! as any unproven transaction is; it is never failed for its length.

use bsv_rs::transaction::MerklePath;

/// The length, in bytes, of a serialized transaction that no merkle path
/// proves (BRC-237): the length of the two hashes an inner node is made of.
pub(crate) const UNPROVABLE_TX_LEN: usize = 64;

/// CAN A MERKLE PATH PROVE A TRANSACTION OF THESE BYTES? Not when they are
/// exactly [`UNPROVABLE_TX_LEN`] long (BRC-237: a transaction that
/// serializes to exactly 64 bytes is never taken as proven by a merkle
/// path). Every other length answers yes; whether a given path proves it is
/// then the path's and the tracker's question.
pub(crate) fn path_can_prove(raw_tx: &[u8]) -> bool {
    raw_tx.len() != UNPROVABLE_TX_LEN
}

/// The root `path` computes for `txid`, which the caller then puts to its
/// tracker, when a path can prove a transaction of `raw_tx`'s bytes
/// ([`path_can_prove`]); `None` when it cannot, or when `path` computes no
/// root for `txid` (the txid is not a leaf of it). `None` demotes, it does
/// not refuse: the caller treats the transaction as one with no path.
pub(crate) fn proven_by(raw_tx: &[u8], txid: &str, path: &MerklePath) -> Option<String> {
    if !path_can_prove(raw_tx) {
        return None;
    }
    path.compute_root(Some(txid)).ok()
}

/// A transaction that parses, of exactly `len` bytes for `len` from 60 up:
/// one input with an empty unlocking script and one output whose script
/// fills the rest (four bytes at 64). Test support for every call site's
/// witness.
#[cfg(test)]
pub(crate) fn tx_of_len(len: usize, salt: u8) -> Vec<u8> {
    assert!((60..=60 + 0xfc).contains(&len), "one-byte script length");
    let script = len - 60;
    let mut raw = Vec::with_capacity(len);
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&[salt; 32]);
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw.push(0);
    raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&1u64.to_le_bytes());
    raw.push(script as u8);
    raw.extend(std::iter::repeat_n(0x51, script));
    raw.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(raw.len(), len);
    raw
}

/// The txid of `raw` (test support).
#[cfg(test)]
pub(crate) fn txid_of(raw: &[u8]) -> String {
    let mut hash = bsv_rs::primitives::hash::sha256d(raw);
    hash.reverse();
    hex::encode(hash)
}

/// An honest one-level path at `height` holding `txid` at offset 0 beside a
/// sibling, with the root it computes (test support).
#[cfg(test)]
pub(crate) fn honest_path(txid: &str, height: u32) -> (MerklePath, String) {
    use bsv_rs::transaction::MerklePathLeaf;
    let sibling = "11".repeat(32);
    let path = MerklePath::new(
        height,
        vec![vec![
            MerklePathLeaf::new_txid(0, txid.to_string()),
            MerklePathLeaf::new(1, sibling),
        ]],
    )
    .expect("an honest path");
    let root = path.compute_root(Some(txid)).expect("its root");
    (path, root)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(len: usize) -> Option<String> {
        let raw = tx_of_len(len, 7);
        let txid = txid_of(&raw);
        let (path, root) = honest_path(&txid, 900_000);
        let got = proven_by(&raw, &txid, &path);
        if let Some(got) = &got {
            assert_eq!(got, &root);
        }
        got
    }

    #[test]
    fn the_shapes_parse_as_transactions() {
        for len in [63, 64, 65] {
            let raw = tx_of_len(len, 7);
            let tx = bsv_rs::transaction::Transaction::from_binary(&raw).expect("parses");
            assert_eq!(tx.to_binary().len(), len);
            assert_eq!(tx.id(), txid_of(&raw));
        }
    }

    #[test]
    fn a_63_byte_transaction_is_proven_by_its_honest_path() {
        assert!(path_can_prove(&tx_of_len(63, 7)));
        assert!(answer(63).is_some());
    }

    #[test]
    fn a_64_byte_transaction_is_never_proven_by_a_path() {
        assert!(!path_can_prove(&tx_of_len(64, 7)));
        assert_eq!(answer(64), None);
    }

    #[test]
    fn a_65_byte_transaction_is_proven_by_its_honest_path() {
        assert!(path_can_prove(&tx_of_len(65, 7)));
        assert!(answer(65).is_some());
    }

    #[test]
    fn a_path_that_does_not_hold_the_txid_proves_nothing() {
        let ours = tx_of_len(65, 7);
        let (path, _) = honest_path(&txid_of(&tx_of_len(65, 8)), 900_000);
        assert_eq!(proven_by(&ours, &txid_of(&ours), &path), None);
    }
}
