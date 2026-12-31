//! Is this transaction proven by this merkle path?
//!
//! THE RULE (BRC-237's condition; the bsv-rs applies it inside its own
//! readers and verifier): a transaction that serializes to exactly 64
//! bytes is never taken as proven by a merkle path. An inner node of a
//! merkle tree is the hash of 64 bytes (two 32-byte hashes), so a path that
//! ends at the hash of 64 bytes does not say whether those bytes are a
//! transaction or two nodes of the tree.
//!
//! This crate computes a root from a txid and a path in many places and
//! puts the root to its tracker itself. Every such place that holds the
//! transaction's bytes asks [`proven_by`]; a place that holds a txid alone
//! proves a txid alone, and its doc names the place that binds the bytes.
//!
//! The answer `None` means "this path proves nothing here", never "this
//! transaction is invalid": the caller goes the way it goes for a
//! transaction with no path. Such a transaction is unproven and is judged
//! as any unproven transaction is; it is never failed for its length.

use bsv_rs::transaction::{Beef, MerklePath};

/// The length, in bytes, of a serialized transaction that no merkle path
/// proves (BRC-237): the length of the two hashes an inner node is made of.
pub(crate) const UNPROVABLE_TX_LEN: usize = 64;

/// Can a merkle path prove a transaction of these bytes at all? Not when
/// they are exactly [`UNPROVABLE_TX_LEN`] long (BRC-237). The length half
/// of [`proven_by`], for a place that holds an entry's bytes and only the
/// mark that a path is carried (a BEEF element's BUMP index).
pub(crate) fn path_can_prove(raw_tx: &[u8]) -> bool {
    raw_tx.len() != UNPROVABLE_TX_LEN
}

/// Do `raw_tx`'s bytes hash to `txid` (the double SHA-256, displayed
/// reversed, compared without case)? No bytes are no transaction, and hash to
/// none.
pub(crate) fn hashes_to(raw_tx: &[u8], txid: &str) -> bool {
    if raw_tx.is_empty() {
        return false;
    }
    let mut hash = bsv_rs::primitives::hash::sha256d(raw_tx);
    hash.reverse();
    hex::encode(hash).eq_ignore_ascii_case(txid)
}

/// IS THIS TRANSACTION PROVEN BY THIS PATH? The root `path` computes for
/// `txid`, which the caller then puts to its tracker; or `None`, the path
/// proves nothing here:
///
/// - where `raw_tx` is exactly 64 bytes long (BRC-237: a transaction that
///   serializes to exactly 64 bytes is never taken as proven by a merkle
///   path);
/// - where `raw_tx` does not hash to `txid` (the path is of another
///   transaction than the bytes);
/// - where `path` computes no root for `txid` (the txid is not a leaf of
///   it).
///
/// `None` demotes, it does not refuse: the transaction is unproven and the
/// caller treats it as one with no path.
pub(crate) fn proven_by(raw_tx: &[u8], txid: &str, path: &MerklePath) -> Option<String> {
    if !path_can_prove(raw_tx) || !hashes_to(raw_tx, txid) {
        return None;
    }
    crate::txid_text::root_text(path, txid)
}

/// Take the path off every entry of `beef` whose transaction no path proves
/// ([`path_can_prove`]). The library reads such an entry as an unproven one
/// whatever the entry names (`BeefTx::bump_index`), but its merges name a
/// path on it and its writers write that name
/// (`BeefTx::bump_index_as_written`): a bundle this crate builds carries the
/// entry as the unproven one it is, for a reader that does not apply the
/// rule. Nothing the library's sort or its verdict reads is moved.
pub(crate) fn unlink_unprovable(beef: &mut Beef) {
    let named: Vec<bsv_rs::Txid> = beef
        .txs()
        .iter()
        .filter(|tx| tx.bump_index().is_none() && tx.bump_index_as_written().is_some())
        .map(|tx| tx.txid())
        .collect();
    for txid in named {
        // The entry is held, so the only refusal (no such entry) is not met.
        let _ = beef.set_bump_index(txid, None);
    }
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
    use bsv_rs::transaction::{MerkleHash, MerklePathLeaf};
    let sibling = MerkleHash::from_hex(&"11".repeat(32)).expect("a hash");
    let path = MerklePath::new(
        height,
        vec![vec![
            MerklePathLeaf::new_txid(0, crate::tid(txid)),
            MerklePathLeaf::new(1, sibling),
        ]],
    )
    .expect("an honest path");
    let root = crate::txid_text::root_text(&path, txid).expect("its root");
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
        assert!(answer(63).is_some());
    }

    #[test]
    fn a_64_byte_transaction_is_never_proven_by_a_path() {
        assert_eq!(answer(64), None);
        assert!(!path_can_prove(&tx_of_len(64, 7)));
    }

    #[test]
    fn a_65_byte_transaction_is_proven_by_its_honest_path() {
        assert!(answer(65).is_some());
    }

    #[test]
    fn the_bytes_of_another_transaction_are_not_proven() {
        let ours = tx_of_len(65, 7);
        let other = tx_of_len(65, 8);
        let txid = txid_of(&ours);
        let (path, _) = honest_path(&txid, 900_000);
        assert_eq!(proven_by(&other, &txid, &path), None);
    }

    #[test]
    fn a_path_that_does_not_hold_the_txid_proves_nothing() {
        let ours = tx_of_len(65, 7);
        let (path, _) = honest_path(&txid_of(&tx_of_len(65, 8)), 900_000);
        assert_eq!(proven_by(&ours, &txid_of(&ours), &path), None);
    }

    #[test]
    fn an_honest_transaction_and_path_answer_the_paths_root() {
        let raw = tx_of_len(100, 3);
        let txid = txid_of(&raw);
        let (path, root) = honest_path(&txid, 900_000);
        assert_eq!(proven_by(&raw, &txid, &path), Some(root));
    }
}
