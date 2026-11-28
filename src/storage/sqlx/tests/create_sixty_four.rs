//! The create door reads a 64-byte entry of a caller's `inputBEEF` that
//! carries a BUMP as carrying no path (BRC-237, `crate::proof_leaf`), as
//! the receive door reads it: it joins the judged set, its sources are
//! wanted and its scripts are run at the pre-check. The two read paths
//! (read-once and the oracle) answer the same. The same shape at 65 bytes
//! is a proven entry, not judged.

use super::*;
use crate::storage::sqlx::internalize_action::a8_beef_bytes_tests::Path;

/// The create door's answer for a caller's coin at output 0 of a parent
/// of `len` bytes (60 + its lock's length) carrying a BUMP, the parent
/// spending a proven grandparent's coin locked by `grand_lock` with an
/// empty script, on the read-once path or the oracle's.
async fn created(len: usize, grand_lock: &str, read_once: bool) -> crate::Result<()> {
    let _path = Path::choose(read_once);
    let (storage, user_id) = store().await;
    let grandparent = spend(&"11".repeat(32), "00", 10_000, grand_lock);
    let lock = format!("51{}", "61".repeat(len - 61));
    let parent = spend(&grandparent.id(), "", 9_000, &lock);
    assert_eq!(parent.to_binary().len(), len);
    let mut tracker = MockChainTracker::new(HEIGHT + 6);
    let mut beef = Beef::new();
    for (tx, height) in [(&grandparent, HEIGHT), (&parent, HEIGHT + 1)] {
        let bump = MerklePath::from_coinbase_txid(tx.txid(), height);
        tracker.add_root(height, bump.compute_root(None).unwrap().to_string());
        let index = beef.merge_bump(bump);
        beef.merge_raw_tx(tx.to_binary(), Some(index)).unwrap();
    }
    let args = caller_args(&parent, &beef.to_binary().unwrap(), false);
    create_action_internal(&storage, Some(&tracker), user_id, args)
        .await
        .map(|_| ())
}

fn refused_by_script(answer: &crate::Result<()>) -> bool {
    matches!(answer, Err(Error::SpendRefused { .. }))
}

#[tokio::test]
async fn a_callers_64_byte_entry_with_a_bump_is_judged_on_both_paths() {
    for read_once in [true, false] {
        let answer = created(64, "00", read_once).await;
        println!("CELL create 64 fails its source, read_once {read_once}: {answer:?}");
        assert!(refused_by_script(&answer), "{answer:?}");
        let answer = created(64, "51", read_once).await;
        println!("CELL create 64 passes its source, read_once {read_once}: {answer:?}");
        assert!(answer.is_ok(), "{answer:?}");
    }
}

#[tokio::test]
async fn a_callers_65_byte_entry_with_a_bump_is_not_judged_on_both_paths() {
    for read_once in [true, false] {
        let answer = created(65, "00", read_once).await;
        println!("CELL create 65 fails its source, read_once {read_once}: {answer:?}");
        assert!(answer.is_ok(), "{answer:?}");
    }
}
