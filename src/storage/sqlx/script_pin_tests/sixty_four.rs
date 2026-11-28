//! The receive door reads a 64-byte ANCESTOR as carrying no path (BRC-237,
//! `crate::proof_leaf`): it is unproven, its sources are wanted and its
//! scripts are run as any unproven entry's are; the subject is judged with
//! it so and never refused for the ancestor's length.

use super::*;

/// The door's verdict on `child` over `parent` over `grandparent`, the two
/// ancestors each carrying an honest path the tracker confirms. The parent
/// spends the grandparent's output 0 with `unlock`; its own output script
/// is `OP_1` and `fill - 1` `OP_NOP`s, so it serializes to 60 + the unlock's length
/// + `fill` bytes.
async fn door(
    grand_lock: &str,
    unlock: &str,
    fill: usize,
    with_grandparent: bool,
) -> (usize, crate::Result<()>) {
    let lock = format!("51{}", "61".repeat(fill - 1));
    door_at(grand_lock, unlock, &lock, with_grandparent, HEIGHT + 1).await
}

/// [`door`] with the parent's own output `lock`, the parent's path at
/// `height`.
async fn door_at(
    grand_lock: &str,
    unlock: &str,
    lock: &str,
    with_grandparent: bool,
    height: u32,
) -> (usize, crate::Result<()>) {
    let mut grandparent = Transaction::new();
    grandparent.set_version(1);
    let mut input = TransactionInput::new(crate::tid(&"22".repeat(32)), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("0000").unwrap());
    grandparent.inputs_mut().push(input);
    grandparent.outputs_mut().push(TransactionOutput {
        satoshis: Some(110),
        locking_script: LockingScript::from_hex(grand_lock).unwrap(),
        change: false,
    });
    let mut parent = Transaction::new();
    parent.set_version(1);
    let mut input = TransactionInput::new(grandparent.txid(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex(unlock).unwrap());
    parent.inputs_mut().push(input);
    parent.outputs_mut().push(TransactionOutput {
        satoshis: Some(100),
        locking_script: LockingScript::from_hex(lock).unwrap(),
        change: false,
    });
    let parent_len = parent.to_binary().len();
    let mut child = Transaction::new();
    child.set_version(1);
    child
        .inputs_mut()
        .push(TransactionInput::new(parent.txid(), 0));
    child.inputs_mut()[0].unlocking_script = Some(UnlockingScript::from_hex("").unwrap());
    child.outputs_mut().push(TransactionOutput {
        satoshis: Some(90),
        locking_script: LockingScript::from_hex("51").unwrap(),
        change: false,
    });
    let child_id = child.id();
    let mut beef = Beef::new();
    let mut roots = Vec::new();
    for (tx, height) in [(&grandparent, HEIGHT), (&parent, height)] {
        if !with_grandparent && tx.id() == grandparent.id() {
            continue;
        }
        let bump = MerklePath::from_coinbase_txid(tx.txid(), height);
        let root = *bump.compute_root(Some(tx.txid())).unwrap().as_wire_bytes();
        roots.push((u64::from(height), root));
        let index = beef.merge_bump(bump);
        beef.merge_raw_tx(tx.to_binary(), Some(index)).unwrap();
    }
    beef.merge_raw_tx(child.to_binary(), None).unwrap();
    // The atomic envelope by hand: every entry rides, the grandparent
    // behind a parent that carries a path included.
    let mut bytes = vec![1, 1, 1, 1];
    let mut subject = hex::decode(&child_id).unwrap();
    subject.reverse();
    bytes.extend(subject);
    bytes.extend(beef.to_binary().unwrap());
    let tracker = FixtureTracker {
        roots,
        tip: HEIGHT + 6,
    };
    let verdict = verify_beef_spends(&bytes, &tracker.roots, &tracker, "main").await;
    (parent_len, verdict)
}

/// The scripts of a 64-byte ancestor that carries a path ARE run: its
/// input fails its source's lock (`OP_0`), and the door refuses the spend.
#[tokio::test]
async fn a_64_byte_ancestors_scripts_are_run_at_the_receive_door() {
    let (len, verdict) = door("00", "", 4, true).await;
    assert_eq!(len, 64);
    assert!(
        matches!(verdict, Err(Error::SpendRefused { .. })),
        "{verdict:?}"
    );
}

/// The same shape one byte longer is a proven entry: its scripts are not
/// rejudged, as before.
#[tokio::test]
async fn a_65_byte_ancestors_scripts_are_not_rejudged() {
    let (len, verdict) = door("00", "", 5, true).await;
    assert_eq!(len, 65);
    assert!(verdict.is_ok(), "{verdict:?}");
}

/// A 64-byte ancestor whose sources ride along and whose scripts check
/// passes: the subject is never refused for the ancestor's length.
#[tokio::test]
async fn a_64_byte_ancestor_passes_where_its_sources_ride_and_its_scripts_check() {
    let (len, verdict) = door("51", "", 4, true).await;
    assert_eq!(len, 64);
    assert!(verdict.is_ok(), "{verdict:?}");
}

/// With no source riding along it is refused as any unproven entry with no
/// source is.
#[tokio::test]
async fn a_64_byte_ancestor_with_no_source_is_refused_as_an_unproven_entry_is() {
    let (len, verdict) = door("51", "", 4, false).await;
    assert_eq!(len, 64);
    assert!(
        matches!(
            verdict,
            Err(Error::InvalidBeef {
                kind: bsv_rs::transaction::Kind::InputNamesNoElement,
                ..
            })
        ),
        "{verdict:?}"
    );
}

/// A coin's era is read at its proof's height, and at the next block's for
/// an unproven parent's: a 64-byte parent keeps no height from the path it
/// carries. Its lock (`OP_1 OP_RETURN`) is spent by the rules after Genesis
/// alone, and the path is of a block before it: the 64-byte parent's coin is
/// spent, its 65-byte twin's, proven before Genesis, is not.
#[tokio::test]
async fn a_64_byte_ancestors_coin_takes_no_era_from_its_path() {
    for (lock, len) in [("516a6161", 64), ("516a616161", 65)] {
        let (parent_len, verdict) = door_at("51", "", lock, true, 600_000).await;
        assert_eq!(parent_len, len);
        assert_eq!(verdict.is_ok(), len == 64, "{len} bytes: {verdict:?}");
    }
}
