//! The one check of a received AtomicBEEF ([`check_received_beef`]), called
//! by both doors of `internalizeAction`: a local store's, and the wallet's
//! when its storage does not say its own door checks in the wallet's process
//! (`WalletStorageProvider::checks_received_beef_in_process`). It compiles
//! in every feature set: a wallet on a storage client has no SQL store.

use super::coin_spends::CoinSpends;
use super::{a8_beef_bytes, proofs_tracker, read_once, stream_error, verify_spends, ReadOnce};
use crate::services::WalletServices;
use crate::{Error, Result, SpendVerifier};
use bsv_rs::transaction::beef_stream::{display_hex, Element, Hash32, TxBody};
use bsv_rs::transaction::{BeefStream, ChainTracker, MerklePath};
use std::collections::HashSet;

/// Reads `bytes` and refuses them unless they are an AtomicBEEF whose
/// structure, roots and scripts pass and which carries every transaction
/// whole, in this order: the bytes and the subject, a 64-byte subject, the
/// tracker (`proofs_tracker`: with no header source the door holds whatever
/// the era), the structure and its roots, an entry carried by txid alone,
/// each unproven input under the node's word, one coin spent once
/// (`coin_spends`). Nothing is written.
pub(crate) async fn check_received_beef(
    bytes: &[u8],
    tracker: Option<&dyn ChainTracker>,
    services: Option<&dyn WalletServices>,
    network: &str,
    verifier: Option<&dyn SpendVerifier>,
) -> Result<IncomingPayment> {
    // Scan one element at a time, keeping the subject and BUMP locations only.
    // No parsed copy of the ancestor graph survives the scan. Under
    // `a8-beef-bytes` (#556) the one reading is kept for the verification.
    let (mut incoming, read) = if a8_beef_bytes() {
        let (incoming, read, subject_at) = read_incoming_once(bytes)?;
        (incoming, Some((read, subject_at)))
    } else {
        (read_incoming_payment(bytes)?, None)
    };
    // A 64-byte SUBJECT is refused by name, before any verdict, row,
    // reservation or post (BRC-237, `proof_leaf`): no merkle path is ever
    // taken as its proof, so the receipt could never complete. An ANCESTOR
    // of that length is not refused: the word pass reads it as unproven.
    let subject_raw = match (&incoming.body, &read) {
        (Some(body), _) => Some(body.raw.as_slice()),
        (None, Some((read, Some(at)))) => match read.elements.get(*at) {
            Some(Element::Tx { body, .. }) => Some(body.raw.as_slice()),
            _ => None,
        },
        _ => None,
    };
    if subject_raw.is_some_and(|raw| !crate::proof_leaf::path_can_prove(raw)) {
        return Err(Error::ValidationError(SIXTY_FOUR_BYTE_SUBJECT.into()));
    }
    let tracker = proofs_tracker(tracker, services).await?;
    let reading = read.as_ref().map(|(read, _)| read);
    let (roots, alone) = (&incoming.roots, incoming.by_txid_alone.as_ref());
    verify_spends(bytes, reading, roots, alone, tracker, network, verifier).await?;
    incoming.spends.refuse_a_second_spender(|_| true)?;
    if let Some((read, subject_at)) = read {
        incoming.body = subject_at.and_then(|index| read.into_body(index));
    }
    Ok(incoming)
}

/// The refusal of an entry the BEEF names by its id without its bytes,
/// whether or not a store holds that transaction.
pub(super) fn carried_by_txid_alone(txid: &Hash32) -> Error {
    Error::ValidationError(format!(
        "The tx parameter must be valid AtomicBEEF: transaction {} is carried by txid alone",
        display_hex(txid)
    ))
}

/// What the scan of a received BEEF keeps.
pub(crate) struct IncomingPayment {
    pub(crate) txid: String,
    pub(crate) body: Option<TxBody>,
    pub(crate) roots: Vec<(u64, Hash32)>,
    /// The entries that carry their bytes, the subject among them.
    pub(crate) whole: Vec<Hash32>,
    /// The first entry carried by txid alone.
    pub(crate) by_txid_alone: Option<Hash32>,
    /// What each entry that carries its bytes spends.
    pub(crate) spends: CoinSpends,
    /// The subject has no BUMP, and nor has a transaction it spends from.
    pub(crate) over_unproven: bool,
    pub(crate) bump_claim: Option<BumpClaim>,
}

/// Retain the subject alone, and offsets into the caller's bytes for BUMPs.
/// Ancestor bodies and BUMP trees are dropped after each element. The verifier
/// subsequently checks the graph, roots and spends before these fields are used.
pub(crate) fn read_incoming_payment(bytes: &[u8]) -> Result<IncomingPayment> {
    let mut stream = BeefStream::new(bytes);
    let mut bumps = Vec::new();
    let mut roots = Vec::new();
    let mut body = None;
    let mut subject_bump = None;
    let mut whole = Vec::new();
    let mut proven = HashSet::new();
    let mut alone = None;
    let mut spends = CoinSpends::default();
    while let Some(element) = stream.next_element().map_err(stream_error)? {
        spends.read(&element);
        match element {
            Element::Bump(bump) => {
                bumps.push((bump.offset, bump.wire_len));
                roots.push((bump.block_height, bump.root));
            }
            Element::Tx {
                txid,
                bump_index,
                body: tx,
                ..
            } => {
                whole.push(txid);
                if bump_index.is_some() {
                    proven.insert(txid);
                }
                if Some(txid) == stream.subject() {
                    body = Some(tx);
                    subject_bump = bump_index;
                }
            }
            Element::TxidOnly { txid, .. } => alone = alone.or(Some(txid)),
        }
    }
    let subject = stream.subject();
    let over = body
        .as_ref()
        .is_some_and(|body| over_unproven(subject_bump, body, &proven));
    let mut incoming = incoming_payment(bytes, subject, &bumps, roots, body, subject_bump)?;
    incoming.whole = whole;
    incoming.spends = spends;
    incoming.by_txid_alone = alone;
    incoming.over_unproven = over;
    Ok(incoming)
}

/// Does a transaction arrive over a parent with no proof: it has no BUMP of
/// its own, and spends from a transaction that is not among the `proven`? In a
/// bundle that passes the check an unproven ancestor at any depth has an
/// unproven child down to the subject, so the parents tell it all.
pub(crate) fn over_unproven(bump: Option<u64>, body: &TxBody, proven: &HashSet<Hash32>) -> bool {
    bump.is_none() && body.inputs.iter().any(|i| !proven.contains(&i.prev))
}

/// The receive door's refusal of a subject that serializes to exactly 64
/// bytes.
pub(crate) const SIXTY_FOUR_BYTE_SUBJECT: &str =
    "a transaction of exactly 64 bytes cannot be received: a merkle path can never complete it";

/// The subject's txid, its BUMP's claim and the roots, from the scan of
/// `bytes`: the BUMPs' offsets and lengths, the subject's body and BUMP index.
fn incoming_payment(
    bytes: &[u8],
    subject: Option<Hash32>,
    bumps: &[(u64, u64)],
    roots: Vec<(u64, Hash32)>,
    body: Option<TxBody>,
    subject_bump: Option<u64>,
) -> Result<IncomingPayment> {
    let txid = subject.map(|id| display_hex(&id)).ok_or_else(|| {
        Error::ValidationError("BEEF is not AtomicBEEF (missing atomic_txid)".into())
    })?;
    let bump = subject_bump
        .and_then(|index| usize::try_from(index).ok())
        .and_then(|index| bumps.get(index))
        .and_then(|&(offset, length)| {
            let end = usize::try_from(offset.checked_add(length)?).ok()?;
            bytes.get(usize::try_from(offset).ok()?..end)
        })
        .map(MerklePath::from_binary)
        .transpose()?;
    let bump_claim = extract_bump_claim(bump.as_ref(), &txid);
    Ok(IncomingPayment {
        txid,
        body,
        roots,
        whole: Vec::new(),
        by_txid_alone: None,
        spends: CoinSpends::default(),
        over_unproven: false,
        bump_claim,
    })
}

/// `read_incoming_payment` on one reading of `bytes` kept for the
/// verification (the `a8-beef-bytes` path, #556): the subject's body stays
/// in the reading, at the index returned, until the verification is done.
pub(crate) fn read_incoming_once(
    bytes: &[u8],
) -> Result<(IncomingPayment, ReadOnce, Option<usize>)> {
    let read = read_once(bytes)?;
    let in_hand = read.elements.iter().filter_map(|element| match element {
        Element::Bump(bump) => Some(bump),
        _ => None,
    });
    let bumps: Vec<_> = in_hand.clone().map(|b| (b.offset, b.wire_len)).collect();
    let roots = in_hand.map(|b| (b.block_height, b.root)).collect();
    // The scan keeps the subject's last element, as the stream's does.
    let subject_at = read.elements.iter().rposition(
        |element| matches!(element, Element::Tx { txid, .. } if Some(*txid) == read.subject),
    );
    let subject_bump = match subject_at.map(|index| &read.elements[index]) {
        Some(Element::Tx { bump_index, .. }) => *bump_index,
        _ => None,
    };
    let mut incoming = incoming_payment(bytes, read.subject, &bumps, roots, None, subject_bump)?;
    let whole = read.elements.iter().filter_map(|element| match element {
        Element::Tx { txid, .. } => Some(*txid),
        _ => None,
    });
    incoming.whole = whole.collect();
    read.elements.iter().for_each(|e| incoming.spends.read(e));
    let proven = read.elements.iter().filter_map(|element| match element {
        Element::Tx {
            txid,
            bump_index: Some(_),
            ..
        } => Some(*txid),
        _ => None,
    });
    let subject = subject_at.map(|index| &read.elements[index]);
    if let Some(Element::Tx { body, .. }) = subject {
        incoming.over_unproven = over_unproven(subject_bump, body, &proven.collect());
    }
    incoming.by_txid_alone = read.elements.iter().find_map(|element| match element {
        Element::TxidOnly { txid, .. } => Some(*txid),
        _ => None,
    });
    Ok((incoming, read, subject_at))
}

/// An unverified merkle-proof claim lifted out of an incoming BEEF's BUMP.
///
/// "Claim" is deliberate: nothing here has been checked against a block header
/// yet. Only a successful spend verification may turn one into a
/// proof to store.
pub(crate) struct BumpClaim {
    /// Block height the BUMP asserts.
    pub(crate) height: u32,
    /// Position of `txid` in the block's transaction order, taken from the
    /// BUMP's level-0 leaf (TS parity: `bump.path[0].find(p => p.hash === txid).offset`).
    pub(crate) idx: i64,
    /// Merkle root computed from the BUMP for this txid — the value the
    /// ChainTracker must confirm.
    pub(crate) computed_root: String,
    /// Canonical BUMP binary, stored verbatim once validated.
    pub(crate) merkle_path: Vec<u8>,
}

/// Lifts the BUMP proving `txid` out of a BEEF, if it carries one.
///
/// Synchronous by design: `Beef` owns `RefCell`-bearing transactions and must
/// not be held across an await point, so every field is copied out here.
/// Returns `None` when there is no BUMP for `txid`, when the root cannot be
/// computed from it, or when `txid` is absent from the BUMP's level-0 leaves.
pub(crate) fn extract_bump_claim(bump: Option<&MerklePath>, txid: &str) -> Option<BumpClaim> {
    let bump = bump?;

    // compute_root(Some(txid)) fails unless txid is actually in the path, so a
    // malformed or unrelated BUMP is rejected right here.
    let computed_root = bsv_rs::Txid::from_hex(txid)
        .and_then(|t| bump.compute_root(Some(t)))
        .ok()?;

    // TS parity: internalizeAction.ts:465-472 — the leaf index comes from the
    // level-0 entry whose hash IS the txid; TS throws when it is missing.
    let leaf = bump.path.first()?.iter().find(|leaf| {
        leaf.hash()
            .is_some_and(|h| h.to_string().eq_ignore_ascii_case(txid))
    })?;
    let idx = i64::try_from(leaf.offset).ok()?;

    Some(BumpClaim {
        height: bump.block_height,
        idx,
        computed_root: computed_root.to_string(),
        merkle_path: bump.to_binary().ok()?,
    })
}

#[cfg(test)]
mod tests {
    use super::{read_incoming_once, read_incoming_payment};
    use bsv_rs::script::{LockingScript, UnlockingScript};
    use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
    use bsv_rs::Txid;

    /// Spends `of`.0 into one output of a script of `script` bytes: four make
    /// it 64.
    fn spends(of: &str, script: usize) -> Transaction {
        let mut tx = Transaction::new();
        let mut input = TransactionInput::new(Txid::from_hex(of).unwrap(), 0);
        input.unlocking_script = Some(UnlockingScript::from_binary(&[]).unwrap());
        tx.inputs_mut().push(input);
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(1_000),
            locking_script: LockingScript::from_binary(&vec![0x51; script]).unwrap(),
            change: false,
        });
        tx
    }

    /// A parent of exactly 64 bytes that the bundle carries with a path counts
    /// as one with no proof, by each reader: the library answers such an entry
    /// as one with no path. One of 65 bytes counts as proven.
    #[test]
    fn a_parent_of_64_bytes_with_a_path_is_no_proven_parent() {
        for (script, over) in [(4, true), (5, false)] {
            let parent = spends(&"33".repeat(32), script);
            let raw = parent.to_binary();
            assert_eq!(raw.len(), 60 + script);
            let child = spends(&parent.id(), 5);
            let mut beef = Beef::new();
            let id = Txid::from_hex(&parent.id()).unwrap();
            let bump = beef.merge_bump(MerklePath::from_coinbase_txid(id, 700_000));
            beef.merge_raw_tx(raw, Some(bump)).unwrap();
            beef.merge_raw_tx(child.to_binary(), None).unwrap();
            let named = beef.find_txid(id).unwrap().bump_index_as_written();
            assert_eq!(named, Some(bump), "the bundle's bytes carry the path");
            let mut subject = hex::decode(child.id()).unwrap();
            subject.reverse();
            let bytes = [&[1; 4][..], &subject, &beef.to_binary().unwrap()].concat();

            let read = read_incoming_payment(&bytes).unwrap();
            assert_eq!(read.over_unproven, over, "{script}: at the door");
            let (read, ..) = read_incoming_once(&bytes).unwrap();
            assert_eq!(read.over_unproven, over, "{script}: read once");
            #[cfg(feature = "sqlite")]
            assert_eq!(
                crate::storage::sqlx::read_bundle(&bytes, &child.id()),
                Some(over),
                "{script}: from the store"
            );
        }
    }
}
