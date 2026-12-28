//! #502: each overlay output's chain evidence verified with the tracker
//! before its token is read and fenced after the certificate's crypto, as
//! the reference's `IdentityEvidenceVerifier.parse` verifies it
//! (ts-stack@edf6e03 `identityUtils.ts:600-635`); before #502 the door read
//! the token from any BEEF and asked no tracker.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use bsv_rs::block::ChainParams;
use bsv_rs::overlay::OutputListItem;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::beef_stream::ChainTip;
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError, TransactionInput};

use super::super::fixture::{
    beef, key, proven, proven_at, published, record_json, revealed, token, transaction, HEIGHT,
};
use super::{overlay_certificates, OverlayCertificate, EVIDENCE_LIMIT};
use crate::spend_verifier::{DOOR_WORK_BUDGET, WORK_OVERRIDE};

/// Holds every root but those at `refused`, and none after its opening
/// `holds` answers; its height is `height`.
struct Tracker {
    refused: u32,
    holds: usize,
    asked: AtomicUsize,
    height: u32,
}

fn tracker() -> Tracker {
    Tracker {
        refused: 0,
        holds: usize::MAX,
        asked: AtomicUsize::new(0),
        height: HEIGHT + 1000,
    }
}

#[async_trait]
impl ChainTracker for Tracker {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        let n = self.asked.fetch_add(1, Ordering::SeqCst);
        Ok(height != self.refused && n < self.holds)
    }

    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        Ok(self.height)
    }
}

async fn alice(serial: u8) -> OverlayCertificate {
    revealed(&key(9), &key(8), [serial; 32], &[("name", "Alice")]).await
}

fn alices_token(record: &OverlayCertificate) -> LockingScript {
    token(&key(8), record_json(record))
}

fn at(beef: Vec<u8>, output_index: u32) -> OutputListItem {
    OutputListItem::new(beef, output_index)
}

/// The serials the door keeps from `outputs` against `tracker`.
async fn kept(outputs: Vec<OutputListItem>, tracker: &dyn ChainTracker) -> Vec<String> {
    let answer = overlay_certificates(outputs, tracker, &ChainParams::mainnet()).await;
    let serial = |c: OverlayCertificate| c.serial_number;
    answer.unwrap().into_iter().map(serial).collect()
}

/// `bad` is dropped from an answer beside a good output.
async fn only_the_good_output(bad: OutputListItem, tracker: &Tracker) {
    let good = alice(3).await;
    let answer = kept(vec![bad, published(&good)], tracker).await;
    assert_eq!(answer, vec![good.serial_number]);
}

/// The coordinator's `isValidRootForHeight` (`TransactionEvidenceCoordinator.ts:317-327`):
/// the subject's own token, proven at a height whose root the tracker does
/// not hold, is dropped.
#[tokio::test]
async fn an_output_whose_root_the_tracker_refuses_is_dropped() {
    let tx = transaction(alices_token(&alice(2).await));
    let tracker = Tracker {
        refused: HEIGHT + 1,
        ..tracker()
    };
    only_the_good_output(at(proven(&tx, HEIGHT + 1), 0), &tracker).await;
}

/// `assertUnconfirmedGraph` (`TransactionEvidence.ts:155-177`): the token's
/// transaction unproven and its parent not in the BEEF, or an unproven
/// transaction with no input and no proof (the base's fixture), is no
/// evidence; before #502 each was decoded.
#[tokio::test]
async fn an_output_without_its_chain_in_its_beef_is_dropped() {
    let record = alice(2).await;
    let orphan = transaction(alices_token(&record));
    let mut beef = Beef::new();
    beef.merge_raw_tx(orphan.to_binary(), None).unwrap();
    only_the_good_output(at(beef.to_binary().unwrap(), 0), &tracker()).await;
    let mut bare = transaction(alices_token(&record));
    bare.inputs_mut().clear();
    only_the_good_output(at(bare.to_beef(true).unwrap(), 0), &tracker()).await;
    only_the_good_output(at(vec![], 0), &tracker()).await;
}

/// `loadEvidenceTransaction` (`TransactionEvidence.ts:118-121`): an Atomic
/// BEEF naming the token's transaction, which it does not carry, is dropped.
#[tokio::test]
async fn an_output_whose_transaction_is_not_in_its_beef_is_dropped() {
    let record = alice(2).await;
    let named = transaction(alices_token(&record));
    let mut subject = hex::decode(named.id()).unwrap();
    subject.reverse();
    let other = proven(&transaction(alices_token(&alice(4).await)), HEIGHT);
    let atomic = [&[1, 1, 1, 1][..], &subject, &other].concat();
    only_the_good_output(at(atomic, 0), &tracker()).await;
}

/// `loadEvidenceTransaction` (:126): an output index past the transaction's
/// outputs is dropped.
#[tokio::test]
async fn an_output_index_past_the_outputs_is_dropped() {
    let good = alice(2).await;
    let past = published(&good).beef;
    only_the_good_output(at(past, 1), &tracker()).await;
}

/// The fence after the certificate's crypto (`identityUtils.ts:611-612`,
/// the coordinator's `recheck`, :505-533): a root the tracker held on the
/// earlier pass and no longer holds drops the output.
#[tokio::test]
async fn an_output_whose_root_is_gone_at_the_fence_is_dropped() {
    let good = alice(2).await;
    let once = Tracker {
        holds: 1,
        ..tracker()
    };
    assert!(kept(vec![published(&good)], &once).await.is_empty());
    assert_eq!(once.asked.load(Ordering::SeqCst), 2);
    let always = tracker();
    assert_eq!(
        kept(vec![published(&good)], &always).await,
        vec![good.serial_number]
    );
}

/// Answers a root ask by its pass: `opening` until the evidence reads the
/// tracker's mining tip, which it does once its opening pass has held every
/// root (`held_roots`), and `fence` after; counts each pass's asks.
struct Flipping {
    opening: bool,
    fence: bool,
    tip_read: AtomicBool,
    asks: [AtomicUsize; 2],
}

fn flipping(opening: bool, fence: bool) -> Flipping {
    Flipping {
        opening,
        fence,
        tip_read: AtomicBool::new(false),
        asks: Default::default(),
    }
}

impl Flipping {
    /// The asks of the opening pass and of the fence.
    fn asks(&self) -> (usize, usize) {
        let [opening, fence] = &self.asks;
        (opening.load(Ordering::SeqCst), fence.load(Ordering::SeqCst))
    }
}

#[async_trait]
impl ChainTracker for Flipping {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        _height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        let fenced = self.tip_read.load(Ordering::SeqCst);
        self.asks[usize::from(fenced)].fetch_add(1, Ordering::SeqCst);
        Ok(if fenced { self.fence } else { self.opening })
    }

    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 1000)
    }

    async fn mining_tip(&self) -> std::result::Result<Option<ChainTip>, ChainTrackerError> {
        self.tip_read.store(true, Ordering::SeqCst);
        Ok(None)
    }
}

/// #519: the opening ask's own witness. A root the tracker refuses at the
/// opening pass, and would hold at the fence, drops the output at the
/// opening: one ask, the fence never asked (asks (1, 0)). That no decode ran
/// before the opening ask is the undecodable-token sibling's; that none runs
/// after the refusal is the code's order (`verify(..)?` returns early),
/// which no test counts without a decode seam. Red where the opening's
/// answer is not taken, since the fence would then hold the root and keep
/// the output.
#[tokio::test]
async fn an_output_whose_root_is_refused_at_the_opening_is_dropped_before_its_token() {
    let good = alice(2).await;
    let tracker = flipping(false, true);
    assert!(kept(vec![published(&good)], &tracker).await.is_empty());
    assert_eq!(tracker.asks(), (1, 0));
}

/// #519, the sibling: an output whose token does not decode (`OP_EQUAL`,
/// no `PushDrop`), its root refused at the opening, is dropped at the opening
/// ask, before the tracker's tip is read, and the decode never ran ahead of
/// it. Red where the token is decoded before the evidence (the pre-#502
/// order: the decode refuses, no root asked), and red where the opening's
/// answer is not taken (the tip read, the output then refused at its token).
#[tokio::test]
async fn an_undecodable_token_whose_root_is_refused_at_the_opening_is_never_decoded() {
    let script = LockingScript::from_hex("87").unwrap();
    assert!(super::super::decode::decode_identity_output(&script).is_err());
    let tracker = flipping(false, true);
    assert!(kept(vec![at(beef(script), 0)], &tracker).await.is_empty());
    assert_eq!(tracker.asks(), (1, 0), "a decode ahead of the opening ask");
    let tip_read = tracker.tip_read.load(Ordering::SeqCst);
    assert!(!tip_read, "the opening's refusal not taken");
}

/// The other way round: a root the tracker holds at the opening and refuses
/// at the fence drops the output at the fence, one ask in each pass, the
/// fence reached only past the token's decode and the certificate's crypto.
#[tokio::test]
async fn an_output_whose_root_is_held_at_the_opening_is_dropped_at_the_fence() {
    let good = alice(2).await;
    let tracker = flipping(true, false);
    assert_eq!(
        kept(vec![published(&good)], &tracker).await,
        Vec::<String>::new()
    );
    assert_eq!(tracker.asks(), (1, 1));
}

/// `MerklePath.verify` (`MerklePath.ts:488-497`): the token's transaction at
/// its block's offset 0 is kept only 100 blocks deep.
#[tokio::test]
async fn a_coinbase_output_is_kept_only_100_blocks_deep() {
    let good = alice(2).await;
    let tx = transaction(alices_token(&good));
    let output = at(proven_at(&tx, HEIGHT, 0), 0);
    for (height, expected) in [(HEIGHT + 99, 0), (HEIGHT + 100, 1)] {
        let tracker = Tracker {
            height,
            ..tracker()
        };
        assert_eq!(kept(vec![output.clone()], &tracker).await.len(), expected);
    }
}

/// `queryOverlayEvidence`'s intake (`identityUtils.ts:422-437`): an answer
/// of 513 outputs is refused whole, the lookup's `limit`.
#[tokio::test]
async fn an_answer_past_the_output_limit_is_refused() {
    let outputs = vec![at(vec![0], 0); 513];
    let error = overlay_certificates(outputs, &tracker(), &ChainParams::mainnet())
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("Service error: {EVIDENCE_LIMIT}")
    );
}

/// The unproven spend judged under the network's word (`tx.verify`,
/// `TransactionEvidenceCoordinator.ts:345-350`): the token's transaction
/// spending its proven parent's `OP_EQUAL` with `1 1` is kept, with `1 2`
/// dropped.
#[tokio::test]
async fn an_unproven_output_is_kept_only_when_its_spend_verifies() {
    let good = alice(2).await;
    let parent = transaction(LockingScript::from_hex("87").unwrap());
    let mut answer = Vec::new();
    for unlocking in ["5151", "5152"] {
        let mut child = transaction(alices_token(&good));
        let mut input = TransactionInput::new(crate::tid(&parent.id()), 0);
        input.set_unlocking_script(bsv_rs::script::UnlockingScript::from_hex(unlocking).unwrap());
        *child.inputs_mut() = vec![input];
        let mut beef = Beef::from_binary(&proven(&parent, HEIGHT)).unwrap();
        beef.merge_raw_tx(child.to_binary(), None).unwrap();
        answer.push(
            kept(vec![at(beef.to_binary().unwrap(), 0)], &tracker())
                .await
                .len(),
        );
    }
    assert_eq!(answer, vec![1, 0]);
}

/// Alice's token in a transaction spending outputs 0 to `inputs - 1` of
/// `parent` (each `OP_EQUAL`) with `1 1`, unproven, beside its proven parent.
async fn spending(parent: &bsv_rs::transaction::Transaction, inputs: u32) -> OutputListItem {
    spending_at(parent, inputs, HEIGHT).await
}

/// `1 1` spending output `vout` of `parent`.
fn equal_input(parent: &bsv_rs::transaction::Transaction, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(crate::tid(&parent.id()), vout);
    input.set_unlocking_script(bsv_rs::script::UnlockingScript::from_hex("5151").unwrap());
    input
}

/// [`spending`] with `parent` proven at `height`.
async fn spending_at(
    parent: &bsv_rs::transaction::Transaction,
    inputs: u32,
    height: u32,
) -> OutputListItem {
    let mut child = transaction(alices_token(&alice(2).await));
    *child.inputs_mut() = (0..inputs).map(|vout| equal_input(parent, vout)).collect();
    let mut beef = Beef::from_binary(&proven(parent, height)).unwrap();
    beef.merge_raw_tx(child.to_binary(), None).unwrap();
    at(beef.to_binary().unwrap(), 0)
}

/// #1076: a coin proven below Genesis is held back at this door by its height
/// alone: bsv-rs 0.12 answers that its spend is valid, and the output is
/// dropped as it was when bsv-rs judged none. At the Genesis height it is kept.
#[tokio::test]
async fn an_output_resting_on_a_pre_genesis_coin_is_dropped() {
    let genesis = ChainParams::mainnet().genesis_height;
    let parent = transaction(LockingScript::from_hex("87").unwrap());
    let mut answer = Vec::new();
    for height in [genesis - 1, genesis] {
        let output = spending_at(&parent, 1, height).await;
        answer.push(kept(vec![output], &tracker()).await.len());
    }
    assert_eq!(answer, vec![0, 1]);
}

/// #1076: an unproven transaction in the confiscation form (its first output's
/// script begins `00 6a 04 63 66 74 78`) is valid only on a node's whitelist,
/// so bsv-rs's reader declines it since 0.12 and the output is dropped. One
/// byte away from the form, the same output is kept.
#[tokio::test]
async fn an_unproven_confiscation_form_is_no_evidence() {
    let parent = transaction(LockingScript::from_hex("87").unwrap());
    let mut answer = Vec::new();
    for marker in ["006a0463667478", "006a0463667479"] {
        let mut child = transaction(LockingScript::from_hex(marker).unwrap());
        child.outputs_mut()[0].satoshis = Some(0);
        let token = transaction(alices_token(&alice(2).await));
        child.outputs_mut().push(token.outputs()[0].clone());
        *child.inputs_mut() = vec![equal_input(&parent, 0)];
        let mut beef = Beef::from_binary(&proven(&parent, HEIGHT)).unwrap();
        beef.merge_raw_tx(child.to_binary(), None).unwrap();
        let output = at(beef.to_binary().unwrap(), 1);
        answer.push(kept(vec![output], &tracker()).await.len());
    }
    assert_eq!(answer, vec![0, 1]);
}

/// #1076: the pre-Genesis coin is heard in its place among the inputs, as it
/// was when bsv-rs answered it: behind an input past the work budget the
/// answer is refused by the budget; ahead of it the output is dropped.
#[tokio::test]
async fn a_pre_genesis_coin_is_heard_in_its_inputs_order() {
    let early = transaction(LockingScript::from_hex("87").unwrap());
    let mut late = early.clone();
    late.set_lock_time(1);
    let genesis = ChainParams::mainnet().genesis_height;
    for (early_ahead, refused) in [(true, false), (false, true)] {
        let mut child = transaction(alices_token(&alice(2).await));
        let mut parents = [&early, &late];
        if !early_ahead {
            parents.reverse();
        }
        *child.inputs_mut() = parents.map(|parent| equal_input(parent, 0)).to_vec();
        let mut beef = Beef::from_binary(&proven(&early, genesis - 1)).unwrap();
        beef.merge_beef(&Beef::from_binary(&proven(&late, HEIGHT)).unwrap())
            .unwrap();
        beef.merge_raw_tx(child.to_binary(), None).unwrap();
        let answer = answer_under(at(beef.to_binary().unwrap(), 0), 0).await;
        match answer {
            Ok(kept) => assert!(!refused && kept == 0, "early ahead: {early_ahead}"),
            Err(error) => assert!(refused && error.to_string().contains(EVIDENCE_LIMIT)),
        }
    }
}

/// The door's answer on `output` with the doors' policy's per-transaction
/// figure lowered to `limit` through the test seam.
async fn answer_under(output: OutputListItem, limit: u64) -> crate::Result<usize> {
    let budget = DOOR_WORK_BUDGET.with_per_transaction(Some(limit));
    WORK_OVERRIDE.with(|cell| cell.set(Some(budget)));
    let answer = overlay_certificates(vec![output], &tracker(), &ChainParams::mainnet()).await;
    WORK_OVERRIDE.with(|cell| cell.set(None));
    answer.map(|kept| kept.len())
}

/// The evidence judges an unproven transaction under both figures of the
/// doors' one policy (`DOOR_WORK_BUDGET`, bsv-rs's `WorkBudget`), as the
/// doors do: two inputs that each fit the transaction figure but together
/// pass it are not judged, and the answer is refused naming the budget, while
/// twice the figure keeps the output. No test could spend 2^31, so the figure
/// is lowered through `WORK_OVERRIDE` (test builds only).
#[tokio::test]
async fn an_answer_past_the_transaction_work_budget_is_refused() {
    let mut parent = transaction(LockingScript::from_hex("87").unwrap());
    let lone = parent.outputs()[0].clone();
    parent.outputs_mut().push(lone);
    let fits = {
        let mut limit = 0;
        while answer_under(spending(&parent, 1).await, limit)
            .await
            .is_err()
        {
            limit += 1;
            assert!(limit < 1024, "one input's spend never fit");
        }
        limit
    };
    let refused = answer_under(spending(&parent, 2).await, fits).await;
    let text = refused.unwrap_err().to_string();
    let named = format!("exceeded transaction work budget {fits} units");
    assert!(
        text.contains(EVIDENCE_LIMIT) && text.contains(&named),
        "{text}"
    );
    let kept = answer_under(spending(&parent, 2).await, 2 * fits).await;
    assert_eq!(kept.unwrap(), 1);
}

/// #972: a spend that needs more than the evidence's 16 MiB of script memory
/// was not judged, so its output is not dropped as one that failed: the
/// answer is refused, naming the budget, the good output beside it too.
#[tokio::test]
async fn an_answer_past_the_script_memory_budget_is_refused() {
    // 101 elements of 200,000 bytes.
    let copies = format!("{}{}", "76".repeat(100), "75".repeat(100));
    let parent = transaction(LockingScript::from_hex(&copies).unwrap());
    let mut push = vec![0x4e];
    push.extend(200_000u32.to_le_bytes());
    push.extend([1; 200_000]);
    let mut input = TransactionInput::new(crate::tid(&parent.id()), 0);
    input.set_unlocking_script(bsv_rs::script::UnlockingScript::from_binary(&push).unwrap());
    let mut child = transaction(alices_token(&alice(2).await));
    *child.inputs_mut() = vec![input];
    let mut beef = Beef::from_binary(&proven(&parent, HEIGHT)).unwrap();
    beef.merge_raw_tx(child.to_binary(), None).unwrap();
    let outputs = vec![published(&alice(3).await), at(beef.to_binary().unwrap(), 0)];
    let answer = overlay_certificates(outputs, &tracker(), &ChainParams::mainnet()).await;
    assert_eq!(
        answer.map(|kept| kept.len()).unwrap_err().to_string(),
        format!("Service error: {EVIDENCE_LIMIT}: Stack memory usage has exceeded 16777216 bytes")
    );
}

/// What the 16 MiB counts (#972): `bsv-rs` counts 32 bytes for each stack
/// element and each opcode beside the elements' bytes; the reference's figure
/// of the same name is counted differently. This valid spend, one element of
/// 100 bytes copied 100,000 times (10 MB of elements), refuses the answer; at
/// 80,000 copies the answer is kept.
#[tokio::test]
async fn many_small_elements_reach_the_budget_by_their_count_too() {
    for (copies, kept) in [(80_000usize, true), (100_000, false)] {
        let lock = format!("{}{}", "76".repeat(copies), "6d".repeat(copies / 2));
        let parent = transaction(LockingScript::from_hex(&lock).unwrap());
        let mut push = vec![0x4c, 100];
        push.extend([1; 100]);
        let mut input = TransactionInput::new(crate::tid(&parent.id()), 0);
        input.set_unlocking_script(bsv_rs::script::UnlockingScript::from_binary(&push).unwrap());
        let mut child = transaction(alices_token(&alice(2).await));
        *child.inputs_mut() = vec![input];
        let mut beef = Beef::from_binary(&proven(&parent, HEIGHT)).unwrap();
        beef.merge_raw_tx(child.to_binary(), None).unwrap();
        assert!(100 * (copies + 1) < 16 * 1024 * 1024);
        let outputs = vec![published(&alice(3).await), at(beef.to_binary().unwrap(), 0)];
        let answer = overlay_certificates(outputs, &tracker(), &ChainParams::mainnet()).await;
        match answer {
            Ok(certificates) => assert!(kept && certificates.len() == 2, "{copies}"),
            Err(error) => {
                let text = error.to_string();
                assert!(!kept, "{copies}: {text}");
                assert!(
                    text.ends_with("memory usage has exceeded 16777216 bytes"),
                    "{text}"
                );
            }
        }
    }
}

/// The subject the reader picks from `output`'s BEEF: its Atomic txid, else
/// its last entry's.
fn subject(output: &OutputListItem) -> String {
    let beef = Beef::from_binary(&output.beef).unwrap();
    let last = beef.txs().last().map(|entry| entry.txid());
    beef.atomic_txid.or(last).unwrap().to_string()
}

/// `output` with its `txid` member set to `txid`.
fn naming(mut output: OutputListItem, txid: Option<String>) -> OutputListItem {
    output.txid = txid;
    output
}

/// `loadEvidenceTransaction` (ts-stack@a970d46
/// `sdk/src/transaction/TransactionEvidence.ts:123-125`): an output whose
/// `txid` names a transaction other than the subject the reader picked is
/// dropped, the rest of the answer kept. Red before this check: the reader
/// never read the output's `txid` and kept the certificate.
#[tokio::test]
async fn an_output_whose_txid_names_another_transaction_is_dropped() {
    let other = transaction(alices_token(&alice(4).await)).id();
    let output = naming(published(&alice(2).await), Some(other));
    only_the_good_output(output, &tracker()).await;
}

/// Each form of the output's `txid` as the reference reads it
/// (`TransactionEvidence.ts:123-125`): absent, the subject's, or the
/// subject's in upper case keeps the output (the hint is compared in lower
/// case); empty, or a text that is no txid, drops it.
#[tokio::test]
async fn an_outputs_txid_is_read_as_the_reference_reads_it() {
    let record = alice(2).await;
    let own = subject(&published(&record));
    for (txid, keeps) in [
        (None, true),
        (Some(own.clone()), true),
        (Some(own.to_uppercase()), true),
        (Some(String::new()), false),
        (Some("not a txid".to_string()), false),
    ] {
        let output = naming(published(&record), txid.clone());
        let answer = kept(vec![output], &tracker()).await;
        assert_eq!(answer.len(), usize::from(keeps), "txid {txid:?}");
    }
}
