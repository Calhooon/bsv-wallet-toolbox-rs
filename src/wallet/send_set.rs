//! The post of a signed action and the transactions its call names in
//! `sendWith`, one function for both doors (`createAction` with
//! `signAndProcess`, and `signAction`).
//!
//! The process step queues the action and each named transaction that is
//! the caller's own `noSend` action (`sending`, its request `unsent`, every
//! request of the set under one batch). This post carries the action and
//! those named transactions in ONE post, as the reference's storage
//! `processAction` shares `[...sendWith, txid]` in one `postBeef`
//! (ts-stack 57c5f130 `storage/methods/processAction.ts` 124, 148;
//! `attemptToPostReqsToNetwork.ts` 51), and records each txid's word.
//! A named txid the process step did not move in this call (one already
//! `sending`, one not the caller's, one unknown) is not carried: its entry
//! is the process step's answer.

use std::collections::{HashMap, HashSet};

use bsv_rs::transaction::Beef;

use crate::services::{PostBeefResult, WalletServices};
use crate::storage::broadcast::{classify_broadcast_results, classify_for_txid, BroadcastOutcome};
use crate::storage::{FindProvenTxReqsArgs, SendWithResult, WalletStorageProvider};

/// The named transactions the process step moved to `sending` in this call:
/// an entry `sending` whose request carries the action's own batch. One whose
/// request holds other bytes than its own stays queued.
async fn moved_in_this_call<S: WalletStorageProvider>(
    storage: &S,
    txid: &str,
    results: Option<&[SendWithResult]>,
) -> Vec<(String, Vec<u8>, Vec<u8>)> {
    let named: Vec<String> = results
        .unwrap_or_default()
        .iter()
        .filter(|entry| entry.txid != txid && entry.status == "sending")
        .map(|entry| entry.txid.clone())
        .collect();
    if named.is_empty() {
        return Vec::new();
    }
    let mut asked = named.clone();
    asked.push(txid.to_string());
    let reqs = match storage
        .find_proven_tx_reqs(FindProvenTxReqsArgs {
            txids: Some(asked),
            ..Default::default()
        })
        .await
    {
        Ok(reqs) => reqs,
        Err(e) => {
            tracing::warn!(txid = %txid, error = %e, "The named transactions' requests were not read: the action is posted alone, they stay queued");
            return Vec::new();
        }
    };
    let Some(batch) = reqs
        .iter()
        .find(|req| req.txid == txid)
        .and_then(|req| req.batch.clone())
    else {
        return Vec::new();
    };
    named
        .into_iter()
        .filter_map(|named| {
            let req = reqs
                .iter()
                .find(|req| req.txid == named && req.batch.as_deref() == Some(batch.as_str()))?;
            let own = |raw: &Vec<u8>| crate::proof_leaf::hashes_to(raw, &named);
            let raw = req.raw_tx.clone().filter(own)?;
            let input = req.input_beef.clone().filter(|beef| !beef.is_empty())?;
            Some((named, raw, input))
        })
        .collect()
}

/// Keeps the transactions of `beef` that `roots` need: the roots and their
/// ancestors held in it (BRC-62: a BEEF carries its subjects' dependency
/// graph). BUMPs are left intact.
pub(crate) fn keep_ancestor_closure(beef: &mut Beef, roots: &[String]) {
    let by_id: HashMap<String, usize> = beef
        .txs()
        .iter()
        .enumerate()
        .map(|(i, t)| (t.txid().to_string(), i))
        .collect();
    let mut keep: HashSet<String> = HashSet::new();
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        if !keep.insert(id.clone()) {
            continue;
        }
        if let Some(tx) = by_id.get(&id).and_then(|&idx| beef.txs()[idx].tx()) {
            for input in tx.inputs() {
                if let Ok(source) = input.get_source_txid().map(|t| t.to_string()) {
                    if by_id.contains_key(&source) {
                        stack.push(source);
                    }
                }
            }
        }
    }
    beef.retain_txs(|t| keep.contains(&t.txid().to_string()));
}

/// The transactions `beef` carries the bytes of.
pub(super) fn carried_whole(beef: &Beef) -> Vec<String> {
    let whole = beef.txs().iter().filter(|tx| !tx.is_txid_only());
    whole.map(|tx| tx.txid().to_string()).collect()
}

/// The action's broadcast BEEF with each moved named transaction and its
/// stored ancestry merged in, and the txids it names (the named ones in
/// call order, then the action). A named transaction whose bytes do not
/// merge is left out and stays queued for the send-waiting task. What the
/// set carries whole is covered by `in_flight`; what the action's own BEEF
/// does, its caller covered.
fn the_set(
    txid: &str,
    beef_bytes: &[u8],
    named: Vec<(String, Vec<u8>, Vec<u8>)>,
    in_flight: &crate::storage::PostInFlight,
) -> (Vec<u8>, Vec<String>) {
    let alone = || (beef_bytes.to_vec(), vec![txid.to_string()]);
    if named.is_empty() {
        return alone();
    }
    let Ok(mut beef) = Beef::from_binary(beef_bytes) else {
        return alone();
    };
    let mut txids = Vec::new();
    for (named, raw, input) in named {
        let mut merged = beef.clone();
        let fits = Beef::from_binary(&input)
            .map_err(|e| e.to_string())
            .and_then(|input| merged.merge_beef(&input).map_err(|e| e.to_string()))
            .and_then(|()| {
                merged
                    .merge_raw_tx(raw, None)
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            });
        match fits {
            Ok(()) => {
                beef = merged;
                txids.push(named);
            }
            Err(e) => {
                tracing::warn!(txid = %named, error = %e, "A named transaction's stored bytes did not merge: it stays queued");
            }
        }
    }
    if txids.is_empty() {
        return alone();
    }
    txids.push(txid.to_string());
    // The merges name a path on an entry no path proves (BRC-237).
    crate::proof_leaf::unlink_unprovable(&mut beef);
    keep_ancestor_closure(&mut beef, &txids);
    beef.sort_txs();
    if beef.txs().iter().all(|tx| !tx.is_txid_only()) {
        beef.version = bsv_rs::transaction::BEEF_V1;
    }
    // The action moves last before the write; either refusal posts it alone.
    match action_last(&mut beef, txid).and_then(|()| beef.to_binary()) {
        Ok(bytes) => {
            in_flight.cover(&carried_whole(&beef));
            (bytes, txids)
        }
        Err(e) => {
            tracing::warn!(txid = %txid, error = %e, "The set's BEEF was not written: the action is posted alone");
            alone()
        }
    }
}

/// Posts the signed action `txid` (its broadcast BEEF `beef_bytes`) with
/// every named transaction the process step moved to `sending` in this
/// call, in one post, then records each txid's word
/// (`update_transaction_status_after_post`, a store fault logged, never
/// the call's error) and marks each accepted entry `unproven`. A
/// broadcaster's word is never an error to the caller (bsv-stack-lean
/// #66): every outcome but a success leaves the transaction `sending` and
/// the monitor re-asks on the cadence.
///
/// `in_flight` is the caller's guard of this post (#945), taken before the
/// store wrote the post's start, which extended it to everything that
/// start marked as leaving. What the bundle carries whole is covered once
/// more where it is built (the same set, unless it was built otherwise): the
/// action's by the caller, the set's in [`the_set`]. The caller drops the
/// guard after this returns, the words written.
pub(super) async fn post_action_with_named<S, V>(
    storage: &S,
    services: &V,
    txid: &str,
    beef_bytes: &[u8],
    send_with_results: &mut Option<Vec<SendWithResult>>,
    in_flight: &crate::storage::PostInFlight,
) where
    S: WalletStorageProvider,
    V: WalletServices,
{
    let named = moved_in_this_call(storage, txid, send_with_results.as_deref()).await;
    let (beef, txids) = the_set(txid, beef_bytes, named, in_flight);
    in_flight.cover(&txids);
    tracing::debug!(txid = %txid, txids = ?txids, beef_len = beef.len(), "Posting the action and its named transactions");
    let (words, fault): (Vec<PostBeefResult>, Option<String>) =
        match services.post_beef(&beef, &txids).await {
            Ok(words) => (words, None),
            Err(e) => (Vec::new(), Some(e.to_string())),
        };
    for posted in &txids {
        let outcome = outcome_of(posted, txids.len(), &words, fault.as_deref());
        let report = super::wallet::record_post(
            storage,
            posted,
            &outcome,
            (&words, fault.as_deref()),
            send_with_results,
        );
        in_flight.present(report).await;
    }
}

/// One posted txid's outcome: the fault when no broadcaster answered, the
/// whole word for a post naming one txid, else the word selected for it; a
/// success is the txid's only where an entry names it with an accepting
/// word (`classify_for_txid`'s rule).
fn outcome_of(
    posted: &str,
    named: usize,
    words: &[PostBeefResult],
    fault: Option<&str>,
) -> BroadcastOutcome {
    let outcome = match fault {
        Some(fault) => BroadcastOutcome::ServiceError {
            details: vec![fault.to_string()],
        },
        None if named == 1 => match classify_broadcast_results(words) {
            BroadcastOutcome::Success => classify_for_txid(words, posted),
            outcome => outcome,
        },
        None => classify_for_txid(words, posted),
    };
    if matches!(outcome, BroadcastOutcome::Success) {
        tracing::info!(txid = %posted, "Transaction broadcast successfully");
    } else {
        tracing::warn!(txid = %posted, outcome = ?outcome, "Broadcast not taken: a hint, re-asked via SendWaitingTask");
    }
    outcome
}

/// Moves the action to the end of the BEEF when nothing in it spends the
/// action: a broadcaster reads a BEEF's last transaction as its subject,
/// and the post names the action last (`txids.last()`), as the reference's
/// `[...sendWith, txid]`. The entry's bytes are read before the cut, so a
/// refusal leaves the bundle as it was.
fn action_last(beef: &mut Beef, txid: &str) -> bsv_rs::Result<()> {
    let spends_it = beef.txs().iter().any(|t| {
        t.tx().is_some_and(|tx| {
            tx.inputs()
                .iter()
                .any(|input| input.get_source_txid().is_ok_and(|source| source == txid))
        })
    });
    if spends_it {
        return Ok(());
    }
    // MIGRATION-0.9 row 7: an entry moves to the end by its bytes and its
    // BUMP index, cut out with `retain_txs` and merged back.
    let Some(id) = crate::txid_text::txid_of(txid) else {
        return Ok(());
    };
    let Some((raw, index)) = beef
        .find_txid(id)
        .and_then(|t| Some((t.raw_tx_or_compute()?, t.bump_index())))
    else {
        return Ok(());
    };
    bsv_rs::transaction::BeefTx::from_raw_tx(raw.clone(), index)?;
    beef.retain_txs(|t| t.txid() != id);
    beef.merge_raw_tx(raw, index).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::{action_last, the_set};
    #[cfg(feature = "sqlite")]
    use super::{moved_in_this_call, SendWithResult};
    use bsv_rs::script::{LockingScript, UnlockingScript};
    use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};

    /// A transaction spending `source`'s output 0, paying one output.
    fn spending(source: &str) -> Transaction {
        let mut tx = Transaction::new();
        let mut input = TransactionInput::new(crate::tid(source), 0);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(1_000),
            locking_script: LockingScript::from_hex("51").unwrap(),
            change: false,
        });
        tx
    }

    /// Of two named payments this call queued, the one whose request holds
    /// another transaction's bytes is not carried.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn a_named_payment_is_carried_by_its_own_bytes_alone() {
        use crate::WalletStorageWriter;
        let store = crate::StorageSqlx::in_memory().await.unwrap();
        store.migrate("test", &"0".repeat(64)).await.unwrap();
        let [action, good, other] = ["11", "22", "33"].map(|s| spending(&s.repeat(32)));
        let wrong = "44".repeat(32);
        for (txid, raw) in [
            (action.id(), action.to_binary()),
            (good.id(), good.to_binary()),
            (wrong.clone(), other.to_binary()),
        ] {
            let request = "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef, batch, \
                 history, notify, created_at, updated_at) \
                 VALUES (?, 'unsent', ?, x'01', 'b', '{}', '{}', ?3, ?3)";
            let request = sqlx::query(request).bind(txid).bind(raw);
            let request = request.bind(chrono::Utc::now());
            request.execute(store.writer()).await.unwrap();
        }
        let entry = |txid: &str| SendWithResult {
            txid: txid.to_string(),
            status: "sending".to_string(),
        };
        let results = [entry(&good.id()), entry(&wrong)];
        let moved = moved_in_this_call(&store, &action.id(), Some(&results)).await;
        assert_eq!(moved, vec![(good.id(), good.to_binary(), vec![1])]);
    }

    /// The action ends the BEEF, the subject a broadcaster reads, after a
    /// named payment held behind it.
    #[test]
    fn the_action_is_the_beefs_last_transaction() {
        let action = spending(&"11".repeat(32));
        let payment = spending(&"22".repeat(32));
        let mut beef = Beef::new();
        beef.merge_raw_tx(action.to_binary(), None).unwrap();
        beef.merge_raw_tx(payment.to_binary(), None).unwrap();
        action_last(&mut beef, &action.id()).unwrap();
        let order: Vec<String> = beef.txs().iter().map(|t| t.txid().to_string()).collect();
        assert_eq!(order, vec![payment.id(), action.id()]);
    }

    /// A payment that spends the action stays after it.
    #[test]
    fn a_payment_spending_the_action_stays_after_it() {
        let action = spending(&"11".repeat(32));
        let payment = spending(&action.id());
        let mut beef = Beef::new();
        beef.merge_raw_tx(action.to_binary(), None).unwrap();
        beef.merge_raw_tx(payment.to_binary(), None).unwrap();
        action_last(&mut beef, &action.id()).unwrap();
        let order: Vec<String> = beef.txs().iter().map(|t| t.txid().to_string()).collect();
        assert_eq!(order, vec![action.id(), payment.id()]);
    }

    /// The bytes the set writes for a fixed bundle with the action held
    /// before an unrelated `Y` (`tests/fixtures/data/beef_sites/held_order.json`):
    /// equal by a run before the 0.9 port and after it.
    #[test]
    fn send_set_writes_the_held_bytes() {
        let v: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/data/beef_sites/held_order.json"
        ))
        .unwrap();
        let held = hex::decode(v["send"].as_str().unwrap()).unwrap();
        let mut beef = Beef::from_binary(&held).unwrap();
        action_last(&mut beef, v["txids"]["S"].as_str().unwrap()).unwrap();
        let written = hex::encode(beef.to_binary().unwrap());
        assert_eq!(written, v["written"]["send_set/send"].as_str().unwrap());
    }

    /// The set names no path for an ancestor of exactly 64 bytes that a
    /// named transaction's stored bundle carries with one (BRC-237), read as
    /// the bytes are written; its 65-byte twin keeps its path.
    #[test]
    fn the_set_names_no_path_for_a_64_byte_ancestor() {
        for (len, proven) in [(64, false), (65, true)] {
            let ancestor = crate::proof_leaf::tx_of_len(len, 0x71);
            let id = crate::tid(&crate::proof_leaf::txid_of(&ancestor));
            let mut input = Beef::new();
            let path = bsv_rs::transaction::MerklePath::from_coinbase_txid(id, 850_000);
            let index = input.merge_bump(path);
            input.merge_raw_tx(ancestor, Some(index)).unwrap();
            let payment = spending(&id.to_string());
            let action = spending(&"11".repeat(32));
            let mut beef = Beef::new();
            beef.merge_raw_tx(action.to_binary(), None).unwrap();
            let (bytes, txids) = the_set(
                &action.id(),
                &beef.to_binary().unwrap(),
                vec![(
                    payment.id(),
                    payment.to_binary(),
                    input.to_binary().unwrap(),
                )],
                &crate::storage::PostInFlight::inert(),
            );
            assert_eq!(txids, vec![payment.id(), action.id()]);
            let written = Beef::from_binary(&bytes).unwrap();
            let named = written.find_txid(id).unwrap().bump_index_as_written();
            println!("PLACE 3 send set, {len} bytes: names a path {named:?}");
            assert_eq!(named.is_some(), proven, "{len} bytes");
        }
    }
}
