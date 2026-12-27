//! What the wallet posts and what it answers, under every option of the
//! request, over this crate's own store and over a server that answers the
//! sources as this crate does, as the reference's does, or with nothing of a
//! named coin's ancestry (#1025). Every scene has the same key and the same
//! draws, so two answers compare byte for byte.

use super::busy_door_tests::wallet_of;
use super::named_input_tests::{
    caller_script, named_input_scene_of, payment, script_for_create_action, spend_map, ORIGINATOR,
};
use super::remote_refusal_tests::Remote;
use super::Wallet;
use crate::services::mock::MockWalletServices;
use crate::storage::broadcast::validate_beef_for_broadcast;
use crate::storage::WalletStorageProvider;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::{CreateActionArgs, SignActionArgs, WalletInterface};
use bsv_rs::Txid;
use serde_json::{json, Value};

/// The input a request names.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Named {
    Nothing,
    /// A coin the store holds, whose source is unproven.
    Stored,
    /// The same, its source's bytes in the caller's `inputBEEF`.
    WithBytes,
    /// The same as `Stored`, its script given to `signAction`.
    Later,
}

/// What the caller says it knows.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Known {
    Nothing,
    Foreign,
    Proven,
    Unproven,
    All,
}

/// Who answers the wallet.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Over {
    /// This crate's store in the process.
    Own,
    /// A server of this crate.
    ThisCrate,
    /// One that leaves a named coin's source out of its BEEF.
    Reference,
    /// The same, with nothing of that source's ancestry in the BEEF.
    NoAncestry,
}

const SERVERS: [Over; 3] = [Over::ThisCrate, Over::Reference, Over::NoAncestry];

#[derive(Clone, Copy, Debug)]
struct Ask {
    named: Named,
    known: Known,
    txid_only: bool,
    now: bool,
    no_send: bool,
    with: bool,
}

/// Every combination of the options, `named` given.
fn asks(named: Named) -> Vec<Ask> {
    let mut asks = Vec::new();
    for bits in 0..16 {
        let bit = |at: u8| bits >> at & 1 == 1;
        for known in [
            Known::Nothing,
            Known::Foreign,
            Known::Proven,
            Known::Unproven,
            Known::All,
        ] {
            asks.push(Ask {
                named,
                known,
                txid_only: bit(0),
                now: bit(1),
                no_send: bit(2),
                with: bit(3),
            });
        }
    }
    asks
}

/// A draft whose BEEF holds what its entries need and nothing beside.
fn only_what_is_needed(draft: &mut Value) {
    let bytes: Vec<u8> = serde_json::from_value(draft["inputBeef"].clone()).unwrap();
    let mut beef = Beef::from_binary(&bytes).unwrap();
    let sources: Vec<String> = draft["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|input| input["sourceTxid"].as_str().unwrap().to_string())
        .collect();
    crate::wallet::send_set::keep_ancestor_closure(&mut beef, &sources);
    let held: Vec<Txid> = beef.txs().iter().map(|tx| tx.txid()).collect();
    beef.retain_bumps(|_, bump| held.iter().any(|txid| bump.contains(*txid)));
    draft["inputBeef"] = json!(beef.to_binary().unwrap());
}

async fn scene(over: Over) -> Remote {
    let root = PrivateKey::from_bytes(&[7; 32]).unwrap();
    let scene = named_input_scene_of(wallet_of(root, Some([5; 32])).await).await;
    let services = MockWalletServices::builder().post_beef_success().build();
    let remote = Remote::over(scene, services, crate::WalletOptions::default()).await;
    let as_reference = matches!(over, Over::Reference | Over::NoAncestry);
    *remote.server.as_reference.lock().unwrap() = as_reference;
    if over == Over::NoAncestry {
        remote.drafts(only_what_is_needed);
    }
    remote
}

async fn request(remote: &Remote, ask: Ask) -> CreateActionArgs {
    let mut args = payment(150_000);
    let pool = remote.scene.wallet.storage().pool();
    let source = remote.scene.input.source_txid.clone();
    if ask.named != Named::Nothing {
        let script = (ask.named != Named::Later).then(|| script_for_create_action(&remote.scene));
        let length = script.is_none().then_some(110);
        args.inputs = Some(vec![remote.scene.caller_input(
            script,
            length,
            "a stored coin",
        )]);
    }
    if ask.named == Named::WithBytes {
        let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(&source)
            .fetch_one(pool)
            .await
            .unwrap();
        let mut beef = Beef::new();
        for input in Transaction::from_binary(&raw).unwrap().inputs() {
            beef.merge_txid_only(input.get_source_txid().unwrap());
        }
        beef.merge_raw_tx(raw, None).unwrap();
        args.input_beef = Some(beef.to_binary().unwrap());
    }
    let proven: Vec<String> = sqlx::query_scalar("SELECT txid FROM proven_txs ORDER BY txid")
        .fetch_all(pool)
        .await
        .unwrap();
    let source = crate::tid(&source);
    let proven = proven.iter().map(|txid| crate::tid(txid));
    let options = args.options.as_mut().unwrap();
    options.known_txids = match ask.known {
        Known::Nothing => None,
        Known::Foreign => Some(vec![crate::tid(&"ab".repeat(32))]),
        Known::Proven => Some(proven.collect()),
        Known::Unproven => Some(vec![source]),
        Known::All => Some(proven.chain([source]).collect()),
    };
    options.return_txid_only = Some(ask.txid_only);
    options.sign_and_process = Some(ask.now);
    options.no_send = Some(ask.no_send);
    options.send_with = ask.with.then(|| vec![source]);
    args
}

/// What a caller is answered and what the broadcaster is given.
struct Made {
    /// Every field of the answers of both steps, or the refusal.
    answers: Vec<Value>,
    /// The action's txid, where it was signed.
    txid: Option<Txid>,
    posts: Vec<Vec<u8>>,
}

async fn made_by<S>(
    remote: &Remote,
    wallet: &Wallet<S, MockWalletServices>,
    args: CreateActionArgs,
) -> Made
where
    S: WalletStorageProvider + Send + Sync + 'static,
{
    let mut inputs = args.inputs.iter().flatten();
    let later = inputs.any(|input| input.unlocking_script.is_none());
    let before = wallet.services().posted().len();
    let mut answers = Vec::new();
    let mut txid = None;
    match wallet.create_action(args, Some(ORIGINATOR)).await {
        Err(e) => answers.push(json!(e.to_string())),
        Ok(made) => {
            txid = made.txid;
            answers.push(serde_json::to_value(&made).unwrap());
            if let Some(signable) = made.signable_transaction {
                let spends = match later {
                    true => spend_map(0, caller_script(&remote.scene, &signable), None),
                    false => Default::default(),
                };
                let args = SignActionArgs {
                    reference: bsv_rs::primitives::to_base64(&signable.reference),
                    spends,
                    options: None,
                };
                match wallet.sign_action(args, Some(ORIGINATOR)).await {
                    Err(e) => answers.push(json!(e.to_string())),
                    Ok(signed) => {
                        txid = signed.txid;
                        answers.push(serde_json::to_value(&signed).unwrap());
                    }
                }
            }
        }
    }
    let posts = wallet.services().posted().split_off(before);
    Made {
        answers,
        txid,
        posts,
    }
}

async fn made(over: Over, ask: Ask) -> Made {
    let remote = scene(over).await;
    let args = request(&remote, ask).await;
    let made = match over {
        Over::Own => made_by(&remote, &remote.scene.wallet, args).await,
        _ => made_by(&remote, &remote.wallet, args).await,
    };
    // One question at most, and none where the server's BEEF is whole.
    let asked = remote.server.wire.lock().unwrap();
    let asked = asked.iter().filter(|call| {
        call.0 == "findProvenTxReqs" && call.1[0]["txids"].as_array().is_some_and(|t| t.len() == 1)
    });
    let whole = matches!(over, Over::Own | Over::ThisCrate) || ask.named == Named::Nothing;
    let asked = asked.count();
    assert!(asked <= usize::from(!whole), "{over:?} {ask:?}: {asked}");
    made
}

/// The ancestors of `txid` that a BEEF needs, up to the proven ones, and
/// does not hold whole.
fn lacks(beef: &Beef, txid: Txid) -> Vec<Txid> {
    let (mut lacking, mut next, mut seen) = (Vec::new(), vec![txid], Vec::new());
    while let Some(txid) = next.pop() {
        if seen.contains(&txid) {
            continue;
        }
        seen.push(txid);
        match beef.find_txid(txid) {
            Some(entry) if entry.has_proof() => (),
            Some(entry) if !entry.is_txid_only() => {
                let inputs = entry.tx().unwrap().inputs().iter();
                next.extend(inputs.map(|input| input.get_source_txid().unwrap()));
            }
            _ => lacking.push(txid),
        }
    }
    lacking
}

/// The action signed, and posted once where the request posts, whole.
fn posted_whole(made: &Made, over: Over, ask: Ask) {
    let case = format!("{over:?} {ask:?}");
    if ask.no_send && ask.with {
        assert!(made.txid.is_none() && made.posts.is_empty(), "{case}");
        return;
    }
    let txid = made.txid;
    let txid = txid.unwrap_or_else(|| panic!("{case}: {:?}", made.answers));
    assert_eq!(made.posts.len(), usize::from(!ask.no_send), "{case}");
    for post in &made.posts {
        let beef = Beef::from_binary(post).unwrap();
        let lacking = lacks(&beef, txid);
        assert!(lacking.is_empty(), "{case}: {lacking:?}");
        validate_beef_for_broadcast(&beef, &txid.to_string()).unwrap();
    }
}

async fn every_post_over_a_server_is_whole(named: Named) {
    for over in SERVERS {
        for ask in asks(named) {
            posted_whole(&made(over, ask).await, over, ask);
        }
    }
}

#[tokio::test]
async fn a_payment_over_a_server_is_posted_whole() {
    every_post_over_a_server_is_whole(Named::Nothing).await;
}

#[tokio::test]
async fn a_named_coin_over_a_server_is_posted_whole() {
    every_post_over_a_server_is_whole(Named::Stored).await;
}

#[tokio::test]
async fn a_named_coin_given_with_its_bytes_is_posted_whole() {
    every_post_over_a_server_is_whole(Named::WithBytes).await;
}

#[tokio::test]
async fn a_named_coin_unlocked_later_is_posted_whole() {
    every_post_over_a_server_is_whole(Named::Later).await;
}

/// A coin whose source's request is gone from the server: nobody answers the
/// source's ancestry. Unlocked in the call that signs, it has no bytes beside
/// it either and is refused; deferred, it has them, and is signed and posted
/// with them, the source's own parent alone missing. The caller is answered
/// as for any other action.
#[tokio::test]
async fn an_ancestry_nobody_answers_ends_no_deferred_payment() {
    let (mut refused, mut short, mut kept) = (0, 0, 0);
    for named in [Named::Stored, Named::Later] {
        for ask in asks(named).into_iter().filter(|ask| !ask.with) {
            let remote = scene(Over::NoAncestry).await;
            let source = crate::tid(&remote.scene.input.source_txid);
            let gone = sqlx::query("DELETE FROM proven_tx_reqs WHERE txid = ?");
            let writer = remote.scene.wallet.storage().writer();
            let gone = gone.bind(source.to_string()).execute(writer).await;
            assert_eq!(gone.unwrap().rows_affected(), 1);

            let args = request(&remote, ask).await;
            let made = made_by(&remote, &remote.wallet, args).await;
            assert_eq!(remote.calls("findProvenTxReqs"), 1, "{ask:?}");
            let Some(txid) = made.txid else {
                assert!(ask.now && named == Named::Stored, "{ask:?}");
                let error = made.answers[0].as_str().unwrap();
                assert!(error.contains(" is not in hand: "), "{error}");
                assert!(error.ends_with("the action is released"), "{error}");
                refused += 1;
                continue;
            };
            assert_eq!(made.posts.len(), usize::from(!ask.no_send), "{ask:?}");
            kept += usize::from(ask.no_send);
            for post in &made.posts {
                let beef = Beef::from_binary(post).unwrap();
                let source = beef.find_txid(source).unwrap().input_txids().to_vec();
                assert_eq!(lacks(&beef, txid), source, "{ask:?}");
                validate_beef_for_broadcast(&beef, &txid.to_string()).unwrap();
                short += 1;
            }
        }
    }
    assert_eq!((refused, short, kept), (20, 30, 30));
}

/// The refusals, or how long the texts of each answer are.
fn differ(far: &Made, own: &Made) -> String {
    let of = |made: &Made| {
        let answers = made.answers.iter().map(|answer| match answer.as_str() {
            Some(refusal) => refusal.to_string(),
            None => answer.to_string().len().to_string(),
        });
        answers.collect::<Vec<_>>().join(", ")
    };
    format!("{} and {}", of(far), of(own))
}

/// Over a server the caller is answered what this crate's own store answers,
/// field for field and byte for byte, at every door and under every option.
async fn every_answer_is_the_own_stores(named: Named) {
    for ask in asks(named) {
        // The own store's deferred door posts nothing under the option.
        let deferred = !ask.now || named == Named::Later;
        if ask.txid_only && deferred && !ask.no_send {
            continue;
        }
        let own = made(Over::Own, ask).await;
        for over in SERVERS {
            let far = made(over, ask).await;
            let same = far.answers == own.answers;
            assert!(same, "{over:?} {ask:?}: {}", differ(&far, &own));
        }
    }
}

#[tokio::test]
async fn a_payment_is_answered_as_over_the_own_store() {
    every_answer_is_the_own_stores(Named::Nothing).await;
}

#[tokio::test]
async fn a_named_coin_is_answered_as_over_the_own_store() {
    every_answer_is_the_own_stores(Named::Stored).await;
}

#[tokio::test]
async fn a_named_coin_with_its_bytes_is_answered_as_over_the_own_store() {
    every_answer_is_the_own_stores(Named::WithBytes).await;
}

#[tokio::test]
async fn a_named_coin_unlocked_later_is_answered_as_over_the_own_store() {
    every_answer_is_the_own_stores(Named::Later).await;
}
