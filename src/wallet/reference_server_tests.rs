//! What `createAction` signs over a server that answers the source bytes of
//! a draft's inputs where the reference's server answers them (the server's
//! `as_the_reference_answers`), and what it answers its caller, under each
//! option the caller can set (#1025).

use super::named_input_tests::{payment, script_for_create_action, ORIGINATOR};
use super::remote_refusal_tests::Remote;
use super::Wallet;
use crate::services::mock::MockWalletServices;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::{CreateActionArgs, SignActionArgs, WalletInterface};
use serde_json::json;

/// The input a request names.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Named {
    /// None: an ordinary payment.
    Nothing,
    /// A coin the store holds, unlocked by the caller.
    Stored,
    /// The same, its source's bytes in the caller's `inputBEEF`.
    StoredWithBytes,
}

/// What the caller says it already holds.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Known {
    Nothing,
    /// Every transaction that pays the wallet.
    Everything,
}

async fn asked(remote: &Remote, named: Named, known: Known, txid_only: bool) -> CreateActionArgs {
    let mut args = payment(150_000);
    let pool = remote.scene.wallet.storage().pool();
    if named != Named::Nothing {
        let script = script_for_create_action(&remote.scene);
        let input = remote
            .scene
            .caller_input(Some(script), None, "a stored coin");
        args.inputs = Some(vec![input]);
    }
    if named == Named::StoredWithBytes {
        let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(&remote.scene.input.source_txid)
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
    let options = args.options.as_mut().unwrap();
    options.return_txid_only = Some(txid_only);
    if known == Known::Everything {
        let all: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT txid FROM outputs WHERE txid IS NOT NULL")
                .fetch_all(pool)
                .await
                .unwrap();
        options.known_txids = Some(all.iter().map(|txid| crate::tid(txid)).collect());
    }
    args
}

/// The request at the door, posted at once.
async fn posted_now(
    remote: &Remote,
    now: bool,
    named: Named,
    known: Known,
    txid_only: bool,
) -> CreateActionArgs {
    let mut args = asked(remote, named, known, txid_only).await;
    let options = args.options.as_mut().unwrap();
    options.sign_and_process = Some(now);
    options.no_send = Some(false);
    args
}

async fn remote() -> Remote {
    let services = MockWalletServices::builder().post_beef_success().build();
    let remote = Remote::with_services(services).await;
    *remote.server.as_reference.lock().unwrap() = true;
    remote
}

/// What a BEEF holds of an action: how many of its transactions are whole,
/// how many are there by txid alone, and its version. The subject's own
/// entry is one of the whole.
#[derive(Debug, PartialEq, Eq)]
struct Holds {
    whole: usize,
    by_txid: usize,
    version: u32,
}

fn holds(beef: &Beef) -> Holds {
    let by_txid = beef.txs().iter().filter(|tx| tx.is_txid_only()).count();
    Holds {
        whole: beef.txs().len() - by_txid,
        by_txid,
        version: beef.version,
    }
}

/// The answer's BEEFs at the door: the call's own under `now`, else the
/// signable one and the signed one. `None` where the answer has none.
async fn answered<S>(
    wallet: &Wallet<S, MockWalletServices>,
    args: CreateActionArgs,
    case: &str,
) -> Vec<Option<Beef>>
where
    S: crate::storage::WalletStorageProvider + Send + Sync + 'static,
{
    let txid_only = args.options.as_ref().unwrap().return_txid_only;
    let made = wallet.create_action(args, Some(ORIGINATOR)).await;
    let made = made.unwrap_or_else(|e| panic!("{case}: {e}"));
    let Some(signable) = made.signable_transaction else {
        assert!(made.txid.is_some(), "{case}");
        assert_eq!(made.tx.is_none(), txid_only == Some(true), "{case}");
        return vec![made.beef.map(|beef| Beef::from_binary(&beef).unwrap())];
    };
    let args = SignActionArgs {
        reference: bsv_rs::primitives::to_base64(&signable.reference),
        spends: Default::default(),
        options: None,
    };
    let signed = wallet.sign_action(args, Some(ORIGINATOR)).await;
    let signed = signed.unwrap_or_else(|e| panic!("{case}: {e}"));
    let atomic = |bytes: &[u8]| Some(Beef::from_binary(bytes).unwrap());
    vec![atomic(&signable.tx), atomic(&signed.tx.unwrap())]
}

/// Every request a caller can make over such a server is signed at both
/// doors, asks the server for the sources whole, is posted whole, and is
/// answered as its options ask: a txid alone, or a BEEF without the bytes of
/// what the caller said it knows.
async fn signed_and_answered_as_asked(now: bool) {
    for named in [Named::Nothing, Named::Stored, Named::StoredWithBytes] {
        for known in [Known::Nothing, Known::Everything] {
            for txid_only in [false, true] {
                let case = format!("now {now}, {named:?}, {known:?}, returnTXIDOnly {txid_only}");
                let remote = remote().await;
                let args = posted_now(&remote, now, named, known, txid_only).await;
                let knows: Vec<_> = args
                    .options
                    .as_ref()
                    .unwrap()
                    .known_txids
                    .clone()
                    .unwrap_or_default();
                let answers = answered(&remote.wallet, args, &case).await;

                let wire = remote.server.wire.lock().unwrap().clone();
                let (_, sent, draft) = wire.iter().find(|w| w.0 == "createAction").unwrap();
                assert_eq!(sent[1]["options"]["returnTXIDOnly"], false, "{case}");
                assert_eq!(sent[1]["options"]["knownTxids"], json!([]), "{case}");

                // The post holds each input's source whole.
                let signed = remote.server.signed.lock().unwrap()[0].clone();
                let mut whole = Beef::from_binary(
                    &serde_json::from_value::<Vec<u8>>(draft["result"]["inputBeef"].clone())
                        .unwrap(),
                )
                .unwrap();
                whole.merge_raw_tx(signed.clone(), None).unwrap();
                let posts = remote.wallet.services().call_history();
                let post = posts.iter().find(|c| c.method == "post_beef").unwrap();
                let length: usize = post.args[0]
                    .strip_prefix("beef_len=")
                    .unwrap()
                    .parse()
                    .unwrap();
                assert!(
                    length >= whole.to_binary().unwrap().len(),
                    "{case}: posted {length}"
                );

                for answer in &answers {
                    let Some(beef) = answer else {
                        assert!(txid_only && now, "{case}: no BEEF");
                        continue;
                    };
                    let subject = 1;
                    let holds = holds(beef);
                    if txid_only {
                        assert_eq!((holds.whole, holds.by_txid), (subject, 0), "{case}");
                        continue;
                    }
                    for txid in &knows {
                        let entry = beef.find_txid(*txid);
                        assert!(entry.is_none_or(|e| e.is_txid_only()), "{case}: {txid}");
                    }
                    let tx = Transaction::from_binary(&signed).unwrap();
                    for input in tx.inputs() {
                        let source = beef.find_txid(input.get_source_txid().unwrap());
                        let by_txid = source.map(|e| e.is_txid_only());
                        // A deferred answer over a named coin carries what the
                        // server's own BEEF does of it.
                        if now || named != Named::Stored {
                            assert_eq!(by_txid, Some(known == Known::Everything), "{case}");
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn a_draft_signed_in_the_call_is_signed_under_every_option() {
    signed_and_answered_as_asked(true).await;
}

#[tokio::test]
async fn a_deferred_action_is_built_and_signed_under_every_option() {
    signed_and_answered_as_asked(false).await;
}

/// The answer over such a server is the answer over the store itself: the
/// same transactions whole and by txid.
#[tokio::test]
async fn the_answer_is_the_one_this_crates_own_store_gives() {
    for named in [Named::Nothing, Named::Stored, Named::StoredWithBytes] {
        for known in [Known::Nothing, Known::Everything] {
            for txid_only in [false, true] {
                let case = format!("{named:?}, {known:?}, returnTXIDOnly {txid_only}");
                let of = |answers: Vec<Option<Beef>>| -> Vec<Option<Holds>> {
                    answers.iter().map(|b| b.as_ref().map(holds)).collect()
                };
                let (far, near) = (remote().await, remote().await);
                let args = posted_now(&far, true, named, known, txid_only).await;
                let over_server = of(answered(&far.wallet, args, &case).await);
                let args = posted_now(&near, true, named, known, txid_only).await;
                let over_store = of(answered(&near.scene.wallet, args, &case).await);
                assert_eq!(over_server, over_store, "{case}");
            }
        }
    }
}

/// Only the source of a named coin that is in no hand is asked for, once.
#[tokio::test]
async fn a_source_in_no_hand_is_asked_for_and_no_other() {
    for named in [Named::Nothing, Named::Stored, Named::StoredWithBytes] {
        let remote = remote().await;
        let mut args = asked(&remote, named, Known::Nothing, false).await;
        args.options.as_mut().unwrap().sign_and_process = Some(true);
        answered(&remote.wallet, args, "asked").await;
        let wire = remote.server.wire.lock().unwrap();
        let asks: Vec<_> = wire.iter().filter(|w| w.0 == "findProvenTxReqs").collect();
        assert_eq!(asks.len(), usize::from(named == Named::Stored), "{named:?}");
        for (_, sent, _) in asks {
            let source = &remote.scene.input.source_txid;
            assert_eq!(sent[0]["txids"], json!([source]), "the named coin's alone");
        }
    }
}

/// A coin received with its proof has no request at the store, and the wire
/// answers its bytes to no question by txid: the draft is refused by the
/// outpoint, the action released. The caller gives the bytes in `inputBEEF`.
#[tokio::test]
async fn a_named_coin_whose_bytes_nobody_answers_is_refused_by_its_outpoint() {
    let remote = remote().await;
    let writer = remote.scene.wallet.storage().writer();
    let source = remote.scene.input.source_txid.clone();
    let gone = sqlx::query("DELETE FROM proven_tx_reqs WHERE txid = ?").bind(&source);
    assert_eq!(gone.execute(writer).await.unwrap().rows_affected(), 1);

    let args = posted_now(&remote, true, Named::Stored, Known::Nothing, false).await;
    let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
    let error = made.expect_err("signed with no source").to_string();
    let vout = remote.scene.input.source_vout;
    let says = format!(
        "the source transaction of input 0 is not in hand: {source}.{vout}; the action is released"
    );
    assert!(error.ends_with(&says), "{error}");
    assert_eq!(remote.held(&remote.newest().await).await.coins, 0);

    let args = posted_now(&remote, true, Named::StoredWithBytes, Known::Nothing, false).await;
    answered(&remote.wallet, args, "given the bytes").await;
}
