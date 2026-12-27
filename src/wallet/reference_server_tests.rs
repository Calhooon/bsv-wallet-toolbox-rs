//! What `createAction` signs over a server that answers the source bytes of
//! a draft's inputs where the reference's server answers them (the server's
//! `as_the_reference_answers`), under the options this wallet sends by
//! default and under each the caller can set.

use super::named_input_tests::{payment, script_for_create_action, ORIGINATOR};
use super::remote_refusal_tests::Remote;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::{CreateActionArgs, WalletInterface};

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

/// Whether the wallet signed (or handed back to sign) the draft; a draft it
/// did not is refused for want of an input's source bytes, the action
/// released.
async fn signed(now: bool, named: Named, known: Known, txid_only: bool) -> bool {
    let remote = Remote::new().await;
    *remote.server.as_reference.lock().unwrap() = true;
    let mut args = asked(&remote, named, known, txid_only).await;
    args.options.as_mut().unwrap().sign_and_process = Some(now);
    let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
    let Err(error) = made else { return true };
    let error = error.to_string();
    let case = format!("now {now}, {named:?}, {known:?}, returnTXIDOnly {txid_only}: {error}");
    assert!(error.contains("the source transaction of input "), "{case}");
    assert!(error.ends_with("the action is released"), "{case}");
    false
}

/// An ordinary payment with the options the wallet sends by default is
/// signed, at both doors.
#[tokio::test]
async fn an_ordinary_payment_with_the_default_options_is_signed() {
    for now in [true, false] {
        assert!(signed(now, Named::Nothing, Known::Nothing, false).await);
    }
}

/// A transaction handed back for `signAction` has its sources beside its
/// inputs, whatever the caller asks back.
#[tokio::test]
async fn a_deferred_action_is_built_under_every_option() {
    for named in [Named::Nothing, Named::Stored, Named::StoredWithBytes] {
        for known in [Known::Nothing, Known::Everything] {
            for txid_only in [false, true] {
                assert!(
                    signed(false, named, known, txid_only).await,
                    "{named:?} {known:?} {txid_only}"
                );
            }
        }
    }
}

/// Signed in the call, a draft is refused where the answer carries no bytes
/// of an input's source: under `returnTXIDOnly`, under a `knownTxids` that
/// names it, and for a named stored coin whose bytes the caller did not
/// give.
#[tokio::test]
async fn a_draft_signed_in_the_call_is_refused_where_the_answer_has_no_bytes_of_a_source() {
    for named in [Named::Nothing, Named::Stored, Named::StoredWithBytes] {
        for known in [Known::Nothing, Known::Everything] {
            for txid_only in [false, true] {
                let whole = known == Known::Nothing && !txid_only && named != Named::Stored;
                assert_eq!(
                    signed(true, named, known, txid_only).await,
                    whole,
                    "{named:?} {known:?} returnTXIDOnly {txid_only}"
                );
            }
        }
    }
}
