//! The alive check answers three ways (`process_action::Alive`): alive (a
//! status source that answered holds the transaction), not alive (a source
//! that answered does not know it), could not look (no source answered, or
//! the call erred). A question that could not be asked is not an answer:
//! the retires that end a transaction on "not alive" end nothing on it.
//!
//! The store of `held_receipt_scope_tests`: X's action P `sending`, its
//! request `unsent`; Y's received row of P held `sending`.

use std::sync::Arc;

use super::held_receipt_scope_tests::{p_raw, read, seed, Cell};
use super::reorg_tests::txid_of;
use crate::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use crate::services::traits::GetStatusForTxidsResult;
use crate::services::{TxStatusDetail, WalletServices};
use crate::storage::traits::WalletStorageProvider;

/// What P's status read answers.
#[derive(Clone, Copy, Debug)]
enum Read {
    Errs,
    Unknown,
    Known,
    /// An answer naming no transaction asked of it (a source with a gap).
    Gap,
}

fn answering(read: Read) -> Arc<dyn WalletServices> {
    let p = txid_of(&p_raw());
    let answer = |results: Vec<TxStatusDetail>, status: &str| {
        MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".to_string(),
            status: status.to_string(),
            error: None,
            results,
        })
    };
    let response = match read {
        Read::Errs => MockResponse::Error(MockErrorKind::NetworkError, "no answer".into()),
        Read::Unknown => answer(vec![TxStatusDetail::new(p, "unknown", None)], "success"),
        Read::Known => answer(vec![TxStatusDetail::new(p, "known", None)], "success"),
        Read::Gap => answer(vec![], "error"),
    };
    Arc::new(
        MockWalletServices::builder()
            .get_status_for_txids_response(response)
            .build(),
    )
}

/// P's request word and X's row word.
async fn words(c: &Cell) -> (String, String) {
    let req: String = sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(&c.p)
        .fetch_one(c.s.pool())
        .await
        .unwrap();
    (req, read(c).await.x_row)
}

/// The undelivered retire (the host's `retire_undeliverable_txid`).
#[tokio::test]
async fn the_undelivered_retire_ends_nothing_when_it_could_not_look() {
    // (the read, P's request, X's row, Y's row)
    for (read_as, req_word, x_word, y_word) in [
        (Read::Errs, "unsent", "sending", "sending"),
        (Read::Gap, "unsent", "sending", "sending"),
        (Read::Unknown, "invalid", "failed", "sending"),
        (Read::Known, "unmined", "unproven", "unproven"),
    ] {
        let c = seed("sending").await;
        let services = answering(read_as);
        WalletStorageProvider::set_services(&c.s, services.clone());
        let answer =
            c.s.retire_undeliverable_txid(services.as_ref(), &c.p, "invalid")
                .await;
        match read_as {
            Read::Errs | Read::Gap => assert!(answer.is_err(), "{read_as:?}: {answer:?}"),
            _ => assert!(answer.is_ok(), "{read_as:?}: {answer:?}"),
        }
        let (req, x) = words(&c).await;
        assert_eq!(
            (req.as_str(), x.as_str(), read(&c).await.y_row.as_str()),
            (req_word, x_word, y_word),
            "{read_as:?}"
        );
    }
}

/// The poisoned-chain retire's root (`retire_poisoned_chain`).
#[tokio::test]
async fn the_poisoned_chain_retire_ends_nothing_when_it_could_not_look() {
    for (read_as, kept) in [
        (Read::Errs, ("unsent", "sending")),
        (Read::Gap, ("unsent", "sending")),
        (Read::Unknown, ("invalid", "failed")),
        (Read::Known, ("unmined", "unproven")),
    ] {
        let c = seed("sending").await;
        let services = answering(read_as);
        WalletStorageProvider::set_services(&c.s, services.clone());
        let answer =
            c.s.retire_poisoned_chain(services.as_ref(), &c.p, "invalid", true)
                .await;
        match read_as {
            Read::Errs | Read::Gap => assert!(answer.is_err(), "{read_as:?}: {answer:?}"),
            _ => assert!(answer.is_ok(), "{read_as:?}: {answer:?}"),
        }
        let (req, x) = words(&c).await;
        assert_eq!((req.as_str(), x.as_str()), kept, "{read_as:?}");
    }
}

/// Absent is an answer: `unknown`, named, in an answer that succeeded. A
/// failed call or answer, a gap and any word but `unknown` are not.
#[test]
fn absent_is_only_an_unknown_that_was_answered() {
    use crate::storage::sqlx::process_action::AliveCheck;
    let read = |status: &str, txid: &str, word: &str| {
        let answer = Ok(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".to_string(),
            status: status.to_string(),
            error: None,
            results: vec![TxStatusDetail::new(txid.to_string(), word, None)],
        });
        AliveCheck::of(&answer, "p")
    };
    assert_eq!(read("success", "p", "unknown"), AliveCheck::NotAlive);
    assert_eq!(read("success", "p", "known"), AliveCheck::Alive);
    assert_eq!(read("success", "p", "mined"), AliveCheck::Alive);
    assert_eq!(read("error", "p", "unknown"), AliveCheck::CouldNotLook);
    assert_eq!(read("success", "p", "queued"), AliveCheck::CouldNotLook);
    assert_eq!(read("success", "q", "unknown"), AliveCheck::CouldNotLook);
    let erred = Err(crate::Error::NetworkError("no answer".to_string()));
    assert_eq!(AliveCheck::of(&erred, "p"), AliveCheck::CouldNotLook);
}

/// A source holds P, which X gave up, and no row holds P's own bytes, so its
/// inputs cannot be read and the source's word waits: the retire ends neither
/// the request nor Y's row, and says that it could not look.
#[tokio::test]
async fn the_undelivered_retire_ends_nothing_where_a_sources_word_waits_for_the_bytes() {
    let c = seed("sending").await;
    for statement in [
        "UPDATE transactions SET raw_tx = X'00' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET raw_tx = X'00' WHERE txid = ?",
        "UPDATE transactions SET status = 'failed' WHERE txid = ? AND is_outgoing = 1",
    ] {
        let write = sqlx::query(statement).bind(&c.p);
        write.execute(c.s.writer()).await.unwrap();
    }
    let services = answering(Read::Known);
    WalletStorageProvider::set_services(&c.s, services.clone());
    let retired =
        c.s.retire_undeliverable_txid(services.as_ref(), &c.p, "invalid");
    let refused = retired.await.unwrap_err().to_string();
    assert!(refused.contains("could not be settled"), "{refused}");
    let (req, x) = words(&c).await;
    let y = read(&c).await.y_row;
    assert_eq!(
        (req.as_str(), x.as_str(), y.as_str()),
        ("unsent", "failed", "sending")
    );
}
