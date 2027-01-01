//! The stamp of the unfail pass (its attempt and its time on the request it
//! asked about), where the request changes while a service answers.
#![cfg(feature = "sqlite")]

#[path = "common/abort_take.rs"]
mod abort_take;
#[path = "common/received_spend.rs"]
mod spend;
#[path = "common/standing.rs"]
mod standing;
#[path = "common/warnings.rs"]
mod warnings;
mod common {
    pub use crate::spend::base::*;
    pub use crate::spend::{payment, *};
}

use std::sync::Arc;

use abort_take::{AbortsInFlight, Landing};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    GetMerklePathResult, GetStatusForTxidsResult, TxStatusDetail,
};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, WalletStorageProvider, WalletStorageWriter,
};
use standing::*;
use warnings::Warnings;

/// A request: its word, its attempts, its stamp.
type Request = Option<(String, i64, String)>;

async fn request_of(store: &StorageSqlx, txid: &str) -> Request {
    sqlx::query_as("SELECT status, attempts, updated_at FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(store.pool())
        .await
        .unwrap()
}

/// What the network says of the payment the pass asks about.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Network {
    Absent,
    /// A status source has it; or, asked of an `unfail` request, a path.
    Has,
}

/// What another task writes while the pass waits for that answer.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Meanwhile {
    Nothing,
    /// A proof completes the payment.
    Proven,
    /// It is brought back and ends again.
    EndsAgain,
    /// Its request is gone.
    Purged,
}

/// A failed payment whose request reads `word`, two hours old; one pass, with
/// `meanwhile` written while the services answer. The request as `meanwhile`
/// left it, as the pass left it, the payment's word, and how often the pass
/// said that a request had changed.
async fn one_pass(
    word_of_request: &str,
    network: Network,
    meanwhile: Meanwhile,
) -> (Request, Request, String, usize) {
    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set(&store, &txid, word_of_request).await;
    let known = match network {
        Network::Absent => "unknown",
        Network::Has => "known",
    };
    let path = (network == Network::Has).then(|| hex::encode(path_of(&txid)));
    let inner = MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(false))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(&txid, known, None)],
        }))
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("paths".into()),
            merkle_path: path,
            header: None,
            error: None,
            notes: vec![],
        }))
        .build();
    let services = Arc::new(AbortsInFlight::new(inner));
    let left: Arc<std::sync::Mutex<Request>> = Arc::default();
    let act: Landing = {
        let (store, txid, left) = (store.clone(), txid.clone(), left.clone());
        Box::pin(async move {
            match meanwhile {
                Meanwhile::Nothing => {}
                Meanwhile::Proven => mined(&store, &txid).await,
                Meanwhile::EndsAgain => {
                    seen(&store, &txid).await;
                    not_yet_answered(&store, &txid).await;
                    WalletStorageWriter::mark_internalized_tx_failed(&store, &txid)
                        .await
                        .unwrap();
                    assert_eq!(word(&store, &txid).await, "failed");
                }
                Meanwhile::Purged => {
                    let gone = "DELETE FROM proven_tx_reqs WHERE txid = ?";
                    sql(&store, gone, &txid).await;
                }
            }
            *left.lock().unwrap() = request_of(&store, &txid).await;
        })
    };
    *services.while_read.lock().await = Some(act);
    store.set_services(services.clone());
    let (heard, _guard) = Warnings::heard();
    MonitorStorage::un_fail_without_recheck(&store)
        .await
        .unwrap();
    assert!(services.while_read.lock().await.is_none(), "it was asked");
    let said = heard.with("request_changed_while_asked").len();
    let before = left.lock().unwrap().clone();
    let after = request_of(&store, &txid).await;
    (before, after, word(&store, &txid).await, said)
}

async fn set(store: &StorageSqlx, txid: &str, word_of_request: &str) {
    for statement in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        "UPDATE outputs SET spendable = 0 WHERE txid = ?",
        "UPDATE proven_tx_reqs SET attempts = 3, \
         updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now', '-2 hours')||'+00:00' WHERE txid = ?",
    ] {
        sql(store, statement, txid).await;
    }
    sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
        .bind(word_of_request)
        .bind(txid)
        .execute(store.writer())
        .await
        .unwrap();
}

/// A request the pass asked about and that nobody else wrote has one attempt
/// more and the time of the pass; one a source has is brought back, its
/// attempts from none.
#[tokio::test]
async fn a_request_that_still_reads_as_asked_is_stamped() {
    for word in ["invalid", "doubleSpend"] {
        let (before, after, row, _) = one_pass(word, Network::Absent, Meanwhile::Nothing).await;
        let (before, after) = (before.unwrap(), after.unwrap());
        assert_eq!((after.0.as_str(), after.1), (word, 4));
        assert!(after.2 > before.2, "{before:?} {after:?}");
        assert_eq!(row, "failed");
    }
    for word in ["invalid", "doubleSpend", "unfail"] {
        let (_, after, row, _) = one_pass(word, Network::Has, Meanwhile::Nothing).await;
        let after = after.unwrap();
        assert_eq!((after.0.as_str(), after.1), ("unmined", 0), "{word}");
        assert_eq!(row, "unproven", "{word}");
    }
}

/// One that a proof completed, that ended again or that is gone when the
/// answer comes.
#[tokio::test]
async fn a_request_that_changed_while_the_services_answered() {
    for (word, network) in [
        ("invalid", Network::Absent),
        ("invalid", Network::Has),
        ("unfail", Network::Has),
    ] {
        for meanwhile in [Meanwhile::Proven, Meanwhile::EndsAgain, Meanwhile::Purged] {
            let case = format!("{word}, {network:?}, {meanwhile:?}");
            let (before, after, row, said) = one_pass(word, network, meanwhile).await;
            println!("{case}: {before:?} -> {after:?}, {row}, said {said}");
            assert_eq!(said, 0, "{case}");
            match (meanwhile, network) {
                (Meanwhile::Purged, _) => assert_eq!((before, after), (None, None), "{case}"),
                // What has changed is stamped all the same, with the time the
                // pass began where no source has the payment.
                (Meanwhile::Proven, _) => {
                    let (before, after) = (before.unwrap(), after.unwrap());
                    assert_eq!(
                        (before.0.as_str(), after.0.as_str()),
                        ("completed", "completed")
                    );
                    assert_ne!((before.1, &before.2), (after.1, &after.2), "{case}");
                    assert_eq!(after.2 < before.2, network == Network::Absent, "{case}");
                    assert_eq!(row, "completed", "{case}");
                }
                (_, Network::Absent) => {
                    let (before, after) = (before.unwrap(), after.unwrap());
                    assert_eq!(
                        (after.0.as_str(), after.1),
                        ("invalid", before.1 + 1),
                        "{case}"
                    );
                    assert!(after.2 < before.2, "{case}: the stamp goes back");
                    assert_eq!(row, "failed", "{case}");
                }
                // A source has it: the take brings it back.
                (_, Network::Has) => {
                    let after = after.unwrap();
                    assert_eq!((after.0.as_str(), after.1), ("unmined", 0), "{case}");
                    assert_eq!(row, "unproven", "{case}");
                }
            }
        }
    }
}
