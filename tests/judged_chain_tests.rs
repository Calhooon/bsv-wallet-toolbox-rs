//! A HOST RETIRES EXACTLY THE SET IT JUDGED (#1027). It lists a chain, judges
//! it, and hands the list back; one built on the chain since is not on it, and
//! then nothing is retired. And the raise of a root a source holds, which can
//! retire nothing.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::storage::sqlx::{PoisonOutcome, PoisonReport};
use bsv_wallet_toolbox_rs::{Error, MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use standing::*;

/// The status source's word on `txid`; every coin reads unspent.
fn says(txid: &str, word: &str) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(txid, word, None)],
        }))
        .build()
}

/// An opening of the file at `path`, and a wallet over it.
async fn opened(path: &str, root: &PrivateKey) -> (StorageSqlx, W) {
    let store = StorageSqlx::open(path).await.unwrap();
    store.migrate("judged", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let w: W = Wallet::new(Some(root.clone()), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
        .await
        .unwrap();
    (store, w)
}

struct Host {
    _dir: tempfile::TempDir,
    path: String,
    root: PrivateKey,
    store: StorageSqlx,
    w: W,
    /// Posted, and no source knows it.
    p: String,
}

async fn host() -> Host {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("judged.db").to_string_lossy().to_string();
    let root = PrivateKey::random();
    let (store, w) = opened(&path, &root).await;
    fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    let row = "UPDATE transactions SET status = 'unproven' WHERE txid = ?";
    let request = "UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?";
    sql(&store, row, &p).await;
    sql(&store, request, &p).await;
    Host {
        _dir: dir,
        path,
        root,
        store,
        w,
        p,
    }
}

impl Host {
    async fn list(&self) -> PoisonReport {
        let services = says(&self.p, "unknown");
        let listed = self
            .store
            .retire_poisoned_chain_from(&services, &self.p, "invalid", false, 30);
        listed.await.unwrap()
    }

    async fn run(&self, listed: &PoisonReport) -> Result<PoisonReport, Error> {
        let services = says(&self.p, "unknown");
        self.store
            .retire_judged_chain(&services, &listed.root, "invalid", &listed.chain)
            .await
    }

    /// Every row of a table that a retire writes.
    async fn rows(&self) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT 't' || transaction_id || status FROM transactions \
             UNION ALL SELECT 'r' || txid || status || attempts FROM proven_tx_reqs \
             UNION ALL SELECT 'o' || output_id || spendable || COALESCE(spent_by, '') FROM outputs \
             UNION ALL SELECT 'e' || event_id || event FROM monitor_events \
             UNION ALL SELECT 'c' || output_id || last_verdict FROM locked_input_checks",
        )
        .fetch_all(self.store.pool())
        .await
        .unwrap()
    }
}

/// The set as judged is retired, as the entry with no list retires it.
#[tokio::test]
async fn the_set_the_caller_judged_is_retired() {
    let host = host().await;
    let c = pay(&host.w, 2000).await;
    let listed = host.list().await;
    assert_eq!(listed.retirable_txids(), [host.p.clone(), c.clone()]);
    let report = host.run(&listed).await.unwrap();
    assert_eq!(
        (&report.outcome, report.failed),
        (&PoisonOutcome::Retired, 2)
    );
    assert_eq!((report.executed, report.restored), (true, 1));
    for txid in [&host.p, &c] {
        assert_eq!(word(&host.store, txid).await, "failed");
        assert_eq!(request(&host.store, txid).await.as_deref(), Some("invalid"));
    }
}

/// A payment built on the chain after the listing, by this handle and by a
/// second opening of the file: the retire refuses, names it, and writes
/// nothing; listed again, the whole set goes.
#[tokio::test]
async fn a_payment_built_since_the_listing_refuses_the_retire_and_is_named() {
    for by_a_second_opening in [false, true] {
        let host = host().await;
        let listed = host.list().await;
        let c = if by_a_second_opening {
            let (_, other) = opened(&host.path, &host.root).await;
            pay(&other, 2000).await
        } else {
            pay(&host.w, 2000).await
        };
        let before = host.rows().await;
        match host.run(&listed).await {
            Err(Error::ChainNotJudged { root, others }) => {
                assert_eq!((root, others), (host.p.clone(), vec![c.clone()]));
            }
            other => panic!("second opening {by_a_second_opening}: {other:?}"),
        }
        assert_eq!(host.rows().await, before, "nothing is written");

        let report = host.run(&host.list().await).await.unwrap();
        assert_eq!(report.failed, 2);
        assert_eq!(word(&host.store, &c).await, "failed");
    }
}

/// An action not signed yet has no txid: it refuses the retire too, and is
/// named by its row.
#[tokio::test]
async fn an_unsigned_action_built_since_the_listing_refuses_the_retire() {
    let host = host().await;
    let listed = host.list().await;
    unsigned(&host.w, 2000).await;
    let refused = host.run(&listed).await.unwrap_err().to_string();
    assert!(
        refused.starts_with("Chain not judged: ") && refused.contains("unsigned action"),
        "{refused}"
    );
    assert_eq!(word(&host.store, &host.p).await, "unproven");
}

/// A root a source holds is raised, by an entry that retires nothing whatever
/// the source answers.
#[tokio::test]
async fn a_root_a_source_holds_is_raised_and_nothing_is_ever_retired() {
    for (answer, held) in [("known", true), ("mined", true), ("unknown", false)] {
        let host = host().await;
        let c = pay(&host.w, 2000).await;
        for statement in [
            "UPDATE transactions SET status = 'sending' WHERE txid = ?",
            "UPDATE proven_tx_reqs SET status = 'unsent' WHERE txid = ?",
        ] {
            sql(&host.store, statement, &host.p).await;
        }
        let services = says(&host.p, answer);
        let raised = host.store.raise_if_held(&services, &host.p);
        assert_eq!(raised.await.unwrap(), held, "{answer}");
        let words = (
            word(&host.store, &host.p).await,
            request(&host.store, &host.p).await.unwrap(),
        );
        let want = if held {
            ("unproven", "unmined")
        } else {
            ("sending", "unsent")
        };
        assert_eq!((words.0.as_str(), words.1.as_str()), want, "{answer}");
        assert_eq!(word(&host.store, &c).await, "nosend");
    }
    // A source that could not look is no answer.
    let host = host().await;
    let down = MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Error(
            MockErrorKind::ServiceError,
            "down".into(),
        ))
        .build();
    let before = host.rows().await;
    assert!(host.store.raise_if_held(&down, &host.p).await.is_err());
    assert_eq!(host.rows().await, before);
}
