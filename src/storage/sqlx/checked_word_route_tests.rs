//! The two cells of `checked_word_ask_tests` (h1 and h3) through the
//! retire on a word (`retire_undeliverable_txid`) and the status review's
//! check 1 (`MonitorStorage::review_status` on an `invalid` request): a
//! stored competitor proof with no root-check record beside Y's received
//! row of P. The tracker confirms its root: Y's row ends on it and the
//! root is recorded. No tracker answers: Y's row ends with the unchecked
//! note (`endedBesideUncheckedProof`, why `trackerNotAnswered`).

use std::sync::Arc;

use super::checked_evidence_tests::{checked, z_r_proven_unrecorded, ErringTracker};
use super::held_receipt_scope_tests::{read, seed, Cell, HEIGHT};
use super::word_scope::ENDED_BESIDE_UNCHECKED_PROOF;
use crate::storage::traits::WalletStorageReader;
use crate::storage::MonitorStorage;

/// The route that writes the word on P.
#[derive(Clone, Copy, Debug)]
enum Route {
    /// The host's retire of P as undelivered (no status source holds it).
    Retire,
    /// The status review's check 1 on P's request `invalid`.
    Review,
}

/// What the word's ask meets.
#[derive(Clone, Copy, Debug)]
enum Tracker {
    Confirms,
    Errs,
    None,
}

async fn notes(c: &Cell, what: &str) -> Vec<serde_json::Value> {
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(&c.p)
        .fetch_one(c.s.pool())
        .await
        .unwrap();
    let history: serde_json::Value = serde_json::from_str(&history).unwrap();
    history["notes"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|n| n["what"] == what)
        .collect()
}

async fn write(c: &Cell, route: Route) {
    match route {
        Route::Retire => {
            let services = c.s.get_services().ok();
            let services = services.unwrap_or_else(|| {
                // The retire is handed the status source by its caller.
                super::held_receipt_scope_tests::status_source()
            });
            c.s.retire_undeliverable_txid(services.as_ref(), &c.p, "invalid")
                .await
                .unwrap();
        }
        Route::Review => {
            sqlx::query("UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?")
                .bind(&c.p)
                .execute(c.s.writer())
                .await
                .unwrap();
            MonitorStorage::review_status(&c.s).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_retire_and_the_review_beside_an_unrecorded_proof_ask_the_tracker() {
    for route in [Route::Retire, Route::Review] {
        for tracker in [Tracker::Confirms, Tracker::Errs, Tracker::None] {
            let c = seed("sending").await;
            let r = z_r_proven_unrecorded(&c, HEIGHT).await;
            match tracker {
                Tracker::Confirms => {}
                Tracker::Errs => c.s.set_chain_tracker(Arc::new(ErringTracker)).await,
                Tracker::None => {
                    c.s.clear_chain_tracker().await;
                    c.s.clear_services();
                }
            }
            write(&c, route).await;
            let got = read(&c).await;
            assert_eq!(
                (got.x_row.as_str(), got.y_row.as_str(), got.y_out_spendable),
                ("failed", "failed", false),
                "{route:?} {tracker:?}: {got:?}"
            );
            let found = notes(&c, ENDED_BESIDE_UNCHECKED_PROOF).await;
            match tracker {
                Tracker::Confirms => {
                    assert!(checked(&c, &r).await, "{route:?}: the root recorded");
                    assert!(found.is_empty(), "{route:?}: {found:?}");
                }
                Tracker::Errs | Tracker::None => {
                    assert!(!checked(&c, &r).await, "{route:?} {tracker:?}: no record");
                    assert_eq!(found.len(), 1, "{route:?} {tracker:?}: {found:?}");
                    assert_eq!(found[0]["why"], "trackerNotAnswered");
                    assert_eq!(found[0]["competitor"], r.as_str());
                }
            }
        }
    }
}
