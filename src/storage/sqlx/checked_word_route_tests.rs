//! The two cells of `checked_word_ask_tests` (h1 and h3) through the
//! retire on a word (`retire_undeliverable_txid`) and the status review's
//! check 1 (`MonitorStorage::review_status` on an `invalid` request): a
//! stored competitor proof with no root-check record beside Y's received
//! row of P. The tracker confirms its root: Y's row ends on it and the
//! root is recorded. No tracker answers: by the retire Y's row ends with the
//! unchecked note (`endedBesideUncheckedProof`, why `trackerNotAnswered`); by
//! the review it stands, and the next review asks again.

use std::sync::Arc;

use super::checked_evidence_tests::{checked, z_r_proven_unrecorded, ErringTracker};
use super::checked_word_ask_tests::notes;
use bsv_rs::transaction::MockChainTracker;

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
            let stands = matches!(route, Route::Review) && !matches!(tracker, Tracker::Confirms);
            let (y_row, y_open) = if stands {
                ("sending", true)
            } else {
                ("failed", false)
            };
            assert_eq!(
                (got.x_row.as_str(), got.y_row.as_str(), got.y_out_spendable),
                ("failed", y_row, y_open),
                "{route:?} {tracker:?}: {got:?}"
            );
            let found = notes(&c, ENDED_BESIDE_UNCHECKED_PROOF).await;
            match tracker {
                Tracker::Confirms => {
                    assert!(checked(&c, &r).await, "{route:?}: the root recorded");
                    assert!(found.is_empty(), "{route:?}: {found:?}");
                }
                Tracker::Errs | Tracker::None if stands => {
                    assert!(!checked(&c, &r).await, "{route:?} {tracker:?}: no record");
                    assert!(found.is_empty(), "{route:?} {tracker:?}: {found:?}");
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

/// A received payment, its request `invalid`, beside a stored proof of
/// another transaction that spends its coin, the proof never checked. While
/// the tracker is silent no review ends the payment; the review after it
/// answers does, on the proof it then checked, or leaves it standing where
/// the root is refuted.
#[tokio::test]
async fn a_review_ends_a_received_payment_only_beside_a_checked_proof() {
    for word in ["sending", "unproven"] {
        for confirmed in [true, false] {
            let c = seed(word).await;
            // The received row is the one row of the payment.
            for alone in [
                "DELETE FROM outputs WHERE transaction_id = ?",
                "UPDATE outputs SET spent_by = NULL WHERE spent_by = ?",
                "DELETE FROM transactions WHERE transaction_id = ?",
            ] {
                sqlx::query(alone)
                    .bind(c.x_row)
                    .execute(c.s.writer())
                    .await
                    .unwrap();
            }
            let r = z_r_proven_unrecorded(&c, HEIGHT).await;
            c.s.index_inputs_again().await.unwrap();
            c.s.set_chain_tracker(Arc::new(ErringTracker)).await;
            let y_row = || async {
                let read: (String, bool) = sqlx::query_as(
                    "SELECT t.status, o.spendable FROM transactions t \
                     JOIN outputs o ON o.output_id = ?2 WHERE t.transaction_id = ?1",
                )
                .bind(c.y_row)
                .bind(c.y_out)
                .fetch_one(c.s.pool())
                .await
                .unwrap();
                read
            };
            for pass in 0..2 {
                write(&c, Route::Review).await;
                let stands = (word.to_string(), true);
                assert_eq!(y_row().await, stands, "pass {pass}");
                assert!(!checked(&c, &r).await);
                assert!(notes(&c, ENDED_BESIDE_UNCHECKED_PROOF).await.is_empty());
            }

            let mut answers = MockChainTracker::new(1000);
            if confirmed {
                answers.add_root(HEIGHT, r.clone());
            }
            c.s.set_chain_tracker(Arc::new(answers)).await;
            write(&c, Route::Review).await;
            assert_eq!(checked(&c, &r).await, confirmed);
            let after = if confirmed {
                ("failed".to_string(), false)
            } else {
                (word.to_string(), true)
            };
            assert_eq!(y_row().await, after, "{word} confirmed {confirmed}");
        }
    }
}
