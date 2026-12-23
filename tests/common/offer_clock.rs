//! The clock the send-waiting pass and the offer of a forgotten payment
//! read, moved by hand: what a request and the store keep of the posts made
//! and the words heard so far, as if the last of them had been at `at`.

use bsv_wallet_toolbox_rs::StorageSqlx;
use chrono::{DateTime, Utc};

/// `txid`'s last post, and the broadcasters' last silence, at `at`.
pub async fn last_post_at(storage: &StorageSqlx, txid: &str, at: DateTime<Utc>) {
    sqlx::query(
        "UPDATE proven_tx_reqs SET updated_at = ?1, \
         history = json_replace(history, '$.offers.lastAt', ?2, '$.offers.triedAt', ?2, \
                   '$.offers.endAskedAt', ?2, \
                   '$.reasks.lastAt', ?2, '$.reasks.triedAt', ?2) WHERE txid = ?3",
    )
    .bind(at)
    .bind(at.to_rfc3339())
    .bind(txid)
    .execute(storage.writer())
    .await
    .expect("the request's clock");
    // The last word that a broadcaster or a source holds it, as
    // the store writes it.
    sqlx::query("UPDATE broadcast_seen SET seen_at = ? WHERE txid = ?")
        .bind(at.format("%Y-%m-%d %H:%M:%S").to_string())
        .bind(txid)
        .execute(storage.writer())
        .await
        .expect("the hint's clock");
    sqlx::query("UPDATE monitor_state SET updated_at = ? WHERE key = 'broadcasters_silent'")
        .bind(at)
        .execute(storage.writer())
        .await
        .expect("the broadcasters' clock");
}
