//! A manager's drain of a reader store into this store, over the rows of
//! `proof_fixture`: the reader, its rows, the drain.

use std::sync::Arc;

use bsv_wallet_toolbox_rs::managers::WalletStorageManager;
use bsv_wallet_toolbox_rs::storage::MonitorStorage;
use bsv_wallet_toolbox_rs::StorageSqlx;

use crate::proof_fixture::{exec, mined, proof_row, store, ALICE, SRC};

/// R, the reader: no tracker.
pub async fn r_store() -> Arc<StorageSqlx> {
    store(SRC, "R", None).await
}

/// The reader's rows of `n`: the proof, a `completed` request linked to it
/// when `with_request`, and its own transaction row reading `status`, linked
/// when `linked`, under `reference`, stamped `stamp`.
pub async fn reader_rows(
    r: &StorageSqlx,
    n: u8,
    reference: &str,
    stamp: &str,
    status: &str,
    linked: bool,
    with_request: bool,
) {
    let (txid, raw, _, _) = mined(n);
    let raw_hex = hex::encode(raw);
    let p = proof_row(r, n, stamp).await;
    if with_request {
        exec(r, &format!("INSERT INTO proven_tx_reqs (proven_tx_id,txid,status,attempts,history,notified,notify,raw_tx,created_at,updated_at) VALUES ({p},'{txid}','completed',0,'{{}}',0,'{{}}',X'{raw_hex}',{stamp},{stamp})")).await;
    }
    let link = if linked { p.to_string() } else { "NULL".into() };
    exec(r, &format!("INSERT INTO transactions (user_id,proven_tx_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) VALUES (1,{link},'{status}','{reference}',1,-1000,1,0,'pay','{txid}',X'{raw_hex}',{stamp},{stamp})")).await;
}

/// A manager's drain of R into W (the reader local).
pub async fn drain(w: &Arc<StorageSqlx>, r: Arc<StorageSqlx>) {
    let mgr = WalletStorageManager::new(
        ALICE.to_string(),
        Some(w.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    mgr.sync_from_reader(ALICE, r as Arc<dyn MonitorStorage>)
        .await
        .unwrap();
}
