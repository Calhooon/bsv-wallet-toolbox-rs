//! The bytes four of the sites that edit a bundle by the key library's row
//! doors write for one fixed bundle (the fifth, the send set's, is pinned in
//! `wallet/send_set.rs`). The inputs are built byte by byte, held in an order
//! a sort would change (the proven `X` after the unproven chain `P1`, `P2`),
//! with a duplicate row where the site reads stored bytes; the bytes pinned
//! are what the line wrote before the 0.9 port and after it, equal by a run
//! at both (`tests/fixtures/data/beef_sites/held_order.json`).

use std::collections::HashSet;

use bsv_rs::transaction::{Beef, ChainTracker, MockChainTracker};
use serde_json::Value;

use super::create_action::{beef_bfs_walk, compact_stored_beef, link_txids_carried_by_bumps};
use super::StorageSqlx;
use crate::storage::traits::WalletStorageWriter;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/data/beef_sites/held_order.json"
    ))
    .unwrap()
}

fn text(v: &Value, key: &str) -> String {
    v[key].as_str().unwrap().to_string()
}

fn bytes(v: &Value, key: &str) -> Vec<u8> {
    hex::decode(text(v, key)).unwrap()
}

fn parsed(v: &Value, input: &str) -> Beef {
    Beef::from_binary(&bytes(v, input)).unwrap()
}

/// The bytes `beef` writes are the ones pinned for `site` on `input`.
fn assert_pinned(v: &Value, site: &str, input: &str, written: &[u8]) {
    let pinned = text(&v["written"], &format!("{site}/{input}"));
    assert_eq!(hex::encode(written), pinned, "{site} on {input}");
}

fn height(v: &Value, key: &str) -> u32 {
    u32::try_from(v[key].as_u64().unwrap()).unwrap()
}

/// A tracker that knows both blocks' roots.
fn tracker(v: &Value) -> MockChainTracker {
    let mut t = MockChainTracker::new(1_000_000);
    t.add_root(height(v, "h2"), text(v, "root_h2"));
    t.add_root(height(v, "h"), text(v, "root_h"));
    t
}

/// A store holding `P1`'s proof (block `h2`), unchecked.
async fn store(v: &Value) -> StorageSqlx {
    let st = StorageSqlx::in_memory().await.unwrap();
    st.migrate("test", "000000").await.unwrap();
    st.make_available().await.unwrap();
    super::reorg_tests::seed_user(&st).await;
    let now = chrono::Utc::now();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) VALUES (?, ?, 0, ?, ?, ?, ?, ?, ?)",
    )
    .bind(text(&v["txids"], "P1"))
    .bind(i64::from(height(v, "h2")))
    .bind("b".repeat(64))
    .bind(text(v, "root_h2"))
    .bind(bytes(v, "p1_path"))
    .bind(bytes(&v["raw"], "P1"))
    .bind(now)
    .bind(now)
    .execute(st.writer())
    .await
    .unwrap();
    st
}

#[test]
fn beef_graph_link_writes_the_held_bytes() {
    let v = fixture();
    for input in ["link", "held_dup"] {
        let mut beef = parsed(&v, input);
        link_txids_carried_by_bumps(&mut beef);
        assert_pinned(&v, "beef_graph_link", input, &beef.to_binary().unwrap());
    }
}

#[tokio::test]
async fn beef_graph_compact_stored_writes_the_held_bytes() {
    let v = fixture();
    for input in ["held", "held_dup"] {
        let st = store(&v).await;
        let mut beef = parsed(&v, input);
        let mut conn = st.pool().acquire().await.unwrap();
        let t = tracker(&v);
        compact_stored_beef(
            &mut conn,
            Some(st.writer()),
            &mut beef,
            Some(&t as &dyn ChainTracker),
        )
        .await
        .unwrap();
        let site = "beef_graph_compact_stored";
        assert_pinned(&v, site, input, &beef.to_binary().unwrap());
    }
}

/// The walk's hit on a BUMP the bundle holds (`G`, then `X`).
#[tokio::test]
async fn beef_walk_writes_the_held_bytes() {
    let v = fixture();
    for input in ["held", "held_dup"] {
        let st = store(&v).await;
        let mut beef = parsed(&v, input);
        let mut conn = st.pool().acquire().await.unwrap();
        let mut pending = vec![(text(&v["txids"], "G"), 0), (text(&v["txids"], "X"), 0)];
        let (mut processed, writer) = (HashSet::new(), Some(st.writer()));
        beef_bfs_walk(
            &mut conn,
            writer,
            &mut beef,
            &mut pending,
            &mut processed,
            Some(&st),
            None,
        )
        .await
        .unwrap();
        assert_pinned(&v, "beef_walk", input, &beef.to_binary().unwrap());
    }
}

/// The monitor's pass stores the compacted bundle in `proven_tx_reqs.input_beef`.
#[tokio::test]
async fn beef_compaction_stores_the_held_bytes() {
    use crate::storage::MonitorStorage;
    let v = fixture();
    for input in ["held", "held_dup"] {
        let st = store(&v).await;
        let subject = text(&v["txids"], "S");
        let raw = bytes(&v["raw"], "S");
        let now = chrono::Utc::now();
        super::reorg_tests::insert_req(&st, &subject, &raw, "completed", 0, None, now).await;
        sqlx::query("UPDATE proven_tx_reqs SET input_beef = ? WHERE txid = ?")
            .bind(bytes(&v, input))
            .bind(&subject)
            .execute(st.writer())
            .await
            .unwrap();
        st.set_chain_tracker(std::sync::Arc::new(tracker(&v))).await;
        assert_eq!(MonitorStorage::compact_input_beefs(&st).await.unwrap(), 1);
        let (stored,): (Vec<u8>,) =
            sqlx::query_as("SELECT input_beef FROM proven_tx_reqs WHERE txid = ?")
                .bind(&subject)
                .fetch_one(st.pool())
                .await
                .unwrap();
        assert_pinned(&v, "beef_compaction", input, &stored);
    }
}
