//! The public request reader's words (`find_proven_tx_reqs`): the status a
//! row carries is the word the store holds, a filter by a status finds the
//! rows of that word, and the sync door writes the same spelling.

#![cfg(feature = "sqlite")]

use bsv_wallet_toolbox_rs::storage::entities::{ProvenTxReqStatus, TableProvenTxReq};
use bsv_wallet_toolbox_rs::storage::{FindProvenTxReqsArgs, RequestSyncChunkArgs, SyncChunk};
use bsv_wallet_toolbox_rs::{
    StorageSqlx, WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};
use ProvenTxReqStatus as Word;

/// Every word this line stores, with the status it is.
const WORDS: [(&str, ProvenTxReqStatus); 17] = [
    ("pending", Word::Pending),
    ("inProgress", Word::InProgress),
    ("completed", Word::Completed),
    ("failed", Word::Failed),
    ("notFound", Word::NotFound),
    ("unsent", Word::Unsent),
    ("sending", Word::Sending),
    ("unmined", Word::Unmined),
    ("unknown", Word::Unknown),
    ("callback", Word::Callback),
    ("unconfirmed", Word::Unconfirmed),
    ("unfail", Word::Unfail),
    ("nosend", Word::NoSend),
    ("invalid", Word::Invalid),
    ("doubleSpend", Word::DoubleSpend),
    ("nonfinal", Word::NonFinal),
    ("unprocessed", Word::Unprocessed),
];

/// The spellings a sync chunk left in a store before this line wrote one.
const EARLIER: [(&str, ProvenTxReqStatus); 3] = [
    ("inprogress", Word::InProgress),
    ("notfound", Word::NotFound),
    ("doublespend", Word::DoubleSpend),
];

async fn store() -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("words", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    store
}

fn txid(place: usize) -> String {
    format!("{place:064x}")
}

async fn find(store: &StorageSqlx, status: Option<Vec<Word>>) -> Vec<(String, Word)> {
    let args = FindProvenTxReqsArgs {
        status,
        ..Default::default()
    };
    let mut found: Vec<_> = store
        .find_proven_tx_reqs(args)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.txid, r.status))
        .collect();
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
}

#[tokio::test]
async fn the_reader_returns_and_filters_by_the_stored_word() {
    let store = store().await;
    let rows: Vec<_> = WORDS.into_iter().chain(EARLIER).collect();
    for (place, (word, _)) in rows.iter().enumerate() {
        sqlx::query("INSERT INTO proven_tx_reqs (txid, status, raw_tx) VALUES (?, ?, ?)")
            .bind(txid(place))
            .bind(word)
            .bind(vec![1u8])
            .execute(store.writer())
            .await
            .unwrap();
    }
    let all: Vec<_> = (rows.iter().enumerate())
        .map(|(place, (_, status))| (txid(place), *status))
        .collect();
    assert_eq!(find(&store, None).await, all);
    for (word, status) in WORDS {
        let want: Vec<_> = all.iter().filter(|r| r.1 == status).cloned().collect();
        assert_eq!(find(&store, Some(vec![status])).await, want, "{word}");
    }
}

/// A chunk's request is stored in the one spelling every query reads.
#[tokio::test]
async fn a_synced_request_is_stored_in_the_one_spelling() {
    let store = store().await;
    let user = format!("02{}", "a".repeat(64));
    let now = chrono::Utc::now();
    let mut reqs = Vec::new();
    for (place, (_, status)) in WORDS.into_iter().enumerate() {
        reqs.push(TableProvenTxReq {
            proven_tx_req_id: i64::try_from(place).unwrap() + 1,
            txid: txid(place),
            status,
            attempts: 0,
            history: "{}".into(),
            notified: false,
            notify: "{}".into(),
            raw_tx: Some(vec![1]),
            input_beef: None,
            proven_tx_id: None,
            batch: None,
            created_at: now,
            updated_at: now,
        });
    }
    store.find_or_insert_user(&user).await.unwrap();
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: "elsewhere".into(),
        to_storage_identity_key: "here".into(),
        identity_key: user.clone(),
        since: None,
        max_rough_size: 100_000,
        max_items: 100,
        offsets: vec![],
    };
    let chunk = SyncChunk {
        from_storage_identity_key: "elsewhere".into(),
        to_storage_identity_key: "here".into(),
        user_identity_key: user,
        proven_tx_reqs: Some(reqs),
        ..Default::default()
    };
    store.process_sync_chunk(args, chunk).await.unwrap();
    let stored: Vec<String> = sqlx::query_scalar("SELECT status FROM proven_tx_reqs ORDER BY txid")
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(stored, WORDS.map(|(word, _)| word.to_string()));
}
