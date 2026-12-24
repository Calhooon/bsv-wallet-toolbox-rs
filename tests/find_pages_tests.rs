//! The pages of the four finders and of `listOutputs`: a page in the middle,
//! a page past the end, a zero limit and a missing limit, each beside the
//! filters whose values are bound ahead of the page's.

#![cfg(feature = "sqlite")]

use bsv_rs::wallet::{ListActionsArgs, ListOutputsArgs, QueryMode};
use bsv_wallet_toolbox_rs::storage::entities::ProvenTxReqStatus;
use bsv_wallet_toolbox_rs::storage::{
    FindCertificatesArgs, FindOutputBasketsArgs, FindOutputsArgs, FindProvenTxReqsArgs,
    FindSincePagedArgs, Paged,
};
use bsv_wallet_toolbox_rs::{AuthId, StorageSqlx, WalletStorageReader, WalletStorageWriter};
use chrono::{TimeZone, Utc};

/// Five rows of each table, `updated_at` one second apart (the user's own
/// default basket before them); the transactions carry a label and the
/// outputs a tag, `odd` or `even`.
const SEED: &str = "
UPDATE output_baskets SET updated_at = '2026-01-01T00:00:00+00:00';
WITH n(x) AS (VALUES (1), (2), (3), (4), (5))
INSERT INTO output_baskets (basket_id, user_id, name, updated_at)
SELECT 100 + x, 1, 'basket-' || x, '2026-01-01T00:00:0' || x || '+00:00' FROM n;
WITH n(x) AS (VALUES (1), (2), (3), (4), (5))
INSERT INTO certificates (user_id, serial_number, type, certifier, subject,
  revocation_outpoint, signature, updated_at)
SELECT 1, 'serial-' || x, 'type', 'certifier', 'subject', 'outpoint', 'signature',
  '2026-01-01T00:00:0' || x || '+00:00' FROM n;
WITH n(x) AS (VALUES (1), (2), (3), (4), (5))
INSERT INTO proven_tx_reqs (txid, status, raw_tx, updated_at)
SELECT 'txid-' || x, 'completed', x'00', '2026-01-01T00:00:0' || x || '+00:00' FROM n;
WITH n(x) AS (VALUES (1), (2), (3), (4), (5))
INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, description, txid)
SELECT x, 1, 'completed', 'reference-' || x, 0, 'action-' || x, 'txid-' || x FROM n;
WITH n(x) AS (VALUES (1), (2), (3), (4), (5))
INSERT INTO outputs (output_id, user_id, transaction_id, basket_id, spendable, vout, satoshis,
  provided_by, purpose, type, updated_at, locking_script)
SELECT x, 1, x, 101, 1, x, x, 'you', '', 'custom', '2026-01-01T00:00:0' || x || '+00:00', x'51' FROM n;
INSERT INTO output_tags (output_tag_id, user_id, tag) VALUES (31, 1, 'odd'), (32, 1, 'even');
INSERT INTO output_tags_map (output_tag_id, output_id) SELECT 32 - output_id % 2, output_id FROM outputs;
INSERT INTO tx_labels (tx_label_id, user_id, label) VALUES (41, 1, 'odd'), (42, 1, 'even');
INSERT INTO tx_labels_map (tx_label_id, transaction_id)
SELECT 42 - transaction_id % 2, transaction_id FROM transactions;
";

async fn seeded() -> (StorageSqlx, AuthId) {
    let storage = StorageSqlx::in_memory().await.unwrap();
    let identity = "02".repeat(33);
    storage.migrate("find-pages", &identity).await.unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
    assert_eq!(user.user_id, 1, "the seed's user");
    sqlx::raw_sql(SEED).execute(storage.writer()).await.unwrap();
    (storage, AuthId::with_user_id(identity, user.user_id))
}

/// Each page of rows 2 to 5 (`since` leaves row 1 out) and what it holds.
/// `(limit, offset)`; no page at all is `None`.
type Page = Option<(Option<u32>, Option<u32>)>;
const PAGES: [(Page, &[i64]); 8] = [
    (None, &[2, 3, 4, 5]),
    (Some((None, None)), &[2, 3, 4, 5]),
    (Some((Some(2), None)), &[2, 3]),
    (Some((Some(2), Some(1))), &[3, 4]),
    (Some((Some(2), Some(3))), &[5]),
    (Some((Some(2), Some(4))), &[]),
    (Some((Some(u32::MAX), Some(u32::MAX))), &[]),
    (Some((Some(0), Some(0))), &[]),
];

fn base(page: Page) -> FindSincePagedArgs {
    FindSincePagedArgs {
        since: Some(Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 1).unwrap()),
        paged: page.map(|(limit, offset)| Paged { limit, offset }),
        order_descending: None,
    }
}

#[tokio::test]
async fn a_find_answers_its_page() {
    let (storage, auth) = seeded().await;
    for (page, expected) in PAGES {
        let found = storage
            .find_outputs(
                &auth,
                FindOutputsArgs {
                    base: base(page),
                    basket_id: Some(101),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let ids: Vec<i64> = found.iter().map(|row| row.output_id).collect();
        assert_eq!(ids, expected, "outputs, {page:?}");

        let found = storage
            .find_output_baskets(
                &auth,
                FindOutputBasketsArgs {
                    base: base(page),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let ids: Vec<i64> = found.iter().map(|row| row.basket_id - 100).collect();
        assert_eq!(ids, expected, "baskets, {page:?}");

        let found = storage
            .find_certificates(
                &auth,
                FindCertificatesArgs {
                    base: base(page),
                    certifiers: Some(vec!["certifier".into()]),
                    types: Some(vec!["type".into()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let ids: Vec<i64> = found.iter().map(|row| row.certificate_id).collect();
        assert_eq!(ids, expected, "certificates, {page:?}");

        let found = storage
            .find_proven_tx_reqs(
                &auth,
                FindProvenTxReqsArgs {
                    base: base(page),
                    status: Some(vec![ProvenTxReqStatus::Completed]),
                    txids: Some((1..=5).map(|x| format!("txid-{x}")).collect()),
                },
            )
            .await
            .unwrap();
        let ids: Vec<i64> = found.iter().map(|row| row.proven_tx_req_id).collect();
        assert_eq!(ids, expected, "requests, {page:?}");
    }
}

/// The pages of the lists by tag and by label: rows 1, 3 and 5 are `odd`,
/// 2 and 4 `even`. `(names, limit, offset)`, the rows, the total (a zero
/// limit answers a zero total, the reference's rule).
type Listed = (
    &'static [&'static str],
    Option<u32>,
    i32,
    &'static [u64],
    u32,
);

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

#[tokio::test]
async fn a_list_of_outputs_answers_its_page_and_its_count() {
    let (storage, auth) = seeded().await;
    let pages: [Listed; 9] = [
        (&[], None, 0, &[1, 2, 3, 4, 5], 5),
        (&[], Some(2), 1, &[2, 3], 5),
        (&[], Some(2), -1, &[5, 4], 5),
        (&[], Some(2), 5, &[], 5),
        (&[], Some(0), 0, &[], 0),
        (&["odd"], None, 0, &[1, 3, 5], 3),
        (&["odd"], Some(1), 1, &[3], 3),
        (&["odd", "even"], Some(3), 1, &[2, 3, 4], 5),
        (&["odd"], Some(2), 3, &[], 3),
    ];
    for (tags, limit, offset, expected, total) in pages {
        // Every output is in `basket-1`; no basket named lists the same.
        for basket in ["basket-1", ""] {
            let args = ListOutputsArgs {
                basket: basket.into(),
                tags: Some(names(tags)),
                tag_query_mode: Some(QueryMode::Any),
                include: None,
                include_custom_instructions: None,
                include_tags: None,
                include_labels: None,
                limit,
                offset: Some(offset),
                seek_permission: None,
            };
            let result = storage.list_outputs(&auth, args).await.unwrap();
            // An output's amount is its row's number.
            let rows: Vec<u64> = result.outputs.iter().map(|o| o.satoshis).collect();
            let context = format!("{tags:?} {limit:?} {offset} in {basket:?}");
            assert_eq!(rows, expected, "{context}");
            assert_eq!(u64::from(total), result.total_outputs, "{context}");
        }
    }
}

#[tokio::test]
async fn a_list_of_actions_by_label_answers_its_page_and_its_count() {
    let (storage, auth) = seeded().await;
    let pages: [Listed; 4] = [
        (&["odd"], None, 0, &[1, 3, 5], 3),
        (&["odd"], Some(1), 1, &[3], 3),
        (&["odd", "even"], Some(5), 0, &[1, 2, 3, 4, 5], 5),
        (&["odd"], Some(0), 0, &[], 0),
    ];
    for (labels, limit, offset, expected, total) in pages {
        let args = ListActionsArgs {
            labels: names(labels),
            label_query_mode: Some(QueryMode::Any),
            include_labels: None,
            include_inputs: None,
            include_input_source_locking_scripts: None,
            include_input_unlocking_scripts: None,
            include_outputs: None,
            include_output_locking_scripts: None,
            limit,
            offset: Some(offset.unsigned_abs()),
            seek_permission: None,
        };
        let result = storage.list_actions(&auth, args).await.unwrap();
        let rows: Vec<String> = result.actions.into_iter().map(|a| a.description).collect();
        let expected: Vec<String> = expected.iter().map(|x| format!("action-{x}")).collect();
        let context = format!("{labels:?} {limit:?} {offset}");
        assert_eq!(rows, expected, "{context}");
        assert_eq!(result.total_actions, total, "{context}");
    }
}
