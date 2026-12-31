//! The coins read once give, pick for pick, what a query for each pick gives.

use super::super::allocation::{ChangePick, PickReservation};
use super::super::test_support::seed_tagged_change_output;
use super::*;
use crate::storage::sqlx::received_rule::Named;
use crate::storage::WalletStorageWriter;
use crate::{ReceivedTake, StorageSqlx};

struct Dice(u64);

impl Dice {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }

    /// Some of `ids`, one in `n` left out.
    fn most(&mut self, ids: &[i64], n: u64) -> Vec<i64> {
        ids.iter().copied().filter(|_| self.below(n) != 0).collect()
    }
}

/// Forty coins of a few amounts: proven, unproven, received with a node's word
/// and without one, and one whose transaction spends a coin another holds.
async fn store() -> (StorageSqlx, i64, i64, Vec<i64>) {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("coins", "02test_key").await.unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage.find_or_insert_user("02user_key").await.unwrap();
    let user_id = user.user_id;
    for i in 0..40i64 {
        let status = ["completed", "unproven", "unproven", "unproven"][i as usize % 4];
        let amount = 100 * (1 + i * 7 % 6);
        seed_tagged_change_output(&storage, user_id, amount, status, &format!("{i:x}")).await;
    }
    for sql in [
        "UPDATE transactions SET is_outgoing = 0 WHERE transaction_id % 4 IN (3, 0)",
        "UPDATE outputs SET purpose = 'receive' WHERE transaction_id % 4 IN (3, 0)",
        "INSERT INTO action_records (transaction_id, over_unproven) \
         SELECT transaction_id, 0 FROM transactions",
        "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
         SELECT txid, 'a node', 'seen', CURRENT_TIMESTAMP FROM transactions \
         WHERE transaction_id % 8 <> 0",
        "UPDATE outputs SET spendable = 0, spent_by = 6 WHERE output_id = 1",
        "INSERT INTO monitor_events (event, details) \
         VALUES ('inputHeldByAnother', '{\"transactionId\":2,\"outputId\":1}')",
    ] {
        sqlx::query(sql).execute(storage.writer()).await.unwrap();
    }
    let basket = storage.find_or_create_default_basket(user_id).await;
    let ids = sqlx::query_scalar("SELECT output_id FROM outputs ORDER BY output_id");
    let ids = ids.fetch_all(storage.pool()).await.unwrap();
    (storage, user_id, basket.unwrap().basket_id, ids)
}

/// Every pick until there is none, the first `by_query` by query.
async fn picks(
    conn: &mut SqliteConnection,
    owner: (i64, i64),
    by_query: usize,
    targets: &[(u64, bool)],
    pick: &mut ChangePick<'_>,
) -> Vec<Option<(i64, u64, String, bool, usize)>> {
    let mut coins = ChangeCoins::after(by_query);
    let mut scripts = KeptScripts::default();
    let mut withheld = WithheldOnce::default();
    let mut out = Vec::new();
    for (target, covered) in targets {
        let ids = (owner.0, owner.1, 7);
        let coin = coins.pick(
            conn,
            ids,
            (*target, *covered),
            pick,
            &mut scripts,
            &mut withheld,
        );
        let coin = coin.await.unwrap();
        out.push(coin.map(|c| {
            let script = c.locking_script.len();
            (c.output_id, c.satoshis, c.txid, c.received, script)
        }));
    }
    out
}

#[tokio::test]
async fn coins_read_once_are_picked_as_a_query_for_each_picks_them() {
    let (storage, user_id, basket_id, ids) = store().await;
    let owner = (user_id, basket_id);
    let mut conn = storage.pool().acquire().await.unwrap();
    let mut withheld = WithheldOnce::default();
    let withheld = withheld.read(&mut conn, user_id).await.unwrap();
    assert_eq!(withheld, [2], "the store withholds a coin");
    let mut dice = Dice(0x2545_f491_4f6c_dd1d);
    let (mut picked, mut received) = (0, 0);
    for round in 0..60 {
        let rule = ReceivedRule {
            least: [ReceivedTake::Node, ReceivedTake::NodeCounted][round % 2],
            named: if round % 3 == 0 {
                &Named::Whole
            } else {
                &Named::Nothing
            },
            ..ReceivedRule::default()
        };
        let targets: Vec<(u64, bool)> = (0..42)
            .map(|_| (dice.below(700), dice.below(4) == 0))
            .collect();
        let (some, skip) = (dice.most(&ids, 4), dice.most(&ids, 2));
        let offer = (round % 5 != 0).then_some(&some[..]);
        let skip = if round % 4 == 0 { &skip[..] } else { &[] };
        // What another call of this process holds.
        let others = dice.most(&ids, 2);
        let few = dice.below(4) as usize;
        let mut dry = Vec::new();
        let mut within = Vec::new();
        for by_query in [usize::MAX, few] {
            let mut other = PickReservation::new(Default::default());
            for id in others.iter().take(round % 7) {
                assert!(other.try_take(*id));
            }
            let mut reserved = PickReservation::new(other.in_flight.clone());
            let mut pick = ChangePick::DryRun {
                reserved: &mut reserved,
                skip,
                offer,
                rule,
                must_spend: &[],
            };
            dry.push(picks(&mut conn, owner, by_query, &targets, &mut pick).await);

            let mut write = storage.write_tx().await.unwrap();
            let mut pick = ChangePick::Within {
                allowed: &some,
                rule,
                must_spend: &[],
            };
            within.push(picks(&mut write, owner, by_query, &targets, &mut pick).await);
            write.rollback().await.unwrap();
        }
        assert_eq!(dry[0], dry[1], "round {round}: a dry run");
        assert_eq!(within[0], within[1], "round {round}: under the lock");
        for coin in dry[1].iter().chain(&within[1]).flatten() {
            assert_ne!(coin.0, 2, "a withheld coin is picked");
            picked += 1;
            received += usize::from(coin.3);
        }
    }
    assert!(picked > 1_000 && received > 200, "{picked}, {received}");
}

/// The coins a dry run picks of `offer`, all read before the first pick, for
/// `then` covered or not, `since` written after the first.
async fn picked_since(offer: &[i64], ahead: &str, since: &str, then: &[bool]) -> Vec<i64> {
    let (storage, user_id, basket_id, _) = store().await;
    let written = sqlx::AssertSqlSafe(ahead.to_string());
    sqlx::raw_sql(written)
        .execute(storage.writer())
        .await
        .unwrap();
    let mut conn = storage.pool().acquire().await.unwrap();
    let mut reserved = PickReservation::new(Default::default());
    let mut pick = ChangePick::DryRun {
        reserved: &mut reserved,
        skip: &[],
        offer: Some(offer),
        rule: ReceivedRule::default(),
        must_spend: &[],
    };
    let (mut coins, mut scripts) = (ChangeCoins::after(0), KeptScripts::default());
    let mut withheld = WithheldOnce::default();
    let ids = (user_id, basket_id, 0);
    let mut picked = Vec::new();
    for covered in std::iter::once(&false).chain(then) {
        let coin = coins.pick(
            &mut conn,
            ids,
            (1, *covered),
            &mut pick,
            &mut scripts,
            &mut withheld,
        );
        picked.extend(coin.await.unwrap().map(|coin| coin.output_id));
        if picked.len() == 1 {
            let written = sqlx::AssertSqlSafe(since.to_string());
            sqlx::raw_sql(written)
                .execute(storage.writer())
                .await
                .unwrap();
        }
    }
    assert_eq!(reserved.mine, picked, "a coin passed over is let go");
    picked
}

const RECORD: &str = "INSERT INTO monitor_events (event, details) \
     VALUES ('inputHeldByAnother', '{\"transactionId\":2,\"outputId\":1}')";
const NO_RECORD: &str = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";

/// A coin withheld after the coins were read is passed over.
#[tokio::test]
async fn a_coin_withheld_since_the_coins_were_read_is_passed_over() {
    let offer = [13, 2, 6];
    let stands = picked_since(&offer, NO_RECORD, "SELECT 1", &[false; 2]).await;
    assert_eq!(stands, [13, 2, 6], "the next in order is the coin");
    let withheld = picked_since(&offer, NO_RECORD, RECORD, &[false; 2]).await;
    assert_eq!(withheld, [13, 6]);
}

/// A received coin whose proof is taken back after the coins were read is
/// among the last: not picked for a covered action, and last for another.
#[tokio::test]
async fn a_received_coin_unproven_since_the_coins_were_read_is_among_the_last() {
    let offer = [13, 37, 2, 6];
    let proven = "UPDATE transactions SET is_outgoing = 0 WHERE transaction_id = 37; \
         DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    let since = "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 37";
    let stands = picked_since(&offer, proven, "SELECT 1", &[true, false, false]).await;
    assert_eq!(stands, [13, 37, 2, 6], "the next in order is the coin");
    let taken_back = picked_since(&offer, proven, since, &[true, true, true, false]).await;
    assert_eq!(taken_back, [13, 2, 6, 37]);
}

/// A coin of the wallet's own whose proof is taken back after the coins were
/// read is picked as a query puts it: after the proven ones that cover.
#[tokio::test]
async fn a_coin_unproven_since_the_coins_were_read_is_among_the_unproven() {
    let offer = [13, 25, 37, 2];
    let since = "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 25";
    let stands = picked_since(&offer, NO_RECORD, "SELECT 1", &[false; 3]).await;
    assert_eq!(stands, [13, 25, 37, 2], "the next in order is the coin");
    let taken_back = picked_since(&offer, NO_RECORD, since, &[false; 3]).await;
    assert_eq!(taken_back[..2], [13, 37], "a proven coin goes ahead of it");
    let by_query = {
        let ahead = format!("{NO_RECORD}; {since}");
        picked_since(&offer[1..], &ahead, "SELECT 1", &[false; 2]).await
    };
    assert_eq!(
        taken_back[1..],
        by_query,
        "as coins read after it are picked"
    );
}

/// A coin that arrives, is let go by another call or is proven after the coins
/// were read is not seen by the pre-check, which holds no lock. The pick under
/// the write reads the coins as they stand, and sees each of them, where it is
/// among the coins that pick may take.
#[tokio::test]
async fn the_pick_under_the_write_sees_a_coin_the_pre_check_does_not() {
    // The next in order: free, and of the least amount that covers.
    const NEXT: i64 = 25;
    for (what, ahead, since) in [
        (
            "arrives",
            "UPDATE transactions SET status = 'sending' WHERE transaction_id = 25",
            "UPDATE transactions SET status = 'completed' WHERE transaction_id = 25",
        ),
        (
            "is let go",
            "UPDATE outputs SET spendable = 0, spent_by = 7 WHERE output_id = 25",
            "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = 25",
        ),
        (
            "is proven",
            "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 25",
            "UPDATE transactions SET status = 'completed' WHERE transaction_id = 25",
        ),
    ] {
        let (storage, user_id, basket_id, _) = store().await;
        let write = |sql: &'static str| {
            let writer = storage.writer().clone();
            async move { sqlx::raw_sql(sql).execute(&writer).await.unwrap() }
        };
        write(NO_RECORD).await;
        write(ahead).await;
        let offer = [13, NEXT, 37];
        let mut conn = storage.pool().acquire().await.unwrap();
        let mut reserved = PickReservation::new(Default::default());
        let mut dry = ChangePick::DryRun {
            reserved: &mut reserved,
            skip: &[],
            offer: Some(&offer),
            rule: ReceivedRule::default(),
            must_spend: &[],
        };
        let (mut coins, mut scripts) = (ChangeCoins::after(0), KeptScripts::default());
        let mut withheld = WithheldOnce::default();
        let mut pre_check = Vec::new();
        for _ in 0..2 {
            let ids = (user_id, basket_id, 0);
            let coin = coins.pick(
                &mut conn,
                ids,
                (1, false),
                &mut dry,
                &mut scripts,
                &mut withheld,
            );
            pre_check.push(coin.await.unwrap().unwrap().output_id);
            write(since).await;
        }
        assert_eq!(pre_check, [13, 37], "{what}: the pre-check goes past it");

        let mut tx = storage.write_tx().await.unwrap();
        let mut picked = Vec::new();
        for by_query in [0, usize::MAX] {
            let mut within = ChangePick::Within {
                allowed: &offer,
                rule: ReceivedRule::default(),
                must_spend: &[],
            };
            sqlx::raw_sql("SAVEPOINT picks")
                .execute(&mut *tx)
                .await
                .unwrap();
            let targets = [(1, false); 3];
            let owner = (user_id, basket_id);
            let coins = picks(&mut tx, owner, by_query, &targets, &mut within).await;
            picked.push(coins.into_iter().flatten().map(|c| c.0).collect::<Vec<_>>());
            sqlx::raw_sql("ROLLBACK TO picks")
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        assert_eq!(picked[0], [13, NEXT, 37], "{what}: the write sees it");
        assert_eq!(picked[0], picked[1], "{what}: as a query for each");
    }
}

/// A coin spent after the coins were read is passed over.
#[tokio::test]
async fn a_coin_taken_since_the_coins_were_read_is_passed_over() {
    let (storage, user_id, basket_id, _) = store().await;
    let mut conn = storage.pool().acquire().await.unwrap();
    let mut reserved = PickReservation::new(Default::default());
    let mut pick = ChangePick::DryRun {
        reserved: &mut reserved,
        skip: &[],
        offer: None,
        rule: ReceivedRule::default(),
        must_spend: &[],
    };
    let (mut coins, mut scripts) = (ChangeCoins::after(0), KeptScripts::default());
    let mut withheld = WithheldOnce::default();
    let ids = (user_id, basket_id, 0);
    let mut ids_picked = Vec::new();
    for _ in 0..2 {
        let coin = coins.pick(
            &mut conn,
            ids,
            (1, false),
            &mut pick,
            &mut scripts,
            &mut withheld,
        );
        ids_picked.push(coin.await.unwrap().unwrap().output_id);
        // The next in order.
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = 7 WHERE output_id = 25")
            .execute(storage.writer())
            .await
            .unwrap();
    }
    assert_eq!(ids_picked, [13, 37]);
    assert_eq!(reserved.mine, ids_picked, "the coin passed over is let go");
}
