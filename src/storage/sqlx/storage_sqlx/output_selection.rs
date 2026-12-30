use super::{sequence_number_from_row, Result, Row, StorageSqlx, TableOutput};
use crate::storage::sqlx::amounts::IS_COIN;
use crate::storage::sqlx::contested_change::leaving_out;
use crate::storage::sqlx::create_action::{record_received_rule, MANAGED_CHANGE_CLAUSE};
use crate::storage::sqlx::kept_script::KeptScripts;
use crate::storage::sqlx::received_rule::{ReceivedRule, RECEIVED_BELOW_PROOF};
use crate::storage::sqlx::stored_rows::get;

/// The public allocator's signature names no received rule (R1 (d)), so it
/// is read as the create door reads an action that names none (#304).
const NAMES_THE_RULE: bool = false;

impl StorageSqlx {
    /// Find a spendable change output suitable for use as input.
    ///
    /// Looks for wallet-managed change in the specified basket: spendable,
    /// `P2PKH`, `provided_by = 'storage'`, purpose `change` or `receive`,
    /// with a derivation prefix and suffix, its parent `completed`,
    /// `unproven`, or `sending` unless `exclude_sending` (the reference's
    /// filters, #295). A received coin (one of a transaction not the wallet's own) is taken as
    /// the create door takes one for an action that names no rule
    /// (`received_rule.rs`), after every other coin, and the transaction
    /// given one below its proof carries the rule's label.
    ///
    /// The claim is the guarded `UPDATE` (`spendable = 1 AND spent_by IS
    /// NULL`), not the read: two callers never allocate the same coin. A
    /// candidate another caller took between the read and the claim is
    /// skipped and the next one is read.
    ///
    /// # Arguments
    /// * `user_id` - The user who owns the outputs
    /// * `basket_id` - The basket to search in
    /// * `_target_satoshis` - Target satoshi amount (for future optimization)
    /// * `_exclude_sending` - Whether to exclude outputs from sending transactions
    /// * `_transaction_id` - The transaction that will use this input
    pub async fn allocate_change_input(
        &self,
        user_id: i64,
        basket_id: i64,
        target_satoshis: i64,
        exclude_sending: bool,
        transaction_id: i64,
    ) -> Result<Option<TableOutput>> {
        // Strategy: select the smallest output >= target_satoshis to minimize change,
        // or the largest output if none meet the target. The filters are the
        // reference's (#295): its managed-change WHERE and its parent statuses
        // (`StorageKnex.allocateChangeInput` 2230-2231, 2241-2250, 2256).
        // A row's amount is never below 0 there (IS_COIN), so `-o.satoshis`
        // is held.
        let statuses = if exclude_sending {
            "('completed', 'unproven')"
        } else {
            "('completed', 'unproven', 'sending')"
        };
        let rule = self.unnamed_rule().await?;
        let (received, received_last) = (rule.offered_clause(), rule.received_last());
        let not_withheld = leaving_out(&self.withheld_change_of(user_id).await?.ids);
        let base_query = format!(
            r#"
            SELECT o.output_id, o.user_id, o.transaction_id, o.basket_id, o.txid, o.vout,
                   o.satoshis, o.locking_script, o.script_length, o.script_offset,
                   o.type, o.provided_by, o.purpose, o.output_description, o.sequence_number,
                   o.spending_description, o.change, o.derivation_prefix, o.derivation_suffix,
                   o.sender_identity_key, o.custom_instructions, o.created_at, o.updated_at,
                   {RECEIVED_BELOW_PROOF} AS received
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.user_id = ?
              AND o.basket_id = ?
              AND o.change = 1
              AND o.spendable = 1
              AND o.spent_by IS NULL
              AND o.transaction_id != ?
              AND t.status IN {statuses}
              {MANAGED_CHANGE_CLAUSE}
              AND {IS_COIN}
              {received}
              {not_withheld}
            ORDER BY {received_last}
              CASE WHEN o.satoshis >= ? THEN 0 ELSE 1 END,
              CASE WHEN o.satoshis >= ? THEN o.satoshis ELSE -o.satoshis END
            LIMIT 1
            "#
        );

        loop {
            let Some(row) = sqlx::query(sqlx::AssertSqlSafe(base_query.as_str()))
                .bind(user_id)
                .bind(basket_id)
                .bind(transaction_id)
                .bind(target_satoshis)
                .bind(target_satoshis)
                .fetch_optional(&self.reader)
                .await?
            else {
                return Ok(None);
            };
            // Read whole ahead of the claim: a coin whose row cannot be read,
            // or whose script is not held, is not taken.
            let output_id: i64 = get(&row, "output_id")?;
            let received: bool = get(&row, "received")?;
            let locking_script = self
                .whole_script(
                    &mut KeptScripts::default(),
                    output_id,
                    get(&row, "locking_script")?,
                )
                .await?;
            let now = chrono::Utc::now();
            let output = TableOutput {
                output_id,
                user_id: get(&row, "user_id")?,
                transaction_id: get(&row, "transaction_id")?,
                basket_id: row.try_get("basket_id").ok(),
                txid: get(&row, "txid")?,
                vout: get(&row, "vout")?,
                satoshis: get(&row, "satoshis")?,
                locking_script,
                script_length: row.try_get("script_length").unwrap_or(0),
                script_offset: row.try_get("script_offset").unwrap_or(0),
                output_type: get(&row, "type")?,
                provided_by: row.try_get("provided_by").unwrap_or_default(),
                purpose: row.try_get("purpose").ok(),
                output_description: row.try_get("output_description").ok(),
                // As the claim writes them.
                spent_by: Some(transaction_id),
                spendable: false,
                sequence_number: sequence_number_from_row(&row).ok().flatten(),
                spending_description: row.try_get("spending_description").ok(),
                change: row.try_get::<bool, _>("change").unwrap_or(false),
                derivation_prefix: row.try_get("derivation_prefix").ok(),
                derivation_suffix: row.try_get("derivation_suffix").ok(),
                sender_identity_key: row.try_get("sender_identity_key").ok(),
                custom_instructions: row.try_get("custom_instructions").ok(),
                created_at: row.try_get("created_at").unwrap_or(now),
                updated_at: row.try_get("updated_at").unwrap_or(now),
            };

            // Claim the output (allocated to this transaction) only if it is
            // still free: the read above holds no lock.
            let Some(mut write) = self.of_user(user_id).write_tx_to_pick().await? else {
                // What an opening left owed is recorded now: read again.
                return Box::pin(self.allocate_change_input(
                    user_id,
                    basket_id,
                    target_satoshis,
                    exclude_sending,
                    transaction_id,
                ))
                .await;
            };
            let claimed = sqlx::query(
                "UPDATE outputs SET spendable = 0, spent_by = ? \
                 WHERE output_id = ? AND spendable = 1 AND spent_by IS NULL",
            )
            .bind(transaction_id)
            .bind(output_id)
            .execute(&mut *write)
            .await?
            .rows_affected();
            if claimed == 0 {
                continue;
            }
            if received {
                record_received_rule(&mut write, user_id, transaction_id).await?;
            }
            super::commit(write).await?;

            return Ok(Some(output));
        }
    }

    /// The received rule the two calls here are read under.
    async fn unnamed_rule(&self) -> Result<ReceivedRule> {
        ReceivedRule::read_on(&mut *self.pool().acquire().await?, NAMES_THE_RULE).await
    }

    /// Count the change outputs `allocate_change_input` would take for a
    /// user in a basket.
    ///
    /// # Arguments
    /// * `_user_id` - The user who owns the outputs
    /// * `_basket_id` - The basket to count in
    /// * `_exclude_sending` - Whether to exclude outputs from sending transactions
    pub async fn count_change_inputs(
        &self,
        user_id: i64,
        basket_id: i64,
        exclude_sending: bool,
    ) -> Result<i64> {
        let statuses = if exclude_sending {
            "('completed', 'unproven')"
        } else {
            "('completed', 'unproven', 'sending')"
        };
        let received = self.unnamed_rule().await?.offered_clause();
        let not_withheld = leaving_out(&self.withheld_change_of(user_id).await?.ids);
        let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            r#"
            SELECT COUNT(*)
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.user_id = ?
              AND o.basket_id = ?
              AND o.change = 1
              AND o.spendable = 1
              AND o.spent_by IS NULL
              AND t.status IN {statuses}
              {MANAGED_CHANGE_CLAUSE}
              AND {IS_COIN}
              {received}
              {not_withheld}
            "#
        )))
        .bind(user_id)
        .bind(basket_id)
        .fetch_one(self.pool())
        .await?;

        Ok(count.0)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Arc, StorageSqlx, Utc, WalletStorageWriter};

    /// Review F7 of bsv-wallet-cli #44: the public `allocate_change_input`
    /// read on the reader and wrote on the writer with no guard, so two
    /// callers could allocate the same coin. Sixteen callers race for three
    /// coins: exactly three win, three distinct coins, each coin's `spent_by`
    /// the winner's transaction.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn racing_callers_never_allocate_the_same_change_coin() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f7.db");
        let storage = Arc::new(StorageSqlx::open(&path.to_string_lossy()).await.unwrap());
        storage.migrate("f7", &"0".repeat(64)).await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        let basket = storage
            .find_or_create_default_basket(user.user_id)
            .await
            .unwrap();

        let now = Utc::now();
        let insert_tx = |status: &'static str, reference: String| {
            let storage = Arc::clone(&storage);
            async move {
                sqlx::query(
                    "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
                     version, lock_time, description, created_at, updated_at) \
                     VALUES (?, ?, ?, 0, 0, 1, 0, 'f7', ?, ?)",
                )
                .bind(user.user_id)
                .bind(status)
                .bind(reference)
                .bind(now)
                .bind(now)
                .execute(storage.writer())
                .await
                .unwrap()
                .last_insert_rowid()
            }
        };
        let funding = insert_tx("completed", "f7-funding".to_string()).await;
        for vout in 0..3 {
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, \
                 locking_script, txid, type, spendable, change, provided_by, purpose, \
                 derivation_prefix, derivation_suffix, output_description, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 1000, X'51', ?, 'P2PKH', 1, 1, 'storage', 'change', \
                 'prefix', 'suffix', 'f7', ?, ?)",
            )
            .bind(user.user_id)
            .bind(funding)
            .bind(basket.basket_id)
            .bind(vout)
            .bind("f7".repeat(32))
            .bind(now)
            .bind(now)
            .execute(storage.writer())
            .await
            .unwrap();
        }
        let mut spenders = Vec::new();
        for i in 0..16 {
            spenders.push(insert_tx("unsigned", format!("f7-spender-{i}")).await);
        }

        let barrier = Arc::new(tokio::sync::Barrier::new(spenders.len()));
        let calls: Vec<_> = spenders
            .iter()
            .map(|&spender| {
                let storage = Arc::clone(&storage);
                let barrier = Arc::clone(&barrier);
                tokio::spawn(async move {
                    barrier.wait().await;
                    let got = storage
                        .allocate_change_input(user.user_id, basket.basket_id, 500, false, spender)
                        .await
                        .unwrap();
                    (spender, got.map(|o| o.output_id))
                })
            })
            .collect();
        let mut won = Vec::new();
        for call in calls {
            if let (spender, Some(output_id)) = call.await.unwrap() {
                won.push((spender, output_id));
            }
        }

        assert_eq!(won.len(), 3, "three coins, three winners: {won:?}");
        let mut coins: Vec<i64> = won.iter().map(|w| w.1).collect();
        coins.sort();
        coins.dedup();
        assert_eq!(coins.len(), 3, "no coin allocated twice: {won:?}");
        for (spender, output_id) in won {
            let (spent_by,): (Option<i64>,) =
                sqlx::query_as("SELECT spent_by FROM outputs WHERE output_id = ?")
                    .bind(output_id)
                    .fetch_one(storage.pool())
                    .await
                    .unwrap();
            assert_eq!(spent_by, Some(spender));
        }
    }

    /// A row that holds no amount is not offered and not counted.
    #[tokio::test]
    async fn a_row_that_holds_no_amount_is_not_offered() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("rows", &"0".repeat(64)).await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        let user = user.user_id;
        let basket = storage.find_or_create_default_basket(user).await.unwrap();
        let basket = basket.basket_id;
        for reference in ["funding", "spender"] {
            sqlx::query(
                "INSERT INTO transactions (user_id, status, reference, is_outgoing, description) \
                 VALUES (?, 'completed', ?, 0, 'rows')",
            )
            .bind(user)
            .bind(reference)
            .execute(storage.writer())
            .await
            .unwrap();
        }
        let supply = 2_100_000_000_000_000;
        for (vout, satoshis) in [-1, i64::MIN, 100, 0, supply + 1, i64::MAX, supply]
            .into_iter()
            .enumerate()
        {
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, \
                 locking_script, txid, type, spendable, change, provided_by, purpose, \
                 derivation_prefix, derivation_suffix) \
                 VALUES (?, 1, ?, ?, ?, X'51', ?, 'P2PKH', 1, 1, 'storage', 'change', 'p', 's')",
            )
            .bind(user)
            .bind(basket)
            .bind(vout as i64)
            .bind(satoshis)
            .bind("f7".repeat(32))
            .execute(storage.writer())
            .await
            .unwrap();
        }
        let counted = storage.count_change_inputs(user, basket, false).await;
        let mut offered = Vec::new();
        while let Some(coin) = storage
            .allocate_change_input(user, basket, 500, false, 2)
            .await
            .unwrap()
        {
            offered.push(coin.satoshis);
        }
        assert_eq!((counted.unwrap(), offered), (3, vec![supply, 100, 0]));
    }
}
