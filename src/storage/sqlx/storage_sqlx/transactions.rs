use super::list_outputs::{bind_all, push_page};
use super::{
    AbortActionArgs, AuthId, Duration, FindTransactionsArgs, ListActionsArgs, ListActionsResult,
    Result, StorageSqlx, TableTransaction, Utc,
};
use crate::storage::entities::TransactionStatus;
use crate::storage::sqlx::amounts::{self, NotAmounts, IS_PROOF};
use crate::storage::sqlx::internalize_action::{
    validate_array_bound, MAXIMUM_WALLET_COLLECTION_ITEMS,
};
use crate::storage::sqlx::kept_script::KeptScripts;
use crate::storage::sqlx::label::normalize_label;
use crate::storage::sqlx::stored_rows::{
    counted, flag, get, output_txid, readable, whole, Unreadable,
};
use crate::storage::sqlx::unread_bytes::{bytes_of_on, bytes_of_row_on};
use crate::storage::traits::Paged;
use crate::wallet::internalize_args::validate_label;
use sqlx::sqlite::SqliteRow;

#[cfg(test)]
#[path = "list_action_inputs_tests.rs"]
mod list_action_inputs_tests;

/// The proof-request statuses whose raw bytes `get_proven_or_raw_tx` serves,
/// as `getProvenOrRawTx` (ts-stack@edf6e03 `StorageKnex.ts:202`); createAction's
/// review evidence reads the same set (#389).
pub(in crate::storage::sqlx) const RAW_TX_REQ_STATUSES: &str =
    "'unsent', 'unmined', 'unconfirmed', 'sending', 'nosend', 'completed'";

impl StorageSqlx {
    /// The raw transaction of a known valid transaction, as
    /// `getRawTxOfKnownValidTransaction` reads it without a slice
    /// (ts-stack@edf6e03 `StorageKnex.ts:507-508`, through `getProvenOrRawTx`
    /// at 189-211): the `proven_txs` row, else a `proven_tx_reqs` row in one
    /// of the six served statuses. With neither there is none, though the
    /// action's own row (`transactions.raw_tx`) holds the bytes (#351).
    ///
    /// Such a row says that the transaction is held, whatever bytes stand in
    /// it, or none (a sync writes a request that came without its bytes with
    /// empty ones); its bytes are the ones that hash to `txid`, from that row
    /// or another of it, or none (`unread_bytes::bytes_of_on`, #977). A row is
    /// found by that read's spellings of the txid.
    pub async fn get_proven_or_raw_tx(&self, txid: &str) -> Result<Option<Vec<u8>>> {
        let mut conn = self.pool().acquire().await?;
        let mut held: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT raw_tx FROM proven_txs WHERE txid IN (?1, lower(?1), upper(?1))",
        )
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
        if held.is_none() {
            held = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT raw_tx FROM proven_tx_reqs WHERE txid IN (?1, lower(?1), upper(?1)) \
                   AND status IN ({RAW_TX_REQ_STATUSES})"
            )))
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
        }
        match held {
            None => Ok(None),
            held => bytes_of_on(&mut conn, txid, held).await,
        }
    }
}

/// An action's row, its bytes as they are stored. A figure that is none reads
/// as one not set, as a sync's chunk sends it.
fn action(row: &SqliteRow) -> Result<TableTransaction> {
    let status = serde_json::from_value(get::<String>(row, "status")?.into());
    let version = whole(row, "version")?.and_then(|held| i32::try_from(held).ok());
    let lock_time = whole(row, "lock_time")?.filter(|held| u32::try_from(*held).is_ok());
    let net = whole(row, "satoshis")?.and_then(amounts::net_held);
    Ok(TableTransaction {
        transaction_id: get(row, "transaction_id")?,
        user_id: get(row, "user_id")?,
        txid: get(row, "txid")?,
        status: status.unwrap_or(TransactionStatus::Unprocessed),
        reference: get(row, "reference")?,
        description: get(row, "description")?,
        satoshis: net.unwrap_or(0),
        version: version.unwrap_or(1),
        lock_time: lock_time.unwrap_or(0),
        raw_tx: get(row, "raw_tx")?,
        input_beef: get(row, "input_beef")?,
        is_outgoing: flag(row, "is_outgoing")?,
        proof_txid: get(row, "proof_txid")?,
        created_at: get(row, "created_at")?,
        updated_at: get(row, "updated_at")?,
    })
}

impl StorageSqlx {
    /// The actions of the store that `args` asks for, by when each was last
    /// written. `no_raw_tx` leaves out the bytes and the input bundle; with
    /// them, the bytes are the txid's own, from whichever row holds them.
    pub(super) async fn find_transactions_internal(
        &self,
        args: &FindTransactionsArgs,
    ) -> Result<Vec<TableTransaction>> {
        let statuses = args.status.as_deref().unwrap_or_default();
        let whole_rows = !args.no_raw_tx.unwrap_or(false);
        let bytes = match whole_rows {
            true => "t.raw_tx, t.input_beef",
            false => "NULL AS raw_tx, NULL AS input_beef",
        };
        let mut sql = format!(
            "SELECT t.transaction_id, t.user_id, t.txid, t.status, t.reference, t.description, \
                    t.satoshis, t.version, t.lock_time, t.is_outgoing, p.txid AS proof_txid, \
                    t.created_at, t.updated_at, {bytes} \
             FROM transactions t \
             LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id AND {IS_PROOF} \
             WHERE 1 = 1"
        );
        if !statuses.is_empty() {
            let placeholders = vec!["?"; statuses.len()].join(",");
            sql.push_str(&format!(" AND t.status IN ({placeholders})"));
        }
        if args.base.since.is_some() {
            sql.push_str(" AND t.updated_at > ?");
        }
        sql.push_str(match args.base.order_descending.unwrap_or(false) {
            true => " ORDER BY t.updated_at DESC",
            false => " ORDER BY t.updated_at ASC",
        });
        // SQLite reads an offset beside a limit alone.
        let paged = args.base.paged.as_ref().map(|paged| Paged {
            limit: paged.limit.or(paged.offset.map(|_| u32::MAX)),
            offset: paged.offset,
        });
        let page = push_page(&mut sql, paged.as_ref());

        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for status in statuses {
            query = query.bind(status.as_str());
        }
        if let Some(since) = args.base.since {
            query = query.bind(since);
        }
        let mut conn = self.pool().acquire().await?;
        let rows = bind_all(query, page).fetch_all(&mut *conn).await?;
        let mut found = readable(&rows, action)?;
        if whole_rows {
            for action in &mut found {
                let held = action.raw_tx.take();
                action.raw_tx = bytes_of_row_on(&mut conn, action.txid.as_deref(), held).await?;
            }
        }
        Ok(found)
    }

    pub(super) async fn list_actions_impl(
        &self,
        auth: &AuthId,
        args: ListActionsArgs,
    ) -> Result<ListActionsResult> {
        use bsv_rs::wallet::{
            ActionStatus, Outpoint, QueryMode, WalletAction, WalletActionInput, WalletActionOutput,
        };

        let user_id = self.user_id_of(auth).await?;

        // validateListActionsArgs (ts-stack@edf6e03 validationHelpers.ts
        // 1683-1714): validateArray's bound (105-114) on labels at 1691 (#309).
        validate_array_bound(args.labels.len(), "labels", MAXIMUM_WALLET_COLLECTION_ITEMS)?;
        let mut labels = Vec::with_capacity(args.labels.len());
        for label in &args.labels {
            validate_label(label)?;
            labels.push(normalize_label(label));
        }

        // The wallet's door refuses a limit outside 1..=10000; the reference's
        // storage passes the validated limit through (listActionsKnex.ts:102), no clamp (#226).
        let limit = args.limit.unwrap_or(10);
        let offset = args.offset.unwrap_or(0);
        let label_query_mode = args.label_query_mode.unwrap_or(QueryMode::Any);
        let include_labels = args.include_labels.unwrap_or(false);
        let include_inputs = args.include_inputs.unwrap_or(false);
        let include_outputs = args.include_outputs.unwrap_or(false);
        let include_input_source_locking_scripts =
            args.include_input_source_locking_scripts.unwrap_or(false);
        let include_input_unlocking_scripts = args.include_input_unlocking_scripts.unwrap_or(false);
        let include_output_locking_scripts = args.include_output_locking_scripts.unwrap_or(false);

        // Valid transaction statuses to include
        let valid_statuses = vec![
            "completed",
            "unprocessed",
            "sending",
            "unproven",
            "unsigned",
            "nosend",
            "nonfinal",
        ];

        // If labels are provided, look up their IDs
        let mut label_ids: Vec<i64> = Vec::new();
        if !labels.is_empty() {
            let placeholders: Vec<&str> = labels.iter().map(|_| "?").collect();
            let sql = format!(
                r#"
                SELECT tx_label_id FROM tx_labels
                WHERE user_id = ? AND is_deleted = 0 AND label IN ({})
                "#,
                placeholders.join(",")
            );

            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
            for label in &labels {
                query = query.bind(label);
            }

            let rows = query.fetch_all(&self.reader).await?;
            label_ids = rows
                .iter()
                .map(|r| get(r, "tx_label_id"))
                .collect::<Result<_>>()?;

            // If using 'all' mode and not all labels exist, return empty
            if label_query_mode == QueryMode::All && label_ids.len() < labels.len() {
                return Ok(ListActionsResult {
                    total_actions: 0,
                    actions: vec![],
                });
            }

            // If using 'any' mode and no labels exist, return empty
            if label_query_mode == QueryMode::Any && label_ids.is_empty() && !labels.is_empty() {
                return Ok(ListActionsResult {
                    total_actions: 0,
                    actions: vec![],
                });
            }
        }

        // Build the main query
        let (transactions, total_count): (Vec<_>, u32) = if label_ids.is_empty() {
            // No label filtering - simple query
            let status_placeholders: Vec<&str> = valid_statuses.iter().map(|_| "?").collect();
            let sql = format!(
                r#"
                SELECT transaction_id, txid, satoshis, status, is_outgoing, description, version, lock_time
                FROM transactions
                WHERE user_id = ? AND status IN ({})
                ORDER BY transaction_id ASC
                LIMIT ? OFFSET ?
                "#,
                status_placeholders.join(",")
            );

            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
            for status in &valid_statuses {
                query = query.bind(*status);
            }
            query = query.bind(i64::from(limit)).bind(i64::from(offset));

            let rows = query.fetch_all(&self.reader).await?;

            // Get total count
            let count_sql = format!(
                r#"
                SELECT COUNT(*) as total FROM transactions
                WHERE user_id = ? AND status IN ({})
                "#,
                status_placeholders.join(",")
            );
            let mut count_query = sqlx::query(sqlx::AssertSqlSafe(count_sql)).bind(user_id);
            for status in &valid_statuses {
                count_query = count_query.bind(*status);
            }
            let count_row = count_query.fetch_one(&self.reader).await?;
            let total: i64 = get(&count_row, "total")?;

            (rows, counted(total))
        } else {
            // Label filtering with CTE
            let status_placeholders: String = valid_statuses
                .iter()
                .map(|s| format!("'{}'", s))
                .collect::<Vec<_>>()
                .join(",");
            let label_id_list = vec!["?"; label_ids.len()].join(",");

            let required_count = match label_query_mode {
                QueryMode::All => i64::try_from(label_ids.len()).unwrap_or(i64::MAX),
                QueryMode::Any => 1,
            };

            let sql = format!(
                r#"
                WITH txs_with_labels AS (
                    SELECT t.transaction_id, t.txid, t.satoshis, t.status, t.is_outgoing,
                           t.description, t.version, t.lock_time,
                           (SELECT COUNT(*) FROM tx_labels_map m
                            WHERE m.transaction_id = t.transaction_id
                            AND m.tx_label_id IN ({})
                            AND m.is_deleted = 0) as label_count
                    FROM transactions t
                    WHERE t.user_id = ? AND t.status IN ({})
                )
                SELECT * FROM txs_with_labels WHERE label_count >= ?
                ORDER BY transaction_id ASC
                LIMIT ? OFFSET ?
                "#,
                label_id_list, status_placeholders
            );

            let query = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), label_ids.clone())
                .bind(user_id)
                .bind(required_count)
                .bind(i64::from(limit))
                .bind(i64::from(offset));

            let rows = query.fetch_all(&self.reader).await?;

            // Get total count
            let count_sql = format!(
                r#"
                WITH txs_with_labels AS (
                    SELECT t.transaction_id,
                           (SELECT COUNT(*) FROM tx_labels_map m
                            WHERE m.transaction_id = t.transaction_id
                            AND m.tx_label_id IN ({})
                            AND m.is_deleted = 0) as label_count
                    FROM transactions t
                    WHERE t.user_id = ? AND t.status IN ({})
                )
                SELECT COUNT(*) as total FROM txs_with_labels WHERE label_count >= ?
                "#,
                label_id_list, status_placeholders
            );
            let count_query = bind_all(sqlx::query(sqlx::AssertSqlSafe(count_sql)), label_ids)
                .bind(user_id)
                .bind(required_count);
            let count_row = count_query.fetch_one(&self.reader).await?;
            let total: i64 = get(&count_row, "total")?;

            (rows, counted(total))
        };

        // Convert rows to WalletAction
        let mut actions: Vec<WalletAction> = Vec::new();
        let mut scripts = KeptScripts::default();
        // An output or an input whose row holds no amount is left out of its
        // action, as one the store has no row of is: the shape of an entry
        // asks an amount, and any figure in its place, 0 among them, would
        // read as one.
        let mut no_amounts = NotAmounts::default();
        let mut left = Unreadable::default();
        for row in &transactions {
            let transaction_id: i64 = get(row, "transaction_id")?;
            let words = get(row, "txid").and_then(|txid| {
                let status: String = get(row, "status")?;
                Ok((txid, status, get(row, "description")?))
            });
            let words: Option<(Option<String>, String, String)> = left.or_left(words)?;
            let Some((txid_str, status_str, description)) = words else {
                continue;
            };
            let is_outgoing = flag(row, "is_outgoing")?;
            // A figure that is none reads as one not set.
            let version = whole(row, "version")?.and_then(|v| i32::try_from(v).ok());
            let lock_time = whole(row, "lock_time")?.and_then(|v| u32::try_from(v).ok());

            // Parse txid to [u8; 32]
            let txid: [u8; 32] = if let Some(ref txid_hex) = txid_str {
                let bytes = hex::decode(txid_hex).unwrap_or_else(|_| vec![0u8; 32]);
                let mut arr = [0u8; 32];
                if bytes.len() == 32 {
                    arr.copy_from_slice(&bytes);
                }
                arr
            } else {
                [0u8; 32]
            };
            let txid = bsv_rs::Txid::from_display_bytes(txid);

            // Parse status
            let status = match status_str.as_str() {
                "completed" => ActionStatus::Completed,
                "unprocessed" => ActionStatus::Unprocessed,
                "sending" => ActionStatus::Sending,
                "unproven" => ActionStatus::Unproven,
                "unsigned" => ActionStatus::Unsigned,
                "nosend" => ActionStatus::NoSend,
                "nonfinal" => ActionStatus::NonFinal,
                "failed" => ActionStatus::Failed,
                _ => ActionStatus::Unprocessed,
            };

            let mut action = WalletAction {
                txid,
                // A net amount: negative where the wallet paid.
                satoshis: no_amounts.read_net(row)?,
                status,
                is_outgoing,
                description,
                labels: None,
                version: version.unwrap_or(1).cast_unsigned(),
                lock_time: lock_time.unwrap_or(0),
                inputs: None,
                outputs: None,
            };

            // Fetch labels if requested
            if include_labels {
                let labels_sql = r#"
                    SELECT l.label FROM tx_labels l
                    JOIN tx_labels_map m ON l.tx_label_id = m.tx_label_id
                    WHERE m.transaction_id = ? AND m.is_deleted = 0 AND l.is_deleted = 0
                "#;
                let label_rows = sqlx::query(labels_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;
                action.labels = Some(left.each(&label_rows, |r| get(r, "label"))?);
            }

            // Fetch outputs if requested
            if include_outputs {
                let outputs_sql = r#"
                    SELECT o.output_id, o.vout, o.satoshis, o.spendable, o.locking_script,
                           o.custom_instructions, o.output_description, ob.name as basket_name
                    FROM outputs o
                    LEFT JOIN output_baskets ob ON o.basket_id = ob.basket_id
                    WHERE o.transaction_id = ?
                    ORDER BY o.vout ASC
                "#;
                let output_rows = sqlx::query(outputs_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;

                let mut wallet_outputs: Vec<WalletActionOutput> = Vec::new();
                for o_row in output_rows {
                    let output_id: i64 = get(&o_row, "output_id")?;
                    let Some((vout, o_satoshis)) = no_amounts.read(&o_row)? else {
                        continue;
                    };
                    let spendable = flag(&o_row, "spendable")?;
                    let words = get(&o_row, "locking_script").and_then(|script| {
                        let instructions: Option<String> = get(&o_row, "custom_instructions")?;
                        let described: Option<String> = get(&o_row, "output_description")?;
                        let basket: Option<String> = get(&o_row, "basket_name")?;
                        Ok((script, instructions, described, basket))
                    });
                    let Some((script, custom_instructions, output_description, basket_name)) =
                        left.or_left(words)?
                    else {
                        continue;
                    };
                    let locking_script: Option<Vec<u8>> = if include_output_locking_scripts {
                        self.whole_script(&mut scripts, output_id, script).await?
                    } else {
                        None
                    };

                    // Get tags for this output
                    let tags_sql = r#"
                        SELECT t.tag FROM output_tags t
                        JOIN output_tags_map m ON t.output_tag_id = m.output_tag_id
                        WHERE m.output_id = ? AND m.is_deleted = 0 AND t.is_deleted = 0
                    "#;
                    let tag_rows = sqlx::query(tags_sql)
                        .bind(output_id)
                        .fetch_all(&self.reader)
                        .await?;
                    let tags = left.each(&tag_rows, |r| get(r, "tag"))?;

                    wallet_outputs.push(WalletActionOutput {
                        satoshis: o_satoshis,
                        locking_script,
                        spendable,
                        custom_instructions,
                        tags,
                        output_index: vout,
                        output_description: output_description.unwrap_or_default(),
                        basket: basket_name.unwrap_or_default(),
                    });
                }
                action.outputs = Some(wallet_outputs);
            }

            // Fetch inputs if requested: enrichActionInputs
            // (ts-stack@edf6e03 listActionsKnex.ts:66-95, #307).
            if include_inputs {
                // Inputs are outputs from other transactions spent by this
                // transaction, in the unpaged finder's order (:73-76): no
                // ORDER BY there, so the rows come by output id.
                let inputs_sql = concat!(
                    "SELECT o.output_id, ",
                    output_txid!(),
                    " AS txid, o.vout, o.satoshis, o.locking_script, o.output_description \
                     FROM outputs o WHERE o.spent_by = ? ORDER BY o.output_id ASC"
                );
                let input_rows = sqlx::query(inputs_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;

                let mut wallet_inputs: Vec<WalletActionInput> = Vec::new();

                // The action's raw transaction, read and parsed once whatever
                // includeInputUnlockingScripts says (:78-81): each input's
                // sequence and unlocking script come from it.
                let raw_tx = match txid_str.as_deref() {
                    Some(txid_hex) if !input_rows.is_empty() => {
                        self.get_proven_or_raw_tx(txid_hex).await?
                    }
                    _ => None,
                };
                let raw_inputs = match raw_tx {
                    Some(raw_tx) => {
                        bsv_rs::transaction::Transaction::from_binary(&raw_tx)?
                            .into_parts()
                            .inputs
                    }
                    None => Vec::new(),
                };

                for i_row in input_rows.iter() {
                    let words = get(i_row, "txid").and_then(|txid: Option<String>| {
                        let described: Option<String> = get(i_row, "output_description")?;
                        let script: Option<Vec<u8>> = get(i_row, "locking_script")?;
                        Ok((txid, script, described))
                    });
                    let Some((source_vout, source_satoshis)) = no_amounts.read(i_row)? else {
                        continue;
                    };
                    let Some((source_txid, script, input_description)) = left.or_left(words)?
                    else {
                        continue;
                    };
                    let source_locking_script: Option<Vec<u8>> =
                        if include_input_source_locking_scripts {
                            self.whole_script(&mut scripts, get(i_row, "output_id")?, script)
                                .await?
                        } else {
                            None
                        };
                    // The raw input spending this outpoint (:84).
                    let raw_input = raw_inputs.iter().find(|input| {
                        input.source_txid.map(|t| t.to_string()) == source_txid
                            && input.source_output_index == source_vout
                    });

                    // Parse source txid
                    let source_txid_bytes: [u8; 32] = if let Some(ref txid_hex) = source_txid {
                        let bytes = hex::decode(txid_hex).unwrap_or_else(|_| vec![0u8; 32]);
                        let mut arr = [0u8; 32];
                        if bytes.len() == 32 {
                            arr.copy_from_slice(&bytes);
                        }
                        arr
                    } else {
                        [0u8; 32]
                    };

                    // The unlocking script from the same input (:93).
                    let unlocking_script: Option<Vec<u8>> = if include_input_unlocking_scripts {
                        raw_input
                            .and_then(|input| input.unlocking_script.as_ref())
                            .map(bsv_rs::script::UnlockingScript::to_binary)
                    } else {
                        None
                    };

                    wallet_inputs.push(WalletActionInput {
                        source_outpoint: Outpoint {
                            txid: bsv_rs::Txid::from_display_bytes(source_txid_bytes),
                            vout: source_vout,
                        },
                        source_satoshis,
                        source_locking_script,
                        unlocking_script,
                        input_description: input_description.unwrap_or_default(),
                        // `input?.sequence || 0` (:89).
                        sequence_number: raw_input.map_or(0, |input| input.sequence),
                    });
                }
                action.inputs = Some(wallet_inputs);
            }

            actions.push(action);
        }
        no_amounts.warn("listActions");
        left.warn();

        let total_actions = list_actions_total(counted(actions.len()), limit, offset, total_count);

        Ok(ListActionsResult {
            total_actions,
            actions,
        })
    }

    pub(super) async fn abort_abandoned_impl(&self, timeout: Duration) -> Result<()> {
        // Calculate cutoff time
        let cutoff = super::before(
            Utc::now(),
            chrono::Duration::from_std(timeout).unwrap_or_default(),
        );

        // Find abandoned transactions (unsigned or unprocessed older than cutoff)
        // Note: This is a cross-user admin operation which requires special handling.
        //
        // Full implementation would:
        // 1. Query all transactions with status 'unsigned' or 'unprocessed'
        //    where created_at < cutoff
        // 2. For each, call abort_action to release locked UTXOs
        //
        // For now, log the intent and return success.
        tracing::debug!(
            "abort_abandoned: checking for transactions older than {:?}",
            cutoff
        );

        // Query transactions older than cutoff in standard abortable statuses.
        let rows: Vec<(i64, i64, String)> = sqlx::query_as(
            r#"
            SELECT transaction_id, user_id, reference
            FROM transactions
            WHERE status IN ('unsigned', 'unprocessed')
              AND is_outgoing = 1
              AND created_at < ?
            "#,
        )
        .bind(cutoff)
        .fetch_all(self.pool())
        .await?;

        // Abort each abandoned transaction as abort_action does, for the row's
        // own user: the number is the row's, no caller gave it.
        for (tx_id, user_id, reference) in &rows {
            let args = AbortActionArgs {
                reference: reference.clone(),
            };

            let by = super::abort_action::AbortedBy::TheMonitor;
            match super::abort_action::abort_on(self, *user_id, args, by).await {
                Ok(done) => {
                    let done = done.aborted;
                    tracing::debug!("abort_abandoned: transaction {} aborted: {}", tx_id, done);
                }
                Err(e) => {
                    tracing::warn!(
                        "abort_abandoned: failed to abort transaction {}: {}",
                        tx_id,
                        e
                    );
                }
            }
        }

        // A `sending` transaction is not aged out here. It was handed to the
        // broadcasters, so a broadcaster may hold it and it may mine; its
        // words are hints that `send_waiting_transactions` records and
        // re-asks on the cadence, and the one retire is the host's explicit
        // act (`StorageSqlx::retire_undeliverable_txid`). Until 0.7.3 this
        // sweep failed every `sending` row past the timeout, released its
        // inputs on a hint and wrote off its change (bsv-stack-lean #65;
        // the reference ages out only `unprocessed` and `unsigned`,
        // wallet-toolbox src/monitor/tasks/TaskFailAbandoned.ts:41).
        if !rows.is_empty() {
            tracing::info!(
                "abort_abandoned: processed {} abandoned transactions",
                rows.len()
            );
        }

        Ok(())
    }
}

/// listActions' total (ts-stack@edf6e03 listActionsKnex.ts 233-238), its
/// own rule and not listOutputs' `inferShortPageTotal`: no limit is the page
/// itself, a short page is the offset plus the page (an empty page past the
/// end included, so offset 100 over three actions answers 100 as the
/// reference does), and a full page is the COUNT query (#674). The sum is
/// checked (#697): the reference's JavaScript number holds any sum, a `u32`
/// does not, and a sum past `u32::MAX` answers the count, the reference's
/// other answer, where a clamp would invent one. With the offset bound as
/// `i64` a non-empty page at offset k means the store holds k plus the page,
/// so only an empty page reaches a large offset and its sum is the offset.
pub(super) fn list_actions_total(actions_length: u32, limit: u32, offset: u32, count: u32) -> u32 {
    if limit == 0 {
        actions_length
    } else if actions_length < limit {
        offset.checked_add(actions_length).unwrap_or(count)
    } else {
        count
    }
}
