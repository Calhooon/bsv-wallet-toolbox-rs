use super::{
    beef_bfs_walk, prune_beef_to_roots, AuthId, Beef, HashSet, ListOutputsArgs, ListOutputsResult,
    Paged, Result, StorageSqlx,
};
use crate::storage::sqlx::amounts::{of_row, NotAmounts, IS_COIN};
use crate::storage::sqlx::contested_change::{leaving_out, ANY_RECORD};
use crate::storage::sqlx::internalize_action::{
    validate_array_bound, MAXIMUM_WALLET_COLLECTION_ITEMS,
};
use crate::storage::sqlx::kept_script::{not_held, KeptScripts};
use crate::storage::sqlx::stored_rows::{self, counted, flag, get, Unreadable};
use sqlx::sqlite::SqliteRow;

/// The outputs `o` a listing reads, by the word of their transaction `t`: one
/// that is `sending` is read where the wallet sends it. The word is asked once
/// a row, since the total passes over every coin. Those of them that hold an
/// amount ([`IS_COIN`]) are listed and counted.
pub(super) const READ: &str = "t.status IN ('completed', 'unproven', 'nosend', \
                                            IIF(t.is_outgoing = 0, NULL, 'sending'))";

/// The baskets a listing answers of.
const LISTED_BASKET: &str = "is_deleted <> 1";

/// The coins `o` a listing counts, over every basket of the wallet, once their
/// transaction is [`READ`]: unspent, a coin, and in a basket it answers of,
/// which one that was relinquished is not. What is withheld
/// (`contested_change`) is left out beside it. It is asked of the outputs of
/// one transaction, so the index of the unspent ones is not to be read.
pub(in crate::storage::sqlx) fn listed_coin() -> String {
    format!(
        "+o.spendable = 1 AND {IS_COIN} \
         AND o.basket_id IN (SELECT basket_id FROM output_baskets WHERE {LISTED_BASKET})"
    )
}

/// How many are read, and how many of them hold no amount and are not counted:
/// both in the one pass a listing's total takes.
fn totals() -> String {
    format!(
        "COUNT(*) AS all_read, \
         COUNT(*) FILTER (WHERE NOT ({IS_COIN})) AS no_amount"
    )
}

/// The tags a listing asks of its outputs: `needed` of the tags `ids`.
struct Tagged {
    ids: Vec<i64>,
    needed: i64,
}

/// What a row of the page holds, but its tags and labels.
struct Coin {
    output_id: i64,
    transaction_id: i64,
    txid: Option<String>,
    vout: u32,
    satoshis: u64,
    spendable: bool,
    script: Option<Vec<u8>>,
    custom_instructions: Option<String>,
}

impl Coin {
    /// Reads the row, its script and its instructions where they are asked.
    fn read(row: &SqliteRow, scripts: bool, instructions: bool) -> Result<Self> {
        let output_id: i64 = get(row, "output_id")?;
        Ok(Self {
            output_id,
            transaction_id: get(row, "transaction_id")?,
            txid: get(row, "txid")?,
            vout: stored_rows::vout(row)?,
            satoshis: of_row(format_args!("output {output_id}"), row)?,
            spendable: flag(row, "spendable")?,
            script: match scripts {
                true => get(row, "locking_script")?,
                false => None,
            },
            custom_instructions: match instructions {
                true => get(row, "custom_instructions")?,
                false => None,
            },
        })
    }
}

impl StorageSqlx {
    pub(super) async fn list_outputs_impl(
        &self,
        auth: &AuthId,
        args: ListOutputsArgs,
    ) -> Result<ListOutputsResult> {
        use bsv_rs::wallet::{Outpoint, OutputInclude, QueryMode, WalletOutput};

        let user_id = self.user_id_of(auth).await?;

        // validateListOutputsArgs (ts-stack@edf6e03 validationHelpers.ts
        // 1620-1654): validateArray's bound (105-114) on tags at 1637, ahead
        // of the basket lookup below (validateBasket at 1636 reads only the
        // basket's text, so a basket not held is no answer ahead of it; #309).
        validate_array_bound(
            args.tags.as_ref().map_or(0, Vec::len),
            "tags",
            MAXIMUM_WALLET_COLLECTION_ITEMS,
        )?;

        // The wallet's door refuses a limit outside 1..=10000; the reference's
        // storage passes the validated limit through (listOutputsKnex.ts:254), no clamp (#226).
        let limit = args.limit.unwrap_or(10);
        let offset = args.offset.unwrap_or(0);
        let order_by = if offset < 0 { "DESC" } else { "ASC" };
        // BRC-100's reverse-order paging: -1 is the newest output. `-offset`
        // overflows at i32::MIN (#230); `unsigned_abs` does not, so the
        // largest value here is 2147483647. It is bound as `i64`, as the
        // limit is (#226), and `short_page_total`'s sum is checked (#697).
        let actual_offset = if offset < 0 {
            offset.unsigned_abs().saturating_sub(1)
        } else {
            offset.unsigned_abs()
        };

        let tag_query_mode = args.tag_query_mode.unwrap_or(QueryMode::Any);
        let include_custom_instructions = args.include_custom_instructions.unwrap_or(false);
        let include_tags = args.include_tags.unwrap_or(false);
        let include_labels = args.include_labels.unwrap_or(false);
        let include_locking_scripts = args.include == Some(OutputInclude::LockingScripts);
        let include_transactions = args.include == Some(OutputInclude::EntireTransactions);

        // Find the basket ID, and in the same read whether any change may be
        // withheld (`contested_change`): a wallet with none pays no query.
        let mut may_withhold = true;
        let basket_id: Option<i64> = if !args.basket.is_empty() {
            let basket_row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT basket_id, {ANY_RECORD} AS may_withhold FROM output_baskets \
                 WHERE user_id = ? AND name = ? AND {LISTED_BASKET}"
            )))
            .bind(user_id)
            .bind(&args.basket)
            .fetch_optional(&self.reader)
            .await?;

            match basket_row {
                Some(row) => {
                    may_withhold = get(&row, "may_withhold")?;
                    Some(get(&row, "basket_id")?)
                }
                None => {
                    // Basket doesn't exist, return empty result
                    return Ok(ListOutputsResult {
                        total_outputs: 0,
                        beef: None,
                        outputs: vec![],
                    });
                }
            }
        } else {
            None
        };

        // If tags are provided, look up their IDs
        let mut tag_ids: Vec<i64> = Vec::new();
        if let Some(ref tags) = args.tags {
            if !tags.is_empty() {
                let placeholders: Vec<&str> = tags.iter().map(|_| "?").collect();
                let sql = format!(
                    r#"
                    SELECT output_tag_id FROM output_tags
                    WHERE user_id = ? AND is_deleted = 0 AND tag IN ({})
                    "#,
                    placeholders.join(",")
                );

                let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
                for tag in tags {
                    query = query.bind(tag);
                }

                let rows = query.fetch_all(&self.reader).await?;
                tag_ids = rows
                    .iter()
                    .map(|r| get(r, "output_tag_id"))
                    .collect::<Result<_>>()?;

                // If using 'all' mode and not all tags exist, return empty
                if tag_query_mode == QueryMode::All && tag_ids.len() < tags.len() {
                    return Ok(ListOutputsResult {
                        total_outputs: 0,
                        beef: None,
                        outputs: vec![],
                    });
                }

                // If using 'any' mode and no tags exist, return empty
                if tag_query_mode == QueryMode::Any && tag_ids.is_empty() && !tags.is_empty() {
                    return Ok(ListOutputsResult {
                        total_outputs: 0,
                        beef: None,
                        outputs: vec![],
                    });
                }
            }
        }

        // The listed transactions, less the held ones. A transaction the
        // wallet received (`is_outgoing = 0`) that is `sending` is held (no
        // checked proof, no broadcaster's take; the owner's ruling of
        // 2026-11-17, DECISIONS 29.1): every output it gives the wallet, a
        // payment or a basket insertion, is not listed and not counted. The
        // wallet's own `sending` action (`is_outgoing = 1`) is listed with
        // every output it carries, a payment merged into it among them. The
        // change withheld now (`contested_change`) is not listed either.
        let withheld = async {
            match may_withhold {
                true => self.withheld_change_of(user_id).await,
                false => Ok(Default::default()),
            }
        };
        // The total of a listing with no tag: all, and those withheld taken
        // off, so no coin is held against the list of them. It passes over
        // every coin, and is counted while they are looked up; the page is
        // read after it, on the connection it left warm.
        let count = async {
            if !tag_ids.is_empty() {
                return Ok((0, 0));
            }
            let mut count_sql = format!(
                r#"
                SELECT {} FROM outputs o
                JOIN transactions t ON o.transaction_id = t.transaction_id
                WHERE o.user_id = ? AND o.spendable = 1 AND {READ}
                "#,
                totals()
            );
            if basket_id.is_some() {
                count_sql.push_str(" AND o.basket_id = ?");
            }
            let count_query = sqlx::query(sqlx::AssertSqlSafe(count_sql)).bind(user_id);
            let row = bind_all(count_query, basket_id)
                .fetch_one(&self.reader)
                .await?;
            Result::Ok((
                get::<i64>(&row, "all_read")?,
                get::<i64>(&row, "no_amount")?,
            ))
        };
        let tagged = Tagged {
            needed: match tag_query_mode {
                QueryMode::All => i64::try_from(tag_ids.len()).unwrap_or(i64::MAX),
                QueryMode::Any => 1,
            },
            ids: tag_ids.clone(),
        };
        let (withheld, (all_read, mut no_amount)) = tokio::try_join!(withheld, count)?;

        let (output_rows, total_count): (Vec<_>, u32) = if tag_ids.is_empty() {
            // The page asks which of its rows is a coin only where the count
            // met one that is none.
            let coins = match no_amount {
                0 => String::new(),
                _ => format!("AND {IS_COIN}"),
            };
            let page = |leaving_out: &str| {
                let basket = basket_id.map_or("", |_| "AND o.basket_id = ?");
                let sql = format!(
                    "SELECT o.output_id, o.transaction_id, o.txid, o.vout, o.satoshis, \
                            o.spendable, o.locking_script, o.custom_instructions \
                     FROM outputs o JOIN transactions t ON o.transaction_id = t.transaction_id \
                     WHERE o.user_id = ? AND o.spendable = 1 AND {READ} {coins} {leaving_out} {basket} \
                     ORDER BY o.output_id {order_by} LIMIT ? OFFSET ?"
                );
                let query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
                bind_all(query, basket_id)
                    .bind(i64::from(limit))
                    .bind(i64::from(actual_offset))
                    .fetch_all(&self.reader)
            };
            let mut rows = page("").await?;
            // Those withheld are looked for only where one comes ahead of the
            // last coin of the page.
            let last = rows.last().map(|row| get(row, "output_id")).transpose()?;
            if last.is_some_and(|last| withheld.any_up_to(last, order_by)) {
                rows = page(&leaving_out(&withheld.ids)).await?;
            }
            let left_out = no_amount.saturating_add(withheld.counted(basket_id).into());
            (rows, counted(all_read.saturating_sub(left_out).max(0)))
        } else {
            // Tag filtering with CTE
            let leaving_out = leaving_out(&withheld.ids);
            let listed = format!("{READ} AND {IS_COIN} {leaving_out}");
            let read = format!("{READ} {leaving_out}");
            let tag_id_list = vec!["?"; tag_ids.len()].join(",");

            let required_count = tagged.needed;

            let basket_filter = if basket_id.is_some() {
                " AND o.basket_id = ?"
            } else {
                ""
            };

            let sql = format!(
                r#"
                WITH outputs_with_tags AS (
                    SELECT o.output_id, o.transaction_id, o.txid, o.vout, o.satoshis, o.spendable,
                           o.locking_script, o.custom_instructions,
                           (SELECT COUNT(*) FROM output_tags_map m
                            WHERE m.output_id = o.output_id
                            AND m.output_tag_id IN ({})
                            AND m.is_deleted = 0) as tag_count
                    FROM outputs o
                    JOIN transactions t ON o.transaction_id = t.transaction_id
                    WHERE o.user_id = ? AND o.spendable = 1 AND {}{}
                )
                SELECT * FROM outputs_with_tags WHERE tag_count >= ?
                ORDER BY output_id {} LIMIT ? OFFSET ?
                "#,
                tag_id_list, listed, basket_filter, order_by
            );

            let query = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), tag_ids.clone());
            let query = bind_all(query.bind(user_id), basket_id)
                .bind(required_count)
                .bind(i64::from(limit))
                .bind(i64::from(actual_offset));

            let rows = query.fetch_all(&self.reader).await?;

            // Get total count
            let count_sql = format!(
                r#"
                WITH outputs_with_tags AS (
                    SELECT o.satoshis, o.vout,
                           (SELECT COUNT(*) FROM output_tags_map m
                            WHERE m.output_id = o.output_id
                            AND m.output_tag_id IN ({})
                            AND m.is_deleted = 0) as tag_count
                    FROM outputs o
                    JOIN transactions t ON o.transaction_id = t.transaction_id
                    WHERE o.user_id = ? AND o.spendable = 1 AND {}{}
                )
                SELECT {} FROM outputs_with_tags o WHERE tag_count >= ?
                "#,
                tag_id_list,
                read,
                basket_filter,
                totals()
            );

            let count_query = bind_all(sqlx::query(sqlx::AssertSqlSafe(count_sql)), tag_ids);
            let count_row = bind_all(count_query.bind(user_id), basket_id)
                .bind(required_count)
                .fetch_one(&self.reader)
                .await?;
            no_amount = get(&count_row, "no_amount")?;
            let total = get::<i64>(&count_row, "all_read")?.saturating_sub(no_amount);

            (rows, counted(total.max(0)))
        };
        // Said with the first page: one listing read page by page says it once.
        if no_amount > 0 && actual_offset == 0 {
            self.name_no_amounts(user_id, basket_id, &tagged, &withheld.ids)
                .await?;
        }

        // Convert rows to WalletOutput
        let mut outputs: Vec<WalletOutput> = Vec::new();
        let mut txids_for_beef: Vec<String> = Vec::new();
        let mut scripts = KeptScripts::default();

        let mut left = Unreadable::default();
        for row in &output_rows {
            let read = Coin::read(row, include_locking_scripts, include_custom_instructions);
            let Some(coin) = left.or_left(read)? else {
                continue;
            };
            let Coin {
                output_id,
                transaction_id,
                txid: txid_str,
                vout,
                satoshis,
                spendable,
                script,
                custom_instructions,
            } = coin;
            let locking_script: Option<Vec<u8>> = if include_locking_scripts {
                let script = self.whole_script(&mut scripts, output_id, script).await?;
                Some(script.ok_or_else(|| not_held(&output_id.to_string()))?)
            } else {
                None
            };

            // Asked of a row with none alone: no other pays for it.
            let txid_str = match txid_str.filter(|txid| !txid.is_empty()) {
                None => self.txid_of_output(output_id).await?,
                own => own,
            };

            // Parse txid to [u8; 32]
            let txid: [u8; 32] = if let Some(ref txid_hex) = txid_str {
                let bytes = hex::decode(txid_hex).unwrap_or_else(|_| vec![0u8; 32]);
                let mut arr = [0u8; 32];
                if bytes.len() == 32 {
                    arr.copy_from_slice(&bytes);
                }
                if include_transactions {
                    txids_for_beef.push(txid_hex.clone());
                }
                arr
            } else {
                [0u8; 32]
            };
            let txid = bsv_rs::Txid::from_display_bytes(txid);

            // Get tags if requested
            let tags: Option<Vec<String>> = if include_tags {
                let tags_sql = r#"
                    SELECT t.tag FROM output_tags t
                    JOIN output_tags_map m ON t.output_tag_id = m.output_tag_id
                    WHERE m.output_id = ? AND m.is_deleted = 0 AND t.is_deleted = 0
                "#;
                let tag_rows = sqlx::query(tags_sql)
                    .bind(output_id)
                    .fetch_all(&self.reader)
                    .await?;
                Some(left.each(&tag_rows, |r| get(r, "tag"))?)
            } else {
                None
            };

            // Get labels if requested (from transaction)
            let labels: Option<Vec<String>> = if include_labels {
                let labels_sql = r#"
                    SELECT l.label FROM tx_labels l
                    JOIN tx_labels_map m ON l.tx_label_id = m.tx_label_id
                    WHERE m.transaction_id = ? AND m.is_deleted = 0 AND l.is_deleted = 0
                "#;
                let label_rows = sqlx::query(labels_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;
                Some(left.each(&label_rows, |r| get(r, "label"))?)
            } else {
                None
            };

            outputs.push(WalletOutput {
                satoshis,
                locking_script,
                spendable,
                custom_instructions,
                tags,
                outpoint: Outpoint { txid, vout },
                labels,
            });
        }

        left.warn();

        // Build BEEF if requested
        // When include_transactions is true (OutputInclude::EntireTransactions),
        // we construct a BEEF containing each output's transaction along with
        // its merkle proof (if proven) and recursively include ancestor
        // transactions until we reach proven ancestors, matching the pattern
        // used in create_action's build_input_beef.
        let beef: Option<Vec<u8>> = if include_transactions && !txids_for_beef.is_empty() {
            // Deduplicate txids
            let unique_txids: Vec<String> = {
                let mut seen = HashSet::new();
                txids_for_beef
                    .into_iter()
                    .filter(|t| seen.insert(t.clone()))
                    .collect()
            };

            // Same walk create_action uses, so a proven ancestor terminates the
            // chain here too instead of dragging its own history along.
            let mut beef_struct = Beef::new();
            let mut processed_txids: HashSet<String> = HashSet::new();
            let mut pending_txids: Vec<(String, usize)> =
                unique_txids.iter().map(|t| (t.clone(), 0)).collect();

            // A store above this build is read, and the walk records nothing.
            let above =
                crate::storage::sqlx::writer_floor::is_above_this_build(&self.reader).await?;
            let mut conn = self.reader.acquire().await?;

            beef_bfs_walk(
                &mut conn,
                (!above).then(|| self.writer()),
                &mut beef_struct,
                &mut pending_txids,
                &mut processed_txids,
                Some(self),
                None,
            )
            .await?;

            prune_beef_to_roots(&mut beef_struct, &unique_txids)?;

            let beef_bytes = beef_struct.to_binary()?;
            // Only return BEEF if it contains data beyond the 4-byte header
            if beef_bytes.len() > 4 {
                Some(beef_bytes)
            } else {
                None
            }
        } else {
            None
        };

        let total_outputs =
            short_page_total(counted(outputs.len()), limit, actual_offset).unwrap_or(total_count);

        Ok(ListOutputsResult {
            total_outputs: u64::from(total_outputs),
            beef,
            outputs,
        })
    }

    /// Says which of the outputs a listing reads hold no amount: of `basket_id`
    /// where one is listed, of the tags it asks and none `withheld`. Read only
    /// where the listing's count met one.
    async fn name_no_amounts(
        &self,
        user_id: i64,
        basket_id: Option<i64>,
        tagged: &Tagged,
        withheld: &[i64],
    ) -> Result<()> {
        let basket = basket_id.map_or("", |_| "AND o.basket_id = ?");
        let leaving_out = leaving_out(withheld);
        let tags = match tagged.ids.len() {
            0 => String::new(),
            tags => format!(
                "AND (SELECT COUNT(*) FROM output_tags_map m WHERE m.output_id = o.output_id \
                      AND m.is_deleted = 0 AND m.output_tag_id IN ({})) >= {}",
                vec!["?"; tags].join(","),
                tagged.needed
            ),
        };
        let sql = format!(
            "SELECT o.output_id, o.satoshis, o.vout FROM outputs o \
             JOIN transactions t ON o.transaction_id = t.transaction_id \
             WHERE o.user_id = ? AND o.spendable = 1 AND {READ} AND NOT ({IS_COIN}) \
                   {leaving_out} {basket} {tags}"
        );
        let query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
        let query = bind_all(query, basket_id);
        let rows = bind_all(query, tagged.ids.iter().copied())
            .fetch_all(&self.reader)
            .await?;
        let mut no_amounts = NotAmounts::default();
        for row in &rows {
            no_amounts.read(row)?;
        }
        no_amounts.warn("listOutputs");
        Ok(())
    }
}

type SqliteQuery<'q> = sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>;

/// Binds each of `values` in turn.
pub(super) fn bind_all(
    query: SqliteQuery<'_>,
    values: impl IntoIterator<Item = i64>,
) -> SqliteQuery<'_> {
    values
        .into_iter()
        .fold(query, |query, value| query.bind(value))
}

/// Writes a finder's page onto `sql`, the statement's last text, and returns
/// the values it asks for in their order, for [`bind_all`] after the rest.
pub(super) fn push_page(sql: &mut String, paged: Option<&Paged>) -> Vec<i64> {
    let mut values = Vec::new();
    if let Some(limit) = paged.and_then(|paged| paged.limit) {
        sql.push_str(" LIMIT ?");
        values.push(i64::from(limit));
    }
    if let Some(offset) = paged.and_then(|paged| paged.offset) {
        sql.push_str(" OFFSET ?");
        values.push(i64::from(offset));
    }
    values
}

/// listOutputs' total (ts-stack@edf6e03 listOutputsKnex.ts
/// `inferShortPageTotal` at 27-32, its fallback to the COUNT query in
/// `resolveKnexListTotal` at 34-41, called at 321-322): `None`, the count,
/// for a full page and for an empty page past the start, which proves only
/// that the offset is at or past the end; otherwise the end was reached and
/// the total is the skipped outputs plus the page (#674). `skipped` is the
/// normalized offset (`normalizeKnexListOffset` at 20-25). `list_certificates`
/// takes the same rule (except at limit 0, where it answers the count as both pins do) (#686).
/// The sum is checked (#697): the reference's JavaScript number holds any
/// sum, a `u32` does not, and a sum past `u32::MAX` answers `None`, the
/// count, the reference's own fallback, where a clamp would invent a total.
pub(super) fn short_page_total(outputs_length: u32, limit: u32, skipped: u32) -> Option<u32> {
    if limit > 0 && outputs_length >= limit {
        return None;
    }
    if outputs_length == 0 && skipped > 0 {
        return None;
    }
    skipped.checked_add(outputs_length)
}

#[cfg(test)]
mod tests {
    use super::super::{
        AuthId, ListOutputsArgs, StorageSqlx, WalletStorageReader, WalletStorageWriter,
    };

    /// A store holding three outputs (vouts 0, 1, 2) for one user.
    async fn three_outputs() -> (StorageSqlx, AuthId) {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let identity = "b".repeat(66);
        storage.migrate("offset", &"1".repeat(64)).await.unwrap();
        storage.make_available().await.unwrap();
        let user_id = storage
            .find_or_insert_user(&identity)
            .await
            .unwrap()
            .0
            .user_id;
        let auth = AuthId::with_user_id(&identity, user_id);

        let txid = "ab".repeat(32);
        let insert_tx = "INSERT INTO transactions (user_id, txid, status, reference, \
             description, satoshis, version, lock_time, is_outgoing) \
             VALUES (?, ?, 'completed', 'ref-offset', 'offset test tx', 0, 1, 0, 0)";
        let tx_row = sqlx::query(insert_tx).bind(user_id).bind(&txid);
        let tx_id = tx_row
            .execute(storage.writer())
            .await
            .unwrap()
            .last_insert_rowid();
        let insert_output = "INSERT INTO outputs (user_id, transaction_id, spendable, change, \
             vout, satoshis, provided_by, purpose, type, txid) \
             VALUES (?, ?, 1, 1, ?, 1000, 'storage', 'change', 'P2PKH', ?)";
        for vout in 0..3 {
            let row = sqlx::query(insert_output).bind(user_id).bind(tx_id);
            let inserted = row.bind(vout).bind(&txid).execute(storage.writer()).await;
            assert_eq!(inserted.unwrap().rows_affected(), 1);
        }
        (storage, auth)
    }

    fn page(offset: i32, limit: u32) -> ListOutputsArgs {
        let args = serde_json::json!({ "basket": "", "limit": limit, "offset": offset });
        serde_json::from_value(args).unwrap()
    }

    /// BRC-100's reverse-order paging at its ends (#230): -1 the newest,
    /// -3 the oldest of three, i32::MIN past every output with no overflow.
    #[tokio::test]
    async fn test_list_outputs_negative_offset_down_to_i32_min() {
        let (storage, auth) = three_outputs().await;
        let vouts = |result: &bsv_rs::wallet::ListOutputsResult| -> Vec<u32> {
            result.outputs.iter().map(|o| o.outpoint.vout).collect()
        };

        let newest = storage.list_outputs(&auth, page(-1, 1)).await.unwrap();
        assert_eq!((vouts(&newest), newest.total_outputs), (vec![2], 3));
        let oldest = storage.list_outputs(&auth, page(-3, 10)).await.unwrap();
        assert_eq!((vouts(&oldest), oldest.total_outputs), (vec![0], 3));

        // An empty page past the start answers the stored count
        // (`short_page_total` above, #674), not the offset.
        let past = storage.list_outputs(&auth, page(i32::MIN, 10)).await;
        let past = past.unwrap();
        assert!(past.outputs.is_empty());
        assert_eq!(past.total_outputs, 3);
    }

    /// The total's three branches (#674, `short_page_total`): a full page
    /// counts; a short page that is not empty past the start is the offset
    /// plus the page; an empty page past the start counts.
    #[tokio::test]
    async fn test_list_outputs_total_per_page_shape() {
        async fn total(
            storage: &StorageSqlx,
            auth: &AuthId,
            offset: i32,
            limit: u32,
        ) -> (usize, u64) {
            let result = storage.list_outputs(auth, page(offset, limit)).await;
            let result = result.unwrap();
            (result.outputs.len(), result.total_outputs)
        }
        let (storage, auth) = three_outputs().await;
        assert_eq!(total(&storage, &auth, 0, 2).await, (2, 3), "full page");
        assert_eq!(total(&storage, &auth, 2, 10).await, (1, 3), "short page");
        let past = total(&storage, &auth, 100, 10).await;
        assert_eq!(past, (0, 3), "empty page past the end");
        let past_reverse = total(&storage, &auth, -101, 10).await;
        assert_eq!(past_reverse, (0, 3), "empty reverse page past the end");
        // Limit 0 at offset 0 is the reference's last branch, skipped plus
        // the page (the doors refuse limit 0, #226; the finder reaches it).
        assert_eq!(total(&storage, &auth, 0, 0).await, (0, 0), "no limit");

        let empty = StorageSqlx::in_memory().await.unwrap();
        empty.migrate("empty", &"1".repeat(64)).await.unwrap();
        empty.make_available().await.unwrap();
        let identity = "c".repeat(66);
        let user = empty.find_or_insert_user(&identity).await.unwrap().0;
        let auth = AuthId::with_user_id(&identity, user.user_id);
        assert_eq!(total(&empty, &auth, 0, 10).await, (0, 0), "empty store");
    }

    #[tokio::test]
    async fn test_list_outputs_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // List outputs from default basket (should be empty)
        let result = storage
            .list_outputs(
                &auth,
                ListOutputsArgs {
                    basket: "default".to_string(),
                    tags: None,
                    tag_query_mode: None,
                    include: None,
                    include_custom_instructions: None,
                    include_tags: None,
                    include_labels: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_outputs, 0);
        assert!(result.outputs.is_empty());
    }

    #[tokio::test]
    async fn test_list_outputs_nonexistent_basket() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // List outputs from non-existent basket
        let result = storage
            .list_outputs(
                &auth,
                ListOutputsArgs {
                    basket: "nonexistent_basket".to_string(),
                    tags: None,
                    tag_query_mode: None,
                    include: None,
                    include_custom_instructions: None,
                    include_tags: None,
                    include_labels: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_outputs, 0);
        assert!(result.outputs.is_empty());
    }
}

#[cfg(test)]
#[path = "list_bounds_tests.rs"]
mod bounds_tests;
