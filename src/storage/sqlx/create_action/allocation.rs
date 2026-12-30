use super::beef::{
    assemble_beef, change_coin_gap, judge_caller_beef, refuse_one_coin, AssemblyTrackers, CoinGap,
};
use super::beef_verification::CoinSpends;
use super::change::plan_change;
use super::inputs::{validate_and_extend_inputs, ExtendedInput};
use super::one_spender::Rivals;
use super::outputs::validate_and_extend_outputs;
use super::tracker::RecordingTracker;
use super::Door;
use crate::error::{Error, Result, StoreBusyReason};
use crate::storage::sqlx::amounts::{self, IS_COIN};
use crate::storage::sqlx::contested_change::{leaving_out, withheld_change_on, ANY_RECORD};
use crate::storage::sqlx::kept_script::{not_held, KeptScripts};
use crate::storage::sqlx::received_rule::{ReceivedRule, RECEIVED_BELOW_PROOF};
use crate::storage::sqlx::stored_rows::{self, fits, get};
use crate::txid_text::txid_of;
use bsv_rs::transaction::beef_stream::Hash32;
use bsv_rs::transaction::ChainTracker;
use chrono::Utc;
use sqlx::sqlite::SqliteConnection;
use std::collections::HashSet;

// #295: the reference's managed-change filters, its WHERE at ts-stack edf6e03
// `StorageKnex.allocateChangeInput` 2241-2250 (`o.type`, `o.change`,
// `o.providedBy`, `o.purpose` from `managedChangeOutputFields`, then
// `whereNotNull`/`whereNot ''` on `o.derivationPrefix` and
// `o.derivationSuffix`). `change = 1` is each query's own line. The port
// spells a received wallet payment's purpose `receive` where the reference
// spells it `change` (#169); R1 (d) below still holds an unproven one.
pub(in crate::storage::sqlx) const MANAGED_CHANGE_CLAUSE: &str = "AND o.type = 'P2PKH' \
     AND o.provided_by = 'storage' \
     AND o.purpose IN ('change', 'receive') \
     AND COALESCE(o.derivation_prefix, '') <> '' \
     AND COALESCE(o.derivation_suffix, '') <> ''";

/// An allocated change input.
#[derive(Debug, Clone, Default)]
pub(in crate::storage::sqlx) struct AllocatedChangeInput {
    #[allow(dead_code)]
    pub(super) output_id: i64,
    pub(super) satoshis: u64,
    pub(super) txid: String,
    pub(super) vout: u32,
    pub(super) locking_script: Vec<u8>,
    pub(super) derivation_prefix: Option<String>,
    pub(super) derivation_suffix: Option<String>,
    pub(super) sender_identity_key: Option<String>,
    /// A received coin below its proof.
    pub(super) received: bool,
}

/// Counts available change inputs as an action that names no rule meets it, at the default.
#[cfg(test)]
pub(super) async fn count_change_inputs(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
) -> Result<usize> {
    count_change_inputs_under_rule(conn, user_id, basket_id, ReceivedRule::default()).await
}

/// Counts change inputs eligible under this action's received rule: only
/// coins the store holds as spendable, whether or not the action accepts
/// delayed broadcast, as the pick takes them.
pub(super) async fn count_change_inputs_under_rule(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
    rule: ReceivedRule,
) -> Result<usize> {
    // The records of withheld change are asked in the count itself: a wallet
    // with none pays no query of its own for them.
    let mut not_withheld = String::new();
    let received = rule.offered_clause();
    loop {
        let sql = format!(
            r#"
        SELECT COUNT(*) as count, {ANY_RECORD} AS may_withhold
        FROM outputs o
        JOIN transactions t ON o.transaction_id = t.transaction_id
        WHERE o.user_id = ?
          AND o.basket_id = ?
          AND o.change = 1
          AND o.spendable = 1
          AND t.status IN ('completed', 'unproven')
          {MANAGED_CHANGE_CLAUSE}
          AND {IS_COIN}
          {received}
          {not_withheld}
        "#
        );

        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(user_id)
            .bind(basket_id)
            .fetch_one(&mut *conn)
            .await?;
        if not_withheld.is_empty() && get::<bool>(&row, "may_withhold")? {
            not_withheld = leaving_out(&withheld_change_on(conn, user_id).await?);
            if !not_withheld.is_empty() {
                continue;
            }
        }
        let count: i64 = get(&row, "count")?;
        return fits("the count of coins", "count", count);
    }
}

/// How `generate_change` takes a change coin (bsv-wallet-cli #44, the door
/// in one step).
pub(in crate::storage::sqlx) enum ChangePick<'a> {
    /// Mark each coin picked as allocated to the transaction, from every
    /// free coin (the tests' allocation).
    #[cfg(any(test, feature = "bench-support"))]
    Allocate,
    /// Before the write lock, on a reader: pick exactly as the allocation
    /// would and mark nothing, never a coin another call of this process has
    /// picked and not yet returned from; the picks are reserved in
    /// `reserved` (a coin released is let go), whose coins are the set the
    /// pre-check reads.
    /// `skip` are coins the pre-check found unspendable (their BEEF cannot
    /// be built) and never picks again. With an `offer` (the host's), only
    /// those coins are picked. `must_spend` (#353) are taken ahead of the
    /// pick.
    DryRun {
        reserved: &'a mut PickReservation,
        skip: &'a [i64],
        offer: Option<&'a [i64]>,
        rule: ReceivedRule,
        must_spend: &'a [i64],
    },
    /// Under the write lock: allocate, but only from the coins the pre-check
    /// read. A coin taken meanwhile is skipped as any allocated coin is.
    Within {
        allowed: &'a [i64],
        rule: ReceivedRule,
        must_spend: &'a [i64],
    },
}

impl<'a> ChangePick<'a> {
    /// The coins the action must spend, ahead of the pick (#353).
    pub(super) fn must_spend(&self) -> &'a [i64] {
        match self {
            #[cfg(any(test, feature = "bench-support"))]
            Self::Allocate => &[],
            Self::DryRun { must_spend, .. } | Self::Within { must_spend, .. } => must_spend,
        }
    }

    pub(super) fn rule(&self) -> ReceivedRule {
        match self {
            #[cfg(any(test, feature = "bench-support"))]
            Self::Allocate => ReceivedRule::default(),
            Self::DryRun { rule, .. } | Self::Within { rule, .. } => *rule,
        }
    }
}

/// The change coins `createAction` pre-checks in this process have picked
/// and whose calls have not yet returned (review 2 F1 of bsv-wallet-cli #44).
/// The dry run sees only committed state, so without this two concurrent
/// calls pick the same best coin, one loses it under the lock, and a funded
/// wallet reads as empty. Another process's picks are not here: for those
/// the bounded re-check stands, and its end is `StoreBusy`.
#[derive(Default)]
pub(crate) struct InFlightPicks {
    pub(super) coins: std::sync::Mutex<HashSet<i64>>,
    /// Tests only: reserve nothing, so the cross-process race is reachable
    /// within one process.
    #[cfg(test)]
    pub(super) off: std::sync::atomic::AtomicBool,
}

impl InFlightPicks {
    fn coins(&self) -> std::sync::MutexGuard<'_, HashSet<i64>> {
        self.coins.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn is_off(&self) -> bool {
        #[cfg(test)]
        {
            self.off.load(std::sync::atomic::Ordering::SeqCst)
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    /// Tests only: turn the reservation off (`true`) or on.
    #[cfg(test)]
    pub(crate) fn set_off(&self, off: bool) {
        self.off.store(off, std::sync::atomic::Ordering::SeqCst);
    }

    /// The coins reserved now, by every call.
    #[cfg(test)]
    pub(crate) fn reserved(&self) -> HashSet<i64> {
        self.coins().clone()
    }
}

/// One `createAction` call's reserved pre-check picks. Dropped when the call
/// returns, on every path (a refusal, an early `?`, a panic), and every coin
/// it holds is released.
pub(crate) struct PickReservation {
    pub(super) in_flight: std::sync::Arc<InFlightPicks>,
    pub(super) mine: Vec<i64>,
}

impl PickReservation {
    pub(crate) fn new(in_flight: std::sync::Arc<InFlightPicks>) -> Self {
        Self {
            in_flight,
            mine: Vec::new(),
        }
    }

    /// The coins this call holds, in the order picked.
    fn mine(&self) -> &[i64] {
        &self.mine
    }

    /// The coins a dry run may not pick: this call's and every other call's.
    fn unavailable(&self) -> Vec<i64> {
        if self.in_flight.is_off() {
            return self.mine.clone();
        }
        let mut ids: Vec<i64> = self.in_flight.coins().iter().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Reserves `id` for this call; `false` when another call holds it.
    pub(super) fn try_take(&mut self, id: i64) -> bool {
        if !self.in_flight.is_off() && !self.in_flight.coins().insert(id) {
            return false;
        }
        self.mine.push(id);
        true
    }

    /// Lets `id` go, if this call holds it.
    fn release(&mut self, id: i64) {
        let held = self.mine.len();
        self.mine.retain(|m| *m != id);
        if self.mine.len() != held && !self.in_flight.is_off() {
            self.in_flight.coins().remove(&id);
        }
    }

    /// Lets every coin this call holds go.
    fn release_all(&mut self) {
        if self.in_flight.is_off() {
            self.mine.clear();
            return;
        }
        let mut coins = self.in_flight.coins();
        for id in self.mine.drain(..) {
            coins.remove(&id);
        }
    }
}

impl Drop for PickReservation {
    fn drop(&mut self) {
        self.release_all();
    }
}

/// Releases a previously allocated change input.
pub(super) async fn release_change_input(
    conn: &mut SqliteConnection,
    output_id: i64,
    pick: &mut ChangePick<'_>,
) -> Result<()> {
    if let ChangePick::DryRun { reserved, .. } = pick {
        reserved.release(output_id);
        return Ok(());
    }
    sqlx::query("UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = ?")
        .bind(output_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Allocates a change input from the default basket.
#[cfg(any(test, feature = "bench-support"))]
pub(in crate::storage::sqlx) async fn allocate_change_input(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
    transaction_id: i64,
    target_satoshis: u64,
) -> Result<Option<AllocatedChangeInput>> {
    allocate_change_input_by(
        conn,
        user_id,
        basket_id,
        transaction_id,
        target_satoshis,
        false,
        &mut ChangePick::Allocate,
        &mut KeptScripts::default(),
    )
    .await
}

/// Unstable access for the isolated allocation benchmark, without a new
/// wallet operation or a change to the production door's selection mode.
#[cfg(feature = "bench-support")]
pub(crate) async fn benchmark_allocate_change_input(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
    transaction_id: i64,
    target_satoshis: u64,
) -> Result<Option<i64>> {
    allocate_change_input(conn, user_id, basket_id, transaction_id, target_satoshis)
        .await
        .map(|input| input.map(|input| input.output_id))
}

/// Picks a change input from the default basket as `pick` says: only a coin
/// the store holds as spendable, whether or not the action accepts delayed
/// broadcast (a coin not spendable with no spender recorded was consumed by
/// a spend the store could not name).
///
/// Where the store takes a received payment on a node's word and spends it so
/// (the default), a received coin below its proof comes after every other
/// coin, and none is picked once the action itself is `covered`, its wish for
/// more change alone unmet.
///
/// The order: a coin covering the target before one that does not, a
/// `completed` coin before an `unproven` one, the nearest value to the
/// target, then the lower `output_id`. The pick is a function of the
/// store's rows and never of a byte length (a BEEF's length moves with DER
/// signature lengths between runs, #105). The reference
/// (`StorageKnex.allocateChangeInput`) ends every order on `outputId`: an
/// exact match by `outputId asc`, at or above the target by `satoshis asc,
/// outputId asc`, below it by `satoshis desc, outputId desc`. This crate ends
/// every branch on `output_id ASC`, so below the target it picks the same
/// value as the reference and the opposite id (#108).
#[allow(clippy::too_many_arguments)]
pub(super) async fn allocate_change_input_by(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
    transaction_id: i64,
    target_satoshis: u64,
    covered: bool,
    pick: &mut ChangePick<'_>,
    scripts: &mut KeptScripts,
) -> Result<Option<AllocatedChangeInput>> {
    let target = amounts::signed("the amount to pick coins for", target_satoshis)?;
    let rule = pick.rule();
    let (received, received_last) = (rule.offered_clause(), rule.received_last());
    let covered = rule.covered_clause(covered);
    // A dry run reserves each coin it picks; a coin another call reserved
    // between the query and the reservation is passed over and the query
    // asked again (each pass over adds the coin to the unavailable set, so
    // the loop ends within the number of coins).
    // The change withheld now, read only once a pick answers that there may
    // be any: the pick is then asked again without it.
    let mut not_withheld: Option<String> = None;
    let row = loop {
        let withheld_clause = not_withheld.as_deref().unwrap_or("");
        let (pick_clause, pick_ids): (String, Vec<i64>) = match pick {
            #[cfg(any(test, feature = "bench-support"))]
            ChangePick::Allocate => (String::new(), Vec::new()),
            ChangePick::DryRun {
                offer: Some(offer), ..
            } if offer.is_empty() => return Ok(None),
            ChangePick::DryRun {
                reserved,
                skip,
                offer,
                ..
            } => {
                let mut unavailable = reserved.unavailable();
                unavailable.extend_from_slice(skip);
                let mut clause = String::new();
                if !unavailable.is_empty() {
                    clause = format!(
                        "AND o.output_id NOT IN ({})",
                        placeholders(unavailable.len())
                    );
                }
                if let Some(offer) = offer {
                    clause.push_str(&format!(
                        " AND o.output_id IN ({})",
                        placeholders(offer.len())
                    ));
                    unavailable.extend_from_slice(offer);
                }
                (clause, unavailable)
            }
            ChangePick::Within { allowed, .. } if allowed.is_empty() => return Ok(None),
            ChangePick::Within { allowed, .. } => (
                format!("AND o.output_id IN ({})", placeholders(allowed.len())),
                allowed.to_vec(),
            ),
        };

        // Try to find an output with at least target_satoshis. The target and
        // each row's amount are both 0 to `i64::MAX` (`amounts::signed` above,
        // IS_COIN), so their difference and its `ABS` are held.
        let sql = format!(
            r#"
            SELECT o.output_id, o.satoshis, o.txid, o.vout, o.locking_script,
                   o.derivation_prefix, o.derivation_suffix, o.sender_identity_key,
                   {RECEIVED_BELOW_PROOF} AS received,
                   {ANY_RECORD} AS may_withhold
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.user_id = ?
              AND o.basket_id = ?
              AND o.change = 1
              AND o.spendable = 1
              AND o.spent_by IS NULL
              AND t.status IN ('completed', 'unproven')
              {MANAGED_CHANGE_CLAUSE}
              AND {IS_COIN}
              {received}
              {covered}
              {withheld_clause}
              {pick_clause}
            ORDER BY {received_last}
                CASE WHEN o.satoshis >= ? THEN 0 ELSE 1 END,
                CASE WHEN t.status = 'completed' THEN 0 ELSE 1 END,
                ABS(o.satoshis - ?) ASC,
                o.output_id ASC
            LIMIT 1
            "#
        );

        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(user_id)
            .bind(basket_id);
        for id in &pick_ids {
            query = query.bind(*id);
        }
        let row = query
            .bind(target)
            .bind(target)
            .fetch_optional(&mut *conn)
            .await?;
        let may_withhold = match &row {
            Some(row) => get(row, "may_withhold")?,
            None => false,
        };
        if may_withhold && not_withheld.is_none() {
            let clause = leaving_out(&withheld_change_on(conn, user_id).await?);
            let some = !clause.is_empty();
            not_withheld = Some(clause);
            if some {
                continue;
            }
        }
        match (row, &mut *pick) {
            (Some(row), ChangePick::DryRun { reserved, .. }) => {
                if reserved.try_take(get(&row, "output_id")?) {
                    break Some(row);
                }
            }
            (row, _) => break row,
        }
    };

    if let Some(row) = row {
        let output_id: i64 = get(&row, "output_id")?;
        let txid: String = get(&row, "txid")?;
        let vout = stored_rows::vout(&row)?;
        let satoshis = amounts::of_row(format_args!("output {txid}.{vout}"), &row)?;
        let mut locking_script: Option<Vec<u8>> = get(&row, "locking_script")?;
        let derivation_prefix: Option<String> = get(&row, "derivation_prefix")?;
        let derivation_suffix: Option<String> = get(&row, "derivation_suffix")?;
        let sender_identity_key: Option<String> = get(&row, "sender_identity_key")?;
        let received: bool = get(&row, "received")?;

        if let ChangePick::DryRun { .. } = pick {
            // Reserved above; a dry run marks nothing, and nothing is signed
            // against its scripts: none is read back.
        } else {
            locking_script = Some(coin_script(conn, output_id, locking_script, scripts).await?);
            // Mark as allocated (spent_by this transaction)
            let now = Utc::now();
            sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? WHERE output_id = ?",
        )
            .bind(transaction_id)
            .bind(now)
            .bind(output_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(Some(AllocatedChangeInput {
            output_id,
            satoshis,
            txid,
            vout,
            locking_script: locking_script.unwrap_or_default(),
            derivation_prefix,
            derivation_suffix,
            sender_identity_key,
            received,
        }))
    } else {
        Ok(None)
    }
}

/// The script a picked coin is signed against, read back where its row holds
/// none; an error naming the coin where the store does not hold it.
pub(super) async fn coin_script(
    conn: &mut SqliteConnection,
    output_id: i64,
    held: Option<Vec<u8>>,
    scripts: &mut KeptScripts,
) -> Result<Vec<u8>> {
    if let Some(script) = held {
        return Ok(script);
    }
    scripts
        .whole_on(conn, output_id)
        .await?
        .ok_or_else(|| not_held(&output_id.to_string()))
}

/// The coins `taken`, each by its id and its transaction alone.
async fn coins_of(conn: &mut SqliteConnection, taken: &[i64]) -> Result<Vec<AllocatedChangeInput>> {
    let rows = sqlx::query(
        "SELECT output_id, txid FROM outputs \
         WHERE output_id IN (SELECT value FROM json_each(?)) ORDER BY output_id",
    )
    .bind(serde_json::to_string(taken)?)
    .fetch_all(conn)
    .await?;
    let coin = |row| {
        Ok(AllocatedChangeInput {
            output_id: get(row, "output_id")?,
            txid: get(row, "txid")?,
            ..AllocatedChangeInput::default()
        })
    };
    rows.iter().map(coin).collect()
}

/// `?, ?, ?` for `n` binds.
fn placeholders(n: usize) -> String {
    vec!["?"; n].join(", ")
}
impl Door<'_> {
    /// Of two transactions that spend one coin in what the action would hold,
    /// passes over the `picked` coins that stand on the one not kept; `false`
    /// where what the call names or brings holds both (`Rivals::pass_over`).
    async fn pass_over(
        &self,
        conn: &mut SqliteConnection,
        rivals: &mut Rivals,
        spends: &CoinSpends,
        inputs: &[ExtendedInput],
        picked: &[AllocatedChangeInput],
    ) -> Result<bool> {
        rivals.meet(spends, picked);
        rivals.read_stood(conn).await?;
        let passed = rivals.pass_over(&self.brought(inputs, picked)?);
        if passed {
            tracing::info!(
                passed_over = ?rivals.passed().collect::<Vec<_>>(),
                marker = "create_action_rival_passed_over",
                "create_action: two of the coins picked stand on transactions that spend one coin; picking again without the one side"
            );
        }
        Ok(passed)
    }

    /// The transactions the call names, by an input or a coin it must spend,
    /// and those its bundle carries.
    fn brought(
        &self,
        inputs: &[ExtendedInput],
        picked: &[AllocatedChangeInput],
    ) -> Result<Vec<Hash32>> {
        let named = |coin: &&AllocatedChangeInput| self.must_spend.contains(&coin.output_id);
        let named = picked.iter().filter(named).map(|coin| &coin.txid);
        let names = inputs.iter().map(|input| &input.txid).chain(named);
        let mut brought: Vec<Hash32> = names
            .filter_map(|txid| txid_of(txid))
            .map(|txid| *txid.as_wire_bytes())
            .collect();
        if let Some(caller) = self.args.input_beef.as_deref() {
            let mut theirs = CoinSpends::default();
            theirs.add_bytes(caller)?;
            brought.extend(theirs.proven().chain(theirs.unproven()).map(|(_, by)| by));
        }
        Ok(brought)
    }

    /// Short of funds with coins passed over: whether the coins `taken` that
    /// no pick had set beside them change which are. One that stood before
    /// what they lost to may give them back.
    async fn meet_the_rest(
        &self,
        conn: &mut SqliteConnection,
        rivals: &mut Rivals,
        trackers: AssemblyTrackers<'_>,
        inputs: &[ExtendedInput],
        taken: &[i64],
    ) -> Result<bool> {
        if rivals.passed().next().is_none() {
            return Ok(false);
        }
        let coins = coins_of(conn, taken).await?;
        for coin in &coins {
            if rivals.has_met(coin.output_id) {
                continue;
            }
            let coin = std::slice::from_ref(coin);
            let writer = Some(self.storage.writer());
            // One whose ancestry cannot be built tells nothing.
            let built = assemble_beef(conn, writer, trackers, &[], coin, None, false).await;
            if let Ok(Some(beef)) = built {
                let mut spends = CoinSpends::default();
                spends.add_held(&beef)?;
                rivals.meet(&spends, coin);
            }
        }
        rivals.read_stood(conn).await?;
        Ok(rivals.pass_over(&self.brought(inputs, &coins)?))
    }

    /// The pre-check's pick: a dry run within the host's offer, never `skip`,
    /// the named coins ahead of it (#353).
    fn dry_run<'b>(
        &'b self,
        rule: ReceivedRule,
        reserved: &'b mut PickReservation,
        skip: &'b [i64],
    ) -> ChangePick<'b> {
        ChangePick::DryRun {
            reserved,
            skip,
            offer: self.offer,
            rule,
            must_spend: self.must_spend,
        }
    }

    /// Before the write lock, on a reader: pick the change coins as the
    /// allocation would (marking nothing) and assemble the BEEF they and the
    /// caller's inputs need, every stored proof's root read against the
    /// tracker with no lock held (stillConfirmed) and every answer kept.
    /// The walk's read checks are written through the writer, one short
    /// write each, as before. Returns the coins picked; an error is the
    /// call's refusal, and the action wrote nothing.
    pub(super) async fn precheck(
        &self,
        chain_tracker: Option<&dyn ChainTracker>,
        storage_tracker: Option<&dyn ChainTracker>,
        reserved: &mut PickReservation,
        scripts: &mut KeptScripts,
    ) -> Result<Vec<i64>> {
        // A second pre-check picks afresh: the first one's coins go back.
        reserved.release_all();
        let mut conn = self.storage.pool().acquire().await?;
        let extended_outputs = validate_and_extend_outputs(self.args)?;
        let rule = self.received_rule(&mut conn).await?;
        let extended_inputs = validate_and_extend_inputs(
            self.storage,
            &mut conn,
            self.user_id,
            self.args,
            rule,
            scripts,
        )
        .await?;
        let available_change_count = count_change_inputs_under_rule(
            &mut conn,
            self.user_id,
            self.change_basket.basket_id,
            rule,
        )
        .await?;
        let caller = chain_tracker.map(|inner| RecordingTracker {
            inner,
            answers: self.answers,
        });
        let own = storage_tracker.map(|inner| RecordingTracker {
            inner,
            answers: self.answers,
        });
        let roots = self.roots_tracker.map(|inner| RecordingTracker {
            inner,
            answers: self.answers,
        });
        let caller = caller.as_ref().map(|t| t as &dyn ChainTracker);
        let own = own.as_ref().map(|t| t as &dyn ChainTracker);
        let roots = roots.as_ref().map(|t| t as &dyn ChainTracker);

        let trackers = AssemblyTrackers {
            verify: caller,
            read_check: own,
            roots,
        };

        // The change coins whose BEEF cannot be built from what this wallet
        // stores (review 2 F2: a reorg-demoted received coin, its parents
        // never stored). Each is skipped and the coins picked again; every
        // round skips at least one more coin, so the loop ends within the
        // number of coins.
        let mut unspendable: Vec<(AllocatedChangeInput, CoinGap)> = Vec::new();
        // Those that stand on a rival of a transaction the action holds are
        // passed over in the same way; with none left that covers, the
        // action is short of what can be spent together.
        let mut rivals = Rivals::default();
        loop {
            reserved.release_all();
            let gaps = unspendable.iter().map(|(c, _)| c.output_id);
            let skip: Vec<i64> = gaps.chain(rivals.passed()).collect();
            let planned = plan_change(
                &mut conn,
                self.user_id,
                self.change_basket,
                0, // no row: a dry run marks nothing
                self.args,
                &extended_inputs,
                &extended_outputs,
                available_change_count,
                &mut self.dry_run(rule, &mut *reserved, &skip),
                &self.storage.rng,
                scripts,
            )
            .await;
            // Uncovered: planned once more without the other calls'
            // reservations (a private one, released when dropped). Covered
            // so, the shortfall is the calls in flight, not the funds: the
            // refusal is StoreBusy, at once (review 3 F2 of bsv-wallet-cli
            // #44). No wait: a call in flight that commits spends its coin,
            // and after it the true answer may be a shortfall; the host's
            // repeat reads that state.
            if let Err(Error::InsufficientFunds { .. }) = planned {
                let mut own_only = PickReservation::new(Default::default());
                let covered_without_others = plan_change(
                    &mut conn,
                    self.user_id,
                    self.change_basket,
                    0,
                    self.args,
                    &extended_inputs,
                    &extended_outputs,
                    available_change_count,
                    &mut self.dry_run(rule, &mut own_only, &skip),
                    &self.storage.rng,
                    scripts,
                )
                .await
                .is_ok();
                if covered_without_others {
                    return Err(Error::StoreBusy {
                        reason: StoreBusyReason::InFlight,
                    });
                }
                let taken = reserved.mine();
                let inputs = &extended_inputs;
                if self
                    .meet_the_rest(&mut conn, &mut rivals, trackers, inputs, taken)
                    .await?
                {
                    continue;
                }
            }
            let change_result = match planned {
                Ok((change_result, _)) => change_result,
                // The coins offered covered the action until a skipped coin
                // was taken out: that coin is the refusal, not the funds. One
                // skipped for want of the tracker's answer may cover it yet:
                // the fault, ahead of any refusal (#1091).
                Err(Error::InsufficientFunds { .. }) if !unspendable.is_empty() => {
                    let fault = unspendable.iter().position(|(_, gap)| gap.is_fault());
                    let (coin, gap) = unspendable.swap_remove(fault.unwrap_or(0));
                    return Err(gap.into_error(&coin));
                }
                Err(e) => return Err(e),
            };

            // The pre-check's BEEF is judged, never returned: no known txid
            // is trimmed, so the word reads every ancestry whole.
            let built = assemble_beef(
                &mut conn,
                Some(self.storage.writer()),
                trackers,
                &extended_inputs,
                &change_result.allocated_change_inputs,
                self.args.input_beef.as_deref(),
                self.trust_self(),
            )
            .await;
            let refusal = match built {
                Ok(mut assembled) => {
                    // The judged set does not depend on the returned format:
                    // every option assembles the inputs (#454, #463).
                    let caller_beef = self.args.input_beef.as_deref();
                    let held = assembled.as_mut();
                    let spends =
                        judge_caller_beef(&mut conn, held, caller_beef, &self.word).await?;
                    let Err(refusal) = spends.refuse_a_second_spender() else {
                        return Ok(reserved.mine().to_vec());
                    };
                    let picked = &change_result.allocated_change_inputs;
                    let inputs = &extended_inputs;
                    if self
                        .pass_over(&mut conn, &mut rivals, &spends, inputs, picked)
                        .await?
                    {
                        continue;
                    }
                    return Err(refuse_one_coin(refusal, assembled.as_mut(), caller_beef));
                }
                Err(refusal) => refusal,
            };
            // Which of the picked coins cannot be built on its own? None:
            // the refusal is the caller's inputs', and it stands.
            let before = unspendable.len();
            for coin in &change_result.allocated_change_inputs {
                if let Some(gap) = change_coin_gap(
                    &mut conn,
                    Some(self.storage.writer()),
                    caller.or(own),
                    &coin.txid,
                )
                .await?
                {
                    // A named coin is never picked around: it is the refusal.
                    if self.must_spend.contains(&coin.output_id) {
                        return Err(gap.into_error(coin));
                    }
                    tracing::info!(
                        outpoint = %format!("{}.{}", coin.txid, coin.vout),
                        missing = ?gap.missing(),
                        header_fault = gap.is_fault(),
                        marker = "create_action_unspendable_coin_skipped",
                        "create_action: a change coin's stored ancestry is incomplete; picking again without it"
                    );
                    unspendable.push((coin.clone(), gap));
                }
            }
            if unspendable.len() == before {
                return Err(refusal);
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/allocation.rs"]
mod tests;

#[cfg(test)]
mod received_rule_tests {
    use super::*;
    use crate::storage::sqlx::create_action::test_support::seed_change_output_with_status;
    use crate::storage::WalletStorageWriter;
    use crate::StorageSqlx;

    /// The rule where the store spends a received coin on its proof.
    fn strict(named: bool) -> ReceivedRule {
        ReceivedRule {
            least: crate::ReceivedTake::NodeCounted,
            named,
            any_lost_or_held: false,
            no_confiscation: false,
        }
    }

    async fn received_change() -> (StorageSqlx, i64, i64) {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("received-rule", "02test_key")
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage.find_or_insert_user("02user_key").await.unwrap();
        let basket = storage
            .find_or_create_default_basket(user.user_id)
            .await
            .unwrap();
        seed_change_output_with_status(&storage, user.user_id, 10_000, "unproven", "a169").await;
        for sql in [
            "UPDATE outputs SET purpose = 'receive'",
            "UPDATE transactions SET is_outgoing = 0",
            "INSERT INTO action_records (transaction_id, over_unproven) \
             SELECT transaction_id, 0 FROM transactions",
        ] {
            sqlx::query(sql).execute(storage.writer()).await.unwrap();
        }
        (storage, user.user_id, basket.basket_id)
    }

    #[tokio::test]
    async fn received_unproven_change_is_not_offered_without_the_action_rule() {
        let (storage, user_id, basket_id) = received_change().await;
        let mut conn = storage.pool().acquire().await.unwrap();
        let rule = strict(false);
        let count = count_change_inputs_under_rule(&mut conn, user_id, basket_id, rule)
            .await
            .unwrap();
        let mut reserved = PickReservation::new(Default::default());
        let picked = allocate_change_input_by(
            &mut conn,
            user_id,
            basket_id,
            0,
            1000,
            false,
            &mut ChangePick::DryRun {
                reserved: &mut reserved,
                skip: &[],
                offer: None,
                rule,
                must_spend: &[],
            },
            &mut KeptScripts::default(),
        )
        .await
        .unwrap();
        assert_eq!((count, picked.is_some()), (0, false));
    }

    #[tokio::test]
    async fn received_rule_preserves_mined_and_own_change_eligibility() {
        let (storage, user_id, basket_id) = received_change().await;
        let txid: String = sqlx::query_scalar("SELECT txid FROM transactions")
            .fetch_one(storage.pool())
            .await
            .unwrap();
        for (status, purpose, allow_received, word, expected) in [
            ("unproven", "receive", true, "accepted", 0),
            ("unproven", "receive", false, "seen", 0),
            ("unproven", "receive", true, "seen", 1),
            ("completed", "receive", false, "seen", 1),
            ("completed", "receive", true, "seen", 1),
            ("unproven", "change", false, "seen", 1),
            ("unproven", "", false, "seen", 0),
            ("completed", "change", false, "seen", 1),
            ("nosend", "receive", true, "seen", 0),
            ("failed", "receive", true, "seen", 0),
        ] {
            sqlx::query("UPDATE transactions SET status = ?, is_outgoing = ?")
                .bind(status)
                .bind(purpose == "change")
                .execute(storage.writer())
                .await
                .unwrap();
            sqlx::query("UPDATE outputs SET purpose = ?")
                .bind(purpose)
                .execute(storage.writer())
                .await
                .unwrap();
            storage
                .record_broadcast_seen(&txid, "arcade", word)
                .await
                .unwrap();
            let mut conn = storage.pool().acquire().await.unwrap();
            let rule = strict(allow_received);
            let count = count_change_inputs_under_rule(&mut conn, user_id, basket_id, rule)
                .await
                .unwrap();
            let mut reserved = PickReservation::new(Default::default());
            let picked = allocate_change_input_by(
                &mut conn,
                user_id,
                basket_id,
                0,
                1000,
                false,
                &mut ChangePick::DryRun {
                    reserved: &mut reserved,
                    skip: &[],
                    offer: Some(&[1]),
                    rule,
                    must_spend: &[],
                },
                &mut KeptScripts::default(),
            )
            .await
            .unwrap();
            assert_eq!(
                (count, picked.is_some()),
                (expected, expected == 1),
                "status={status}, purpose={purpose}, rule={allow_received}"
            );
        }
    }
}
