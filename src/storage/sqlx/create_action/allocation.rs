use super::beef::{
    assemble_input_beef, change_coin_gap, judge_caller_beef, AssemblyTrackers, CoinGap,
};
use super::beef_verification::{Coin, Named};
use super::change::plan_change;
use super::inputs::validate_and_extend_inputs;
use super::outputs::validate_and_extend_outputs;
use super::tracker::RecordingTracker;
use super::Door;
use crate::error::{Error, Result, StoreBusyReason};
use crate::storage::sqlx::amounts::{self, IS_COIN};
use crate::storage::sqlx::contested_change::{
    free_change_over, leaving_out, WithheldOnce, ANY_RECORD,
};
use crate::storage::sqlx::kept_script::{not_held, KeptScripts};
use crate::storage::sqlx::received_rule::{ReceivedRule, RECEIVED_BELOW_PROOF};
use crate::storage::sqlx::stored_rows::{self, fits, get, output_txid};
use bsv_rs::transaction::ChainTracker;
use chrono::Utc;
use sqlx::sqlite::{SqliteConnection, SqliteRow};
use std::collections::{BTreeSet, HashSet};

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
#[derive(Debug, Clone)]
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
    count_change_inputs_under_rule(
        conn,
        user_id,
        basket_id,
        ReceivedRule::default(),
        &mut WithheldOnce::default(),
        &[],
    )
    .await
}

/// Counts change inputs eligible under this action's received rule: only
/// coins the store holds as spendable, whether or not the action accepts
/// delayed broadcast, as the pick takes them, but `over_failed`, those the
/// pre-check found to stand on a failed payment.
pub(super) async fn count_change_inputs_under_rule(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
    rule: ReceivedRule<'_>,
    withheld: &mut WithheldOnce,
    over_failed: &[i64],
) -> Result<usize> {
    // The records of withheld change are asked in the count itself: a wallet
    // with none pays no query of its own for them.
    let mut not_withheld = withheld.known().map(leaving_out).unwrap_or_default();
    let received = rule.offered_clause();
    let over_failed = leaving_out(over_failed);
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
          {over_failed}
          {not_withheld}
        "#
        );

        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(user_id)
            .bind(basket_id)
            .fetch_one(&mut *conn)
            .await?;
        if not_withheld.is_empty() && get::<bool>(&row, "may_withhold")? {
            not_withheld = leaving_out(withheld.read(conn, user_id).await?);
            if !not_withheld.is_empty() {
                continue;
            }
        }
        let count: i64 = get(&row, "count")?;
        return fits("the count of coins", "count", count);
    }
}

/// What the pre-check read for the write-locked step.
#[derive(Default)]
pub(super) struct Prechecked {
    /// The coins picked: the step takes no other.
    pub(super) coins: Vec<i64>,
    /// The free change that stands on a failed payment, as far as it was met.
    pub(super) over_failed: Vec<i64>,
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
        rule: ReceivedRule<'a>,
        must_spend: &'a [i64],
    },
    /// Under the write lock: allocate, but only from the coins the pre-check
    /// read. A coin taken meanwhile is skipped as any allocated coin is.
    Within {
        allowed: &'a [i64],
        rule: ReceivedRule<'a>,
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

    pub(super) fn rule(&self) -> ReceivedRule<'a> {
        match self {
            #[cfg(any(test, feature = "bench-support"))]
            Self::Allocate => ReceivedRule::default(),
            Self::DryRun { rule, .. } | Self::Within { rule, .. } => *rule,
        }
    }

    /// The clause "the pick may take the coin `o`" and its binds; `None`
    /// where it may take none.
    pub(super) fn offers(&self) -> Option<(String, Vec<i64>)> {
        match self {
            #[cfg(any(test, feature = "bench-support"))]
            Self::Allocate => Some((String::new(), Vec::new())),
            Self::DryRun {
                offer: Some(offer), ..
            } if offer.is_empty() => None,
            Self::DryRun {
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
                Some((clause, unavailable))
            }
            Self::Within { allowed, .. } if allowed.is_empty() => None,
            Self::Within { allowed, .. } => Some((
                format!("AND o.output_id IN ({})", placeholders(allowed.len())),
                allowed.to_vec(),
            )),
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
        &mut WithheldOnce::default(),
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
    withheld: &mut WithheldOnce,
) -> Result<Option<AllocatedChangeInput>> {
    let target = amounts::signed("the amount to pick coins for", target_satoshis)?;
    let rule = pick.rule();
    let received_last = rule.received_last();
    let covered = rule.covered_clause(covered);
    // A dry run reserves each coin it picks; a coin another call reserved
    // between the query and the reservation is passed over and the query
    // asked again (each pass over adds the coin to the unavailable set, so
    // the loop ends within the number of coins).
    // The withheld change is read only once a pick answers that there may be
    // any: the pick is then asked again without it.
    let row = loop {
        let known = withheld.known().map(leaving_out);
        let withheld_clause = known.as_deref().unwrap_or("");
        let Some((pick_clause, pick_ids)) = pick.offers() else {
            return Ok(None);
        };

        // Try to find an output with at least target_satoshis. The target and
        // each row's amount are both 0 to `i64::MAX` (`amounts::signed` above,
        // IS_COIN), so their difference and its `ABS` are held.
        let sql = format!(
            r#"
            SELECT {COIN_COLUMNS},
                   {RECEIVED_BELOW_PROOF} AS received,
                   {ANY_RECORD} AS may_withhold
            {}
              {covered}
              {withheld_clause}
              {pick_clause}
            ORDER BY {received_last}
                CASE WHEN o.satoshis >= ? THEN 0 ELSE 1 END,
                CASE WHEN t.status = 'completed' THEN 0 ELSE 1 END,
                ABS(o.satoshis - ?) ASC,
                o.output_id ASC
            LIMIT 1
            "#,
            free_change(rule)
        );

        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(user_id)
            .bind(basket_id);
        for id in &pick_ids {
            query = query.bind(*id);
        }
        #[cfg(test)]
        super::change_coins::note_statement();
        let row = query
            .bind(target)
            .bind(target)
            .fetch_optional(&mut *conn)
            .await?;
        let may_withhold = match &row {
            Some(row) => get(row, "may_withhold")?,
            None => false,
        };
        if may_withhold && known.is_none() {
            #[cfg(test)]
            super::change_coins::note_statement();
            if !withheld.read(conn, user_id).await?.is_empty() {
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

    match row {
        Some(row) => take_coin(conn, transaction_id, &row, pick, scripts)
            .await
            .map(Some),
        None => Ok(None),
    }
}

/// What [`take_coin`] reads of a coin `o`, beside whether it is `received`.
pub(super) const COIN_COLUMNS: &str = concat!(
    "o.output_id, o.satoshis, ",
    output_txid!(),
    " AS txid, o.vout, o.locking_script, \
     o.derivation_prefix, o.derivation_suffix, o.sender_identity_key"
);

/// The coins of the user and the basket bound first that the action's rule
/// offers and nothing spends.
pub(super) fn free_change(rule: ReceivedRule) -> String {
    let (free, received) = (is_free_change(), rule.offered_clause());
    format!(
        r"FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.user_id = ?
              AND o.basket_id = ?
              AND {free}
              {received}"
    )
}

/// What the pick asks of a coin `o` of `t` ahead of the received rule: managed
/// change that nothing spends, its transaction sent.
pub(in crate::storage::sqlx) fn is_free_change() -> String {
    format!(
        r"o.change = 1
              AND o.spendable = 1
              AND o.spent_by IS NULL
              AND t.status IN ('completed', 'unproven')
              {MANAGED_CHANGE_CLAUSE}
              AND {IS_COIN}"
    )
}

/// The coin of `row`, picked: marked spent by `transaction_id`, or, in a dry
/// run, which has reserved it, marked in no way.
pub(super) async fn take_coin(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    row: &SqliteRow,
    pick: &ChangePick<'_>,
    scripts: &mut KeptScripts,
) -> Result<AllocatedChangeInput> {
    let output_id: i64 = get(row, "output_id")?;
    let txid: String = get(row, "txid")?;
    let vout = stored_rows::vout(row)?;
    let satoshis = amounts::of_row(format_args!("output {txid}.{vout}"), row)?;
    let mut locking_script: Option<Vec<u8>> = get(row, "locking_script")?;
    let derivation_prefix: Option<String> = get(row, "derivation_prefix")?;
    let derivation_suffix: Option<String> = get(row, "derivation_suffix")?;
    let sender_identity_key: Option<String> = get(row, "sender_identity_key")?;
    let received: bool = get(row, "received")?;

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

    Ok(AllocatedChangeInput {
        output_id,
        satoshis,
        txid,
        vout,
        locking_script: locking_script.unwrap_or_default(),
        derivation_prefix,
        derivation_suffix,
        sender_identity_key,
        received,
    })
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

/// `?, ?, ?` for `n` binds.
fn placeholders(n: usize) -> String {
    vec!["?"; n].join(", ")
}

/// The coins the call names in its `inputs`.
fn named_in(inputs: &[super::inputs::ExtendedInput]) -> Result<Named> {
    let mut named = Named::default();
    for input in inputs {
        let maker: bsv_rs::Txid = input.txid.parse()?;
        let coin: Coin = (*maker.as_wire_bytes(), input.vout);
        named.all.insert(coin);
        if input.output.as_ref().is_none_or(|row| row.spendable) {
            named.open.insert(coin);
        }
    }
    Ok(named)
}

impl Door<'_> {
    /// The pre-check's pick: a dry run within the host's offer, never `skip`,
    /// the named coins ahead of it (#353).
    fn dry_run<'b>(
        &'b self,
        rule: ReceivedRule<'b>,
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
    ///
    /// A coin that stands on a payment `failed` in this wallet is never among
    /// them, whether or not a record withholds it: the assembly refuses it by
    /// `over_failed::failed_in`, all the change built on that payment is left
    /// out at once, and the coins are picked again.
    pub(super) async fn precheck(
        &self,
        chain_tracker: Option<&dyn ChainTracker>,
        storage_tracker: Option<&dyn ChainTracker>,
        reserved: &mut PickReservation,
        scripts: &mut KeptScripts,
    ) -> Result<Prechecked> {
        // A second pre-check picks afresh: the first one's coins go back.
        reserved.release_all();
        let mut conn = self.storage.pool().acquire().await?;
        let mut withheld = WithheldOnce::default();
        let extended_outputs = validate_and_extend_outputs(self.args)?;
        let rule = ReceivedRule::read_on(&mut conn, &self.named).await?;
        let extended_inputs = validate_and_extend_inputs(
            self.storage,
            &mut conn,
            self.user_id,
            self.args,
            rule,
            scripts,
            &mut withheld,
        )
        .await?;
        let mut available_change_count = count_change_inputs_under_rule(
            &mut conn,
            self.user_id,
            self.change_basket.basket_id,
            rule,
            &mut withheld,
            &[],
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

        // The change coins whose BEEF cannot be built from what this wallet
        // stores (review 2 F2: a reorg-demoted received coin, its parents
        // never stored). Each is skipped and the coins picked again; every
        // round skips at least one more coin, so the loop ends within the
        // number of coins.
        let mut unspendable: Vec<(AllocatedChangeInput, CoinGap)> = Vec::new();
        let mut over_failed: Vec<i64> = Vec::new();
        loop {
            reserved.release_all();
            let skip = unspendable.iter().map(|(c, _)| c.output_id);
            let skip: Vec<i64> = skip.chain(over_failed.iter().copied()).collect();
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
                &mut withheld,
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
                    &mut withheld,
                )
                .await
                .is_ok();
                if covered_without_others {
                    return Err(Error::StoreBusy {
                        reason: StoreBusyReason::InFlight,
                    });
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

            // The pre-check's bytes are judged, never returned: no known
            // txid is trimmed, so the word reads every ancestry whole.
            let trackers = AssemblyTrackers {
                verify: caller,
                read_check: own,
                roots,
            };
            let built = assemble_input_beef(
                &mut conn,
                Some(self.storage.writer()),
                trackers,
                &extended_inputs,
                &change_result.allocated_change_inputs,
                self.args.input_beef.as_deref(),
                &[],
                self.trust_self(),
            )
            .await;
            let refusal = match built {
                Ok(assembled) => {
                    // The judged set does not depend on the returned format:
                    // every option assembles the inputs (#454, #463).
                    let caller_beef = self.args.input_beef.as_deref();
                    let (assembled, named) = (assembled.as_deref(), named_in(&extended_inputs)?);
                    judge_caller_beef(&mut conn, assembled, caller_beef, &named, &self.word)
                        .await?;
                    return Ok(Prechecked {
                        coins: reserved.mine().to_vec(),
                        over_failed,
                    });
                }
                Err(refusal) => refusal,
            };
            // An input the caller named that stands on a failed payment is the
            // call's refusal, whatever coins are picked beside it.
            if matches!(refusal, Error::FailedAncestor { .. }) && !extended_inputs.is_empty() {
                assemble_input_beef(
                    &mut conn,
                    Some(self.storage.writer()),
                    trackers,
                    &extended_inputs,
                    &[],
                    self.args.input_beef.as_deref(),
                    &[],
                    self.trust_self(),
                )
                .await?;
            }
            // Which of the picked coins cannot be built on its own? None:
            // the refusal is the caller's inputs', and it stands.
            let before = skip.len();
            let mut failed: BTreeSet<String> = BTreeSet::new();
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
                    if let Some(txid) = gap.failed() {
                        tracing::info!(
                            outpoint = %format!("{}.{}", coin.txid, coin.vout),
                            failed = %txid,
                            marker = "create_action_coin_over_failed_skipped",
                            "create_action: a change coin stands on a payment that failed in this wallet; picking again without it"
                        );
                        failed.insert(txid.clone());
                        over_failed.push(coin.output_id);
                        continue;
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
            if !failed.is_empty() {
                over_failed.extend(free_change_over(&mut conn, self.user_id, &failed).await?);
                over_failed.sort_unstable();
                over_failed.dedup();
                available_change_count = count_change_inputs_under_rule(
                    &mut conn,
                    self.user_id,
                    self.change_basket.basket_id,
                    rule,
                    &mut withheld,
                    &over_failed,
                )
                .await?;
            }
            if unspendable.len().saturating_add(over_failed.len()) == before {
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
    use crate::storage::sqlx::received_rule::Named;
    use crate::storage::WalletStorageWriter;
    use crate::StorageSqlx;

    /// The rule where the store spends a received coin on its proof.
    fn strict(named: bool) -> ReceivedRule<'static> {
        ReceivedRule {
            least: crate::ReceivedTake::NodeCounted,
            named: if named {
                &Named::Whole
            } else {
                &Named::Nothing
            },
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
        let count = count_change_inputs_under_rule(
            &mut conn,
            user_id,
            basket_id,
            rule,
            &mut WithheldOnce::default(),
            &[],
        )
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
            &mut WithheldOnce::default(),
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
            let count = count_change_inputs_under_rule(
                &mut conn,
                user_id,
                basket_id,
                rule,
                &mut WithheldOnce::default(),
                &[],
            )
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
                &mut WithheldOnce::default(),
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
