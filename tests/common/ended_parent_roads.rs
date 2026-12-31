//! THE ROADS OF AN ACTION over a store in which a payment C stands on the
//! ended P (`ended_parent.rs`), each run whole over a store of its own and
//! told in words: what the call answered, what its caller was handed, what
//! the store then says of the action, the coins it holds, and every call made
//! of the services.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::script::template::{SignOutputs, SigningContext};
use bsv_rs::script::templates::P2PKH;
use bsv_rs::script::Script;
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput};
use bsv_rs::wallet::*;
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet};

use sqlx::Connection;

use super::ended_parent::*;
use super::standing::*;

/// A satoshi figure one good coin covers, one that only C's change covers, and
/// one that takes every coin of the store.
pub const SMALL: u64 = 1_000;
pub const LARGE: u64 = 5_000;
pub const ALL: u64 = 20_000;

/// The larger of C's two coins of change, and the good coin.
pub const OF_C: i64 = 7;
pub const OF_G: i64 = 8;

/// The coin of C's that a scene keeps in a basket, by its row.
pub const KEPT: i64 = 6;

/// Keeps one of C's coins in a basket of its own: an output that is no change,
/// which an action spends by naming it.
pub const KEEP: &str =
    "INSERT INTO output_baskets (basket_id, user_id, name) VALUES (9, 1, 'kept'); \
     UPDATE outputs SET change = 0, basket_id = 9, purpose = '', provided_by = 'you' \
     WHERE output_id = (SELECT CASE WHEN MAX(output_id) = 8 THEN 6 ELSE 10 END FROM outputs);";

/// The records of P's second coin cannot be written.
pub const FAULT: &str = "CREATE TRIGGER planted BEFORE INSERT ON monitor_events \
     WHEN json_extract(NEW.details, '$.outputId') = 4 \
     BEGIN SELECT RAISE(ABORT, 'planted'); END;";

/// The words of the refusal where a transaction carried has ended.
pub const ENDED: &str = "InvalidOperation: Failed ancestor: P is failed in this wallet; \
     nothing built on it is assembled or broadcast";

/// The words of the refusal to abort what a broadcaster took.
pub const TAKEN: &str = "AbortAccepted InvalidParameter: Invalid transaction status: cannot \
     abort action: action with status 'unproven' records an acceptance and \
     cannot be aborted";

/// The roads of the kept coin.
pub const KEPT_ROADS: [&str; 5] = [
    "kept noSend",
    "kept unsigned noSend",
    "kept",
    "kept unsigned",
    "kept delayed",
];

/// A wallet over the store, and the names its transactions go by.
pub struct Run {
    pub store: StorageSqlx,
    pub w: W,
    /// What the caller carries beside a coin it names.
    pub bundle: Option<Vec<u8>>,
    /// How many payments the scene was made with: FUND, P, C and G, and D where
    /// the chain is of three.
    pub made: i64,
    /// Of the last payment of the chain, C or D: the coin kept in a basket, and
    /// its larger coin of change.
    pub last: [i64; 2],
}

/// What a caller was handed.
#[derive(Default)]
pub struct Made {
    pub answer: String,
    pub txid: Option<String>,
    pub reference: Option<String>,
}

pub fn root() -> PrivateKey {
    PrivateKey::from_hex(&"11".repeat(32)).unwrap()
}

/// The action's arguments: `satoshis` out, and the three words a host sets.
pub fn args(satoshis: u64, no_send: bool, sign: bool, delayed: bool) -> CreateActionArgs {
    let mut args = payment_of(satoshis, no_send, sign);
    args.labels = None;
    args.options.as_mut().unwrap().accept_delayed_broadcast = Some(delayed);
    args
}

/// The arguments of a host that sets no option.
pub fn plain(satoshis: u64) -> CreateActionArgs {
    let mut args = args(satoshis, false, true, false);
    args.options = None;
    args
}

impl Run {
    pub async fn over(store: StorageSqlx) -> Self {
        Self::over_with(store, unspent()).await
    }

    pub async fn over_with(store: StorageSqlx, services: MockWalletServices) -> Self {
        let w: W = Wallet::new(Some(root()), store.clone(), services)
            .await
            .unwrap();
        store.set_chain_tracker(Arc::new(Headers)).await;
        MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
            .await
            .unwrap();
        Self {
            store,
            w,
            bundle: None,
            made: 4,
            last: [KEPT, OF_C],
        }
    }

    /// Each transaction's txid and its name: FUND, P, C and G (and D), then T1,
    /// T2, ...
    async fn names(&self) -> BTreeMap<String, String> {
        let rows: Vec<Option<String>> =
            sqlx::query_scalar("SELECT txid FROM transactions ORDER BY transaction_id")
                .fetch_all(self.store.pool())
                .await
                .unwrap();
        let name = |at: usize| match at {
            0..=3 => ["FUND", "P", "C", "G"][at].to_string(),
            4 if self.made == 5 => "D".to_string(),
            _ => format!("T{}", at as i64 + 1 - self.made),
        };
        let named = rows.into_iter().enumerate();
        named
            .filter_map(|(at, txid)| Some((txid?, name(at))))
            .collect()
    }

    /// `text` with each txid the store holds as its name.
    pub async fn told(&self, text: &str) -> String {
        let names = self.names().await;
        let told = names.iter();
        told.fold(text.to_string(), |text, (txid, name)| {
            text.replace(txid, name)
        })
    }

    async fn error(&self, e: bsv_rs::Error) -> String {
        let text = match e {
            bsv_rs::Error::WalletRefusal { class, message } => format!("{class:?}: {message}"),
            bsv_rs::Error::AbortAccepted(kept) => {
                format!("AbortAccepted {:?}: {}", kept.class, kept.message)
            }
            bsv_rs::Error::WalletFault(fault) => format!("{:?}: {}", fault.family, fault.message),
            e => format!("{e:?}"),
        };
        self.told(&text).await
    }

    /// The transactions the bundle `beef` carries whole, one the store holds no
    /// row of as such.
    pub async fn carried(&self, beef: &[u8]) -> String {
        let beef = Beef::from_binary(beef).unwrap();
        let names = self.names().await;
        let whole = beef.txs().iter().filter(|tx| !tx.is_txid_only());
        let whole = whole.map(|tx| tx.txid().to_string());
        let name = |txid: String| names.get(&txid).map_or("one not held", String::as_str);
        let whole: BTreeSet<&str> = whole.map(name).collect();
        whole.into_iter().collect::<Vec<_>>().join("+")
    }

    fn sent(results: &Option<Vec<SendWithResult>>) -> String {
        let results = results.iter().flatten();
        let words: Vec<String> = results.map(|r| format!("{:?}", r.status)).collect();
        words.join(",").to_lowercase()
    }

    pub async fn create(&self, args: CreateActionArgs) -> Made {
        let made = self.w.create_action(args, APP).await;
        self.made(made).await
    }

    pub async fn offering(&self, args: CreateActionArgs, offer: &[i64], must: &[i64]) -> Made {
        let made = self.w.create_action_offering(args, APP, offer, must).await;
        self.made(made).await
    }

    async fn made(&self, made: bsv_rs::Result<CreateActionResult>) -> Made {
        let made = match made {
            Ok(made) => made,
            Err(e) => {
                let answer = self.error(e).await;
                return Made {
                    answer,
                    ..Made::default()
                };
            }
        };
        if let Some(signable) = made.signable_transaction {
            return Made {
                answer: "an unsigned template".to_string(),
                txid: None,
                reference: Some(to_base64(&signable.reference)),
            };
        }
        let mut answer = match (&made.tx, &made.beef) {
            (Some(raw), Some(beef)) => {
                let tx = Transaction::from_binary(raw).unwrap().id();
                let (tx, carried) = (self.told(&tx).await, self.carried(beef).await);
                format!("SIGNED BYTES of {tx}, a BEEF of {carried}")
            }
            (None, None) => "no bytes".to_string(),
            _ => unreachable!("the bytes and their BEEF go together"),
        };
        let sent = Self::sent(&made.send_with_results);
        if !sent.is_empty() {
            answer.push_str(&format!(", sendWith {sent}"));
        }
        Made {
            answer,
            txid: made.txid.map(|txid| txid.to_string()),
            reference: None,
        }
    }

    /// Signs a template, the caller's own input 0 with `script` where given.
    pub async fn sign(
        &self,
        made: &Made,
        no_send: Option<bool>,
        delayed: Option<bool>,
        script: Option<Vec<u8>>,
    ) -> String {
        let Some(reference) = made.reference.clone() else {
            return "nothing to sign".to_string();
        };
        let spend = script.map(|unlocking_script| SignActionSpend {
            unlocking_script,
            sequence_number: None,
        });
        let args = SignActionArgs {
            spends: spend.into_iter().map(|spend| (0, spend)).collect(),
            reference,
            options: Some(SignActionOptions {
                accept_delayed_broadcast: delayed,
                return_txid_only: None,
                no_send,
                send_with: None,
            }),
        };
        match self.w.sign_action(args, APP).await {
            Ok(signed) => {
                let carried = self.carried(&signed.tx.unwrap()).await;
                let bytes = format!("SIGNED BYTES, a BEEF of {carried}");
                let sent = Self::sent(&signed.send_with_results);
                match sent.is_empty() {
                    true => bytes,
                    false => format!("{bytes}, sendWith {sent}"),
                }
            }
            Err(e) => self.error(e).await,
        }
    }

    /// A later call that names `made` in `sendWith` and makes nothing itself.
    pub async fn send_with(&self, made: &Made, delayed: bool) -> String {
        let Some(txid) = &made.txid else {
            return "nothing to send".to_string();
        };
        let mut args = args(SMALL, false, true, delayed);
        args.outputs = None;
        let options = args.options.as_mut().unwrap();
        options.send_with = Some(vec![Txid::from_hex(txid).unwrap()]);
        self.create(args).await.answer
    }

    /// A new action of 1,000 that names `made` in its own `sendWith`.
    pub async fn beside(&self, made: &Made, delayed: bool) -> String {
        let mut args = args(SMALL, false, true, delayed);
        let txid = Txid::from_hex(made.txid.as_ref().unwrap()).unwrap();
        args.options.as_mut().unwrap().send_with = Some(vec![txid]);
        self.create(args).await.answer
    }

    /// Whether each post since the last time the calls were asked for was too
    /// short to carry P: shorter than the bytes of `whole` and P's.
    pub async fn posted_without_p(&self, whole: &[i64]) -> Vec<bool> {
        let whole = serde_json::to_string(&[whole, &[2]].concat()).unwrap();
        let sum = "SELECT SUM(length(raw_tx)) FROM transactions \
                   WHERE transaction_id IN (SELECT value FROM json_each(?))";
        let sum = sqlx::query_scalar(sum).bind(whole);
        let with_p: i64 = sum.fetch_one(self.store.pool()).await.unwrap();
        let calls = self.w.services().call_history();
        let posts = calls.iter().filter(|call| call.method == "post_beef");
        let length = |arg: &String| arg.strip_prefix("beef_len=")?.parse::<i64>().ok();
        let lengths = posts.map(|call| call.args.iter().find_map(length).unwrap());
        lengths.map(|length| length < with_p).collect()
    }

    pub async fn abort(&self, reference: &str) -> String {
        let reference = reference.to_string();
        match self
            .w
            .abort_action(AbortActionArgs { reference }, APP)
            .await
        {
            Ok(_) => "granted".to_string(),
            Err(e) => self.error(e).await,
        }
    }

    /// The abort of the newest action.
    pub async fn abort_last(&self) -> String {
        let last = "SELECT reference FROM transactions WHERE transaction_id > ? \
                    ORDER BY transaction_id DESC LIMIT 1";
        let last: Option<String> = sqlx::query_scalar(last)
            .bind(self.made)
            .fetch_optional(self.store.pool())
            .await
            .unwrap();
        match last {
            Some(reference) => self.abort(&reference).await,
            None => "nothing to abort".to_string(),
        }
    }

    /// Each action of this version: its word, its request's, and the coins it
    /// holds, each by its maker's name and its output.
    pub async fn stands(&self) -> String {
        let made = self.made;
        let d = if made == 5 { "WHEN 5 THEN 'D' " } else { "" };
        let names = format!(
            "CASE maker.transaction_id WHEN 1 THEN 'FUND' WHEN 2 THEN 'P' WHEN 3 THEN 'C' \
                     WHEN 4 THEN 'G' {d}ELSE 'T' || (maker.transaction_id - {made}) END"
        );
        let sql = format!(
            "SELECT 'T' || (t.transaction_id - {made}) || ' ' || t.status || '/' || \
             COALESCE((SELECT r.status FROM proven_tx_reqs r WHERE r.txid = t.txid), 'none') \
             || ' holds ' || COALESCE((SELECT group_concat(coin, ' ') FROM \
               (SELECT {names} || '.' || o.vout AS coin FROM outputs o \
                JOIN transactions maker ON maker.transaction_id = o.transaction_id \
                WHERE o.spent_by = t.transaction_id ORDER BY o.output_id)), 'nothing') \
             FROM transactions t WHERE t.transaction_id > {made} ORDER BY t.transaction_id"
        );
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(self.store.pool())
            .await
            .unwrap();
        match rows.is_empty() {
            true => "no action".to_string(),
            false => rows.join("; "),
        }
    }

    /// Every call made of the services since the last time this was asked, by
    /// its name, how often.
    pub fn calls(&self) -> String {
        let mut calls: BTreeMap<String, usize> = BTreeMap::new();
        for call in self.w.services().call_history() {
            *calls.entry(call.method).or_default() += 1;
        }
        self.w.services().reset_history();
        let calls: Vec<String> = calls
            .iter()
            .map(|(name, n)| format!("{name} {n}"))
            .collect();
        match calls.is_empty() {
            true => "no call".to_string(),
            false => calls.join(", "),
        }
    }

    /// The answer, the store and the calls, as one row.
    pub async fn row(&self, road: &str, answer: &str) -> String {
        format!(
            "{road}: {answer} | {} | {}",
            self.stands().await,
            self.calls()
        )
    }

    /// A send pass, an hour on.
    pub async fn send_pass(&self) -> String {
        pass(&self.store, 60).await;
        match self.store.send_waiting_transactions(Duration::ZERO).await {
            Ok(None) => "nothing due".to_string(),
            Ok(Some(done)) => {
                let results = done.send_with_results.into_iter().flatten();
                let words: Vec<String> = results.map(|r| r.status).collect();
                format!("sent [{}]", words.join(","))
            }
            Err(e) => self.told(&e.to_string()).await,
        }
    }

    /// The status review the monitor runs.
    pub async fn review(&self) -> String {
        match MonitorStorage::review_status(&self.store).await {
            Ok(_) => "reviewed".to_string(),
            Err(e) => self.told(&e.to_string()).await,
        }
    }

    /// The monitor's age-out of what is not signed or not processed, a day on.
    pub async fn age_out(&self) -> String {
        pass(&self.store, 24 * 60).await;
        match self.store.abort_abandoned(Duration::from_secs(3_600)).await {
            Ok(_) => "aged out".to_string(),
            Err(e) => self.told(&e.to_string()).await,
        }
    }

    /// The kept coin, its row's own script and derivation read, as an input
    /// the caller names; signed `NONE|ANYONECANPAY`, which commits to it alone.
    pub async fn kept(&self, signed: bool) -> (CreateActionInput, Vec<u8>) {
        type Row = (String, u32, i64, Vec<u8>, String, String);
        let (txid, vout, satoshis, lock, prefix, suffix): Row = sqlx::query_as(
            "SELECT txid, vout, satoshis, locking_script, derivation_prefix, derivation_suffix \
             FROM outputs WHERE output_id = ?",
        )
        .bind(self.last[0])
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        let protocol = Protocol::new(SecurityLevel::Counterparty, "3241645161d8");
        let key = KeyDeriver::new(Some(root()));
        let key = key.derive_private_key(
            &protocol,
            &format!("{prefix} {suffix}"),
            &Counterparty::Self_,
        );
        let txid = Txid::from_hex(&txid).unwrap();
        let mut draft = Transaction::new();
        let input = TransactionInput::new(txid, vout);
        draft.inputs_mut().push(input);
        let raw = draft.to_binary();
        let lock = Script::from_binary(&lock).unwrap();
        let context = SigningContext::new(&raw, 0, satoshis.unsigned_abs(), &lock);
        let unlock = P2PKH::unlock(&key.unwrap(), SignOutputs::None, true);
        let script = unlock.sign(&context).unwrap().to_binary();
        let input = CreateActionInput {
            outpoint: Outpoint::new(txid, vout),
            input_description: "a coin kept".into(),
            unlocking_script: signed.then(|| script.clone()),
            unlocking_script_length: (!signed).then_some(108),
            sequence_number: None,
        };
        (input, script)
    }

    /// The payment of 7,700 that the kept coin, 7,831, covers whole.
    pub async fn naming_the_kept(
        &self,
        no_send: bool,
        signed: bool,
        delayed: bool,
    ) -> (Made, Vec<u8>) {
        let (input, script) = self.kept(signed).await;
        let mut args = args(7_700, no_send, true, delayed);
        args.inputs = Some(vec![input]);
        args.input_beef.clone_from(&self.bundle);
        let by_txid = |bytes: &Vec<u8>| {
            let beef = Beef::from_binary(bytes).unwrap();
            beef.txs().iter().any(|tx| tx.is_txid_only())
        };
        let known = self.bundle.as_ref().is_some_and(by_txid);
        args.options.as_mut().unwrap().trust_self = known.then_some(TrustSelf::Known);
        (self.create(args).await, script)
    }

    /// The bundle of C as its maker carried it: FUND proven, P and C with no
    /// proof.
    pub async fn unproven_bundle(&self) -> Vec<u8> {
        let mut beef = Beef::new();
        let path: Vec<u8> = sqlx::query_scalar(
            "SELECT merkle_path FROM proven_txs p JOIN transactions t ON t.txid = p.txid \
             WHERE t.transaction_id = 1",
        )
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        let path = beef.merge_bump(MerklePath::from_binary(&path).unwrap());
        for (id, path) in [(1, Some(path)), (2, None), (3, None)] {
            let raw = "SELECT raw_tx FROM transactions WHERE transaction_id = ?";
            let raw = sqlx::query_scalar(raw).bind(id);
            let raw: Vec<u8> = raw.fetch_one(self.store.pool()).await.unwrap();
            beef.merge_raw_tx(raw, path).unwrap();
        }
        beef.to_binary().unwrap()
    }

    /// The bundle of C whose caller knows that the store holds P: P by its
    /// txid alone.
    pub async fn bundle_naming_p(&self) -> Vec<u8> {
        let txid = "SELECT txid FROM transactions WHERE transaction_id = 2";
        let txid: String = sqlx::query_scalar(txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let raw = "SELECT raw_tx FROM transactions WHERE transaction_id = 3";
        let raw: Vec<u8> = sqlx::query_scalar(raw)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let mut beef = Beef::new();
        beef.merge_txid_only(Txid::from_hex(&txid).unwrap());
        beef.merge_raw_tx(raw, None).unwrap();
        beef.to_binary().unwrap()
    }

    /// C is mined, its proof this store's own and checked.
    pub async fn c_is_mined(&self) {
        self.is_mined(3).await;
    }

    pub async fn p_is_mined(&self) {
        self.is_mined(2).await;
    }

    async fn is_mined(&self, id: u32) {
        let txid = "SELECT txid FROM transactions WHERE transaction_id = ?";
        let txid = sqlx::query_scalar(txid).bind(id);
        let txid: String = txid.fetch_one(self.store.pool()).await.unwrap();
        mined_at(&self.store, &txid, HEIGHT + id).await;
    }

    /// ONE ROAD WHOLE: the action of `satoshis`, what follows it on that road,
    /// the abort of what it left and the next `noSend` action of 1,000; a row
    /// each.
    pub async fn road(&self, road: &str, satoshis: u64) -> Vec<String> {
        let made = match road {
            "noSend" | "noSend, sendWith" | "noSend, sendWith later" => {
                self.create(args(satoshis, true, true, false)).await
            }
            "unsigned noSend" => self.create(args(satoshis, true, false, false)).await,
            "unsigned" => self.create(args(satoshis, false, false, false)).await,
            "default" => self.create(plain(satoshis)).await,
            "delayed" => self.create(args(satoshis, false, true, true)).await,
            "must spend noSend" | "must spend" => {
                let args = args(satoshis, road.ends_with("noSend"), true, false);
                {
                    let [kept, of] = self.last;
                    self.offering(args, &[kept, of, OF_G], &[of]).await
                }
            }
            _ => unreachable!("{road}"),
        };
        let mut rows = vec![self.row(road, &made.answer).await];
        match road {
            "noSend, sendWith" => {
                let sent = self.send_with(&made, false).await;
                rows.push(self.row("- sendWith", &sent).await);
            }
            "noSend, sendWith later" => {
                let sent = self.send_with(&made, true).await;
                rows.push(self.row("- sendWith", &sent).await);
            }
            "unsigned" | "unsigned noSend" => {
                let no_send = (road == "unsigned noSend").then_some(true);
                let signed = self.sign(&made, no_send, None, None).await;
                rows.push(self.row("- sign", &signed).await);
            }
            _ => {}
        }
        if ["noSend", "noSend, sendWith later", "delayed"].contains(&road) {
            self.passes(&mut rows).await;
        }
        let ended = self.abort_last().await;
        rows.push(self.row("- abort", &ended).await);
        let next = self.create(args(SMALL, true, true, false)).await.answer;
        rows.push(self.row("- next", &next).await);
        rows
    }

    /// What the monitor runs: two send passes, the status review, the age-out.
    async fn passes(&self, rows: &mut Vec<String>) {
        for _ in 0..2 {
            let sent = self.send_pass().await;
            rows.push(self.row("- send pass", &sent).await);
        }
        let reviewed = self.review().await;
        rows.push(self.row("- review", &reviewed).await);
        let aged = self.age_out().await;
        rows.push(self.row("- age-out", &aged).await);
    }

    /// ONE ROAD OF THE KEPT COIN, named in `inputs`, whole.
    pub async fn kept_road(&self, road: &str) -> Vec<String> {
        let signed = !road.contains("unsigned");
        let (no_send, delayed) = (road.contains("noSend"), road.contains("delayed"));
        let (made, script) = self.naming_the_kept(no_send, signed, delayed).await;
        let mut rows = vec![self.row(road, &made.answer).await];
        if !signed {
            let signed = self.sign(&made, None, None, Some(script)).await;
            rows.push(self.row("- sign", &signed).await);
        }
        if no_send && signed {
            let sent = self.send_with(&made, true).await;
            rows.push(self.row("- sendWith", &sent).await);
        }
        if signed && (no_send || delayed) {
            self.passes(&mut rows).await;
        }
        let ended = self.abort_last().await;
        rows.push(self.row("- abort", &ended).await);
        rows
    }
}

/// The store with an action over C, made with these three words while P stood,
/// which holds C's change and G; then P reads `failed` and `sql` is run over
/// it. A signed one is met by the next opening, as an earlier version left it;
/// a template by the process that made it, which alone can sign it.
pub async fn left(sql: &str, no_send: bool, sign: bool, delayed: bool) -> (File, Run, Made) {
    left_holding(&[KEPT, OF_C, OF_G], sql, no_send, sign, delayed).await
}

/// [`left`], the action made of `coins` and no other.
pub async fn left_holding(
    coins: &[i64],
    sql: &str,
    no_send: bool,
    sign: bool,
    delayed: bool,
) -> (File, Run, Made) {
    let (file, run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    let args = args(SMALL, no_send, sign, delayed);
    let made = run.offering(args, coins, &[]).await;
    let failed = "UPDATE transactions SET status = 'failed' WHERE transaction_id = 2;";
    write_in(&file, &format!("{failed}{sql}")).await;
    if !sign {
        return (file, run, made);
    }
    close(run.store).await;
    let run = Run::over(file.opened().await).await;
    (file, run, made)
}

/// The store with no record and `sql` run over it, opened again.
pub async fn scene(sql: &str) -> (File, Run) {
    let file = File::left_as(PROVEN).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    close(store).await;
    write_in(&file, sql).await;
    let run = Run::over(file.opened().await).await;
    (file, run)
}

pub async fn write_in(file: &File, sql: &str) {
    let mut raw = file.raw().await;
    let sql = sqlx::AssertSqlSafe(sql.to_string());
    sqlx::raw_sql(sql).execute(&mut raw).await.unwrap();
    raw.close().await.unwrap();
}

pub fn same(rows: &[String], review: &str, expected: &str) {
    let expected = expected
        .replace("{review}", review)
        .replace("{ended}", ENDED)
        .replace("{taken}", TAKEN);
    let expected: Vec<&str> = expected.trim().lines().map(str::trim).collect();
    for (at, row) in rows.iter().enumerate() {
        assert_eq!(row, expected.get(at).unwrap_or(&""), "row {at}");
    }
    assert_eq!(rows.len(), expected.len());
}

/// `sql` with P's txid for `{P}` and C's for `{C}`.
pub fn of(sql: &str) -> String {
    let txid = |id| format!("(SELECT txid FROM transactions WHERE transaction_id = {id})");
    sql.replace("{P}", &txid(2)).replace("{C}", &txid(3))
}

/// The chain of three while P stands: D, posted, spends both of C's coins, and
/// what an action would spend is D's change.
pub async fn three_standing() -> (File, Run) {
    let (file, mut run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    let args = args(SMALL, false, true, false);
    let d = run.offering(args, &[KEPT, OF_C], &[KEPT, OF_C]).await;
    assert!(d.txid.is_some(), "{}", d.answer);
    run.made = 5;
    run.last = [10, 11];
    run.calls();
    (file, run)
}

/// The chain of three where P reads `failed`, no record is there and `sql` is
/// run over the store, opened again.
pub async fn scene_of_three(sql: &str) -> (File, Run) {
    let (file, standing) = three_standing().await;
    let (made, last) = (standing.made, standing.last);
    close(standing.store).await;
    let failed = "UPDATE transactions SET status = 'failed' WHERE transaction_id = 2; \
                  DELETE FROM monitor_events WHERE event = 'inputHeldByAnother';";
    write_in(&file, &format!("{failed}{sql}")).await;
    let mut run = Run::over(file.opened().await).await;
    (run.made, run.last) = (made, last);
    (file, run)
}
