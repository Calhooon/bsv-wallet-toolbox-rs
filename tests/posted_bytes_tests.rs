//! WHAT LEAVES WHERE A STORED ROW HOLDS OTHER BYTES THAN ITS TXID'S (#977).
//!
//! P is a payment of the wallet's. Its bytes stand in two rows, its request's
//! and its action's. A test puts something else in one of them or in both, and
//! sends P by each road that posts: what the broadcaster was handed and for
//! which txid, what the store then holds of P, what its person reads and what
//! an abort answers are recorded in `vectors/stored_bytes.txt`.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/kept_net.rs"]
mod kept_net;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/recorded.rs"]
mod recorded;
#[path = "common/standing.rs"]
mod standing;

use std::collections::HashMap;
use std::fmt::Write;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::storage::AuthId;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, Wallet, WalletServices, WalletStorageProvider,
    WalletStorageReader, WalletStorageWriter,
};
use kept_net::Net;
use recorded::recorded;
use standing::{each_mined, fund, mined_at, open, payment_of, APP, HEIGHT, SUFFIXES};

/// What one row holds.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Holds {
    Own,
    /// A transaction that spends the coin P spends, and is not P.
    Anothers,
    /// Bytes that are no transaction.
    NotOne,
    /// An empty copy in the request's row, none in the action's.
    None,
}
use Holds::{Anothers, NotOne, Own};

/// The request's row, then the action's.
type Rows = (Holds, Holds);

/// Another's bytes in one row or in both.
const WRONG: [Rows; 4] = [
    (Own, Own),
    (Anothers, Own),
    (Own, Anothers),
    (Anothers, Anothers),
];

/// None in one row; none in both; and in both what is no transaction.
const MISSING: [Rows; 6] = [
    (Holds::None, Own),
    (Own, Holds::None),
    (Holds::None, Anothers),
    (Anothers, Holds::None),
    (Holds::None, Holds::None),
    (NotOne, NotOne),
];

/// A road by which P's bytes reach a broadcaster.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Road {
    /// The send-waiting pass, of a payment that waits.
    SendPass,
    /// `sendWith` with nothing beside it, posted within the call.
    SendWithAlone,
    /// The same with `acceptDelayedBroadcast`, and the pass after it.
    SendWithAloneDelayed,
    /// `sendWith` of a `createAction` that builds an action.
    BesideNew,
    /// The same with `acceptDelayedBroadcast`, and the pass after it.
    BesideNewDelayed,
    /// `sendWith` of a `signAction`.
    BesideSigned,
    /// The proof pass, of a payment no source holds any more.
    OfferedAgain,
    /// The announce of a payment whose proof was lost.
    Announced,
    /// A host's own post of the bundle it made of the request's row.
    Host,
}

struct World {
    store: StorageSqlx,
    w: Wallet<StorageSqlx, Net>,
    auth: AuthId,
    p: String,
    anothers: Vec<u8>,
    /// Txids by the names the record uses.
    names: HashMap<String, String>,
}

fn sending(txid: &str, delayed: bool) -> CreateActionOptions {
    CreateActionOptions {
        send_with: Some(vec![txid.parse().unwrap()]),
        accept_delayed_broadcast: Some(delayed),
        ..Default::default()
    }
}

impl World {
    /// A wallet of two mined coins and the payment P of one of them, as `road`
    /// finds it.
    async fn new(road: Road) -> Self {
        let root = PrivateKey::random();
        let (store, funder) = open(&root, "1").await;
        let mut coins = vec![fund(&root, &funder, SUFFIXES[0]).await];
        each_mined(&store, &coins).await;
        let identity = root.public_key().to_hex();
        let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
        let services = Net::default();
        let w = Wallet::new(Some(root.clone()), store.clone(), services)
            .await
            .unwrap();
        let mut args = payment_of(1000, true, true);
        if let Some(options) = &mut args.options {
            let kept = !matches!(road, Road::SendPass | Road::OfferedAgain | Road::Announced);
            options.no_send = Some(kept);
            options.accept_delayed_broadcast = Some(kept || road == Road::SendPass);
        }
        let paid = w.create_action(args, APP).await.unwrap();
        let p = paid.txid.unwrap().to_string();
        // What pays for an action beside P.
        let other = fund(&root, &funder, SUFFIXES[1]).await;
        mined_at(&store, &other, HEIGHT + 2).await;
        coins.push(other);
        let raw = raw_of(&store, "transactions", &p).await.unwrap();
        let spent = Transaction::from_binary(&raw).unwrap().inputs()[0]
            .get_source_txid()
            .unwrap()
            .to_string();
        let anothers = common::competitor_of(&spent, 0);
        let mut names = HashMap::from([
            (p.clone(), "P".to_string()),
            (anothers.id(), "ANOTHER".to_string()),
        ]);
        for coin in coins {
            let name = if coin == spent { "coin" } else { "other coin" };
            names.insert(coin, name.to_string());
        }
        w.services().take_posted();
        Self {
            store,
            w,
            auth: AuthId::with_user_id(&identity, user.user_id),
            p,
            anothers: anothers.to_binary(),
            names,
        }
    }

    async fn plant(&self, (request, action): Rows) {
        let bytes = |holds| match holds {
            Own => None,
            Anothers => Some(Some(self.anothers.clone())),
            NotOne => Some(Some(vec![1, 2, 3])),
            Holds::None => Some(None),
        };
        let statements = [
            (
                "UPDATE proven_tx_reqs SET raw_tx = COALESCE(?1, x'') WHERE txid = ?2",
                bytes(request),
            ),
            (
                "UPDATE transactions SET raw_tx = ?1 WHERE txid = ?2",
                bytes(action),
            ),
        ];
        for (statement, raw) in statements {
            if let Some(raw) = raw {
                let write = sqlx::query(statement).bind(raw).bind(&self.p);
                write.execute(self.store.writer()).await.unwrap();
            }
        }
    }

    fn name(&self, txid: &str) -> String {
        let name = self.names.get(txid).cloned();
        name.unwrap_or_else(|| "the new action".to_string())
    }

    fn named(&self, mut text: String) -> String {
        for (txid, name) in &self.names {
            text = text.replace(txid, name);
        }
        text
    }

    /// Each entry of the call's answer about P.
    fn entries(&self, sent: Option<Vec<SendWithResult>>) -> String {
        let of_p = sent.unwrap_or_default().into_iter();
        let of_p = of_p.filter(|entry| entry.txid == self.p);
        let of_p: Vec<String> = of_p.map(|entry| format!("{:?}", entry.status)).collect();
        of_p.join(", ")
    }

    /// P by `road`: what the road answers.
    async fn go(&self, road: Road) -> String {
        let answer = match road {
            Road::SendPass => return self.pass().await,
            Road::SendWithAlone | Road::SendWithAloneDelayed => {
                let mut args = payment_of(1000, false, true);
                args.outputs = None;
                args.labels = None;
                args.options = Some(sending(&self.p, road == Road::SendWithAloneDelayed));
                let answer = self.w.create_action(args, APP).await;
                answer.map(|made| self.entries(made.send_with_results))
            }
            Road::BesideNew | Road::BesideNewDelayed => {
                let mut args = payment_of(700, false, true);
                args.options = Some(sending(&self.p, road == Road::BesideNewDelayed));
                let answer = self.w.create_action(args, APP).await;
                answer.map(|made| self.entries(made.send_with_results))
            }
            Road::BesideSigned => {
                let made = self.w.create_action(payment_of(700, false, false), APP);
                let made = made.await.unwrap().signable_transaction.unwrap();
                let args = SignActionArgs {
                    spends: HashMap::new(),
                    reference: to_base64(&made.reference),
                    options: Some(SignActionOptions {
                        send_with: Some(vec![self.p.parse().unwrap()]),
                        accept_delayed_broadcast: Some(false),
                        ..Default::default()
                    }),
                };
                let answer = self.w.sign_action(args, APP).await;
                answer.map(|made| self.entries(made.send_with_results))
            }
            Road::OfferedAgain => {
                let then = chrono::Utc::now() - chrono::Duration::days(2);
                offer_clock::last_post_at(&self.store, &self.p, then).await;
                let pass = self.store.synchronize_transaction_statuses().await;
                return self.named(pass.map_or_else(|e| e.to_string(), |_| "ran".to_string()));
            }
            Road::Announced => {
                let word = self.store.announce_lost_proof(&self.p).await;
                return self.named(word.map_or_else(|e| e.to_string(), |word| format!("{word:?}")));
            }
            Road::Host => return self.host().await,
        };
        self.named(answer.unwrap_or_else(|e| e.to_string()))
    }

    /// The send-waiting pass, an hour later.
    async fn pass(&self) -> String {
        standing::pass(&self.store, 60).await;
        let pass = self.store.send_waiting_transactions(Duration::ZERO).await;
        let sent = pass.unwrap().and_then(|pass| pass.send_with_results);
        let of_p = sent.into_iter().flatten().filter(|e| e.txid == self.p);
        let of_p: Vec<String> = of_p.map(|entry| entry.status).collect();
        of_p.join(", ")
    }

    /// A host that reads P's request, builds the bundle and posts it itself.
    async fn host(&self) -> String {
        let read = "SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?";
        let read = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>(read).bind(&self.p);
        let (raw, input) = read.fetch_one(self.store.pool()).await.unwrap();
        let mut bundle = Beef::from_binary(&input).unwrap();
        if let Err(e) = bundle.merge_raw_tx(raw, None) {
            return format!("no bundle: {e}");
        }
        let (bundle, named) = (bundle.to_binary().unwrap(), [self.p.clone()]);
        let post = match self.store.host_post(&bundle, &named).await {
            Ok(post) => post,
            Err(e) => return self.named(e.to_string()),
        };
        let words = self.w.services().post_beef(&bundle, &named).await.unwrap();
        self.named(match post.report(&words).await {
            Ok(()) => "reported".to_string(),
            Err(e) => e.to_string(),
        })
    }

    /// P's request's bytes beside what they are built on, as a host posts them.
    async fn bundle_of_p(&self) -> Vec<u8> {
        let read = "SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?";
        let read = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>(read).bind(&self.p);
        let (raw, input) = read.fetch_one(self.store.pool()).await.unwrap();
        let mut bundle = Beef::from_binary(&input).unwrap();
        bundle.merge_raw_tx(raw, None).unwrap();
        bundle.to_binary().unwrap()
    }

    /// What was posted since the last look: the transactions each bundle
    /// carries whole, and those it was posted for.
    fn left(&self) -> String {
        let mut left = Vec::new();
        for (bundle, named) in self.w.services().take_posted() {
            let bundle = Beef::from_binary(&bundle).unwrap();
            let whole = bundle.txs().iter().filter(|tx| !tx.is_txid_only());
            let mut whole: Vec<String> =
                whole.map(|tx| self.name(&tx.txid().to_string())).collect();
            whole.sort();
            let mut named: Vec<String> = named.iter().map(|txid| self.name(txid)).collect();
            named.sort();
            left.push(format!("{} for {}", whole.join("+"), named.join("+")));
        }
        if left.is_empty() {
            return "NOTHING".to_string();
        }
        left.join("; ")
    }

    /// What a row holds, by name.
    async fn row(&self, table: &str) -> &'static str {
        match raw_of(&self.store, table, &self.p).await {
            None => "none",
            Some(raw) if raw.is_empty() => "empty",
            Some(raw) if raw == self.anothers => "another's",
            Some(raw) if Transaction::from_binary(&raw).is_ok_and(|tx| tx.id() == self.p) => "own",
            Some(_) => "not one",
        }
    }

    /// What the start of a post writes, as the store holds it of P: whether a
    /// post has started and none alone has reported since (the mark `dirty`),
    /// how many notes say its bytes were handed over, and whether a start was
    /// written since `asked`.
    async fn started(&self, asked: chrono::DateTime<chrono::Utc>) -> String {
        let record = self.store.post_record(&self.auth, &self.p).await.unwrap();
        let read = "SELECT history FROM proven_tx_reqs WHERE txid = ?";
        let read = sqlx::query_scalar::<_, String>(read).bind(&self.p);
        let history = read.fetch_one(self.store.pool()).await.unwrap();
        let history: serde_json::Value = serde_json::from_str(&history).unwrap();
        let notes = history["notes"].as_array().into_iter().flatten();
        let notes = notes.filter(|note| note["what"] == "submissionStarted");
        format!(
            "a start {}, unreported {}, notes of a start {}",
            if record.last_started_at.is_some_and(|at| at >= asked) {
                "written"
            } else {
                "not written"
            },
            record.unreported,
            notes.count()
        )
    }

    /// What the store says of P, asked for at `asked`.
    async fn stands(&self, asked: chrono::DateTime<chrono::Utc>) -> String {
        let (store, p) = (&self.store, &self.p);
        let request = standing::request(store, p).await.unwrap();
        let mut said = format!(
            "P {}, its request {request}",
            standing::word(store, p).await
        );
        let record = store.post_record(&self.auth, p).await.unwrap();
        let mut answers: Vec<String> = Vec::new();
        for answer in record.answers {
            answers.push(format!("{} {:?}", answer.broadcaster, answer.answer));
        }
        let left = if record.written_as_leaving {
            "written as leaving"
        } else {
            "not written as leaving"
        };
        write!(said, "; {left}, answers [{}]", answers.join(", ")).unwrap();
        write!(said, "; {}", self.started(asked).await).unwrap();
        let seen = "SELECT txid, provider, status FROM broadcast_seen ORDER BY provider, status";
        let seen: Vec<(String, String, String)> =
            sqlx::query_as(seen).fetch_all(store.pool()).await.unwrap();
        let of = |name: &str| {
            let of = seen.iter().filter(|(txid, ..)| self.name(txid) == name);
            let of: Vec<String> = of.map(|(_, by, word)| format!("{by} {word}")).collect();
            of.join(", ")
        };
        write!(
            said,
            "; heard of P [{}], of ANOTHER [{}]",
            of("P"),
            of("ANOTHER")
        )
        .unwrap();
        write!(said, "; {}", self.money().await).unwrap();
        let rows = (
            self.row("proven_tx_reqs").await,
            self.row("transactions").await,
        );
        write!(said, "; the rows hold {}, {}", rows.0, rows.1).unwrap();
        let person = store.sent_standing(&self.auth, p).await.unwrap().unwrap();
        let person = format!(
            "{:?}, may {:?}, because {:?}",
            person.state, person.may, person.because
        );
        write!(said, "; its person reads {}", without_time(&person)).unwrap();
        self.named(said)
    }

    /// The coin P spends, and P's change.
    async fn money(&self) -> String {
        let coin = self
            .names
            .iter()
            .find(|(_, name)| *name == "coin")
            .unwrap()
            .0;
        let coin = match standing::coin(&self.store, coin).await {
            (true, None) => "free".to_string(),
            (true, Some(by)) => format!("free and spent by {}", self.name(&by)),
            (false, Some(by)) => format!("spent by {}", self.name(&by)),
            (false, None) => "closed".to_string(),
        };
        let change = "SELECT COUNT(*) FROM outputs WHERE txid = ? AND change = 1 AND spendable = 1";
        let change = sqlx::query_scalar::<_, i64>(change).bind(&self.p);
        let change = change.fetch_one(self.store.pool()).await.unwrap();
        format!("coin {coin}, {change} change open")
    }

    /// P aborted by its person.
    async fn aborted(&self) -> String {
        let reference = self.p.clone();
        let answer = self
            .w
            .abort_action(AbortActionArgs { reference }, APP)
            .await;
        let answer = answer.map_or_else(|e| e.to_string(), |_| "done".to_string());
        format!("{}; {}", self.named(answer), self.money().await)
    }
}

/// `text` without the times in it.
fn without_time(text: &str) -> String {
    let (mut kept, mut rest) = (String::new(), text);
    while let Some(at) = rest.find("at: Some(") {
        kept.push_str(&rest[..at]);
        kept.push_str("at: then");
        let end = rest[at..].find(')').unwrap() + at + 1;
        rest = &rest[end..];
    }
    kept + rest
}

async fn raw_of(store: &StorageSqlx, table: &str, txid: &str) -> Option<Vec<u8>> {
    let read = format!("SELECT raw_tx FROM {table} WHERE txid = ?");
    let read = sqlx::query_scalar::<_, Option<Vec<u8>>>(sqlx::AssertSqlSafe(read)).bind(txid);
    let row = read.fetch_optional(store.pool()).await.unwrap();
    row.flatten()
}

/// P by `road` over each of `rows`, as recorded under `test`.
async fn table(test: &str, road: Road, rows: &[Rows]) {
    let mut said = String::new();
    for (request, action) in rows {
        let world = World::new(road).await;
        world.plant((*request, *action)).await;
        let asked = chrono::Utc::now();
        let answer = world.go(road).await;
        let left = world.left();
        writeln!(
            said,
            "THE REQUEST {request:?}, THE ACTION {action:?}: answers [{answer}]"
        )
        .unwrap();
        writeln!(said, "  left: {left}").unwrap();
        writeln!(said, "  then: {}", world.stands(asked).await).unwrap();
        if matches!(road, Road::SendWithAloneDelayed | Road::BesideNewDelayed) {
            let asked = chrono::Utc::now();
            let pass = world.pass().await;
            let left = world.left();
            writeln!(said, "  the pass answers [{pass}], left: {left}").unwrap();
            writeln!(said, "  then: {}", world.stands(asked).await).unwrap();
        }
        writeln!(said, "  aborted: {}", world.aborted().await).unwrap();
    }
    recorded(test, &said);
}

/// P and Q, two payments of the wallet's that wait for a `sendWith`, named in
/// one with nothing beside them, P's rows as given.
#[tokio::test]
async fn two_sent_together_one_with_anothers_bytes() {
    let mut said = String::new();
    for (delayed, rows) in [
        (false, (Anothers, Own)),
        (false, (Anothers, Anothers)),
        (true, (Anothers, Own)),
        (true, (Anothers, Anothers)),
    ] {
        let mut world = World::new(Road::SendWithAlone).await;
        let mut args = payment_of(1000, true, true);
        args.options.as_mut().unwrap().no_send = Some(true);
        let q = world.w.create_action(args, APP).await.unwrap();
        let q = q.txid.unwrap().to_string();
        world.names.insert(q.clone(), "Q".to_string());
        world.plant(rows).await;
        let mut args = payment_of(1000, false, true);
        (args.outputs, args.labels) = (None, None);
        let mut options = sending(&world.p, delayed);
        options.send_with.as_mut().unwrap().push(q.parse().unwrap());
        args.options = Some(options);
        let answer = match world.w.create_action(args, APP).await {
            Ok(made) => {
                let entries = made.send_with_results.unwrap_or_default().into_iter();
                let entries = entries.map(|e| format!("{} {:?}", e.txid, e.status));
                entries.collect::<Vec<_>>().join(", ")
            }
            Err(e) => e.to_string(),
        };
        let answer = world.named(answer);
        writeln!(
            said,
            "delayed {delayed}, P's rows {rows:?}: answers [{answer}]"
        )
        .unwrap();
        writeln!(said, "  left: {}", world.left()).unwrap();
        for txid in [&world.p, &q] {
            let (word, request) = (
                standing::word(&world.store, txid).await,
                standing::request(&world.store, txid).await.unwrap(),
            );
            let name = world.name(txid);
            writeln!(said, "  {name}: {word}, its request {request}").unwrap();
        }
        if delayed {
            world.pass().await;
            writeln!(said, "  after the pass, left: {}", world.left()).unwrap();
        }
    }
    recorded("two sent together one with anothers bytes", &said);
}

/// What the store holds of a transaction X that is not the wallet's.
#[derive(Clone, Copy, Debug, PartialEq)]
enum OfX {
    /// A request alone, as a fetch of an ancestor's bytes leaves one.
    WaitingRequest,
    /// A request alone whose transaction is proven.
    CompletedRequest,
    /// Its proof alone.
    Proof,
    Nothing,
}

/// Every word the store keeps of X.
async fn kept_of(store: &StorageSqlx, x: &str) -> Vec<String> {
    let read = "SELECT 'request ' || status || ' ' || history FROM proven_tx_reqs WHERE txid = ?1 \
         UNION ALL SELECT 'action ' || status FROM transactions WHERE txid = ?1 \
         UNION ALL SELECT 'record ' || posted FROM action_records WHERE txid = ?1 \
         UNION ALL SELECT 'heard ' || provider || status FROM broadcast_seen WHERE txid = ?1";
    let read = sqlx::query_scalar(read).bind(x);
    read.fetch_all(store.pool()).await.unwrap()
}

/// A host's post names X, alone or beside P, in small letters or in capitals,
/// and its bundle carries P whole and X's bytes nowhere: refused where the
/// store holds anything of X, and nothing is written of X or of P; made where
/// it holds nothing, and nothing is written of X.
#[tokio::test]
async fn a_host_names_a_transaction_its_bundle_does_not_carry() {
    for of_x in [
        OfX::WaitingRequest,
        OfX::CompletedRequest,
        OfX::Proof,
        OfX::Nothing,
    ] {
        for (beside_p, capitals) in [(false, false), (true, false), (true, true)] {
            let row = format!("{of_x:?}, beside P {beside_p}, in capitals {capitals}");
            let world = World::new(Road::Host).await;
            let (store, p) = (&world.store, &world.p);
            let bundle = world.bundle_of_p().await;
            let x = Transaction::from_binary(&world.anothers).unwrap().id();
            let statement = match of_x {
                OfX::WaitingRequest => {
                    "INSERT INTO proven_tx_reqs (txid, status, raw_tx, history, notify, created_at, \
                     updated_at) VALUES (?, 'unmined', ?, '{}', '{}', ?3, ?3)"
                }
                OfX::CompletedRequest => {
                    "INSERT INTO proven_tx_reqs (txid, status, raw_tx, history, notify, created_at, \
                     updated_at) VALUES (?, 'completed', ?, '{}', '{}', ?3, ?3)"
                }
                OfX::Proof => {
                    "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
                     merkle_path, raw_tx, created_at, updated_at) \
                     VALUES (?1, 1, 0, '', '', x'', ?2, ?3, ?3)"
                }
                OfX::Nothing => "",
            };
            if of_x != OfX::Nothing {
                let held = sqlx::query(statement).bind(&x).bind(&world.anothers);
                let held = held.bind(chrono::Utc::now());
                held.execute(store.writer()).await.unwrap();
            }
            let before = (kept_of(store, &x).await, kept_of(store, p).await);
            let mut named = vec![if capitals {
                x.to_ascii_uppercase()
            } else {
                x.clone()
            }];
            if beside_p {
                named.insert(0, p.clone());
            }
            match store.host_post(&bundle, &named).await {
                Err(e) => {
                    assert_ne!(of_x, OfX::Nothing, "{row}: {e}");
                    let refusal = format!(
                        "a host's post is made for {x}, whose bytes its bundle does not carry"
                    );
                    assert!(e.to_string().ends_with(&refusal), "{row}: {e}");
                    let after = (kept_of(store, &x).await, kept_of(store, p).await);
                    assert_eq!(after, before, "{row}");
                }
                Ok(post) => {
                    let words = world.w.services().post_beef(&bundle, &named).await.unwrap();
                    post.report(&words).await.unwrap();
                    assert_eq!(kept_of(store, &x).await, before.0, "{row}: written of X");
                    assert_eq!(of_x, OfX::Nothing, "{row}: the post is made");
                    let of_p = store.post_record(&world.auth, p).await.unwrap();
                    assert!(of_p.written_as_leaving, "{row}: P's bytes left");
                    assert_eq!(!of_p.unreported, beside_p, "{row}: a post of P alone");
                }
            }
        }
    }
}

/// A transaction named and not carried, of which the store holds nothing, is
/// not in flight while the post is out: P is, whose bytes leave.
#[tokio::test]
async fn a_transaction_named_and_not_carried_is_not_in_flight() {
    let world = World::new(Road::Host).await;
    let bundle = world.bundle_of_p().await;
    let x = Transaction::from_binary(&world.anothers).unwrap().id();
    let named = [world.p.clone(), x.clone()];
    let post = world.store.host_post(&bundle, &named).await.unwrap();
    // X enters the store as the wallet's while the post is out.
    let enters = "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
         txid, description, created_at, updated_at) VALUES (?, 'nosend', 'x', 1, 0, ?, 'x', ?3, ?3)";
    let enters = sqlx::query(enters).bind(world.auth.user_id).bind(&x);
    let enters = enters.bind(chrono::Utc::now());
    enters.execute(world.store.writer()).await.unwrap();
    let mut out = Vec::new();
    for txid in &named {
        let record = world.store.post_record(&world.auth, txid).await.unwrap();
        out.push((record.in_flight, record.written_as_leaving));
    }
    drop(post);
    assert_eq!(out, [(true, true), (false, false)]);
}

/// The coin's maker, which the store holds, rides in the bundle by its txid
/// alone: the post of P is made and nothing is written of the maker; named, it
/// is refused.
#[tokio::test]
async fn an_ancestor_by_its_txid_alone_is_carried_and_not_named() {
    let world = World::new(Road::Host).await;
    let (store, p) = (&world.store, &world.p);
    let coin = world.names.iter().find(|(_, name)| *name == "coin");
    let coin = coin.unwrap().0.clone();
    let mut bundle = Beef::from_binary(&world.bundle_of_p().await).unwrap();
    bundle.make_txid_only(coin.parse().unwrap());
    let entry = bundle.find_txid(coin.parse().unwrap()).unwrap();
    assert!(entry.is_txid_only());
    let bundle = bundle.to_binary().unwrap();
    let before = kept_of(store, &coin).await;

    let both = [p.clone(), coin.clone()];
    let refused = store.host_post(&bundle, &both).await.unwrap_err();
    let refusal =
        format!("a host's post is made for {coin}, whose bytes its bundle does not carry");
    assert!(refused.to_string().ends_with(&refusal), "{refused}");
    let record = store.post_record(&world.auth, p).await.unwrap();
    assert!(!record.written_as_leaving);

    let named = std::slice::from_ref(p);
    let post = store.host_post(&bundle, named).await.unwrap();
    let words = world.w.services().post_beef(&bundle, named).await.unwrap();
    post.report(&words).await.unwrap();
    let record = store.post_record(&world.auth, p).await.unwrap();
    assert!(record.written_as_leaving && !record.unreported);
    assert_eq!(kept_of(store, &coin).await, before);
}

/// Two tests a road: another's bytes, and none.
macro_rules! roads {
    ($($road:ident: $wrong:ident, $missing:ident;)*) => {$(
        #[tokio::test]
        async fn $wrong() {
            let test = stringify!($wrong).replace('_', " ");
            table(&test, Road::$road, &WRONG).await;
        }
        #[tokio::test]
        async fn $missing() {
            let test = stringify!($missing).replace('_', " ");
            table(&test, Road::$road, &MISSING).await;
        }
    )*};
}

roads! {
    SendPass: posted_by_the_send_pass_with_anothers_bytes, posted_by_the_send_pass_with_none_in_a_row;
    SendWithAlone: posted_by_a_send_with_alone_with_anothers_bytes, posted_by_a_send_with_alone_with_none_in_a_row;
    SendWithAloneDelayed: queued_by_a_send_with_alone_with_anothers_bytes, queued_by_a_send_with_alone_with_none_in_a_row;
    BesideNew: posted_beside_a_new_action_with_anothers_bytes, posted_beside_a_new_action_with_none_in_a_row;
    BesideNewDelayed: queued_beside_a_new_action_with_anothers_bytes, queued_beside_a_new_action_with_none_in_a_row;
    BesideSigned: posted_beside_a_signed_action_with_anothers_bytes, posted_beside_a_signed_action_with_none_in_a_row;
    OfferedAgain: offered_again_with_anothers_bytes, offered_again_with_none_in_a_row;
    Announced: announced_with_anothers_bytes, announced_with_none_in_a_row;
    Host: posted_by_a_host_with_anothers_bytes, posted_by_a_host_with_none_in_a_row;
}
