//! The toolbox's cadences, named in one place: the stranger's-spend check,
//! what is done next about a payment no proof has settled ([`next_act`]) and
//! how long broadcasters that do not answer are left alone
//! ([`send_waiting_reask_minutes`]).
//!
//! Rule 28 (bsv-stack-lean `NORTH-STAR.md`, Rulings, 2026-10-09): a
//! third-party chain explorer is break-glass; the primary truth of the
//! chain is headers plus merkle proofs. Every explorer call is judged by
//! one test, what header, proof or own-index answer we already hold for the
//! question. If none can exist the call stays, named as the irreducible
//! case at the site. And: a routine poll is the smell of a proof or an
//! index we should hold, and the fix is the proof path, never a bigger
//! budget.
//!
//! The owner's ruling on this crate, the same day: a stranger's spend of
//! our output becomes a chain fact only by the spending transaction's
//! merkle proof checked against our headers; the check for a stranger's
//! spend is the irreducible case of Rule 28, run on a cadence the wallet
//! owns and names, until an index of our own watches our outpoints.
//!
//! This module is that name. The question it paces: has someone who is
//! not us spent an output of ours that a failed transaction of ours left
//! locked. Headers and proofs prove inclusion, never that an output is
//! unspent, and our storage knows only our own devices' spends, so the
//! question is asked of explorers ([`WalletServices::is_utxo`]) and a
//! `Spent` answer is taken only with the spender's bytes and its proof.
//!
//! The cadence, whole:
//!
//! - **Which outpoints.** Only the locked inputs of our own failed
//!   transactions (the `locked_input_checks` table). Never the wallet's
//!   whole output set, never a script's history: that would be a scan.
//! - **How often, per outpoint.** [`stranger_spend_recheck_minutes`]: one
//!   minute after the first undecided answer, doubling to
//!   [`STRANGER_SPEND_RECHECK_CAP_MINUTES`], then every cap until it is
//!   decided. A hint (`SpentHint`, `Unknown`) is undecided.
//! - **When it ends.** A proven spend (terminal), an unspent hint (the
//!   input is released), or the source retired as a phantom (dropped).
//! - **How fast, within a pass.** [`STRANGER_SPEND_LOOKUP_PACE`] between
//!   two outpoints, a courtesy to the explorers' public rate. The rate
//!   itself is held where the requests leave (the provider's `RateGate`).
//! - **Who starts a pass.** The `Monitor`'s unfail task, at most twenty
//!   outpoints a pass, the longest due first, and a host that
//!   calls `StorageSqlx::recheck_locked_inputs` itself, with its own limit;
//!   a pass asks only about the rows due by the backoff above, so starting
//!   passes more often asks nothing more.
//!
//! These numbers are not a budget to raise. An outpoint that sits at the
//! cap is the smell the rule names: the fix is an index of our own that is
//! pushed the spend of an outpoint we watch, with its proof. When that
//! index exists this module is deleted.
//!
//! [`WalletServices::is_utxo`]: crate::services::WalletServices::is_utxo

use std::time::Duration;

/// Minutes until the first re-check of an outpoint after an undecided
/// answer.
pub const STRANGER_SPEND_RECHECK_FIRST_MINUTES: i64 = 1;

/// The longest pause between two re-checks of one outpoint (minutes).
pub const STRANGER_SPEND_RECHECK_CAP_MINUTES: i64 = 64;

/// Pause between two outpoints of one pass.
pub const STRANGER_SPEND_LOOKUP_PACE: Duration = Duration::from_millis(700);

/// Minutes until the next re-check after `attempts` undecided ones: 1, 2,
/// 4, 8, 16, 32, then [`STRANGER_SPEND_RECHECK_CAP_MINUTES`].
pub fn stranger_spend_recheck_minutes(attempts: u32) -> i64 {
    (STRANGER_SPEND_RECHECK_FIRST_MINUTES << attempts.saturating_sub(1).min(6))
        .min(STRANGER_SPEND_RECHECK_CAP_MINUTES)
}

/// How many new blocks after a take a payment's status is read at, unless
/// the broadcaster that took it last pushes its word to this host.
pub const OPENING_BLOCKS: u32 = 6;

/// A host's three figures for [`next_act`]. A monitor takes them with
/// `Monitor::with_offer_pace`; the default is an hour, a day, and eight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfferPace {
    /// The first wait, doubled after each act that settled nothing.
    pub threshold: Duration,
    /// No wait is longer.
    pub cap: Duration,
    /// How often a received payment no broadcaster takes is offered again
    /// after its opening post; then its hold ends.
    pub received_offers: u32,
}

impl Default for OfferPace {
    fn default() -> Self {
        Self {
            threshold: Duration::from_secs(60 * 60),
            cap: Duration::from_secs(24 * 60 * 60),
            received_offers: 8,
        }
    }
}

impl OfferPace {
    /// Refuse a threshold or a cap below one second: every pass would then
    /// post every payment again.
    pub fn check(&self) -> crate::Result<()> {
        for (name, wait) in [("threshold", self.threshold), ("cap", self.cap)] {
            if wait < Duration::from_secs(1) {
                return Err(crate::Error::InvalidArgument(format!(
                    "OfferPace names a {name} of {wait:?}: it is at least one second"
                )));
            }
        }
        Ok(())
    }

    /// The wait after `settled_nothing` acts: the threshold doubled that
    /// often, the doubling stopped at the cap.
    fn wait(&self, settled_nothing: u32) -> Duration {
        let doubled = 1u32.checked_shl(settled_nothing).unwrap_or(u32::MAX);
        self.threshold.saturating_mul(doubled).min(self.cap)
    }
}

/// Whose payment it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Whose {
    /// One this wallet made.
    Own,
    /// One a payer gave it.
    Received,
}

/// What a payment is to the broadcasters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// No broadcaster has taken it.
    Untaken {
        /// The offers since its opening post, that one not counted, which
        /// were answered and which nobody took.
        offers_nobody_took: u32,
    },
    /// A broadcaster took it once, whatever any has said since.
    Taken {
        /// The broadcaster that took it last has pushed its word on it to
        /// this host since.
        pushes: bool,
        /// New blocks since the take.
        blocks_since_take: u32,
        /// The re-asks that settled nothing, a refused one among them.
        reasks_made: u32,
    },
}

/// What is done next about a payment. A wait runs from the last act on it
/// or, for a taken one, from a later hint that the network holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextAct {
    /// After the wait, offer it to the broadcasters again.
    OfferAgain {
        /// The wait.
        wait: Duration,
    },
    /// Read its status at the next new block, or re-ask after the wait,
    /// whichever comes first.
    ReadStatusAtNextBlockOrReask {
        /// The re-ask's wait; the read has none.
        wait: Duration,
    },
    /// After the wait, ask for its proof, and offer it again where every
    /// status source answers that it is absent.
    Reask {
        /// The wait.
        wait: Duration,
    },
    /// End the hold of a received payment now.
    EndHold,
}

/// What is done next about a payment no proof has settled: the whole
/// schedule, in one function that reads no clock and asks nobody.
///
/// Every wait is the threshold doubled to the cap ([`OfferPace`]). A payment
/// of the wallet's own, and any a broadcaster took, has no end; a received
/// one nobody took ends after [`OfferPace::received_offers`]. A try that no
/// broadcaster answered counts for neither: it is the broadcasters that are
/// left alone then ([`send_waiting_reask_minutes`]).
///
/// Held to the shared rows of `tests/vectors/reoffer_pace_vectors.json`.
pub fn next_act(pace: &OfferPace, whose: Whose, standing: Standing) -> NextAct {
    match standing {
        Standing::Untaken { offers_nobody_took }
            if whose == Whose::Received && offers_nobody_took >= pace.received_offers =>
        {
            NextAct::EndHold
        }
        Standing::Untaken { offers_nobody_took } => NextAct::OfferAgain {
            wait: pace.wait(offers_nobody_took),
        },
        Standing::Taken {
            pushes,
            blocks_since_take,
            reasks_made,
        } => {
            let wait = pace.wait(reasks_made);
            if !pushes && blocks_since_take < OPENING_BLOCKS {
                NextAct::ReadStatusAtNextBlockOrReask { wait }
            } else {
                NextAct::Reask { wait }
            }
        }
    }
}

/// Minutes the broadcasters are left alone after the first post none of them
/// answered (a transport fault, a timeout, a 5xx, a 429).
///
/// Such a post is no word about the payment, so it moves nothing on it, and
/// the pause is the broadcasters', not the payment's: one payment is tried
/// after each pause, and the first answer opens the road to every payment
/// that waits. No count of silences retires anything: the one retire is the
/// host's explicit act (`StorageSqlx::retire_undeliverable_txid`).
pub const SEND_WAITING_REASK_FIRST_MINUTES: i64 = 1;

/// The longest the broadcasters are left alone (minutes).
pub const SEND_WAITING_REASK_CAP_MINUTES: i64 = 64;

/// Minutes the broadcasters are left alone after `silences` tries in a row
/// that none of them answered: none before the first, then 1, 2, 4, 8, 16,
/// 32, then [`SEND_WAITING_REASK_CAP_MINUTES`] for every one after.
pub fn send_waiting_reask_minutes(silences: u32) -> i64 {
    if silences == 0 {
        return 0;
    }
    (SEND_WAITING_REASK_FIRST_MINUTES << (silences - 1).min(6)).min(SEND_WAITING_REASK_CAP_MINUTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_send_waiting_reask_doubles_to_its_cap_and_never_ends() {
        let minutes: Vec<i64> = (0..10).map(send_waiting_reask_minutes).collect();
        assert_eq!(minutes, vec![0, 1, 2, 4, 8, 16, 32, 64, 64, 64]);
        assert_eq!(send_waiting_reask_minutes(u32::MAX), 64);
    }

    /// The stack's shared rows (`reoffer-pace-vectors/2`): each row's act and
    /// wait are this function's.
    #[test]
    fn the_schedule_answers_every_shared_row() {
        let file: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/vectors/reoffer_pace_vectors.json"
        ))
        .unwrap();
        let rows = file["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 53);
        let mut wrong = Vec::new();
        for row in rows {
            let number = |key: &str| row[key].as_u64().unwrap_or_else(|| panic!("{key}: {row}"));
            let count = |key: &str| u32::try_from(number(key)).unwrap();
            let pace = OfferPace {
                threshold: Duration::from_secs(number("threshold_seconds")),
                cap: Duration::from_secs(number("cap_seconds")),
                received_offers: count("ends_after"),
            };
            let whose = match row["whose"].as_str().unwrap() {
                "own" => Whose::Own,
                "received" => Whose::Received,
                other => panic!("{other}"),
            };
            let standing = match row["standing"].as_str().unwrap() {
                "untaken" => Standing::Untaken {
                    offers_nobody_took: count("offers_nobody_took"),
                },
                "taken" => Standing::Taken {
                    pushes: row["instance_pushes"].as_bool().unwrap(),
                    blocks_since_take: count("blocks_since_take"),
                    reasks_made: count("reasks_made"),
                },
                other => panic!("{other}"),
            };
            let (does, wait) = match next_act(&pace, whose, standing) {
                NextAct::OfferAgain { wait } => ("offer_again", Some(wait)),
                NextAct::ReadStatusAtNextBlockOrReask { wait } => {
                    ("read_status_at_next_block_or_reask", Some(wait))
                }
                NextAct::Reask { wait } => ("reask", Some(wait)),
                NextAct::EndHold => ("end_hold", None),
            };
            let answer = serde_json::json!({
                "does": does,
                "wait_seconds": wait.map(|w| w.as_secs()),
            });
            if answer != row["next"] {
                wrong.push(format!(
                    "{}: {} expected, {answer}",
                    row["name"], row["next"]
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn the_defaults_are_the_shared_file_s() {
        let file: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/vectors/reoffer_pace_vectors.json"
        ))
        .unwrap();
        let pace = OfferPace::default();
        let ours = serde_json::json!({
            "threshold_seconds": pace.threshold.as_secs(),
            "cap_seconds": pace.cap.as_secs(),
            "ends_after": pace.received_offers,
            "opening_blocks": OPENING_BLOCKS,
        });
        assert_eq!(ours, file["defaults"]);
    }

    #[test]
    fn a_pace_with_no_wait_is_refused() {
        assert!(OfferPace::default().check().is_ok());
        for wait in [Duration::ZERO, Duration::from_millis(999)] {
            let threshold = OfferPace {
                threshold: wait,
                ..OfferPace::default()
            };
            let cap = OfferPace {
                cap: wait,
                ..OfferPace::default()
            };
            assert!(threshold.check().is_err(), "threshold {wait:?}");
            assert!(cap.check().is_err(), "cap {wait:?}");
        }
    }
}
