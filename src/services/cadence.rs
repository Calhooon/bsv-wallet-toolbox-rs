//! The toolbox's cadences, named in one place: the stranger's-spend check,
//! when a payment is offered to the broadcasters again ([`next_offer`]) and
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

/// Minutes until a payment is first offered to the broadcasters again: after
/// the take or the last word that a node held it, for one a broadcaster
/// took; after the last answered post, for one none has taken.
pub const OFFER_FIRST_MINUTES: i64 = 60;

/// The longest pause between two offers of one payment: a day.
pub const OFFER_CAP_MINUTES: i64 = 24 * 60;

/// How often a received payment no broadcaster ever took is offered again
/// after its first post.
pub const RECEIVED_OFFERS_MAX: u32 = 8;

/// What a payment is to the broadcasters, for [`next_offer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// A broadcaster took it once; no status source knows it now.
    Taken,
    /// A payment of the wallet's own that no broadcaster ever took.
    OwnUntaken,
    /// A payment received that no broadcaster ever took.
    ReceivedUntaken,
}

/// When a payment is offered to the broadcasters again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextOffer {
    /// It is due.
    Now,
    /// In this many minutes.
    InMinutes(i64),
    /// Not again. The payment keeps its word: nothing ends here.
    NotAgain,
}

/// When a payment is offered again: the whole schedule, in one function that
/// reads no clock and asks nobody.
///
/// `posts` is how often it was offered and answered: the offers since a node
/// last held it for a [`Standing::Taken`] one, every post, the first
/// included, for the others. `minutes` is the time since the last of them
/// (since the take, or the last word that a node held it, when there was
/// none). A post no broadcaster answered is not one of them: it is the
/// broadcasters that are left alone then ([`send_waiting_reask_minutes`]).
///
/// The pause is [`OFFER_FIRST_MINUTES`], doubling to [`OFFER_CAP_MINUTES`].
/// It has no end for a payment a broadcaster took, nor for one of the
/// wallet's own. A received one that nobody ever took is offered
/// [`RECEIVED_OFFERS_MAX`] times more.
pub fn next_offer(standing: Standing, posts: u32, minutes: i64) -> NextOffer {
    let again = match standing {
        Standing::Taken => posts,
        Standing::OwnUntaken | Standing::ReceivedUntaken => match posts.checked_sub(1) {
            None => return NextOffer::Now,
            Some(again) => again,
        },
    };
    if standing == Standing::ReceivedUntaken && again >= RECEIVED_OFFERS_MAX {
        return NextOffer::NotAgain;
    }
    let pause = (OFFER_FIRST_MINUTES << again.min(5)).min(OFFER_CAP_MINUTES);
    if minutes >= pause {
        NextOffer::Now
    } else {
        NextOffer::InMinutes(pause - minutes)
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

    /// The pauses of the first `n` offers, each waited out to the minute.
    fn pauses(standing: Standing, from: u32, n: u32) -> Vec<i64> {
        (from..from + n)
            .map(|posts| match next_offer(standing, posts, 0) {
                NextOffer::InMinutes(m) => {
                    assert_eq!(next_offer(standing, posts, m - 1), NextOffer::InMinutes(1));
                    assert_eq!(next_offer(standing, posts, m), NextOffer::Now);
                    m
                }
                other => panic!("offer {posts}: {other:?}"),
            })
            .collect()
    }

    const HOUR_TO_A_DAY: [i64; 8] = [60, 120, 240, 480, 960, 1440, 1440, 1440];

    #[test]
    fn a_taken_payment_is_offered_after_an_hour_doubling_to_a_day_without_end() {
        assert_eq!(pauses(Standing::Taken, 0, 8), HOUR_TO_A_DAY);
        let late = next_offer(Standing::Taken, u32::MAX, 1439);
        assert_eq!(late, NextOffer::InMinutes(1));
        assert_eq!(next_offer(Standing::Taken, u32::MAX, 1440), NextOffer::Now);
    }

    #[test]
    fn an_own_payment_nobody_took_keeps_the_same_pace_without_end() {
        assert_eq!(next_offer(Standing::OwnUntaken, 0, 0), NextOffer::Now);
        assert_eq!(pauses(Standing::OwnUntaken, 1, 8), HOUR_TO_A_DAY);
        let late = next_offer(Standing::OwnUntaken, u32::MAX, 1440);
        assert_eq!(late, NextOffer::Now);
    }

    #[test]
    fn a_received_payment_nobody_took_is_offered_eight_times_more() {
        assert_eq!(next_offer(Standing::ReceivedUntaken, 0, 0), NextOffer::Now);
        assert_eq!(pauses(Standing::ReceivedUntaken, 1, 8), HOUR_TO_A_DAY);
        for posts in [9, 10, u32::MAX] {
            let late = next_offer(Standing::ReceivedUntaken, posts, i64::MAX);
            assert_eq!(late, NextOffer::NotAgain);
        }
    }

    /// The cost of one payment no node holds, as posts to each broadcaster.
    #[test]
    fn one_forgotten_payment_costs_four_posts_the_first_day_and_ten_in_a_week() {
        let offers_in = |minutes: i64| {
            let (mut at, mut offers) = (0, 0);
            while let NextOffer::InMinutes(m) = next_offer(Standing::Taken, offers, 0) {
                at += m;
                if at > minutes {
                    break;
                }
                offers += 1;
            }
            offers
        };
        assert_eq!(offers_in(24 * 60), 4);
        assert_eq!(offers_in(7 * 24 * 60), 10);
    }
}
