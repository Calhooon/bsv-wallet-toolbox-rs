//! The rate gate an explorer's requests pass (the owner's word of
//! 2026-10-22, bsv-wallet-cli#50): each chain scanner has its own rate
//! limits, so when one fails the ladder goes to the next.
//!
//! A provider never sleeps on a 429. A 429 is a fault returned at
//! once ([`Error::RateLimited`], carrying the Retry-After seconds) and the
//! rung is closed until Retry-After passes: a call inside that window is
//! the same fault without a request. A provider with a published request
//! budget (BananaBlocks, no key: a burst of 30 refilled at 0.5/s, so 60 in
//! the first minute and 30 a minute sustained, under BananaBlocks' 80) also
//! paces itself with a token bucket, and a call with no token left is that
//! fault too.
//!
//! WhatsOnChain with no API key serves three requests a second. Its gate
//! gives each request a turn ([`RateGate::turn`]): at most three leave in any
//! [`PACE_WINDOW`], in the order they came, and a call beyond them waits for
//! its turn, since the wait is a second or so and the answer worth it. A
//! call whose turn is more than [`MAX_TURN_WAIT`] away is the rate-limit
//! fault at once, so the ladder goes to the next explorer.
//!
//! A gate is the process's, not a `Services`'s: [`RateGate::shared`] hands
//! every provider built for one host (one base URL, one key) the same gate,
//! so a process that builds several `Services` (the daemon builds two per
//! tenant, `serve-fleet` one pair per tenant) spends one budget per host,
//! and a 429 one of them met closes the rung for all of them.
//!
//! A gate reads now from its `Clock`: the wall clock in production, and
//! in a test a clock held still (`RateGate::with_clock`), so a replay's
//! calls all land at one instant of the gate's time. A window is a second
//! of wall clock when the host sends no Retry-After, and a slow runner can
//! spend that second between two calls (bsv-wallet-toolbox-rs#53).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::StatusCode;

use crate::{Error, Result};

/// The longest a Retry-After closes a rung: a larger or garbled value from
/// the host is held to this.
pub const MAX_RETRY_AFTER_SECS: u64 = 600;

/// The span a gate's turns are counted over: one second, and a tenth for the
/// spread between when two requests leave and when they arrive.
const PACE_WINDOW: Duration = Duration::from_millis(1100);

/// The longest a call waits for its turn; one whose turn is further away is
/// the rate-limit fault at once.
pub(crate) const MAX_TURN_WAIT: Duration = Duration::from_secs(3);

/// The process's gates, one per host key (see [`RateGate::shared`]).
static GATES: LazyLock<Mutex<HashMap<String, Arc<RateGate>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Where a gate reads now: the wall clock, or (in a test) an instant held
/// still that moves only when the test advances it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Clock(Option<Arc<Mutex<Instant>>>);

impl Clock {
    /// A clock held at the wall clock's now until [`Clock::advance`].
    #[cfg(test)]
    pub(crate) fn held() -> Self {
        Self(Some(Arc::new(Mutex::new(Instant::now()))))
    }

    /// Move a held clock forward by `by`; the wall clock is not moved.
    #[cfg(test)]
    pub(crate) fn advance(&self, by: Duration) {
        if let Some(held) = &self.0 {
            *lock(held) += by;
        }
    }

    fn now(&self) -> Instant {
        match &self.0 {
            Some(held) => *lock(held),
            None => Instant::now(),
        }
    }
}

/// A token bucket: `capacity` requests at once, refilled at `per_sec`.
#[derive(Debug)]
struct TokenBucket {
    capacity: f64,
    tokens: f64,
    per_sec: f64,
    last: Instant,
}

impl TokenBucket {
    /// A bucket that lets at most `per_minute` requests through in any 60 s
    /// window: half the budget as the burst, the other half refilled over
    /// the minute (burst + refill = the budget). So the full budget is the
    /// first minute's; sustained, it is the refill, half the budget a
    /// minute (BananaBlocks' 60: 60 in the first minute, 30 a minute after).
    fn per_minute(per_minute: u32, now: Instant) -> Self {
        let budget = f64::from(per_minute.max(2));
        let capacity = (budget / 2.0).floor();
        Self {
            capacity,
            tokens: capacity,
            per_sec: (budget - capacity) / 60.0,
            last: now,
        }
    }

    /// Take one token, or say how long until one is there.
    fn take(&mut self, now: Instant) -> std::result::Result<(), Duration> {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.per_sec).min(self.capacity);
        self.last = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            Ok(())
        } else {
            Err(Duration::from_secs_f64((1.0 - self.tokens) / self.per_sec))
        }
    }
}

/// Turns: at most `each` requests in any [`PACE_WINDOW`], first come first
/// served.
#[derive(Debug)]
struct Turns {
    each: usize,
    /// When the last `each` turns were given for, oldest first.
    given: VecDeque<Instant>,
}

impl Turns {
    /// Take the next turn and say how long until it comes, or, where that is
    /// longer than [`MAX_TURN_WAIT`], take none and say how long it was.
    fn take(&mut self, now: Instant) -> std::result::Result<Duration, Duration> {
        let turn = match self.given.front() {
            Some(first) if self.given.len() == self.each => now.max(*first + PACE_WINDOW),
            _ => now,
        };
        let wait = turn.saturating_duration_since(now);
        if wait > MAX_TURN_WAIT {
            return Err(wait);
        }
        if self.given.len() == self.each {
            self.given.pop_front();
        }
        self.given.push_back(turn);
        Ok(wait)
    }
}

/// One provider's gate: the Retry-After window and the optional pace.
#[derive(Debug)]
pub struct RateGate {
    provider: &'static str,
    default_retry_after: Duration,
    blocked_until: Mutex<Option<Instant>>,
    bucket: Option<Mutex<TokenBucket>>,
    turns: Option<Mutex<Turns>>,
    clock: Clock,
}

impl RateGate {
    /// A gate with no pace of its own; a 429 without a Retry-After closes
    /// the rung for `default_retry_after`.
    pub fn new(provider: &'static str, default_retry_after: Duration) -> Self {
        Self {
            provider,
            default_retry_after,
            blocked_until: Mutex::new(None),
            bucket: None,
            turns: None,
            clock: Clock::default(),
        }
    }

    /// The gate reading now from `clock` instead of the wall clock. It gives
    /// no turns: no wait passes on a clock held still.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: Clock) -> Self {
        if let Some(bucket) = &self.bucket {
            lock(bucket).last = clock.now();
        }
        self.clock = clock;
        self.turns = None;
        self
    }

    /// The process's gate for `key` (a provider's base URL, and its key
    /// when the budget is a key's), made on first use with `make`. Every
    /// provider built for the same key in this process shares it: one token
    /// bucket and one Retry-After window, however many `Services` hold it.
    pub fn shared(key: &str, make: impl FnOnce() -> RateGate) -> Arc<RateGate> {
        Arc::clone(
            lock(&GATES)
                .entry(key.to_string())
                .or_insert_with(|| Arc::new(make())),
        )
    }

    /// Pace the provider at most `per_minute` requests in any minute: that
    /// many in the first, half that many a minute sustained.
    pub fn with_per_minute(mut self, per_minute: u32) -> Self {
        self.bucket = Some(Mutex::new(TokenBucket::per_minute(
            per_minute,
            self.clock.now(),
        )));
        self
    }

    /// Give the provider's requests turns, at most `each` a second.
    pub(crate) fn with_per_second(mut self, each: usize) -> Self {
        self.turns = Some(Mutex::new(Turns {
            each: each.max(1),
            given: VecDeque::new(),
        }));
        self
    }

    /// Before a request: [`RateGate::admit`], then the wait for the call's
    /// turn where the gate gives turns. A 429 that closed the rung meanwhile
    /// is the fault, without a request.
    pub(crate) async fn turn(&self) -> Result<()> {
        self.admit()?;
        let Some(turns) = &self.turns else {
            return Ok(());
        };
        let wait = lock(turns)
            .take(self.clock.now())
            .map_err(|wait| self.limited(wait))?;
        if wait.is_zero() {
            return Ok(());
        }
        tokio::time::sleep(wait).await;
        self.open_at(self.clock.now())
    }

    /// Before a request: inside a Retry-After window, or with no token
    /// left, the call is [`Error::RateLimited`] and no request is made.
    pub fn admit(&self) -> Result<()> {
        self.admit_at(self.clock.now())
    }

    /// Whether the rung is open: no Retry-After window holds it closed.
    fn open_at(&self, now: Instant) -> Result<()> {
        if let Some(until) = *lock(&self.blocked_until) {
            if now < until {
                return Err(self.limited(until - now));
            }
        }
        Ok(())
    }

    fn admit_at(&self, now: Instant) -> Result<()> {
        self.open_at(now)?;
        if let Some(bucket) = &self.bucket {
            if let Err(wait) = lock(bucket).take(now) {
                return Err(self.limited(wait));
            }
        }
        Ok(())
    }

    /// After a response: a 429 closes the rung for its Retry-After (the
    /// default when the host sent none) and is the fault returned.
    pub fn check(&self, status: StatusCode, headers: &HeaderMap) -> Result<()> {
        if status != StatusCode::TOO_MANY_REQUESTS {
            return Ok(());
        }
        Err(self.close(headers))
    }

    /// A 429 came back: close the rung for its Retry-After (the default when
    /// the host sent none) and give the fault.
    pub fn close(&self, headers: &HeaderMap) -> Error {
        let secs = retry_after_secs(headers)
            .unwrap_or(self.default_retry_after.as_secs())
            .clamp(1, MAX_RETRY_AFTER_SECS);
        *lock(&self.blocked_until) = Some(self.clock.now() + Duration::from_secs(secs));
        tracing::info!(
            provider = self.provider,
            retry_after_secs = secs,
            "rate limited (429): the rung is skipped until Retry-After passes"
        );
        Error::RateLimited {
            provider: self.provider.to_string(),
            retry_after_secs: secs,
        }
    }

    fn limited(&self, wait: Duration) -> Error {
        Error::RateLimited {
            provider: self.provider.to_string(),
            retry_after_secs: (wait.as_secs_f64().ceil() as u64).max(1),
        }
    }
}

/// The key of a provider's process gate ([`RateGate::shared`]): its name
/// and base, and a fingerprint of its API key when it has one, so the
/// budget is the host's or the key's and the key itself is never held.
pub(crate) fn shared_key(provider: &str, base: &str, api_key: Option<&str>) -> String {
    match api_key.filter(|k| !k.is_empty()) {
        Some(key) => format!(
            "{provider} {base} key:{}",
            hex::encode(&bsv_rs::primitives::sha256(key.as_bytes())[..8])
        ),
        None => format!("{provider} {base}"),
    }
}

/// The seconds a `Retry-After` header asks for: delta-seconds or an
/// HTTP-date (RFC 9110 section 10.2.3). `None` when absent or garbled.
pub fn retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(secs) = value.parse::<u64>() {
        return Some(secs);
    }
    let when = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    let secs = (when.with_timezone(&chrono::Utc) - chrono::Utc::now()).num_seconds();
    Some(secs.max(0) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(retry_after: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(RETRY_AFTER, retry_after.parse().unwrap());
        h
    }

    #[test]
    fn retry_after_reads_seconds_and_dates() {
        assert_eq!(retry_after_secs(&headers("7")), Some(7));
        assert_eq!(retry_after_secs(&headers(" 30 ")), Some(30));
        assert_eq!(retry_after_secs(&headers("soon")), None);
        assert_eq!(retry_after_secs(&HeaderMap::new()), None);
        let later = (chrono::Utc::now() + chrono::Duration::seconds(120)).to_rfc2822();
        let secs = retry_after_secs(&headers(&later)).unwrap();
        assert!((115..=120).contains(&secs), "{secs}");
        assert_eq!(
            retry_after_secs(&headers("Wed, 21 Oct 2015 07:28:00 GMT")),
            Some(0),
            "a date in the past is now"
        );
    }

    #[test]
    fn a_429_closes_the_rung_for_its_retry_after() {
        let gate = RateGate::new("Test", Duration::from_secs(5));
        assert!(gate.admit().is_ok());
        match gate.check(StatusCode::TOO_MANY_REQUESTS, &headers("42")) {
            Err(Error::RateLimited {
                retry_after_secs, ..
            }) => assert_eq!(retry_after_secs, 42),
            other => panic!("a 429 is a rate-limit fault: {other:?}"),
        }
        match gate.admit() {
            Err(Error::RateLimited {
                retry_after_secs, ..
            }) => assert!((41..=42).contains(&retry_after_secs)),
            other => panic!("inside Retry-After the rung is skipped: {other:?}"),
        }
        let later = Instant::now() + Duration::from_secs(43);
        assert!(gate.admit_at(later).is_ok(), "after Retry-After it opens");
    }

    #[test]
    fn a_429_without_retry_after_uses_the_default_and_huge_values_are_held() {
        let gate = RateGate::new("Test", Duration::from_secs(9));
        match gate.check(StatusCode::TOO_MANY_REQUESTS, &HeaderMap::new()) {
            Err(Error::RateLimited {
                retry_after_secs, ..
            }) => assert_eq!(retry_after_secs, 9),
            other => panic!("{other:?}"),
        }
        match gate.check(StatusCode::TOO_MANY_REQUESTS, &headers("99999999")) {
            Err(Error::RateLimited {
                retry_after_secs, ..
            }) => assert_eq!(retry_after_secs, MAX_RETRY_AFTER_SECS),
            other => panic!("{other:?}"),
        }
        assert!(gate.check(StatusCode::OK, &headers("5")).is_ok());
        assert!(gate.check(StatusCode::NOT_FOUND, &HeaderMap::new()).is_ok());
    }

    /// A held clock: a 429 with no Retry-After closes the rung for the
    /// default second however long the wall clock takes between calls, and
    /// the rung opens only when the gate's own clock passes the window.
    #[test]
    fn a_held_clock_keeps_the_default_window_closed() {
        let clock = Clock::held();
        let gate = RateGate::new("Test", Duration::from_secs(1)).with_clock(clock.clone());
        assert!(gate
            .check(StatusCode::TOO_MANY_REQUESTS, &HeaderMap::new())
            .is_err());
        std::thread::sleep(Duration::from_millis(1100));
        assert!(
            matches!(gate.admit(), Err(Error::RateLimited { .. })),
            "the wall clock passed the window, the gate's did not"
        );
        clock.advance(Duration::from_millis(1100));
        assert!(
            gate.admit().is_ok(),
            "past the window on its clock it opens"
        );
    }

    /// Production reads the wall clock: a gate built without `with_clock`
    /// holds no instant, and its default window opens as real time passes.
    /// A held `Clock::default()` would close every rung for the process's
    /// life and never refill a bucket, so this names the real one.
    #[test]
    fn the_default_clock_is_the_wall_clock() {
        assert!(
            Clock::default().0.is_none(),
            "the default clock holds no instant"
        );
        let gate = RateGate::new("Test", Duration::from_secs(1));
        assert!(gate
            .check(StatusCode::TOO_MANY_REQUESTS, &HeaderMap::new())
            .is_err());
        assert!(matches!(gate.admit(), Err(Error::RateLimited { .. })));
        std::thread::sleep(Duration::from_millis(1100));
        assert!(
            gate.admit().is_ok(),
            "the wall clock passed the default window, so the rung opens"
        );
    }

    /// A budget of 60 (a burst of 30 refilled at 0.5/s): no window of 60 s
    /// lets more than 60 through, and sustained it is 30 a minute.
    #[test]
    fn the_bucket_lets_at_most_its_budget_through_in_any_minute() {
        let start = Instant::now();
        let gate = RateGate::new("Test", Duration::from_secs(60)).with_per_minute(60);
        // Hammer it every 100 ms for three minutes.
        let mut admitted: Vec<Duration> = Vec::new();
        for tick in 0..1800u64 {
            let at = Duration::from_millis(tick * 100);
            if gate.admit_at(start + at).is_ok() {
                admitted.push(at);
            }
        }
        for (i, first) in admitted.iter().enumerate() {
            let in_window = admitted[i..]
                .iter()
                .take_while(|t| **t < *first + Duration::from_secs(60))
                .count();
            assert!(in_window <= 60, "{in_window} in the minute from {first:?}");
        }
        // And it is not starved: about a minute's budget per minute.
        assert!(admitted.len() >= 30 + 85, "{}", admitted.len());
    }

    /// Asked every 10 ms for ten seconds, three a second: no second holds a
    /// fourth turn, no wait is longer than the bound, a turn too far away
    /// takes none, and the turns come at the window's rate.
    #[test]
    fn turns_are_three_a_window_and_a_far_one_is_refused() {
        let start = Instant::now();
        let mut turns = Turns {
            each: 3,
            given: VecDeque::new(),
        };
        let (mut given, mut refused) = (Vec::new(), 0);
        for tick in 0..1000u64 {
            let now = start + Duration::from_millis(tick * 10);
            match turns.take(now) {
                Ok(wait) => {
                    assert!(wait <= MAX_TURN_WAIT);
                    given.push(now + wait);
                }
                Err(_) => refused += 1,
            }
        }
        assert!(given.windows(4).all(|w| w[3] - w[0] >= PACE_WINDOW));
        assert!(given.is_sorted());
        assert!(refused > 0);
        // Ten seconds and the longest wait, three a window.
        assert!((33..=39).contains(&given.len()), "{}", given.len());
    }

    /// A call waiting for its turn when a 429 closes the rung is the fault.
    #[tokio::test]
    async fn a_429_met_while_waiting_for_a_turn_is_the_fault() {
        let gate = Arc::new(RateGate::new("Test", Duration::from_secs(60)).with_per_second(1));
        gate.turn().await.unwrap();
        let waiting = tokio::spawn({
            let gate = gate.clone();
            async move { gate.turn().await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        gate.close(&HeaderMap::new());
        assert!(matches!(
            waiting.await.unwrap(),
            Err(Error::RateLimited { .. })
        ));
    }

    #[test]
    fn an_empty_bucket_says_when_the_next_token_comes() {
        let start = Instant::now();
        let gate = RateGate::new("Test", Duration::from_secs(60)).with_per_minute(2);
        assert!(gate.admit_at(start).is_ok());
        match gate.admit_at(start) {
            Err(Error::RateLimited {
                retry_after_secs, ..
            }) => assert_eq!(retry_after_secs, 60),
            other => panic!("{other:?}"),
        }
        assert!(gate.admit_at(start + Duration::from_secs(60)).is_ok());
    }
}
