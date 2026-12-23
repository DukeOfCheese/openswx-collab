//! The sign-in, reset and OAuth-start limits: counted in the database, so that every node of a
//! cluster counts the same.
//!
//! A limit is a [`Rule`] (how many attempts in how long) applied to a key (an email address, a
//! client address, a network: see [`Limits::key`]). Attempts are counted in `rate_counts`, one counter per
//! (rule kind, hashed key, time bucket); a window is ten buckets. [`Limits::check`] counts one
//! attempt against several rules and one account's ceiling ([`C1_MAX`]) in a single transaction,
//! and records nothing when it refuses.
//!
//! Every number is in this file. Keys are keyed hashes (HMAC-SHA256) before they reach the store
//! (an email address or an IP address is never stored or logged). The HMAC key never goes in the
//! database: with a secret ([`crate::config::Settings::limits_secret`]:
//! `OSWX_COLLAB_DIRECTORY_SECRET` on a split server, else `OSWX_COLLAB_CLUSTER_SECRET`) it is
//! derived from it (HMAC-SHA256 of the secret over [`KEY_CONTEXT`]), so every node that counts in
//! one database agrees; without one it is 32 random bytes made at start and kept in memory only, so
//! that counts and known networks start afresh when the server restarts. A copy of the database
//! therefore cannot be used to find out whose address or network is in it by trying the likely
//! values. The store keeps what it is given.
//!
//! Known residual: on PostgreSQL the row lock of the upsert serialises attempts on one key only
//! within one bucket. Two attempts either side of a bucket boundary (every 60 s for the 600 s
//! windows, every 360 s for the hour ones) write different rows and may both pass: at most one
//! attempt more than the maximum, per boundary.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::error::ApiError;
use crate::metrics::{self, LimitName};
use crate::state::AppState;
use crate::store::{AccountStore, AccountTx};

/// One limit: at most `max` attempts per `window` seconds, counted under `kind`.
#[derive(Clone, Copy, Debug)]
pub struct Rule {
    /// The label of its metric.
    pub name: LimitName,
    /// What `rate_counts.kind` holds.
    pub kind: &'static str,
    /// Attempts allowed in the window.
    pub max: i64,
    /// The window, in seconds.
    pub window: f64,
}

impl Rule {
    /// A rule.
    pub const fn new(name: LimitName, kind: &'static str, max: i64, window: f64) -> Self {
        Self {
            name,
            kind,
            max,
            window,
        }
    }
}

// kind, max per window, window seconds          key text (fields joined by "\n", then HMAC-SHA256 hex)
/// Sign-ins per email address and client address.
pub const L1: Rule = Rule::new(LimitName::L1, "L1", 10, 600.0); // email, client address
/// Sign-ins per email address.
pub const L2: Rule = Rule::new(LimitName::L2, "L2", 100, 3_600.0); // email
/// Reset requests per email address (with the client address, and without).
pub const R1: Rule = Rule::new(LimitName::R1, "R1", 5, 3_600.0); // email, client address; and email
/// OAuth starts per client address.
pub const O1: Rule = Rule::new(LimitName::O1, "O1", 600, 600.0); // client address
/// Failed sign-ins per network.
pub const N1: Rule = Rule::new(LimitName::N1, "N1", 100, 600.0); // network
/// N1's maximum while the alarm is on.
pub const N1_UNDER_ALARM: i64 = 20;
/// Reset requests per network.
pub const N2: Rule = Rule::new(LimitName::N2, "N2", 20, 3_600.0); // network
/// Failed sign-ins of one account from networks it has not used before (no window).
pub const C1_MAX: i64 = 100;
/// A stand-in account id that matches no row (ids are 32 hexadecimal characters): a sign-in for an
/// address with no usable account asks the same questions of the database as one for a real
/// account, so that how long a refusal takes does not say whether there is one. As the C1
/// subject it is counted against and never full.
pub const NOBODY: &str = "-";
/// The kind under which the alarm counts failed sign-ins (key: the keyed hash of the node id).
pub const ALARM_KIND: &str = "A";
/// The alarm's window, in seconds.
pub const ALARM_WINDOW: f64 = 600.0;
/// How often a node reads the alarm again.
pub const ALARM_REREAD: Duration = Duration::from_secs(5);
/// Buckets per window: bucket = floor(now / (window / 10)).
pub const BUCKETS: i64 = 10;
/// How often old buckets are deleted.
pub const SWEEP_EVERY: Duration = Duration::from_secs(60);
/// Rows of `rate_counts` over which the alarm is on and new L1, L2 and R1 keys are not recorded.
pub const ROW_CAP: u64 = 1_000_000;
/// Networks remembered per account; the least recent goes.
pub const KNOWN_NETWORKS_MAX: i64 = 20;
/// How long a network stays known after a sign-in from it.
pub const KNOWN_NETWORK_FOR: f64 = 90.0 * 86_400.0;

/// Every kind of `rate_counts`, with its window (what [`Limits::sweep`] walks).
const KINDS: [(&str, f64); 7] = [
    ("L1", 600.0),
    ("L2", 3_600.0),
    ("R1", 3_600.0),
    ("O1", 600.0),
    ("N1", 600.0),
    ("N2", 3_600.0),
    (ALARM_KIND, ALARM_WINDOW),
];

/// What the cluster secret is keyed over to make the HMAC key of the limits.
pub const KEY_CONTEXT: &str = "openswx-collab limits key v1";

/// The secret that keys the limits' hashes. It is never stored, logged or printed.
#[derive(Clone)]
struct HashKey([u8; 32]);

impl HashKey {
    /// 32 random bytes (one server: they last until it stops).
    fn random() -> HashKey {
        HashKey(rand::random())
    }

    /// HMAC-SHA256 of the cluster secret over [`KEY_CONTEXT`]: the same on every node.
    fn derived(secret: &str) -> HashKey {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("any key length");
        mac.update(KEY_CONTEXT.as_bytes());
        HashKey(mac.finalize().into_bytes().into())
    }

    /// The hex HMAC-SHA256 of the parts joined by newlines.
    fn hash(&self, parts: &[&str]) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.0).expect("any key length");
        mac.update(parts.join("\n").as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }
}

impl std::fmt::Debug for HashKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HashKey(<redacted>)")
    }
}

fn width(window: f64) -> f64 {
    window / BUCKETS as f64
}

/// The bucket `now` falls in.
pub fn bucket(now: f64, window: f64) -> i64 {
    (now / width(window)).floor() as i64
}

/// The first bucket of the window that ends at `now`.
pub fn first_bucket(now: f64, window: f64) -> i64 {
    ((now - window) / width(window)).floor() as i64
}

/// Whole seconds (at least 1) until the bucket `oldest` has left the window.
pub fn retry_after(oldest: i64, now: f64, window: f64) -> u64 {
    let t = (oldest + 1) as f64 * width(window) + window - now;
    t.ceil().max(1.0) as u64
}

/// The wait for a refused key: until the buckets still in the window (`buckets`, oldest first,
/// this attempt included) sum to at most `max`, dropping the oldest first. It is
/// [`retry_after`] of the oldest bucket whenever the stored sum is at most `max`.
fn wait_for(buckets: &[(i64, i64)], max: i64, now: f64, window: f64) -> u64 {
    let mut sum: i64 = buckets.iter().map(|b| b.1).sum();
    let mut last = None;
    for (bucket, count) in buckets {
        if sum <= max {
            break;
        }
        sum -= count;
        last = Some(*bucket);
    }
    last.map_or(1, |b| retry_after(b, now, window))
}

/// One attempt to count against a rule.
#[derive(Clone, Debug)]
pub struct Check {
    /// The rule.
    pub rule: Rule,
    /// Its key, from [`Limits::key`].
    pub key: String,
    /// The maximum (the rule's, unless changed: N1 under the alarm).
    pub max: i64,
    /// Whether going over refuses the attempt (an unenforced check only counts).
    pub enforce: bool,
    /// Whether the check is skipped for a key with no bucket in its window while the table is
    /// over its cap.
    pub capped: bool,
}

impl Check {
    /// An enforced check of `rule` with its own maximum, not capped.
    pub fn new(rule: Rule, key: String) -> Check {
        Check {
            rule,
            key,
            max: rule.max,
            enforce: true,
            capped: false,
        }
    }

    /// Another maximum.
    pub fn max(mut self, max: i64) -> Check {
        self.max = max;
        self
    }

    /// Whether going over refuses.
    pub fn enforce(mut self, enforce: bool) -> Check {
        self.enforce = enforce;
        self
    }

    /// Whether a key that is new is not recorded while the table is over its cap.
    pub fn capped(mut self, capped: bool) -> Check {
        self.capped = capped;
        self
    }
}

/// What a check recorded: (kind, key, bucket) of each count, so that a success can take one back.
#[derive(Clone, Debug, Default)]
pub struct Counted(pub Vec<(&'static str, String, i64)>);

/// The answer of [`Limits::check`].
#[derive(Debug, PartialEq)]
pub enum Verdict {
    /// Counted; go on.
    Allowed,
    /// Refused, nothing recorded.
    Limited {
        /// The limit that refused (C1 when C1 did, else the one with the longest wait).
        by: LimitName,
        /// Seconds to wait (`None` for C1: waiting will not help).
        retry_after: Option<u64>,
    },
}

/// The error a refusal answers with, or `Ok` for [`Verdict::Allowed`].
///
/// # Errors
///
/// 429 for a refusal: [`ApiError::TooManyFailedSignIns`] for C1, else [`ApiError::LimitedFor`].
pub fn refused(verdict: &Verdict) -> Result<(), ApiError> {
    match verdict {
        Verdict::Allowed => Ok(()),
        Verdict::Limited {
            by: LimitName::C1, ..
        } => Err(ApiError::TooManyFailedSignIns),
        Verdict::Limited {
            retry_after: Some(n),
            ..
        } => Err(ApiError::LimitedFor((*n).max(1))),
        Verdict::Limited {
            retry_after: None, ..
        } => Err(ApiError::RateLimited),
    }
}

/// One node's view of the limits: the alarm and the table cap, both read from the database.
pub struct Limits {
    hash_key: HashKey,
    alarm_threshold: u64,
    alarm: AtomicBool,
    capped: AtomicBool,
    row_cap: AtomicU64,
    started: AtomicBool,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for Limits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Limits")
            .field("alarm", &self.alarm_on())
            .field("capped", &self.capped())
            .field("hash_key", &self.hash_key)
            .finish_non_exhaustive()
    }
}

impl Limits {
    /// Limits whose alarm is on at `alarm_threshold` failed sign-ins in ten minutes, and whose
    /// hashes are keyed with random bytes that live in memory only (one server).
    pub fn new(alarm_threshold: u64) -> Limits {
        Limits::keyed(alarm_threshold, HashKey::random())
    }

    /// Like [`Limits::new`], with the hash key derived from `secret`
    /// ([`crate::config::Settings::limits_secret`]; every node with the same secret makes the same
    /// keys). An empty secret is [`Limits::new`].
    pub fn with_secret(alarm_threshold: u64, secret: &str) -> Limits {
        if secret.is_empty() {
            Limits::new(alarm_threshold)
        } else {
            Limits::keyed(alarm_threshold, HashKey::derived(secret))
        }
    }

    /// Limits with this one's hash key. For the test harness's two-node case without a
    /// secret only: a real node derives its key from the secret ([`Limits::with_secret`]).
    #[doc(hidden)]
    pub fn sharing_key(&self, alarm_threshold: u64) -> Limits {
        Limits::keyed(alarm_threshold, self.hash_key.clone())
    }

    fn keyed(alarm_threshold: u64, hash_key: HashKey) -> Limits {
        Limits {
            hash_key,
            alarm_threshold,
            alarm: AtomicBool::new(false),
            capped: AtomicBool::new(false),
            row_cap: AtomicU64::new(ROW_CAP),
            started: AtomicBool::new(false),
            task: Mutex::new(None),
        }
    }

    /// The key of a limit: the hex HMAC-SHA256 of the parts joined by newlines (64 characters).
    pub fn key(&self, parts: &[&str]) -> String {
        self.hash_key.hash(parts)
    }

    /// Whether the sign-in alarm is on.
    pub fn alarm_on(&self) -> bool {
        self.alarm.load(Ordering::Relaxed)
    }

    /// Whether `rate_counts` is over its cap.
    pub fn capped(&self) -> bool {
        self.capped.load(Ordering::Relaxed)
    }

    /// N1's maximum now: [`N1_UNDER_ALARM`] while the alarm is on, else N1's own.
    pub fn n1_max(&self) -> i64 {
        if self.alarm_on() {
            N1_UNDER_ALARM
        } else {
            N1.max
        }
    }

    /// Changes the row cap (for tests).
    pub fn set_row_cap(&self, cap: u64) {
        self.row_cap.store(cap, Ordering::Relaxed);
    }

    /// The id of the background task, once [`start`] has set it. For tests.
    #[doc(hidden)]
    pub fn task_id(&self) -> Option<tokio::task::Id> {
        self.task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(tokio::task::JoinHandle::id)
    }

    /// Stops the background task, if it runs.
    pub fn stop(&self) {
        let task = self
            .task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.abort();
        }
    }

    /// Counts one attempt against each of `checks`, and one failed sign-in against the account
    /// `c1_user` (C1), in one transaction: when any enforced check is over its maximum (the
    /// window's sum, this attempt included, above it) or C1 is full, nothing is recorded.
    ///
    /// Checks run in order of (kind, key) so that two requests cannot wait for each other. While
    /// the table is over its cap, a `capped` check whose key has no bucket in its window is
    /// skipped (neither recorded nor enforced).
    ///
    /// # Errors
    ///
    /// A database error: the caller refuses the request, it never skips a limit.
    pub async fn check(
        &self,
        store: &dyn AccountStore,
        now: f64,
        checks: &[Check],
        c1_user: Option<&str>,
    ) -> anyhow::Result<(Verdict, Counted)> {
        let mut order: Vec<&Check> = checks.iter().collect();
        order.sort_by(|a, b| (a.rule.kind, &a.key).cmp(&(b.rule.kind, &b.key)));
        let mut tx = store.begin_accounts().await?;
        let outcome = self.run(&mut *tx, now, &order, c1_user).await;
        let (refusing, c1_full, counted) = match outcome {
            Ok(done) => done,
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(e);
            }
        };
        if refusing.is_empty() && !c1_full {
            tx.commit().await?;
            return Ok((Verdict::Allowed, counted));
        }
        tx.rollback().await?;
        for (name, _) in &refusing {
            metrics::rate_limited(*name);
        }
        if c1_full {
            metrics::rate_limited(LimitName::C1);
            return Ok((
                Verdict::Limited {
                    by: LimitName::C1,
                    retry_after: None,
                },
                Counted::default(),
            ));
        }
        let (by, wait) = refusing
            .into_iter()
            .max_by_key(|(_, wait)| *wait)
            .expect("something refused");
        Ok((
            Verdict::Limited {
                by,
                retry_after: Some(wait),
            },
            Counted::default(),
        ))
    }

    /// The counting of [`Limits::check`], inside its transaction: the limits that refuse (with
    /// their waits), whether C1 is full, and what was counted.
    async fn run(
        &self,
        tx: &mut dyn AccountTx,
        now: f64,
        order: &[&Check],
        c1_user: Option<&str>,
    ) -> anyhow::Result<(Vec<(LimitName, u64)>, bool, Counted)> {
        let mut refusing = Vec::new();
        let mut counted = Counted::default();
        for check in order {
            let window = check.rule.window;
            let first = first_bucket(now, window);
            let kind = check.rule.kind;
            if check.capped
                && self.capped()
                && tx.rate_buckets(kind, &check.key, first).await?.is_empty()
            {
                continue;
            }
            let current = bucket(now, window);
            tx.add_rate_count(kind, &check.key, current).await?;
            counted.0.push((kind, check.key.clone(), current));
            if !check.enforce {
                continue;
            }
            let buckets = tx.rate_buckets(kind, &check.key, first).await?;
            let sum: i64 = buckets.iter().map(|b| b.1).sum();
            if sum > check.max {
                refusing.push((check.rule.name, wait_for(&buckets, check.max, now, window)));
            }
        }
        let c1_full = match c1_user {
            Some(NOBODY) => {
                // (Asked, so that it costs what a real account's does; the answer is not used.)
                tx.count_failed_sign_in(NOBODY, C1_MAX).await?;
                false
            }
            Some(user) => !tx.count_failed_sign_in(user, C1_MAX).await?,
            None => false,
        };
        Ok((refusing, c1_full, counted))
    }

    /// Takes back the counts of `kind` in `counted` (a success that does not count against it).
    ///
    /// # Errors
    ///
    /// A database error.
    pub async fn take_back(
        &self,
        store: &dyn AccountStore,
        counted: &Counted,
        kind: &str,
    ) -> anyhow::Result<()> {
        for (k, key, bucket) in &counted.0 {
            if *k == kind {
                store.take_back_rate_count(k, key, *bucket).await?;
            }
        }
        Ok(())
    }

    /// What a successful sign-in forgets, in one transaction: every count of `L1` under `login_key`
    /// and of `L2` under `email_key`, and this attempt's own `N1` count (N1 counts the failures of
    /// every account, so only this attempt is taken back).
    ///
    /// # Errors
    ///
    /// A database error (nothing is forgotten then).
    pub async fn forget_after_sign_in(
        &self,
        store: &dyn AccountStore,
        login_key: &str,
        email_key: &str,
        counted: &Counted,
    ) -> anyhow::Result<()> {
        let take_backs: Vec<(&str, &str, i64)> = counted
            .0
            .iter()
            .filter(|(k, _, _)| *k == "N1")
            .map(|(k, key, bucket)| (*k, key.as_str(), *bucket))
            .collect();
        store
            .forget_rate_counts(&[("L1", login_key), ("L2", email_key)], &take_backs)
            .await
    }

    /// Forgets every count of one key.
    ///
    /// # Errors
    ///
    /// A database error.
    pub async fn clear(
        &self,
        store: &dyn AccountStore,
        kind: &str,
        key: &str,
    ) -> anyhow::Result<()> {
        store.delete_rate_key(kind, key).await?;
        Ok(())
    }

    /// Counts a failed sign-in for the alarm, under this node's id (hashed).
    ///
    /// # Errors
    ///
    /// A database error.
    pub async fn count_failure(
        &self,
        store: &dyn AccountStore,
        node_id: &str,
        now: f64,
    ) -> anyhow::Result<()> {
        store
            .add_rate_count(ALARM_KIND, &self.key(&[node_id]), bucket(now, ALARM_WINDOW))
            .await?;
        metrics::sign_in_failed();
        Ok(())
    }

    /// Reads the alarm again: on when the cluster's failures in the last ten minutes reach the
    /// threshold, or the table is over its cap. Answers whether it is on.
    ///
    /// # Errors
    ///
    /// A database error (the alarm keeps its state).
    pub async fn refresh_alarm(&self, store: &dyn AccountStore, now: f64) -> anyhow::Result<bool> {
        let total = store
            .rate_total(ALARM_KIND, first_bucket(now, ALARM_WINDOW))
            .await?;
        let on = u64::try_from(total).is_ok_and(|t| t >= self.alarm_threshold) || self.capped();
        let was = self.alarm.swap(on, Ordering::Relaxed);
        if on && !was {
            tracing::warn!(
                "sign-in alarm on: {total} failed sign-ins in 10 minutes across the cluster; \
                 per-network limit now {N1_UNDER_ALARM}"
            );
        } else if was && !on {
            tracing::warn!("sign-in alarm off: per-network limit back to {}", N1.max);
        }
        Ok(on)
    }

    /// Deletes the buckets that have left their windows and the networks not used for 90 days,
    /// then reads the table's size once: over the cap, new L1, L2 and R1 keys are not recorded.
    ///
    /// # Errors
    ///
    /// A database error.
    pub async fn sweep(&self, store: &dyn AccountStore, now: f64) -> anyhow::Result<()> {
        for (kind, window) in KINDS {
            store
                .sweep_rate_counts(kind, first_bucket(now, window) - 1)
                .await?;
        }
        store
            .forget_sign_in_networks(now - KNOWN_NETWORK_FOR)
            .await?;
        let rows = store.rate_count_rows().await?;
        let cap = self.row_cap.load(Ordering::Relaxed);
        let over = rows > cap;
        let was = self.capped.swap(over, Ordering::Relaxed);
        if over && !was {
            tracing::warn!(
                "rate_counts holds {rows} rows, over the cap of {cap}: new sign-in and reset \
                 keys are not counted until it is swept below it"
            );
        } else if was && !over {
            tracing::info!("rate_counts is under its cap again");
        }
        Ok(())
    }
}

/// Says that the alarm could not be read; nothing when the directory is down, which its pool says
/// once a minute.
fn say_unread(e: &anyhow::Error) {
    if !e.is::<crate::sessions::DirectoryDown>() {
        tracing::warn!("the sign-in alarm could not be read: {e:#}");
    }
}

/// Starts the task that reads the alarm every [`ALARM_REREAD`] and sweeps every [`SWEEP_EVERY`], at
/// most once per [`Limits`]. It logs an error at warn and goes on, and stops when the hub does.
pub fn start(state: &AppState) {
    let limits = state.limits.clone();
    if limits.started.swap(true, Ordering::SeqCst) {
        return;
    }
    let store = state.accounts.clone();
    let clock = state.clock.clone();
    let hub = state.hub.clone();
    let this = limits.clone();
    let task = tokio::spawn(async move {
        let begin = tokio::time::Instant::now();
        let mut alarm = tokio::time::interval_at(begin + ALARM_REREAD, ALARM_REREAD);
        let mut sweep = tokio::time::interval_at(begin + SWEEP_EVERY, SWEEP_EVERY);
        alarm.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // (A node that starts into an alarm knows it at once.)
        if let Err(e) = this.refresh_alarm(store.as_ref(), clock.now()).await {
            say_unread(&e);
        }
        loop {
            if hub.is_closing() {
                break;
            }
            tokio::select! {
                _ = alarm.tick() => {
                    if hub.is_closing() {
                        break;
                    }
                    if let Err(e) = this.refresh_alarm(store.as_ref(), clock.now()).await {
                        say_unread(&e);
                    }
                }
                _ = sweep.tick() => {
                    if hub.is_closing() {
                        break;
                    }
                    if let Err(e) = this.sweep(store.as_ref(), clock.now()).await {
                        tracing::warn!("the rate limit counts could not be swept: {e:#}");
                    }
                }
            }
        }
    });
    *limits
        .task
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::config::Settings;
    use crate::metrics::LIMIT_NAMES;

    #[test]
    fn bucket_arithmetic() {
        assert_eq!(bucket(1000.0, 600.0), 16);
        assert_eq!(first_bucket(1000.0, 600.0), 6);
        assert_eq!(retry_after(16, 1000.0, 600.0), 620);
        assert_eq!(retry_after(16, 1619.5, 600.0), 1);
        assert_eq!(retry_after(16, 5000.0, 600.0), 1);
        assert_eq!(bucket(1000.0, 3600.0), 2);
    }

    #[test]
    fn the_wait_drops_the_oldest_buckets_until_the_sum_fits() {
        // Within the max: the spec's formula for the oldest bucket.
        assert_eq!(wait_for(&[(16, 4)], 3, 1000.0, 600.0), 620);
        // Two buckets, a max below the sum: the oldest leaving is not enough.
        let buckets = [(16, 3), (17, 3)];
        assert_eq!(wait_for(&buckets, 4, 1000.0, 600.0), 620);
        assert_eq!(wait_for(&buckets, 2, 1000.0, 600.0), 680);
        assert_eq!(wait_for(&buckets, 6, 1000.0, 600.0), 1);
        assert_eq!(wait_for(&[], 1, 1000.0, 600.0), 1);
    }

    #[test]
    fn keys_are_keyed_hashes() {
        let limits = Limits::new(5);
        let k = limits.key(&["ada@example.com", "203.0.113.9"]);
        assert_eq!(k.len(), 64);
        assert!(
            k.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        // (Hex only, so no "@" or "." of the text: "ada" could occur by chance.)
        assert!(!k.contains('@') && !k.contains('.'));
        assert_eq!(limits.key(&["a", "b"]), limits.key(&["a", "b"]));
        assert_ne!(limits.key(&["a", "b"]), limits.key(&["b", "a"]));
        assert_ne!(limits.key(&["a", "b"]), limits.key(&["ab"]));
        // Not the plain SHA-256 of the same text, which a copy of the database could be tried
        // against.
        use sha2::Digest;
        let plain = hex::encode(Sha256::digest(b"ada@example.com\n203.0.113.9"));
        assert_ne!(k, plain);
    }

    #[test]
    fn different_keys_make_different_hashes() {
        let a = Limits::new(5);
        let b = Limits::new(5);
        assert_ne!(a.key(&["ada@example.com"]), b.key(&["ada@example.com"]));
        let one = Limits::with_secret(5, &"a".repeat(32));
        let two = Limits::with_secret(5, &"b".repeat(32));
        assert_ne!(one.key(&["x"]), two.key(&["x"]));
    }

    #[test]
    fn one_cluster_secret_makes_one_key() {
        let secret = "s".repeat(40);
        let one = Limits::with_secret(5, &secret);
        let two = Limits::with_secret(300, &secret);
        assert_eq!(one.key(&["ada@example.com"]), two.key(&["ada@example.com"]));
        // The derivation is the documented one.
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(b"openswx-collab limits key v1");
        let derived = mac.finalize().into_bytes();
        let mut mac = Hmac::<Sha256>::new_from_slice(&derived).unwrap();
        mac.update(b"ada@example.com");
        assert_eq!(
            one.key(&["ada@example.com"]),
            hex::encode(mac.finalize().into_bytes())
        );
        // No secret: a key of its own, not a fixed one.
        assert_ne!(
            Limits::with_secret(5, "").key(&["x"]),
            Limits::with_secret(5, "").key(&["x"])
        );
    }

    /// A node of a split server keys its counts with the directory's secret: the directory holds
    /// them, and every region counts in it.
    #[tokio::test]
    async fn a_split_server_keys_the_limits_with_the_directory_secret() {
        let dir = tempfile::tempdir().unwrap();
        let file = format!("sqlite://{}/collab.db", dir.path().display());
        let store = crate::store::sqlite::SqliteStore::open(&file, true)
            .await
            .unwrap();
        let blobs = crate::blobs::LocalBlobs::new(dir.path().join("files")).unwrap();
        // (`new` only reads the settings: the store here stands in for both databases.)
        let settings = Settings {
            directory_database_url: "postgres://directory/accounts".into(),
            directory_secret: "d".repeat(32),
            cluster_secret: "c".repeat(32),
            ..Settings::default()
        };
        let state = AppState::new(settings, Arc::new(store), Arc::new(blobs));
        let directory = Limits::with_secret(5, &"d".repeat(32));
        assert_eq!(state.limits.key(&["x"]), directory.key(&["x"]));
    }

    #[test]
    fn the_counters_follow_the_order_of_the_names() {
        for (i, name) in LIMIT_NAMES.iter().enumerate() {
            assert_eq!(*name as usize, i, "{}", name.as_str());
        }
        let rules = [L1, L2, R1, O1, N1, N2];
        for rule in rules {
            assert_eq!(rule.name.as_str(), rule.kind);
        }
    }

    #[test]
    fn a_refusal_is_an_error_with_a_wait_of_at_least_a_second() {
        assert!(refused(&Verdict::Allowed).is_ok());
        let c1 = Verdict::Limited {
            by: LimitName::C1,
            retry_after: None,
        };
        assert!(matches!(refused(&c1), Err(ApiError::TooManyFailedSignIns)));
        let l1 = Verdict::Limited {
            by: LimitName::L1,
            retry_after: Some(0),
        };
        assert!(matches!(refused(&l1), Err(ApiError::LimitedFor(1))));
        let l1 = Verdict::Limited {
            by: LimitName::L1,
            retry_after: Some(620),
        };
        assert!(matches!(refused(&l1), Err(ApiError::LimitedFor(620))));
    }

    #[test]
    fn debug_prints_no_key() {
        let limits = Limits::new(5);
        assert_eq!(
            format!("{limits:?}"),
            "Limits { alarm: false, capped: false, hash_key: HashKey(<redacted>), .. }"
        );
        let secret = "s".repeat(40);
        let limits = Limits::with_secret(5, &secret);
        let shown = format!("{limits:?} {:?}", limits.hash_key);
        assert!(!shown.contains(&secret));
        assert!(!shown.contains(&hex::encode(limits.hash_key.0)));
        assert!(!shown.contains(&format!("{:?}", limits.hash_key.0)));
    }
}
