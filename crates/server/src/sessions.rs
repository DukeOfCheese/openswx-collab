//! The in-memory session cache.
//!
//! Every authenticated request turns a bearer token into an account. Asking the database each time
//! would cost two reads per request, so [`Sessions`] remembers, per token hash, whose session it is,
//! when it expires and when the database last confirmed it. A remembered session is trusted for
//! [`TRUST_SECS`] without asking again; after that the database is asked (session row, account
//! neither disabled nor deleted) and the entry renewed.
//!
//! Whatever ends sessions calls `state.everywhere().forget_token` or `forget_user` after its
//! database commit (and then closes the document connections of those sessions with
//! `everywhere().drop_session_with` or `drop_account_with`): these forget the sessions here and
//! publish the same on the bus, so a revoked session stops working at once on this node and, as
//! soon as the message arrives, on the others; a node the message never reaches notices within
//! [`TRUST_SECS`]. An expired session stops at its expiry whatever the cache holds.
//!
//! # When the directory is down
//!
//! On a split server the database asked is the directory, which every region shares. A region goes
//! on working for `directory_grace` seconds while it does not answer (it cannot be reached, or
//! takes longer than [`GRACED_WAIT`]): a session the directory confirmed that recently (to a
//! lookup here, or to the recheck of open documents) is still answered. Any other is
//! [`DirectoryDown`] (503 `busy`; a WebSocket closes 4408), never "sign in again". An answer
//! that the session is gone, expired or its account disabled is an answer and gets no grace, and
//! neither does a session forgotten here. After a failure, sessions that have their grace are
//! answered without asking for [`ASK_AGAIN`], so that each request does not wait in turn.
//!
//! With one database there is no grace, no time limit of its own, and the database's error is
//! answered as it is.
//!
//! A lookup that read the database before a `forget` and finishes after it does not put its stale
//! answer back: every `forget` moves a generation counter, and an answer is remembered only if the
//! generation did not move while it was being fetched.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::directory::events::{DirectoryEvent, push_event};
use crate::error::ApiError;
use crate::room::close::SIGN_IN;
use crate::routes::auth::start_session;
use crate::state::{AppState, Committed};
use crate::store::{AccountStore, AccountTx, Id};

/// The longest session label kept; longer ones are cut, as the Python server does.
pub const LABEL_MAX: usize = 200;

/// How long a remembered session is trusted without asking the database, in seconds.
pub const TRUST_SECS: f64 = 30.0;

/// The most sessions remembered; past it the oldest are forgotten.
pub const MAX_ENTRIES: usize = 100_000;

/// How long a lookup waits for the directory when the session has its grace to fall back on.
pub const GRACED_WAIT: Duration = Duration::from_secs(2);

/// How long a lookup waits for the directory when there is nothing to fall back on: less than a
/// client waits for its welcome.
pub const ASK_WAIT: Duration = Duration::from_secs(10);

/// How long after the directory did not answer sessions with their grace are answered without
/// asking it.
pub const ASK_AGAIN: Duration = Duration::from_secs(5);

/// How often at most the log says that the directory does not answer.
const SAY_AGAIN: Duration = Duration::from_secs(60);

/// How long this cache waits for the directory.
#[derive(Debug, Clone, Copy)]
struct Waits {
    /// With a grace to fall back on ([`GRACED_WAIT`]).
    graced: Duration,
    /// Without ([`ASK_WAIT`]).
    ungraced: Duration,
}

impl Default for Waits {
    fn default() -> Self {
        Self {
            graced: GRACED_WAIT,
            ungraced: ASK_WAIT,
        }
    }
}

/// The directory did not answer, and the session was not confirmed recently enough to be answered
/// without it. What [`Sessions::session`] fails with on a split server
/// (`error.is::<DirectoryDown>()`); routes answer 503 `busy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the directory did not answer")]
pub struct DirectoryDown;

/// A live session, as [`Sessions::session`] answers it.
#[derive(Debug, Clone, PartialEq)]
pub struct LiveSession {
    pub user_id: Id,
    /// When it expires, in the clock's epoch seconds.
    pub expires_at: f64,
}

#[derive(Debug, Clone)]
struct Entry {
    user_id: Id,
    expires_at: f64,
    checked_at: f64,
}

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<String, Entry>,
    /// Moves on every forget; see the module documentation.
    generation: u64,
    /// The grace of a split server, in seconds; `None` with one database.
    grace: Option<f64>,
    waits: Waits,
    /// Until when the directory is not asked about a session that has its grace.
    silent_until: Option<Instant>,
    /// When the log last said that the directory does not answer.
    said: Option<Instant>,
}

impl Entry {
    fn live(&self) -> LiveSession {
        LiveSession {
            user_id: self.user_id.clone(),
            expires_at: self.expires_at,
        }
    }
}

/// The session cache. Cloning is cheap: clones share the entries.
#[derive(Debug, Clone)]
pub struct Sessions {
    inner: Arc<Mutex<Inner>>,
    capacity: usize,
}

impl Default for Sessions {
    fn default() -> Self {
        Self::with_capacity(MAX_ENTRIES)
    }
}

impl Sessions {
    /// A cache that remembers at most `capacity` sessions (tests use a small one).
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: Arc::default(),
            capacity: capacity.max(1),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Makes these the sessions of a split server, whose grace is `seconds`.
    pub(crate) fn split(&self, seconds: f64) {
        self.lock().grace = Some(seconds);
    }

    /// Shortens how long the directory is waited for, with and without a grace (for tests).
    #[doc(hidden)]
    pub fn set_waits(&self, graced: Duration, ungraced: Duration) {
        self.lock().waits = Waits { graced, ungraced };
    }

    /// The account whose live session has this token hash at time `now`, or `None` when there is no
    /// such session, it has expired, or its account is gone, disabled or deleted.
    pub async fn get(
        &self,
        store: &dyn AccountStore,
        token_hash: &str,
        now: f64,
    ) -> anyhow::Result<Option<Id>> {
        Ok(self
            .session(store, token_hash, now)
            .await?
            .map(|s| s.user_id))
    }

    /// [`Sessions::get`], with when the session expires (a document connection is closed then).
    ///
    /// # Errors
    ///
    /// The database's. On a split server, [`DirectoryDown`] instead when it did not answer and
    /// the session has no grace left (see the module documentation).
    pub async fn session(
        &self,
        store: &dyn AccountStore,
        token_hash: &str,
        now: f64,
    ) -> anyhow::Result<Option<LiveSession>> {
        let (generation, wait) = {
            let mut inner = self.lock();
            let grace = inner.grace;
            let mut graced = false;
            if let Some(e) = inner.entries.get(token_hash) {
                if e.expires_at < now {
                    inner.entries.remove(token_hash);
                    return Ok(None);
                }
                if now - e.checked_at < TRUST_SECS {
                    return Ok(Some(e.live()));
                }
                graced = grace.is_some_and(|g| now - e.checked_at < g);
                if graced && let Some(until) = inner.silent_until {
                    let real = Instant::now();
                    if real < until {
                        return Ok(Some(e.live()));
                    }
                    // This one asks; the others go on without it meanwhile.
                    inner.silent_until = Some(real + ASK_AGAIN);
                }
            }
            let waits = inner.waits;
            let wait = grace.map(|_| if graced { waits.graced } else { waits.ungraced });
            (inner.generation, wait)
        };
        let asked = ask(store, token_hash, now);
        let answer = match wait {
            None => asked.await,
            Some(wait) => match tokio::time::timeout(wait, asked).await {
                Ok(Err(e)) if unanswered(&e) => return self.unconfirmed(token_hash, now),
                Ok(answer) => answer,
                Err(_) => return self.unconfirmed(token_hash, now),
            },
        };
        Ok(self.answered(token_hash, answer?, generation))
    }

    /// Takes in the database's answer to a lookup that began at `generation`.
    fn answered(
        &self,
        token_hash: &str,
        found: Option<Entry>,
        generation: u64,
    ) -> Option<LiveSession> {
        let mut inner = self.lock();
        inner.silent_until = None;
        let Some(entry) = found else {
            if inner.entries.remove(token_hash).is_some() {
                // A slower, older lookup of it must not put it back.
                inner.generation += 1;
            }
            return None;
        };
        let live = entry.live();
        if inner.generation == generation {
            self.remember(&mut inner, token_hash, entry);
        }
        Some(live)
    }

    /// What [`Sessions::session`] answers when the directory did not. It reads the cache again:
    /// a session ended while the directory was being asked is not in it.
    fn unconfirmed(&self, token_hash: &str, now: f64) -> anyhow::Result<Option<LiveSession>> {
        let mut inner = self.lock();
        let real = Instant::now();
        inner.silent_until = Some(real + ASK_AGAIN);
        if inner
            .said
            .is_none_or(|at| real.duration_since(at) >= SAY_AGAIN)
        {
            inner.said = Some(real);
            tracing::warn!(
                "the directory does not answer; sessions it confirmed recently go on for their \
                 grace"
            );
        }
        let grace = inner.grace.unwrap_or(0.0);
        match inner.entries.get(token_hash) {
            Some(e) if e.expires_at < now => {
                inner.entries.remove(token_hash);
                Ok(None)
            }
            Some(e) if now - e.checked_at < grace => Ok(Some(e.live())),
            _ => Err(DirectoryDown.into()),
        }
    }

    /// How long the recheck of open documents waits for one session; `None`: as long as the
    /// database takes.
    pub(crate) fn recheck_wait(&self) -> Option<Duration> {
        let inner = self.lock();
        inner.grace.map(|_| inner.waits.graced)
    }

    /// What [`Sessions::confirmed`] is told was read since.
    pub(crate) fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// The database was asked at `now`, after `generation` was taken, and said that this session
    /// works until `expires_at`: what is remembered of it is renewed. On a split server one that
    /// is not remembered is added, so that someone who only has a document open gets a grace
    /// again after a forget. Nothing if anything was forgotten since `generation`: the answer may
    /// be from before that.
    pub(crate) fn confirmed(
        &self,
        token_hash: &str,
        user_id: &str,
        expires_at: f64,
        generation: u64,
        now: f64,
    ) {
        let mut inner = self.lock();
        inner.silent_until = None;
        if inner.generation != generation {
            return;
        }
        if let Some(e) = inner.entries.get_mut(token_hash) {
            e.expires_at = expires_at;
            e.checked_at = e.checked_at.max(now);
        } else if inner.grace.is_some() {
            let entry = Entry {
                user_id: user_id.to_owned(),
                expires_at,
                checked_at: now,
            };
            self.remember(&mut inner, token_hash, entry);
        }
    }

    fn remember(&self, inner: &mut Inner, token_hash: &str, entry: Entry) {
        if !inner.entries.contains_key(token_hash) && inner.entries.len() >= self.capacity {
            let keep = inner.grace.map_or(TRUST_SECS, |g| g.max(TRUST_SECS));
            make_room(&mut inner.entries, self.capacity, entry.checked_at, keep);
        }
        inner.entries.insert(token_hash.to_owned(), entry);
    }

    /// Forgets one session (it was ended).
    pub fn forget_token(&self, token_hash: &str) {
        let mut inner = self.lock();
        inner.generation += 1;
        inner.entries.remove(token_hash);
    }

    /// Forgets every session of an account (its password changed, it was reset, disabled or
    /// deleted).
    pub fn forget_user(&self, user_id: &str) {
        let mut inner = self.lock();
        inner.generation += 1;
        inner.entries.retain(|_, e| e.user_id != user_id);
    }

    /// Forgets every session (the bus may have lost a revocation: each is read again).
    pub fn forget_all(&self) {
        let mut inner = self.lock();
        inner.generation += 1;
        inner.entries.clear();
    }

    /// How many sessions are remembered.
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }

    /// Whether no session is remembered.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Reads the session with this token hash and its account: `None` when it does not work at `now`.
async fn ask(
    store: &dyn AccountStore,
    token_hash: &str,
    now: f64,
) -> anyhow::Result<Option<Entry>> {
    let Some(session) = store.session_by_hash(token_hash).await? else {
        return Ok(None);
    };
    if session.expires_at < now {
        return Ok(None);
    }
    let user = store.user_by_id(&session.user_id).await?;
    Ok(user.filter(|u| u.active()).map(|u| Entry {
        user_id: u.id,
        expires_at: session.expires_at,
        checked_at: now,
    }))
}

/// Whether `err` says that the database could not be reached or did not get to the question in
/// time, rather than answering it.
///
/// A failure to get a connection to the directory is [`DirectoryDown`] already, whatever the
/// reason ([`crate::store::PgStore`]): a refused password (SQLSTATE 28xxx) or a database that is
/// not there (3D000) comes only then, and says nothing about any session, so the grace holds
/// (the warning there says why, for the operator to put right). The same codes from a statement
/// would be an answer this server does not expect, and stay errors.
fn unanswered(err: &anyhow::Error) -> bool {
    err.is::<DirectoryDown>()
        || crate::store::is_busy(err)
        || err.chain().any(|cause| {
            cause
                .downcast_ref::<sqlx::Error>()
                .is_some_and(|e| match e {
                    sqlx::Error::Io(_)
                    | sqlx::Error::Tls(_)
                    | sqlx::Error::PoolClosed
                    | sqlx::Error::WorkerCrashed => true,
                    // Connection failures, a server stopping or starting, and one out of resources.
                    sqlx::Error::Database(e) => e.code().is_some_and(|code| {
                        ["08", "53", "57P"]
                            .iter()
                            .any(|class| code.starts_with(class))
                    }),
                    _ => false,
                })
        })
}

/// Starts a session for `user` in a transaction of its own and answers its token (only the hash is
/// stored). It lasts `lifetime`, never longer than `session_days`; `label` is cut to [`LABEL_MAX`]
/// characters, without the zero character. For a sign-in that is not `POST /api/auth/login` (the
/// console's); the caller has already checked who `user` is.
///
/// # Errors
///
/// A database error (no session was made).
pub async fn issue(
    state: &AppState,
    user: &str,
    label: &str,
    lifetime: Duration,
) -> anyhow::Result<String> {
    let now = state.clock.now();
    let mut tx = state.accounts.begin_accounts().await?;
    let token = start_session(&mut *tx, &state.settings, user, label, now, lifetime).await?;
    tx.commit().await?;
    Ok(token)
}

/// Ends the session with this token hash: deletes it and, once that is committed, forgets it on
/// every node and closes its document connections (4401 `signed out`).
///
/// # Errors
///
/// A database error (the session may still exist).
pub async fn end(state: &AppState, token_hash: &str) -> anyhow::Result<()> {
    let mut tx = state.accounts.begin_accounts().await?;
    tx.delete_session(token_hash).await?;
    end_everywhere(state, &mut *tx, &[token_hash.to_owned()], "signed out").await?;
    let (revoker, hash) = (state.clone(), token_hash.to_owned());
    state
        .commit_then(
            tx,
            move |committed: Committed| async move {
                revoker.everywhere().forget_token(&hash).await;
                // An uncertain commit tells the connections to reconnect and find out.
                let (code, reason) = match committed {
                    Committed::Yes => (crate::room::close::SIGN_IN, "signed out"),
                    Committed::Uncertain => committed.session_close(),
                };
                revoker
                    .everywhere()
                    .drop_session_with(&hash, code, reason)
                    .await;
            },
            async {},
        )
        .await
        .map_err(|e| match e {
            ApiError::Internal(e) => e,
            other => anyhow::anyhow!("the session could not be ended: {}", other.kind()),
        })
}

/// On a split server, tells every region in `tx` (the transaction that deleted them) that the
/// sessions `tokens` ended, so that their connections there close (4401 `reason`). Nothing with one
/// database. It takes the directory events' lock: among the transaction's last writes.
pub(crate) async fn end_everywhere(
    state: &AppState,
    tx: &mut dyn AccountTx,
    tokens: &[String],
    reason: &str,
) -> anyhow::Result<()> {
    let events = DirectoryEvent::sessions_ended(tokens, SIGN_IN, reason);
    push_event(state, tx, None, &events).await
}

/// Frees space for one more entry: first every entry expired or not confirmed for `keep` seconds
/// (it would not be answered from the cache again), then, if that was not enough, the oldest tenth
/// (at least one).
fn make_room(entries: &mut HashMap<String, Entry>, capacity: usize, now: f64, keep: f64) {
    entries.retain(|_, e| now - e.checked_at < keep && e.expires_at >= now);
    if entries.len() < capacity {
        return;
    }
    let mut by_age: Vec<(f64, String)> = entries
        .iter()
        .map(|(k, e)| (e.checked_at, k.clone()))
        .collect();
    by_age.sort_by(|a, b| a.0.total_cmp(&b.0));
    for (_, key) in by_age.into_iter().take((capacity / 10).max(1)) {
        entries.remove(&key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(user: &str, checked_at: f64) -> Entry {
        Entry {
            user_id: user.into(),
            expires_at: 1e12,
            checked_at,
        }
    }

    #[test]
    fn the_cache_is_bounded_and_forgets_the_oldest_first() {
        let sessions = Sessions::with_capacity(10);
        {
            let mut inner = sessions.lock();
            for i in 0..10 {
                sessions.remember(&mut inner, &format!("t{i}"), entry("u", 100.0 + i as f64));
            }
            sessions.remember(&mut inner, "new", entry("u", 110.0));
        }
        assert_eq!(sessions.len(), 10);
        let inner = sessions.lock();
        assert!(!inner.entries.contains_key("t0"), "the oldest went");
        assert!(inner.entries.contains_key("t1") && inner.entries.contains_key("new"));
    }

    #[test]
    fn entries_too_old_to_trust_go_before_any_fresh_one() {
        let sessions = Sessions::with_capacity(4);
        {
            let mut inner = sessions.lock();
            sessions.remember(&mut inner, "stale", entry("u", 0.0));
            for i in 0..3 {
                sessions.remember(&mut inner, &format!("t{i}"), entry("u", 100.0));
            }
            sessions.remember(&mut inner, "new", entry("u", 101.0));
        }
        let inner = sessions.lock();
        assert_eq!(inner.entries.len(), 4);
        assert!(!inner.entries.contains_key("stale"));
    }

    #[test]
    fn a_split_servers_grace_keeps_entries_but_not_past_the_bound() {
        let sessions = Sessions::with_capacity(3);
        sessions.split(300.0);
        {
            let mut inner = sessions.lock();
            sessions.remember(&mut inner, "gone", entry("u", 0.0));
            sessions.remember(&mut inner, "graced", entry("u", 200.0));
            sessions.remember(&mut inner, "t", entry("u", 400.0));
            sessions.remember(&mut inner, "new", entry("u", 401.0));
        }
        assert_eq!(sessions.len(), 3);
        assert!(sessions.lock().entries.contains_key("graced"));
        {
            let mut inner = sessions.lock();
            sessions.remember(&mut inner, "full", entry("u", 402.0));
        }
        assert_eq!(sessions.len(), 3);
        assert!(
            !sessions.lock().entries.contains_key("graced"),
            "the oldest went"
        );
    }

    #[test]
    fn a_confirmation_read_before_a_forget_renews_nothing() {
        let sessions = Sessions::default();
        {
            let mut inner = sessions.lock();
            sessions.remember(&mut inner, "a", entry("u1", 1.0));
        }
        let before = sessions.generation();
        sessions.forget_token("other");
        sessions.confirmed("a", "u1", 1e12, before, 50.0);
        assert_eq!(sessions.lock().entries["a"].checked_at, 1.0);
        sessions.confirmed("a", "u1", 1e12, sessions.generation(), 50.0);
        assert_eq!(sessions.lock().entries["a"].checked_at, 50.0);
        // With one database a confirmation adds nothing.
        sessions.confirmed("new", "u2", 1e12, sessions.generation(), 50.0);
        assert_eq!(sessions.len(), 1);
    }

    #[test]
    fn a_split_servers_confirmation_adds_within_the_bound() {
        let sessions = Sessions::with_capacity(2);
        sessions.split(300.0);
        let before = sessions.generation();
        sessions.forget_user("u");
        sessions.confirmed("early", "u", 1e12, before, 1.0);
        assert!(sessions.is_empty());
        for token in ["a", "b", "c"] {
            sessions.confirmed(token, "u", 1e12, sessions.generation(), 1.0);
        }
        assert_eq!(sessions.len(), 2);
    }

    #[test]
    fn what_counts_as_no_answer() {
        use sqlx::error::{DatabaseError, ErrorKind};
        use std::io;

        /// A database's error with this SQLSTATE.
        #[derive(Debug, thiserror::Error)]
        #[error("an error of the database")]
        struct Coded(&'static str);

        impl DatabaseError for Coded {
            fn message(&self) -> &str {
                "an error of the database"
            }
            fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
                Some(self.0.into())
            }
            fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
                self
            }
            fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
                self
            }
            fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
                self
            }
            fn kind(&self) -> ErrorKind {
                ErrorKind::Other
            }
        }

        let coded = |code| sqlx::Error::Database(Box::new(Coded(code)));
        let io = || sqlx::Error::Io(io::ErrorKind::ConnectionReset.into());
        for (error, no_answer) in [
            (io(), true),
            (sqlx::Error::Tls("refused".into()), true),
            (sqlx::Error::PoolTimedOut, true),
            (sqlx::Error::PoolClosed, true),
            (sqlx::Error::WorkerCrashed, true),
            (coded("08006"), true),
            (coded("53300"), true),
            (coded("57014"), true),
            (coded("57P01"), true),
            (coded("28P01"), false),
            (coded("3D000"), false),
            (coded("42P01"), false),
            (coded("23505"), false),
            (sqlx::Error::RowNotFound, false),
            (sqlx::Error::Protocol("odd".into()), false),
        ] {
            let said = format!("{error:?}");
            assert_eq!(unanswered(&error.into()), no_answer, "{said}");
        }
        // Whatever kept a connection from being had.
        let unreached = anyhow::Error::new(coded("28P01")).context(DirectoryDown);
        assert!(unanswered(&unreached));
    }

    #[test]
    fn a_slower_older_lookup_does_not_put_back_a_session_found_gone() {
        let sessions = Sessions::default();
        sessions.answered("a", Some(entry("u", 1.0)), 0);
        let older = sessions.generation();
        assert!(
            sessions
                .answered("a", None, sessions.generation())
                .is_none()
        );
        sessions.answered("a", Some(entry("u", 2.0)), older);
        assert!(sessions.is_empty());
        // An answer that removes nothing leaves the generation alone.
        let before = sessions.generation();
        sessions.answered("never seen", None, before);
        assert_eq!(sessions.generation(), before);
    }

    #[test]
    fn forgetting_moves_the_generation_and_drops_entries() {
        let sessions = Sessions::default();
        {
            let mut inner = sessions.lock();
            sessions.remember(&mut inner, "a", entry("u1", 1.0));
            sessions.remember(&mut inner, "b", entry("u1", 1.0));
            sessions.remember(&mut inner, "c", entry("u2", 1.0));
        }
        sessions.forget_token("c");
        assert_eq!(sessions.len(), 2);
        sessions.forget_user("u1");
        assert!(sessions.is_empty());
        assert_eq!(sessions.lock().generation, 2);
    }
}
