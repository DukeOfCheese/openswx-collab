//! The PostgreSQL store.
//!
//! The connections are in three pools ([`PgConfig`]), so that no kind of work can take the
//! connections another kind needs:
//!
//! - **transactions** of requests ([`Store::begin`]): half of `pool`. These wait for row locks
//!   (every write in an organisation locks its row first), and a waiting transaction holds its
//!   connection; so each of these connections has `lock_timeout` set (5 s unless configured), and
//!   a transaction that waits longer for a lock fails with `55P03`, which a request answers with
//!   409 "try again" ([`super::is_conflict`]);
//! - **reads** ([`PgStore::reader`]): the other half of `pool`. A request that holds a
//!   transaction and then reads through [`Store`] never waits for a connection that only other
//!   transactions could give back (as on SQLite, where the writer and the readers are apart);
//! - **the journal** ([`Store::begin_journal`]): `journal_pool` connections (2 unless
//!   configured) for the journal writer, lease acquisitions, snapshot rows and rebuild reports,
//!   which no request can use up. These have a shorter `lock_timeout` (2 s unless configured):
//!   the journal writes many documents' records in one transaction, and must not let one
//!   document whose row someone holds keep the others waiting. When a batch runs into it
//!   (`55P03`), the writer writes the batch again one document at a time
//!   ([`crate::journal`]): only the records of the blocked document come back `Unknown` (its
//!   room reloads); every other document's are stored.
//!
//! A request's lock timeout is at most 20 s ([`MAX_LOCK_TIMEOUT`]), well below the statement
//! timeout, and the journal's at most 7.5 s ([`MAX_JOURNAL_LOCK_TIMEOUT`], a quarter of the time
//! a journal batch may take), so that a lock wait ends as a lock wait (409, or the journal's
//! fallback) and not as a statement that ran out of time (503) or a batch given up as a whole.
//! [`PgStore::connect`] refuses longer ones, and sets both on the connection it makes first, so
//! that a database that will not take them says so when the server starts.
//!
//! With the defaults the server holds at most **12** connections (5 + 5 + 2): one of each pool
//! opened when the store is (and kept; the store waits up to 5 s for them, then starts without
//! them), the others as they are needed. A caller waits up to 30 s for a free one
//! ([`super::is_busy`]: 503). Every connection is opened with:
//!
//! - `default_transaction_isolation = read committed`, whatever the database or role is set to:
//!   the server's transactions are written for it (see "Isolation and locks" in [`crate::store`]);
//! - `statement_timeout = 30s`: a statement stuck behind a lock, or runaway, fails instead of
//!   holding its connection for ever;
//! - `idle_in_transaction_session_timeout = 60s`: a transaction nobody is driving any more is
//!   ended by the database, and its row locks with it.
//!
//! Options the operator puts in the URL (`?sslmode=…`, `?options=-c search_path=…`) are kept; the
//! tables live in the first schema of the connection's `search_path` (normally `public`).
//!
//! Migrations are those of `migrations/postgres/`, applied by the same sqlx migrator as SQLite's,
//! on a connection of their own without the statement timeout. sqlx takes an advisory lock for
//! the run, so two servers started at once on an empty database build it once.
//!
//! Unlike SQLite there is no single writer and so no re-entrancy guard: a task that asks for a
//! second transaction gets one (on another connection), and the two can then wait for each other's
//! locks. Use a savepoint, as the rules in [`crate::store`] say.
//!
//! The URL is never logged or put in an error, and neither is what the database says about a
//! failed connection (it names the user): connection errors are a fixed phrase and the host,
//! port and database. Where a URL has a character that should have been percent-encoded, what
//! reads as its host, port or database may be pieces of the password, and none of them is
//! printed.

use std::str::FromStr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use sqlx::migrate::Migrator;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::{Acquire, ConnectOptions, Connection, Postgres, Transaction};

use super::{
    AccountStore, AccountTx, AssemblyRefRow, AssemblyUse, AuthoredChange, ChangeEventRow,
    ChangeRow, ChangeSize, DirectoryEventRow, DirectoryEvents, DirectoryOrg, Document,
    ExtensionSchema, Folder, HistoryRow, Holds, Id, Invite, JobLeaseRow, LoginCode, Member,
    Membership, NestedRef, NewChange, NewOutboxRow, NodeRow, OAuthIdentity, OAuthState, Org,
    OrgMember, OrgSummary, OutboxRow, OwnedOrg, PartRow, PasswordReset, PinnedComponent, Project,
    ProjectKind, ProjectMember, ProjectWithRole, RoomLease, SchemaError, SchemaStatus, Scope,
    Session, SnapshotRow, Store, Tx, UndoTarget, User, Version, VersionWithAuthor, WholeTx, sql,
};
use crate::config::{Database, parse_database_url, url_is_unambiguous};
use crate::directory::index::IndexChange;
use crate::metrics::{self, DbPool};
use crate::sessions::DirectoryDown;

/// The migrations in `migrations/postgres/`, embedded in the binary.
pub static MIGRATOR: Migrator = sqlx::migrate!("migrations/postgres");

/// How many connections requests share (half for transactions, half for reads), unless the
/// settings say otherwise (`OSWX_COLLAB_DATABASE_POOL`).
pub const DEFAULT_POOL: u32 = 10;
/// How many connections the journal has to itself, unless the settings say otherwise
/// (`OSWX_COLLAB_DATABASE_JOURNAL_POOL`).
pub const DEFAULT_JOURNAL_POOL: u32 = 2;
/// How many seconds a request's transaction waits for a row lock, unless the settings say
/// otherwise (`OSWX_COLLAB_DATABASE_LOCK_TIMEOUT`).
pub const DEFAULT_LOCK_TIMEOUT: f64 = 5.0;
/// How many seconds the journal's transaction waits for a row lock, unless the settings say
/// otherwise (`OSWX_COLLAB_DATABASE_JOURNAL_LOCK_TIMEOUT`).
pub const DEFAULT_JOURNAL_LOCK_TIMEOUT: f64 = 2.0;
/// The longest lock timeout, in seconds: well below the statement timeout (30 s), so that a wait
/// for a lock ends as one.
pub const MAX_LOCK_TIMEOUT: f64 = 20.0;
/// The longest lock timeout of the journal's transactions, in seconds: a quarter of the time a
/// journal batch may take ([`crate::journal::BATCH_TIMEOUT`]), so that a batch that waited for a
/// lock, and then once more for the blocked document when it is written again one document at a
/// time, still ends well inside it.
pub const MAX_JOURNAL_LOCK_TIMEOUT: f64 = 7.5;
/// How long a caller waits for a connection.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a request waits for a connection to a split server's directory: below the 30 s a
/// client waits, so that it is told 503 `busy` rather than giving up with no answer, and above
/// the 5 s a statement waits for a lock by default, so that a directory that is only busy is
/// waited for. A server's start, and the commands, wait [`ACQUIRE_TIMEOUT`].
const DIRECTORY_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(8);
/// The longest one statement may run (waiting for a lock included), in milliseconds.
const STATEMENT_TIMEOUT_MS: u32 = 30_000;
/// How long a transaction may sit without a statement before the database ends it, in
/// milliseconds.
const IDLE_IN_TRANSACTION_MS: u32 = 60_000;
/// Connections each pool keeps open while idle (see [`PgStore::warm`]).
const WARM_CONNECTIONS: u32 = 1;
/// The node's own connection: a statement or a lock wait ends after this long (ms), below the
/// shortest `self_fence_after` (2 s), so that a heartbeat that cannot be written fails instead of
/// outliving the time the node has in hand.
const NODE_TIMEOUT_MS: u32 = 1_500;
/// How long opening the store waits for those connections.
const WARM_WAIT: Duration = Duration::from_secs(5);

/// Opens a connection of each of `pools` (kept by the pool), waiting at most `wait`; answers
/// whether every attempt ended in time (opened or failed).
async fn warm_within(pools: [&PgPool; 4], wait: Duration) -> bool {
    let open = |pool: &PgPool| {
        let pool = pool.clone();
        async move { drop(pool.acquire().await) }
    };
    let [a, b, c, d] = pools;
    let all = async {
        tokio::join!(open(a), open(b), open(c), open(d));
    };
    tokio::time::timeout(wait, all).await.is_ok()
}
/// Prepared statements kept per connection: every fixed statement of [`super::sql`] fits.
const STATEMENT_CACHE: usize = 256;

/// How many connections a [`PgStore`] holds, and how long its requests wait for a lock.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PgConfig {
    /// Connections for requests: half for their transactions, half for reads (at least one each).
    pub pool: u32,
    /// Connections for the journal writer, leases and snapshot rows (at least one).
    pub journal_pool: u32,
    /// How long a request's transaction waits for a row lock before it fails (`55P03`).
    pub lock_timeout: Duration,
    /// How long the journal's transaction waits for a row lock before it fails (`55P03`).
    pub journal_lock_timeout: Duration,
    /// What the database is for, which decides the migrations it gets.
    pub holds: Holds,
}

impl Default for PgConfig {
    fn default() -> Self {
        Self {
            pool: DEFAULT_POOL,
            journal_pool: DEFAULT_JOURNAL_POOL,
            lock_timeout: Duration::from_secs_f64(DEFAULT_LOCK_TIMEOUT),
            journal_lock_timeout: Duration::from_secs_f64(DEFAULT_JOURNAL_LOCK_TIMEOUT),
            holds: Holds::All,
        }
    }
}

impl PgConfig {
    /// As the settings say (`OSWX_COLLAB_DATABASE_POOL`, `_JOURNAL_POOL`, `_LOCK_TIMEOUT`).
    pub fn from_settings(settings: &crate::Settings) -> Self {
        Self {
            pool: settings.database_pool,
            journal_pool: settings.database_journal_pool,
            lock_timeout: Duration::from_secs_f64(settings.database_lock_timeout),
            journal_lock_timeout: Duration::from_secs_f64(settings.database_journal_lock_timeout),
            holds: Holds::All,
        }
    }
}

/// A PostgreSQL database. Cloning is cheap: clones share the pools.
#[derive(Clone)]
pub struct PgStore {
    /// Connections for requests' transactions ([`PgStore::begin_tx`]).
    transactions: PgPool,
    /// Connections for reads ([`PgStore::reader`]).
    reads: PgPool,
    /// Connections for the journal's transactions ([`PgStore::begin_journal_tx`]).
    journal: PgPool,
    /// One connection for the node's own row ([`PgStore::begin_node_tx`]): its heartbeats never
    /// wait behind the journal's batches.
    nodes: PgPool,
    /// How every connection is opened (for the migrations' own connection).
    options: Arc<PgConnectOptions>,
    migrator: &'static Migrator,
    /// What the database is for ([`PgConfig::holds`]).
    holds: Holds,
    /// Where it is, as errors and `Debug` say it ([`place`]).
    place: Arc<str>,
    /// Set for a split server's directory ([`PgStore::into_directory`]): when the log last said
    /// that no connection to it could be had.
    directory: Option<Arc<Mutex<Option<Instant>>>>,
}

/// How often at most the log says that no connection to the directory can be had.
const UNREACHED_AGAIN: Duration = Duration::from_secs(60);

/// (Never the URL: it holds the password.)
impl std::fmt::Debug for PgStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgStore")
            .field("database", &self.place)
            .field(
                "connections",
                &(self.transactions.size()
                    + self.reads.size()
                    + self.journal.size()
                    + self.nodes.size()),
            )
            .finish_non_exhaustive()
    }
}

impl PgStore {
    /// Opens the database at `url` with the pools `config` describes and brings its schema up to
    /// date: an empty database is always built; an older one is upgraded only when `auto_migrate`
    /// is true, and is otherwise an error telling the operator to run `migrate`; a newer one, or
    /// one this server did not write, is always an error ([`SchemaError`]).
    ///
    /// `url` is any PostgreSQL form [`parse_database_url`] accepts.
    pub async fn open(url: &str, auto_migrate: bool, config: PgConfig) -> Result<Self> {
        Self::open_with_migrations(url, auto_migrate, config, &MIGRATOR).await
    }

    /// [`PgStore::open`], and then the same for an extension's migrations
    /// ([`crate::ext::Extensions::migrations`]): applied to a database that was empty, and to an
    /// older one only when `auto_migrate` is true.
    pub async fn open_with_extension(
        url: &str,
        auto_migrate: bool,
        config: PgConfig,
        extension: &[crate::ext::Migration],
    ) -> Result<Self> {
        let store = Self::connect(url, config).await?;
        store.bring_up_to_date(auto_migrate, extension).await?;
        Ok(store)
    }

    /// [`PgStore::open`] with other migrations than the embedded ones (tests of the upgrade path,
    /// which need a "newer binary").
    #[doc(hidden)]
    pub async fn open_with_migrations(
        url: &str,
        auto_migrate: bool,
        config: PgConfig,
        migrator: &'static Migrator,
    ) -> Result<Self> {
        let mut store = Self::connect(url, config).await?;
        store.migrator = migrator;
        store.bring_up_to_date(auto_migrate, &[]).await?;
        Ok(store)
    }

    /// Opens the database at `url` without looking at its schema (for `migrate` and tools).
    pub async fn connect(url: &str, config: PgConfig) -> Result<Self> {
        let url = match parse_database_url(url)? {
            Database::Postgres(url) => url,
            Database::Sqlite(_) => bail!("not a PostgreSQL database URL"),
        };
        // (sqlx's error says what is wrong with the URL without repeating it: except for a value
        // it could not take, which in a badly encoded URL may be a piece of the password.)
        let plain = url_is_unambiguous(&url);
        let options = PgConnectOptions::from_str(&url)
            .map_err(|e| {
                if plain {
                    anyhow!("the PostgreSQL database URL cannot be read: {e}")
                } else {
                    anyhow!("the PostgreSQL database URL cannot be read ({UNENCODED})")
                }
            })?
            .statement_cache_capacity(STATEMENT_CACHE)
            .options([("default_transaction_isolation", "read committed")])
            .options([
                ("statement_timeout", STATEMENT_TIMEOUT_MS),
                (
                    "idle_in_transaction_session_timeout",
                    IDLE_IN_TRANSACTION_MS,
                ),
            ]);
        let for_transactions = (config.pool / 2).max(1);
        let for_reads = config.pool.saturating_sub(for_transactions).max(1);
        let pool = |connections: u32| {
            PgPoolOptions::new()
                .max_connections(connections.max(1))
                // (Kept by the pool from when it closes an idle connection on: see `warm`.)
                .min_connections(WARM_CONNECTIONS)
                .acquire_timeout(ACQUIRE_TIMEOUT)
        };
        let longest = Duration::from_secs_f64(MAX_LOCK_TIMEOUT);
        anyhow::ensure!(
            config.lock_timeout <= longest,
            "a lock timeout is at most {MAX_LOCK_TIMEOUT} s (statements end after {} s)",
            STATEMENT_TIMEOUT_MS / 1000
        );
        anyhow::ensure!(
            config.journal_lock_timeout <= Duration::from_secs_f64(MAX_JOURNAL_LOCK_TIMEOUT),
            "the journal's lock timeout is at most {MAX_JOURNAL_LOCK_TIMEOUT} s (a quarter of \
             the time a journal batch may take)"
        );
        let place: Arc<str> = if plain {
            place(&options).into()
        } else {
            UNENCODED.into()
        };
        let lock_timeout_ms = config.lock_timeout.as_millis().max(1);
        let journal_lock_timeout_ms = config.journal_lock_timeout.as_millis().max(1);
        // One connection made here and now shows whether the database answers, and says why not
        // at once (a pool would try again until its wait ran out). The pools open one each just
        // below and the rest as they are needed.
        let mut probe = options
            .connect()
            .await
            .map_err(|e| cannot_connect(&place, &e))?;
        // The lock timeouts are tried on it: a database that will not take them says so now.
        for ms in [lock_timeout_ms, journal_lock_timeout_ms] {
            sqlx::query(sqlx::AssertSqlSafe(format!("SET lock_timeout = {ms}")))
                .execute(&mut probe)
                .await
                .context("the database did not take the lock timeout")?;
        }
        let _ = probe.close().await;
        let transactions = pool(for_transactions)
            .connect_lazy_with(options.clone().options([("lock_timeout", lock_timeout_ms)]));
        let reads = pool(for_reads).connect_lazy_with(options.clone());
        let journal = pool(config.journal_pool).connect_lazy_with(
            options
                .clone()
                .options([("lock_timeout", journal_lock_timeout_ms)]),
        );
        let nodes = pool(1).connect_lazy_with(options.clone().options([
            ("lock_timeout", NODE_TIMEOUT_MS),
            ("statement_timeout", NODE_TIMEOUT_MS),
        ]));
        let store = Self {
            transactions,
            reads,
            journal,
            nodes,
            options: Arc::new(options),
            migrator: &MIGRATOR,
            holds: config.holds,
            directory: None,
            place,
        };
        store.warm().await;
        Ok(store)
    }

    /// Opens one connection of each pool now, waiting at most [`WARM_WAIT`]. Opening one takes
    /// tens of milliseconds (on Windows about 35 ms: a new server process, and the password
    /// exchange), which would otherwise land on the first request, or the first document opened
    /// (whose room lease is taken on the journal's connections). The pools keep
    /// [`WARM_CONNECTIONS`] open from then on: sqlx opens new ones when it closes idle ones, but
    /// not at the start. A pool that cannot open one now (or not in time: the server starts
    /// anyway, with a warning) opens it when it is first needed, as it would have.
    async fn warm(&self) {
        let pools = [&self.transactions, &self.reads, &self.journal, &self.nodes];
        if !warm_within(pools, WARM_WAIT).await {
            tracing::warn!(
                "the database's first connections took more than {} s to open: the server \
                 starts without them, and opens them when they are first needed",
                WARM_WAIT.as_secs()
            );
        }
    }

    /// A connection of its own for migrations, without the statement timeout (building an index
    /// on a large table takes as long as it takes).
    async fn unhurried(&self) -> Result<PgConnection> {
        // (The later of two settings of one option wins.)
        let unhurried = PgConnectOptions::clone(&self.options).options([
            ("statement_timeout", 0),
            ("idle_in_transaction_session_timeout", 0),
        ]);
        unhurried
            .connect()
            .await
            .map_err(|e| cannot_connect(&self.place, &e))
    }

    /// What the database is for.
    pub(crate) fn holds(&self) -> Holds {
        self.holds
    }

    /// The same database, taken to hold `holds` (to look at a database that turned out to be
    /// half of a split server).
    pub(crate) fn holding(&self, holds: Holds) -> Self {
        Self {
            holds,
            ..self.clone()
        }
    }

    /// The half of a split server that the record of migrations shows this database to be: one
    /// applied above one that is missing, whose scope says which half never gets it. A whole
    /// database, also one stopped between two migrations, has none missing below its newest.
    pub(crate) async fn half_by_record(&self) -> Result<Option<Holds>> {
        let applied: Vec<i64> = q::applied_checksums(&mut *self.reader().await?)
            .await?
            .into_iter()
            .map(|(version, _)| version)
            .collect();
        let newest = applied.iter().copied().max().unwrap_or(0);
        let mut half = None;
        for migration in super::held(self.migrator, Holds::All)? {
            if migration.version >= newest || applied.contains(&migration.version) {
                continue;
            }
            match super::scope_of(migration.sql.as_str(), migration.version)? {
                Scope::Region => half = Some(Holds::Directory),
                Scope::Directory => half = Some(Holds::Region),
                // Neither half lacks a step of both: this record is not a half's (another
                // application's, say, or a damaged one).
                Scope::Both => return Ok(None),
            }
        }
        Ok(half)
    }

    /// Whether the migration `version` has been applied to this database (to the schema in use).
    pub(crate) async fn has_applied(&self, version: i64) -> Result<bool> {
        let applied = q::applied_checksums(&mut *self.reader().await?).await?;
        Ok(applied.iter().any(|m| m.0 == version))
    }

    /// Applies the pending migrations on a connection of their own.
    async fn run_migrations(&self) -> Result<()> {
        let half = super::half_migrator(self.migrator, self.holds)?;
        let mut conn = self.unhurried().await?;
        let ran = half.as_ref().unwrap_or(self.migrator).run(&mut conn).await;
        let _ = conn.close().await;
        Ok(ran?)
    }

    /// Applies the extension migrations the database has not had, in one transaction on a
    /// connection of its own. The record is locked for the transaction, so that two servers
    /// started at once apply them once: the second waits, and then finds them applied.
    async fn run_extension_migrations(&self, extension: &[crate::ext::Migration]) -> Result<()> {
        let mut conn = self.unhurried().await?;
        let ran = async {
            let mut tx = sqlx::Connection::begin(&mut conn).await?;
            sqlx::query("LOCK TABLE extension_migrations IN ACCESS EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await?;
            q::apply_extension_migrations(&mut tx, extension, self.holds).await?;
            Ok(tx.commit().await?)
        }
        .await;
        let _ = conn.close().await;
        ran
    }

    /// Nothing to refuse: a second transaction of one task runs on another connection (see the
    /// module documentation).
    #[allow(clippy::unused_self, clippy::unnecessary_wraps)] // (the shape SQLite's guard has)
    fn refuse_nested(&self) -> Result<()> {
        Ok(())
    }

    /// A transaction with direct access to its connection (for tests and tools; handlers use
    /// [`Store::begin`]).
    pub async fn begin_tx(&self) -> Result<PgTx<'static>> {
        let begun = metrics::acquiring(DbPool::Transactions, self.transactions.begin()).await;
        Ok(PgTx {
            tx: self.connected(begun)?,
        })
    }

    /// [`Store::begin_journal`]: a transaction on the journal's own connections.
    pub async fn begin_journal_tx(&self) -> Result<PgTx<'static>> {
        Ok(PgTx {
            tx: metrics::acquiring(DbPool::Journal, self.journal.begin()).await?,
        })
    }

    /// A transaction on the connection of the node's own row (heartbeats, its state): not shared
    /// with the journal, and its statements end within [`NODE_TIMEOUT_MS`].
    pub async fn begin_node_tx(&self) -> Result<PgTx<'static>> {
        Ok(PgTx {
            tx: metrics::acquiring(DbPool::Nodes, self.nodes.begin()).await?,
        })
    }

    /// This database again, with pools of its own that wait `acquire` for a connection and, if
    /// `host` is given, connect there instead, with `password` if given (for tests of a database
    /// that cannot be reached).
    #[doc(hidden)]
    #[must_use]
    pub fn reopened(
        &self,
        host: Option<&str>,
        port: Option<u16>,
        password: Option<&str>,
        acquire: Duration,
    ) -> Self {
        let again = |of: &PgPool| {
            let mut options = (*of.connect_options()).clone();
            if let Some(host) = host {
                options = options.host(host);
            }
            if let Some(port) = port {
                options = options.port(port);
            }
            if let Some(password) = password {
                options = options.password(password);
            }
            of.options()
                .clone()
                .acquire_timeout(acquire)
                .connect_lazy_with(options)
        };
        Self {
            transactions: again(&self.transactions),
            reads: again(&self.reads),
            journal: again(&self.journal),
            nodes: again(&self.nodes),
            ..self.clone()
        }
    }

    /// How long each pool waits for a connection (for tests).
    #[doc(hidden)]
    #[must_use]
    pub fn acquire_timeouts(&self) -> [Duration; 4] {
        [&self.transactions, &self.reads, &self.journal, &self.nodes]
            .map(|pool| pool.options().get_acquire_timeout())
    }

    /// A connection for reads (each statement sees what was committed when it started).
    pub async fn reader(&self) -> Result<PoolConnection<Postgres>> {
        self.connected(metrics::acquiring(DbPool::Reads, self.reads.acquire()).await)
    }

    /// This database as a split server's directory: from here on its pools wait
    /// [`DIRECTORY_ACQUIRE_TIMEOUT`] for a connection (one that is already this is left as it
    /// is), and a failure to get a connection to it (by
    /// [`PgStore::reader`] or [`PgStore::begin_tx`]), whatever the reason, is
    /// [`DirectoryDown`], which routes answer 503 `busy`. Nothing was sent, so nothing was
    /// done. A failure later, a commit's above all, is left as it is: its outcome may be
    /// unknown.
    #[must_use]
    pub(crate) fn into_directory(self) -> Self {
        if self.directory.is_some() {
            return self;
        }
        let mut served = self.reopened(None, None, None, DIRECTORY_ACQUIRE_TIMEOUT);
        served.directory = Some(Arc::default());
        served
    }

    /// `got`, a connection or why there is none, as this database's errors are said.
    fn connected<T>(&self, got: sqlx::Result<T>) -> Result<T> {
        got.map_err(|e| {
            let Some(said) = &self.directory else {
                return e.into();
            };
            let mut said = said.lock().unwrap_or_else(PoisonError::into_inner);
            if said.is_none_or(|at| at.elapsed() >= UNREACHED_AGAIN) {
                *said = Some(Instant::now());
                // (A fixed phrase and where it is: never the URL, the user or the password.)
                tracing::warn!("the directory: {}", cannot_connect(&self.place, &e));
            }
            // (The driver's error goes no further: whoever logs this one would log what the
            // database said, which names the user.)
            anyhow::Error::new(DirectoryDown)
        })
    }

    /// This database as the extension's ([`crate::ext_db::ExtDb`]).
    pub(crate) fn ext_backend(&self) -> crate::ext_db::Backend {
        crate::ext_db::Backend::Postgres(self.clone())
    }

    /// Closes every connection.
    pub async fn close(&self) {
        self.reads.close().await;
        self.journal.close().await;
        self.nodes.close().await;
        self.transactions.close().await;
    }
}

/// What is said in place of where a database is when its URL does not say that reliably.
const UNENCODED: &str = "whose URL has a character that should be percent-encoded, so that where \
     it is is not said";

/// Where a database is, for an error message: never the user or the password.
fn place(options: &PgConnectOptions) -> String {
    format!(
        "{} on {}:{}",
        options.get_database().unwrap_or("(the default database)"),
        options.get_host(),
        options.get_port()
    )
}

/// The error for a connection that could not be made: a fixed phrase for the kind of failure and
/// where the database is. What the database or the driver said is left out: it names the user
/// (`password authentication failed for user "…"`).
fn cannot_connect(place: &str, err: &sqlx::Error) -> anyhow::Error {
    let code = err
        .as_database_error()
        .and_then(|e| e.code().map(|c| c.into_owned()));
    let why = match (err, code.as_deref()) {
        (_, Some(code)) if code.starts_with("28") => "the user or password was refused",
        (_, Some("3D000")) => "there is no such database",
        (_, Some("53300")) => "the database has no connection to spare",
        (sqlx::Error::Io(_), _) => "the database server cannot be reached",
        (sqlx::Error::Tls(_), _) => "a secure connection could not be made",
        (sqlx::Error::PoolTimedOut, _) => "the database server did not answer in time",
        _ => "the connection failed",
    };
    anyhow!("cannot open the database {place}: {why}")
}

/// A transaction, or a savepoint within one.
#[derive(Debug)]
pub struct PgTx<'c> {
    tx: Transaction<'c, Postgres>,
}

impl PgTx<'_> {
    /// The transaction's connection. Every query of a [`Tx`] method runs through this.
    pub fn conn(&mut self) -> &mut PgConnection {
        &mut self.tx
    }

    /// A savepoint within this transaction, with direct access to its connection.
    pub async fn savepoint_tx(&mut self) -> Result<PgTx<'_>> {
        Ok(PgTx {
            tx: (&mut self.tx).begin().await?,
        })
    }

    /// Makes the writes permanent (for a savepoint: part of the enclosing transaction).
    pub async fn commit_tx(self) -> Result<()> {
        Ok(self.tx.commit().await?)
    }

    /// Undoes the writes.
    pub async fn rollback_tx(self) -> Result<()> {
        Ok(self.tx.rollback().await?)
    }
}

super::shared::store_impl!(PgStore, PgTx, PgConnection, postgres);

#[cfg(test)]
mod tests {
    use super::*;

    /// A password with a character that should have been percent-encoded ends the URL's host
    /// part early, and the rest of it reads as a port, a database or a parameter: neither the
    /// error nor `Debug` says any of it. (Port 1: nothing listens.)
    #[tokio::test]
    async fn a_badly_encoded_password_is_in_no_error() {
        for url in [
            "postgres://ada:1/Hunter2@127.0.0.1:1/db",
            "postgres://ada:1?Hunter2@127.0.0.1:1/db",
            "postgres://ada:1#Hunter2@127.0.0.1:1/db",
            "postgres://ada:Hunter2/x@127.0.0.1:1/db",
            "postgres://ada:x@127.0.0.1:1/Hunter2@db",
            "postgres://ada:p@127.0.0.1:1/Hunter2@127.0.0.1:1/db",
            "postgres://ada:1/Hunter2@127.0.0.1:1/db?sslmode=Hunter2",
        ] {
            let said = match PgStore::connect(url, PgConfig::default()).await {
                Ok(store) => format!("{store:?}"),
                Err(e) => format!("{e:#} {e:?}"),
            };
            assert!(!said.contains("Hunter2"), "{url}: {said}");
        }
        // A URL that is as it should be still says where the database is.
        let e = PgStore::connect("postgres://ada:p%2F1@127.0.0.1:1/db", PgConfig::default())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("db on 127.0.0.1:1"), "{e}");
    }

    /// A database that takes the connection and never answers does not hold up the start: the
    /// first connections are given up after the wait.
    #[tokio::test]
    async fn warming_gives_up_on_a_database_that_never_answers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let options = PgConnectOptions::new()
            .host("127.0.0.1")
            .port(port)
            .username("nobody")
            .database("nothing");
        let pool = || {
            PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(ACQUIRE_TIMEOUT)
                .connect_lazy_with(options.clone())
        };
        let (a, b, c, d) = (pool(), pool(), pool(), pool());
        let started = std::time::Instant::now();
        assert!(!warm_within([&a, &b, &c, &d], Duration::from_millis(200)).await);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        // Nothing half-open is kept: the connections are opened afresh when first needed.
        for pool in [&a, &b, &c, &d] {
            assert_eq!(pool.size(), 0);
        }
    }
}
