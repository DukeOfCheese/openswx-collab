//! The database, behind one trait so SQLite and PostgreSQL share the handlers.
//!
//! Handlers hold an `Arc<dyn Store>` ([`crate::AppState::store`]). Reads go through [`Store`];
//! writes go through a transaction, [`Tx`], which [`Store::begin`] opens.
//!
//! What belongs to an account and not to an organisation (accounts, sessions, codes, resets,
//! sign-in limits) is apart, on [`AccountStore`] ([`crate::AppState::accounts`]) and [`AccountTx`],
//! so that it can live in a database of its own. A [`Store`] reads of `users` only what a region
//! needs ([`Store::person_by_id`], [`Tx::lock_person`], and the joins that show names). A request
//! that changes both sides takes one transaction for both ([`crate::AppState::begin_pair`]); one
//! that touches one side opens one.
//!
//! # Adding a query
//!
//! Every query is added the same way, in five places:
//!
//! 1. **SQL text**: a `pub const` in [`sql`]. Portable SQL only (`$1, $2, …` placeholders, no
//!    dialect functions), so both stores run the same text. A statement that locks rows (see
//!    "Isolation and locks" below) goes in [`sql`]'s `dialects!` list instead, with its text for
//!    each database. Text is ordered `COLLATE "C"` on PostgreSQL (the migration declares every
//!    text column so), which is the byte order SQLite sorts in.
//! 2. **Row type** (for a query that returns rows): a plain struct in this file deriving
//!    `sqlx::FromRow`, one field per selected column, same names. The derive generates the row
//!    mapping for both databases at build time without a database. Column types map one way only:
//!    `VARCHAR`/`TEXT` → `String`, `BIGINT` → `i64` (never declare `INTEGER`: PostgreSQL would decode
//!    it as `i32`), `DOUBLE PRECISION` (epoch seconds) → `f64`, `BOOLEAN` → `bool` (SQLite stores
//!    0/1 and sqlx decodes it as `bool`), MessagePack `BLOB`/`BYTEA` → `Vec<u8>`, JSON → `String`
//!    (parse it with `serde_json` where it is used). `NULL`-able columns are `Option<_>`.
//! 3. **Trait method**, one per query:
//!    - a read used outside a transaction goes on [`Store`] (`&self`);
//!    - a write, or a read that must see or be atomic with a transaction's writes, goes on [`Tx`]
//!      (`&mut self`). Put it on both if both are needed;
//!    - over the account tables, the same on [`AccountStore`] and [`AccountTx`].
//!
//!    Arguments are borrowed (`&str`, `&[u8]`); ids are [`Id`]; times come from
//!    [`crate::Clock::now`], passed in by the caller (the store never reads the system time); new ids
//!    come from [`new_id`].
//! 4. **Body**, once for both databases, in `shared.rs` (`store_impl!`, which `sqlite.rs` and
//!    `postgres.rs` each expand for their connection type): one `async fn` in its `q` module
//!    taking `&mut $Conn`, which binds the arguments with `sqlx::query(sql::X).bind(..)` /
//!    `query_as::<_, Row>` / `query_scalar`; and the trait impls, one line each, calling it with
//!    a reader connection (`Store`) or the transaction's connection, always through `self.conn()`
//!    (`Tx`), which on SQLite keeps the re-entrancy guard on the task using the transaction.
//!
//!    An `INSERT` lists every column and binds a value for each. The `DEFAULT`s in the schema exist
//!    for imports and hand-written rows, not for handlers: the handler decides every value.
//! 5. **Test double**: add the delegating line to `FlakyStore` / `FlakyTx` in
//!    `tests/common/mod.rs` (the compiler insists).
//!
//! Every test of a write reads the row back through [`Store`] after the request (or after
//! `commit`), so that a write that never reached the database fails the test.
//!
//! # Transactions
//!
//! ```ignore
//! let mut tx = state.store.begin().await?;
//! tx.insert_project(&project_id, &org_id, name, now).await?;
//! tx.add_project_member(&project_id, &user_id, "owner").await?;
//! tx.commit().await?; // dropping `tx` without committing rolls everything back
//! ```
//!
//! A savepoint is a transaction inside a transaction: committing it keeps its writes in the outer
//! transaction, rolling it back (or dropping it) undoes only its writes. The journal writer uses one
//! per document so that one bad record does not lose a whole batch:
//!
//! ```ignore
//! let mut tx = state.store.begin().await?;
//! for record in batch {
//!     let mut sp = tx.savepoint().await?;
//!     match sp.insert_change(&record).await {
//!         Ok(()) => sp.commit().await?,
//!         Err(e) => { sp.rollback().await?; refuse(record, e); }
//!     }
//! }
//! tx.commit().await?;
//! ```
//!
//! Rules:
//! - On SQLite only one write transaction runs at a time (the store queues the others), and on
//!   PostgreSQL a transaction holds row locks others wait for, so keep transactions short and
//!   never `.await` anything slow (network, blobs, other rooms) inside one.
//! - Never call [`Store::begin`] while the same task holds a [`Tx`], directly or in a helper: on
//!   SQLite it would wait for itself, and the store refuses it at once with "begin() called while
//!   this task holds a transaction; use savepoint()"; on PostgreSQL the two transactions can wait
//!   for each other's locks. Pass the `Tx` to the helper, or use a savepoint. (One false
//!   positive on SQLite: two independent transactional futures joined in one task with
//!   `join!`/`select!` get that error instead of queueing; spawn them as tasks. See `sqlite.rs`.)
//! - A statement that fails ends the transaction on PostgreSQL (every later statement in it is
//!   refused): never go on after an error, except by rolling back a savepoint the statement ran
//!   in. Statements that may meet a taken key say `ON CONFLICT … DO NOTHING` and answer `false`.
//! - [`Store`] methods only read. A write is a [`Tx`] method, never a "single statement" `Store`
//!   method that takes the writer behind the caller's back.
//! - A [`Store`] read made while holding a [`Tx`] does not see the transaction's uncommitted writes.
//!   If it must, the read belongs on [`Tx`].
//!
//! # Isolation and locks
//!
//! SQLite runs one write transaction at a time, so a transaction there can check something and
//! then write, and nothing changes in between. PostgreSQL runs them side by side, at **READ
//! COMMITTED** (the store sets it on every connection): each statement sees what was committed
//! when it started, and a statement that has to wait for another transaction's row lock goes on
//! with the row as that transaction left it. The server's transactions are written for exactly
//! that ("mark the part deleted, which waits for a journal batch that locked its row, *then* ask
//! whether an assembly uses it"). Under REPEATABLE READ or SERIALIZABLE that second statement
//! would instead fail, and the whole request would have to run again, which handlers (their
//! checks, hooks and replies spread around the transaction) are not built for.
//!
//! What the single writer gave for free is kept by taking a lock before the check. The lock
//! methods of [`Tx`] end in `FOR UPDATE` on PostgreSQL and are plain reads on SQLite
//! ([`sql::postgres`], [`sql::sqlite`]):
//!
//! | checked, then written | protected by |
//! |---|---|
//! | an account that is being deleted gains no membership, and one link resets a password | [`Tx::lock_person`] before a membership is made (`create_org`, `accept_invite`), [`AccountTx::lock_user`] before a reset link is replaced |
//! | no account yet → the first is the server admin (password and provider registration) | [`AccountTx::user_count`] takes the accounts lock when it counts none, and counts again |
//! | the last active admin stays; an organisation keeps an owner (account deletion) | [`AccountTx::lock_accounts`], [`AccountTx::lock_user`], then [`Tx::lock_org`] on each of its organisations |
//! | an address has one account | the unique index; the route answers its 409 on [`is_unique_violation`] |
//! | a provider identity signs in to one account | the primary key; a sign-in tries again, a link answers its 409 |
//! | an account keeps a way in (removing a provider), links an identity once | [`AccountTx::lock_user`] |
//! | members ≤ what the seat hook approved (accepting an invite, any route) | [`Tx::lock_org`] before the count |
//! | an organisation keeps an owner (role change, removal) | [`Tx::lock_org`] (in `recheck_org`) |
//! | a role in a project is given once; the folder tree has no cycle and a bounded depth; every other check a route makes in an organisation, project or document before writing | [`Tx::lock_org`] (in `recheck_org`, `recheck_project`, `recheck_document`): transactions that change one organisation run one at a time |
//! | an invite, a reset link, a sign-in state or code is used once | one `UPDATE … WHERE unused` / `DELETE … RETURNING` |
//! | a version name is unique in its document; a change id is written once | `ON CONFLICT DO NOTHING` |
//! | a document has one lease row | `ON CONFLICT DO NOTHING` ([`Tx::insert_room_lease`]), then the row that is there is taken |
//! | a journal row is the next of its document, written under the lease's epoch | the journal locks the document's row and its lease row before it reads either ([`Tx::lock_documents`], [`Tx::lock_room_lease`]) |
//! | a part an assembly newly uses is not deleted, and a deleted part has no user | [`Tx::lock_live_document`] against the deletion's own update of the row |
//!
//! ## Deleting much
//!
//! No transaction removes an unbounded number of rows. Deleting a project or an organisation
//! **marks** it and its documents deleted in a few statements ([`Tx::mark_project_deleted`],
//! [`Tx::mark_org_deleted`]); every query but the purger's then leaves them out, and the journal
//! refuses their documents. The rows go afterwards, a bounded chunk a transaction
//! ([`crate::purge`]). So no document row is held across a long cascade, on either database.
//!
//! ## Requests queue in the server
//!
//! Requests that change one organisation would queue on its row lock, each holding a connection.
//! They queue in the process instead, before they open a transaction ([`crate::org_queue`]): the
//! row lock is still what makes them safe, the queue is what keeps the waiters from using the
//! connections up.
//!
//! ## Lock order
//!
//! A transaction that takes more than one of these takes them in this order, and several of one
//! kind in ascending id order, so that no two transactions wait for each other:
//!
//! 0. on a split server's directory, the region's `region_cursors` row
//!    ([`AccountTx::lock_region_cursor`]);
//! 1. the accounts lock ([`AccountTx::lock_accounts`], or [`AccountTx::user_count`] counting
//!    none);
//! 2. account rows ([`AccountTx::lock_user`], [`Tx::lock_person`]);
//! 3. organisation rows ([`Tx::lock_org`]);
//! 4. document rows ([`Tx::lock_documents`], [`Tx::lock_live_document`],
//!    [`Tx::mark_project_documents_deleted`], [`Tx::move_folder_documents`], or changing one);
//! 5. room lease rows ([`Tx::lock_room_lease`], [`Tx::take_room_lease`]);
//! 6. everything else (journal rows, references, versions, memberships, folders, sessions …):
//!    rows no transaction holds while it waits for a lock above;
//! 7. the directory's events ([`AccountTx::insert_directory_events`]), last: who holds it waits
//!    for nothing more.
//!
//! **Two databases** (a split server). Neither sees a deadlock that goes through both, so the
//! order holds across them: a transaction never waits for a lock of the directory while one in a
//! region holds a lock (it may only try, [`AccountTx::try_lock_user`]). A request that needs both
//! locks the account in the directory first and keeps that until the region has committed
//! ([`crate::directory`]). One exception: registering and browser sign-in write rows of their own
//! and their events in the directory after locking the organisation in the region; they may wait
//! there for the events' lock, whose holder waits for nothing more. The pools of connections
//! follow the same order: nothing waits for a connection of the directory's transactions while
//! holding one of the region's.
//!
//! Two rare circles remain where a split server's region applies the directory's events
//! ([`crate::directory::tail`]). Freeing an address locks another account's row
//! ([`Tx::free_address_of_other_copies`]), out of id order; and emptying two accounts in one
//! transaction can cross a journal batch that refers to both. PostgreSQL ends one side, and the
//! job, which wrote nothing, runs again.
//!
//! So a deletion that cascades (a project, an organisation) first locks every document row it
//! will remove, in id order ([`Tx::lock_documents`]), and the journal first locks the rows of
//! every document its batch writes to and every part its assembly changes chose. Account and
//! document rows are locked `FOR NO KEY UPDATE`: a row that merely refers to them (a session, a
//! journal row, a lease) can be inserted meanwhile, which keeps those inserts out of the order.
//!
//! Should two transactions wait for each other all the same, PostgreSQL ends one of them after a
//! second (`40P01`). And a request's transaction that waits more than a few seconds for a lock
//! (the organisation is busy with a long deletion, say) is ended too (`55P03`), so that waiting
//! requests cannot hold every connection. Nothing is retried inside the server: a REST request is
//! answered 409 [`crate::error::TRY_AGAIN`] ([`is_conflict`]) and can be sent again. The journal
//! has connections of its own ([`Store::begin_journal`]) with a short lock timeout of their own
//! (`DATABASE_JOURNAL_LOCK_TIMEOUT`, 2 s): a batch that times out on one document's row falls
//! back to writing its documents one at a time, so that only the blocked document's records are
//! answered `Unknown` (and its room reloads from the store), never the whole batch's.

pub mod postgres;
mod shared;
pub mod sql;
pub mod sqlite;

use async_trait::async_trait;
use std::fmt;
use std::sync::Arc;

use sqlx::migrate::{Migration, Migrator};

use crate::directory::index::IndexChange;
use crate::ext::Scope;

pub use postgres::{PgStore, PgTx};
pub use sqlite::{SqliteStore, SqliteTx};

/// A database id: 32 lower-case hex characters.
pub type Id = String;

/// The database's own error inside `err`, if that is what it is.
fn database_error(err: &anyhow::Error) -> Option<&dyn sqlx::error::DatabaseError> {
    err.chain()
        .find_map(|cause| cause.downcast_ref::<sqlx::Error>())
        .and_then(sqlx::Error::as_database_error)
}

/// Whether `err` is the database refusing a row because a unique key is taken (PostgreSQL's
/// `23505`, SQLite's `SQLITE_CONSTRAINT_UNIQUE` and `_PRIMARYKEY`): on PostgreSQL, where
/// transactions run side by side, what a check made earlier in the transaction could not see.
/// The transaction is over (PostgreSQL refuses every further statement in it); drop it.
pub fn is_unique_violation(err: &anyhow::Error) -> bool {
    database_error(err).is_some_and(sqlx::error::DatabaseError::is_unique_violation)
}

/// Whether `err` is PostgreSQL refusing a text value that holds the zero character (`22021`),
/// which its text cannot store or even be asked about. SQLite takes such text; the routes refuse
/// it in what they store ([`crate::error::ZERO_CHARACTER`]) so that both databases hold the same,
/// and this tells the rest (a lookup by such an id) apart from a failure of the server.
pub fn is_zero_character(err: &anyhow::Error) -> bool {
    database_error(err).is_some_and(|e| e.code().as_deref() == Some("22021"))
}

/// Whether `err` is the database ending a transaction because of another one: a deadlock
/// (`40P01`), a serialization failure (`40001`), or a row lock it waited too long for (`55P03`,
/// the lock timeout of requests' transactions on PostgreSQL). Nothing was written; the same request
/// can be made again, and routes answer it with 409 ([`crate::error::TRY_AGAIN`]).
///
/// A taken key ([`is_unique_violation`]) is not one of these: a route that expects one answers it
/// itself, and one nobody expected is a fault of the server (500), not something to try again.
pub fn is_conflict(err: &anyhow::Error) -> bool {
    database_error(err)
        .is_some_and(|e| matches!(e.code().as_deref(), Some("40P01" | "40001" | "55P03")))
}

/// Whether `err` is PostgreSQL giving up on a lock it waited too long for (`55P03`).
pub(crate) fn is_lock_timeout(err: &anyhow::Error) -> bool {
    database_error(err).is_some_and(|e| e.code().as_deref() == Some("55P03"))
}

/// Whether `err` is the database not getting to the work in time: no connection was free within
/// the pool's wait (30 s), or a statement ran into PostgreSQL's statement timeout (`57014`).
/// Routes answer it with 503 ([`crate::error::BUSY`]).
pub fn is_busy(err: &anyhow::Error) -> bool {
    err.chain()
        .filter_map(|cause| cause.downcast_ref::<sqlx::Error>())
        .any(|e| matches!(e, sqlx::Error::PoolTimedOut))
        || database_error(err).is_some_and(|e| e.code().as_deref() == Some("57014"))
}

/// A new random id: 32 lower-case hex characters (a v4 UUID without dashes, as the Python server's
/// `uuid4().hex`).
pub fn new_id() -> Id {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Which migrations a database has had, against the ones this binary carries. Versions are the
/// numbers that start the file names in `migrations/<dialect>/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaStatus {
    /// The highest version applied, or `None` for a database that has none (an empty one). For
    /// one half of a split server it can exceed `latest`: a database that was whole has had the
    /// other half's migrations too.
    pub current: Option<i64>,
    /// The highest version this binary knows; for a half, of its own migrations only.
    pub latest: i64,
    /// Versions this binary knows that the database has not had, in order; for a half, of its
    /// own migrations only.
    pub pending: Vec<i64>,
    /// Versions the database has had that this binary does not know: it was written by a newer
    /// version of the server.
    pub unknown: Vec<i64>,
}

impl SchemaStatus {
    /// The status of a database that has had the `applied` versions, for a binary that carries the
    /// `known` ones.
    pub fn compare(applied: &[i64], known: &[i64]) -> Self {
        let mut pending: Vec<i64> = known
            .iter()
            .copied()
            .filter(|v| !applied.contains(v))
            .collect();
        pending.sort_unstable();
        let mut unknown: Vec<i64> = applied
            .iter()
            .copied()
            .filter(|v| !known.contains(v))
            .collect();
        unknown.sort_unstable();
        Self {
            current: applied.iter().copied().max(),
            latest: known.iter().copied().max().unwrap_or(0),
            pending,
            unknown,
        }
    }

    /// [`SchemaStatus::compare`] for a database that is to have only the `held` of the `known`
    /// versions: one it has beside those is not unknown (a whole database opened as a half).
    pub(crate) fn compare_held(applied: &[i64], held: &[i64], known: &[i64]) -> Self {
        let mut status = Self::compare(applied, held);
        status.unknown.retain(|v| !known.contains(v));
        status
    }

    /// The schema is exactly what this binary expects.
    pub fn is_current(&self) -> bool {
        self.pending.is_empty() && self.unknown.is_empty()
    }
}

/// What a database is for: what it holds says which migrations it gets (each declares a
/// [`Scope`]). One database is [`Holds::All`]; a split server has a directory (accounts and what
/// every region agrees on) and a database for each region (organisations and documents).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Holds {
    #[default]
    All,
    Directory,
    Region,
}

impl Holds {
    /// Whether a migration of `scope` belongs in such a database.
    pub fn includes(self, scope: Scope) -> bool {
        match self {
            Self::All => true,
            Self::Directory => scope != Scope::Region,
            Self::Region => scope != Scope::Directory,
        }
    }
}

/// The scope a migration of the server's own declares: `0001` to `0004` (released before there
/// were scopes) are [`Scope::Both`]; every later one says so on its first line.
pub fn scope_of(sql: &str, version: i64) -> anyhow::Result<Scope> {
    if version <= 4 {
        return Ok(Scope::Both);
    }
    let line = sql.lines().next().unwrap_or_default().trim_end();
    [Scope::Both, Scope::Directory, Scope::Region]
        .into_iter()
        .find(|scope| line.strip_prefix("-- scope: ") == Some(scope.as_str()))
        .ok_or_else(|| {
            anyhow::anyhow!("migration {version} does not declare its scope on its first line")
        })
}

/// The migrations of `migrator` that a database which `holds` this is to have.
pub(crate) fn held(migrator: &Migrator, holds: Holds) -> anyhow::Result<Vec<&Migration>> {
    let mut found = Vec::new();
    for migration in migrator.iter() {
        if migration.migration_type.is_down_migration() {
            continue;
        }
        // (One database takes every migration, whatever it declares.)
        if holds == Holds::All
            || holds.includes(scope_of(migration.sql.as_str(), migration.version)?)
        {
            found.push(migration);
        }
    }
    Ok(found)
}

/// For a database that is one half: a migrator with only its migrations, to run in place of
/// `migrator`. `None` for a whole database, which runs `migrator` itself. The half's ignores
/// applied migrations it does not carry (the other half's, in a database that was whole):
/// [`SchemaStatus`], not sqlx, is what refuses a newer schema.
pub(crate) fn half_migrator(migrator: &Migrator, holds: Holds) -> anyhow::Result<Option<Migrator>> {
    if holds == Holds::All {
        return Ok(None);
    }
    let held = held(migrator, holds)?.into_iter().cloned().collect();
    let mut migrator = Migrator::with_migrations(held);
    migrator.set_ignore_missing(true);
    Ok(Some(migrator))
}

/// Which of an extension's migrations ([`crate::ext::Extensions::migrations`]) a database has
/// had. They are applied in the extension's order, after the server's own, and recorded in
/// `extension_migrations` under their place in that order, counted from 1. A database that is one
/// half of a split server has only the steps of its scope, under the places they have in the whole
/// list; `applied` and `known` count those.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExtensionSchema {
    /// How many the database has had.
    pub applied: usize,
    /// How many this binary's extension carries.
    pub known: usize,
}

/// The SQL and scope of each of an extension's migrations, in order.
pub(crate) fn steps(migrations: &[crate::ext::Migration]) -> Vec<(&'static str, Scope)> {
    migrations.iter().map(|m| (m.sql, m.scope)).collect()
}

impl ExtensionSchema {
    /// How many this binary carries that the database has not had.
    pub fn pending(&self) -> usize {
        self.known.saturating_sub(self.applied)
    }

    /// How many the database has had that this binary does not carry.
    pub fn unknown(&self) -> usize {
        self.applied.saturating_sub(self.known)
    }

    /// The SHA-256 of a migration's text, as it is recorded.
    pub fn checksum(migration: &str) -> String {
        use sha2::Digest as _;
        hex::encode(sha2::Sha256::digest(migration.as_bytes()))
    }

    /// The status of a database whose record holds `applied` (version and checksum, by
    /// version), for an extension that carries `migrations`. An error when the record is not
    /// the versions 1, 2, … without a gap, or when a migration the database has had is not the
    /// one the extension carries in that place ([`SchemaError::ExtensionChanged`]).
    pub fn compare(applied: &[(i64, String)], migrations: &[&str]) -> Result<Self, SchemaError> {
        // (A whole database: neither the scopes nor what is held is looked at.)
        let applied: Vec<_> = applied
            .iter()
            .map(|(version, checksum)| (*version, checksum.clone(), String::new()))
            .collect();
        let all: Vec<_> = migrations.iter().map(|&sql| (sql, Scope::Both)).collect();
        Self::compare_held(&applied, &all, Holds::All)
    }

    /// [`ExtensionSchema::compare`] for a database that may be one half of a split server: each
    /// of `migrations` comes with its scope, and `applied` with the scope recorded. The record
    /// may hold the other half's too (a database that was whole has had them), but none of its
    /// own may be missing before a later one. A half also refuses a step recorded under another
    /// scope than it declares now; a whole database does not look (rows from before there were
    /// scopes all say `both`).
    pub(crate) fn compare_held(
        applied: &[(i64, String, String)],
        migrations: &[(&str, Scope)],
        holds: Holds,
    ) -> Result<Self, SchemaError> {
        // The places (counted from 0) seen so far, and the first one not yet looked at.
        let (mut had, mut next) = (0, 0);
        for (version, checksum, recorded) in applied {
            let place = usize::try_from(*version)
                .ok()
                .and_then(|v| v.checked_sub(1))
                .filter(|&place| place >= next)
                .ok_or(SchemaError::ExtensionRecord)?;
            let skipped = &migrations[next.min(migrations.len())..place.min(migrations.len())];
            // A whole database has no gaps, not even past what this binary knows.
            if skipped.iter().any(|&(_, scope)| holds.includes(scope))
                || (holds == Holds::All && place != next)
            {
                return Err(SchemaError::ExtensionRecord);
            }
            match migrations.get(place) {
                Some(&(sql, scope)) => {
                    if Self::checksum(sql) != *checksum
                        || (holds != Holds::All && scope.as_str() != recorded)
                    {
                        return Err(SchemaError::ExtensionChanged { version: *version });
                    }
                    had += usize::from(holds.includes(scope));
                }
                // Of a newer version of the extension.
                None => had += 1,
            }
            next = place + 1;
        }
        let known = migrations
            .iter()
            .filter(|&&(_, scope)| holds.includes(scope))
            .count();
        Ok(Self {
            applied: had,
            known,
        })
    }
}

/// How a message says where a schema is.
pub(crate) fn at_version(current: Option<i64>) -> String {
    current.map_or_else(|| "no version".to_owned(), |v| format!("version {v}"))
}

/// Why a database cannot be used as it is.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaError {
    /// The schema is older than this binary and upgrading on start is turned off.
    #[error(
        "the database schema is at {}, this server needs version {latest}; run \
         `openswx-collab-server migrate` (or set OSWX_COLLAB_AUTO_MIGRATE=1) to upgrade it",
        at_version(*.current)
    )]
    Outdated { current: Option<i64>, latest: i64 },
    /// The database has migrations this binary does not know.
    #[error(
        "the database was written by a newer version of the server (it has migration {unknown:?}, \
         this server knows up to {latest}); run that version or a later one"
    )]
    Newer { unknown: Vec<i64>, latest: i64 },
    /// A migration the database has had is not the one this binary carries under that version: a
    /// released migration was edited.
    #[error(
        "migration {version} has changed since it was applied to this database; released \
         migrations must never be edited (add a new one instead)"
    )]
    Changed { version: i64 },
    /// The database has tables but no record of this server's migrations.
    #[error(
        "the database has tables but was not written by this server (no migration record); a \
         database of the Python server must be imported, not opened"
    )]
    Foreign,
    /// The extension has migrations the database has not had and upgrading on start is turned
    /// off.
    #[error(
        "the database has had {applied} of this server's {known} extension migrations; run \
         `openswx-collab-server migrate` (or set OSWX_COLLAB_AUTO_MIGRATE=1) to apply the rest"
    )]
    ExtensionOutdated { applied: usize, known: usize },
    /// The database has had more extension migrations than this binary's extension carries.
    #[error(
        "the database was written by a newer version of the server's extension (it has had \
         {applied} extension migrations, this server knows {known}); run that version or a later \
         one"
    )]
    ExtensionNewer { applied: usize, known: usize },
    /// An extension migration the database has had is not the one this binary carries in that
    /// place.
    #[error(
        "extension migration {version} has changed since it was applied to this database; \
         released migrations must never be edited (add a new one instead)"
    )]
    ExtensionChanged { version: i64 },
    /// The record of the extension's migrations has a gap the database should not have: it is
    /// not the versions 1, 2, … (for a half: not all of its own steps) up to the last.
    #[error(
        "the database's record of extension migrations is damaged: a step is missing before a \
         recorded one (or the database is one half of a split server, which this server was not \
         told)"
    )]
    ExtensionRecord,
}

/// An account (`users`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct User {
    pub id: Id,
    /// Normalised by [`crate::security::clean_email`]; unique.
    pub email: String,
    pub name: String,
    /// `None` for an account that signs in only through a provider.
    pub password_hash: Option<String>,
    pub is_server_admin: bool,
    pub disabled: bool,
    pub email_verified: bool,
    pub created_at: f64,
    pub deleted_at: Option<f64>,
}

impl User {
    /// Whether this account may sign in at all: it is neither disabled nor deleted.
    pub fn active(&self) -> bool {
        !self.disabled && self.deleted_at.is_none()
    }
}

/// A signed-in device (`sessions`). Only the token's hash is stored.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Session {
    pub token_hash: String,
    pub user_id: Id,
    pub created_at: f64,
    pub expires_at: f64,
    pub label: String,
}

/// A password reset link (`password_resets`). Only the token's hash is stored.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct PasswordReset {
    pub token_hash: String,
    pub user_id: Id,
    pub expires_at: f64,
}

/// A Google or GitHub account that signs in to an account here (`oauth_identities`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct OAuthIdentity {
    /// `google` or `github`.
    pub provider: String,
    /// The provider's id for the person (Google's `sub`, GitHub's numeric `id`).
    pub subject: String,
    pub user_id: Id,
}

/// A browser sign-in that has started and not yet come back from the provider (`oauth_states`).
/// Only the state value's hash is stored.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct OAuthState {
    pub state_hash: String,
    pub provider: String,
    /// The app's loopback address the browser is sent back to.
    pub redirect_uri: String,
    /// The hash of the invite token the sign-in carries, if any.
    pub invite: Option<String>,
    /// The SHA-256 (lower-case hex) of the app's `code_verifier`.
    pub challenge: String,
    /// The account adding this provider, for a link (`None` for a sign-in).
    pub link_user_id: Option<Id>,
    pub expires_at: f64,
}

/// A one-time code the browser brought back to the app (`login_codes`). Only its hash is stored.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct LoginCode {
    pub code_hash: String,
    /// The account it signs in to, or (a link) the account that asked to add the provider.
    pub user_id: Id,
    /// The SHA-256 (lower-case hex) of the app's `code_verifier`.
    pub challenge: String,
    /// For a link: the provider, its subject and the address it gave (cleaned, if verified).
    pub link_provider: Option<String>,
    pub link_subject: Option<String>,
    pub link_email: Option<String>,
    pub expires_at: f64,
}

/// An organisation (`orgs`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Org {
    pub id: Id,
    pub name: String,
    pub created_at: f64,
}

/// Someone's membership of an organisation (`org_members`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct OrgMember {
    pub org_id: Id,
    pub user_id: Id,
    /// `owner`, `admin` or `member` ([`crate::security::OrgRole`]).
    pub role: String,
    pub created_at: f64,
}

/// One of an account's organisations, as `GET /api/orgs` lists it.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct OrgSummary {
    pub id: Id,
    pub name: String,
    /// The account's role in it.
    pub role: String,
    /// How many members it has.
    pub members: i64,
}

/// An organisation of an account, as the directory's index has it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct DirectoryOrg {
    pub id: Id,
    pub name: String,
    /// The account's role in it.
    pub role: String,
    /// The region it is in; `None` for one from before the server was split.
    pub region: Option<String>,
    /// How many members the index gives it.
    pub members: i64,
}

/// What [`AccountStore::directory_events_after`] read.
#[derive(Debug, Clone, PartialEq)]
pub struct DirectoryEvents {
    /// The last id the table's sequence has given out, whether or not its row is still there (or
    /// ever committed); 0 when it has given none.
    pub given: i64,
    pub events: Vec<DirectoryEventRow>,
}

/// A row of `directory_events` ([`crate::directory::events`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct DirectoryEventRow {
    pub id: i64,
    /// The region it is for; `None`: every region.
    pub region: Option<String>,
    pub kind: String,
    pub payload: String,
    pub created_at: f64,
}

/// An organisation the directory's index says an account owns with no other owner.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct OwnedOrg {
    pub id: Id,
    pub name: String,
    /// [`crate::directory::index::OrgState`], as text.
    pub state: String,
    pub region: Option<String>,
}

/// A member of an organisation or a project, with their role there.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Member {
    pub id: Id,
    pub email: String,
    pub name: String,
    pub role: String,
}

/// An invite to an organisation (`invites`). Only the token's hash is stored.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Invite {
    pub id: Id,
    pub token_hash: String,
    pub org_id: Id,
    /// When set, only the account with this (normalised) address can use it.
    pub email: Option<String>,
    /// The organisation role it gives: `admin` or `member`.
    pub role: String,
    /// JSON: the projects it gives a role in, `[{"project_id": .., "role": ..}]`.
    pub projects: String,
    pub created_by: Id,
    pub created_at: f64,
    pub expires_at: f64,
    /// Who used it; `None` while it is unused.
    pub accepted_by: Option<Id>,
}

/// A project (`projects`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Project {
    pub id: Id,
    pub org_id: Id,
    pub name: String,
    pub created_at: f64,
    /// `project` or `library` ([`ProjectKind`]).
    pub kind: String,
    /// Whether everyone in the organisation can open it (a library only; a plain project is
    /// reached through its role rows whatever this says).
    pub org_visible: bool,
}

/// What a project is (`projects.kind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectKind {
    Project,
    Library,
}

impl ProjectKind {
    /// The text stored in `projects.kind` and sent on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Project => "project",
            Self::Library => "library",
        }
    }
}

impl std::str::FromStr for ProjectKind {
    type Err = ();

    /// Exactly `"project"` or `"library"`; nothing else (no other case, no spaces).
    fn from_str(s: &str) -> Result<Self, ()> {
        match s {
            "project" => Ok(Self::Project),
            "library" => Ok(Self::Library),
            _ => Err(()),
        }
    }
}

/// Someone's role in a project (`project_members`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct ProjectMember {
    pub project_id: Id,
    pub user_id: Id,
    /// `owner`, `editor` or `viewer` ([`crate::security::ProjectRole`]).
    pub role: String,
}

/// A project and someone's role in it.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct ProjectWithRole {
    pub id: Id,
    pub name: String,
    pub org_id: Id,
    pub role: String,
    pub kind: String,
    pub org_visible: bool,
}

/// A document (`documents`): a part or an assembly. Its content lives in snapshots and the journal.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Document {
    pub id: Id,
    pub project_id: Id,
    /// The folder it is in; `None` at the top of the project.
    pub folder_id: Option<Id>,
    pub name: String,
    /// `part` or `assembly`.
    pub kind: String,
    /// The content's top-level `version` when it was created, if that was an integer.
    pub format_version: Option<i64>,
    /// The seq of its newest change (0 for one nobody has changed).
    pub head_seq: i64,
    pub created_by: Id,
    pub created_at: f64,
    /// When its content last changed.
    pub updated_at: f64,
    /// Set when it was deleted (the row stays).
    pub deleted_at: Option<f64>,
}

/// A folder in a project (`folders`). Folders nest; `parent_id` is `None` at the top.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Folder {
    pub id: Id,
    pub project_id: Id,
    pub parent_id: Option<Id>,
    pub name: String,
    pub created_at: f64,
}

/// A stored snapshot of a document (`snapshots`): `key` names it in blob storage.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct SnapshotRow {
    pub document_id: Id,
    /// The room lease epoch it was written under.
    pub epoch: i64,
    pub seq: i64,
    pub key: String,
    /// Its size in storage, in bytes.
    pub size: i64,
    pub created_at: f64,
}

/// One accepted change in a document's journal (`changes`). `ops`, `inverse`, `paths` and `reads`
/// are MessagePack in the forms [`crate::record`] writes.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct ChangeRow {
    pub document_id: Id,
    pub seq: i64,
    /// The seq it follows (`seq - 1` on the one branch there is).
    pub parent_seq: i64,
    /// Always `main` for now.
    pub branch_id: String,
    /// The room lease epoch it was written under.
    pub epoch: i64,
    pub author_id: Id,
    /// The connection that sent it (`<user id>.<client id>`, as the conflict index knows it);
    /// `None` for a change the server made (a restore).
    pub client_id: Option<String>,
    /// The sender's id for it; unique per document and `client_id`.
    pub change_id: Option<String>,
    pub created_at: f64,
    pub command: String,
    pub ops: Vec<u8>,
    pub inverse: Vec<u8>,
    pub paths: Vec<u8>,
    pub reads: Vec<u8>,
    /// The seq of the change it undoes.
    pub undo_of: Option<i64>,
    /// The seq of the change it reverts (from history).
    pub reverts: Option<i64>,
    /// The seq of the change that reverted it.
    pub reverted_by: Option<i64>,
    /// JSON: what a rebuild found it broke (later tasks).
    pub broke: Option<String>,
}

/// What a change event (a live broadcast or a catch-up in a welcome) needs of a journal row.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct ChangeEventRow {
    pub seq: i64,
    pub author_id: Id,
    /// The author's display name; `None` if the account row is gone.
    pub author_name: Option<String>,
    pub client_id: Option<String>,
    pub change_id: Option<String>,
    pub command: String,
    pub ops: Vec<u8>,
    /// The seq of the change it takes back (an undo or a revert).
    pub reverts: Option<i64>,
    /// For an undo: the change id of the change it undoes.
    pub undo_of: Option<String>,
}

/// What undoing a client's change needs of its journal row ([`Store::undo_target`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct UndoTarget {
    pub seq: i64,
    /// MessagePack ([`crate::record::encode_ops`]): what takes the change back out.
    pub inverse: Vec<u8>,
    /// Set once something undid or reverted it.
    pub reverted_by: Option<i64>,
}

/// A journal row as the history lists it ([`Store::history`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct HistoryRow {
    pub seq: i64,
    pub author_id: Id,
    /// `None` if the account row is gone.
    pub author_name: Option<String>,
    pub client_id: Option<String>,
    pub change_id: Option<String>,
    pub created_at: f64,
    pub command: String,
    pub ops: Vec<u8>,
    pub reverts: Option<i64>,
    pub reverted_by: Option<i64>,
    /// JSON: `{feature id: error}`, what rebuild reports blamed on it.
    pub broke: Option<String>,
}

/// How many bytes a journal row's stored operations take ([`Store::change_sizes`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct ChangeSize {
    pub seq: i64,
    /// The length of its `ops` column, in bytes.
    pub size: i64,
}

/// A named version of a document (`versions`): a label on a seq.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Version {
    pub id: Id,
    pub document_id: Id,
    pub seq: i64,
    /// 1 to 200 characters, unique per document.
    pub name: String,
    pub note: String,
    pub author_id: Id,
    pub created_at: f64,
}

/// A named version with its author's name ([`Store::versions`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct VersionWithAuthor {
    pub id: Id,
    pub document_id: Id,
    pub seq: i64,
    pub name: String,
    pub note: String,
    pub author_id: Id,
    /// `None` if the account row is gone.
    pub author_name: Option<String>,
    pub created_at: f64,
}

/// A journal row to insert: [`ChangeRow`]'s columns, borrowed from the record that carries them
/// (the journal writer binds the MessagePack straight from the record's bytes, without copying them
/// inside its transaction).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NewChange<'a> {
    pub document_id: &'a str,
    pub seq: i64,
    pub parent_seq: i64,
    pub branch_id: &'a str,
    pub epoch: i64,
    pub author_id: &'a str,
    pub client_id: Option<&'a str>,
    pub change_id: Option<&'a str>,
    pub created_at: f64,
    pub command: &'a str,
    pub ops: &'a [u8],
    pub inverse: &'a [u8],
    pub paths: &'a [u8],
    pub reads: &'a [u8],
    pub undo_of: Option<i64>,
    pub reverts: Option<i64>,
    pub reverted_by: Option<i64>,
    pub broke: Option<&'a str>,
}

/// A component of an assembly and the part it refers to (`assembly_refs`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct AssemblyRefRow {
    pub assembly_id: Id,
    pub component_id: String,
    /// The part document (no foreign key: the row outlives a part deleted since).
    pub part_id: Id,
    /// The state of the part the component is pinned to.
    pub seq: i64,
}

/// A row of `assembly_ref_history` that pins an assembly ([`Store::nested_states`]): a component
/// of `assembly_id` points at `document_id` (an assembly) at `document_seq` in the assembly's
/// states `from_seq <= s < to_seq` (`to_seq` `None`: still current).
#[derive(Debug, Clone, PartialEq, Eq, Hash, sqlx::FromRow)]
pub struct NestedRef {
    pub assembly_id: Id,
    pub from_seq: i64,
    pub to_seq: Option<i64>,
    pub document_id: Id,
    pub document_seq: i64,
}

/// A document as an assembly's references need it, with its project's organisation
/// ([`Store::parts_by_ids`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct PartRow {
    pub id: Id,
    pub project_id: Id,
    pub org_id: Id,
    pub name: String,
    /// `part` or `assembly`.
    pub kind: String,
    pub head_seq: i64,
    pub deleted_at: Option<f64>,
}

/// An assembly that uses a part ([`Store::assemblies_using`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct AssemblyUse {
    pub id: Id,
    pub name: String,
    pub project_id: Id,
    pub org_id: Id,
}

/// A component pinned to a state of a part ([`Store::pinned_before`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct PinnedComponent {
    pub assembly_id: Id,
    pub component_id: String,
}

/// Which node holds a document's room, under which epoch (`room_leases`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct RoomLease {
    pub document_id: Id,
    pub node_id: String,
    /// Bumped by every acquisition; journal writes carry it and are refused when it moved on.
    pub epoch: i64,
    /// A hint for other nodes (project 3), never the guard.
    pub expires_at: f64,
}

/// One server node sharing the database (`nodes`).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct NodeRow {
    pub node_id: String,
    /// Where the other nodes reach it.
    pub address: String,
    /// `live`, `draining` or `stopped`.
    pub state: String,
    pub started_at: f64,
    /// The last heartbeat.
    pub seen_at: f64,
    /// The node's `OSWX_COLLAB_NODE_DEAD_AFTER`, so that the others can check it.
    pub dead_after: f64,
}

/// One background job's lease (`job_leases`): which node runs it, fenced by `epoch`. `node_id` is
/// empty when nobody holds it. `expires_at` is informational: whether a holder may be replaced is
/// judged from its row in `nodes` ([`crate::lease::holder_is_alive`]), never from it.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct JobLeaseRow {
    pub name: String,
    pub node_id: String,
    pub epoch: i64,
    pub expires_at: f64,
}

/// A row of the outbox (`event_outbox`): something waiting to be delivered.
#[derive(Clone, PartialEq, sqlx::FromRow)]
pub struct OutboxRow {
    pub id: i64,
    pub created_at: f64,
    pub org_id: Option<Id>,
    pub kind: String,
    pub payload: String,
    /// The directory event the row came from; `None` when it was written here.
    pub source_id: Option<i64>,
}

/// An [`OutboxRow`] to be written (the database gives it its id).
#[derive(Clone, PartialEq)]
pub struct NewOutboxRow {
    pub created_at: f64,
    pub org_id: Option<Id>,
    pub kind: &'static str,
    pub payload: String,
    pub source_id: Option<i64>,
}

// (By hand: a payload holds the request's session hash, address and user agent, which are never
// printed. Its length is shown instead.)
impl fmt::Debug for OutboxRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboxRow")
            .field("id", &self.id)
            .field("created_at", &self.created_at)
            .field("org_id", &self.org_id)
            .field("kind", &self.kind)
            .field("source_id", &self.source_id)
            .field("payload_len", &self.payload.len())
            .finish()
    }
}

impl fmt::Debug for NewOutboxRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewOutboxRow")
            .field("created_at", &self.created_at)
            .field("org_id", &self.org_id)
            .field("kind", &self.kind)
            .field("source_id", &self.source_id)
            .field("payload_len", &self.payload.len())
            .finish()
    }
}

/// One of an account's organisations, as its own export lists it ([`Store::user_memberships`]).
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Membership {
    pub id: Id,
    pub name: String,
    /// The account's role in it.
    pub role: String,
    /// When the account joined.
    pub since: f64,
}

/// A change as its author's own export lists it ([`Store::changes_by_author`]): where and when,
/// never what.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct AuthoredChange {
    pub document_id: Id,
    pub seq: i64,
    pub created_at: f64,
    pub command: String,
}

/// Accounts, sessions, sign-in codes, password resets and sign-in limits: everything that lives in
/// the directory ([`crate::AppState::accounts`]). With one database it is the same store as
/// [`Store`].
#[async_trait]
pub trait AccountStore: Send + Sync + 'static {
    /// Opens a write transaction over the account tables (on SQLite it waits while another one is
    /// open); see the module documentation. A request that also changes an organisation takes one
    /// transaction for both ([`crate::AppState::begin_pair`]).
    async fn begin_accounts(&self) -> anyhow::Result<Box<dyn AccountTx>>;

    /// The extension's access to this database ([`crate::ext_db`]).
    fn ext_db(&self) -> crate::ext_db::ExtDb;

    /// How many accounts exist, deleted and disabled ones included (the registration mode).
    async fn user_count(&self) -> anyhow::Result<u64>;

    /// The account with this id.
    async fn user_by_id(&self, id: &str) -> anyhow::Result<Option<User>>;

    /// The account with this (normalised) email address.
    async fn user_by_email(&self, email: &str) -> anyhow::Result<Option<User>>;

    /// The session whose token has this hash, expired or not.
    async fn session_by_hash(&self, token_hash: &str) -> anyhow::Result<Option<Session>>;

    /// The password reset whose token has this hash, expired or not.
    async fn password_reset_by_hash(
        &self,
        token_hash: &str,
    ) -> anyhow::Result<Option<PasswordReset>>;

    /// The account a provider identity signs in to.
    async fn oauth_identity(
        &self,
        provider: &str,
        subject: &str,
    ) -> anyhow::Result<Option<OAuthIdentity>>;

    /// The provider identities of an account, by provider and subject.
    async fn user_identities(&self, user_id: &str) -> anyhow::Result<Vec<OAuthIdentity>>;

    /// Takes back one attempt counted in a bucket (`count - 1` where the count is above 0): a
    /// success that does not count against a limit.
    async fn take_back_rate_count(&self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()>;

    /// Deletes every bucket of one key; answers how many rows went.
    async fn delete_rate_key(&self, kind: &str, key: &str) -> anyhow::Result<u64>;

    /// In one transaction: deletes every bucket of each `(kind, key)` in `clears`, and takes back one
    /// attempt in each `(kind, key, bucket)` of `take_backs` (what a successful sign-in forgets).
    async fn forget_rate_counts(
        &self,
        clears: &[(&str, &str)],
        take_backs: &[(&str, &str, i64)],
    ) -> anyhow::Result<()>;

    /// Counts one attempt in a bucket, outside any request transaction (the sign-in alarm's).
    async fn add_rate_count(&self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()>;

    /// The sum of the counts of every key of a kind, buckets from `from_bucket` on.
    async fn rate_total(&self, kind: &str, from_bucket: i64) -> anyhow::Result<i64>;

    /// Deletes the buckets of a kind before `before_bucket`; answers how many rows went.
    async fn sweep_rate_counts(&self, kind: &str, before_bucket: i64) -> anyhow::Result<u64>;

    /// How many rows `rate_counts` holds.
    async fn rate_count_rows(&self) -> anyhow::Result<u64>;

    /// Whether the account signed in successfully from `network` at or after `since`.
    async fn sign_in_network_known(
        &self,
        user_id: &str,
        network: &str,
        since: f64,
    ) -> anyhow::Result<bool>;

    /// Deletes the remembered networks last used before `before`; answers how many.
    async fn forget_sign_in_networks(&self, before: f64) -> anyhow::Result<u64>;

    /// An account's failed sign-ins from unknown networks since its last reset (0 for no such
    /// account).
    async fn failed_sign_ins(&self, user_id: &str) -> anyhow::Result<i64>;

    /// An account's sessions, expired ones included, oldest first.
    async fn user_sessions(&self, user_id: &str) -> anyhow::Result<Vec<Session>>;

    /// The organisations of an account as the directory's index has them, by name then id:
    /// those that are not `creating`. (A split server's list; with one database the memberships
    /// themselves are read, [`Store::orgs_of_user`].)
    async fn directory_orgs(&self, user_id: &str) -> anyhow::Result<Vec<DirectoryOrg>>;

    /// The region the directory's index has for `org_id`, when it has `user_id` as a member of
    /// it; `None` when it does not, when the organisation is `creating`, or when its row names
    /// no region.
    async fn member_org_region(
        &self,
        user_id: &str,
        org_id: &str,
    ) -> anyhow::Result<Option<String>>;

    /// The regions that keep a copy of the account, by id (a split server's; a copy made within
    /// the last second or so may not be noted yet).
    async fn account_regions(&self, user_id: &str) -> anyhow::Result<Vec<String>>;

    /// Up to `limit` organisations of `region` that are `creating` and were made before
    /// `before`, by id, after `after`.
    async fn creating_orgs(
        &self,
        region: &str,
        before: f64,
        after: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<Id>>;

    /// Up to `limit` directory events after `after`, of every region, in id order, and how far the
    /// ids have got.
    async fn directory_events_after(
        &self,
        after: i64,
        limit: i64,
    ) -> anyhow::Result<DirectoryEvents>;
}

/// A write transaction over the account tables. Dropping it without [`AccountTx::commit`] rolls it
/// back. One method per query, as on [`AccountStore`].
#[async_trait]
pub trait AccountTx: Send {
    /// Makes the writes permanent.
    async fn commit(self: Box<Self>) -> anyhow::Result<()>;

    /// [`AccountTx::commit`], and the next transaction begins on the same connection, which does
    /// not go back to the pool in between: for a caller that must not wait for a connection here.
    /// The locks are released; what follows is rolled back by dropping it, as before. After an
    /// error (the commit may or may not have taken effect, as for [`AccountTx::commit`]) the
    /// transaction is only to be dropped: a statement in it could commit by itself. Not for a
    /// savepoint.
    async fn commit_and_chain(&mut self) -> anyhow::Result<()>;

    /// Undoes the writes. Dropping the transaction does the same; this also reports a failure.
    async fn rollback(self: Box<Self>) -> anyhow::Result<()>;

    /// This transaction as the extension's connection: its statements run in the transaction, and
    /// commit or roll back with it.
    fn ext(&mut self) -> &mut dyn crate::ext_db::ExtConn;

    /// [`Tx::insert_outbox`], for the event of an account ([`crate::outbox::record_account`]): with
    /// one database it is written in the transaction of its change.
    async fn insert_outbox(&mut self, row: &NewOutboxRow) -> anyhow::Result<bool>;

    /// [`Tx::apply_index`], in the directory.
    async fn apply_index(
        &mut self,
        change: &IndexChange,
        region: Option<&str>,
        now: f64,
    ) -> anyhow::Result<()>;

    /// Notes that `region` keeps a copy of the account (again changes nothing).
    async fn add_account_region(&mut self, user_id: &str, region: &str) -> anyhow::Result<()>;

    /// Locks a region's `region_cursors` row until the transaction ends; `false` when there is
    /// none (the region is not listed).
    async fn lock_region_cursor(&mut self, region: &str) -> anyhow::Result<bool>;

    /// Says that `region` has read the directory's events up to `last_id`, at `now`; never
    /// backwards.
    async fn set_region_cursor(
        &mut self,
        region: &str,
        last_id: i64,
        now: f64,
    ) -> anyhow::Result<()>;

    /// Removes up to `limit` of the directory events made before `before` that every region has
    /// read; answers how many.
    async fn prune_directory_events(&mut self, before: f64, limit: i64) -> anyhow::Result<u64>;

    /// The organisations the index says the account owns with no other owner whose account is
    /// still there, by name then id.
    async fn orgs_owned_alone_indexed(&mut self, user_id: &str) -> anyhow::Result<Vec<OwnedOrg>>;

    /// Adds a `directory_events` row for each `(kind, payload)` of `events`, in their order, under
    /// the lock that lets one transaction at a time add them: taken by the same statement, before
    /// any id is given, and held until the transaction ends.
    async fn insert_directory_events(
        &mut self,
        region: Option<&str>,
        events: &[(&str, String)],
        now: f64,
    ) -> anyhow::Result<()>;

    /// Marks an organisation `active` if it is `creating`.
    async fn activate_org(&mut self, org_id: &str) -> anyhow::Result<()>;

    /// Removes an organisation that is `creating`, and its members, from the index; an
    /// organisation in any other state is left alone.
    async fn forget_creating_org(&mut self, org_id: &str) -> anyhow::Result<()>;

    /// [`AccountStore::user_count`], serialised with this transaction's writes (registration decides who
    /// becomes the server admin from it): when there is no account yet, the accounts lock
    /// ([`AccountTx::lock_accounts`]) is taken and they are counted again, so of two transactions that
    /// would each make the first account, the second counts the first's.
    async fn user_count(&mut self) -> anyhow::Result<u64>;

    /// [`AccountStore::user_by_id`], seeing this transaction's writes.
    async fn user_by_id(&mut self, id: &str) -> anyhow::Result<Option<User>>;

    /// [`AccountStore::user_by_email`], seeing this transaction's writes.
    async fn user_by_email(&mut self, email: &str) -> anyhow::Result<Option<User>>;

    /// Adds an account. Fails if the id or the email address is taken.
    async fn insert_user(&mut self, user: &User) -> anyhow::Result<()>;

    async fn set_user_name(&mut self, id: &str, name: &str) -> anyhow::Result<()>;

    async fn set_user_password(
        &mut self,
        id: &str,
        password_hash: Option<&str>,
    ) -> anyhow::Result<()>;

    async fn set_user_email_verified(&mut self, id: &str, verified: bool) -> anyhow::Result<()>;

    async fn set_user_disabled(&mut self, id: &str, disabled: bool) -> anyhow::Result<()>;

    /// Makes an account a server admin, or an ordinary one.
    async fn set_user_admin(&mut self, id: &str, admin: bool) -> anyhow::Result<()>;

    async fn insert_session(&mut self, session: &Session) -> anyhow::Result<()>;

    /// Ends one session.
    async fn delete_session(&mut self, token_hash: &str) -> anyhow::Result<()>;

    /// Ends every session of an account and answers the token hashes it deleted.
    async fn delete_user_sessions(&mut self, user_id: &str) -> anyhow::Result<Vec<String>>;

    /// Ends every session of an account but the one whose token has the hash `keep`, and answers
    /// the token hashes it deleted.
    async fn delete_other_user_sessions(
        &mut self,
        user_id: &str,
        keep: &str,
    ) -> anyhow::Result<Vec<String>>;

    /// Removes an account's sessions that expired before `now`.
    async fn delete_expired_user_sessions(&mut self, user_id: &str, now: f64)
    -> anyhow::Result<()>;

    async fn insert_password_reset(&mut self, reset: &PasswordReset) -> anyhow::Result<()>;

    /// Removes the password reset whose token has this hash and answers it (`None` if there was
    /// none): a link works once, even when two requests race.
    async fn take_password_reset(
        &mut self,
        token_hash: &str,
    ) -> anyhow::Result<Option<PasswordReset>>;

    async fn delete_user_password_resets(&mut self, user_id: &str) -> anyhow::Result<()>;

    /// Removes every account's password resets that expired before `now`.
    async fn delete_expired_password_resets(&mut self, now: f64) -> anyhow::Result<()>;

    async fn oauth_identity(
        &mut self,
        provider: &str,
        subject: &str,
    ) -> anyhow::Result<Option<OAuthIdentity>>;

    async fn user_identities(&mut self, user_id: &str) -> anyhow::Result<Vec<OAuthIdentity>>;

    async fn insert_oauth_identity(&mut self, identity: &OAuthIdentity) -> anyhow::Result<()>;

    /// Removes an account's identities with this provider.
    async fn delete_user_identities(&mut self, user_id: &str, provider: &str)
    -> anyhow::Result<()>;

    async fn insert_oauth_state(&mut self, state: &OAuthState) -> anyhow::Result<()>;

    /// Removes the sign-in state with this hash and answers it (`None` if there was none): a state
    /// is used once, even when two callbacks race.
    async fn take_oauth_state(&mut self, state_hash: &str) -> anyhow::Result<Option<OAuthState>>;

    /// Removes the sign-in states that expired before `now`.
    async fn delete_expired_oauth_states(&mut self, now: f64) -> anyhow::Result<()>;

    async fn insert_login_code(&mut self, code: &LoginCode) -> anyhow::Result<()>;

    /// Removes the login code with this hash and answers it (`None` if there was none): a code is
    /// used once, even when two exchanges race.
    async fn take_login_code(&mut self, code_hash: &str) -> anyhow::Result<Option<LoginCode>>;

    /// Removes the login codes that expired before `now`.
    async fn delete_expired_login_codes(&mut self, now: f64) -> anyhow::Result<()>;

    /// Until the transaction ends, no other transaction that calls this goes on: for decisions
    /// that count accounts (who is the first, and so the server admin; whether an admin is the
    /// last). See "Locks" in the module documentation.
    async fn lock_accounts(&mut self) -> anyhow::Result<()>;

    /// Locks an account's row until the transaction ends and answers whether it exists: for
    /// decisions about what one account has (its last way to sign in).
    async fn lock_user(&mut self, id: &str) -> anyhow::Result<bool>;

    /// [`AccountTx::lock_user`] without waiting: `false` also when another transaction holds the
    /// row. For a caller that holds a lock in another database, where waiting could not be seen
    /// as a deadlock.
    async fn try_lock_user(&mut self, id: &str) -> anyhow::Result<bool>;

    /// How many server admins are not disabled.
    async fn active_admin_count(&mut self) -> anyhow::Result<u64>;

    /// How many accounts other than `user_id` are not disabled.
    async fn other_active_user_count(&mut self, user_id: &str) -> anyhow::Result<u64>;

    /// Counts one attempt in a bucket of a key (inserts 1, or adds 1).
    async fn add_rate_count(&mut self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()>;

    /// `(bucket, count)` of a key from `from_bucket` on, for counts above 0, oldest first.
    async fn rate_buckets(
        &mut self,
        kind: &str,
        key: &str,
        from_bucket: i64,
    ) -> anyhow::Result<Vec<(i64, i64)>>;

    /// Counts a failed sign-in of an account unless it already has `max`; `true` when it was
    /// counted (so parallel attempts cannot pass `max`).
    async fn count_failed_sign_in(&mut self, user_id: &str, max: i64) -> anyhow::Result<bool>;

    /// Sets an account's failed sign-ins to 0.
    async fn clear_failed_sign_ins(&mut self, user_id: &str) -> anyhow::Result<()>;

    /// Remembers a successful sign-in from `network` at `now`; forgets the account's networks last
    /// used before `forget_before` and all but the `keep` most recent.
    async fn remember_sign_in_network(
        &mut self,
        user_id: &str,
        network: &str,
        now: f64,
        keep: i64,
        forget_before: f64,
    ) -> anyhow::Result<()>;

    /// Empties an account (it is not removed: history refers to it): its sessions, sign-in
    /// providers, login codes, password resets and remembered sign-in networks go; its address
    /// becomes `email` and its name `name`; it has no password, is no admin, is not verified, is
    /// disabled, and is deleted at `now`. Its memberships are [`Tx::remove_memberships`].
    async fn empty_account(
        &mut self,
        id: &str,
        email: &str,
        name: &str,
        now: f64,
    ) -> anyhow::Result<()>;
}

/// A transaction that is both, on one database.
pub trait WholeTx: Tx + AccountTx {}

impl<T: Tx + AccountTx + ?Sized> WholeTx for T {}

/// The database. One method per query; see the module documentation for how to add one.
#[async_trait]
pub trait Store: Send + Sync + 'static {
    /// Answers when the database does (`GET /api/ready`).
    async fn health(&self) -> anyhow::Result<()>;

    /// Which migrations the database has had, against the ones this binary carries.
    async fn schema_status(&self) -> anyhow::Result<SchemaStatus>;

    /// The extension's access to this database ([`crate::ext_db`]).
    fn ext_db(&self) -> crate::ext_db::ExtDb;

    /// A background job's lease row (`None`: no row).
    async fn job_lease(&self, name: &str) -> anyhow::Result<Option<JobLeaseRow>>;

    /// At most `limit` outbox rows of the `kinds` with an id over `after`, in id order.
    async fn outbox_after(
        &self,
        kinds: &[&str],
        after: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<OutboxRow>>;

    /// Opens a write transaction (on SQLite it waits while another one is open); see the module
    /// documentation.
    async fn begin(&self) -> anyhow::Result<Box<dyn Tx>>;

    /// [`Store::begin`] as one transaction over the accounts too, for a server with one database
    /// ([`crate::AppState::begin_pair`]).
    async fn begin_whole(&self) -> anyhow::Result<Box<dyn WholeTx>>;

    /// The accounts kept in this same database.
    fn account_store(self: Arc<Self>) -> Arc<dyn AccountStore>;

    /// The account with this id, as a region reads it (names, whether it may still act).
    async fn person_by_id(&self, id: &str) -> anyhow::Result<Option<User>>;

    /// Opens a write transaction for the server's own writes: the journal writer's batches, lease
    /// acquisitions and snapshot rows. On PostgreSQL these have connections of their own, which
    /// requests' transactions ([`Store::begin`]) cannot use up, and wait for a lock as long as it
    /// takes (a request's transaction gives up after a few seconds). Never for a request.
    async fn begin_journal(&self) -> anyhow::Result<Box<dyn Tx>>;

    /// The projects marked deleted whose rows are still there, by id, after the id `after` (`""`
    /// for the first), at most `limit`: what the purger ([`crate::purge`]) has left to remove.
    async fn deleted_projects(&self, after: &str, limit: i64) -> anyhow::Result<Vec<Id>>;

    /// The organisations marked deleted whose rows are still there, by id, after `after`, at most
    /// `limit`.
    async fn deleted_orgs(&self, after: &str, limit: i64) -> anyhow::Result<Vec<Id>>;

    /// The documents a project marked deleted still has, by id, after `after`, at most `limit`
    /// (none for a project that is not marked).
    async fn documents_of_deleted_project(
        &self,
        project_id: &str,
        after: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<Id>>;

    async fn org_by_id(&self, id: &str) -> anyhow::Result<Option<Org>>;

    /// How far this region has applied the directory's events; `None` when the database is not
    /// the region `region`'s.
    async fn directory_cursor(&self, region: &str) -> anyhow::Result<Option<i64>>;

    /// An account's membership of an organisation.
    async fn org_member(&self, org_id: &str, user_id: &str) -> anyhow::Result<Option<OrgMember>>;

    /// An account's organisations with its role and their member counts, by name then id (one
    /// query, however many organisations).
    async fn orgs_of_user(&self, user_id: &str) -> anyhow::Result<Vec<OrgSummary>>;

    /// An organisation's members, by name then id.
    async fn org_members(&self, org_id: &str) -> anyhow::Result<Vec<Member>>;

    /// How many members an organisation has.
    async fn org_member_count(&self, org_id: &str) -> anyhow::Result<u64>;

    async fn project_by_id(&self, id: &str) -> anyhow::Result<Option<Project>>;

    /// An account's role row in a project.
    async fn project_member(
        &self,
        project_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Option<ProjectMember>>;

    /// Every project of an organisation, by name then id.
    async fn projects_in_org(&self, org_id: &str) -> anyhow::Result<Vec<Project>>;

    /// The live libraries of an organisation (whether visible to the organisation or not), by name
    /// then id.
    async fn org_libraries(&self, org_id: &str) -> anyhow::Result<Vec<Project>>;

    /// The projects of an organisation an account has a role row in, with that role, by name then
    /// id.
    async fn member_projects(
        &self,
        org_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Vec<ProjectWithRole>>;

    /// The accounts with a role row in a project, by name then id.
    async fn project_members(&self, project_id: &str) -> anyhow::Result<Vec<Member>>;

    /// The invite with this id (for tests: the routes find invites by their token).
    #[doc(hidden)]
    async fn invite_by_id(&self, id: &str) -> anyhow::Result<Option<Invite>>;

    /// The invite whose token has this hash, used or expired or not.
    async fn invite_by_hash(&self, token_hash: &str) -> anyhow::Result<Option<Invite>>;

    /// An organisation's invites that are unused and expire after `now`, oldest first.
    async fn open_invites(&self, org_id: &str, now: f64) -> anyhow::Result<Vec<Invite>>;

    /// The document with this id, deleted or not.
    async fn document_by_id(&self, id: &str) -> anyhow::Result<Option<Document>>;

    /// A project's documents that are not deleted, by name then id.
    async fn documents_in_project(&self, project_id: &str) -> anyhow::Result<Vec<Document>>;

    /// How many documents (not deleted) and folders a project has: two counts, no rows.
    async fn project_sizes(&self, project_id: &str) -> anyhow::Result<(i64, i64)>;

    /// A document's newest snapshot (highest seq, then highest epoch).
    async fn latest_snapshot(&self, document_id: &str) -> anyhow::Result<Option<SnapshotRow>>;

    /// The folder with this id.
    async fn folder_by_id(&self, id: &str) -> anyhow::Result<Option<Folder>>;

    /// A project's folders, by name then id.
    async fn folders_in_project(&self, project_id: &str) -> anyhow::Result<Vec<Folder>>;

    /// A document's journal rows with `after < seq <= upto`, in seq order, at most `limit` of them.
    async fn changes_between(
        &self,
        document_id: &str,
        after: i64,
        upto: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeRow>>;

    /// One journal row.
    async fn change_by_seq(&self, document_id: &str, seq: i64)
    -> anyhow::Result<Option<ChangeRow>>;

    /// A document's journal rows with `after < seq <= upto` as change events, in seq order, at most
    /// `limit` of them.
    async fn change_events_between(
        &self,
        document_id: &str,
        after: i64,
        upto: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeEventRow>>;

    /// The seq of the change a client sent under `change_id`, if the journal has it (a resend).
    async fn change_seq_by_client(
        &self,
        document_id: &str,
        client_id: &str,
        change_id: &str,
    ) -> anyhow::Result<Option<i64>>;

    /// The seq, inverse and `reverted_by` of the change a client sent under `change_id`, if the
    /// journal has it: what an undo of it needs.
    async fn undo_target(
        &self,
        document_id: &str,
        client_id: &str,
        change_id: &str,
    ) -> anyhow::Result<Option<UndoTarget>>;

    /// The seq and stored operation size of a document's journal rows with `after < seq < before`,
    /// newest first, at most `limit` (without reading the operations).
    async fn change_sizes(
        &self,
        document_id: &str,
        before: i64,
        after: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeSize>>;

    /// The seq and stored operation size of a document's journal rows with `after < seq <= upto`,
    /// oldest first, at most `limit` (without reading the operations): the next rows that exist,
    /// whatever seqs the journal lacks.
    async fn change_sizes_after(
        &self,
        document_id: &str,
        after: i64,
        upto: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeSize>>;

    /// A document's journal rows with `after < seq < before`, newest first, at most `limit`, with
    /// their authors' names.
    async fn history(
        &self,
        document_id: &str,
        before: i64,
        after: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<HistoryRow>>;

    /// A document's named versions, newest seq first (then newest first).
    async fn versions(&self, document_id: &str) -> anyhow::Result<Vec<VersionWithAuthor>>;

    /// A document's version with this name.
    async fn version_by_name(
        &self,
        document_id: &str,
        name: &str,
    ) -> anyhow::Result<Option<Version>>;

    /// A client's most recent change ids in a document with their seqs, newest first, at most
    /// `limit`.
    async fn recent_change_ids(
        &self,
        document_id: &str,
        client_id: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<(String, i64)>>;

    /// A document's snapshot with the highest seq not above `seq` (then the highest epoch).
    async fn snapshot_at_or_before(
        &self,
        document_id: &str,
        seq: i64,
    ) -> anyhow::Result<Option<SnapshotRow>>;

    /// The snapshot row of a document at `(epoch, seq)`.
    async fn snapshot_row(
        &self,
        document_id: &str,
        epoch: i64,
        seq: i64,
    ) -> anyhow::Result<Option<SnapshotRow>>;

    /// A document's room lease.
    async fn room_lease(&self, document_id: &str) -> anyhow::Result<Option<RoomLease>>;

    /// Adds a node's row, or overwrites every other column of the one it has (a restart, or a
    /// node coming back).
    async fn register_node(&self, node: &NodeRow) -> anyhow::Result<()>;

    /// [`Store::register_node`] with `seen_at` read from `clock` once the connection is in hand
    /// (the row's own `seen_at` is ignored); answers the `seen_at` written. On PostgreSQL the
    /// node's own connection ([`Store::heartbeat_node`]).
    async fn refresh_node(
        &self,
        node: &NodeRow,
        clock: &crate::clock::Clock,
    ) -> anyhow::Result<f64>;

    /// Records a heartbeat; answers the time it wrote (`seen_at`), or `None` when the node has no
    /// row, is `stopped`, or was last seen more than `lapsed_after` seconds ago (the caller's
    /// reading of "others may have taken its leases"). The time is read from `clock` only once the connection is in hand, so that
    /// a call that waited for one never writes (nor judges by) a stale time. On PostgreSQL it runs
    /// on a connection of its own, whose statements end within 1.5 s; on SQLite on the one writer.
    async fn heartbeat_node(
        &self,
        node_id: &str,
        clock: &crate::clock::Clock,
        lapsed_after: f64,
    ) -> anyhow::Result<Option<f64>>;

    /// Frees a document's lease (`node_id` becomes empty, the epoch stays) on the journal's
    /// connections, when it is still held by `node_id` under `epoch`; `true` when a row changed.
    /// A room that ends after a newer one took the document leaves the newer lease alone.
    async fn release_room_lease(
        &self,
        document_id: &str,
        node_id: &str,
        epoch: i64,
    ) -> anyhow::Result<bool>;

    /// Sets a node's state.
    async fn set_node_state(&self, node_id: &str, state: &str) -> anyhow::Result<()>;

    /// The nodes that are not `stopped` and were seen at or after `alive_since`, by id.
    async fn live_nodes(&self, alive_since: f64) -> anyhow::Result<Vec<NodeRow>>;

    /// Deletes the nodes last seen before `before`; answers how many.
    async fn forget_old_nodes(&self, before: f64) -> anyhow::Result<u64>;

    /// An assembly's component references, by component id.
    async fn assembly_refs(&self, assembly_id: &str) -> anyhow::Result<Vec<AssemblyRefRow>>;

    /// The history rows valid at any of these `(assembly, seq)` states that pin an assembly
    /// (deleted ones included), each once, in no particular order. Read in batches, however many
    /// states (the caller bounds them). The rows carry no component: two components pinning the
    /// same state over the same range come back as one row, which is all a walk needs.
    async fn nested_states(&self, states: &[(Id, i64)]) -> anyhow::Result<Vec<NestedRef>>;

    /// The documents with these ids (deleted ones included) with their organisations, in no
    /// particular order; ids that name no document are left out. Read in batches, however many
    /// ids (the caller bounds them).
    async fn parts_by_ids(&self, ids: &[Id]) -> anyhow::Result<Vec<PartRow>>;

    /// The assemblies, not deleted, whose components use a part, by name then id.
    async fn assemblies_using(&self, part_id: &str) -> anyhow::Result<Vec<AssemblyUse>>;

    /// The named versions of these documents, by document id, then newest seq first (then newest
    /// first), as [`Store::versions`] orders one document's. Read in batches, however many ids.
    async fn versions_of(&self, ids: &[Id]) -> anyhow::Result<Vec<VersionWithAuthor>>;

    /// Every component reference to a part (of any assembly, deleted ones included), by assembly
    /// then component.
    async fn refs_to_part(&self, part_id: &str) -> anyhow::Result<Vec<AssemblyRefRow>>;

    /// The components pinned to a state of a part before `seq`, by assembly then component.
    async fn pinned_before(&self, part_id: &str, seq: i64) -> anyhow::Result<Vec<PinnedComponent>>;

    /// An account's organisations with its role and when it joined, by name then id.
    async fn user_memberships(&self, user_id: &str) -> anyhow::Result<Vec<Membership>>;

    /// The projects an account has a role row in (in any organisation), with that role, by name
    /// then id.
    async fn user_project_roles(&self, user_id: &str) -> anyhow::Result<Vec<ProjectWithRole>>;

    /// The changes an account made, by document then seq, after `(after_document, after_seq)`
    /// (`("", 0)` for the first page), at most `limit`.
    async fn changes_by_author(
        &self,
        user_id: &str,
        after_document: &str,
        after_seq: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<AuthoredChange>>;

    /// The versions an account named, by id, after the id `after` (`""` for the first page), at
    /// most `limit`.
    async fn versions_by_author(
        &self,
        user_id: &str,
        after: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<Version>>;
}

/// A write transaction (or a savepoint within one). Dropping it without [`Tx::commit`] rolls it
/// back. One method per query, as on [`Store`].
#[async_trait]
pub trait Tx: Send {
    /// Makes the writes permanent (for a savepoint: part of the enclosing transaction).
    async fn commit(self: Box<Self>) -> anyhow::Result<()>;

    /// Undoes the writes. Dropping the transaction does the same; this also reports a failure.
    async fn rollback(self: Box<Self>) -> anyhow::Result<()>;

    /// Opens a savepoint: a transaction within this one, which can be rolled back on its own.
    async fn savepoint(&mut self) -> anyhow::Result<Box<dyn Tx + '_>>;

    /// [`Store::person_by_id`], seeing this transaction's writes.
    async fn person_by_id(&mut self, id: &str) -> anyhow::Result<Option<User>>;

    /// Locks an account's row until the transaction ends and answers whether it exists: before
    /// the account gains something in an organisation.
    async fn lock_person(&mut self, id: &str) -> anyhow::Result<bool>;

    async fn insert_org(&mut self, org: &Org) -> anyhow::Result<()>;

    async fn set_org_name(&mut self, id: &str, name: &str) -> anyhow::Result<()>;

    /// [`Store::org_by_id`], seeing this transaction's writes.
    async fn org_by_id(&mut self, id: &str) -> anyhow::Result<Option<Org>>;

    /// [`Store::org_member`], seeing this transaction's writes.
    async fn org_member(
        &mut self,
        org_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Option<OrgMember>>;

    async fn insert_org_member(&mut self, member: &OrgMember) -> anyhow::Result<()>;

    async fn set_org_member_role(
        &mut self,
        org_id: &str,
        user_id: &str,
        role: &str,
    ) -> anyhow::Result<()>;

    async fn delete_org_member(&mut self, org_id: &str, user_id: &str) -> anyhow::Result<()>;

    /// How many members an organisation has.
    async fn org_member_count(&mut self, org_id: &str) -> anyhow::Result<u64>;

    /// How many owners an organisation has.
    async fn org_owner_count(&mut self, org_id: &str) -> anyhow::Result<u64>;

    /// Removes an account's role rows in every project of an organisation.
    async fn delete_project_members_in_org(
        &mut self,
        org_id: &str,
        user_id: &str,
    ) -> anyhow::Result<()>;

    /// The invite whose token has this hash, used or expired or not.
    async fn invite_by_hash(&mut self, token_hash: &str) -> anyhow::Result<Option<Invite>>;

    async fn insert_invite(&mut self, invite: &Invite) -> anyhow::Result<()>;

    /// How many of an organisation's invites are unused and expire after `now`.
    async fn open_invite_count(&mut self, org_id: &str, now: f64) -> anyhow::Result<u64>;

    /// Marks an unused invite as used by `user_id`; `false` if it was already used (or is gone):
    /// of two people accepting one invite at once, one wins.
    async fn claim_invite(&mut self, id: &str, user_id: &str) -> anyhow::Result<bool>;

    /// Deletes an organisation's invite; `false` if it has no invite with that id.
    async fn delete_invite(&mut self, org_id: &str, id: &str) -> anyhow::Result<bool>;

    async fn insert_project(&mut self, project: &Project) -> anyhow::Result<()>;

    async fn set_project_name(&mut self, id: &str, name: &str) -> anyhow::Result<()>;

    /// Makes a project a plain project or a library.
    async fn set_project_kind(&mut self, id: &str, kind: ProjectKind) -> anyhow::Result<()>;

    /// [`Store::project_by_id`], seeing this transaction's writes.
    async fn project_by_id(&mut self, id: &str) -> anyhow::Result<Option<Project>>;

    /// [`Store::project_member`], seeing this transaction's writes.
    async fn project_member(
        &mut self,
        project_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Option<ProjectMember>>;

    async fn insert_project_member(&mut self, member: &ProjectMember) -> anyhow::Result<()>;

    async fn set_project_member_role(
        &mut self,
        project_id: &str,
        user_id: &str,
        role: &str,
    ) -> anyhow::Result<()>;

    /// Removes an account's role in a project; `false` if it had none.
    async fn delete_project_member(
        &mut self,
        project_id: &str,
        user_id: &str,
    ) -> anyhow::Result<bool>;

    /// The ids of every document in a project, deleted ones included.
    async fn project_document_ids(&mut self, project_id: &str) -> anyhow::Result<Vec<Id>>;

    /// Marks every document of a project that is not yet deleted as deleted at `now`, in one
    /// statement, after locking the project's document rows in ascending id order (the lock order
    /// of this module).
    async fn mark_project_documents_deleted(
        &mut self,
        project_id: &str,
        now: f64,
    ) -> anyhow::Result<()>;

    /// Marks a project deleted at `now`; `false` if it already was (or is gone). From the commit
    /// it does not exist for any query but the purger's ([`Store::deleted_projects`]); its rows are
    /// removed afterwards ([`crate::purge`]). Mark its documents too
    /// ([`Tx::mark_project_documents_deleted`]).
    async fn mark_project_deleted(&mut self, id: &str, now: f64) -> anyhow::Result<bool>;

    /// Marks an organisation deleted at `now`, with its projects and their documents (document
    /// rows locked in ascending id order first), and removes its members, its invites and the
    /// roles in its projects: from the commit nobody has a way into it and no query but the
    /// purger's finds it. `false` (nothing done) if it already was marked (or is gone). A few
    /// statements whatever the organisation holds; what is left is removed afterwards
    /// ([`crate::purge`]).
    async fn mark_org_deleted(&mut self, id: &str, now: f64) -> anyhow::Result<bool>;

    /// Removes up to `limit` of the rows that hang on a document (journal rows first, then
    /// snapshot rows, named versions, an assembly's references) and answers how many went; 0 when
    /// none is left. For the purger: a document of a deleted project, a chunk a transaction.
    async fn purge_document_rows(&mut self, document_id: &str, limit: i64) -> anyhow::Result<u64>;

    /// Removes the row of a document whose project is marked deleted; `false` (nothing removed)
    /// for any other document. Purge its rows first ([`Tx::purge_document_rows`]): the database
    /// removes what is left with it.
    async fn purge_document(&mut self, id: &str) -> anyhow::Result<bool>;

    /// Removes up to `limit` folders of a project (each with the folders inside it) and answers
    /// how many went; 0 when none is left. For the purger.
    async fn purge_project_rows(&mut self, project_id: &str, limit: i64) -> anyhow::Result<u64>;

    /// Removes the row of a project marked deleted once it has no document left; `false` if it
    /// still has one (or is not marked, or is gone).
    async fn purge_project(&mut self, id: &str) -> anyhow::Result<bool>;

    /// Removes the row of an organisation marked deleted once it has no project left; `false`
    /// if it still has one (or is not marked, or is gone).
    async fn purge_org(&mut self, id: &str) -> anyhow::Result<bool>;

    /// Adds a document.
    async fn insert_document(&mut self, document: &Document) -> anyhow::Result<()>;

    /// Records a snapshot written to storage.
    async fn insert_snapshot(&mut self, snapshot: &SnapshotRow) -> anyhow::Result<()>;

    /// [`Store::document_by_id`], seeing this transaction's writes.
    async fn document_by_id(&mut self, id: &str) -> anyhow::Result<Option<Document>>;

    async fn set_document_name(&mut self, id: &str, name: &str) -> anyhow::Result<()>;

    /// Moves a document into a folder (`None`: the top of its project).
    async fn set_document_folder(
        &mut self,
        id: &str,
        folder_id: Option<&str>,
    ) -> anyhow::Result<()>;

    /// Marks a document deleted at `now`; `false` if it was already deleted (or is gone).
    async fn mark_document_deleted(&mut self, id: &str, now: f64) -> anyhow::Result<bool>;

    /// The ids of the documents, not deleted, directly inside any of these folders, by id. Read in
    /// batches, however many folders.
    async fn live_documents_in_folders(&mut self, folder_ids: &[Id]) -> anyhow::Result<Vec<Id>>;

    async fn insert_folder(&mut self, folder: &Folder) -> anyhow::Result<()>;

    /// [`Store::folder_by_id`], seeing this transaction's writes.
    async fn folder_by_id(&mut self, id: &str) -> anyhow::Result<Option<Folder>>;

    /// [`Store::folders_in_project`], seeing this transaction's writes.
    async fn folders_in_project(&mut self, project_id: &str) -> anyhow::Result<Vec<Folder>>;

    async fn set_folder_name(&mut self, id: &str, name: &str) -> anyhow::Result<()>;

    /// Moves a folder into another (`None`: the top of its project).
    async fn set_folder_parent(&mut self, id: &str, parent_id: Option<&str>) -> anyhow::Result<()>;

    /// Moves every folder directly inside `folder_id` into `parent_id` (`None`: the top).
    async fn move_child_folders(
        &mut self,
        folder_id: &str,
        parent_id: Option<&str>,
    ) -> anyhow::Result<()>;

    /// Moves every document directly inside `folder_id` (deleted ones too) into `parent_id`
    /// (`None`: the top).
    async fn move_folder_documents(
        &mut self,
        folder_id: &str,
        parent_id: Option<&str>,
    ) -> anyhow::Result<()>;

    /// Deletes a folder. Move what is inside it first: the database deletes folders inside it with
    /// it and moves documents inside it to the top of the project.
    async fn delete_folder(&mut self, id: &str) -> anyhow::Result<()>;

    /// Adds a journal row; `false` (and nothing written, the transaction still usable) when the
    /// document already has a row with the same `client_id` and `change_id`.
    async fn insert_change(&mut self, change: &NewChange<'_>) -> anyhow::Result<bool>;

    /// Adds journal rows in one statement (several, for more rows than a statement takes) and
    /// answers how many went in: fewer than `changes.len()` when some were left out as
    /// [`Tx::insert_change`] leaves one out. Which ones is not said; a caller that must know
    /// undoes the transaction and inserts them one at a time.
    async fn insert_changes(&mut self, changes: &[NewChange<'_>]) -> anyhow::Result<u64>;

    /// Sets a document's head seq and when its content last changed.
    async fn set_document_head(
        &mut self,
        id: &str,
        head_seq: i64,
        updated_at: f64,
    ) -> anyhow::Result<()>;

    /// Sets a document's `format_version` (an upgrade, written with its journal record).
    async fn set_format_version(&mut self, id: &str, version: i64) -> anyhow::Result<()>;

    /// Marks the journal row `seq` as reverted by `by`; `false` if it is missing or already reverted.
    async fn set_reverted_by(
        &mut self,
        document_id: &str,
        seq: i64,
        by: i64,
    ) -> anyhow::Result<bool>;

    /// Locks the journal row `seq` until the transaction ends and answers its `broke` JSON (`None`:
    /// no such row; `Some(None)`: nothing blamed on it yet).
    async fn change_broke(
        &mut self,
        document_id: &str,
        seq: i64,
    ) -> anyhow::Result<Option<Option<String>>>;

    /// Sets the `broke` JSON of the journal row `seq`.
    async fn set_change_broke(
        &mut self,
        document_id: &str,
        seq: i64,
        broke: &str,
    ) -> anyhow::Result<()>;

    /// Adds a named version; `false` (nothing written) when the document has one of that name.
    async fn insert_version(&mut self, version: &Version) -> anyhow::Result<bool>;

    /// Deletes a document's version; `false` if it has none with that id.
    async fn delete_version(&mut self, document_id: &str, id: &str) -> anyhow::Result<bool>;

    /// Replaces every component reference of an assembly with `rows`, as of the assembly's state
    /// `at_seq`, and keeps their history: each old row (by component, document and seq) that
    /// `rows` no longer has ends at `at_seq`, and each row of `rows` that is new starts there.
    /// `at_seq` must grow strictly from one call to the next for an assembly: a second rewrite at
    /// the same seq would open a history row whose key is already taken.
    async fn replace_assembly_refs(
        &mut self,
        assembly_id: &str,
        rows: &[AssemblyRefRow],
        at_seq: i64,
    ) -> anyhow::Result<()>;

    /// Locks a document's row until the transaction ends (PostgreSQL; SQLite's write transaction
    /// already excludes every other writer) and answers whether it exists and is not deleted, as
    /// `SELECT ... FOR UPDATE` would: a deletion either committed before (`false`) or waits for
    /// this transaction.
    async fn lock_live_document(&mut self, id: &str) -> anyhow::Result<bool>;

    /// Locks an organisation's row until the transaction ends and answers whether it exists.
    /// Every transaction that changes something in an organisation after checking something in it
    /// (a role, a count of members or owners, the folder tree) takes this first, so such
    /// transactions run one after another per organisation, as all transactions do on SQLite.
    async fn lock_org(&mut self, id: &str) -> anyhow::Result<bool>;

    /// Locks these documents' rows (the ones that exist) until the transaction ends, in ascending
    /// id order whatever the order given: before a transaction changes or deletes several
    /// document rows.
    async fn lock_documents(&mut self, ids: &[Id]) -> anyhow::Result<()>;

    /// [`Store::assemblies_using`], seeing this transaction's writes.
    async fn assemblies_using(&mut self, part_id: &str) -> anyhow::Result<Vec<AssemblyUse>>;

    /// The assemblies, not deleted, in other projects than `project_id` whose components use a
    /// document of that project, by name then id.
    async fn assemblies_using_project(
        &mut self,
        project_id: &str,
    ) -> anyhow::Result<Vec<AssemblyUse>>;

    /// [`Store::snapshot_row`], seeing this transaction's writes.
    async fn snapshot_row(
        &mut self,
        document_id: &str,
        epoch: i64,
        seq: i64,
    ) -> anyhow::Result<Option<SnapshotRow>>;

    /// [`Store::room_lease`], seeing this transaction's writes.
    async fn room_lease(&mut self, document_id: &str) -> anyhow::Result<Option<RoomLease>>;

    /// This transaction as the extension's connection: its statements run in the transaction, and
    /// commit or roll back with it.
    fn ext(&mut self) -> &mut dyn crate::ext_db::ExtConn;

    /// Adds a job's lease row, held by nobody (`node_id ''`, epoch 0); `false` (nothing written)
    /// when it has one.
    async fn insert_job_lease(&mut self, name: &str) -> anyhow::Result<bool>;

    /// Locks a job's lease row until the transaction ends and answers it (`None`: no row).
    async fn lock_job_lease(&mut self, name: &str) -> anyhow::Result<Option<JobLeaseRow>>;

    /// Writes a job's lease row (the holder, the epoch, the expiry).
    async fn set_job_lease(&mut self, row: &JobLeaseRow) -> anyhow::Result<()>;

    /// Frees every job lease `node_id` holds (`node_id ''`; epochs stay).
    async fn release_job_leases(&mut self, node_id: &str) -> anyhow::Result<()>;

    /// Writes an outbox row. A `source_id` the outbox already holds is ignored: `false`.
    async fn insert_outbox(&mut self, row: &NewOutboxRow) -> anyhow::Result<bool>;

    /// Writes one change to the directory's index ([`crate::directory::index`]) where this
    /// database holds it: with one database. An organisation's row made here is in `region` and
    /// dated `now`. An `account_region` change writes nothing.
    async fn apply_index(
        &mut self,
        change: &IndexChange,
        region: Option<&str>,
        now: f64,
    ) -> anyhow::Result<()>;

    /// Gives every copy of another account that has this address the address
    /// `stale-<id>@deleted.invalid`.
    async fn free_address_of_other_copies(
        &mut self,
        user_id: &str,
        email: &str,
    ) -> anyhow::Result<()>;

    /// Adds or updates a region's copy of an account ([`crate::directory::projection`]); a copy
    /// that has been emptied is left as it is.
    async fn put_user_copy(&mut self, account: &User) -> anyhow::Result<()>;

    /// Updates a region's copy of an account, if it has one that has not been emptied.
    async fn update_user_copy(&mut self, account: &User) -> anyhow::Result<()>;

    /// Empties a region's copy of an account, if it has one: as [`AccountTx::empty_account`]
    /// does the account.
    async fn empty_user_copy(
        &mut self,
        id: &str,
        email: &str,
        name: &str,
        now: f64,
    ) -> anyhow::Result<()>;

    /// Moves this region's `directory_cursor` from `from` to `to`, and locks it until the
    /// transaction ends; `false` when it is not at `from` (another run has moved it).
    async fn move_directory_cursor(
        &mut self,
        region: &str,
        from: i64,
        to: i64,
    ) -> anyhow::Result<bool>;

    /// Who is to own an organisation that has no owner: its longest-standing admin, one who may
    /// sign in before one who is disabled.
    async fn next_owner(&mut self, org_id: &str) -> anyhow::Result<Option<Id>>;

    /// Removes the outbox rows `ids`; answers how many there were.
    async fn delete_outbox(&mut self, ids: &[i64]) -> anyhow::Result<u64>;

    /// A node's row.
    async fn node(&mut self, node_id: &str) -> anyhow::Result<Option<NodeRow>>;

    /// Locks a document's lease row until the transaction ends and answers its epoch (`None`: no
    /// row).
    async fn lock_room_lease(&mut self, document_id: &str) -> anyhow::Result<Option<i64>>;

    /// Locks a document's lease row until the transaction ends and answers all of it (`None`: no
    /// row).
    async fn lock_room_lease_row(&mut self, document_id: &str)
    -> anyhow::Result<Option<RoomLease>>;

    /// Adds a document's lease row; `false` (nothing written, the transaction still usable) when
    /// it already has one: two rooms opening a document for the first time, or its first write
    /// racing its first room. The caller then takes or locks the row that is there.
    async fn insert_room_lease(&mut self, lease: &RoomLease) -> anyhow::Result<bool>;

    /// Gives a document's existing lease to `node_id` until `expires_at` under the next epoch, and
    /// answers that epoch (`None`: no row).
    async fn take_room_lease(
        &mut self,
        document_id: &str,
        node_id: &str,
        expires_at: f64,
    ) -> anyhow::Result<Option<i64>>;

    /// The organisations an account owns that have no other owner, by name then id.
    async fn orgs_owned_alone(&mut self, user_id: &str) -> anyhow::Result<Vec<Org>>;

    /// The organisations an account is a member of, by id.
    async fn user_org_ids(&mut self, user_id: &str) -> anyhow::Result<Vec<Id>>;

    /// Removes an account's memberships and project roles (what a region does of emptying a
    /// deleted account; the rest is [`AccountTx::empty_account`]) and answers the organisations it
    /// was a member of, by id.
    async fn remove_memberships(&mut self, user_id: &str) -> anyhow::Result<Vec<Id>>;

    /// The ids of every document of an organisation, deleted ones included, by id.
    async fn org_document_ids(&mut self, org_id: &str) -> anyhow::Result<Vec<Id>>;

    /// The accounts that are members of an organisation, by id.
    async fn org_member_ids(&mut self, org_id: &str) -> anyhow::Result<Vec<Id>>;

    /// The members of an organisation below admin who have no row in `project_id`: the ones who
    /// can reach a library only by the organisation's rule, by id.
    async fn org_view_only_ids(
        &mut self,
        org_id: &str,
        project_id: &str,
    ) -> anyhow::Result<Vec<Id>>;
}
