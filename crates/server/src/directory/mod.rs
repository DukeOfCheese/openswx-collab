//! A split server's directory: the database that holds every region's accounts and what the
//! regions agree on (the list of regions among it), beside this region's own database.
//!
//! Here is also what keeps the two apart, checked before either is written: they are two
//! databases (or two schemas), neither is the other kind, and a region's database belongs to one
//! region.
//!
//! **Lock order over both** (with [`crate::store`]'s). The organisation's turn; then the
//! account's row in the directory, when the region is about to give the account something
//! (accepting an invite, founding an organisation), held until the region has committed; then the
//! region's transaction. Nobody who holds a lock in a region waits for one in the directory: a
//! deletion locks its account there first, [`index::drain_index`] reads its rows without
//! locking them, and [`tail::tail`] is in no transaction of the directory while it is in the
//! region's. One exception: registering and browser sign-in write to the directory (rows of
//! their own, and their events under the events' lock) after the region has locked the
//! organisation. No circle can close through that: nobody else locks those rows, and whoever
//! holds the events' lock waits for nothing more.
//! An account made by the request itself (registering with an invite) has no row to lock until
//! the accounts commit, which comes after the region's locks: it is then only tried.

pub mod events;
pub mod index;
pub mod projection;
pub mod reconcile;
pub mod tail;

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};

use crate::state::AppState;
use crate::store::{AccountStore, Holds, PgStore, Store, sql};

/// How long the list of regions is given again before it is read anew.
pub const REGIONS_FRESH: Duration = Duration::from_secs(60);

/// A region, as the directory names it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct RegionRow {
    pub id: String,
    pub name: String,
    /// Where its servers are reached: `https://host[:port]`, without a trailing slash.
    pub api_base: String,
    /// Whether new organisations may be made in it.
    pub accepting: bool,
}

/// What a server of a split installation knows of the directory
/// ([`crate::AppState::directory`]).
#[derive(Debug)]
pub struct Directory {
    /// This server's region.
    region: String,
    db: PgStore,
    /// The regions as last read, and when.
    regions: Mutex<Option<(Instant, Vec<RegionRow>)>>,
}

impl Directory {
    pub fn new(region: impl Into<String>, db: PgStore) -> Self {
        Self {
            region: region.into(),
            db,
            regions: Mutex::default(),
        }
    }

    /// This server's region.
    pub fn region(&self) -> &str {
        &self.region
    }

    /// The directory's database.
    pub fn db(&self) -> &PgStore {
        &self.db
    }

    /// Makes what was read of the regions `by` older (for tests of [`REGIONS_FRESH`]).
    #[doc(hidden)]
    pub fn age_regions(&self, by: Duration) {
        let mut kept = self.regions.lock().unwrap_or_else(PoisonError::into_inner);
        *kept = kept
            .take()
            .and_then(|(at, rows)| Some((at.checked_sub(by)?, rows)));
    }

    /// Every region, by id, as read at most [`REGIONS_FRESH`] ago.
    ///
    /// # Errors
    ///
    /// The database's.
    pub async fn regions(&self) -> anyhow::Result<Vec<RegionRow>> {
        let kept = self
            .regions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some((at, rows)) = kept
            && at.elapsed() < REGIONS_FRESH
        {
            return Ok(rows);
        }
        let asked = Instant::now();
        let rows = regions(&self.db).await?;
        *self.regions.lock().unwrap_or_else(PoisonError::into_inner) = Some((asked, rows.clone()));
        Ok(rows)
    }
}

/// Registers, on a split server, the jobs that keep the directory and its region in step. With one
/// database there are none.
pub(crate) fn start(state: &AppState) {
    if state.directory.is_none() {
        return;
    }
    state.jobs().run_once_or_else(
        index::JOB,
        index::EVERY,
        |state, lease| async move {
            // (Held with the outbox's other job, so that a test can look at the rows.)
            let _running = state.room_hooks.outbox_hold.read().await;
            index::drain_index(&state, &lease).await?;
            Ok(())
        },
        |state| state.directory_index.not_holding(),
    );
    state.jobs().run_once_or_else(
        tail::JOB,
        tail::EVERY,
        |state, lease| async move {
            let _running = state.room_hooks.tail_hold.read().await;
            tail::tail(&state, &lease).await?;
            Ok(())
        },
        |state| state.directory_tail.not_holding(),
    );
    state.jobs().run_once(
        tail::PRUNE_JOB,
        tail::PRUNE_EVERY,
        |state, lease| async move {
            tail::prune(&state, &lease).await?;
            Ok(())
        },
    );
    state.jobs().run_once(
        reconcile::JOB,
        reconcile::EVERY,
        |state, lease| async move {
            reconcile::reconcile(&state, &lease).await?;
            Ok(())
        },
    );
}

/// The server's migration that makes the tables of accounts and organisations.
const FIRST_TABLES: i64 = 1;
/// The one that makes the directory's tables.
const DIRECTORY_TABLES: i64 = 9;
/// The one that makes a region's cursor.
const CURSOR_TABLE: i64 = 10;

/// The regions of the directory `db`; none when it has no table for them yet.
pub(crate) async fn regions(db: &PgStore) -> anyhow::Result<Vec<RegionRow>> {
    if !db.has_applied(DIRECTORY_TABLES).await? {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as(sql::REGIONS)
        .fetch_all(&mut *db.reader().await?)
        .await?)
}

/// The regions whose cursor `db` holds; none when it has no table for them yet.
async fn cursors(db: &PgStore) -> anyhow::Result<Vec<String>> {
    if !db.has_applied(CURSOR_TABLE).await? {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(sql::DIRECTORY_CURSOR_REGIONS)
        .fetch_all(&mut *db.reader().await?)
        .await?)
}

/// The half of a split server `db` shows it is, if it does: by its record of migrations, or by
/// the rows only a split server writes (a whole database that became one half has every
/// migration).
pub(crate) async fn half(db: &PgStore) -> anyhow::Result<Option<Holds>> {
    if let Some(half) = db.half_by_record().await? {
        return Ok(Some(half));
    }
    Ok(if !cursors(db).await?.is_empty() {
        Some(Holds::Region)
    } else if !regions(db).await?.is_empty() {
        Some(Holds::Directory)
    } else {
        None
    })
}

/// What a database that is a half is called.
pub(crate) fn half_name(half: Holds) -> &'static str {
    match half {
        Holds::Directory => "a split server's directory",
        _ => "a split server's region",
    }
}

/// Refuses, for a server with one database, a database that is half of a split server: what it
/// lacks is the other half's, which must not be made in it.
pub(crate) async fn refuse_half(db: &PgStore) -> anyhow::Result<()> {
    let Some(half) = half(db).await? else {
        return Ok(());
    };
    let use_it = match half {
        Holds::Directory => {
            "to use it, set OSWX_COLLAB_DIRECTORY_DATABASE_URL to it and \
             OSWX_COLLAB_DATABASE_URL to a region's database"
        }
        _ => "to use it, set OSWX_COLLAB_DIRECTORY_DATABASE_URL to its directory",
    };
    bail!(
        "the database OSWX_COLLAB_DATABASE_URL names is {}: {use_it}, with OSWX_COLLAB_REGION \
         and OSWX_COLLAB_DIRECTORY_SECRET",
        half_name(half)
    );
}

/// Whether `directory` and `region` may be used as what the settings call them, for the region
/// `id`. Only reads (and takes an advisory lock that it gives back), so that nothing has been
/// written when it refuses.
pub(crate) async fn check_halves(
    directory: &PgStore,
    region: &PgStore,
    id: &str,
) -> anyhow::Result<()> {
    check_two(directory, region).await?;
    if let Some(other) = cursors(directory).await?.first() {
        bail!(
            "OSWX_COLLAB_DIRECTORY_DATABASE_URL names the database of the region `{other}`, not \
             a directory"
        );
    }
    if !regions(region).await?.is_empty() {
        bail!("OSWX_COLLAB_DATABASE_URL names a directory, not a region's database");
    }
    // (Before any row was written, the record of migrations tells them apart.)
    if directory.half_by_record().await? == Some(Holds::Region) {
        bail!("OSWX_COLLAB_DIRECTORY_DATABASE_URL names a region's database, not a directory");
    }
    if region.half_by_record().await? == Some(Holds::Directory) {
        bail!("OSWX_COLLAB_DATABASE_URL names a directory, not a region's database");
    }
    let others = cursors(region).await?;
    if let Some(other) = others.iter().find(|other| *other != id) {
        bail!(belongs_to(other, id));
    }
    // A database of a server with one database would be given one half's migrations only, and
    // then nothing opens it: without the split settings it is a half, and no command undoes that.
    if holds_any(region, sql::HAS_OWN_ACCOUNTS).await? {
        bail!(one_database("OSWX_COLLAB_DATABASE_URL", "accounts"));
    }
    if holds_any(directory, sql::HAS_OWN_ORGS).await? {
        bail!(one_database(
            "OSWX_COLLAB_DIRECTORY_DATABASE_URL",
            "organisations"
        ));
    }
    Ok(())
}

/// What `query` (an `EXISTS`) finds in `db`; `false` when it has no tables yet.
async fn holds_any(db: &PgStore, query: &'static str) -> anyhow::Result<bool> {
    if !db.has_applied(FIRST_TABLES).await? {
        return Ok(false);
    }
    Ok(sqlx::query_scalar(query)
        .fetch_one(&mut *db.reader().await?)
        .await?)
}

fn one_database(setting: &str, what: &str) -> String {
    format!(
        "the database {setting} names belongs to a server with one database (it has {what} of \
         its own): turning it into a split one is not supported, and nothing was written"
    )
}

fn belongs_to(other: &str, id: &str) -> String {
    format!(
        "the database OSWX_COLLAB_DATABASE_URL names is the region `{other}`'s, and \
         OSWX_COLLAB_REGION is `{id}`: each region has a database of its own"
    )
}

/// Refuses a directory that has given out no id as high as the one this region has read up to:
/// restored from a backup, or failed over to a replica that lagged, it would give the region's
/// ids again, and the region would pass their events by. Only reads.
pub(crate) async fn check_not_behind(
    directory: &PgStore,
    region: &PgStore,
    id: &str,
) -> anyhow::Result<()> {
    if !region.has_applied(CURSOR_TABLE).await? {
        return Ok(());
    }
    let read = Store::directory_cursor(region, id).await?.unwrap_or(0);
    let given = if directory.has_applied(DIRECTORY_TABLES).await? {
        AccountStore::directory_events_after(directory, read, 0)
            .await?
            .given
    } else {
        0
    };
    if read > given {
        bail!(
            "the directory is behind this region: the region has read its events up to {read}, \
             and the directory has given no id past {given}. It was restored from a backup, or \
             failed over to a replica that lagged, and the events it gives these ids again would \
             be passed by. Nothing was changed: see \"Restoring\" under \"A split server\" in \
             docs/self-hosting.md"
        );
    }
    Ok(())
}

/// Refuses one database for both, however the two URLs are spelled: they are the same database
/// when an advisory lock with a random key, held on one connection, is refused on the other, and
/// then their schemas must differ.
async fn check_two(directory: &PgStore, region: &PgStore) -> anyhow::Result<()> {
    let random = crate::store::new_id();
    let key = i64::from_str_radix(&random[..15], 16).context("a random key")?;
    let mut held = directory.begin_tx().await?;
    sqlx::query(sql::HOLD_DATABASE_LOCK)
        .bind(key)
        .execute(held.conn())
        .await?;
    let mut tried = region.begin_tx().await?;
    let free: bool = sqlx::query_scalar(sql::TRY_DATABASE_LOCK)
        .bind(key)
        .fetch_one(tried.conn())
        .await?;
    let same_schema = if free {
        false
    } else {
        let one: Option<String> = sqlx::query_scalar(sql::CURRENT_SCHEMA)
            .fetch_one(held.conn())
            .await?;
        let other: Option<String> = sqlx::query_scalar(sql::CURRENT_SCHEMA)
            .fetch_one(tried.conn())
            .await?;
        // (A connection with no schema to work in cannot be told apart, and could not be used.)
        one.is_none() || other.is_none() || one == other
    };
    tried.rollback_tx().await?;
    held.rollback_tx().await?;
    if same_schema {
        bail!(
            "OSWX_COLLAB_DIRECTORY_DATABASE_URL and OSWX_COLLAB_DATABASE_URL name the same \
             database and schema: the directory needs one of its own"
        );
    }
    Ok(())
}

/// Makes the region's database `db` the region `id`'s, or refuses it as another's. Of two servers
/// of different regions that start at once on one database, one is refused.
pub(crate) async fn claim(db: &PgStore, id: &str) -> anyhow::Result<()> {
    let mut tx = db.begin_tx().await?;
    sqlx::query(sql::LOCK_DIRECTORY_CURSOR)
        .execute(tx.conn())
        .await?;
    let held: Vec<String> = sqlx::query_scalar(sql::DIRECTORY_CURSOR_REGIONS)
        .fetch_all(tx.conn())
        .await?;
    if let Some(other) = held.iter().find(|other| *other != id) {
        bail!(belongs_to(other, id));
    }
    sqlx::query(sql::INSERT_DIRECTORY_CURSOR)
        .bind(id)
        .execute(tx.conn())
        .await?;
    tx.commit_tx().await
}

/// Adds the region `id` to the directory, or changes it (what is `None` stays as it is; a new
/// region is named after its id and accepts organisations). Answers whether it was new.
pub(crate) async fn add_region(
    db: &PgStore,
    id: &str,
    name: Option<&str>,
    api_base: &str,
    accepting: Option<bool>,
    now: f64,
) -> anyhow::Result<bool> {
    let mut tx = db.begin_tx().await?;
    let new = sqlx::query(sql::INSERT_REGION)
        .bind(id)
        .bind(name.unwrap_or(id))
        .bind(api_base)
        .bind(accepting.unwrap_or(true))
        .execute(tx.conn())
        .await?
        .rows_affected()
        == 1;
    if !new {
        sqlx::query(sql::UPDATE_REGION)
            .bind(id)
            .bind(name)
            .bind(api_base)
            .bind(accepting)
            .execute(tx.conn())
            .await?;
    }
    sqlx::query(sql::INSERT_REGION_CURSOR)
        .bind(id)
        .bind(now)
        .execute(tx.conn())
        .await?;
    tx.commit_tx().await?;
    Ok(new)
}
