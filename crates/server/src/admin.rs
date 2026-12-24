//! What the operator's commands do (`openswx-collab-server migrate`, `db-status`,
//! `create-admin`, `reset-password`, `region`), and how a database is opened for a server with
//! extensions.
//!
//! Each command answers the line to print, or the error to end with. They work on the database
//! directly, beside a server that may be running: a password set here takes effect at once for
//! sign-ins, and sessions ended here stop working when the running server next looks them up
//! (its cache keeps a session for a short while; `access_recheck` closes open documents).
//!
//! # A split server
//!
//! With `OSWX_COLLAB_DIRECTORY_DATABASE_URL` there are two databases: the directory (accounts and
//! what the regions agree on) and this region's (`OSWX_COLLAB_DATABASE_URL`). Each gets only the
//! migrations of its half. Whatever opens one of them for writing first connects to both and
//! refuses, before anything is written, one database for both, either used as the other, and
//! another region's ([`crate::directory`]). The account commands work on the directory.
//!
//! With one database, one that is half of a split server (by its record of migrations, or by
//! rows only a split server writes) is refused before anything is written: the split settings
//! were left out. `db-status` still answers, and says which half it is.
//!
//! # Extension migrations
//!
//! An extension's migrations ([`Extensions::migrations`]: `(id, sql)` pairs for each kind of
//! database, the same steps under the same ids; checked before any database is connected to)
//! are applied in its order **after** the server's own, by `migrate` and when a server starts ([`Db::open`], as the server's own are:
//! always to a database that was empty, to an older one only with `auto_migrate`), and are
//! recorded in the table `extension_migrations`. `db-status` shows them. A server whose extension
//! carries fewer than the database has had refuses it, as one whose own migrations are older
//! does; a server with no extension migrations at all (the open-source one) takes it as it is.

use std::sync::Arc;

use anyhow::{Context, bail};

use crate::accounts::{AccountRefusal, disabling_events, set_disabled_ending};
use crate::config::{Database, Settings, region_fits};
use crate::directory;
use crate::directory::events::{DirectoryEvent, push_event_at};
use crate::directory::tail::SIGN_IN_AGAIN;
use crate::ext::{Context as ExtContext, Dialect, Event, Extensions, Migration, check_migrations};
use crate::outbox;
use crate::room::close::SIGN_IN;
use crate::security::{PASSWORD_LEN, clean_email, hash_password};
use crate::store::postgres::PgConfig;
use crate::store::{
    AccountStore, AccountTx, ExtensionSchema, Holds, PgStore, SchemaError, SchemaStatus,
    SqliteStore, Store, User, new_id,
};

/// The longest address of a region, in bytes.
const API_BASE_MAX: usize = 2048;

/// The database the settings name, of either kind, as the commands and the server's start use it.
/// On a split server the one `OSWX_COLLAB_DATABASE_URL` names is this region's half.
#[derive(Debug, Clone)]
pub enum Db {
    Sqlite(SqliteStore),
    Postgres(PgStore),
}

impl Db {
    /// Connects to the database `OSWX_COLLAB_DATABASE_URL` names without looking at its schema
    /// (on a split server: after the checks that it and the directory are what they are called).
    pub async fn connect(settings: &Settings) -> anyhow::Result<Self> {
        if settings.is_split() {
            let Halves { directory, region } = halves(settings).await?;
            directory.close().await;
            return Ok(Self::Postgres(region));
        }
        Ok(match settings.database()? {
            Database::Sqlite(_) => {
                Self::Sqlite(SqliteStore::connect(&settings.database_url).await?)
            }
            Database::Postgres(_) => Self::Postgres(
                PgStore::connect(&settings.database_url, PgConfig::from_settings(settings)).await?,
            ),
        })
    }

    /// Opens the database for a server with the extension `ext` and brings its schema up to date
    /// as `settings.auto_migrate` allows: the server's own migrations, then the extension's.
    ///
    /// On a split server this is the region's database; the directory's schema is not touched,
    /// and the accounts are not in it ([`Db::open_accounts`]). With one database, one that is half
    /// of a split server is refused before anything is written.
    pub async fn open(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<Self> {
        if settings.is_split() {
            check_migrations(ext)?;
            let Halves { directory, region } = halves(settings).await?;
            directory.close().await;
            bring_up_to_date(&region, settings, ext).await?;
            return Ok(Self::Postgres(region));
        }
        let (url, auto) = (settings.database_url.as_str(), settings.auto_migrate);
        Ok(match settings.database()? {
            Database::Sqlite(_) => {
                let extension = migrations_of(ext, Dialect::Sqlite)?;
                Self::Sqlite(SqliteStore::open_with_extension(url, auto, &extension).await?)
            }
            Database::Postgres(_) => {
                let extension = migrations_of(ext, Dialect::Postgres)?;
                let db = PgStore::connect(url, PgConfig::from_settings(settings)).await?;
                directory::refuse_half(&db).await?;
                db.bring_up_to_date(auto, &extension).await?;
                Self::Postgres(db)
            }
        })
    }

    /// Opens the database that holds the accounts, as [`Db::open`] does: the directory on a
    /// split server (the region's schema is not touched), else the one database.
    pub async fn open_accounts(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<Self> {
        if !settings.is_split() {
            return Self::open(settings, ext).await;
        }
        check_migrations(ext)?;
        let Halves { directory, region } = halves(settings).await?;
        region.close().await;
        bring_up_to_date(&directory, settings, ext).await?;
        Ok(Self::Postgres(directory))
    }

    /// What the database is for.
    fn holds(&self) -> Holds {
        match self {
            Self::Sqlite(_) => Holds::All,
            Self::Postgres(db) => db.holds(),
        }
    }

    /// Applies every migration the database has not had: the server's own, then the extension's.
    pub async fn migrate(
        &self,
        ext: &dyn Extensions,
    ) -> anyhow::Result<(SchemaStatus, ExtensionSchema)> {
        let extension = migrations_of(ext, self.dialect())?;
        Ok(match self {
            Self::Sqlite(db) => (db.migrate().await?, db.migrate_extension(&extension).await?),
            Self::Postgres(db) => (db.migrate().await?, db.migrate_extension(&extension).await?),
        })
    }

    /// Which migrations the database has had. (The extension's are looked at only once the
    /// server's own schema is there to hold their record.)
    pub async fn status(
        &self,
        ext: &dyn Extensions,
    ) -> anyhow::Result<(SchemaStatus, ExtensionSchema)> {
        let extension = migrations_of(ext, self.dialect())?;
        let schema = self.store().schema_status().await?;
        let ours = if schema.current.is_none() {
            let holds = self.holds();
            ExtensionSchema {
                applied: 0,
                known: extension.iter().filter(|m| holds.includes(m.scope)).count(),
            }
        } else {
            match self {
                Self::Sqlite(db) => db.extension_schema(&extension).await?,
                Self::Postgres(db) => db.extension_schema(&extension).await?,
            }
        };
        Ok((schema, ours))
    }

    /// Which kind of database it is.
    pub fn dialect(&self) -> Dialect {
        match self {
            Self::Sqlite(_) => Dialect::Sqlite,
            Self::Postgres(_) => Dialect::Postgres,
        }
    }

    /// The database as the store of accounts.
    ///
    /// # Errors
    ///
    /// On a region's half of a split server, which holds no accounts: writing them there would
    /// make accounts the directory does not know ([`Db::open_accounts`] opens theirs).
    pub fn accounts(&self) -> anyhow::Result<Arc<dyn AccountStore>> {
        anyhow::ensure!(
            self.holds() != Holds::Region,
            "a region's database holds no accounts: they are in the directory's, which \
             `Db::open_accounts` opens (`CommandEnv::open_accounts` in a command)"
        );
        Ok(self.store().account_store())
    }

    /// The database as the server uses it.
    pub fn store(&self) -> Arc<dyn Store> {
        match self {
            Self::Sqlite(db) => Arc::new(db.clone()),
            Self::Postgres(db) => Arc::new(db.clone()),
        }
    }

    /// Closes every connection.
    pub async fn close(&self) {
        match self {
            Self::Sqlite(db) => db.close().await,
            Self::Postgres(db) => db.close().await,
        }
    }
}

/// The extension's migrations for `dialect`, once they are known to keep the rule of
/// [`Extensions::migrations`] (the same steps for both dialects).
fn migrations_of(ext: &dyn Extensions, dialect: Dialect) -> anyhow::Result<Vec<Migration>> {
    check_migrations(ext)?;
    Ok(ext.migrations(dialect))
}

fn version(v: Option<i64>) -> String {
    v.map_or_else(|| "none".to_owned(), |v| v.to_string())
}

/// The two databases of a split server, connected and checked, with nothing written.
struct Halves {
    directory: PgStore,
    region: PgStore,
}

async fn halves(settings: &Settings) -> anyhow::Result<Halves> {
    anyhow::ensure!(
        matches!(settings.database()?, Database::Postgres(_)),
        "a split server keeps both databases in PostgreSQL: OSWX_COLLAB_DATABASE_URL is not one"
    );
    let config = |holds| PgConfig {
        holds,
        ..PgConfig::from_settings(settings)
    };
    let directory = PgStore::connect(&settings.directory_database_url, config(Holds::Directory))
        .await
        .context("the directory's database (OSWX_COLLAB_DIRECTORY_DATABASE_URL)")?;
    let region = PgStore::connect(&settings.database_url, config(Holds::Region))
        .await
        .context("this region's database (OSWX_COLLAB_DATABASE_URL)")?;
    directory::check_halves(&directory, &region, &settings.region).await?;
    Ok(Halves { directory, region })
}

/// Brings one half's schema up to date as `OSWX_COLLAB_AUTO_MIGRATE` allows.
async fn bring_up_to_date(
    db: &PgStore,
    settings: &Settings,
    ext: &dyn Extensions,
) -> anyhow::Result<()> {
    let extension = migrations_of(ext, Dialect::Postgres)?;
    db.bring_up_to_date(settings.auto_migrate, &extension)
        .await
        .map_err(|e| of_half(db.holds(), e))
}

/// An error of bringing one half up to date, saying which. A directory that is behind is told the
/// command that upgrades it: `migrate` alone upgrades the region.
fn of_half(holds: Holds, e: anyhow::Error) -> anyhow::Error {
    if holds != Holds::Directory {
        return e.context("this region's database");
    }
    let behind = match e.downcast_ref::<SchemaError>() {
        Some(SchemaError::Outdated { current, latest }) => format!(
            "the directory's schema is at {}, this server needs version {latest}",
            crate::store::at_version(*current)
        ),
        Some(SchemaError::ExtensionOutdated { applied, known }) => format!(
            "the directory's database has had {applied} of this server's {known} extension \
             migrations"
        ),
        _ => return e.context("the directory's database"),
    };
    anyhow::anyhow!(
        "{behind}; run `openswx-collab-server migrate --scope directory` (or set \
         OSWX_COLLAB_AUTO_MIGRATE=1) to upgrade it"
    )
}

/// Refuses either half before the other is written ([`PgStore::check_usable`]).
async fn check_usable(
    db: &PgStore,
    auto_migrate: bool,
    ext: &dyn Extensions,
) -> anyhow::Result<()> {
    let extension = migrations_of(ext, Dialect::Postgres)?;
    db.check_usable(auto_migrate, &extension)
        .await
        .map_err(|e| of_half(db.holds(), e))
}

/// The databases of a server that is about to start.
#[doc(hidden)]
#[derive(Debug)]
pub struct Opened {
    /// `OSWX_COLLAB_DATABASE_URL`'s: the one database, or this region's.
    pub region: Db,
    /// The directory, on a split server.
    pub directory: Option<PgStore>,
}

/// Opens what a server needs to start: [`Db::open`] with one database. A split server must be in
/// the directory's list of regions ([`region_add`]), and claims its region's database; whatever
/// is refused is refused before either database is written.
#[doc(hidden)]
pub async fn open_server(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<Opened> {
    if !settings.is_split() {
        return Ok(Opened {
            region: Db::open(settings, ext).await?,
            directory: None,
        });
    }
    check_migrations(ext)?;
    let Halves { directory, region } = halves(settings).await?;
    let id = settings.region.as_str();
    if !directory::regions(&directory)
        .await?
        .iter()
        .any(|r| r.id == id)
    {
        bail!(
            "the region `{id}` (OSWX_COLLAB_REGION) is not in the directory: add it with \
             `openswx-collab-server region add {id} --api-base <url>`"
        );
    }
    directory::check_not_behind(&directory, &region, id).await?;
    // (A database this server cannot use is refused before the other is upgraded.)
    check_usable(&directory, settings.auto_migrate, ext).await?;
    check_usable(&region, settings.auto_migrate, ext).await?;
    bring_up_to_date(&directory, settings, ext).await?;
    bring_up_to_date(&region, settings, ext).await?;
    directory::claim(&region, id).await?;
    Ok(Opened {
        region: Db::Postgres(region),
        directory: Some(directory),
    })
}

/// Which database `migrate` upgrades (`--scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrateScope {
    /// The directory of a split server.
    Directory,
    /// This region's database, on a split server.
    Region,
    /// Both of a split server's; the one database.
    All,
}

/// `migrate`: upgrades the schema whatever `auto_migrate` says. Answers `schema A -> B` or
/// `schema B: up to date`, and the same for the extension's migrations if it has any. On a split
/// server: the region's database ([`migrate_scope`]).
pub async fn migrate(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<String> {
    migrate_scope(settings, ext, None).await
}

/// [`migrate`] for the database `scope` names. Unless named: the one database, or on a split
/// server this region's. A split server answers a line for each database it upgraded, which
/// begins with its name; one database has no halves to name, and refuses one.
pub async fn migrate_scope(
    settings: &Settings,
    ext: &dyn Extensions,
    scope: Option<MigrateScope>,
) -> anyhow::Result<String> {
    // Before anything is connected to (or, for SQLite, made).
    check_migrations(ext)?;
    if !settings.is_split() {
        if matches!(scope, Some(MigrateScope::Directory | MigrateScope::Region)) {
            bail!(
                "with one database there is only `--scope all`: a directory and a region are \
                 apart when OSWX_COLLAB_DIRECTORY_DATABASE_URL is set"
            );
        }
        let db = Db::connect(settings).await?;
        let done = async {
            if let Db::Postgres(db) = &db {
                directory::refuse_half(db).await?;
            }
            upgrade(&db, ext).await
        }
        .await;
        db.close().await;
        return done;
    }
    let Halves { directory, region } = halves(settings).await?;
    let (directory, region) = (Db::Postgres(directory), Db::Postgres(region));
    let chosen: &[(&str, &Db)] = match scope.unwrap_or(MigrateScope::Region) {
        MigrateScope::Directory => &[("directory", &directory)],
        MigrateScope::Region => &[("region", &region)],
        MigrateScope::All => &[("directory", &directory), ("region", &region)],
    };
    let done = async {
        // A database this server cannot use is refused before the other is upgraded.
        for (_, db) in chosen {
            if let Db::Postgres(db) = db {
                check_usable(db, true, ext).await?;
            }
        }
        let mut lines = Vec::new();
        for (what, db) in chosen {
            let line = upgrade(db, ext).await.context(format!("the {what}"))?;
            lines.push(format!("{what}: {line}"));
        }
        Ok(lines.join("\n"))
    }
    .await;
    directory.close().await;
    region.close().await;
    done
}

/// Applies what `db` has not had, and says what that did.
async fn upgrade(db: &Db, ext: &dyn Extensions) -> anyhow::Result<String> {
    let (before, ours_before) = db.status(ext).await?;
    let (after, ours) = db.migrate(ext).await?;
    let mut line = if before.current != after.current {
        format!(
            "schema {} -> {}",
            version(before.current),
            version(after.current)
        )
    } else if before.pending.is_empty() {
        format!("schema {}: up to date", version(after.current))
    } else {
        // One below the newest the database had: a half's, in a database that had the other.
        format!(
            "schema {}: applied {}",
            version(after.current),
            listed(&before.pending)
        )
    };
    if ours.known > 0 || ours.applied > 0 {
        if ours_before.applied == ours.applied {
            line.push_str(&format!(
                "; extension migrations {}: up to date",
                ours.applied
            ));
        } else {
            line.push_str(&format!(
                "; extension migrations {} -> {}",
                ours_before.applied, ours.applied
            ));
        }
    }
    Ok(line)
}

fn listed(versions: &[i64]) -> String {
    let versions: Vec<_> = versions.iter().map(ToString::to_string).collect();
    versions.join(", ")
}

/// `db-status`'s line for `db`; an error for a database this server could not use.
async fn described(db: &Db, ext: &dyn Extensions) -> anyhow::Result<String> {
    let (schema, ours) = db.status(ext).await?;
    let at = match schema.current {
        Some(v) => v.to_string(),
        None => "none (an empty database)".to_owned(),
    };
    if !schema.unknown.is_empty() {
        bail!(SchemaError::Newer {
            unknown: schema.unknown,
            latest: schema.latest,
        });
    }
    let mut line = format!("database at {at}; this server needs {}", schema.latest);
    // (A half of what was one database can be past `latest` and still lack some of its own.)
    if schema.current >= Some(schema.latest) && !schema.pending.is_empty() {
        line.push_str(&format!(" (not applied: {})", listed(&schema.pending)));
    }
    if ours.known > 0 || ours.applied > 0 {
        line.push_str(&format!(
            "; extension migrations at {}, this server needs {}",
            ours.applied, ours.known
        ));
    }
    Ok(line)
}

/// `db-status`: where the schema is and what this server needs, without changing anything. A
/// database this server could not use (newer, edited, not its own) is an error saying why, and so
/// is a SQLite file that does not exist (it is not created). On a split server: a line for the
/// directory and one for the region.
pub async fn db_status(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<String> {
    check_migrations(ext)?;
    if settings.is_split() {
        let Halves { directory, region } = halves(settings).await?;
        let (directory, region) = (Db::Postgres(directory), Db::Postgres(region));
        let told = async {
            let mut lines = Vec::new();
            for (what, db) in [("directory", &directory), ("region", &region)] {
                let line = described(db, ext).await.context(format!("the {what}"))?;
                lines.push(format!("{what}: {line}"));
            }
            Ok(lines.join("\n"))
        }
        .await;
        directory.close().await;
        region.close().await;
        return told;
    }
    // Connecting to a SQLite file that is not there would make it (and its folder): a command
    // that only looks must not.
    match settings.database()? {
        Database::Sqlite(path) if !path.is_file() => bail!(
            "there is no database at {} (nothing was created; `migrate`, or the server's start, \
             makes it)",
            path.display()
        ),
        _ => {}
    }
    let db = Db::connect(settings).await?;
    let told = async {
        let half = match &db {
            Db::Postgres(db) => directory::half(db)
                .await?
                .map(|half| (half, db.holding(half))),
            Db::Sqlite(_) => None,
        };
        // (A half is described as the half it is: it lacks the other's steps on purpose.)
        match half {
            Some((half, db)) => {
                let line = described(&Db::Postgres(db), ext).await?;
                Ok(format!("{line}; it is {}", directory::half_name(half)))
            }
            None => described(&db, ext).await,
        }
    }
    .await;
    db.close().await;
    told
}

/// A region is in a directory: `region` commands need one.
fn split_only(settings: &Settings) -> anyhow::Result<()> {
    anyhow::ensure!(
        settings.is_split(),
        "there are no regions with one database: set OSWX_COLLAB_DIRECTORY_DATABASE_URL (and \
         OSWX_COLLAB_REGION, OSWX_COLLAB_DIRECTORY_SECRET) first"
    );
    Ok(())
}

/// A region's address as it is kept: `https://host[:port]`, or `http://` on a loopback host,
/// with nothing else in it. (The error never repeats what was given: it may hold a password.)
fn checked_api_base(given: &str) -> anyhow::Result<String> {
    let usable = |url: &url::Url| {
        let loopback = match url.host() {
            Some(url::Host::Domain(host)) => host == "localhost",
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            None => false,
        };
        (url.scheme() == "https" && url.host().is_some() || url.scheme() == "http" && loopback)
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
    };
    match url::Url::parse(given) {
        Ok(url) if given.len() <= API_BASE_MAX && usable(&url) => {
            Ok(url.origin().ascii_serialization())
        }
        _ => bail!(
            "--api-base must be https://host[:port] (http:// only for a loopback host), with no \
             path, query or user, and at most {API_BASE_MAX} bytes"
        ),
    }
}

/// `region add <id> --api-base <url> [--name <text>] [--accepting true|false]`: adds the region
/// to the directory, or changes it (what is not given stays; a new region is named after its id
/// and accepts organisations).
pub async fn region_add(
    settings: &Settings,
    ext: &dyn Extensions,
    id: &str,
    name: Option<&str>,
    api_base: &str,
    accepting: Option<bool>,
) -> anyhow::Result<String> {
    split_only(settings)?;
    anyhow::ensure!(
        region_fits(id),
        "a region's id is a-z, then a-z, 0-9 or -, at most 32 characters"
    );
    let name = name.map(str::trim);
    if let Some(name) = name {
        anyhow::ensure!(
            (1..=200).contains(&name.chars().count()) && !name.chars().any(char::is_control),
            "the name must be 1 to 200 characters, without control characters"
        );
    }
    let api_base = checked_api_base(api_base)?;
    let db = Db::open_accounts(settings, ext).await?;
    let Db::Postgres(directory) = &db else {
        bail!("the directory is a PostgreSQL database");
    };
    let done = directory::add_region(directory, id, name, &api_base, accepting, now()).await;
    db.close().await;
    Ok(if done? {
        format!("added the region {id} at {api_base}")
    } else {
        format!("changed the region {id}: at {api_base}")
    })
}

/// `region list`: a line for each region of the directory, without changing anything.
pub async fn region_list(settings: &Settings) -> anyhow::Result<String> {
    split_only(settings)?;
    let Halves { directory, region } = halves(settings).await?;
    let rows = directory::regions(&directory).await;
    directory.close().await;
    region.close().await;
    let lines: Vec<_> = rows?
        .iter()
        .map(|r| {
            let accepting = if r.accepting {
                "accepting"
            } else {
                "not accepting"
            };
            format!("{}  {}  {accepting}  {}", r.id, r.api_base, r.name)
        })
        .collect();
    Ok(if lines.is_empty() {
        "no regions".to_owned()
    } else {
        lines.join("\n")
    })
}

/// A password as a command takes it: 8 to 200 characters.
fn checked_password(password: &str) -> anyhow::Result<()> {
    if !PASSWORD_LEN.contains(&password.chars().count()) {
        bail!(
            "the password must be {} to {} characters",
            PASSWORD_LEN.start(),
            PASSWORD_LEN.end()
        );
    }
    if password.contains('\0') {
        bail!("the password must not contain a zero character");
    }
    Ok(())
}

fn checked_email(email: &str) -> anyhow::Result<String> {
    clean_email(email).map_err(|_| anyhow::anyhow!("not an email address"))
}

/// `create-admin <email> [name]`: makes the account a server admin with this password. A new
/// account is created with its address taken as confirmed and `name` (or the part of the address
/// before the `@`); an existing one gets the password, becomes an admin, and has every session
/// ended and every reset link withdrawn.
pub async fn create_admin(
    settings: &Settings,
    ext: &Arc<dyn Extensions>,
    email: &str,
    name: Option<&str>,
    password: &str,
) -> anyhow::Result<String> {
    let email = checked_email(email)?;
    checked_password(password)?;
    let name = match name.map(str::trim).filter(|n| !n.is_empty()) {
        Some(name) if name.chars().count() > 200 || name.contains('\0') => {
            bail!("the name must be at most 200 characters")
        }
        Some(name) => name.to_owned(),
        None => email.split('@').next().unwrap_or_default().to_owned(),
    };
    let hash = hash_password(password).await;
    let db = Db::open_accounts(settings, ext.as_ref()).await?;
    let done = async {
        let mut tx = db.accounts()?.begin_accounts().await?;
        let mut ended = Vec::new();
        let (line, id, was_admin) = match tx.user_by_email(&email).await? {
            Some(user) => {
                tx.lock_user(&user.id).await?;
                tx.set_user_password(&user.id, Some(&hash)).await?;
                tx.set_user_admin(&user.id, true).await?;
                ended = tx.delete_user_sessions(&user.id).await?;
                tx.delete_user_password_resets(&user.id).await?;
                let line = format!(
                    "{email} is now a server admin; its password is set and its sessions are ended"
                );
                (line, user.id, user.is_server_admin)
            }
            None => {
                let id = new_id();
                tx.insert_user(&User {
                    id: id.clone(),
                    email: email.clone(),
                    name,
                    password_hash: Some(hash),
                    is_server_admin: true,
                    disabled: false,
                    email_verified: true,
                    created_at: now(),
                    deleted_at: None,
                })
                .await?;
                (format!("created the server admin {email}"), id, false)
            }
        };
        // (A running server delivers them.)
        let (ctx, at) = (ExtContext::cli(), now());
        if !was_admin {
            let granted = Event::ServerAdminGranted {
                user: id.clone(),
                by: None,
            };
            let region = node_region(settings);
            outbox::record_account_at(&mut *tx, ext.as_ref(), region, at, &ctx, &granted).await?;
        }
        let set = Event::PasswordSetByOperator { user: id };
        let region = node_region(settings);
        outbox::record_account_at(&mut *tx, ext.as_ref(), region, at, &ctx, &set).await?;
        end_in_regions(&mut *tx, settings, &ended).await?;
        tx.commit()
            .await
            .context("the change could not be stored")?;
        Ok(line)
    }
    .await;
    db.close().await;
    done
}

/// `reset-password <email>`: sets the account's password, ends every session of it and
/// withdraws every reset link. An error when there is no such account.
pub async fn reset_password(
    settings: &Settings,
    ext: &Arc<dyn Extensions>,
    email: &str,
    password: &str,
) -> anyhow::Result<String> {
    let email = checked_email(email)?;
    checked_password(password)?;
    let hash = hash_password(password).await;
    let db = Db::open_accounts(settings, ext.as_ref()).await?;
    let done = async {
        let store = db.accounts()?;
        let mut tx = store.begin_accounts().await?;
        let Some(user) = tx.user_by_email(&email).await? else {
            bail!("no account with the address {email}");
        };
        tx.lock_user(&user.id).await?;
        tx.set_user_password(&user.id, Some(&hash)).await?;
        let ended = tx.delete_user_sessions(&user.id).await?;
        tx.delete_user_password_resets(&user.id).await?;
        tx.clear_failed_sign_ins(&user.id).await?;
        let set = Event::PasswordSetByOperator {
            user: user.id.clone(),
        };
        let (ctx, region) = (ExtContext::cli(), node_region(settings));
        outbox::record_account_at(&mut *tx, ext.as_ref(), region, now(), &ctx, &set).await?;
        end_in_regions(&mut *tx, settings, &ended).await?;
        tx.commit()
            .await
            .context("the change could not be stored")?;
        // The password is set: what follows cannot undo it. A server that is running counts
        // sign-ins per address; the count of the address is lifted (the other counts expire).
        // The hashes are keyed: with no secret for them the running server's key lives in its
        // memory alone, so there is nothing to lift from here and the count expires on its own.
        if !settings.limits_secret().is_empty() {
            let key =
                crate::limits::Limits::with_secret(0, settings.limits_secret()).key(&[&email]);
            if let Err(e) = store.delete_rate_key("L2", &key).await {
                tracing::warn!("the sign-in count of the address could not be cleared: {e:#}");
            }
        }
        let mut said = format!("the password of {email} is set; its sessions are ended");
        if settings.limits_secret().is_empty() {
            said.push_str(
                "\nthe hourly sign-in limit on the address expires on its own within the hour \
                 (set OSWX_COLLAB_CLUSTER_SECRET, the same as the server's, to lift it from here)",
            );
        }
        Ok(said)
    }
    .await;
    db.close().await;
    done
}

/// `disable-account <email>`: the account cannot sign in, its sessions end, and its open
/// documents close when the running server next rechecks access (within 30 s by default). Refused
/// for the last active server admin.
pub async fn disable_account(
    settings: &Settings,
    ext: &Arc<dyn Extensions>,
    email: &str,
) -> anyhow::Result<String> {
    set_account_disabled(settings, ext, email, true).await
}

/// `enable-account <email>`: lets a disabled account sign in again.
pub async fn enable_account(
    settings: &Settings,
    ext: &Arc<dyn Extensions>,
    email: &str,
) -> anyhow::Result<String> {
    set_account_disabled(settings, ext, email, false).await
}

async fn set_account_disabled(
    settings: &Settings,
    ext: &Arc<dyn Extensions>,
    email: &str,
    disabled: bool,
) -> anyhow::Result<String> {
    let email = checked_email(email)?;
    let db = Db::open_accounts(settings, ext.as_ref()).await?;
    let done = async {
        let mut tx = db.accounts()?.begin_accounts().await?;
        let Some(user) = tx.user_by_email(&email).await? else {
            bail!("no account with the address {email}");
        };
        let done = match set_disabled_ending(&mut *tx, &user.id, disabled, None).await? {
            Ok(done) => done,
            Err(AccountRefusal::NoSuchAccount) => bail!("no account with the address {email}"),
            Err(refusal) => bail!("{refusal}"),
        };
        let changed = done.changed;
        let events = disabling_events(&user.id, disabled, &done);
        if changed {
            let user = user.id;
            let event = if disabled {
                Event::AccountDisabled { user, by: None }
            } else {
                Event::AccountEnabled { user, by: None }
            };
            let (ctx, region) = (ExtContext::cli(), node_region(settings));
            outbox::record_account_at(&mut *tx, ext.as_ref(), region, now(), &ctx, &event).await?;
        }
        if settings.is_split() {
            push_event_at(&mut *tx, now(), None, &events).await?;
        }
        tx.commit()
            .await
            .context("the change could not be stored")?;
        if !changed {
            let state = if disabled { "disabled" } else { "enabled" };
            Ok(format!("account {email} is already {state}"))
        } else if disabled {
            Ok(format!(
                "account {email} disabled; its sessions ended (open documents close within 30 s)"
            ))
        } else {
            Ok(format!("account {email} enabled"))
        }
    }
    .await;
    db.close().await;
    done
}

/// The region an account event of a command is for: this node's on a split server.
fn node_region(settings: &Settings) -> Option<&str> {
    settings.is_split().then_some(settings.region.as_str())
}

/// Tells every region of a split server that the sessions `tokens` ended.
async fn end_in_regions(
    tx: &mut dyn AccountTx,
    settings: &Settings,
    tokens: &[String],
) -> anyhow::Result<()> {
    if !settings.is_split() {
        return Ok(());
    }
    let events = DirectoryEvent::sessions_ended(tokens, SIGN_IN, SIGN_IN_AGAIN);
    push_event_at(tx, now(), None, &events).await
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}
