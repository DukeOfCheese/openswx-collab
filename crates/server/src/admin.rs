//! What the operator's commands do (`openswx-collab-server migrate`, `db-status`,
//! `create-admin`, `reset-password`), and how a database is opened for a server with extensions.
//!
//! Each command answers the line to print, or the error to end with. They work on the database
//! directly, beside a server that may be running: a password set here takes effect at once for
//! sign-ins, and sessions ended here stop working when the running server next looks them up
//! (its cache keeps a session for a short while; `access_recheck` closes open documents).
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

use crate::accounts::{AccountRefusal, set_disabled};
use crate::config::{Database, Settings};
use crate::ext::{Context as ExtContext, Dialect, Event, Extensions, Migration, check_migrations};
use crate::outbox;
use crate::security::{PASSWORD_LEN, clean_email, hash_password};
use crate::store::postgres::PgConfig;
use crate::store::{
    AccountStore, ExtensionSchema, PgStore, SchemaError, SchemaStatus, SqliteStore, Store, User,
    new_id,
};

/// The database the settings name, of either kind, as the commands and the server's start use it.
#[derive(Debug, Clone)]
pub enum Db {
    Sqlite(SqliteStore),
    Postgres(PgStore),
}

impl Db {
    /// Connects without looking at the schema (for `migrate` and `db-status`).
    pub async fn connect(settings: &Settings) -> anyhow::Result<Self> {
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
    pub async fn open(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<Self> {
        let (url, auto) = (settings.database_url.as_str(), settings.auto_migrate);
        Ok(match settings.database()? {
            Database::Sqlite(_) => {
                let extension = migrations_of(ext, Dialect::Sqlite)?;
                Self::Sqlite(SqliteStore::open_with_extension(url, auto, &extension).await?)
            }
            Database::Postgres(_) => {
                let extension = migrations_of(ext, Dialect::Postgres)?;
                let config = PgConfig::from_settings(settings);
                Self::Postgres(PgStore::open_with_extension(url, auto, config, &extension).await?)
            }
        })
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
            ExtensionSchema {
                applied: 0,
                known: extension.len(),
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
    pub fn accounts(&self) -> Arc<dyn AccountStore> {
        self.store().account_store()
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

/// `migrate`: upgrades the schema whatever `auto_migrate` says. Answers `schema A -> B` or
/// `schema B: up to date`, and the same for the extension's migrations if it has any.
pub async fn migrate(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<String> {
    // Before anything is connected to (or, for SQLite, made).
    check_migrations(ext)?;
    let db = Db::connect(settings).await?;
    let done = async {
        let (before, ours_before) = db.status(ext).await?;
        let (after, ours) = db.migrate(ext).await?;
        let mut line = if before.current == after.current {
            format!("schema {}: up to date", version(after.current))
        } else {
            format!(
                "schema {} -> {}",
                version(before.current),
                version(after.current)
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
    .await;
    db.close().await;
    done
}

/// `db-status`: where the schema is and what this server needs, without changing anything. A
/// database this server could not use (newer, edited, not its own) is an error saying why, and so
/// is a SQLite file that does not exist (it is not created).
pub async fn db_status(settings: &Settings, ext: &dyn Extensions) -> anyhow::Result<String> {
    check_migrations(ext)?;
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
        if ours.known > 0 || ours.applied > 0 {
            line.push_str(&format!(
                "; extension migrations at {}, this server needs {}",
                ours.applied, ours.known
            ));
        }
        Ok(line)
    }
    .await;
    db.close().await;
    told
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
    let db = Db::open(settings, ext.as_ref()).await?;
    let done = async {
        let mut tx = db.accounts().begin_accounts().await?;
        let (line, id, was_admin) = match tx.user_by_email(&email).await? {
            Some(user) => {
                tx.lock_user(&user.id).await?;
                tx.set_user_password(&user.id, Some(&hash)).await?;
                tx.set_user_admin(&user.id, true).await?;
                tx.delete_user_sessions(&user.id).await?;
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
            outbox::record_account_at(&mut *tx, ext.as_ref(), at, &ctx, &granted).await?;
        }
        let set = Event::PasswordSetByOperator { user: id };
        outbox::record_account_at(&mut *tx, ext.as_ref(), at, &ctx, &set).await?;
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
    let db = Db::open(settings, ext.as_ref()).await?;
    let done = async {
        let store = db.accounts();
        let mut tx = store.begin_accounts().await?;
        let Some(user) = tx.user_by_email(&email).await? else {
            bail!("no account with the address {email}");
        };
        tx.lock_user(&user.id).await?;
        tx.set_user_password(&user.id, Some(&hash)).await?;
        tx.delete_user_sessions(&user.id).await?;
        tx.delete_user_password_resets(&user.id).await?;
        tx.clear_failed_sign_ins(&user.id).await?;
        let set = Event::PasswordSetByOperator {
            user: user.id.clone(),
        };
        outbox::record_account_at(&mut *tx, ext.as_ref(), now(), &ExtContext::cli(), &set).await?;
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
    let db = Db::open(settings, ext.as_ref()).await?;
    let done = async {
        let mut tx = db.accounts().begin_accounts().await?;
        let Some(user) = tx.user_by_email(&email).await? else {
            bail!("no account with the address {email}");
        };
        let changed = match set_disabled(&mut *tx, &user.id, disabled, None).await? {
            Ok(changed) => changed,
            Err(AccountRefusal::NoSuchAccount) => bail!("no account with the address {email}"),
            Err(refusal) => bail!("{refusal}"),
        };
        if changed {
            let user = user.id;
            let event = if disabled {
                Event::AccountDisabled { user, by: None }
            } else {
                Event::AccountEnabled { user, by: None }
            };
            outbox::record_account_at(&mut *tx, ext.as_ref(), now(), &ExtContext::cli(), &event)
                .await?;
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

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}
