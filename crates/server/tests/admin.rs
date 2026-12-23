//! The operator's commands as the binary runs them (`oswx_server::admin`), and an extension's
//! migrations: applied after the server's own by `migrate` and at start, shown by `db-status`.
//! On SQLite, or on PostgreSQL when the tests run against it.

mod common;

use std::sync::Arc;

use common::{PgSchema, TestServer, on_postgres};
use oswx_server::admin::{self, Db, MigrateScope};
use oswx_server::ext::{
    Dialect, Extensions, Migration, MigrationsError, NoExtensions, Scope, check_migrations,
};
use oswx_server::security::verify_password;
use oswx_server::store::{ExtensionSchema, SchemaError, Session, new_id};
use oswx_server::{AppState, Settings};
use serde_json::json;
use tempfile::TempDir;

/// `list` as migrations named for their place: `one`, `two`, ...
fn by_place(list: &[&'static str]) -> Vec<Migration> {
    const IDS: [&str; 4] = ["one", "two", "three", "four"];
    IDS.iter()
        .copied()
        .zip(list.iter().copied())
        .map(|(id, sql)| Migration {
            id,
            scope: Scope::Both,
            sql,
        })
        .collect()
}

/// `(id, sql)` pairs as migrations of the scope `both`.
fn both(list: &[(&'static str, &'static str)]) -> Vec<Migration> {
    list.iter()
        .map(|&(id, sql)| Migration {
            id,
            scope: Scope::Both,
            sql,
        })
        .collect()
}

/// An extension that brings these migrations.
struct Ext(Vec<&'static str>);

impl Extensions for Ext {
    fn migrations(&self, _dialect: Dialect) -> Vec<Migration> {
        by_place(&self.0)
    }
}

/// An extension whose migrations are these on SQLite and those on PostgreSQL.
struct PerDialect(Vec<&'static str>, Vec<&'static str>);

impl Extensions for PerDialect {
    fn migrations(&self, dialect: Dialect) -> Vec<Migration> {
        match dialect {
            Dialect::Sqlite => by_place(&self.0),
            Dialect::Postgres => by_place(&self.1),
        }
    }
}

/// An extension whose migrations are exactly these, in both dialects.
struct Named(
    Vec<(&'static str, &'static str)>,
    Vec<(&'static str, &'static str)>,
);

impl Extensions for Named {
    fn migrations(&self, dialect: Dialect) -> Vec<Migration> {
        match dialect {
            Dialect::Sqlite => both(&self.0),
            Dialect::Postgres => both(&self.1),
        }
    }
}

/// Refers to a table of the server's own: fails unless the server's migrations came first.
const FIRST: &str = "CREATE TABLE ext_seats (
        org_id VARCHAR(32) NOT NULL PRIMARY KEY REFERENCES orgs (id) ON DELETE CASCADE,
        seats BIGINT NOT NULL
    );
    CREATE INDEX ix_ext_seats_seats ON ext_seats (seats);";
const SECOND: &str =
    "CREATE TABLE ext_audit (id VARCHAR(32) NOT NULL PRIMARY KEY, what TEXT NOT NULL)";
const THIRD: &str = "ALTER TABLE ext_audit ADD COLUMN at DOUBLE PRECISION NOT NULL DEFAULT 0";
const BROKEN: &str = "CREATE TABLE ext_more (id BIGINT); THIS IS NOT SQL";

/// A database of the test's own, empty: a file in a temporary folder, or a schema in the test
/// PostgreSQL database.
struct Place {
    dir: TempDir,
    schema: Option<PgSchema>,
}

impl Place {
    async fn new() -> Self {
        let schema = if on_postgres() {
            Some(PgSchema::create().await)
        } else {
            None
        };
        Self {
            dir: TempDir::new().unwrap(),
            schema,
        }
    }

    fn settings(&self, auto_migrate: bool) -> Settings {
        let dir = self.dir.path().to_string_lossy().replace('\\', "/");
        Settings {
            database_url: match &self.schema {
                Some(schema) => schema.url.clone(),
                None => format!("sqlite://{dir}/collab.db"),
            },
            database_pool: 4,
            storage_url: format!("{dir}/storage"),
            auto_migrate,
            ..Settings::default()
        }
    }

    /// Checks what `db-status` says of the database while nothing has been made in it: on
    /// PostgreSQL, that it is empty; on SQLite, that there is no file, without making one.
    async fn nothing_yet(&self, ext: &dyn Extensions) {
        let said = admin::db_status(&self.settings(false), ext).await;
        if self.schema.is_some() {
            let said = said.unwrap();
            assert!(
                said.starts_with("database at none (an empty database); this server needs 10"),
                "{said}"
            );
            let ours = ext.migrations(Dialect::Postgres).len();
            assert_eq!(
                said.ends_with(&format!(
                    "extension migrations at 0, this server needs {ours}"
                )),
                ours > 0,
                "{said}"
            );
        } else {
            let said = said.unwrap_err().to_string();
            assert!(said.starts_with("there is no database at "), "{said}");
            assert!(said.contains("nothing was created"), "{said}");
            let left: Vec<_> = std::fs::read_dir(self.dir.path()).unwrap().collect();
            assert!(left.is_empty(), "db-status made {left:?}");
        }
    }

    /// Runs one statement on the database, in its own transaction.
    async fn sql(&self, statement: &str) -> anyhow::Result<()> {
        let db = Db::connect(&self.settings(true)).await?;
        let done = async {
            match &db {
                Db::Sqlite(db) => {
                    let mut tx = db.begin_tx().await?;
                    sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
                        .execute(tx.conn())
                        .await?;
                    tx.commit_tx().await
                }
                Db::Postgres(db) => {
                    let mut tx = db.begin_tx().await?;
                    sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
                        .execute(tx.conn())
                        .await?;
                    tx.commit_tx().await
                }
            }
        }
        .await;
        db.close().await;
        done
    }

    /// The extension migrations the database has recorded.
    async fn recorded(&self) -> Vec<i64> {
        let db = Db::connect(&self.settings(true)).await.unwrap();
        let query = "SELECT version FROM extension_migrations ORDER BY version";
        let versions = match &db {
            Db::Sqlite(db) => sqlx::query_scalar(query)
                .fetch_all(&mut *db.reader().await.unwrap())
                .await
                .unwrap(),
            Db::Postgres(db) => sqlx::query_scalar(query)
                .fetch_all(&mut *db.reader().await.unwrap())
                .await
                .unwrap(),
        };
        db.close().await;
        versions
    }
}

/// Opens as a server with `ext` starts, and closes again; the error if it would not start.
async fn start(place: &Place, auto_migrate: bool, ext: &dyn Extensions) -> anyhow::Result<()> {
    let db = Db::open(&place.settings(auto_migrate), ext).await?;
    db.close().await;
    Ok(())
}

fn schema_error(result: anyhow::Result<impl Sized>) -> SchemaError {
    match result {
        Ok(_) => panic!("the database was accepted"),
        Err(e) => e
            .downcast::<SchemaError>()
            .unwrap_or_else(|e| panic!("not a schema error: {e:#}")),
    }
}

// ------------------------------------------------------------------ extension migrations

#[tokio::test]
async fn an_empty_database_gets_the_servers_schema_and_then_the_extensions() {
    for auto_migrate in [true, false] {
        let place = Place::new().await;
        let ext = Ext(vec![FIRST, SECOND]);
        start(&place, auto_migrate, &ext).await.unwrap();
        assert_eq!(place.recorded().await, vec![1, 2]);
        // The extension's tables are there, beside the server's.
        place
            .sql("INSERT INTO orgs (id, name, created_at) VALUES ('o1', 'Org', 1.5)")
            .await
            .unwrap();
        place
            .sql("INSERT INTO ext_seats (org_id, seats) VALUES ('o1', 5)")
            .await
            .unwrap();
        place
            .sql("INSERT INTO ext_audit (id, what) VALUES ('a', 'b')")
            .await
            .unwrap();
        // Starting again changes nothing.
        start(&place, auto_migrate, &ext).await.unwrap();
        assert_eq!(place.recorded().await, vec![1, 2]);
        assert_eq!(
            admin::db_status(&place.settings(auto_migrate), &ext)
                .await
                .unwrap(),
            "database at 10; this server needs 10; extension migrations at 2, this server needs 2"
        );
    }
}

#[tokio::test]
async fn an_older_database_gets_them_from_migrate_or_at_start_when_that_is_allowed() {
    let place = Place::new().await;
    // The open-source server made the database.
    start(&place, true, &NoExtensions).await.unwrap();
    assert_eq!(
        admin::db_status(&place.settings(true), &NoExtensions)
            .await
            .unwrap(),
        "database at 10; this server needs 10"
    );
    let ext = Ext(vec![FIRST, SECOND]);
    assert_eq!(
        admin::db_status(&place.settings(false), &ext)
            .await
            .unwrap(),
        "database at 10; this server needs 10; extension migrations at 0, this server needs 2"
    );
    // A server that may not upgrade by itself does not start, and says what to do.
    let refused = schema_error(start(&place, false, &ext).await);
    assert_eq!(
        refused,
        SchemaError::ExtensionOutdated {
            applied: 0,
            known: 2
        }
    );
    assert!(
        refused
            .to_string()
            .contains("openswx-collab-server migrate"),
        "{refused}"
    );
    assert!(place.recorded().await.is_empty());
    // `migrate` applies them whatever the setting says.
    assert_eq!(
        admin::migrate(&place.settings(false), &ext).await.unwrap(),
        "schema 10: up to date; extension migrations 0 -> 2"
    );
    assert_eq!(place.recorded().await, vec![1, 2]);
    start(&place, false, &ext).await.unwrap();
    assert_eq!(
        admin::migrate(&place.settings(false), &ext).await.unwrap(),
        "schema 10: up to date; extension migrations 2: up to date"
    );

    // A later version of the extension brings a third: only that one is applied (the first two
    // would fail a second time), at start when upgrading is allowed.
    let later = Ext(vec![FIRST, SECOND, THIRD]);
    assert_eq!(
        schema_error(start(&place, false, &later).await),
        SchemaError::ExtensionOutdated {
            applied: 2,
            known: 3
        }
    );
    start(&place, true, &later).await.unwrap();
    assert_eq!(place.recorded().await, vec![1, 2, 3]);
    place
        .sql("INSERT INTO ext_audit (id, what, at) VALUES ('a', 'b', 2.5)")
        .await
        .unwrap();
}

#[tokio::test]
async fn migrate_builds_an_empty_database_with_both() {
    let place = Place::new().await;
    let ext = Ext(vec![FIRST, SECOND]);
    place.nothing_yet(&ext).await;
    assert_eq!(
        admin::migrate(&place.settings(false), &ext).await.unwrap(),
        "schema none -> 10; extension migrations 0 -> 2"
    );
    assert_eq!(place.recorded().await, vec![1, 2]);
    // Without an extension nothing is said of extensions.
    let plain = Place::new().await;
    plain.nothing_yet(&NoExtensions).await;
    assert_eq!(
        admin::migrate(&plain.settings(false), &NoExtensions)
            .await
            .unwrap(),
        "schema none -> 10"
    );
    assert_eq!(
        admin::migrate(&plain.settings(false), &NoExtensions)
            .await
            .unwrap(),
        "schema 10: up to date"
    );
}

#[tokio::test]
async fn an_extension_migration_that_fails_leaves_nothing_of_its_run_behind() {
    let place = Place::new().await;
    start(&place, true, &NoExtensions).await.unwrap();
    // The second of two fails: the first is not kept either.
    let broken = Ext(vec![SECOND, BROKEN]);
    for attempt in [
        start(&place, true, &broken).await.map(|()| String::new()),
        admin::migrate(&place.settings(true), &broken).await,
    ] {
        let failed = attempt.unwrap_err();
        let said = format!("{failed:#}");
        assert!(said.contains("extension migration 2 failed"), "{said}");
        assert!(place.recorded().await.is_empty());
        assert!(
            place
                .sql("INSERT INTO ext_audit (id, what) VALUES ('a', 'b')")
                .await
                .is_err(),
            "the first migration's table was kept"
        );
        assert!(
            place
                .sql("INSERT INTO ext_more (id) VALUES (1)")
                .await
                .is_err()
        );
    }
    // The server's own tables are as they were, and a mended extension goes in whole.
    place
        .sql("INSERT INTO orgs (id, name, created_at) VALUES ('o1', 'Org', 1.5)")
        .await
        .unwrap();
    start(&place, true, &Ext(vec![SECOND, THIRD]))
        .await
        .unwrap();
    assert_eq!(place.recorded().await, vec![1, 2]);
}

#[tokio::test]
async fn a_database_an_extension_cannot_stand_on_is_refused() {
    let place = Place::new().await;
    start(&place, true, &Ext(vec![FIRST, SECOND]))
        .await
        .unwrap();

    // An applied migration was edited.
    let edited = "CREATE TABLE ext_audit (id VARCHAR(64) NOT NULL PRIMARY KEY, what TEXT NOT NULL)";
    for auto_migrate in [true, false] {
        assert_eq!(
            schema_error(start(&place, auto_migrate, &Ext(vec![FIRST, edited])).await),
            SchemaError::ExtensionChanged { version: 2 }
        );
    }
    assert_eq!(
        schema_error(admin::migrate(&place.settings(true), &Ext(vec![FIRST, edited, THIRD])).await),
        SchemaError::ExtensionChanged { version: 2 }
    );
    assert_eq!(
        schema_error(admin::db_status(&place.settings(true), &Ext(vec![edited])).await),
        SchemaError::ExtensionChanged { version: 1 }
    );

    // An older version of the extension than the one that wrote the database.
    let older = Ext(vec![FIRST]);
    let refused = schema_error(start(&place, true, &older).await);
    assert_eq!(
        refused,
        SchemaError::ExtensionNewer {
            applied: 2,
            known: 1
        }
    );
    assert!(refused.to_string().contains("newer version"), "{refused}");
    assert_eq!(
        schema_error(admin::migrate(&place.settings(true), &older).await),
        SchemaError::ExtensionNewer {
            applied: 2,
            known: 1
        }
    );
    // The server without any extension takes the database as it is, and says what it found.
    start(&place, false, &NoExtensions).await.unwrap();
    assert_eq!(
        admin::db_status(&place.settings(false), &NoExtensions)
            .await
            .unwrap(),
        "database at 10; this server needs 10; extension migrations at 2, this server needs 0"
    );

    // A record with a gap, or one somebody wrote by hand.
    place
        .sql("DELETE FROM extension_migrations WHERE version = 1")
        .await
        .unwrap();
    assert_eq!(
        schema_error(start(&place, true, &Ext(vec![FIRST, SECOND])).await),
        SchemaError::ExtensionRecord
    );
    assert_eq!(
        place.recorded().await,
        vec![2],
        "nothing was applied on top of it"
    );
    place.sql("DELETE FROM extension_migrations").await.unwrap();
    place
        .sql("INSERT INTO extension_migrations (version, checksum, applied_at) VALUES (1, 'x', 0)")
        .await
        .unwrap();
    assert_eq!(
        schema_error(start(&place, true, &Ext(vec![FIRST])).await),
        SchemaError::ExtensionChanged { version: 1 }
    );
    for bad in [0, -1, 7] {
        place.sql("DELETE FROM extension_migrations").await.unwrap();
        place
            .sql(&format!(
                "INSERT INTO extension_migrations (version, checksum, applied_at) VALUES ({bad}, \
                 '{}', 0)",
                ExtensionSchema::checksum(FIRST)
            ))
            .await
            .unwrap();
        assert_eq!(
            schema_error(start(&place, true, &Ext(vec![FIRST])).await),
            SchemaError::ExtensionRecord,
            "{bad}"
        );
    }
}

#[test]
fn the_extension_record_is_compared_place_by_place() {
    let sum = |m: &str| ExtensionSchema::checksum(m);
    let had = |n: usize| -> Vec<(i64, String)> {
        [FIRST, SECOND, THIRD][..n]
            .iter()
            .enumerate()
            .map(|(i, m)| (i as i64 + 1, sum(m)))
            .collect()
    };
    assert_eq!(sum("").len(), 64);
    assert_ne!(sum(FIRST), sum(SECOND));
    let status = ExtensionSchema::compare(&had(1), &[FIRST, SECOND, THIRD]).unwrap();
    assert_eq!((status.applied, status.known), (1, 3));
    assert_eq!((status.pending(), status.unknown()), (2, 0));
    let status = ExtensionSchema::compare(&had(3), &[FIRST]).unwrap();
    assert_eq!((status.pending(), status.unknown()), (0, 2));
    let status = ExtensionSchema::compare(&[], &[]).unwrap();
    assert_eq!((status.pending(), status.unknown()), (0, 0));
    assert_eq!(
        ExtensionSchema::compare(&had(2), &[SECOND, FIRST]),
        Err(SchemaError::ExtensionChanged { version: 1 })
    );
    assert_eq!(
        ExtensionSchema::compare(&[(2, sum(SECOND))], &[FIRST, SECOND]),
        Err(SchemaError::ExtensionRecord)
    );
    assert_eq!(
        ExtensionSchema::compare(&[(1, sum(FIRST)), (1, sum(FIRST))], &[FIRST, SECOND]),
        Err(SchemaError::ExtensionRecord)
    );
}

#[tokio::test]
async fn a_server_built_from_settings_starts_with_its_extensions_tables() {
    let place = Place::new().await;
    let ext = Arc::new(Ext(vec![FIRST, SECOND]));
    let state = AppState::from_settings_with(place.settings(true), ext.clone())
        .await
        .unwrap();
    assert_eq!(state.ext.migrations(Dialect::Sqlite).len(), 2);
    assert_eq!(state.accounts.user_count().await.unwrap(), 0);
    state.shutdown().await;
    assert_eq!(place.recorded().await, vec![1, 2]);
    // An existing database and a server that may not upgrade it: it does not start.
    let later = Arc::new(Ext(vec![FIRST, SECOND, THIRD]));
    let Err(refused) = AppState::from_settings_with(place.settings(false), later).await else {
        panic!("the server started")
    };
    assert_eq!(
        refused.downcast::<SchemaError>().unwrap(),
        SchemaError::ExtensionOutdated {
            applied: 2,
            known: 3
        }
    );
}

// ------------------------------------------------------------------ accounts

const PASSWORD: &str = "a long enough password";

#[tokio::test]
async fn create_admin_makes_the_account_or_takes_an_existing_one_over() {
    let place = Place::new().await;
    let settings = place.settings(true);
    let none: Arc<dyn Extensions> = Arc::new(NoExtensions);
    // On a database that does not exist yet: it is built.
    let said = admin::create_admin(&settings, &none, " Ada@Example.COM ", None, PASSWORD)
        .await
        .unwrap();
    assert_eq!(said, "created the server admin ada@example.com");
    assert!(!said.contains(PASSWORD));
    let db = Db::connect(&settings).await.unwrap();
    let store = db.accounts().unwrap();
    let ada = store
        .user_by_email("ada@example.com")
        .await
        .unwrap()
        .unwrap();
    assert!(ada.is_server_admin && ada.email_verified && ada.active());
    assert_eq!(ada.name, "ada");
    assert!(verify_password(PASSWORD, ada.password_hash.as_deref().unwrap()).await);
    assert_eq!(store.user_count().await.unwrap(), 1);

    // An account that exists (an ordinary one, signed in, with a reset link out): the password
    // is replaced, it becomes an admin, and its sessions and reset links end.
    let bob_id = new_id();
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_user(&oswx_server::store::User {
        id: bob_id.clone(),
        email: "bob@example.com".into(),
        name: "Bob B".into(),
        password_hash: Some("not a hash".into()),
        is_server_admin: false,
        disabled: false,
        email_verified: false,
        created_at: 5.0,
        deleted_at: None,
    })
    .await
    .unwrap();
    tx.insert_session(&Session {
        token_hash: "h".repeat(64),
        user_id: bob_id.clone(),
        created_at: 5.0,
        expires_at: 4e9,
        label: String::new(),
    })
    .await
    .unwrap();
    tx.insert_password_reset(&oswx_server::store::PasswordReset {
        token_hash: "r".repeat(64),
        user_id: bob_id.clone(),
        expires_at: 4e9,
    })
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let said = admin::create_admin(
        &settings,
        &none,
        "bob@example.com",
        Some("Robert"),
        PASSWORD,
    )
    .await
    .unwrap();
    assert_eq!(
        said,
        "bob@example.com is now a server admin; its password is set and its sessions are ended"
    );
    let bob = store.user_by_id(&bob_id).await.unwrap().unwrap();
    assert!(bob.is_server_admin);
    assert_eq!(bob.name, "Bob B", "an existing account keeps its name");
    assert!(!bob.email_verified, "and what else it had");
    assert!(verify_password(PASSWORD, bob.password_hash.as_deref().unwrap()).await);
    assert!(store.user_sessions(&bob_id).await.unwrap().is_empty());
    assert!(
        store
            .session_by_hash(&"h".repeat(64))
            .await
            .unwrap()
            .is_none()
    );
    // Ada was not touched.
    assert_eq!(
        store.user_by_email("ada@example.com").await.unwrap(),
        Some(ada)
    );
    assert_eq!(store.user_count().await.unwrap(), 2);
    db.close().await;

    // A name of the operator's choosing.
    admin::create_admin(
        &settings,
        &none,
        "cy@example.com",
        Some("  Cy Young "),
        PASSWORD,
    )
    .await
    .unwrap();
    let db = Db::connect(&settings).await.unwrap();
    let cy = db
        .accounts()
        .unwrap()
        .user_by_email("cy@example.com")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cy.name, "Cy Young");
    db.close().await;
}

#[tokio::test]
async fn reset_password_sets_it_and_ends_the_sessions_of_an_account_that_exists() {
    // A running server with an account signed in.
    let server = TestServer::start().await;
    let (token, id) = server.register("ada@example.com").await;
    let settings = (*server.state.settings).clone();
    let none: Arc<dyn Extensions> = Arc::new(NoExtensions);

    let unknown = admin::reset_password(&settings, &none, "nobody@example.com", PASSWORD)
        .await
        .unwrap_err();
    assert_eq!(
        unknown.to_string(),
        "no account with the address nobody@example.com"
    );

    // (A failed sign-in, counted against the address.)
    let wrong = json!({"email": "ada@example.com", "password": "not the password"});
    assert_eq!(server.post("/api/auth/login", None, wrong).await.0, 401);
    const COUNTED: &str = "SELECT COUNT(*) FROM rate_counts WHERE kind = 'L2'";
    assert_eq!(server.account_scalar::<i64>(COUNTED).await, 1);

    let said = admin::reset_password(&settings, &none, "ADA@example.com", PASSWORD)
        .await
        .unwrap();
    // With no secret the server's key is in its memory alone, so the count cannot be lifted
    // from here. A split server always has one (the directory's), and lifts it.
    let set = "the password of ada@example.com is set; its sessions are ended";
    if settings.is_split() {
        assert_eq!(said, set);
        assert_eq!(server.account_scalar::<i64>(COUNTED).await, 0);
    } else {
        assert_eq!(
            said,
            format!(
                "{set}\nthe hourly sign-in limit on the address expires on its own within the \
                 hour (set OSWX_COLLAB_CLUSTER_SECRET, the same as the server's, to lift it from \
                 here)"
            )
        );
        assert_eq!(server.account_scalar::<i64>(COUNTED).await, 1);
    }
    assert!(
        server
            .state
            .accounts
            .user_sessions(&id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        server
            .state
            .accounts
            .session_by_hash(&oswx_server::security::token_hash(&token))
            .await
            .unwrap()
            .is_none()
    );
    // The new password signs in; the old one does not.
    let (status, _) = server
        .post(
            "/api/auth/login",
            None,
            json!({"email": "ada@example.com", "password": common::PASSWORD}),
        )
        .await;
    assert_eq!(status, 401);
    let again = server.login("ada@example.com", PASSWORD).await;
    assert_eq!(server.get("/api/me", Some(&again)).await.0, 200);
}

#[tokio::test]
async fn the_account_commands_refuse_what_is_not_an_address_or_a_password() {
    let place = Place::new().await;
    let settings = place.settings(true);
    let none: Arc<dyn Extensions> = Arc::new(NoExtensions);
    let long = "x".repeat(201);
    for email in [
        "",
        "ada",
        "ada@",
        "@example.com",
        "ada@example",
        "a b@example.com",
        "ada@example.com\0",
    ] {
        for said in [
            admin::create_admin(&settings, &none, email, None, PASSWORD)
                .await
                .unwrap_err(),
            admin::reset_password(&settings, &none, email, PASSWORD)
                .await
                .unwrap_err(),
        ] {
            assert_eq!(said.to_string(), "not an email address", "{email:?}");
        }
    }
    for password in [
        "",
        "short",
        "1234567",
        long.as_str(),
        "with a zero \0 in it",
    ] {
        for said in [
            admin::create_admin(&settings, &none, "ada@example.com", None, password)
                .await
                .unwrap_err(),
            admin::reset_password(&settings, &none, "ada@example.com", password)
                .await
                .unwrap_err(),
        ] {
            let said = said.to_string();
            assert!(said.starts_with("the password must"), "{said}");
            assert!(password.len() < 6 || !said.contains(password), "{said}");
        }
    }
    let said = admin::create_admin(&settings, &none, "ada@example.com", Some(&long), PASSWORD)
        .await
        .unwrap_err();
    assert_eq!(said.to_string(), "the name must be at most 200 characters");
    // Nothing was made by any of that (not even the database, for a bad address or password).
    let db = Db::connect(&settings).await.unwrap();
    assert_eq!(db.status(none.as_ref()).await.unwrap().0.current, None);
    db.close().await;
}

// ------------------------------------------------------------------ a list for each dialect

/// Only SQLite takes this.
const SQLITE_ONLY: &str =
    "CREATE TABLE ext_counter (id INTEGER PRIMARY KEY AUTOINCREMENT, n BIGINT)";
/// Only PostgreSQL takes this.
const POSTGRES_ONLY: &str =
    "CREATE TABLE ext_counter (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, n BIGINT)";

#[tokio::test]
async fn each_database_gets_the_migrations_written_for_it() {
    let place = Place::new().await;
    let ext = PerDialect(vec![SQLITE_ONLY, SECOND], vec![POSTGRES_ONLY, SECOND]);
    assert_eq!(check_migrations(&ext), Ok(()));
    start(&place, true, &ext).await.unwrap();
    assert_eq!(place.recorded().await, vec![1, 2]);
    place
        .sql("INSERT INTO ext_counter (n) VALUES (5)")
        .await
        .unwrap();
    // The other database's words would not have done: the lists really are apart.
    let other = Place::new().await;
    let swapped = PerDialect(vec![POSTGRES_ONLY, SECOND], vec![SQLITE_ONLY, SECOND]);
    let failed = start(&other, true, &swapped).await.unwrap_err();
    assert!(
        format!("{failed:#}").contains("extension migration 1 failed"),
        "{failed:#}"
    );
    assert!(other.recorded().await.is_empty());
}

#[tokio::test]
async fn an_extension_with_a_different_number_of_migrations_per_dialect_is_refused() {
    let place = Place::new().await;
    // Whichever database this runs on has the right number for itself; the other has one more.
    for uneven in [
        PerDialect(vec![FIRST], vec![FIRST, SECOND]),
        PerDialect(vec![FIRST, SECOND], vec![FIRST]),
    ] {
        let sqlite = uneven.0.len();
        let counts = MigrationsError::Counts {
            sqlite,
            postgres: 3 - sqlite,
        };
        assert_eq!(check_migrations(&uneven), Err(counts.clone()));
        for refused in [
            start(&place, true, &uneven).await.unwrap_err(),
            admin::migrate(&place.settings(true), &uneven)
                .await
                .unwrap_err(),
        ] {
            assert_eq!(refused.downcast::<MigrationsError>().unwrap(), counts);
        }
    }
    // Nothing was applied by any of that.
    start(&place, true, &NoExtensions).await.unwrap();
    assert!(place.recorded().await.is_empty());
}

#[tokio::test]
async fn an_extension_whose_dialects_have_different_steps_is_refused_before_anything_is_opened() {
    // The same number of migrations; the steps are not the same at one place.
    let crossed = Named(
        vec![("seats", FIRST), ("audit", SECOND)],
        vec![("audit", SECOND), ("seats", FIRST)],
    );
    let twice = Named(
        vec![("seats", FIRST), ("seats", SECOND)],
        vec![("seats", FIRST), ("seats", SECOND)],
    );
    let uneven = PerDialect(vec![FIRST], vec![FIRST, SECOND]);
    let place = Place::new().await;
    for (ext, expected) in [
        (
            &crossed as &dyn Extensions,
            MigrationsError::Ids {
                version: 1,
                sqlite: "seats",
                postgres: "audit",
            },
        ),
        (&twice, MigrationsError::Repeated { id: "seats" }),
        (
            &uneven,
            MigrationsError::Counts {
                sqlite: 1,
                postgres: 2,
            },
        ),
    ] {
        assert_eq!(check_migrations(ext), Err(expected.clone()));
        // A database nobody can reach: the check comes first, so that is not what is said ...
        let mut nowhere = place.settings(true);
        nowhere.database_url = "postgres://user:pass@127.0.0.1:1/nothing".into();
        for refused in [
            admin::migrate(&nowhere, ext).await.unwrap_err(),
            admin::db_status(&nowhere, ext).await.unwrap_err(),
            Db::open(&nowhere, ext).await.unwrap_err(),
        ] {
            assert_eq!(refused.downcast::<MigrationsError>().unwrap(), expected);
        }
        // ... and on SQLite nothing is made: no file, no folder.
        for refused in [
            admin::migrate(&place.settings(true), ext)
                .await
                .unwrap_err(),
            start(&place, true, ext).await.unwrap_err(),
        ] {
            assert_eq!(refused.downcast::<MigrationsError>().unwrap(), expected);
        }
        if !on_postgres() {
            let left: Vec<_> = std::fs::read_dir(place.dir.path()).unwrap().collect();
            assert!(left.is_empty(), "{left:?}");
        }
    }
    // The steps the same in both, under ids of their own: taken.
    let named = Named(
        vec![("0001_seats", FIRST), ("0002_audit", SECOND)],
        vec![("0001_seats", FIRST), ("0002_audit", SECOND)],
    );
    start(&place, true, &named).await.unwrap();
    assert_eq!(place.recorded().await, vec![1, 2]);
}

// ------------------------------------------------------------------ events and disabling

/// The events waiting in the outbox of the database at `settings`, in the order they were
/// written. (The commands deliver nothing: a running server does.)
async fn waiting(settings: &Settings) -> Vec<(oswx_server::ext::Context, oswx_server::ext::Event)> {
    let db = Db::connect(settings).await.unwrap();
    let rows = db.store().outbox_after(&["event"], 0, 100).await.unwrap();
    db.close().await;
    rows.iter()
        .map(|row| {
            let payload: serde_json::Value = serde_json::from_str(&row.payload).unwrap();
            (
                serde_json::from_value(payload["ctx"].clone()).unwrap(),
                serde_json::from_value(payload["event"].clone()).unwrap(),
            )
        })
        .collect()
}

/// An extension that keeps what it is told.
#[derive(Default)]
struct Seen(std::sync::Mutex<Vec<(oswx_server::ext::Context, oswx_server::ext::Event)>>);

#[async_trait::async_trait]
impl Extensions for Seen {
    async fn on_event(&self, delivery: &oswx_server::ext::Delivery) -> anyhow::Result<()> {
        let ctx = &delivery.ctx;
        let event = &delivery.event;
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((ctx.clone(), event.clone()));
        Ok(())
    }
}

#[tokio::test]
async fn cli_commands_record_events() {
    use oswx_server::ext::Event;
    let place = Place::new().await;
    let settings = place.settings(true);
    let seen = Arc::new(Seen::default());
    let ext: Arc<dyn Extensions> = seen.clone();

    admin::create_admin(&settings, &ext, "ada@example.com", None, PASSWORD)
        .await
        .unwrap();
    let db = Db::connect(&settings).await.unwrap();
    let ada = db
        .accounts()
        .unwrap()
        .user_by_email("ada@example.com")
        .await
        .unwrap()
        .unwrap()
        .id;
    // A second admin, so that the first may be disabled.
    admin::create_admin(&settings, &ext, "bob@example.com", None, PASSWORD)
        .await
        .unwrap();
    let bob = db
        .accounts()
        .unwrap()
        .user_by_email("bob@example.com")
        .await
        .unwrap()
        .unwrap()
        .id;
    db.close().await;
    admin::reset_password(&settings, &ext, "ada@example.com", PASSWORD)
        .await
        .unwrap();
    let said = admin::disable_account(&settings, &ext, "ada@example.com")
        .await
        .unwrap();
    assert_eq!(
        said,
        "account ada@example.com disabled; its sessions ended (open documents close within 30 s)"
    );
    // Already as asked: no event.
    admin::disable_account(&settings, &ext, "ada@example.com")
        .await
        .unwrap();
    let said = admin::enable_account(&settings, &ext, "ada@example.com")
        .await
        .unwrap();
    assert_eq!(said, "account ada@example.com enabled");

    let got = waiting(&settings).await;
    let kinds: Vec<Event> = got.iter().map(|(_, e)| e.clone()).collect();
    assert_eq!(
        kinds,
        vec![
            Event::ServerAdminGranted {
                user: ada.clone(),
                by: None
            },
            Event::PasswordSetByOperator { user: ada.clone() },
            Event::ServerAdminGranted {
                user: bob.clone(),
                by: None
            },
            Event::PasswordSetByOperator { user: bob },
            Event::PasswordSetByOperator { user: ada.clone() },
            Event::AccountDisabled {
                user: ada.clone(),
                by: None
            },
            Event::AccountEnabled {
                user: ada,
                by: None
            },
        ]
    );
    for (ctx, _) in &got {
        assert_eq!(ctx.client.as_deref(), Some("cli"));
        assert_eq!(ctx.actor, None);
    }
    // Making an existing admin one again grants nothing new.
    admin::create_admin(&settings, &ext, "bob@example.com", None, PASSWORD)
        .await
        .unwrap();
    assert_eq!(waiting(&settings).await.len(), got.len() + 1);
    assert!(seen.0.lock().unwrap().is_empty(), "no server delivers");
}

#[tokio::test]
async fn cli_disable_refuses_the_last_admin() {
    let place = Place::new().await;
    let settings = place.settings(true);
    let seen = Arc::new(Seen::default());
    let ext: Arc<dyn Extensions> = seen.clone();
    admin::create_admin(&settings, &ext, "ada@example.com", None, PASSWORD)
        .await
        .unwrap();
    let before = waiting(&settings).await.len();
    let refused = admin::disable_account(&settings, &ext, "ada@example.com")
        .await
        .unwrap_err();
    assert_eq!(
        refused.to_string(),
        "the last server admin cannot be disabled"
    );
    let unknown = admin::disable_account(&settings, &ext, "nobody@example.com")
        .await
        .unwrap_err();
    assert_eq!(
        unknown.to_string(),
        "no account with the address nobody@example.com"
    );
    let bad = admin::enable_account(&settings, &ext, "not an address")
        .await
        .unwrap_err();
    assert_eq!(bad.to_string(), "not an email address");
    assert_eq!(
        waiting(&settings).await.len(),
        before,
        "nothing was recorded"
    );
    let db = Db::connect(&settings).await.unwrap();
    let ada = db
        .accounts()
        .unwrap()
        .user_by_email("ada@example.com")
        .await
        .unwrap()
        .unwrap();
    db.close().await;
    assert!(!ada.disabled);
}

// ------------------------------------------------------------------ a split server

/// A directory and a region of the test's own, empty, and the settings of a server over them
/// (PostgreSQL only).
struct Halves {
    directory: PgSchema,
    region: Place,
}

impl Halves {
    async fn new() -> Self {
        Self {
            directory: PgSchema::create().await,
            region: Place::new().await,
        }
    }

    fn settings(&self) -> Settings {
        Settings {
            directory_database_url: self.directory.url.clone(),
            directory_secret: common::TEST_DIRECTORY_SECRET.to_owned(),
            region: "us-1".into(),
            ..self.region.settings(true)
        }
    }
}

/// The one value a query answers on the database at `url`.
async fn value<T>(url: &str, query: &str) -> T
where
    T: Send + Unpin + for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>,
{
    use sqlx::Connection as _;
    let mut conn = sqlx::PgConnection::connect(url).await.unwrap();
    let got = sqlx::query_scalar(sqlx::AssertSqlSafe(query.to_owned()))
        .fetch_one(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    conn.close().await.unwrap();
    got
}

/// The versions of the server's migrations the database at `url` has had; none when nothing has
/// been made in it.
async fn applied(url: &str) -> Vec<i64> {
    let has: i64 = value(
        url,
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() \
         AND table_name = '_sqlx_migrations'",
    )
    .await;
    if has == 0 {
        return Vec::new();
    }
    value(
        url,
        "SELECT array_agg(version ORDER BY version) FROM _sqlx_migrations",
    )
    .await
}

const DIRECTORY_STEPS: [i64; 6] = [1, 2, 3, 4, 5, 9];
const REGION_STEPS: [i64; 9] = [1, 2, 3, 4, 5, 6, 7, 8, 10];

#[tokio::test]
async fn migrate_upgrades_the_database_its_scope_names() {
    // One database: `all`, and there is nothing else to name.
    let place = Place::new().await;
    let settings = place.settings(true);
    for scope in [MigrateScope::Directory, MigrateScope::Region] {
        let refused = admin::migrate_scope(&settings, &NoExtensions, Some(scope))
            .await
            .unwrap_err();
        assert!(refused.to_string().contains("--scope all"), "{refused}");
    }
    place.nothing_yet(&NoExtensions).await;
    assert_eq!(
        admin::migrate_scope(&settings, &NoExtensions, Some(MigrateScope::All))
            .await
            .unwrap(),
        "schema none -> 10"
    );
    assert_eq!(
        admin::migrate(&settings, &NoExtensions).await.unwrap(),
        "schema 10: up to date"
    );
    if !on_postgres() {
        return;
    }
    // Split: the region unless told otherwise.
    for (scope, directory, region, said) in [
        (None, false, true, "region: schema none -> 10"),
        (
            Some(MigrateScope::Region),
            false,
            true,
            "region: schema none -> 10",
        ),
        (
            Some(MigrateScope::Directory),
            true,
            false,
            "directory: schema none -> 9",
        ),
        (
            Some(MigrateScope::All),
            true,
            true,
            "directory: schema none -> 9\nregion: schema none -> 10",
        ),
    ] {
        let halves = Halves::new().await;
        let settings = halves.settings();
        assert_eq!(
            admin::migrate_scope(&settings, &NoExtensions, scope)
                .await
                .unwrap(),
            said,
            "{scope:?}"
        );
        let expected = |had: bool, steps: &[i64]| if had { steps.to_vec() } else { Vec::new() };
        assert_eq!(
            applied(&halves.directory.url).await,
            expected(directory, &DIRECTORY_STEPS),
            "{scope:?}"
        );
        assert_eq!(
            applied(&settings.database_url).await,
            expected(region, &REGION_STEPS),
            "{scope:?}"
        );
    }
}

#[tokio::test]
async fn a_half_taken_as_one_database_is_told_and_left_alone() {
    if !on_postgres() {
        return;
    }
    let halves = Halves::new().await;
    admin::migrate(&halves.settings(), &NoExtensions)
        .await
        .unwrap();
    // The region's database taken for both halves of another lacks 0009, below its 0010: a
    // half, which one database's `migrate` leaves alone.
    let whole = halves.region.settings(true);
    assert_eq!(
        admin::db_status(&whole, &NoExtensions).await.unwrap(),
        "database at 10; this server needs 10; it is a split server's region"
    );
    let said = admin::migrate(&whole, &NoExtensions).await.unwrap_err();
    assert!(
        format!("{said:#}").contains("a split server's region"),
        "{said:#}"
    );
}

/// An extension with a step for the directory and two for the regions.
struct Scoped;

impl Extensions for Scoped {
    fn migrations(&self, _dialect: Dialect) -> Vec<Migration> {
        [
            (
                "one",
                Scope::Directory,
                "CREATE TABLE ext_plans (id BIGINT)",
            ),
            ("two", Scope::Region, "CREATE TABLE ext_audit (id BIGINT)"),
            ("three", Scope::Region, "CREATE TABLE ext_more (id BIGINT)"),
        ]
        .into_iter()
        .map(|(id, scope, sql)| Migration { id, scope, sql })
        .collect()
    }
}

#[tokio::test]
async fn db_status_of_a_split_server_counts_each_halfs_own_steps() {
    if !on_postgres() {
        return;
    }
    let halves = Halves::new().await;
    let settings = halves.settings();
    assert_eq!(
        admin::db_status(&settings, &Scoped).await.unwrap(),
        "directory: database at none (an empty database); this server needs 9; extension \
         migrations at 0, this server needs 1\n\
         region: database at none (an empty database); this server needs 10; extension \
         migrations at 0, this server needs 2"
    );
    assert_eq!(applied(&halves.directory.url).await, Vec::<i64>::new());
    assert_eq!(applied(&settings.database_url).await, Vec::<i64>::new());
    admin::migrate_scope(&settings, &Scoped, Some(MigrateScope::All))
        .await
        .unwrap();
    assert_eq!(
        admin::db_status(&settings, &Scoped).await.unwrap(),
        "directory: database at 9; this server needs 9; extension migrations at 1, this server \
         needs 1\n\
         region: database at 10; this server needs 10; extension migrations at 2, this server \
         needs 2"
    );
}

#[tokio::test]
async fn region_add_adds_or_changes_a_region() {
    let none = NoExtensions;
    let place = Place::new().await;
    let refused = admin::region_add(
        &place.settings(true),
        &none,
        "us-1",
        None,
        "https://us.example.com",
        None,
    )
    .await
    .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("OSWX_COLLAB_DIRECTORY_DATABASE_URL"),
        "{refused}"
    );
    assert!(admin::region_list(&place.settings(true)).await.is_err());
    place.nothing_yet(&none).await;
    if !on_postgres() {
        return;
    }
    let halves = Halves::new().await;
    let settings = halves.settings();
    assert_eq!(admin::region_list(&settings).await.unwrap(), "no regions");
    assert_eq!(applied(&halves.directory.url).await, Vec::<i64>::new());
    let add = async |id: &str, name: Option<&str>, api_base: &str, accepting: Option<bool>| {
        admin::region_add(&settings, &none, id, name, api_base, accepting).await
    };
    assert_eq!(
        add("us-1", None, "https://US.example.com:443/", None)
            .await
            .unwrap(),
        "added the region us-1 at https://us.example.com"
    );
    assert_eq!(
        admin::region_list(&settings).await.unwrap(),
        "us-1  https://us.example.com  accepting  us-1"
    );
    add(
        "us-1",
        Some("United States"),
        "https://a.example.com:8443",
        Some(false),
    )
    .await
    .unwrap();
    // What is not given stays.
    assert_eq!(
        add("us-1", None, "http://127.0.0.1:8787", None)
            .await
            .unwrap(),
        "changed the region us-1: at http://127.0.0.1:8787"
    );
    assert_eq!(
        admin::region_list(&settings).await.unwrap(),
        "us-1  http://127.0.0.1:8787  not accepting  United States"
    );
    for base in ["http://localhost:1", "http://[::1]:1", "http://127.9.9.9"] {
        add("eu-1", None, base, None).await.unwrap();
    }
    assert_eq!(
        value::<i64>(
            &halves.directory.url,
            "SELECT COUNT(*) FROM region_cursors WHERE last_id = 0"
        )
        .await,
        2
    );

    let long = format!("https://{}", "a".repeat(2049 - "https://".len()));
    assert_eq!(long.len(), 2049);
    for base in [
        "ftp://x",
        "https://u:p4ssword@x",
        "https://u@x",
        "https://x/path",
        "https://x?q=1",
        "https://x?",
        "https://x#f",
        "http://example.com",
        "http://10.0.0.1",
        "x.example.com",
        "",
        long.as_str(),
    ] {
        let refused = add("ap-1", None, base, None).await.unwrap_err().to_string();
        assert!(
            refused.starts_with("--api-base must be "),
            "{base}: {refused}"
        );
        assert!(!refused.contains("p4ssword"), "{refused}");
    }
    for id in ["", "US-1", "1us", "us_1", "us 1", "a".repeat(33).as_str()] {
        assert!(add(id, None, "https://x", None).await.is_err(), "{id:?}");
    }
    for name in ["", "  ", "a\nb", "a".repeat(201).as_str()] {
        assert!(
            add("ap-1", Some(name), "https://x", None).await.is_err(),
            "{name:?}"
        );
    }
    assert_eq!(
        value::<i64>(&halves.directory.url, "SELECT COUNT(*) FROM regions").await,
        2
    );
    // Nothing of it is in the region's database.
    assert_eq!(applied(&settings.database_url).await, Vec::<i64>::new());
}

#[tokio::test]
async fn the_account_commands_work_on_the_directory() {
    if !on_postgres() {
        return;
    }
    let halves = Halves::new().await;
    let settings = halves.settings();
    let none: Arc<dyn Extensions> = Arc::new(NoExtensions);
    admin::create_admin(&settings, &none, "ada@example.com", None, PASSWORD)
        .await
        .unwrap();
    admin::create_admin(&settings, &none, "bob@example.com", None, PASSWORD)
        .await
        .unwrap();
    // The count of failed sign-ins of the address, in the directory and keyed by its secret.
    let key = oswx_server::limits::Limits::with_secret(0, &settings.directory_secret)
        .key(&["ada@example.com"]);
    // A region's half has no accounts to give; the directory is opened for them.
    let region = Db::connect(&settings).await.unwrap();
    let said = region.accounts().map(drop).unwrap_err();
    assert!(said.to_string().contains("open_accounts"), "{said}");
    region.close().await;
    let directory = Db::open_accounts(&settings, &NoExtensions).await.unwrap();
    directory
        .accounts()
        .unwrap()
        .add_rate_count("L2", &key, 1)
        .await
        .unwrap();
    directory.close().await;
    let said = admin::reset_password(&settings, &none, "ada@example.com", PASSWORD)
        .await
        .unwrap();
    assert!(!said.contains('\n'), "{said}");
    let url = halves.directory.url.as_str();
    assert_eq!(
        value::<i64>(url, "SELECT COUNT(*) FROM rate_counts").await,
        0
    );
    admin::disable_account(&settings, &none, "ada@example.com")
        .await
        .unwrap();
    assert_eq!(
        value::<i64>(url, "SELECT COUNT(*) FROM users WHERE disabled").await,
        1
    );
    admin::enable_account(&settings, &none, "ada@example.com")
        .await
        .unwrap();
    assert_eq!(
        value::<i64>(url, "SELECT COUNT(*) FROM users WHERE disabled").await,
        0
    );
    assert_eq!(value::<i64>(url, "SELECT COUNT(*) FROM users").await, 2);
    // The region's database was never built.
    assert_eq!(applied(&settings.database_url).await, Vec::<i64>::new());
}
