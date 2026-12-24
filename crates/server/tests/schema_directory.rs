//! Migrations 0009 and 0010, and the scopes: a database is the directory, a region or both. Every
//! test runs on SQLite, and on PostgreSQL too when the suite has one. (A server splits only two
//! PostgreSQL databases; SQLite halves are opened here to hold its migrations to the same rules.)

mod common;

use std::collections::BTreeSet;
use std::path::Path;

use common::{PgSchema, on_postgres};
use oswx_server::ext::{Migration, Scope};
use oswx_server::store::postgres::PgConfig;
use oswx_server::store::{
    ExtensionSchema, Holds, PgStore, SchemaError, SchemaStatus, SqliteStore, Store as _, scope_of,
};
use sqlx::migrate::Migrator;
use tempfile::TempDir;

fn migrations_dir(dialect: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("migrations")
        .join(dialect)
}

/// An empty database of one dialect.
struct Place {
    dir: TempDir,
    schema: Option<PgSchema>,
}

/// The dialects this run can test.
fn dialects() -> Vec<bool> {
    if on_postgres() {
        vec![false, true]
    } else {
        vec![false]
    }
}

impl Place {
    async fn new(postgres: bool) -> Self {
        let schema = if postgres {
            Some(PgSchema::create().await)
        } else {
            None
        };
        Self {
            dir: TempDir::new().unwrap(),
            schema,
        }
    }

    fn sqlite_url(&self) -> String {
        let dir = self.dir.path().to_string_lossy().replace('\\', "/");
        format!("sqlite://{dir}/collab.db")
    }

    async fn open_with(
        &self,
        holds: Holds,
        auto_migrate: bool,
        extension: &[Migration],
    ) -> anyhow::Result<Db> {
        Ok(match &self.schema {
            Some(schema) => Db::Pg(
                PgStore::open_with_extension(&schema.url, auto_migrate, config(holds), extension)
                    .await?,
            ),
            None => Db::Sqlite(
                SqliteStore::open_holding(&self.sqlite_url(), auto_migrate, holds, extension)
                    .await?,
            ),
        })
    }

    async fn open(&self, holds: Holds) -> Db {
        self.open_with(holds, true, &[]).await.expect("it opens")
    }

    /// The database as the last release left it: migrations 0001 to 0008.
    async fn open_at_0008(&self) -> Db {
        self.open_at(8).await
    }

    /// The database with the migrations up to `last` and no more.
    async fn open_at(&self, last: u32) -> Db {
        let dialect = if self.schema.is_some() {
            "postgres"
        } else {
            "sqlite"
        };
        let to = self.dir.path().join(format!("released_{last}"));
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(migrations_dir(dialect)).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap().to_owned();
            if name[..4].parse::<u32>().unwrap() <= last {
                std::fs::copy(&path, to.join(name)).unwrap();
            }
        }
        let old: &'static Migrator = Box::leak(Box::new(Migrator::new(to).await.unwrap()));
        match &self.schema {
            Some(schema) => Db::Pg(
                PgStore::open_with_migrations(&schema.url, true, config(Holds::All), old)
                    .await
                    .unwrap(),
            ),
            None => Db::Sqlite(
                SqliteStore::open_with_migrations(&self.sqlite_url(), true, old)
                    .await
                    .unwrap(),
            ),
        }
    }
}

fn config(holds: Holds) -> PgConfig {
    PgConfig {
        pool: 2,
        holds,
        ..PgConfig::default()
    }
}

enum Db {
    Sqlite(SqliteStore),
    Pg(PgStore),
}

impl Db {
    async fn sql(&self, statement: &str) {
        let statement = sqlx::AssertSqlSafe(statement.to_owned());
        match self {
            Self::Sqlite(db) => {
                let mut tx = db.begin_tx().await.unwrap();
                sqlx::query(statement).execute(tx.conn()).await.unwrap();
                tx.commit_tx().await.unwrap();
            }
            Self::Pg(db) => {
                let mut tx = db.begin_tx().await.unwrap();
                sqlx::query(statement).execute(tx.conn()).await.unwrap();
                tx.commit_tx().await.unwrap();
            }
        }
    }

    /// The one text column of every row.
    async fn strings(&self, query: &str) -> Vec<String> {
        let statement = sqlx::AssertSqlSafe(query.to_owned());
        match self {
            Self::Sqlite(db) => sqlx::query_scalar(statement)
                .fetch_all(&mut *db.reader().await.unwrap())
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}")),
            Self::Pg(db) => sqlx::query_scalar(statement)
                .fetch_all(&mut *db.reader().await.unwrap())
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}")),
        }
    }

    async fn tables(&self) -> BTreeSet<String> {
        let query = match self {
            Self::Sqlite(_) => {
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            }
            Self::Pg(_) => {
                "SELECT CAST(table_name AS TEXT) FROM information_schema.tables \
                 WHERE table_schema = current_schema()"
            }
        };
        self.strings(query).await.into_iter().collect()
    }

    /// Every column, index, constraint, trigger and lock row, one line each.
    async fn schema(&self) -> BTreeSet<String> {
        let queries: &[&str] = match self {
            Self::Sqlite(_) => &[
                "SELECT m.name || '.' || p.name || ' ' || p.type || ' ' || p.\"notnull\" || ' ' \
                 || COALESCE(p.dflt_value, '') || ' ' || p.pk \
                 FROM sqlite_master m, pragma_table_info(m.name) p WHERE m.type = 'table'",
                "SELECT m.name || ' index ' || i.name || ' ' || i.\"unique\" || ' ' || c.name \
                 FROM sqlite_master m, pragma_index_list(m.name) i, pragma_index_info(i.name) c \
                 WHERE m.type = 'table'",
                "SELECT m.name || '.' || f.\"from\" || ' -> ' || f.\"table\" || ' ' || f.on_delete \
                 FROM sqlite_master m, pragma_foreign_key_list(m.name) f WHERE m.type = 'table'",
                "SELECT sql FROM sqlite_master WHERE type IN ('index', 'trigger') \
                 AND sql IS NOT NULL",
                "SELECT 'lock ' || name FROM server_locks",
            ],
            Self::Pg(_) => &[
                "SELECT table_name || '.' || column_name || ' ' || data_type || ' ' \
                 || COALESCE(CAST(character_maximum_length AS TEXT), '') || ' ' || is_nullable \
                 || ' ' || COALESCE(column_default, '') || ' ' || COALESCE(collation_name, '') \
                 || ' ' || is_identity \
                 FROM information_schema.columns WHERE table_schema = current_schema()",
                "SELECT replace(indexdef, current_schema() || '.', '') FROM pg_indexes \
                 WHERE schemaname = current_schema()",
                "SELECT c.relname || ' ' || k.conname || ' ' \
                 || replace(pg_get_constraintdef(k.oid), current_schema() || '.', '') \
                 FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = current_schema()",
                "SELECT 'lock ' || name FROM server_locks",
            ],
        };
        let mut lines = BTreeSet::new();
        for query in queries {
            lines.extend(self.strings(query).await);
        }
        lines
    }

    async fn status(&self) -> SchemaStatus {
        match self {
            Self::Sqlite(db) => db.schema_status().await.unwrap(),
            Self::Pg(db) => db.schema_status().await.unwrap(),
        }
    }

    async fn extension(&self, extension: &[Migration]) -> ExtensionSchema {
        match self {
            Self::Sqlite(db) => db.extension_schema(extension).await.unwrap(),
            Self::Pg(db) => db.extension_schema(extension).await.unwrap(),
        }
    }

    /// The places of the extension migrations the database has recorded.
    async fn recorded(&self) -> Vec<String> {
        self.strings(
            "SELECT CAST(version AS TEXT) || ' ' || scope FROM extension_migrations \
             ORDER BY version",
        )
        .await
    }

    async fn close(self) {
        match self {
            Self::Sqlite(db) => db.close().await,
            Self::Pg(db) => db.close().await,
        }
    }
}

fn refusal(result: anyhow::Result<Db>) -> SchemaError {
    match result {
        Ok(_) => panic!("the database was accepted"),
        Err(e) => e
            .downcast::<SchemaError>()
            .unwrap_or_else(|e| panic!("not a schema error: {e:#}")),
    }
}

const fn step(id: &'static str, scope: Scope, sql: &'static str) -> Migration {
    Migration { id, scope, sql }
}

const A: Migration = step("a", Scope::Directory, "CREATE TABLE ext_a (id BIGINT)");
const B: Migration = step("b", Scope::Region, "CREATE TABLE ext_b (id BIGINT)");
const C: Migration = step("c", Scope::Directory, "CREATE TABLE ext_c (id BIGINT)");
const D: Migration = step("d", Scope::Region, "CREATE TABLE ext_d (id BIGINT)");

#[test]
fn every_migration_from_0005_declares_the_same_scope_in_both_dialects() {
    let scopes = |dialect: &str| {
        let mut found: Vec<(String, Scope)> = std::fs::read_dir(migrations_dir(dialect))
            .unwrap()
            .map(|e| e.unwrap().path())
            .map(|path| {
                let name = path.file_name().unwrap().to_str().unwrap().to_owned();
                let version: i64 = name[..4].parse().unwrap();
                let sql = std::fs::read_to_string(&path).unwrap();
                let scope = scope_of(&sql, version).unwrap_or_else(|e| panic!("{name}: {e}"));
                (name, scope)
            })
            .collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        found
    };
    let sqlite = scopes("sqlite");
    assert_eq!(sqlite, scopes("postgres"));
    let of = |name: &str| sqlite.iter().find(|m| m.0 == name).map(|m| m.1);
    assert_eq!(of("0009_directory.sql"), Some(Scope::Directory));
    assert_eq!(of("0010_directory_cursor.sql"), Some(Scope::Region));
}

#[test]
fn the_scope_is_the_first_line_and_the_first_four_are_both() {
    for version in 1..=4 {
        assert_eq!(
            scope_of("CREATE TABLE t (id BIGINT)", version).unwrap(),
            Scope::Both
        );
    }
    for (line, scope) in [
        ("-- scope: both", Scope::Both),
        ("-- scope: directory", Scope::Directory),
        ("-- scope: region", Scope::Region),
    ] {
        // (A checkout may end its lines with CR LF.)
        for sql in [format!("{line}\nSELECT 1"), format!("{line}\r\nSELECT 1")] {
            assert_eq!(scope_of(&sql, 5).unwrap(), scope);
        }
    }
    for sql in [
        "",
        "SELECT 1",
        "\n-- scope: both\n",
        "-- scope: global\n",
        "-- A comment.\n-- scope: region\n",
    ] {
        assert!(scope_of(sql, 5).is_err(), "{sql:?} has no scope");
    }
}

#[tokio::test]
async fn one_database_is_the_union_of_a_directory_and_a_region() {
    for postgres in dialects() {
        let (whole, directory, region) = (
            Place::new(postgres).await,
            Place::new(postgres).await,
            Place::new(postgres).await,
        );
        let (whole, directory, region) = (
            whole.open(Holds::All).await,
            directory.open(Holds::Directory).await,
            region.open(Holds::Region).await,
        );
        let union: BTreeSet<String> = directory
            .schema()
            .await
            .union(&region.schema().await)
            .cloned()
            .collect();
        assert_eq!(whole.schema().await, union, "postgres: {postgres}");

        let (d, r) = (directory.tables().await, region.tables().await);
        for table in [
            "regions",
            "org_directory",
            "account_orgs",
            "account_regions",
            "directory_events",
            "region_cursors",
        ] {
            assert!(d.contains(table), "{table}");
            assert!(!r.contains(table), "{table}");
        }
        for table in ["event_outbox", "directory_cursor"] {
            assert!(r.contains(table), "{table}");
            assert!(!d.contains(table), "{table}");
        }
        // Each half has what 0001 to 0004 make.
        assert!(d.contains("documents") && r.contains("users"));

        let lock = "lock directory_events".to_owned();
        assert!(directory.schema().await.contains(&lock));
        assert!(!region.schema().await.contains(&lock));

        for (db, latest) in [(&directory, 9), (&region, 10), (&whole, 10)] {
            let status = db.status().await;
            assert_eq!(status.latest, latest);
            assert_eq!(status.current, Some(latest));
            assert!(status.is_current(), "{status:?}");
        }
        for db in [whole, directory, region] {
            db.close().await;
        }
    }
}

#[tokio::test]
async fn existing_organisations_are_indexed() {
    for postgres in dialects() {
        let place = Place::new(postgres).await;
        let old = place.open_at_0008().await;
        for statement in [
            "INSERT INTO users (id, email, name, created_at) VALUES ('u1', 'a@b.c', 'A', 1.0)",
            "INSERT INTO users (id, email, name, created_at) VALUES ('u2', 'd@e.f', 'D', 1.0)",
            "INSERT INTO users (id, email, name, created_at) VALUES ('u3', 'g@h.i', 'G', 1.0)",
            "INSERT INTO orgs (id, name, created_at) VALUES ('o1', 'Live', 2.5)",
            "INSERT INTO orgs (id, name, created_at, deleted_at) VALUES ('o2', 'Gone', 3.0, 4.0)",
            "INSERT INTO org_members (org_id, user_id, role, created_at) \
             VALUES ('o1', 'u1', 'owner', 2.5)",
            "INSERT INTO org_members (org_id, user_id, role, created_at) \
             VALUES ('o1', 'u2', 'member', 2.5)",
            // (Deleting an organisation removes its members; a row left behind is not indexed.)
            "INSERT INTO org_members (org_id, user_id, role, created_at) \
             VALUES ('o2', 'u3', 'owner', 3.0)",
        ] {
            old.sql(statement).await;
        }
        old.close().await;

        let db = place.open(Holds::All).await;
        assert_eq!(
            db.strings(
                "SELECT org_id || ' ' || COALESCE(region, 'null') || ' ' || name || ' ' || state \
                 FROM org_directory"
            )
            .await,
            ["o1 null Live active"],
            "postgres: {postgres}"
        );
        assert_eq!(
            db.strings("SELECT org_id FROM org_directory WHERE created_at = 2.5")
                .await,
            ["o1"]
        );
        assert_eq!(
            db.strings(
                "SELECT user_id || ' ' || org_id || ' ' || role FROM account_orgs \
                 ORDER BY user_id"
            )
            .await,
            ["u1 o1 owner", "u2 o1 member"]
        );
        db.close().await;
    }
}

#[tokio::test]
async fn a_whole_database_opens_as_either_half() {
    for postgres in dialects() {
        let place = Place::new(postgres).await;
        let extension = [A, B, C];
        place
            .open_with(Holds::All, true, &extension)
            .await
            .unwrap()
            .close()
            .await;
        for (holds, latest, own) in [(Holds::Directory, 9, 2), (Holds::Region, 10, 1)] {
            // Without upgrading: nothing is pending.
            let db = place.open_with(holds, false, &extension).await.unwrap();
            assert_eq!(
                db.status().await,
                SchemaStatus {
                    current: Some(10),
                    latest,
                    pending: vec![],
                    unknown: vec![],
                }
            );
            assert_eq!(
                db.extension(&extension).await,
                ExtensionSchema {
                    applied: own,
                    known: own
                }
            );
            db.close().await;
        }

        // A migration this binary does not know at all is still a newer server's.
        let db = place.open(Holds::All).await;
        db.sql(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, \
             execution_time) SELECT 9999, 'later', success, checksum, 0 FROM _sqlx_migrations \
             WHERE version = 1",
        )
        .await;
        db.close().await;
        for (holds, latest) in [(Holds::Directory, 9), (Holds::Region, 10)] {
            assert_eq!(
                refusal(place.open_with(holds, true, &[]).await),
                SchemaError::Newer {
                    unknown: vec![9999],
                    latest
                }
            );
        }
    }
}

#[tokio::test]
async fn a_half_at_an_older_version_is_upgraded_only_when_auto_migrate_is_on() {
    for postgres in dialects() {
        for (holds, latest) in [(Holds::Directory, 9), (Holds::Region, 10)] {
            let place = Place::new(postgres).await;
            place.open_at_0008().await.close().await;
            assert_eq!(
                refusal(place.open_with(holds, false, &[]).await),
                SchemaError::Outdated {
                    current: Some(8),
                    latest
                }
            );
            let db = place.open(holds).await;
            assert_eq!(db.status().await.current, Some(latest));
            db.close().await;
        }
    }
}

#[tokio::test]
async fn an_extension_migration_keeps_its_place_when_split() {
    for postgres in dialects() {
        let extension = [A, B, C];
        let (directory, region) = (Place::new(postgres).await, Place::new(postgres).await);
        for (place, holds, recorded, tables) in [
            (
                &directory,
                Holds::Directory,
                &["1 directory", "3 directory"][..],
                &["ext_a", "ext_c"][..],
            ),
            (&region, Holds::Region, &["2 region"][..], &["ext_b"][..]),
        ] {
            let db = place.open_with(holds, true, &extension).await.unwrap();
            assert_eq!(db.recorded().await, recorded, "postgres: {postgres}");
            let made: Vec<_> = db
                .tables()
                .await
                .into_iter()
                .filter(|t| t.starts_with("ext_"))
                .collect();
            assert_eq!(made, tables);
            let own = recorded.len();
            assert_eq!(
                db.extension(&extension).await,
                ExtensionSchema {
                    applied: own,
                    known: own
                }
            );
            db.close().await;
            place
                .open_with(holds, false, &extension)
                .await
                .unwrap()
                .close()
                .await;
            // A server with no extension takes it.
            place
                .open_with(holds, false, &[])
                .await
                .unwrap()
                .close()
                .await;
        }

        // A later version adds a region migration: only the region has something to apply.
        let later = [A, B, C, D];
        directory
            .open_with(Holds::Directory, false, &later)
            .await
            .unwrap()
            .close()
            .await;
        assert_eq!(
            refusal(region.open_with(Holds::Region, false, &later).await),
            SchemaError::ExtensionOutdated {
                applied: 1,
                known: 2
            }
        );
        let db = region.open_with(Holds::Region, true, &later).await.unwrap();
        assert_eq!(db.recorded().await, ["2 region", "4 region"]);
        db.close().await;

        // An older version of the extension than the one that wrote the database.
        assert_eq!(
            refusal(directory.open_with(Holds::Directory, true, &[A]).await),
            SchemaError::ExtensionNewer {
                applied: 2,
                known: 1
            }
        );
        // A step of its own that is missing before one that is there.
        let db = directory.open(Holds::Directory).await;
        db.sql("DELETE FROM extension_migrations WHERE version = 1")
            .await;
        db.close().await;
        assert_eq!(
            refusal(
                directory
                    .open_with(Holds::Directory, true, &extension)
                    .await
            ),
            SchemaError::ExtensionRecord
        );
    }
}

/// A newer node may migrate the database after this one has looked at it and before this one's
/// own run: a half's run ignores what it does not know, so it looks again afterwards. (Here the
/// newer node's row arrives with the run's last migration, by a trigger.)
#[tokio::test]
async fn a_half_refuses_a_schema_that_became_newer_while_it_migrated() {
    for postgres in dialects() {
        for (holds, own, latest) in [(Holds::Directory, 9, 9), (Holds::Region, 10, 10)] {
            let place = Place::new(postgres).await;
            let old = place.open_at_0008().await;
            let record = "INSERT INTO _sqlx_migrations (version, description, success, checksum, \
                          execution_time) SELECT 9999, 'later', success, checksum, 0 \
                          FROM _sqlx_migrations WHERE version = 1";
            if postgres {
                old.sql(&format!(
                    "CREATE FUNCTION later() RETURNS trigger LANGUAGE plpgsql AS \
                     $$ BEGIN {record}; RETURN NEW; END $$"
                ))
                .await;
                old.sql(&format!(
                    "CREATE TRIGGER later AFTER INSERT ON _sqlx_migrations FOR EACH ROW \
                     WHEN (NEW.version = {own}) EXECUTE FUNCTION later()"
                ))
                .await;
            } else {
                old.sql(&format!(
                    "CREATE TRIGGER later AFTER INSERT ON _sqlx_migrations \
                     WHEN NEW.version = {own} BEGIN {record}; END"
                ))
                .await;
            }
            old.close().await;
            assert_eq!(
                refusal(place.open_with(holds, true, &[]).await),
                SchemaError::Newer {
                    unknown: vec![9999],
                    latest
                },
                "postgres: {postgres}"
            );
        }
    }
}

#[tokio::test]
async fn a_half_refuses_a_step_whose_scope_changed() {
    const BOTH_A: Migration = step("a", Scope::Both, A.sql);
    const REGION_A: Migration = step("a", Scope::Region, A.sql);
    for postgres in dialects() {
        for (was, now) in [
            // Widened.
            (A, BOTH_A),
            // Narrowed, to the half's own scope and away from it.
            (BOTH_A, A),
            (BOTH_A, REGION_A),
        ] {
            let place = Place::new(postgres).await;
            let db = place.open_with(Holds::Directory, true, &[was]).await;
            db.unwrap().close().await;
            assert_eq!(
                refusal(place.open_with(Holds::Directory, true, &[now]).await),
                SchemaError::ExtensionChanged { version: 1 },
                "postgres: {postgres}, {:?} to {:?}",
                was.scope,
                now.scope
            );
        }
    }
}

#[tokio::test]
async fn a_whole_database_with_records_from_before_scopes_still_opens() {
    for postgres in dialects() {
        // The record of a database that has no scope column yet can be read.
        let place = Place::new(postgres).await;
        let db = place.open_at(4).await;
        assert_eq!(db.extension(&[A]).await.applied, 0);
        db.close().await;

        // 0005 gave the rows there were the scope `both`, whatever the step declares now.
        let extension = [A, B, C];
        let db = place.open_with(Holds::All, true, &extension).await.unwrap();
        db.sql("UPDATE extension_migrations SET scope = 'both'")
            .await;
        db.close().await;
        let db = place
            .open_with(Holds::All, false, &extension)
            .await
            .unwrap();
        assert_eq!(db.extension(&extension).await.applied, 3);
        db.close().await;
    }
}

#[tokio::test]
async fn a_directory_event_id_is_never_given_again() {
    let insert = "INSERT INTO directory_events (region, kind, payload, created_at) \
                  VALUES (NULL, 'user_changed', '{}', 1.0)";
    let newest = "SELECT CAST(MAX(id) AS TEXT) FROM directory_events";
    for postgres in dialects() {
        let place = Place::new(postgres).await;
        let db = place.open(Holds::Directory).await;
        db.sql(insert).await;
        let first: i64 = db.strings(newest).await[0].parse().unwrap();
        db.sql("DELETE FROM directory_events").await;
        db.sql(insert).await;
        let second: i64 = db.strings(newest).await[0].parse().unwrap();
        assert!(
            second > first,
            "postgres: {postgres}: {second} after {first}"
        );
        db.close().await;
    }
}

/// An extension whose one step is [`A`] (the first an older server applied).
struct OneStep;

impl oswx_server::ext::Extensions for OneStep {
    fn migrations(&self, _dialect: oswx_server::ext::Dialect) -> Vec<Migration> {
        vec![Migration {
            id: "one",
            scope: Scope::Both,
            sql: A.sql,
        }]
    }
}

/// The record of a database from before there were scopes (0004) is read without the column that
/// 0005 adds, rows and all.
#[tokio::test]
async fn an_extension_record_from_before_scopes_is_read() {
    for postgres in dialects() {
        let place = Place::new(postgres).await;
        let db = place.open_at(4).await;
        db.sql(&format!(
            "INSERT INTO extension_migrations (version, checksum, applied_at) VALUES (1, '{}', 0)",
            ExtensionSchema::checksum(A.sql)
        ))
        .await;
        let settings = oswx_server::Settings {
            database_url: match &place.schema {
                Some(schema) => schema.url.clone(),
                None => place.sqlite_url(),
            },
            ..oswx_server::Settings::default()
        };
        let said = oswx_server::admin::db_status(&settings, &OneStep)
            .await
            .unwrap();
        assert!(
            said.ends_with("extension migrations at 1, this server needs 1"),
            "{said}"
        );
        oswx_server::admin::migrate(&settings, &OneStep)
            .await
            .unwrap();
        assert_eq!(
            db.strings("SELECT scope FROM extension_migrations").await,
            ["both"]
        );
    }
}
