//! The SQLite store: opening, the schema and its migrations, constraints, transactions and
//! concurrency.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::{FlakyStore, RefHistory, TestServer, World, history, history_matches, world};
use oswx_server::store::{
    AccountStore, AssemblyRefRow, NestedRef, NodeRow, PasswordReset, SchemaError, SchemaStatus,
    Session, SqliteStore, Store, Tx as _, User, new_id,
};
use sqlx::migrate::Migrator;
use tempfile::TempDir;

fn url_in(dir: &TempDir, name: &str) -> String {
    format!("sqlite://{}/{name}", slashes(dir.path()))
}

fn slashes(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

async fn open(url: &str) -> SqliteStore {
    SqliteStore::open(url, true).await.expect("the store opens")
}

fn schema_error(result: anyhow::Result<SqliteStore>) -> SchemaError {
    match result {
        Ok(_) => panic!("the database was accepted"),
        Err(e) => e
            .downcast::<SchemaError>()
            .unwrap_or_else(|e| panic!("not a schema error: {e:#}")),
    }
}

/// Runs one statement in its own transaction.
async fn exec(store: &SqliteStore, statement: &str) -> anyhow::Result<()> {
    let mut tx = store.begin_tx().await?;
    sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
        .execute(tx.conn())
        .await?;
    Box::new(tx).commit().await
}

async fn count(store: &SqliteStore, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(&mut *store.reader().await.unwrap())
        .await
        .unwrap()
}

async fn applied(store: &SqliteStore) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
        .fetch_all(&mut *store.reader().await.unwrap())
        .await
        .unwrap()
}

const CURRENT: SchemaStatus = SchemaStatus {
    current: Some(10),
    latest: 10,
    pending: Vec::new(),
    unknown: Vec::new(),
};

#[tokio::test]
async fn an_empty_file_is_built_in_a_folder_that_did_not_exist() {
    let dir = TempDir::new().unwrap();
    let url = format!("sqlite:{}/a/b/collab.db", slashes(dir.path()));
    let store = open(&url).await;
    assert_eq!(store.schema_status().await.unwrap(), CURRENT);
    assert_eq!(count(&store, "users").await, 0);
    assert!(dir.path().join("a/b/collab.db").is_file());
}

#[tokio::test]
async fn the_python_url_form_is_accepted() {
    let dir = TempDir::new().unwrap();
    // An absolute path: `sqlite+aiosqlite:////tmp/…` on Unix, `sqlite+aiosqlite:///C:/…` on Windows.
    let url = format!("sqlite+aiosqlite:///{}/py/collab.db", slashes(dir.path()));
    let store = open(&url).await;
    assert_eq!(store.schema_status().await.unwrap(), CURRENT);
    assert!(dir.path().join("py/collab.db").is_file());
}

#[tokio::test]
async fn reopening_is_a_no_op_and_keeps_the_data() {
    let dir = TempDir::new().unwrap();
    let url = url_in(&dir, "collab.db");
    let store = open(&url).await;
    exec(
        &store,
        "INSERT INTO orgs (id, name, created_at) VALUES ('o1', 'Org', 1.5)",
    )
    .await
    .unwrap();
    store.close().await;

    for auto_migrate in [true, false] {
        let store = SqliteStore::open(&url, auto_migrate).await.unwrap();
        assert_eq!(store.schema_status().await.unwrap(), CURRENT);
        assert_eq!(applied(&store).await, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        assert_eq!(count(&store, "orgs").await, 1);
        store.close().await;
    }
}

#[tokio::test]
async fn auto_migrate_off_still_builds_an_empty_file() {
    let dir = TempDir::new().unwrap();
    let store = SqliteStore::open(&url_in(&dir, "collab.db"), false)
        .await
        .unwrap();
    assert_eq!(store.schema_status().await.unwrap(), CURRENT);
}

/// The real SQLite migrations, copied into `to`.
fn copy_migrations(to: &Path) {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations/sqlite");
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let path = entry.unwrap().path();
        std::fs::copy(&path, to.join(path.file_name().unwrap())).unwrap();
    }
}

/// Migrations of a "newer binary": the real ones plus `0011_extra.sql`.
async fn newer_migrator(dir: &TempDir) -> &'static Migrator {
    let to = dir.path().join("migrations");
    copy_migrations(&to);
    std::fs::write(
        to.join("0011_extra.sql"),
        "CREATE TABLE extra (id BIGINT);\n",
    )
    .unwrap();
    Box::leak(Box::new(Migrator::new(to).await.unwrap()))
}

#[tokio::test]
async fn an_older_schema_is_upgraded_only_when_auto_migrate_is_on() {
    let dir = TempDir::new().unwrap();
    let url = url_in(&dir, "collab.db");
    open(&url).await.close().await;
    let newer = newer_migrator(&dir).await;

    let refused = SqliteStore::open_with_migrations(&url, false, newer).await;
    let err = schema_error(refused);
    assert_eq!(
        err,
        SchemaError::Outdated {
            current: Some(10),
            latest: 11
        }
    );
    assert!(err.to_string().contains("migrate"), "{err}");

    let store = SqliteStore::open_with_migrations(&url, true, newer)
        .await
        .unwrap();
    assert_eq!(
        store.schema_status().await.unwrap(),
        SchemaStatus {
            current: Some(11),
            latest: 11,
            pending: vec![],
            unknown: vec![],
        }
    );
    assert_eq!(count(&store, "extra").await, 0);
    store.close().await;

    // Now this binary (which knows only 0001 to 0010) meets a database written by the newer one.
    let err = schema_error(SqliteStore::open(&url, true).await);
    assert_eq!(
        err,
        SchemaError::Newer {
            unknown: vec![11],
            latest: 10
        }
    );
    assert!(err.to_string().contains("newer version"), "{err}");
}

#[tokio::test]
async fn connect_then_migrate_builds_the_schema() {
    // What the `migrate` subcommand does: connect without looking at the schema, then migrate.
    let dir = TempDir::new().unwrap();
    let store = SqliteStore::connect(&url_in(&dir, "collab.db"))
        .await
        .unwrap();
    assert_eq!(
        store.schema_status().await.unwrap(),
        SchemaStatus {
            current: None,
            latest: 10,
            pending: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            unknown: vec![],
        }
    );
    assert_eq!(store.migrate().await.unwrap(), CURRENT);
    assert_eq!(store.migrate().await.unwrap(), CURRENT);
    assert_eq!(applied(&store).await, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
}

#[tokio::test]
async fn a_migration_version_this_binary_does_not_know_is_refused() {
    let dir = TempDir::new().unwrap();
    let url = url_in(&dir, "collab.db");
    let store = open(&url).await;
    exec(
        &store,
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (9999, 'from the future', TRUE, x'00', 0)",
    )
    .await
    .unwrap();
    assert_eq!(store.schema_status().await.unwrap().unknown, vec![9999]);
    let err = store.migrate().await.unwrap_err().downcast::<SchemaError>();
    assert!(matches!(err, Ok(SchemaError::Newer { .. })), "{err:?}");
    store.close().await;

    for auto_migrate in [true, false] {
        let err = schema_error(SqliteStore::open(&url, auto_migrate).await);
        assert_eq!(
            err,
            SchemaError::Newer {
                unknown: vec![9999],
                latest: 10
            }
        );
    }
}

#[tokio::test]
async fn a_database_with_tables_but_no_migration_record_is_refused() {
    let dir = TempDir::new().unwrap();
    let url = url_in(&dir, "python.db");
    // A Python server's database: its own tables and `alembic_version`, no `_sqlx_migrations`.
    let raw = SqliteStore::connect(&url).await.unwrap();
    exec(
        &raw,
        "CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)",
    )
    .await
    .unwrap();
    raw.close().await;
    assert_eq!(
        schema_error(SqliteStore::open(&url, true).await),
        SchemaError::Foreign
    );
}

#[tokio::test]
async fn the_connection_settings_are_wal_foreign_keys_and_a_30_second_busy_timeout() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let mut reader = store.reader().await.unwrap();
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    assert_eq!(mode, "wal");
    let fk: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    let busy: i64 = sqlx::query_scalar("PRAGMA busy_timeout")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    assert_eq!((fk, busy), (1, 30_000), "reader");
    // A reader cannot write, so it can never hold the write lock.
    let err = sqlx::query("INSERT INTO orgs (id, name, created_at) VALUES ('o', 'O', 0)")
        .execute(&mut *reader)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("readonly"), "{err}");
    drop(reader);

    let mut tx = store.begin_tx().await.unwrap();
    let fk: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
        .fetch_one(tx.conn())
        .await
        .unwrap();
    let busy: i64 = sqlx::query_scalar("PRAGMA busy_timeout")
        .fetch_one(tx.conn())
        .await
        .unwrap();
    assert_eq!((fk, busy), (1, 30_000), "writer");
}

/// One row in every table that hangs off an organisation.
async fn fill(store: &SqliteStore) {
    for statement in [
        "INSERT INTO users (id, email, name, created_at) VALUES ('u1', 'a@example.com', 'A', 0)",
        "INSERT INTO orgs (id, name, created_at) VALUES ('o1', 'Org', 0)",
        "INSERT INTO org_members (org_id, user_id, role, created_at) VALUES ('o1', 'u1', 'owner', 0)",
        "INSERT INTO invites (id, token_hash, org_id, created_by, created_at, expires_at) \
         VALUES ('i1', 'h1', 'o1', 'u1', 0, 1)",
        "INSERT INTO projects (id, org_id, name, created_at) VALUES ('p1', 'o1', 'P', 0)",
        "INSERT INTO project_members (project_id, user_id, role) VALUES ('p1', 'u1', 'owner')",
        "INSERT INTO folders (id, project_id, name, created_at) VALUES ('f1', 'p1', 'F', 0)",
        "INSERT INTO folders (id, project_id, parent_id, name, created_at) \
         VALUES ('f2', 'p1', 'f1', 'Sub', 0)",
        "INSERT INTO documents (id, project_id, folder_id, name, created_by, created_at, updated_at) \
         VALUES ('d1', 'p1', 'f2', 'Part', 'u1', 0, 0)",
        "INSERT INTO documents (id, project_id, name, kind, created_by, created_at, updated_at) \
         VALUES ('d2', 'p1', 'Asm', 'assembly', 'u1', 0, 0)",
        "INSERT INTO changes (document_id, seq, parent_seq, epoch, author_id, created_at, ops, \
         inverse, paths, reads) VALUES ('d1', 1, 0, 1, 'u1', 0, x'90', x'90', x'90', x'90')",
        "INSERT INTO snapshots (document_id, epoch, seq, key, created_at) VALUES ('d1', 1, 1, 'k', 0)",
        "INSERT INTO versions (id, document_id, seq, name, author_id, created_at) \
         VALUES ('v1', 'd1', 1, 'V1', 'u1', 0)",
        "INSERT INTO assembly_refs (assembly_id, component_id, part_id, seq) VALUES ('d2', 'c1', 'd1', 1)",
        "INSERT INTO room_leases (document_id, node_id, epoch, expires_at) VALUES ('d1', 'n1', 1, 0)",
    ] {
        exec(store, statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

#[tokio::test]
async fn deleting_an_org_deletes_everything_under_it() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    fill(&store).await;
    exec(
        &store,
        "INSERT INTO assembly_ref_history (assembly_id, component_id, document_id, document_seq, \
         from_seq) VALUES ('d2', 'c1', 'd1', 1, 0)",
    )
    .await
    .unwrap();
    exec(&store, "DELETE FROM orgs WHERE id = 'o1'")
        .await
        .unwrap();
    for table in [
        "org_members",
        "invites",
        "projects",
        "project_members",
        "folders",
        "documents",
        "changes",
        "snapshots",
        "versions",
        "assembly_refs",
        "assembly_ref_history",
        "room_leases",
    ] {
        assert_eq!(count(&store, table).await, 0, "{table}");
    }
    assert_eq!(count(&store, "users").await, 1);
}

#[tokio::test]
async fn deleting_a_folder_deletes_its_subfolders_and_keeps_their_documents() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    fill(&store).await;
    exec(&store, "DELETE FROM folders WHERE id = 'f1'")
        .await
        .unwrap();
    assert_eq!(count(&store, "folders").await, 0);
    let folder: Option<String> =
        sqlx::query_scalar("SELECT folder_id FROM documents WHERE id = 'd1'")
            .fetch_one(&mut *store.reader().await.unwrap())
            .await
            .unwrap();
    assert_eq!(folder, None);
    assert_eq!(count(&store, "changes").await, 1);
}

#[tokio::test]
async fn a_foreign_key_to_nothing_is_refused() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let err = exec(
        &store,
        "INSERT INTO projects (id, org_id, name, created_at) VALUES ('p', 'no such org', 'P', 0)",
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("FOREIGN KEY"), "{err}");
}

#[tokio::test]
async fn change_ids_are_unique_per_client_and_null_never_collides() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    fill(&store).await;
    let insert = |seq: i64, client: &str, change: &str| {
        format!(
            "INSERT INTO changes (document_id, seq, parent_seq, epoch, author_id, client_id, \
             change_id, created_at, ops, inverse, paths, reads) \
             VALUES ('d1', {seq}, {}, 1, 'u1', {client}, {change}, 0, x'90', x'90', x'90', x'90')",
            seq - 1
        )
    };
    for seq in 2..6 {
        exec(&store, &insert(seq, "'u1.app'", "NULL"))
            .await
            .unwrap();
    }
    exec(&store, &insert(6, "NULL", "NULL")).await.unwrap();
    exec(&store, &insert(7, "NULL", "NULL")).await.unwrap();
    exec(&store, &insert(8, "'u1.app'", "'c1'")).await.unwrap();
    exec(&store, &insert(9, "'u1.other'", "'c1'"))
        .await
        .unwrap();
    let err = exec(&store, &insert(10, "'u1.app'", "'c1'"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("UNIQUE"), "{err}");
    assert_eq!(count(&store, "changes").await, 9);
}

/// A row type as later tasks write them: `sqlx::FromRow`, one field per column.
#[derive(Debug, PartialEq, sqlx::FromRow)]
struct ChangeRow {
    seq: i64,
    client_id: Option<String>,
    created_at: f64,
    ops: Vec<u8>,
}

#[tokio::test]
async fn rows_map_to_plain_structs_and_booleans_read_as_bool() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    fill(&store).await;
    let mut c = store.reader().await.unwrap();
    let row: ChangeRow = sqlx::query_as(
        "SELECT seq, client_id, created_at, ops FROM changes WHERE document_id = $1 AND seq = $2",
    )
    .bind("d1")
    .bind(1_i64)
    .fetch_one(&mut *c)
    .await
    .unwrap();
    assert_eq!(
        row,
        ChangeRow {
            seq: 1,
            client_id: None,
            created_at: 0.0,
            ops: vec![0x90],
        }
    );
    let flags: (bool, bool, bool) =
        sqlx::query_as("SELECT is_server_admin, disabled, email_verified FROM users")
            .fetch_one(&mut *c)
            .await
            .unwrap();
    assert_eq!(flags, (false, false, false));
}

#[tokio::test]
async fn health_and_user_count_read_the_database() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    store.health().await.unwrap();
    assert_eq!(store.user_count().await.unwrap(), 0);
    fill(&store).await;
    // Deleted and disabled accounts count too.
    exec(
        &store,
        "INSERT INTO users (id, email, name, created_at, disabled, deleted_at) \
         VALUES ('u2', 'b@example.com', 'B', 0, TRUE, 5)",
    )
    .await
    .unwrap();
    assert_eq!(store.user_count().await.unwrap(), 2);
    store.close().await;
    assert!(store.health().await.is_err());
}

#[tokio::test]
async fn a_transaction_is_all_or_nothing_and_savepoints_roll_back_alone() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let org = |id: &str| format!("INSERT INTO orgs (id, name, created_at) VALUES ('{id}', 'O', 0)");

    // Dropped without commit: nothing.
    {
        let mut tx = store.begin_tx().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(org("dropped")))
            .execute(tx.conn())
            .await
            .unwrap();
    }
    // Rolled back: nothing.
    let mut tx = store.begin_tx().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(org("rolled")))
        .execute(tx.conn())
        .await
        .unwrap();
    Box::new(tx).rollback().await.unwrap();
    assert_eq!(count(&store, "orgs").await, 0);

    let mut tx = store.begin_tx().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(org("a")))
        .execute(tx.conn())
        .await
        .unwrap();
    {
        let mut sp = tx.savepoint_tx().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(org("b")))
            .execute(sp.conn())
            .await
            .unwrap();
        Box::new(sp).rollback().await.unwrap();
    }
    {
        let mut sp = tx.savepoint_tx().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(org("c")))
            .execute(sp.conn())
            .await
            .unwrap();
        // A failing statement inside a savepoint, rolled back, leaves the rest intact.
        assert!(
            sqlx::query(sqlx::AssertSqlSafe(org("c")))
                .execute(sp.conn())
                .await
                .is_err()
        );
        drop(sp); // dropping rolls back too
    }
    {
        let mut sp = tx.savepoint_tx().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(org("d")))
            .execute(sp.conn())
            .await
            .unwrap();
        Box::new(sp).commit().await.unwrap();
    }
    // Uncommitted writes are invisible to readers.
    assert_eq!(count(&store, "orgs").await, 0);
    Box::new(tx).commit().await.unwrap();

    let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM orgs ORDER BY id")
        .fetch_all(&mut *store.reader().await.unwrap())
        .await
        .unwrap();
    assert_eq!(ids, ["a", "d"]);
}

#[tokio::test]
async fn the_trait_transaction_and_savepoint_commit() {
    let dir = TempDir::new().unwrap();
    let store: Arc<dyn Store> = Arc::new(open(&url_in(&dir, "collab.db")).await);
    let mut tx = store.begin().await.unwrap();
    {
        let sp = tx.savepoint().await.unwrap();
        sp.commit().await.unwrap();
    }
    tx.commit().await.unwrap();
    // The writer is free again.
    store.begin().await.unwrap().rollback().await.unwrap();
}

#[tokio::test]
async fn a_chained_commit_keeps_only_what_it_committed() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "chain.db")).await;
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_user(&user("a", "a@example.com")).await.unwrap();
    tx.commit_and_chain().await.unwrap();
    tx.insert_user(&user("b", "b@example.com")).await.unwrap();
    drop(tx);
    assert_eq!(count(&store, "users").await, 1);
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_user(&user("c", "c@example.com")).await.unwrap();
    tx.commit_and_chain().await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(&store, "users").await, 2);
}

fn user(id: &str, email: &str) -> User {
    User {
        id: id.into(),
        email: email.into(),
        name: "N".into(),
        password_hash: Some("scrypt$x".into()),
        is_server_admin: false,
        disabled: false,
        email_verified: false,
        created_at: 1.5,
        deleted_at: None,
    }
}

fn session(hash: &str, user_id: &str, expires_at: f64) -> Session {
    Session {
        token_hash: hash.into(),
        user_id: user_id.into(),
        created_at: 1.0,
        expires_at,
        label: "laptop".into(),
    }
}

#[tokio::test]
async fn accounts_are_written_and_read_back() {
    let dir = TempDir::new().unwrap();
    let store: Arc<dyn AccountStore> = Arc::new(open(&url_in(&dir, "collab.db")).await);
    let ada = user(&new_id(), "ada@example.com");
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_user(&ada).await.unwrap();
    assert_eq!(
        tx.user_count().await.unwrap(),
        1,
        "the transaction sees its own write"
    );
    assert_eq!(
        tx.user_by_email("ada@example.com").await.unwrap(),
        Some(ada.clone())
    );
    assert!(
        store.user_by_id(&ada.id).await.unwrap().is_none(),
        "not committed yet"
    );
    tx.commit().await.unwrap();
    assert_eq!(store.user_by_id(&ada.id).await.unwrap(), Some(ada.clone()));
    assert_eq!(
        store.user_by_email("ada@example.com").await.unwrap(),
        Some(ada.clone())
    );
    assert!(
        store
            .user_by_email("ADA@example.com")
            .await
            .unwrap()
            .is_none()
    );

    // The address is unique.
    let mut tx = store.begin_accounts().await.unwrap();
    assert!(
        tx.insert_user(&user(&new_id(), "ada@example.com"))
            .await
            .is_err()
    );
    drop(tx);

    let mut tx = store.begin_accounts().await.unwrap();
    tx.set_user_name(&ada.id, "Ada L").await.unwrap();
    tx.set_user_password(&ada.id, None).await.unwrap();
    tx.set_user_email_verified(&ada.id, true).await.unwrap();
    tx.set_user_disabled(&ada.id, true).await.unwrap();
    tx.commit().await.unwrap();
    let got = store.user_by_id(&ada.id).await.unwrap().unwrap();
    assert_eq!(
        got,
        User {
            name: "Ada L".into(),
            password_hash: None,
            email_verified: true,
            disabled: true,
            ..ada.clone()
        }
    );
    assert!(!got.active());
}

#[tokio::test]
async fn sessions_and_password_resets_are_written_read_back_and_deleted() {
    let dir = TempDir::new().unwrap();
    let store: Arc<dyn AccountStore> = Arc::new(open(&url_in(&dir, "collab.db")).await);
    let (a, b) = (new_id(), new_id());
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_user(&user(&a, "a@example.com")).await.unwrap();
    tx.insert_user(&user(&b, "b@example.com")).await.unwrap();
    for (hash, owner, expires) in [
        ("s1", &a, 10.0),
        ("s2", &a, 100.0),
        ("s3", &a, 100.0),
        ("s4", &b, 5.0),
    ] {
        tx.insert_session(&session(hash, owner, expires))
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    assert_eq!(
        store.session_by_hash("s2").await.unwrap(),
        Some(session("s2", &a, 100.0))
    );

    let mut tx = store.begin_accounts().await.unwrap();
    tx.delete_expired_user_sessions(&a, 50.0).await.unwrap(); // s1
    tx.delete_session("s3").await.unwrap();
    tx.commit().await.unwrap();
    for (hash, kept) in [("s1", false), ("s2", true), ("s3", false), ("s4", true)] {
        assert_eq!(
            store.session_by_hash(hash).await.unwrap().is_some(),
            kept,
            "{hash}"
        );
    }
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_session(&session("s5", &a, 100.0)).await.unwrap();
    assert_eq!(
        tx.delete_other_user_sessions(&a, "s5").await.unwrap(),
        ["s2"]
    );
    tx.commit().await.unwrap();
    assert!(store.session_by_hash("s2").await.unwrap().is_none());
    assert!(store.session_by_hash("s5").await.unwrap().is_some());
    let mut tx = store.begin_accounts().await.unwrap();
    assert_eq!(tx.delete_user_sessions(&a).await.unwrap(), ["s5"]);
    tx.commit().await.unwrap();
    assert!(store.session_by_hash("s5").await.unwrap().is_none());
    assert!(
        store.session_by_hash("s4").await.unwrap().is_some(),
        "only a's"
    );

    let reset = |hash: &str, owner: &str, expires_at: f64| PasswordReset {
        token_hash: hash.into(),
        user_id: owner.into(),
        expires_at,
    };
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_password_reset(&reset("r1", &a, 10.0))
        .await
        .unwrap();
    tx.insert_password_reset(&reset("r2", &a, 100.0))
        .await
        .unwrap();
    tx.insert_password_reset(&reset("r3", &b, 10.0))
        .await
        .unwrap();
    tx.insert_password_reset(&reset("r4", &b, 100.0))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        store.password_reset_by_hash("r2").await.unwrap(),
        Some(reset("r2", &a, 100.0))
    );
    let mut tx = store.begin_accounts().await.unwrap();
    assert_eq!(
        tx.take_password_reset("r2").await.unwrap(),
        Some(reset("r2", &a, 100.0))
    );
    assert_eq!(
        tx.take_password_reset("r2").await.unwrap(),
        None,
        "a reset is taken once"
    );
    tx.delete_expired_password_resets(50.0).await.unwrap(); // r1, r3
    tx.commit().await.unwrap();
    for (hash, kept) in [("r1", false), ("r2", false), ("r3", false), ("r4", true)] {
        assert_eq!(
            store.password_reset_by_hash(hash).await.unwrap().is_some(),
            kept,
            "{hash}"
        );
    }
    let mut tx = store.begin_accounts().await.unwrap();
    tx.delete_user_password_resets(&b).await.unwrap();
    tx.commit().await.unwrap();
    assert!(store.password_reset_by_hash("r4").await.unwrap().is_none());
}

#[tokio::test]
async fn two_level_savepoints_through_the_trait() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let org = |id: &str| format!("INSERT INTO orgs (id, name, created_at) VALUES ('{id}', 'O', 0)");

    // With data: the writes go through each level's connection, commit and rollback through
    // `Box<dyn Tx>`.
    let mut tx = store.begin_tx().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(org("top")))
        .execute(tx.conn())
        .await
        .unwrap();
    {
        let mut outer = tx.savepoint_tx().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(org("outer")))
            .execute(outer.conn())
            .await
            .unwrap();
        {
            let mut inner = outer.savepoint_tx().await.unwrap();
            sqlx::query(sqlx::AssertSqlSafe(org("inner")))
                .execute(inner.conn())
                .await
                .unwrap();
            let inner: Box<dyn oswx_server::store::Tx + '_> = Box::new(inner);
            inner.rollback().await.unwrap();
        }
        sqlx::query(sqlx::AssertSqlSafe(org("outer2")))
            .execute(outer.conn())
            .await
            .unwrap();
        let outer: Box<dyn oswx_server::store::Tx + '_> = Box::new(outer);
        outer.commit().await.unwrap();
    }
    let tx: Box<dyn oswx_server::store::Tx> = Box::new(tx);
    tx.commit().await.unwrap();
    let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM orgs ORDER BY id")
        .fetch_all(&mut *store.reader().await.unwrap())
        .await
        .unwrap();
    assert_eq!(ids, ["outer", "outer2", "top"]);

    // Trait objects only, all the way down.
    let store: Arc<dyn Store> = Arc::new(store);
    let mut tx = store.begin().await.unwrap();
    {
        let mut outer = tx.savepoint().await.unwrap();
        outer.savepoint().await.unwrap().rollback().await.unwrap();
        outer.commit().await.unwrap();
    }
    tx.commit().await.unwrap();
}

/// Waits at most a second: the guard answers at once, a self-wait would take 30 s.
async fn at_once<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(1), f)
        .await
        .expect("answered at once")
}

#[tokio::test]
async fn begin_while_this_task_holds_a_transaction_fails_at_once() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let shared: Arc<dyn Store> = Arc::new(store.clone());

    let tx = store.begin_tx().await.unwrap();
    let err = at_once(store.begin_tx()).await.unwrap_err();
    assert!(err.to_string().contains("savepoint()"), "{err}");
    assert!(at_once(shared.begin()).await.is_err());
    assert!(at_once(store.migrate()).await.is_err());
    // Reads do not need the writer.
    at_once(store.user_count()).await.unwrap();

    // However the transaction ends, this task may begin again.
    Box::new(tx).commit().await.unwrap();
    let tx = at_once(store.begin_tx()).await.unwrap();
    Box::new(tx).rollback().await.unwrap();
    let tx = at_once(store.begin_tx()).await.unwrap();
    drop(tx);
    let tx = at_once(shared.begin()).await.unwrap();
    assert!(at_once(shared.begin()).await.is_err());
    tx.commit().await.unwrap();
    at_once(shared.begin())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
}

#[tokio::test]
async fn another_task_waits_for_the_transaction_instead_of_failing() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let tx = store.begin_tx().await.unwrap();
    let other = store.clone();
    let waiter = tokio::spawn(async move {
        let tx = other.begin_tx().await?;
        Box::new(tx).commit().await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished());
    Box::new(tx).commit().await.unwrap();
    at_once(waiter).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_transaction_moved_to_another_task_hands_the_guard_over() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;

    // Moved and committed there: this task may begin again.
    let tx = store.begin_tx().await.unwrap();
    tokio::spawn(async move { Box::new(tx).commit().await })
        .await
        .unwrap()
        .unwrap();
    Box::new(at_once(store.begin_tx()).await.unwrap())
        .commit()
        .await
        .unwrap();

    // Moved and dropped there: the same.
    let tx = store.begin_tx().await.unwrap();
    tokio::spawn(async move { drop(tx) }).await.unwrap();
    Box::new(at_once(store.begin_tx()).await.unwrap())
        .commit()
        .await
        .unwrap();

    // Used in the other task: that task now holds it, so its own nested begin fails at once.
    let tx = store.begin_tx().await.unwrap();
    let other = store.clone();
    tokio::spawn(async move {
        let mut tx = tx;
        sqlx::query("SELECT 1").execute(tx.conn()).await.unwrap();
        assert!(at_once(other.begin_tx()).await.is_err());
        Box::new(tx).commit().await.unwrap();
    })
    .await
    .unwrap();
    Box::new(at_once(store.begin_tx()).await.unwrap())
        .commit()
        .await
        .unwrap();
}

#[tokio::test]
async fn an_applied_migration_that_was_edited_is_refused_at_open() {
    let dir = TempDir::new().unwrap();
    let url = url_in(&dir, "collab.db");
    open(&url).await.close().await;

    let to = dir.path().join("edited");
    copy_migrations(&to);
    let mut text = std::fs::read_to_string(to.join("0001_init.sql")).unwrap();
    text.push_str("\n-- edited after release\n");
    std::fs::write(to.join("0001_init.sql"), text).unwrap();
    let edited: &'static Migrator = Box::leak(Box::new(Migrator::new(to).await.unwrap()));

    for auto_migrate in [true, false] {
        let err = schema_error(SqliteStore::open_with_migrations(&url, auto_migrate, edited).await);
        assert_eq!(err, SchemaError::Changed { version: 1 });
        assert!(err.to_string().contains("changed"), "{err}");
    }
}

#[tokio::test]
async fn the_flaky_store_fails_health_and_commits_on_demand() {
    let dir = TempDir::new().unwrap();
    let flaky = FlakyStore::new(Arc::new(open(&url_in(&dir, "collab.db")).await));
    flaky.health().await.unwrap();
    flaky.fail_health(true);
    assert!(flaky.health().await.is_err());

    flaky.fail_commit(true);
    let tx = flaky.begin().await.unwrap();
    assert!(tx.commit().await.is_err());
    flaky.fail_commit(false);
    // The failed commit released the writer.
    flaky.begin().await.unwrap().commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_concurrent_writers_and_readers_never_see_database_is_locked() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let mut tasks = Vec::new();
    for task in 0..20 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            for round in 0..10 {
                if task % 2 == 0 {
                    // A writer that holds its transaction across an await, as handlers will.
                    let mut tx = store.begin_tx().await?;
                    let id = new_id();
                    sqlx::query(
                        "INSERT INTO users (id, email, name, created_at) VALUES ($1, $2, $3, $4)",
                    )
                    .bind(&id)
                    .bind(format!("{id}@example.com"))
                    .bind(format!("writer {task} round {round}"))
                    .bind(0.0_f64)
                    .execute(tx.conn())
                    .await?;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    Box::new(tx).commit().await?;
                } else {
                    store.user_count().await?;
                    store.health().await?;
                    store.begin().await?.commit().await?;
                }
            }
            anyhow::Ok(())
        }));
    }
    for task in tasks {
        if let Err(e) = task.await.unwrap() {
            panic!("a task failed: {e:#}");
        }
    }
    assert_eq!(store.user_count().await.unwrap(), 100);
}

// ------------------------------------------------------------------ the references' history
//
// These run through a test server's store, so on PostgreSQL too (`tools/test_postgres_rust.py`).

/// A document of `kind` in the world's project, written directly (its content plays no part).
async fn document_row(server: &TestServer, w: &World, kind: &str) -> String {
    let id = new_id();
    server
        .sql(&format!(
            "INSERT INTO documents (id, project_id, name, kind, created_by, created_at, updated_at) \
             VALUES ('{id}', '{}', '{id}', '{kind}', '{}', 0, 0)",
            w.project, w.admin_id
        ))
        .await;
    id
}

fn pin(asm: &str, component: &str, document: &str, seq: i64) -> AssemblyRefRow {
    AssemblyRefRow {
        assembly_id: asm.to_owned(),
        component_id: component.to_owned(),
        part_id: document.to_owned(),
        seq,
    }
}

/// Rewrites an assembly's references at `at_seq`, in a transaction of its own.
async fn rewrite(server: &TestServer, asm: &str, rows: &[AssemblyRefRow], at_seq: i64) {
    let mut tx = server.state.store.begin().await.unwrap();
    tx.replace_assembly_refs(asm, rows, at_seq).await.unwrap();
    tx.commit().await.unwrap();
}

fn h(c: &str, d: &str, seq: i64, from: i64, to: Option<i64>) -> RefHistory {
    (c.to_owned(), d.to_owned(), seq, from, to)
}

#[tokio::test]
async fn history_follows_every_rewrite_of_the_references() {
    let (server, w) = world().await;
    let a = document_row(&server, &w, "assembly").await;
    let (p, q) = (
        document_row(&server, &w, "part").await,
        document_row(&server, &w, "part").await,
    );
    rewrite(
        &server,
        &a,
        &[pin(&a, "c1", &p, 0), pin(&a, "c2", &p, 0)],
        0,
    )
    .await;
    rewrite(
        &server,
        &a,
        &[
            pin(&a, "c1", &p, 3),
            pin(&a, "c2", &p, 0),
            pin(&a, "c3", &q, 1),
        ],
        5,
    )
    .await;
    let last = [pin(&a, "c3", &q, 1)];
    rewrite(&server, &a, &last, 9).await;
    let expected = vec![
        h("c1", &p, 0, 0, Some(5)),
        h("c1", &p, 3, 5, Some(9)),
        h("c2", &p, 0, 0, Some(9)),
        h("c3", &q, 1, 5, None),
    ];
    assert_eq!(history(&server, &a).await, expected);
    history_matches(&server, &a).await;
    // The same rows again change nothing.
    rewrite(&server, &a, &last, 12).await;
    assert_eq!(history(&server, &a).await, expected);
}

#[tokio::test]
async fn nested_states_reads_only_assemblies_valid_at_the_state() {
    let (server, w) = world().await;
    let a = document_row(&server, &w, "assembly").await;
    let s = document_row(&server, &w, "assembly").await;
    let p = document_row(&server, &w, "part").await;
    rewrite(
        &server,
        &a,
        &[pin(&a, "c1", &s, 2), pin(&a, "c2", &p, 0)],
        0,
    )
    .await;
    rewrite(
        &server,
        &a,
        &[pin(&a, "c1", &s, 4), pin(&a, "c2", &p, 0)],
        5,
    )
    .await;
    let at4 = NestedRef {
        assembly_id: a.clone(),
        from_seq: 0,
        to_seq: Some(5),
        document_id: s.clone(),
        document_seq: 2,
    };
    let at5 = NestedRef {
        assembly_id: a.clone(),
        from_seq: 5,
        to_seq: None,
        document_id: s.clone(),
        document_seq: 4,
    };
    let store = &server.state.store;
    assert_eq!(
        store.nested_states(&[(a.clone(), 4)]).await.unwrap(),
        vec![at4.clone()]
    );
    assert_eq!(
        store.nested_states(&[(a.clone(), 5)]).await.unwrap(),
        vec![at5.clone()]
    );
    assert!(store.nested_states(&[]).await.unwrap().is_empty());
    assert!(
        store
            .nested_states(&[(p.clone(), 0)])
            .await
            .unwrap()
            .is_empty()
    );

    // A deleted subassembly still counts.
    server
        .sql(&format!(
            "UPDATE documents SET deleted_at = 1 WHERE id = '{s}'"
        ))
        .await;
    assert_eq!(
        store.nested_states(&[(a.clone(), 9)]).await.unwrap(),
        vec![at5.clone()]
    );

    // More states than one statement takes: the two that match come last.
    let b = document_row(&server, &w, "assembly").await;
    let mut states: Vec<(String, i64)> = (0..298).map(|i| (b.clone(), i)).collect();
    states.push((a.clone(), 4));
    states.push((a.clone(), 5));
    let mut found = store.nested_states(&states).await.unwrap();
    found.sort_by_key(|n| n.from_seq);
    assert_eq!(found, [at4, at5]);
}

#[tokio::test]
async fn a_rolled_back_savepoint_leaves_no_history() {
    let (server, w) = world().await;
    let a = document_row(&server, &w, "assembly").await;
    let p = document_row(&server, &w, "part").await;
    rewrite(&server, &a, &[pin(&a, "c1", &p, 0)], 0).await;
    let before = history(&server, &a).await;

    let mut tx = server.state.store.begin().await.unwrap();
    {
        let mut sp = tx.savepoint().await.unwrap();
        sp.replace_assembly_refs(&a, &[pin(&a, "c1", &p, 2), pin(&a, "c2", &p, 1)], 3)
            .await
            .unwrap();
        sp.rollback().await.unwrap();
    }
    tx.commit().await.unwrap();
    assert_eq!(history(&server, &a).await, before);
    history_matches(&server, &a).await;
}

#[tokio::test]
async fn purging_an_assembly_removes_its_history() {
    let (server, w) = world().await;
    let a = document_row(&server, &w, "assembly").await;
    let p = document_row(&server, &w, "part").await;
    rewrite(
        &server,
        &a,
        &[pin(&a, "c1", &p, 0), pin(&a, "c2", &p, 0)],
        0,
    )
    .await;
    rewrite(
        &server,
        &a,
        &[pin(&a, "c1", &p, 1), pin(&a, "c2", &p, 1)],
        4,
    )
    .await;
    assert_eq!(history(&server, &a).await.len(), 4);
    server
        .sql(&format!(
            "UPDATE documents SET deleted_at = 1 WHERE id = '{a}'"
        ))
        .await;
    let mut tx = server.state.store.begin().await.unwrap();
    while tx.purge_document_rows(&a, 1).await.unwrap() > 0 {}
    tx.commit().await.unwrap();
    assert!(history(&server, &a).await.is_empty());
    assert!(
        server
            .state
            .store
            .assembly_refs(&a)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Migrations as the first release shipped them: `0001_init.sql` only.
async fn first_release_migrator(dir: &TempDir) -> &'static Migrator {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations/sqlite/0001_init.sql");
    let to = dir.path().join("first");
    std::fs::create_dir_all(&to).unwrap();
    std::fs::copy(src, to.join("0001_init.sql")).unwrap();
    Box::leak(Box::new(Migrator::new(to).await.unwrap()))
}

#[tokio::test]
async fn the_backfill_gives_every_existing_reference_a_row_from_zero() {
    let dir = TempDir::new().unwrap();
    let url = url_in(&dir, "collab.db");
    let first = first_release_migrator(&dir).await;
    let old = SqliteStore::open_with_migrations(&url, true, first)
        .await
        .unwrap();
    fill(&old).await;
    for statement in [
        "INSERT INTO documents (id, project_id, name, kind, created_by, created_at, updated_at) \
         VALUES ('d3', 'p1', 'Asm2', 'assembly', 'u1', 0, 0)",
        "INSERT INTO assembly_refs (assembly_id, component_id, part_id, seq) VALUES ('d2', 'c2', 'd3', 4)",
        "INSERT INTO assembly_refs (assembly_id, component_id, part_id, seq) VALUES ('d3', 'c1', 'd1', 7)",
    ] {
        exec(&old, statement).await.unwrap();
    }
    old.close().await;

    let store = open(&url).await;
    assert_eq!(store.schema_status().await.unwrap(), CURRENT);
    let rows: Vec<(String, String, String, i64, i64, Option<i64>)> = sqlx::query_as(
        "SELECT assembly_id, component_id, document_id, document_seq, from_seq, to_seq \
         FROM assembly_ref_history ORDER BY assembly_id, component_id",
    )
    .fetch_all(&mut *store.reader().await.unwrap())
    .await
    .unwrap();
    let row = |a: &str, c: &str, d: &str, s: i64| (a.into(), c.into(), d.into(), s, 0, None);
    assert_eq!(
        rows,
        [
            row("d2", "c1", "d1", 1),
            row("d2", "c2", "d3", 4),
            row("d3", "c1", "d1", 7)
        ]
    );
}

#[test]
fn new_ids_are_32_lower_case_hex_characters() {
    let a = new_id();
    assert_eq!(a.len(), 32);
    assert!(
        a.chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_ne!(a, new_id());
}

#[test]
fn schema_status_compares_applied_and_known_versions() {
    assert_eq!(
        SchemaStatus::compare(&[], &[1, 2]),
        SchemaStatus {
            current: None,
            latest: 2,
            pending: vec![1, 2],
            unknown: vec![],
        }
    );
    let s = SchemaStatus::compare(&[1, 3], &[1, 2]);
    assert_eq!(
        (s.current, s.pending, s.unknown),
        (Some(3), vec![2], vec![3])
    );
    assert!(SchemaStatus::compare(&[1, 2], &[1, 2]).is_current());
}

/// Every table, column, index and foreign key, so that the schema cannot drift unnoticed. Update
/// this together with a new migration.
#[tokio::test]
async fn the_schema_is_exactly_as_expected() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    let mut c = store.reader().await.unwrap();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    .fetch_all(&mut *c)
    .await
    .unwrap();

    let mut columns = Vec::new();
    let mut indexes = Vec::new();
    let mut keys = Vec::new();
    for table in tables.iter().filter(|t| *t != "_sqlx_migrations") {
        let rows: Vec<(String, String, bool, Option<String>, i64)> = sqlx::query_as(
            "SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info($1) ORDER BY cid",
        )
        .bind(table)
        .fetch_all(&mut *c)
        .await
        .unwrap();
        for (name, ty, not_null, default, pk) in rows {
            let mut line = format!("{table}.{name} {ty}");
            if not_null {
                line.push_str(" NN");
            }
            if let Some(d) = default {
                line.push_str(&format!(" ={d}"));
            }
            if pk > 0 {
                line.push_str(&format!(" pk{pk}"));
            }
            columns.push(line);
        }
        let list: Vec<(String, bool, String)> =
            sqlx::query_as("SELECT name, \"unique\", origin FROM pragma_index_list($1)")
                .bind(table)
                .fetch_all(&mut *c)
                .await
                .unwrap();
        for (name, unique, origin) in list {
            let cols: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_index_info($1) ORDER BY seqno")
                    .bind(&name)
                    .fetch_all(&mut *c)
                    .await
                    .unwrap();
            let label = if origin == "c" { name } else { origin };
            let unique = if unique { "unique " } else { "" };
            indexes.push(format!("{table} {unique}({}) {label}", cols.join(", ")));
        }
        let fks: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT \"from\", \"table\", \"to\", on_delete FROM pragma_foreign_key_list($1)",
        )
        .bind(table)
        .fetch_all(&mut *c)
        .await
        .unwrap();
        for (from, to_table, to, on_delete) in fks {
            keys.push(format!("{table}.{from} -> {to_table}.{to} {on_delete}"));
        }
    }
    indexes.sort();
    keys.sort();

    let expected_tables = [
        "_sqlx_migrations",
        "account_orgs",
        "account_regions",
        "assembly_ref_history",
        "assembly_refs",
        "changes",
        "directory_cursor",
        "directory_events",
        "documents",
        "event_outbox",
        "extension_migrations",
        "folders",
        "invites",
        "job_leases",
        "login_codes",
        "nodes",
        "oauth_identities",
        "oauth_states",
        "org_directory",
        "org_members",
        "orgs",
        "password_resets",
        "project_members",
        "projects",
        "rate_counts",
        "region_cursors",
        "regions",
        "room_leases",
        "server_locks",
        "sessions",
        "sign_in_networks",
        "snapshots",
        "users",
        "versions",
    ];
    assert_eq!(tables, expected_tables);

    let expected_columns = "\
account_orgs.user_id VARCHAR(32) NN pk1
account_orgs.org_id VARCHAR(32) NN pk2
account_orgs.role VARCHAR(16) NN
account_regions.user_id VARCHAR(32) NN pk1
account_regions.region VARCHAR(32) NN pk2
assembly_ref_history.assembly_id VARCHAR(32) NN pk1
assembly_ref_history.component_id VARCHAR(200) NN pk2
assembly_ref_history.document_id VARCHAR(32) NN
assembly_ref_history.document_seq BIGINT NN
assembly_ref_history.from_seq BIGINT NN pk3
assembly_ref_history.to_seq BIGINT
assembly_refs.assembly_id VARCHAR(32) NN pk1
assembly_refs.component_id VARCHAR(200) NN pk2
assembly_refs.part_id VARCHAR(32) NN
assembly_refs.seq BIGINT NN
changes.document_id VARCHAR(32) NN pk1
changes.seq BIGINT NN pk2
changes.parent_seq BIGINT NN
changes.branch_id VARCHAR(64) NN ='main'
changes.epoch BIGINT NN
changes.author_id VARCHAR(32) NN
changes.client_id VARCHAR(128)
changes.change_id VARCHAR(64)
changes.created_at DOUBLE PRECISION NN
changes.command VARCHAR(100) NN =''
changes.ops BLOB NN
changes.inverse BLOB NN
changes.paths BLOB NN
changes.reads BLOB NN
changes.undo_of BIGINT
changes.reverts BIGINT
changes.reverted_by BIGINT
changes.broke TEXT
directory_cursor.region VARCHAR(32) NN pk1
directory_cursor.last_id BIGINT NN
directory_events.id INTEGER pk1
directory_events.region VARCHAR(32)
directory_events.kind VARCHAR(32) NN
directory_events.payload TEXT NN
directory_events.created_at DOUBLE PRECISION NN
documents.id VARCHAR(32) NN pk1
documents.project_id VARCHAR(32) NN
documents.folder_id VARCHAR(32)
documents.name VARCHAR(200) NN
documents.kind VARCHAR(16) NN ='part'
documents.format_version BIGINT
documents.head_seq BIGINT NN =0
documents.created_by VARCHAR(32) NN
documents.created_at DOUBLE PRECISION NN
documents.updated_at DOUBLE PRECISION NN
documents.deleted_at DOUBLE PRECISION
event_outbox.id INTEGER pk1
event_outbox.created_at DOUBLE PRECISION NN
event_outbox.org_id VARCHAR(32)
event_outbox.kind VARCHAR(32) NN
event_outbox.payload TEXT NN
event_outbox.source_id BIGINT
extension_migrations.version BIGINT NN pk1
extension_migrations.checksum VARCHAR(64) NN
extension_migrations.applied_at DOUBLE PRECISION NN
extension_migrations.scope VARCHAR(16) NN ='both'
folders.id VARCHAR(32) NN pk1
folders.project_id VARCHAR(32) NN
folders.parent_id VARCHAR(32)
folders.name VARCHAR(200) NN
folders.created_at DOUBLE PRECISION NN
invites.id VARCHAR(32) NN pk1
invites.token_hash VARCHAR(64) NN
invites.org_id VARCHAR(32) NN
invites.email VARCHAR(320)
invites.role VARCHAR(16) NN ='member'
invites.projects TEXT NN ='[]'
invites.created_by VARCHAR(32) NN
invites.created_at DOUBLE PRECISION NN
invites.expires_at DOUBLE PRECISION NN
invites.accepted_by VARCHAR(32)
job_leases.name VARCHAR(64) NN pk1
job_leases.node_id VARCHAR(64) NN
job_leases.epoch BIGINT NN
job_leases.expires_at DOUBLE PRECISION NN
login_codes.code_hash VARCHAR(64) NN pk1
login_codes.user_id VARCHAR(32) NN
login_codes.challenge VARCHAR(64) NN =''
login_codes.link_provider VARCHAR(32)
login_codes.link_subject VARCHAR(255)
login_codes.link_email VARCHAR(320)
login_codes.expires_at DOUBLE PRECISION NN
nodes.node_id VARCHAR(64) NN pk1
nodes.address VARCHAR(512) NN
nodes.state VARCHAR(16) NN
nodes.started_at DOUBLE PRECISION NN
nodes.seen_at DOUBLE PRECISION NN
nodes.dead_after DOUBLE PRECISION NN
oauth_identities.provider VARCHAR(32) NN pk1
oauth_identities.subject VARCHAR(255) NN pk2
oauth_identities.user_id VARCHAR(32) NN
oauth_states.state_hash VARCHAR(64) NN pk1
oauth_states.provider VARCHAR(32) NN
oauth_states.redirect_uri TEXT NN
oauth_states.invite TEXT
oauth_states.challenge VARCHAR(64) NN =''
oauth_states.link_user_id VARCHAR(32)
oauth_states.expires_at DOUBLE PRECISION NN
org_directory.org_id VARCHAR(32) NN pk1
org_directory.region VARCHAR(32)
org_directory.name VARCHAR(200) NN
org_directory.state VARCHAR(16) NN
org_directory.created_at DOUBLE PRECISION NN
org_members.org_id VARCHAR(32) NN pk1
org_members.user_id VARCHAR(32) NN pk2
org_members.role VARCHAR(16) NN
org_members.created_at DOUBLE PRECISION NN
orgs.id VARCHAR(32) NN pk1
orgs.name VARCHAR(200) NN
orgs.created_at DOUBLE PRECISION NN
orgs.deleted_at DOUBLE PRECISION
password_resets.token_hash VARCHAR(64) NN pk1
password_resets.user_id VARCHAR(32) NN
password_resets.expires_at DOUBLE PRECISION NN
project_members.project_id VARCHAR(32) NN pk1
project_members.user_id VARCHAR(32) NN pk2
project_members.role VARCHAR(16) NN
projects.id VARCHAR(32) NN pk1
projects.org_id VARCHAR(32) NN
projects.name VARCHAR(200) NN
projects.created_at DOUBLE PRECISION NN
projects.deleted_at DOUBLE PRECISION
projects.kind VARCHAR(16) NN ='project'
projects.org_visible BOOLEAN NN =TRUE
rate_counts.kind VARCHAR(8) NN pk1
rate_counts.key VARCHAR(64) NN pk2
rate_counts.bucket BIGINT NN pk3
rate_counts.count BIGINT NN
region_cursors.region VARCHAR(32) NN pk1
region_cursors.last_id BIGINT NN
region_cursors.moved_at DOUBLE PRECISION NN
regions.id VARCHAR(32) NN pk1
regions.name VARCHAR(200) NN
regions.api_base VARCHAR(2048) NN
regions.accepting BOOLEAN NN
room_leases.document_id VARCHAR(32) NN pk1
room_leases.node_id VARCHAR(64) NN
room_leases.epoch BIGINT NN
room_leases.expires_at DOUBLE PRECISION NN
server_locks.name VARCHAR(32) NN pk1
sessions.token_hash VARCHAR(64) NN pk1
sessions.user_id VARCHAR(32) NN
sessions.created_at DOUBLE PRECISION NN
sessions.expires_at DOUBLE PRECISION NN
sessions.label VARCHAR(200) NN =''
sign_in_networks.user_id VARCHAR(32) NN pk1
sign_in_networks.network VARCHAR(64) NN pk2
sign_in_networks.last_success_at DOUBLE PRECISION NN
snapshots.document_id VARCHAR(32) NN pk1
snapshots.epoch BIGINT NN pk2
snapshots.seq BIGINT NN pk3
snapshots.key TEXT NN
snapshots.size BIGINT NN =0
snapshots.created_at DOUBLE PRECISION NN
users.id VARCHAR(32) NN pk1
users.email VARCHAR(320) NN
users.name VARCHAR(200) NN
users.password_hash TEXT
users.is_server_admin BOOLEAN NN =FALSE
users.disabled BOOLEAN NN =FALSE
users.email_verified BOOLEAN NN =FALSE
users.created_at DOUBLE PRECISION NN
users.deleted_at DOUBLE PRECISION
users.failed_sign_ins BIGINT NN =0
versions.id VARCHAR(32) NN pk1
versions.document_id VARCHAR(32) NN
versions.seq BIGINT NN
versions.name VARCHAR(200) NN
versions.note TEXT NN =''
versions.author_id VARCHAR(32) NN
versions.created_at DOUBLE PRECISION NN";
    assert_eq!(columns.join("\n"), expected_columns);

    let mut expected_indexes = vec![
        "account_orgs (org_id) ix_account_orgs_org_id",
        "account_orgs unique (user_id, org_id) pk",
        "account_regions unique (user_id, region) pk",
        "assembly_ref_history (assembly_id, from_seq) ix_assembly_ref_history_from",
        "assembly_ref_history unique (assembly_id, component_id, from_seq) pk",
        "assembly_refs (part_id) ix_assembly_refs_part_id",
        "assembly_refs unique (assembly_id, component_id) pk",
        "changes (author_id, document_id, seq) ix_changes_author",
        "changes (document_id, client_id, seq) ix_changes_client_seq",
        "changes unique (document_id, client_id, change_id) u",
        "changes unique (document_id, seq) pk",
        "directory_cursor unique (region) pk",
        "documents (folder_id) ix_documents_folder_id",
        "documents (project_id) ix_documents_project_id",
        "documents unique (id) pk",
        "event_outbox (kind, id) ix_event_outbox_kind_id",
        "event_outbox unique (source_id) u",
        "extension_migrations unique (version) pk",
        "folders (parent_id) ix_folders_parent_id",
        "folders (project_id) ix_folders_project_id",
        "folders unique (id) pk",
        "invites (org_id) ix_invites_org_id",
        "invites unique (id) pk",
        "invites unique (token_hash) u",
        "job_leases unique (name) pk",
        "login_codes unique (code_hash) pk",
        "nodes unique (node_id) pk",
        "oauth_identities (user_id) ix_oauth_identities_user_id",
        "oauth_identities unique (provider, subject) pk",
        "oauth_states unique (state_hash) pk",
        "org_directory unique (org_id) pk",
        "org_members (user_id) ix_org_members_user_id",
        "org_members unique (org_id, user_id) pk",
        "orgs (id) ix_orgs_deleted",
        "orgs unique (id) pk",
        "password_resets (user_id) ix_password_resets_user_id",
        "password_resets unique (token_hash) pk",
        "project_members (user_id) ix_project_members_user_id",
        "project_members unique (project_id, user_id) pk",
        "projects (id) ix_projects_deleted",
        "projects (org_id, kind) ix_projects_org_kind",
        "projects (org_id) ix_projects_org_id",
        "projects unique (id) pk",
        "rate_counts unique (kind, key, bucket) pk",
        "region_cursors unique (region) pk",
        "regions unique (id) pk",
        "room_leases unique (document_id) pk",
        "server_locks unique (name) pk",
        "sessions (user_id) ix_sessions_user_id",
        "sessions unique (token_hash) pk",
        "sign_in_networks unique (user_id, network) pk",
        "snapshots unique (document_id, epoch, seq) pk",
        "users unique (email) ix_users_email",
        "users unique (id) pk",
        "versions (document_id) ix_versions_document_id",
        "versions unique (document_id, name) u",
        "versions unique (id) pk",
    ];
    expected_indexes.sort_unstable();
    assert_eq!(indexes, expected_indexes);

    let mut expected_keys = vec![
        "assembly_ref_history.assembly_id -> documents.id CASCADE",
        "assembly_refs.assembly_id -> documents.id CASCADE",
        "changes.document_id -> documents.id CASCADE",
        "documents.folder_id -> folders.id SET NULL",
        "documents.project_id -> projects.id CASCADE",
        "folders.parent_id -> folders.id CASCADE",
        "folders.project_id -> projects.id CASCADE",
        "invites.org_id -> orgs.id CASCADE",
        "login_codes.user_id -> users.id CASCADE",
        "oauth_identities.user_id -> users.id CASCADE",
        "org_members.org_id -> orgs.id CASCADE",
        "org_members.user_id -> users.id CASCADE",
        "password_resets.user_id -> users.id CASCADE",
        "project_members.project_id -> projects.id CASCADE",
        "project_members.user_id -> users.id CASCADE",
        "projects.org_id -> orgs.id CASCADE",
        "room_leases.document_id -> documents.id CASCADE",
        "sessions.user_id -> users.id CASCADE",
        "sign_in_networks.user_id -> users.id CASCADE",
        "snapshots.document_id -> documents.id CASCADE",
        "versions.document_id -> documents.id CASCADE",
    ];
    expected_keys.sort_unstable();
    assert_eq!(keys, expected_keys);
}

/// sqlx records a migration's checksum in `_sqlx_migrations`; a database made by 0.2.0 opens only if the
/// embedded migrations still hash to what it recorded.
#[test]
fn the_embedded_migrations_keep_their_released_checksums() {
    const SQLITE: [(i64, &str); 2] = [
        (
            1,
            "c42c38ecc60f697cecc58b95c7fb6b9ef885a01dab6a41911727a5b8c687ce6fa804d86e5d532bab5fdc7772a6c9c055",
        ),
        (
            2,
            "51263ed4e6a1140229d2e3b6b24cc8e76be788ce70aadeda0dc6cdc715f6fada109849e6787cec272a94711b690865e7",
        ),
    ];
    const POSTGRES: [(i64, &str); 2] = [
        (
            1,
            "a64cb4d5d43ad3db4da1b18419b7df54e2c38aa1165ca649fd7b8b5604154bec5e9704344ff7c6e5e61e5e4df72ae515",
        ),
        (
            2,
            "60773445f47e4574031a6a2aad3a8662dabfe7131f8224ae3a73b8c80987ae3ae8730a87ecd66674e92076c1745e28c0",
        ),
    ];
    let got = |m: &sqlx::migrate::Migrator| -> Vec<(i64, String)> {
        // Only the released ones: a migration is pinned here once it ships.
        m.iter()
            .filter(|m| m.version <= 2)
            .map(|m| (m.version, hex::encode(&*m.checksum)))
            .collect()
    };
    assert_eq!(
        got(&oswx_server::store::sqlite::MIGRATOR),
        SQLITE.map(|(v, c)| (v, c.to_owned()))
    );
    assert_eq!(
        got(&oswx_server::store::postgres::MIGRATOR),
        POSTGRES.map(|(v, c)| (v, c.to_owned()))
    );
}

fn node(id: &str, seen_at: f64) -> NodeRow {
    NodeRow {
        node_id: id.into(),
        address: format!("http://{id}.example:8787"),
        state: "live".into(),
        started_at: 100.0,
        seen_at,
        dead_after: 5.0,
    }
}

async fn node_in(store: &SqliteStore, id: &str) -> Option<NodeRow> {
    let mut tx = store.begin().await.unwrap();
    let row = tx.node(id).await.unwrap();
    tx.rollback().await.unwrap();
    row
}

#[tokio::test]
async fn a_node_registers_beats_and_stops() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    store.register_node(&node("n1", 100.0)).await.unwrap();
    assert_eq!(node_in(&store, "n1").await, Some(node("n1", 100.0)));
    assert_eq!(store.live_nodes(95.0).await.unwrap(), [node("n1", 100.0)]);

    assert!(beat(&store, "n1", 102.0, 3.0).await.unwrap());
    assert_eq!(node_in(&store, "n1").await.unwrap().seen_at, 102.0);
    // Seen at 102, and 107 is the earliest it may have been seen: it lapsed.
    assert!(!beat(&store, "n1", 110.0, 3.0).await.unwrap());
    assert_eq!(node_in(&store, "n1").await.unwrap().seen_at, 102.0);

    // Registering again (a restart, or a node that fenced itself) brings it back.
    store.register_node(&node("n1", 110.0)).await.unwrap();
    assert!(beat(&store, "n1", 111.0, 4.0).await.unwrap());

    store.set_node_state("n1", "stopped").await.unwrap();
    assert!(store.live_nodes(0.0).await.unwrap().is_empty());
    assert!(!beat(&store, "n1", 112.0, 5.0).await.unwrap());
    // Unknown nodes are not beaten into existence.
    assert!(!beat(&store, "nx", 112.0, 5.0).await.unwrap());
    store.close().await;
}

#[tokio::test]
async fn live_nodes_are_listed_by_id_and_only_when_seen_recently() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    store.register_node(&node("n2", 100.0)).await.unwrap();
    store.register_node(&node("n1", 100.0)).await.unwrap();
    store.register_node(&node("n0", 50.0)).await.unwrap();
    let ids: Vec<_> = store
        .live_nodes(90.0)
        .await
        .unwrap()
        .into_iter()
        .map(|n| n.node_id)
        .collect();
    assert_eq!(ids, ["n1", "n2"]);
    store.close().await;
}

#[tokio::test]
async fn old_nodes_are_forgotten() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    store.register_node(&node("old", 10.0)).await.unwrap();
    store.register_node(&node("new", 1000.0)).await.unwrap();
    assert_eq!(store.forget_old_nodes(500.0).await.unwrap(), 1);
    assert_eq!(node_in(&store, "old").await, None);
    assert!(node_in(&store, "new").await.is_some());
    store.close().await;
}

#[tokio::test]
async fn a_node_row_is_read_in_a_transaction() {
    let dir = TempDir::new().unwrap();
    let store = open(&url_in(&dir, "collab.db")).await;
    store.register_node(&node("n1", 100.0)).await.unwrap();
    let mut tx = store.begin().await.unwrap();
    assert_eq!(tx.node("n1").await.unwrap(), Some(node("n1", 100.0)));
    assert_eq!(tx.node("nope").await.unwrap(), None);
    tx.rollback().await.unwrap();
    store.close().await;
}

/// A heartbeat at `now` (a manual clock set to it), seen at least `within` seconds before.
async fn beat(store: &impl Store, node: &str, now: f64, within: f64) -> anyhow::Result<bool> {
    Ok(store
        .heartbeat_node(node, &oswx_server::clock::Clock::manual(now), within)
        .await?
        .is_some())
}

// ---- Rate counts, failed sign-ins and known networks (migration 0004); on PostgreSQL by the
// script, since they go through the test server's store.

#[tokio::test]
async fn rate_counts_add_read_take_back_and_sweep() {
    let server = TestServer::start().await;
    let store = &server.state.accounts;
    let (k, k2) = ("a".repeat(64), "b".repeat(64));

    let mut tx = store.begin_accounts().await.unwrap();
    tx.add_rate_count("L1", &k, 16).await.unwrap();
    tx.add_rate_count("L1", &k, 16).await.unwrap();
    tx.add_rate_count("L1", &k, 17).await.unwrap();
    assert_eq!(
        tx.rate_buckets("L1", &k, 16).await.unwrap(),
        [(16, 2), (17, 1)],
        "the transaction sees its own writes"
    );
    tx.commit().await.unwrap();

    let mut tx = store.begin_accounts().await.unwrap();
    assert_eq!(
        tx.rate_buckets("L1", &k, 16).await.unwrap(),
        [(16, 2), (17, 1)]
    );
    assert_eq!(tx.rate_buckets("L1", &k, 17).await.unwrap(), [(17, 1)]);
    assert!(tx.rate_buckets("L2", &k, 0).await.unwrap().is_empty());
    tx.rollback().await.unwrap();

    for _ in 0..3 {
        store.take_back_rate_count("L1", &k, 16).await.unwrap();
    }
    let mut tx = store.begin_accounts().await.unwrap();
    assert_eq!(
        tx.rate_buckets("L1", &k, 0).await.unwrap(),
        [(17, 1)],
        "bucket 16 stopped at 0 and is not listed"
    );
    tx.rollback().await.unwrap();
    assert_eq!(store.rate_total("L1", 0).await.unwrap(), 1);

    store.add_rate_count("L1", &k2, 17).await.unwrap();
    assert_eq!(store.rate_total("L1", 0).await.unwrap(), 2);
    assert_eq!(store.rate_total("L1", 18).await.unwrap(), 0);
    assert_eq!(store.rate_count_rows().await.unwrap(), 3);

    assert_eq!(store.sweep_rate_counts("L1", 17).await.unwrap(), 1);
    assert_eq!(store.delete_rate_key("L1", &k).await.unwrap(), 1);
    assert_eq!(store.rate_total("N1", 0).await.unwrap(), 0);
    assert_eq!(store.rate_count_rows().await.unwrap(), 1);

    // A rolled-back transaction leaves no row.
    let mut tx = store.begin_accounts().await.unwrap();
    tx.add_rate_count("N1", &k, 5).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(store.rate_count_rows().await.unwrap(), 1);
    assert_eq!(store.rate_total("N1", 0).await.unwrap(), 0);
}

/// Makes one account, committed.
async fn account(store: &Arc<dyn AccountStore>, email: &str) -> String {
    let id = new_id();
    let mut tx = store.begin_accounts().await.unwrap();
    tx.insert_user(&user(&id, email)).await.unwrap();
    tx.commit().await.unwrap();
    id
}

#[tokio::test]
async fn failed_sign_ins_count_to_a_ceiling() {
    let server = TestServer::start().await;
    let store = &server.state.accounts;
    let id = account(store, "ada@example.com").await;
    assert_eq!(store.failed_sign_ins(&id).await.unwrap(), 0);

    let mut tx = store.begin_accounts().await.unwrap();
    for _ in 0..3 {
        assert!(tx.count_failed_sign_in(&id, 3).await.unwrap());
    }
    assert!(!tx.count_failed_sign_in(&id, 3).await.unwrap(), "full");
    tx.commit().await.unwrap();
    assert_eq!(store.failed_sign_ins(&id).await.unwrap(), 3);

    let mut tx = store.begin_accounts().await.unwrap();
    tx.clear_failed_sign_ins(&id).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(store.failed_sign_ins(&id).await.unwrap(), 0);

    let mut tx = store.begin_accounts().await.unwrap();
    assert!(!tx.count_failed_sign_in("nobody", 3).await.unwrap());
    tx.commit().await.unwrap();
    assert_eq!(store.failed_sign_ins("nobody").await.unwrap(), 0);
}

#[tokio::test]
async fn known_networks_are_kept_twenty_and_ninety_days() {
    let server = TestServer::start().await;
    let store = &server.state.accounts;
    let id = account(store, "ada@example.com").await;
    let other = account(store, "bob@example.com").await;

    let mut tx = store.begin_accounts().await.unwrap();
    for t in 1..=22 {
        tx.remember_sign_in_network(&id, &format!("n{t}"), t as f64, 20, 0.0)
            .await
            .unwrap();
    }
    tx.remember_sign_in_network(&other, "n1", 1.0, 20, 0.0)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(store.sign_in_network_known(&id, "n22", 0.0).await.unwrap());
    assert!(store.sign_in_network_known(&id, "n3", 0.0).await.unwrap());
    assert!(!store.sign_in_network_known(&id, "n2", 0.0).await.unwrap());
    assert!(!store.sign_in_network_known(&id, "n1", 0.0).await.unwrap());
    assert!(!store.sign_in_network_known(&id, "n22", 23.0).await.unwrap());
    assert!(
        store
            .sign_in_network_known(&other, "n1", 0.0)
            .await
            .unwrap(),
        "another account's rows are left alone"
    );

    // Remembering again moves a network up; older rows than `forget_before` go.
    let mut tx = store.begin_accounts().await.unwrap();
    tx.remember_sign_in_network(&id, "n5", 100.0, 20, 50.0)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(store.sign_in_network_known(&id, "n5", 99.0).await.unwrap());
    assert!(!store.sign_in_network_known(&id, "n22", 0.0).await.unwrap());
    assert!(
        store
            .sign_in_network_known(&other, "n1", 0.0)
            .await
            .unwrap(),
        "forget_before is the account's own"
    );

    assert_eq!(store.forget_sign_in_networks(200.0).await.unwrap(), 2);
    assert!(!store.sign_in_network_known(&id, "n5", 0.0).await.unwrap());
}

#[tokio::test]
async fn erasing_an_account_forgets_its_networks() {
    let server = TestServer::start().await;
    let store = &server.state.accounts;
    let id = account(store, "ada@example.com").await;
    let mut tx = store.begin_accounts().await.unwrap();
    tx.remember_sign_in_network(&id, "203.0.113.0", 5.0, 20, 0.0)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(
        store
            .sign_in_network_known(&id, "203.0.113.0", 0.0)
            .await
            .unwrap()
    );

    let mut tx = store.begin_accounts().await.unwrap();
    tx.empty_account(
        &id,
        &format!("deleted-{id}@deleted.invalid"),
        "Deleted user",
        9.0,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(
        !store
            .sign_in_network_known(&id, "203.0.113.0", 0.0)
            .await
            .unwrap()
    );
    assert_eq!(store.forget_sign_in_networks(f64::MAX).await.unwrap(), 0);
}

/// Accounts live in [`oswx_server::store::AccountStore`]: a region's store, which may be another
/// database than the directory, names nothing over the account tables.
#[test]
fn the_region_store_names_no_account_table() {
    let source = include_str!("../src/store/mod.rs").replace('\r', "");
    for header in ["pub trait Store:", "pub trait Tx:"] {
        let start = source.find(header).unwrap_or_else(|| panic!("no {header}"));
        let body = &source[start..start + source[start..].find("\n}").expect("the trait ends")];
        let names: Vec<&str> = body
            .lines()
            .filter_map(|line| {
                let line = line.trim_start();
                let line = line.strip_prefix("async ").unwrap_or(line);
                line.strip_prefix("fn ")?.split(['(', '<']).next()
            })
            .collect();
        assert!(names.len() > 20, "{header} {names:?}");
        for name in names {
            for table in [
                "session",
                "login_code",
                "password_reset",
                "oauth",
                "rate_",
                "sign_in",
                "user_by_email",
                "insert_user",
                "user_count",
                "lock_accounts",
                "lock_user",
            ] {
                assert!(!name.contains(table), "{header} {name} is over {table}");
            }
        }
    }
}
