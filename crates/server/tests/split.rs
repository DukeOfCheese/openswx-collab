//! A split server: accounts in a directory database, organisations and documents in a region's.
//! PostgreSQL only (two schemas of the test database); on SQLite every test returns early.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{
    FlakyStore, Hello, Live, LogCapture, PASSWORD, PgSchema, TEST_DIRECTORY_SECRET, TEST_REGION,
    TcpCut, TestServer, World, on_postgres, set_depth, two_regions,
};
use oswx_server::admin::{self, open_server};
use oswx_server::directory::events::{DirectoryEvent, SESSIONS_PER_EVENT, push_event};
use oswx_server::directory::{REGIONS_FRESH, index, reconcile};
use oswx_server::error::BUSY;
use oswx_server::ext::{Extensions, NoExtensions, Scope};
use oswx_server::hub::RECHECK_AT_ONCE;
use oswx_server::jobs::{self, JobLease};
use oswx_server::security::token_hash;
use oswx_server::sessions::{self, TRUST_SECS};
use oswx_server::state::PairTx;
use oswx_server::store::postgres::PgConfig;
use oswx_server::store::{PgStore, User};
use oswx_server::{AppState, Clock, Settings};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::TempDir;

/// Two empty schemas and the settings of a split server over them.
struct Empty {
    region: PgSchema,
    directory: PgSchema,
    dir: TempDir,
}

impl Empty {
    async fn new() -> Self {
        Self {
            region: PgSchema::create().await,
            directory: PgSchema::create().await,
            dir: TempDir::new().unwrap(),
        }
    }

    fn settings(&self, region: &str) -> Settings {
        let dir = self.dir.path().to_string_lossy().replace('\\', "/");
        Settings {
            database_url: self.region.url.clone(),
            database_pool: 4,
            directory_database_url: self.directory.url.clone(),
            directory_secret: TEST_DIRECTORY_SECRET.to_owned(),
            region: region.to_owned(),
            storage_url: format!("{dir}/storage"),
            public_url: "http://testserver".into(),
            ..Settings::default()
        }
    }

    async fn add_region(&self, id: &str) {
        admin::region_add(
            &self.settings(id),
            &oswx_server::ext::NoExtensions,
            id,
            None,
            "http://127.0.0.1:1",
            None,
        )
        .await
        .unwrap();
    }
}

/// How many tables the schema of `url` has.
async fn tables(url: &str) -> i64 {
    query(
        url,
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema()",
    )
    .await
}

async fn query(url: &str, sql: &'static str) -> i64 {
    use sqlx::Connection as _;
    let mut conn = sqlx::PgConnection::connect(url).await.unwrap();
    let n = sqlx::query_scalar(sql).fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    n
}

/// The error of a start that must be refused: it names no URL and no password.
async fn refused(settings: Settings) -> String {
    let url = url::Url::parse(&settings.database_url).unwrap();
    let Err(e) = AppState::from_settings(settings).await else {
        panic!("the server started")
    };
    let said = format!("{e:#}");
    assert!(!said.contains("postgres://"), "{said}");
    if let Some(password) = url.password().filter(|p| !p.is_empty()) {
        assert!(!said.contains(password), "{said}");
    }
    said
}

#[tokio::test]
async fn a_split_server_keeps_accounts_out_of_its_region() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    server.register("ada@example.com").await;
    server.login("ada@example.com", PASSWORD).await;
    assert_eq!(
        server
            .account_scalar::<i64>("SELECT COUNT(*) FROM sessions")
            .await,
        2
    );
    assert_eq!(
        server.scalar::<i64>("SELECT COUNT(*) FROM sessions").await,
        0
    );
    assert_eq!(server.scalar::<i64>("SELECT COUNT(*) FROM users").await, 0);
    assert!(matches!(
        server.state.begin_pair().await.unwrap(),
        PairTx::Two { .. }
    ));
}

#[tokio::test]
async fn an_extensions_database_is_the_one_of_its_scope() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    server.register("ada@example.com").await;
    for (scope, users) in [(Scope::Directory, 1), (Scope::Region, 0), (Scope::Both, 0)] {
        let db = server.state.ext_db(scope);
        assert_eq!(db.scope(), scope);
        let rows = db.fetch_all("SELECT id FROM users", &[]).await.unwrap();
        assert_eq!(rows.len(), users, "{scope:?}");
    }
}

#[tokio::test]
async fn a_server_lists_the_directorys_regions() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    assert_eq!(eu.state.settings.region, "eu-1");
    let regions = eu.state.regions().await.unwrap();
    let ids: Vec<_> = regions.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids, ["eu-1", "us-1"]);
    assert_eq!(regions[0].api_base, eu.base);
    assert_eq!(regions[1].api_base, us.base);
    assert!(regions.iter().all(|r| r.accepting));
    let one = TestServer::start().await;
    if one.state.directory.is_none() {
        assert!(one.state.regions().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn the_directory_cannot_be_the_regions_own_database() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    let mut settings = empty.settings(TEST_REGION);
    // The same database and schema, spelled another way.
    settings.directory_database_url = format!("{}&application_name=directory", empty.region.url);
    let said = refused(settings.clone()).await;
    assert!(said.contains("same database"), "{said}");
    for done in [
        admin::migrate(&settings, &oswx_server::ext::NoExtensions).await,
        admin::db_status(&settings, &oswx_server::ext::NoExtensions).await,
        admin::region_add(
            &settings,
            &oswx_server::ext::NoExtensions,
            TEST_REGION,
            None,
            "https://us.example.com",
            None,
        )
        .await,
    ] {
        let said = format!("{:#}", done.unwrap_err());
        assert!(said.contains("same database"), "{said}");
    }
    let none: Arc<dyn Extensions> = Arc::new(oswx_server::ext::NoExtensions);
    let said = admin::create_admin(&settings, &none, "ada@example.com", None, PASSWORD)
        .await
        .unwrap_err();
    assert!(format!("{said:#}").contains("same database"), "{said:#}");
    assert_eq!(tables(&empty.region.url).await, 0, "nothing was written");
}

#[tokio::test]
async fn a_region_that_was_not_added_does_not_start() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    for added in [None, Some("eu-1")] {
        if let Some(other) = added {
            empty.add_region(other).await;
        }
        let said = refused(empty.settings(TEST_REGION)).await;
        assert!(said.contains("region add us-1 --api-base"), "{said}");
        assert_eq!(tables(&empty.region.url).await, 0);
    }
}

#[tokio::test]
async fn a_regions_database_belongs_to_one_region() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    empty.add_region("us-1").await;
    empty.add_region("eu-1").await;
    let state = AppState::from_settings(empty.settings("us-1"))
        .await
        .unwrap();
    state.shutdown().await;
    let said = refused(empty.settings("eu-1")).await;
    assert!(said.contains("`us-1`'s"), "{said}");
    let said = admin::migrate(&empty.settings("eu-1"), &oswx_server::ext::NoExtensions)
        .await
        .unwrap_err();
    assert!(format!("{said:#}").contains("`us-1`'s"), "{said:#}");
    assert_eq!(
        query(
            &empty.region.url,
            "SELECT COUNT(*) FROM directory_cursor WHERE region = 'us-1'"
        )
        .await,
        1
    );
    assert_eq!(
        query(&empty.region.url, "SELECT COUNT(*) FROM directory_cursor").await,
        1
    );
}

#[tokio::test]
async fn of_two_regions_that_start_at_once_on_one_database_one_is_refused() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    empty.add_region("us-1").await;
    empty.add_region("eu-1").await;
    for _ in 0..5 {
        let none = oswx_server::ext::NoExtensions;
        let (us_settings, eu_settings) = (empty.settings("us-1"), empty.settings("eu-1"));
        let (us, eu) = tokio::join!(
            open_server(&us_settings, &none),
            open_server(&eu_settings, &none)
        );
        assert!(us.is_ok() != eu.is_ok(), "{us:?} {eu:?}");
        assert_eq!(
            query(&empty.region.url, "SELECT COUNT(*) FROM directory_cursor").await,
            1
        );
        use sqlx::Connection as _;
        let mut conn = sqlx::PgConnection::connect(&empty.region.url)
            .await
            .unwrap();
        sqlx::query("DELETE FROM directory_cursor")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }
}

#[tokio::test]
async fn each_database_is_only_what_the_settings_call_it() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    empty.add_region("us-1").await;
    let state = AppState::from_settings(empty.settings("us-1"))
        .await
        .unwrap();
    state.shutdown().await;
    let (region_tables, directory_tables) = (
        tables(&empty.region.url).await,
        tables(&empty.directory.url).await,
    );
    let other = Empty::new().await;
    // Each as the other.
    let mut swapped = empty.settings("us-1");
    std::mem::swap(
        &mut swapped.database_url,
        &mut swapped.directory_database_url,
    );
    let said = refused(swapped).await;
    assert!(said.contains("not a directory"), "{said}");
    // Another region's database named as the directory.
    let mut settings = other.settings("us-1");
    settings.directory_database_url = empty.region.url.clone();
    let said = refused(settings).await;
    assert!(said.contains("not a directory"), "{said}");
    // A directory named as a region's database.
    let mut settings = other.settings("us-1");
    settings.database_url = empty.directory.url.clone();
    let said = refused(settings).await;
    assert!(said.contains("names a directory"), "{said}");
    assert_eq!(tables(&empty.region.url).await, region_tables);
    assert_eq!(tables(&empty.directory.url).await, directory_tables);
    assert_eq!(tables(&other.region.url).await, 0);
    assert_eq!(tables(&other.directory.url).await, 0);
}

#[tokio::test]
async fn ready_without_the_directory_is_ready() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split_custom(|_| {}, |s| s.ready_cache = Duration::ZERO).await;
    assert_eq!(
        server.get("/api/ready", None).await,
        (StatusCode::OK, json!({"ok": true, "directory": true}))
    );
    server.state.directory.as_ref().unwrap().db().close().await;
    assert_eq!(
        server.get("/api/ready", None).await,
        (StatusCode::OK, json!({"ok": true, "directory": false}))
    );
}

/// An extension that wants events.
struct Audited;

impl Extensions for Audited {}

#[tokio::test]
async fn an_account_event_is_written_in_the_directory_for_this_region() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split_ext(Arc::new(Audited), |_| {}).await;
    server.register("ada@example.com").await;
    let registered = format!(
        "kind = 'audit' AND region = '{TEST_REGION}' \
         AND payload LIKE '%\"type\":\"registered\"%'"
    );
    assert_eq!(count(&server, "directory_events", &registered).await, 1);
    let settings = (*server.state.settings).clone();
    let ext: Arc<dyn Extensions> = Arc::new(Audited);
    admin::create_admin(&settings, &ext, "bob@example.com", None, PASSWORD)
        .await
        .unwrap();
    let granted = format!(
        "kind = 'audit' AND region = '{TEST_REGION}' \
         AND payload LIKE '%server_admin_granted%'"
    );
    assert_eq!(count(&server, "directory_events", &granted).await, 1);
    server.drained().await;
}

/// A region's database written by a newer server is refused before the directory is upgraded.
#[tokio::test]
async fn a_newer_region_is_refused_before_the_directory_is_upgraded() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    empty.add_region("us-1").await;
    let settings = empty.settings("us-1");
    admin::migrate(&settings, &oswx_server::ext::NoExtensions)
        .await
        .unwrap();
    use sqlx::Connection as _;
    let mut conn = sqlx::PgConnection::connect(&empty.region.url)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (9999, 'newer', TRUE, decode('00', 'hex'), 0)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    // The directory as an older server left it: without the record of its last migration.
    let mut conn = sqlx::PgConnection::connect(&empty.directory.url)
        .await
        .unwrap();
    sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 5")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let said = refused(settings).await;
    assert!(said.contains("newer version"), "{said}");
    assert_eq!(
        query(
            &empty.directory.url,
            "SELECT COUNT(*) FROM _sqlx_migrations WHERE version = 5"
        )
        .await,
        0
    );
}

// ------------------------------------------------------------------ halves told apart

fn none() -> Arc<dyn Extensions> {
    Arc::new(oswx_server::ext::NoExtensions)
}

async fn exec(url: &str, sql: &'static str) {
    use sqlx::Connection as _;
    let mut conn = sqlx::PgConnection::connect(url).await.unwrap();
    sqlx::raw_sql(sql).execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();
}

async fn text(url: &str, sql: String) -> String {
    use sqlx::Connection as _;
    let mut conn = sqlx::PgConnection::connect(url).await.unwrap();
    let got = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    got
}

/// What a command could have written to the database at `url`: its tables, the migrations it
/// records and the rows of accounts, regions and cursors.
async fn state(url: &str) -> String {
    let mut said = format!("tables {}", tables(url).await);
    for (table, column) in [
        ("_sqlx_migrations", "version"),
        ("extension_migrations", "version"),
        ("users", "email"),
        ("sessions", "token_hash"),
        ("oauth_identities", "subject"),
        ("orgs", "id"),
        ("regions", "id"),
        ("directory_cursor", "region"),
    ] {
        let there = format!("SELECT COALESCE(to_regclass('{table}')::text, '')");
        if text(url, there).await.is_empty() {
            continue;
        }
        let rows = format!(
            "SELECT COALESCE(string_agg({column}::text, ',' ORDER BY {column}), '') FROM {table}"
        );
        said.push_str(&format!("; {table}: {}", text(url, rows).await));
    }
    said
}

impl Empty {
    async fn migrate_both(&self) {
        admin::migrate_scope(
            &self.settings(TEST_REGION),
            none().as_ref(),
            Some(admin::MigrateScope::All),
        )
        .await
        .unwrap();
    }

    async fn states(&self) -> [String; 2] {
        [
            state(&self.directory.url).await,
            state(&self.region.url).await,
        ]
    }

    /// The settings of a one-database server on `url`.
    fn one(&self, url: &str) -> Settings {
        Settings {
            database_url: url.to_owned(),
            directory_database_url: String::new(),
            directory_secret: String::new(),
            region: String::new(),
            ..self.settings(TEST_REGION)
        }
    }
}

/// What a start, `migrate` and each account command answer: every one must be refused.
async fn all_refused(settings: &Settings, scopes: &[Option<admin::MigrateScope>]) -> Vec<String> {
    let ext = none();
    let email = "ada@example.com";
    let mut said = vec![refused(settings.clone()).await];
    let mut done = vec![
        admin::create_admin(settings, &ext, email, None, PASSWORD).await,
        admin::reset_password(settings, &ext, email, PASSWORD).await,
        admin::disable_account(settings, &ext, email).await,
        admin::enable_account(settings, &ext, email).await,
    ];
    for scope in scopes {
        done.push(admin::migrate_scope(settings, ext.as_ref(), *scope).await);
    }
    for done in done {
        said.push(format!("{:#}", done.expect_err("refused")));
    }
    for said in &said {
        assert!(!said.contains("postgres://"), "{said}");
    }
    said
}

#[tokio::test]
async fn swapped_urls_are_refused_before_a_region_was_added() {
    if !on_postgres() {
        return;
    }
    use admin::MigrateScope::{All, Directory, Region};
    let empty = Empty::new().await;
    empty.migrate_both().await;
    let before = empty.states().await;
    let mut swapped = empty.settings(TEST_REGION);
    std::mem::swap(
        &mut swapped.database_url,
        &mut swapped.directory_database_url,
    );
    let mut said = all_refused(&swapped, &[None, Some(Directory), Some(Region), Some(All)]).await;
    let added = admin::region_add(
        &swapped,
        none().as_ref(),
        TEST_REGION,
        None,
        "https://us.example.com",
        None,
    )
    .await;
    said.push(format!("{:#}", added.expect_err("refused")));
    for said in said {
        assert!(said.contains("not a "), "{said}");
    }
    assert_eq!(empty.states().await, before, "nothing was written");
}

/// With the split settings left out, a half is not taken for a whole database.
async fn a_half_is_refused_as_one_database(empty: &Empty, url: &str, what: &str) {
    let settings = empty.one(url);
    let before = state(url).await;
    for said in all_refused(&settings, &[None, Some(admin::MigrateScope::All)]).await {
        assert!(said.contains(what), "{said}");
        for setting in [
            "OSWX_COLLAB_DIRECTORY_DATABASE_URL",
            "OSWX_COLLAB_REGION",
            "OSWX_COLLAB_DIRECTORY_SECRET",
        ] {
            assert!(said.contains(setting), "{said}");
        }
    }
    let status = admin::db_status(&settings, none().as_ref()).await.unwrap();
    assert!(status.contains(what), "{status}");
    assert_eq!(state(url).await, before, "nothing was written");
}

const A_DIRECTORY: &str = "a split server's directory";
const A_REGION: &str = "a split server's region";

#[tokio::test]
async fn a_half_by_its_migrations_is_not_opened_as_one_database() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    empty.migrate_both().await;
    a_half_is_refused_as_one_database(&empty, &empty.directory.url, A_DIRECTORY).await;
    a_half_is_refused_as_one_database(&empty, &empty.region.url, A_REGION).await;
}

#[tokio::test]
async fn a_half_by_its_rows_is_not_opened_as_one_database() {
    if !on_postgres() {
        return;
    }
    // Two whole databases that a split server then uses: they have every migration.
    let empty = Empty::new().await;
    for url in [&empty.directory.url, &empty.region.url] {
        admin::migrate(&empty.one(url), none().as_ref())
            .await
            .unwrap();
    }
    empty.add_region(TEST_REGION).await;
    open_server(&empty.settings(TEST_REGION), none().as_ref())
        .await
        .unwrap();
    a_half_is_refused_as_one_database(&empty, &empty.directory.url, A_DIRECTORY).await;
    a_half_is_refused_as_one_database(&empty, &empty.region.url, A_REGION).await;
}

/// What only an account of a server with one database leaves: a password, a session, a sign-in
/// identity.
const OWN_ACCOUNTS: [&str; 3] = [
    "INSERT INTO users (id, email, name, password_hash, created_at) \
     VALUES ('u1', 'ada@example.com', 'Ada', 'hash', 0)",
    "INSERT INTO users (id, email, name, created_at) VALUES ('u1', 'ada@example.com', 'Ada', 0); \
     INSERT INTO sessions (token_hash, user_id, created_at, expires_at) VALUES ('t', 'u1', 0, 1)",
    "INSERT INTO users (id, email, name, created_at) VALUES ('u1', 'ada@example.com', 'Ada', 0); \
     INSERT INTO oauth_identities (provider, subject, user_id) VALUES ('github', '1', 'u1')",
];
/// The row the migration [`WITHOUT_0009`] takes out adds to a table it keeps.
const ITS_LOCK: &str = "DELETE FROM server_locks WHERE name = 'directory_events'";
const AN_ORG: &str = "INSERT INTO orgs (id, name, created_at) VALUES ('o1', 'Robotics', 0)";

/// Every way of opening `settings` is refused for the database `setting` names, and neither
/// database is written.
async fn refused_as_a_one_database(empty: &Empty, settings: &Settings, setting: &str) {
    use admin::MigrateScope::{All, Directory, Region};
    let before = empty.states().await;
    let mut said = all_refused(settings, &[None, Some(Directory), Some(Region), Some(All)]).await;
    let Err(e) = open_server(settings, none().as_ref()).await else {
        panic!("the server started")
    };
    said.push(format!("{e:#}"));
    for said in said {
        assert!(said.contains(setting), "{said}");
        assert!(
            said.contains("belongs to a server with one database"),
            "{said}"
        );
        assert!(said.contains("nothing was written"), "{said}");
        assert!(!said.contains("ada@"), "{said}");
    }
    assert_eq!(empty.states().await, before, "nothing was written");
}

#[tokio::test]
async fn a_one_database_servers_database_is_not_taken_for_a_region() {
    if !on_postgres() {
        return;
    }
    for rows in OWN_ACCOUNTS {
        let empty = Empty::new().await;
        empty.add_region(TEST_REGION).await;
        let one = empty.one(&empty.region.url);
        admin::migrate(&one, none().as_ref()).await.unwrap();
        // As an earlier server left it: a split start would have something to apply.
        exec(&empty.region.url, WITHOUT_0010).await;
        exec(&empty.region.url, WITHOUT_0009).await;
        exec(&empty.region.url, ITS_LOCK).await;
        exec(&empty.region.url, rows).await;
        let settings = empty.settings(TEST_REGION);
        refused_as_a_one_database(&empty, &settings, "OSWX_COLLAB_DATABASE_URL").await;
        // It is still a whole database.
        admin::migrate(&one, none().as_ref()).await.unwrap();
    }
}

#[tokio::test]
async fn a_one_database_servers_database_is_not_taken_for_a_directory() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    let one = empty.one(&empty.directory.url);
    admin::migrate(&one, none().as_ref()).await.unwrap();
    exec(&empty.directory.url, WITHOUT_0010).await;
    exec(&empty.directory.url, WITHOUT_0009).await;
    exec(&empty.directory.url, ITS_LOCK).await;
    exec(&empty.directory.url, AN_ORG).await;
    let settings = empty.settings(TEST_REGION);
    let setting = "OSWX_COLLAB_DIRECTORY_DATABASE_URL";
    refused_as_a_one_database(&empty, &settings, setting).await;
    let added = admin::region_add(
        &settings,
        none().as_ref(),
        TEST_REGION,
        None,
        "https://us.example.com",
        None,
    )
    .await;
    let said = format!("{:#}", added.expect_err("refused"));
    assert!(
        said.contains("belongs to a server with one database"),
        "{said}"
    );
    admin::migrate(&one, none().as_ref()).await.unwrap();
}

/// A region's copies of members (live, disabled and emptied) are not accounts of its own, and a
/// directory's accounts are no organisations: both still open.
#[tokio::test]
async fn a_region_with_copies_and_a_directory_with_accounts_still_open() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|s| s.open_registration = true).await;
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let mut ids = Vec::new();
    let mut tokens = Vec::new();
    for email in ["bob@example.com", "cam@example.com"] {
        let (token, id) = server.register(email).await;
        let link = invite(&server, &ada, &org, "member").await;
        assert_eq!(accept(&server, &token, &link).await.0, StatusCode::OK);
        ids.push(id);
        tokens.push(token);
    }
    let settings = (*server.state.settings).clone();
    admin::disable_account(&settings, &server.state.ext, "bob@example.com")
        .await
        .unwrap();
    let (status, body) = server
        .call(
            reqwest::Method::DELETE,
            "/api/me",
            Some(&tokens[1]),
            Some(json!({ "current_password": PASSWORD })),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    server.drained().await;
    for filter in [
        format!("id = '{}' AND disabled", ids[0]),
        format!("id = '{}' AND deleted_at IS NOT NULL", ids[1]),
        "password_hash IS NULL AND deleted_at IS NULL AND NOT disabled".to_owned(),
    ] {
        let rows: i64 = server
            .scalar(&format!("SELECT COUNT(*) FROM users WHERE {filter}"))
            .await;
        assert_eq!(rows, 1, "{filter}");
    }
    admin::migrate_scope(&settings, none().as_ref(), Some(admin::MigrateScope::All))
        .await
        .unwrap();
    let server = server.restart().await;
    assert_eq!(server.get("/api/me", Some(&ada)).await.0, StatusCode::OK);
}

/// Takes the directory's last migration out of a database again.
const WITHOUT_0009: &str = "DROP TABLE directory_events, account_regions, account_orgs, \
     org_directory, region_cursors, regions CASCADE; \
     DELETE FROM _sqlx_migrations WHERE version = 9";

#[tokio::test]
async fn a_whole_database_stopped_between_two_migrations_still_upgrades() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    let settings = empty.one(&empty.region.url);
    admin::migrate(&settings, none().as_ref()).await.unwrap();
    exec(
        &empty.region.url,
        "DROP TABLE directory_cursor; DELETE FROM _sqlx_migrations WHERE version = 10",
    )
    .await;
    assert_eq!(
        admin::migrate(&settings, none().as_ref()).await.unwrap(),
        "schema 9 -> 10"
    );
    AppState::from_settings(settings).await.unwrap();
}

/// An extension with one step, for the directory.
struct Planned;

impl Extensions for Planned {
    fn migrations(&self, _dialect: oswx_server::ext::Dialect) -> Vec<oswx_server::ext::Migration> {
        vec![oswx_server::ext::Migration {
            id: "plans",
            scope: Scope::Directory,
            sql: "CREATE TABLE ext_plans (id BIGINT)",
        }]
    }
}

/// A region the server cannot use is refused while the directory, which other regions share,
/// is as it was: by a start and by `migrate --scope all`.
async fn refused_with_the_directory_untouched(spoil: &'static str, fresh: bool, why: &str) {
    let empty = Empty::new().await;
    if !fresh {
        empty.migrate_both().await;
    }
    empty.add_region(TEST_REGION).await;
    exec(&empty.region.url, spoil).await;
    let settings = empty.settings(TEST_REGION);

    // A start: the directory lacks the extension's step.
    let before = empty.states().await;
    let Err(e) = open_server(&settings, &Planned).await else {
        panic!("the server started")
    };
    assert!(format!("{e:#}").contains(why), "{e:#}");
    assert_eq!(empty.states().await, before, "a start wrote something");

    // `migrate --scope all`: the directory is a migration behind as well.
    exec(&empty.directory.url, WITHOUT_0009).await;
    let before = empty.states().await;
    let e = admin::migrate_scope(&settings, &Planned, Some(admin::MigrateScope::All))
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains(why), "{e:#}");
    assert_eq!(empty.states().await, before, "migrate wrote something");
}

#[tokio::test]
async fn another_applications_region_is_refused_before_the_directory_is_upgraded() {
    if !on_postgres() {
        return;
    }
    refused_with_the_directory_untouched(
        "CREATE TABLE theirs (id BIGINT)",
        true,
        "was not written by this server",
    )
    .await;
}

#[tokio::test]
async fn a_changed_region_is_refused_before_the_directory_is_upgraded() {
    if !on_postgres() {
        return;
    }
    refused_with_the_directory_untouched(
        "UPDATE _sqlx_migrations SET checksum = decode('00', 'hex') WHERE version = 1",
        false,
        "has changed since it was applied",
    )
    .await;
}

#[tokio::test]
async fn an_old_directory_is_to_be_migrated_by_its_scope() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    empty.migrate_both().await;
    empty.add_region(TEST_REGION).await;
    let mut settings = empty.settings(TEST_REGION);
    settings.auto_migrate = false;
    let mut said = Vec::new();
    // (An extension's step the directory lacks, then a migration of the server's own.)
    let e = open_server(&settings, &Planned).await.unwrap_err();
    said.push(format!("{e:#}"));
    exec(&empty.directory.url, WITHOUT_0009).await;
    let ext = none();
    let e = admin::create_admin(&settings, &ext, "ada@example.com", None, PASSWORD)
        .await
        .unwrap_err();
    said.push(format!("{e:#}"));
    let said_old = said[1].clone();
    for said in said {
        assert!(said.contains("migrate --scope directory"), "{said}");
    }
    // The version is a number, not the program's way of writing one that may be missing.
    assert!(
        said_old
            .starts_with("the directory's schema is at version 5, this server needs version 9;"),
        "{said_old}"
    );
}

/// The end check of a split server's half fails a test when it cannot be made.
#[tokio::test]
async fn the_end_check_of_a_half_fails_when_it_cannot_finish() {
    if !on_postgres() {
        return;
    }
    let mut half = PgSchema::create().await;
    half.empty_at_the_end = &["no_such_table"];
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(half)));
    let said = dropped.expect_err("the check passed");
    let said = said.downcast_ref::<String>().unwrap();
    assert!(said.contains("no_such_table"), "{said}");
}

/// Passes connections on to `to`; while `stalled`, holds back every byte, the connections open.
async fn stalling_proxy(to: String, stalled: Arc<AtomicBool>) -> u16 {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((near, _)) = listener.accept().await {
            let far = tokio::net::TcpStream::connect(&to).await.unwrap();
            let (near_in, near_out) = near.into_split();
            let (far_in, far_out) = far.into_split();
            for (mut from, mut into) in [(near_in, far_out), (far_in, near_out)] {
                let stalled = stalled.clone();
                tokio::spawn(async move {
                    let mut bytes = [0; 4096];
                    while let Ok(n @ 1..) = from.read(&mut bytes).await {
                        while stalled.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        if into.write_all(&bytes[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        }
    });
    port
}

#[tokio::test]
async fn ready_answers_while_the_directory_hangs() {
    if !on_postgres() {
        return;
    }
    let database = url::Url::parse(&PgSchema::create().await.url).unwrap();
    let to = format!(
        "{}:{}",
        database.host_str().unwrap(),
        database.port().unwrap_or(5432)
    );
    let stalled = Arc::new(AtomicBool::new(false));
    let port = stalling_proxy(to, stalled.clone()).await;
    let server = TestServer::start_split_custom(
        |s| {
            let mut url = url::Url::parse(&s.directory_database_url).unwrap();
            url.set_host(Some("127.0.0.1")).unwrap();
            url.set_port(Some(port)).unwrap();
            s.directory_database_url = url.into();
        },
        |s| s.ready_cache = Duration::ZERO,
    )
    .await;
    assert_eq!(
        server.get("/api/ready", None).await,
        (StatusCode::OK, json!({"ok": true, "directory": true}))
    );
    stalled.store(true, Ordering::SeqCst);
    let answered = tokio::time::timeout(Duration::from_secs(10), server.get("/api/ready", None))
        .await
        .expect("no answer while the directory hangs");
    stalled.store(false, Ordering::SeqCst);
    assert_eq!(
        answered,
        (StatusCode::OK, json!({"ok": true, "directory": false}))
    );
}

#[tokio::test]
async fn a_missing_migration_of_both_halves_does_not_make_a_half() {
    if !on_postgres() {
        return;
    }
    // Another application's sqlx database, and a record with a step of `both` halves missing:
    // neither half ever lacks such a step.
    for spoil in [
        "CREATE TABLE _sqlx_migrations (version BIGINT PRIMARY KEY, description TEXT NOT NULL, \
         installed_on TIMESTAMPTZ NOT NULL DEFAULT now(), success BOOLEAN NOT NULL, \
         checksum BYTEA NOT NULL, execution_time BIGINT NOT NULL); \
         INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
         VALUES (20240101, 'theirs', TRUE, decode('00', 'hex'), 0)",
        "DELETE FROM _sqlx_migrations WHERE version IN (5, 9)",
    ] {
        let empty = Empty::new().await;
        let settings = empty.one(&empty.region.url);
        if spoil.starts_with("DELETE") {
            admin::migrate(&settings, none().as_ref()).await.unwrap();
        }
        exec(&empty.region.url, spoil).await;
        // (Another application's database has not even the tables to report on.)
        let status = match admin::db_status(&settings, none().as_ref()).await {
            Ok(status) => status,
            Err(e) => format!("{e:#}"),
        };
        assert!(!status.contains("split server"), "{status}");
        let said = refused(settings).await;
        assert!(!said.contains("split server"), "{said}");
    }
}

/// [`Planned`] after its step was edited.
struct Replanned;

impl Extensions for Replanned {
    fn migrations(&self, _dialect: oswx_server::ext::Dialect) -> Vec<oswx_server::ext::Migration> {
        vec![oswx_server::ext::Migration {
            id: "plans",
            scope: Scope::Directory,
            sql: "CREATE TABLE ext_plans (id BIGINT, name TEXT)",
        }]
    }
}

/// An upgrade is refused for everything a check would refuse, before it writes anything.
#[tokio::test]
async fn an_upgrade_that_would_be_refused_writes_nothing() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    let settings = empty.one(&empty.region.url);
    admin::migrate(&settings, &Planned).await.unwrap();
    exec(&empty.region.url, WITHOUT_0010).await;
    let before = state(&empty.region.url).await;
    let e = open_server(&settings, &Replanned).await.unwrap_err();
    assert!(format!("{e:#}").contains("has changed"), "{e:#}");
    assert_eq!(state(&empty.region.url).await, before, "a start wrote");
}

/// Takes the region's cursor table out of a database again.
const WITHOUT_0010: &str =
    "DROP TABLE directory_cursor; DELETE FROM _sqlx_migrations WHERE version = 10";

#[tokio::test]
async fn a_database_that_is_behind_is_told_its_version_as_a_number() {
    if !on_postgres() {
        return;
    }
    let empty = Empty::new().await;
    let mut settings = empty.one(&empty.region.url);
    admin::migrate(&settings, none().as_ref()).await.unwrap();
    exec(&empty.region.url, WITHOUT_0010).await;
    settings.auto_migrate = false;
    let said = refused(settings).await;
    assert!(
        said.contains("schema is at version 9, this server needs version 10;"),
        "{said}"
    );
}

// ------------------------------------------------------------------ the index, creating, joining

/// A start time for manual clocks.
const T0: f64 = 1_800_000_000.0;

async fn create_org(server: &TestServer, token: &str, name: &str) -> String {
    let (status, body) = server
        .post("/api/orgs", Some(token), json!({"name": name}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

/// An invite of `org` for anyone who has the link.
async fn invite(server: &TestServer, token: &str, org: &str, role: &str) -> String {
    let (status, body) = server
        .post(
            &format!("/api/orgs/{org}/invites"),
            Some(token),
            json!({ "role": role }),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["token"].as_str().unwrap().to_owned()
}

async fn accept(server: &TestServer, token: &str, invite: &str) -> (StatusCode, Value) {
    server
        .post(
            "/api/invites/accept",
            Some(token),
            json!({ "token": invite }),
        )
        .await
}

async fn lease(server: &TestServer, job: &str) -> JobLease {
    let state = &server.state;
    jobs::claim(
        state.store.as_ref(),
        job,
        &state.node_id,
        state.cluster.timing().clock.now(),
        state.cluster.timing().dead_after,
    )
    .await
    .unwrap()
    .expect("this node holds the job")
}

async fn drain(server: &TestServer) -> anyhow::Result<u64> {
    index::drain_index(&server.state, &lease(server, "outbox.index").await).await
}

/// Makes the region's commit fail for every transaction that writes a row into `table`.
async fn break_commits(server: &TestServer, table: &str) {
    server
        .sql(
            "CREATE OR REPLACE FUNCTION refuse_it() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$",
        )
        .await;
    server
        .sql(&format!(
            "CREATE CONSTRAINT TRIGGER refuse_it AFTER INSERT ON {table} DEFERRABLE INITIALLY \
             DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_it()"
        ))
        .await;
}

async fn mend_commits(server: &TestServer, table: &str) {
    server
        .sql(&format!("DROP TRIGGER refuse_it ON {table}"))
        .await;
}

async fn count(server: &TestServer, table: &str, filter: &str) -> i64 {
    server
        .account_scalar(&format!("SELECT COUNT(*) FROM {table} WHERE {filter}"))
        .await
}

/// The role the index gives `user` in `org`, `""` for none.
async fn indexed_role(server: &TestServer, org: &str, user: &str) -> String {
    server
        .account_scalar(&format!(
            "SELECT COALESCE(MAX(role), '') FROM account_orgs \
             WHERE org_id = '{org}' AND user_id = '{user}'"
        ))
        .await
}

#[tokio::test]
async fn a_half_created_organisation_is_removed() {
    if !on_postgres() {
        return;
    }
    let clock = Clock::manual(T0);
    let server = {
        let clock = clock.clone();
        TestServer::start_split_custom(|_| {}, |s| s.clock = clock).await
    };
    let (ada, _) = server.register("ada@example.com").await;
    let made = |name: &'static str| {
        let (server, ada) = (&server, ada.clone());
        async move {
            server
                .post("/api/orgs", Some(&ada), json!({ "name": name }))
                .await
                .0
        }
    };
    // The directory's commit succeeds, the region's does not.
    break_commits(&server, "orgs").await;
    assert_eq!(made("Lost").await, StatusCode::INTERNAL_SERVER_ERROR);
    mend_commits(&server, "orgs").await;
    assert_eq!(
        count(&server, "org_directory", "state = 'creating'").await,
        1
    );
    assert_eq!(count(&server, "account_orgs", "TRUE").await, 1);
    // It is not listed.
    assert_eq!(server.get("/api/orgs", Some(&ada)).await.1, json!([]));
    // One whose organisation exists, but which was never marked so.
    server.hold_outbox().await;
    let kept = create_org(&server, &ada, "Kept").await;
    server
        .account_sql(&format!(
            "UPDATE org_directory SET state = 'creating' WHERE org_id = '{kept}'"
        ))
        .await;
    clock.advance(2.0);
    break_commits(&server, "orgs").await;
    assert_eq!(made("Young").await, StatusCode::INTERNAL_SERVER_ERROR);
    mend_commits(&server, "orgs").await;
    // The first is 601 s old, the last 599 s.
    clock.advance(599.0);
    let lease = lease(&server, "directory.reconcile").await;
    reconcile::reconcile(&server.state, &lease).await.unwrap();
    assert_eq!(count(&server, "org_directory", "name = 'Lost'").await, 0);
    assert_eq!(
        count(
            &server,
            "org_directory",
            "name = 'Young' AND state = 'creating'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &server,
            "org_directory",
            "name = 'Kept' AND state = 'active'"
        )
        .await,
        1
    );
    assert_eq!(count(&server, "account_orgs", "TRUE").await, 2);
    // Again changes nothing; later the young one goes too.
    reconcile::reconcile(&server.state, &lease).await.unwrap();
    assert_eq!(count(&server, "org_directory", "TRUE").await, 2);
    clock.advance(2.0);
    reconcile::reconcile(&server.state, &lease).await.unwrap();
    assert_eq!(count(&server, "org_directory", "TRUE").await, 1);
    assert_eq!(count(&server, "account_orgs", "TRUE").await, 1);
}

#[tokio::test]
async fn a_new_organisation_is_listed_at_once() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    server.hold_outbox().await;
    let org = create_org(&server, &ada, "Robotics").await;
    let listed = json!([{"id": org, "name": "Robotics", "role": "owner", "members": 1,
        "region": "us-1", "api_base": server.base}]);
    assert_eq!(server.get("/api/orgs", Some(&ada)).await.1, listed);
    assert_eq!(server.get("/api/me", Some(&ada)).await.1["orgs"], listed);
    assert_eq!(
        server.get("/api/server", None).await.1["regions"],
        json!([{"id": "us-1", "name": "us-1", "api_base": server.base, "accepting": true}])
    );
}

#[tokio::test]
async fn organisations_of_every_region_are_listed() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, ada_id) = us.register("ada@example.com").await;
    let west = create_org(&us, &ada, "West").await;
    let east = create_org(&eu, &ada, "East").await;
    let listed = us.get("/api/orgs", Some(&ada)).await.1;
    assert_eq!(
        listed,
        json!([
            {"id": east, "name": "East", "role": "owner", "members": 1,
             "region": "eu-1", "api_base": eu.base},
            {"id": west, "name": "West", "role": "owner", "members": 1,
             "region": "us-1", "api_base": us.base},
        ])
    );
    assert_eq!(eu.get("/api/orgs", Some(&ada)).await.1, listed);
    // Another region's organisation is as the index has it: a change to it shows here once the
    // job has applied it, and at once where it was made.
    let token = invite(&us, &ada, &west, "member").await;
    let body = json!({"email": "bob@example.com", "password": PASSWORD, "name": "Bob",
                      "invite": token});
    let (status, bob) = us.post("/api/auth/register", None, body).await;
    assert_eq!(status, StatusCode::CREATED, "{bob}");
    let bob = bob["token"].as_str().unwrap().to_owned();
    us.drained().await;
    let token = invite(&eu, &ada, &east, "member").await;
    eu.hold_outbox().await;
    accept(&eu, &bob, &token).await;
    let names = |listed: Value| -> Vec<String> {
        let listed = listed.as_array().unwrap().iter();
        listed.map(|o| o["name"].as_str().unwrap().into()).collect()
    };
    assert_eq!(
        names(eu.get("/api/orgs", Some(&bob)).await.1),
        ["East", "West"]
    );
    assert_eq!(names(us.get("/api/orgs", Some(&bob)).await.1), ["West"]);
    eu.release_outbox();
    eu.drained().await;
    assert_eq!(
        names(us.get("/api/orgs", Some(&bob)).await.1),
        ["East", "West"]
    );
    assert_eq!(
        us.get("/api/me", Some(&bob)).await.1["orgs"][0]["region"],
        "eu-1"
    );
    assert_eq!(
        eu.scalar::<i64>(&format!("SELECT COUNT(*) FROM users WHERE id = '{ada_id}'"))
            .await,
        1
    );
    // A row from before the split names no region: it is listed, and left alone. The region that
    // has the organisation knows it is here.
    drained(&us).await;
    us.account_sql(&format!(
        "UPDATE org_directory SET region = NULL, state = 'creating' WHERE org_id = '{west}'"
    ))
    .await;
    reconcile::reconcile(&us.state, &lease(&us, "directory.reconcile").await)
        .await
        .unwrap();
    us.account_sql("UPDATE org_directory SET state = 'active'")
        .await;
    let listed = us.get("/api/orgs", Some(&ada)).await.1;
    assert_eq!(listed[1]["id"], json!(west));
    assert_eq!(listed[1]["region"], "us-1");
    let listed = eu.get("/api/orgs", Some(&ada)).await.1;
    assert_eq!(listed[1]["id"], json!(west));
    assert_eq!(listed[1]["region"], Value::Null);
    assert_eq!(listed[1]["api_base"], Value::Null);
    // ... and what this region says of its own memberships counts over the index.
    us.sql(&format!("DELETE FROM org_members WHERE org_id = '{west}'"))
        .await;
    let listed = us.get("/api/orgs", Some(&ada)).await.1;
    assert_eq!(listed.as_array().unwrap().len(), 1, "{listed}");
}

async fn drained(server: &TestServer) {
    server.drained().await;
}

#[tokio::test]
async fn an_organisations_region_is_checked_before_anything_is_written() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, _) = us.register("ada@example.com").await;
    us.account_sql("UPDATE regions SET accepting = FALSE WHERE id = 'eu-1'")
        .await;
    for bad in [
        json!(1),
        json!(true),
        json!(["us-1"]),
        json!({"id": "us-1"}),
        json!("x".repeat(33)),
        json!("x".repeat(100_000)),
        json!("us-1\n"),
        json!("us\u{0}1"),
        json!(""),
        json!(" us-1"),
        json!("US-1"),
        json!("ap-1"),
        json!("us-1' OR '1'='1"),
    ] {
        let (status, body) = us
            .post(
                "/api/orgs",
                Some(&ada),
                json!({"name": "No", "region": bad}),
            )
            .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad} {body}");
    }
    let (status, body) = us
        .post(
            "/api/orgs",
            Some(&ada),
            json!({"name": "No", "region": "eu-1"}),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(count(&us, "org_directory", "TRUE").await, 0);
    assert_eq!(count(&us, "account_orgs", "TRUE").await, 0);
    assert_eq!(us.scalar::<i64>("SELECT COUNT(*) FROM orgs").await, 0);
    // (Nobody signed in learns anything.)
    let (status, _) = us
        .post("/api/orgs", None, json!({"name": "No", "region": "eu-1"}))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // Named, or left out: this region.
    for region in [json!("us-1"), Value::Null] {
        let (status, body) = us
            .post(
                "/api/orgs",
                Some(&ada),
                json!({"name": "Yes", "region": region}),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }
    // Another region's, when it takes new ones: go there. (A node reads the list again after a
    // minute; this one has not read it since the change only if it is another.)
    us.account_sql("UPDATE regions SET accepting = TRUE").await;
    let (status, body) = eu
        .post(
            "/api/orgs",
            Some(&ada),
            json!({"name": "No", "region": "us-1"}),
        )
        .await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    assert_eq!(body["detail"]["code"], "wrong_region");
    assert_eq!(body["detail"]["api_base"], json!(us.base));
    assert_eq!(count(&us, "org_directory", "TRUE").await, 2);
}

#[tokio::test]
async fn the_index_survives_a_crash_and_a_repeat() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let joining = invite(&server, &ada, &org, "member").await;
    let (_, bob) = server
        .register_invited("bob@example.com", None, &joining)
        .await;
    server.drained().await;
    assert_eq!(indexed_role(&server, &org, &bob).await, "member");
    server.hold_outbox().await;
    let path = format!("/api/orgs/{org}/members/{bob}");
    for role in ["owner", "member", "admin"] {
        let (status, _) = server
            .patch(&path, Some(&ada), json!({ "role": role }))
            .await;
        assert_eq!(status, StatusCode::OK);
    }
    assert_eq!(indexed_role(&server, &org, &bob).await, "member");
    // The directory takes the rows, and the node is gone before it could delete them.
    server
        .sql(
            "CREATE FUNCTION refuse_delete() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'crashed'; END $$",
        )
        .await;
    server
        .sql(
            "CREATE TRIGGER refuse_delete BEFORE DELETE ON event_outbox FOR EACH ROW \
             EXECUTE FUNCTION refuse_delete()",
        )
        .await;
    drain(&server).await.unwrap_err();
    assert_eq!(indexed_role(&server, &org, &bob).await, "admin");
    server
        .sql("DROP TRIGGER refuse_delete ON event_outbox")
        .await;
    assert_eq!(drain(&server).await.unwrap(), 3);
    assert_eq!(drain(&server).await.unwrap(), 0);
    assert_eq!(indexed_role(&server, &org, &bob).await, "admin");
}

#[tokio::test]
async fn the_index_follows_every_change_with_two_drains_at_once() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, ada_id) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let gone = create_org(&server, &ada, "Gone").await;
    let joining = invite(&server, &ada, &org, "member").await;
    let (_, bob) = server
        .register_invited("bob@example.com", None, &joining)
        .await;
    server.drained().await;
    server.hold_outbox().await;
    let member = format!("/api/orgs/{org}/members/{bob}");
    server
        .patch(&member, Some(&ada), json!({"role": "admin"}))
        .await;
    assert_eq!(
        server.delete(&member, Some(&ada)).await.0,
        StatusCode::NO_CONTENT
    );
    server
        .patch(
            &format!("/api/orgs/{org}"),
            Some(&ada),
            json!({"name": "Rovers"}),
        )
        .await;
    server
        .patch(
            &format!("/api/orgs/{gone}"),
            Some(&ada),
            json!({"name": "Going"}),
        )
        .await;
    let (status, body) = server
        .call(
            reqwest::Method::DELETE,
            &format!("/api/orgs/{gone}"),
            Some(&ada),
            Some(json!({"current_password": PASSWORD, "confirm_name": "Going"})),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (one, two) = tokio::join!(drain(&server), drain(&server));
    one.unwrap();
    two.unwrap();
    assert_eq!(indexed_role(&server, &org, &bob).await, "");
    assert_eq!(indexed_role(&server, &org, &ada_id).await, "owner");
    assert_eq!(count(&server, "org_directory", "name = 'Rovers'").await, 1);
    assert_eq!(count(&server, "org_directory", "TRUE").await, 1);
    assert_eq!(count(&server, "account_orgs", "TRUE").await, 1);
}

#[tokio::test]
async fn two_joins_at_once_are_both_kept() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|s| s.open_registration = true).await;
    let (ada, _) = server.register("ada@example.com").await;
    let one = create_org(&server, &ada, "One").await;
    let two = create_org(&server, &ada, "Two").await;
    for round in 0..5 {
        // One account into two organisations, not copied into the region before.
        let (token, id) = server.register(&format!("p{round}@example.com")).await;
        let (to_one, to_two) = (
            invite(&server, &ada, &one, "member").await,
            invite(&server, &ada, &two, "member").await,
        );
        let (first, second) = tokio::join!(
            accept(&server, &token, &to_one),
            accept(&server, &token, &to_two)
        );
        assert_eq!(first.0, StatusCode::OK, "{}", first.1);
        assert_eq!(second.0, StatusCode::OK, "{}", second.1);
        server.drained().await;
        assert_eq!(indexed_role(&server, &one, &id).await, "member");
        assert_eq!(indexed_role(&server, &two, &id).await, "member");
        assert_eq!(
            count(&server, "account_regions", &format!("user_id = '{id}'")).await,
            1
        );
    }
}

#[tokio::test]
async fn a_copy_of_an_account_is_told_to_its_region() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, ada_id) = server.register("ada@example.com").await;
    server.hold_outbox().await;
    create_org(&server, &ada, "Robotics").await;
    let events = |kind: &str| {
        format!(
            "kind = '{kind}' AND region = 'us-1' AND payload = \
             '{{\"kind\":\"{kind}\",\"user\":\"{ada_id}\"}}'"
        )
    };
    drain(&server).await.unwrap();
    assert_eq!(
        count(&server, "directory_events", &events("user_changed")).await,
        1
    );
    // Deleted between the copy and the drain: the region is told to empty it.
    create_org(&server, &ada, "Again").await;
    server
        .account_sql(&format!(
            "UPDATE users SET deleted_at = 1 WHERE id = '{ada_id}'"
        ))
        .await;
    drain(&server).await.unwrap();
    assert_eq!(
        count(&server, "directory_events", &events("user_deleted")).await,
        1
    );
    assert_eq!(count(&server, "account_regions", "TRUE").await, 1);
}

#[tokio::test]
async fn a_freed_address_can_join_before_the_old_copy_is_emptied() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|s| s.open_registration = true).await;
    let (root, _) = server.register("root@example.com").await;
    let org = create_org(&server, &root, "Robotics").await;
    let empty_in_the_directory = |id: String| {
        let server = &server;
        async move {
            server
                .account_sql(&format!(
                    "UPDATE users SET email = 'deleted-{id}@deleted.invalid', deleted_at = 1 \
                     WHERE id = '{id}'"
                ))
                .await;
        }
    };
    let joining = invite(&server, &root, &org, "member").await;
    let (_, first) = server
        .register_invited("ada@example.com", None, &joining)
        .await;
    empty_in_the_directory(first.clone()).await;
    let (second_token, second) = server.register("ada@example.com").await;
    let joining = invite(&server, &root, &org, "member").await;
    let (status, body) = accept(&server, &second_token, &joining).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let address = |id: String| {
        let server = &server;
        async move {
            server
                .scalar::<String>(&format!("SELECT email FROM users WHERE id = '{id}'"))
                .await
        }
    };
    assert_eq!(
        address(first.clone()).await,
        format!("stale-{first}@deleted.invalid")
    );
    assert_eq!(address(second.clone()).await, "ada@example.com");
    // And again, joining as the account is made.
    empty_in_the_directory(second.clone()).await;
    let joining = invite(&server, &root, &org, "member").await;
    let (_, third) = server
        .register_invited("ada@example.com", None, &joining)
        .await;
    assert_eq!(
        address(second.clone()).await,
        format!("stale-{second}@deleted.invalid")
    );
    assert_eq!(address(third).await, "ada@example.com");
}

#[tokio::test]
async fn registering_with_an_invite_survives_a_lost_second_commit() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let joining = invite(&server, &ada, &org, "member").await;
    break_commits(&server, "org_members").await;
    let (status, body) = server
        .post(
            "/api/auth/register",
            None,
            json!({"email": "bob@example.com", "password": PASSWORD, "invite": joining}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["joined"], json!(false), "{body}");
    mend_commits(&server, "org_members").await;
    assert_eq!(
        server
            .scalar::<i64>("SELECT COUNT(*) FROM org_members")
            .await,
        1
    );
    let token = body["token"].as_str().unwrap();
    assert_eq!(server.get("/api/orgs", Some(token)).await.1, json!([]));
    server.login("bob@example.com", PASSWORD).await;
    let (status, body) = accept(&server, token, &joining).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // One that joins says nothing about it.
    let joining = invite(&server, &ada, &org, "member").await;
    let (status, body) = server
        .post(
            "/api/auth/register",
            None,
            json!({"email": "cy@example.com", "password": PASSWORD, "invite": joining}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body.get("joined"), None, "{body}");
}

#[tokio::test]
async fn a_deleted_account_cannot_be_made_owner() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let mut ids = Vec::new();
    for email in ["bob@example.com", "cy@example.com"] {
        let joining = invite(&server, &ada, &org, "admin").await;
        ids.push(server.register_invited(email, None, &joining).await.1);
    }
    let bob = &ids[0];
    server
        .account_sql(&format!(
            "UPDATE users SET deleted_at = 1 WHERE id = '{bob}'"
        ))
        .await;
    let path = |id: &str| format!("/api/orgs/{org}/members/{id}");
    let (status, body) = server
        .patch(&path(bob), Some(&ada), json!({"role": "owner"}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let role = format!("SELECT role FROM org_members WHERE user_id = '{bob}'");
    assert_eq!(server.scalar::<String>(&role).await, "admin");
    let (status, body) = server
        .patch(&path(&ids[1]), Some(&ada), json!({"role": "owner"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

// ------------------------------------------------------------------ joining against a deletion

/// A split server on a flaky store with an owner, an organisation, an invite to it and a second
/// account.
async fn joiner() -> (Arc<TestServer>, Arc<FlakyStore>, String, String, String) {
    let (server, flaky) = TestServer::start_split_flaky(|s| s.open_registration = true).await;
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let token = invite(&server, &ada, &org, "member").await;
    let (bob, bob_id) = server.register("bob@example.com").await;
    (Arc::new(server), flaky, token, bob, bob_id)
}

fn delete_me(server: &Arc<TestServer>, token: &str) -> tokio::task::JoinHandle<StatusCode> {
    let (server, token) = (server.clone(), token.to_owned());
    tokio::spawn(async move {
        server
            .call(
                reqwest::Method::DELETE,
                "/api/me",
                Some(&token),
                Some(json!({"current_password": PASSWORD})),
            )
            .await
            .0
    })
}

fn join(
    server: &Arc<TestServer>,
    token: &str,
    invite: &str,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    let (server, token, invite) = (server.clone(), token.to_owned(), invite.to_owned());
    tokio::spawn(async move {
        server
            .post(
                "/api/invites/accept",
                Some(&token),
                json!({ "token": invite }),
            )
            .await
    })
}

/// Waits until whoever reached `gate` is parked there.
async fn parked(gate: &oswx_server::room::Gate) {
    tokio::time::timeout(Duration::from_secs(10), gate.until_waiting(1))
        .await
        .expect("the request reaches the gate");
}

async fn memberships(server: &TestServer, user: &str) -> i64 {
    let rows = format!("SELECT COUNT(*) FROM org_members WHERE user_id = '{user}'");
    server.scalar(&rows).await
}

#[tokio::test]
async fn an_accept_during_a_deletion_is_refused() {
    if !on_postgres() {
        return;
    }
    let (server, flaky, invite, bob, bob_id) = joiner().await;
    // The deletion holds the account and has not committed ...
    flaky.erase_gate.shut();
    let deletion = delete_me(&server, &bob);
    parked(&flaky.erase_gate).await;
    let joining = join(&server, &bob, &invite);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!joining.is_finished(), "the accept did not wait");
    flaky.erase_gate.open();
    assert_eq!(deletion.await.unwrap(), StatusCode::NO_CONTENT);
    let (status, body) = joining.await.unwrap();
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    server.tailed().await;
    assert_eq!(memberships(&server, &bob_id).await, 0);
    let copy = format!("SELECT COUNT(*) FROM users WHERE id = '{bob_id}'");
    assert_eq!(server.scalar::<i64>(&copy).await, 0);
}

#[tokio::test]
async fn a_deletion_during_an_accept_waits_and_removes_the_membership() {
    if !on_postgres() {
        return;
    }
    let (server, flaky, invite, bob, bob_id) = joiner().await;
    // The accept is held before its region commits ...
    flaky.commit_gate.shut();
    flaky.erase_gate.shut();
    let joining = join(&server, &bob, &invite);
    parked(&flaky.commit_gate).await;
    // ... and the deletion does not get as far as erasing anything.
    let deletion = delete_me(&server, &bob);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(flaky.erase_gate.waiting(), 0, "the deletion did not wait");
    flaky.erase_gate.open();
    flaky.commit_gate.open();
    let (status, body) = joining.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(deletion.await.unwrap(), StatusCode::NO_CONTENT);
    server.tailed().await;
    assert_eq!(memberships(&server, &bob_id).await, 0);
}

#[tokio::test]
async fn registering_with_an_invite_adds_no_member_for_an_account_disabled_meanwhile() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|s| s.open_registration = true).await;
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let token = invite(&server, &ada, &org, "member").await;
    // Disabled in the very commit that makes it: what the region's part reads afterwards.
    server
        .account_sql(
            "CREATE FUNCTION disable_it() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN UPDATE users SET disabled = TRUE WHERE id = NEW.id; RETURN NULL; END $$",
        )
        .await;
    server
        .account_sql(
            "CREATE CONSTRAINT TRIGGER disable_it AFTER INSERT ON users DEFERRABLE \
             INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION disable_it()",
        )
        .await;
    let (status, body) = server
        .post(
            "/api/auth/register",
            None,
            json!({"email": "bob@example.com", "password": PASSWORD, "invite": token}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["joined"], false, "{body}");
    let members = "SELECT COUNT(*) FROM org_members";
    assert_eq!(server.scalar::<i64>(members).await, 1);
    // The invite was not used up.
    server.account_sql("DROP TRIGGER disable_it ON users").await;
    let (carol, _) = server.register("carol@example.com").await;
    let (status, body) = accept(&server, &carol, &token).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(server.scalar::<i64>(members).await, 2);
}

/// Waits until a request waits for the organisation's turn.
async fn queued(server: &TestServer, org: &str) {
    let waits = async {
        while server.state.org_queue.waiting(org) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), waits)
        .await
        .expect("the request waits for the organisation's turn");
}

fn register_with_invite(
    server: &Arc<TestServer>,
    email: &str,
    invite: &str,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    let server = server.clone();
    let body = json!({"email": email, "password": PASSWORD, "invite": invite});
    tokio::spawn(async move { server.post("/api/auth/register", None, body).await })
}

#[tokio::test]
async fn registering_with_an_invite_adds_no_member_while_another_holds_the_new_account() {
    if !on_postgres() {
        return;
    }
    let (server, flaky) = TestServer::start_split_flaky(|s| {
        s.open_registration = true;
        s.database_pool = 8;
    })
    .await;
    let server = Arc::new(server);
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    let token = invite(&server, &ada, &org, "member").await;
    // The accounts have committed, and the new account's lock is about to be tried.
    flaky.try_lock_gate.shut();
    let registering = register_with_invite(&server, "bob@example.com", &token);
    parked(&flaky.try_lock_gate).await;
    let bob: String = server
        .account_scalar("SELECT id FROM users WHERE email = 'bob@example.com'")
        .await;
    let mut other = server.state.accounts.begin_accounts().await.unwrap();
    other.lock_user(&bob).await.unwrap();
    flaky.try_lock_gate.open();
    // (It does not wait for the lock.)
    let (status, body) = tokio::time::timeout(Duration::from_secs(4), registering)
        .await
        .expect("the registration does not wait")
        .unwrap();
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["joined"], false, "{body}");
    assert_eq!(memberships(&server, &bob).await, 0);
    let copies = format!("SELECT COUNT(*) FROM users WHERE id = '{bob}'");
    assert_eq!(server.scalar::<i64>(&copies).await, 0);
    other.rollback().await.unwrap();
    let session = body["token"].as_str().unwrap();
    let (status, body) = accept(&server, session, &token).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(memberships(&server, &bob).await, 1);
}

/// What a browser is redirected to by `path`, without following it.
async fn redirect(server: &TestServer, path: &str, params: &[(&str, &str)]) -> url::Url {
    let browser = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let response = browser.get(server.url(path)).query(params).send().await;
    let response = response.unwrap();
    assert_eq!(response.status(), StatusCode::FOUND);
    let to = response.headers()["location"].to_str().unwrap();
    url::Url::parse(to).unwrap()
}

fn param(url: &url::Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

/// One connection for the requests' transactions in the directory, and one in the region.
#[tokio::test]
async fn a_new_account_does_not_wait_for_the_directory_while_holding_the_region() {
    if !on_postgres() {
        return;
    }
    let (server, flaky) = TestServer::start_split_flaky(|s| {
        s.open_registration = true;
        s.database_pool = 2;
        s.google_client_id = "gid".into();
        s.google_client_secret = "gs".into();
    })
    .await;
    let server = Arc::new(server);
    server.providers.person("carol", "carol@example.com");
    let (ada, _) = server.register("ada@example.com").await;
    let first = create_org(&server, &ada, "First").await;
    let second = create_org(&server, &ada, "Second").await;
    let to_first = invite(&server, &ada, &first, "member").await;
    let to_second = invite(&server, &ada, &second, "member").await;
    // A browser sign-in that will need both databases, waiting before it takes either ...
    let turn = server.state.org_turn(&second).await.unwrap();
    let challenge = "0".repeat(64);
    let start = [
        ("redirect_uri", "http://127.0.0.1:53111/done"),
        ("code_challenge", challenge.as_str()),
        ("invite", to_second.as_str()),
    ];
    let provider = redirect(&server, "/api/auth/oauth/google/start", &start).await;
    let state = param(&provider, "state").expect("a state");
    let signing_in = {
        let server = server.clone();
        tokio::spawn(async move {
            let back = [("code", "carol"), ("state", state.as_str())];
            redirect(&server, "/api/auth/oauth/google/callback", &back).await
        })
    };
    queued(&server, &second).await;
    // ... a registration that holds both ...
    flaky.user_gate.shut();
    let registering = register_with_invite(&server, "bob@example.com", &to_first);
    parked(&flaky.user_gate).await;
    // ... and the sign-in next in line for the directory's connection.
    drop(turn);
    tokio::time::sleep(Duration::from_millis(500)).await;
    flaky.user_gate.open();
    let both = async { (registering.await.unwrap(), signing_in.await.unwrap()) };
    let ((status, body), back) = tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("neither waits for the other");
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body.get("joined"), None, "{body}");
    assert!(param(&back, "code").is_some(), "{back}");
    let members = "SELECT COUNT(*) FROM org_members";
    assert_eq!(server.scalar::<i64>(members).await, 4);
}

#[tokio::test]
async fn an_accept_that_outlives_its_account_leaves_the_address_to_its_new_owner() {
    if !on_postgres() {
        return;
    }
    let server = Arc::new(TestServer::start_split(|s| s.open_registration = true).await);
    let (ada, _) = server.register("ada@example.com").await;
    let first = create_org(&server, &ada, "First").await;
    let second = create_org(&server, &ada, "Second").await;
    let to_first = invite(&server, &ada, &first, "member").await;
    let to_second = invite(&server, &ada, &second, "member").await;
    let (bob, bob_id) = server.register("bob@example.com").await;
    // Bob's accept has read his account and waits for the organisation's turn ...
    let turn = server.state.org_turn(&first).await.unwrap();
    let joining = join(&server, &bob, &to_first);
    queued(&server, &first).await;
    // ... while he deletes it, and somebody registers his address and joins.
    assert_eq!(
        delete_me(&server, &bob).await.unwrap(),
        StatusCode::NO_CONTENT
    );
    let (new, new_id) = server.register("bob@example.com").await;
    assert_eq!(accept(&server, &new, &to_second).await.0, StatusCode::OK);
    drop(turn);
    let (status, body) = joining.await.unwrap();
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(memberships(&server, &bob_id).await, 0);
    let address = format!("SELECT email FROM users WHERE id = '{new_id}'");
    assert_eq!(server.scalar::<String>(&address).await, "bob@example.com");
}

#[tokio::test]
async fn a_creation_that_fails_before_its_commit_leaves_nothing() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    server
        .sql(
            "CREATE FUNCTION refuse_it() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$",
        )
        .await;
    server
        .sql(
            "CREATE TRIGGER refuse_it BEFORE INSERT ON orgs FOR EACH ROW \
             EXECUTE FUNCTION refuse_it()",
        )
        .await;
    let (status, _) = server
        .post("/api/orgs", Some(&ada), json!({"name": "Robotics"}))
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(count(&server, "org_directory", "TRUE").await, 0);
    assert_eq!(count(&server, "account_orgs", "TRUE").await, 0);
}

/// A split server whose index job is held, with an organisation whose rows wait.
async fn waiting_rows() -> (TestServer, String, String) {
    let server = TestServer::start_split(|_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    server.hold_outbox().await;
    let org = create_org(&server, &ada, "Robotics").await;
    (server, ada, org)
}

async fn rename(server: &TestServer, token: &str, org: &str, name: &str) {
    let path = format!("/api/orgs/{org}");
    let (status, body) = server
        .patch(&path, Some(token), json!({ "name": name }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn indexed_name(server: &TestServer, org: &str) -> String {
    server
        .account_scalar(&format!(
            "SELECT name FROM org_directory WHERE org_id = '{org}'"
        ))
        .await
}

async fn waiting(server: &TestServer) -> i64 {
    server.scalar("SELECT COUNT(*) FROM event_outbox").await
}

#[tokio::test]
async fn a_row_the_drain_cannot_read_holds_it_and_those_after_it() {
    if !on_postgres() {
        return;
    }
    let (server, ada, org) = waiting_rows().await;
    server
        .sql(
            "INSERT INTO event_outbox (created_at, kind, payload) \
             VALUES (1.0, 'org', '{\"kind\":\"from_the_future\"}')",
        )
        .await;
    rename(&server, &ada, &org, "Rovers").await;
    let lease = lease(&server, index::JOB).await;
    let applied = index::drain_index(&server.state, &lease).await.unwrap();
    assert_eq!(applied, 3);
    assert_eq!(waiting(&server).await, 2);
    assert_eq!(indexed_name(&server, &org).await, "Robotics");
    assert_eq!(index::drain_index(&server.state, &lease).await.unwrap(), 0);
    // It is old, and the metrics say so.
    let shown = oswx_server::metrics::render(&server.state);
    let age: f64 = shown
        .lines()
        .find_map(|l| l.strip_prefix("oswx_collab_directory_index_oldest_seconds "))
        .expect("the gauge")
        .parse()
        .unwrap();
    assert!(age > 1_000.0, "{age}");
    server
        .sql("DELETE FROM event_outbox WHERE payload LIKE '%from_the_future%'")
        .await;
    assert_eq!(index::drain_index(&server.state, &lease).await.unwrap(), 1);
    assert_eq!(indexed_name(&server, &org).await, "Rovers");
}

#[tokio::test]
async fn a_lease_lost_between_the_drains_two_commits_applies_the_rows_again() {
    if !on_postgres() {
        return;
    }
    let (server, ada, org) = waiting_rows().await;
    rename(&server, &ada, &org, "Rovers").await;
    let old = lease(&server, index::JOB).await;
    server
        .sql("UPDATE job_leases SET epoch = epoch + 1 WHERE name = 'outbox.index'")
        .await;
    let lost = index::drain_index(&server.state, &old).await.unwrap_err();
    assert!(lost.is::<jobs::LostJobLease>(), "{lost:#}");
    // The directory has them, and the region still does.
    assert_eq!(indexed_name(&server, &org).await, "Rovers");
    assert_eq!(waiting(&server).await, 4);
    let new = lease(&server, index::JOB).await;
    assert_eq!(index::drain_index(&server.state, &new).await.unwrap(), 4);
    assert_eq!(waiting(&server).await, 0);
    assert_eq!(indexed_name(&server, &org).await, "Rovers");
    assert_eq!(count(&server, "account_orgs", "TRUE").await, 1);
}

#[tokio::test]
async fn a_creation_that_lands_after_reconcile_removed_it_is_indexed_again() {
    if !on_postgres() {
        return;
    }
    let (server, _, org) = waiting_rows().await;
    // What reconcile does to a row it finds no organisation for, before the region's commit.
    server
        .account_sql("UPDATE org_directory SET state = 'creating'")
        .await;
    let mut tx = server.state.accounts.begin_accounts().await.unwrap();
    tx.forget_creating_org(&org).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(&server, "account_orgs", "TRUE").await, 0);
    let lease = lease(&server, index::JOB).await;
    index::drain_index(&server.state, &lease).await.unwrap();
    let state = "SELECT state FROM org_directory";
    assert_eq!(server.account_scalar::<String>(state).await, "active");
    assert_eq!(count(&server, "account_orgs", "role = 'owner'").await, 1);
}

#[tokio::test]
async fn a_directory_event_names_no_more_sessions_than_its_limit() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let ended = |n: usize| DirectoryEvent::SessionsEnded {
        tokens: vec!["a".repeat(64); n],
        code: 4401,
        reason: "signed out".into(),
    };
    let mut tx = server.state.accounts.begin_accounts().await.unwrap();
    let over = [ended(1), ended(SESSIONS_PER_EVENT + 1)];
    assert!(
        push_event(&server.state, &mut *tx, None, &over)
            .await
            .is_err()
    );
    push_event(&server.state, &mut *tx, None, &[ended(SESSIONS_PER_EVENT)])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(&server, "directory_events", "TRUE").await, 1);
}

#[tokio::test]
async fn a_chained_commit_keeps_only_what_it_committed_and_reports_its_failure() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|s| s.database_pool = 2).await;
    let accounts = &server.state.accounts;
    let mut tx = accounts.begin_accounts().await.unwrap();
    tx.insert_user(&account("kept")).await.unwrap();
    tx.commit_and_chain().await.unwrap();
    tx.insert_user(&account("dropped")).await.unwrap();
    drop(tx);
    let users = "SELECT COUNT(*) FROM users";
    assert_eq!(server.account_scalar::<i64>(users).await, 1);
    server
        .account_sql(
            "CREATE FUNCTION refuse_it() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$",
        )
        .await;
    server
        .account_sql(
            "CREATE CONSTRAINT TRIGGER refuse_it AFTER INSERT ON users DEFERRABLE \
             INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_it()",
        )
        .await;
    let mut tx = accounts.begin_accounts().await.unwrap();
    tx.insert_user(&account("refused")).await.unwrap();
    assert!(tx.commit_and_chain().await.is_err());
    drop(tx);
    assert_eq!(server.account_scalar::<i64>(users).await, 1);
    // The pool's one connection is usable again, and in no transaction of the old one's.
    let mut tx = accounts.begin_accounts().await.unwrap();
    assert!(tx.lock_user("kept").await.unwrap());
    tx.commit().await.unwrap();
}

fn account(id: &str) -> User {
    User {
        id: id.to_owned(),
        email: format!("{id}@example.com"),
        name: id.to_owned(),
        password_hash: None,
        is_server_admin: false,
        disabled: false,
        email_verified: false,
        created_at: 1.0,
        deleted_at: None,
    }
}

// ------------------------------------------------------------------ when the directory is down

/// Points `settings`' directory through a [`TcpCut`].
fn through_a_cut(settings: &mut Settings) -> TcpCut {
    let mut url = url::Url::parse(&settings.directory_database_url).unwrap();
    let host = url.host_str().unwrap().to_owned();
    let port = url.port().unwrap_or(5432);
    let cut = TcpCut::start(&format!("http://{host}:{port}"));
    let through = url::Url::parse(&cut.base()).unwrap();
    url.set_host(through.host_str()).unwrap();
    url.set_port(through.port()).unwrap();
    settings.directory_database_url = url.into();
    cut
}

/// A split server with a manual clock at [`T0`], a grace of 300 s, no recheck of its own, and the
/// cut its directory is reached through.
async fn cuttable() -> (TestServer, TcpCut) {
    cuttable_with(|_| {}).await
}

/// [`cuttable`] with the state changed by `state`.
async fn cuttable_with(state: impl FnOnce(&mut AppState)) -> (TestServer, TcpCut) {
    let mut cut = None;
    let server = TestServer::start_split_custom(
        |s| {
            s.directory_grace = 300.0;
            s.access_recheck = 3600.0;
            cut = Some(through_a_cut(s));
        },
        |s| {
            s.clock = Clock::manual(T0);
            state(s);
        },
    )
    .await;
    (server, cut.unwrap())
}

/// Shortens how long `server` waits for the directory, so that a test of an outage takes seconds.
/// (Called once the test is set up: under load a lookup of a healthy directory can take longer.)
fn impatient(server: &TestServer) {
    let wait = Duration::from_secs(1);
    server.state.sessions.set_waits(wait, wait);
}

/// Opens the directory's pools anew, to reach `base` (`http://host:port`) instead.
fn reopen_at(state: &mut AppState, base: &str, password: Option<&str>, acquire: Duration) {
    let url = url::Url::parse(base).unwrap();
    let db = state.directory.as_ref().expect("a split server").db();
    let db = db.reopened(url.host_str(), url.port(), password, acquire);
    state.use_directory(db);
}

/// Opens the directory's pools anew: a connection is waited `acquire` for, at `host` if given.
fn reopen_directory(state: &mut AppState, host: Option<&str>, acquire: Duration) {
    let db = state.directory.as_ref().expect("a split server").db();
    let db = db.reopened(host, None, None, acquire);
    state.use_directory(db);
}

fn busy() -> (StatusCode, Value) {
    (StatusCode::SERVICE_UNAVAILABLE, json!({ "detail": BUSY }))
}

#[tokio::test]
async fn open_documents_outlive_the_directory() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let content = format!("/api/documents/{doc}/content");
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    let token = Some(world.admin.as_str());
    assert_eq!(server.get(&content, token).await.0, StatusCode::OK);

    impatient(&server);
    cut.cut().await;
    let edit = ada.change(vec![set_depth(7)], vec![], vec![]).await;
    assert_eq!(edit.seq(), 1);

    server.state.clock.advance(299.0);
    assert_eq!(server.get(&content, token).await.0, StatusCode::OK);
    // Once the directory has not answered, the next request does not wait for it again.
    let started = Instant::now();
    assert_eq!(server.get(&content, token).await.0, StatusCode::OK);
    assert!(started.elapsed() < Duration::from_secs(1));
    Live::connect(&server, &doc, &world.admin).await;

    server.state.clock.advance(2.0);
    assert_eq!(server.get(&content, token).await, busy());
    let edit = ada.change(vec![set_depth(8)], vec![], vec![]).await;
    assert_eq!(edit.seq(), 2);
}

#[tokio::test]
async fn an_unknown_session_waits_rather_than_signs_out() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    // (Signed in and never used: this node has not seen it.)
    let unseen = server.login("ada@example.com", PASSWORD).await;
    impatient(&server);
    cut.cut().await;
    assert_eq!(server.get("/api/me", Some(&unseen)).await, busy());
    let refused = Live::try_connect(&server, &doc, &unseen, Hello::default())
        .await
        .err()
        .expect("refused");
    // (4408: reconnect. 4401 would sign the client out.)
    assert_eq!((refused.code(), refused.close), ("busy", Some(4408)));
}

#[tokio::test]
async fn signing_in_without_the_directory_is_busy() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable_with(|s| reopen_directory(s, None, Duration::from_secs(8))).await;
    server.register("ada@example.com").await;
    cut.cut().await;
    let body = json!({"email": "ada@example.com", "password": PASSWORD});
    let started = Instant::now();
    assert_eq!(server.post("/api/auth/login", None, body).await, busy());
    assert!(started.elapsed() < Duration::from_secs(20));
}

/// A connection that cannot be had in any other way than a refused one (which the pool tries
/// again until its time is up) is answered the same: 503, and no error line for each request.
#[tokio::test]
async fn signing_in_behind_a_proxy_that_closes_at_once_is_busy() {
    if !on_postgres() {
        return;
    }
    const SENTINEL: &str = "sentinel-directory-password";
    // (From before the start, so that every warning is seen: one is said a minute.)
    let log = LogCapture::start();
    // The server starts on its directory as it is; what it serves with from then on goes to a
    // proxy that closes at once, with a password of this test's own to look for in the log. (No
    // database is asked about that password: one that asks would refuse it.)
    let dead = TcpCut::start("http://127.0.0.1:1");
    dead.slam();
    let server = TestServer::start_split_custom(
        |s| s.access_recheck = 3600.0,
        |s| reopen_at(s, &dead.base(), Some(SENTINEL), Duration::from_secs(8)),
    )
    .await;
    let body = json!({"email": "ada@example.com", "password": PASSWORD});
    for _ in 0..3 {
        let answered = server.post("/api/auth/login", None, body.clone()).await;
        assert_eq!(answered, busy());
    }
    let logged = log.text();
    assert!(!logged.contains("request failed"), "{logged}");
    let warned = logged
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("the directory: "))
        .count();
    assert_eq!(warned, 1, "{logged}");
    log.assert_never_logged(&[SENTINEL]);
}

/// A request that needs the directory for an organisation's region says nothing of its own when
/// the directory cannot be reached.
#[tokio::test]
async fn asking_for_an_organisations_region_in_an_outage_logs_nothing_per_request() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let (token, _) = server.register("ada@example.com").await;
    assert_eq!(
        server.get("/api/orgs/none/members", Some(&token)).await.0,
        StatusCode::NOT_FOUND
    );
    impatient(&server);
    cut.slam();
    let log = LogCapture::start();
    for _ in 0..3 {
        let answered = server.get("/api/orgs/none/members", Some(&token)).await;
        assert_eq!(answered, busy());
    }
    let logged = log.text();
    assert!(
        !logged.contains("could not be asked for a region"),
        "{logged}"
    );
}

#[tokio::test]
async fn signing_in_when_the_directorys_name_does_not_resolve_is_busy() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split_custom(
        |_| {},
        |s| reopen_directory(s, Some("directory.invalid"), Duration::from_secs(8)),
    )
    .await;
    let body = json!({"email": "ada@example.com", "password": PASSWORD});
    assert_eq!(server.post("/api/auth/login", None, body).await, busy());
}

/// Someone who only has a document open gets a grace again from the recheck, after everything
/// was forgotten (the bus may have lost messages).
#[tokio::test]
async fn a_recheck_gives_a_forgotten_session_its_grace_again() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let _ada = Live::connect(&server, &doc, &world.admin).await;
    server.state.sessions.forget_all();
    let state = &server.state;
    let closed = state
        .hub
        .recheck_access(&*state.accounts, &*state.store, state.clock.now())
        .await;
    assert_eq!(closed, 0);
    impatient(&server);
    cut.cut().await;
    server.state.clock.advance(100.0);
    let path = format!("/api/projects/{}/documents", world.project);
    assert_eq!(
        server.get(&path, Some(&world.admin)).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn a_sessions_own_expiry_holds_during_the_grace() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let world = World::new(&server).await.unwrap();
    let lifetime = Duration::from_secs(100);
    let short = sessions::issue(&server.state, &world.admin_id, "short", lifetime)
        .await
        .unwrap();
    let path = format!("/api/projects/{}/documents", world.project);
    assert_eq!(server.get(&path, Some(&short)).await.0, StatusCode::OK);
    impatient(&server);
    cut.cut().await;
    server.state.clock.advance(99.0);
    assert_eq!(server.get(&path, Some(&short)).await.0, StatusCode::OK);
    server.state.clock.advance(2.0);
    let status = server.get(&path, Some(&short)).await.0;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// A round in an outage stops asking after a few reads go unanswered, rather than wait for each
/// session in turn, and still judges every role.
#[tokio::test]
async fn a_recheck_in_an_outage_does_not_wait_for_every_session() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let world = World::new(&server).await.unwrap();
    let (cid, cid_id) = world.editor(&server, "cid@example.com").await;
    let doc = world.document(&server, None, None, None).await;
    let mut cid = Live::connect(&server, &doc, &cid).await;
    let mut others = Vec::new();
    for _ in 0..32 {
        let token = server.login("ada@example.com", PASSWORD).await;
        others.push(Live::connect(&server, &doc, &token).await);
    }
    impatient(&server);
    cut.blackhole();
    server
        .sql(&format!(
            "UPDATE project_members SET role = 'viewer' WHERE user_id = '{cid_id}'"
        ))
        .await;
    let state = &server.state;
    let started = Instant::now();
    let closed = state
        .hub
        .recheck_access(&*state.accounts, &*state.store, state.clock.now())
        .await;
    // (33 sessions, 8 at a time, 1 s each: 5 s if every one were asked.)
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(closed, 1);
    assert_eq!(cid.closed().await.0, 4403);
    cut.cut().await;
}

/// An erratic directory: the sessions a round gave up before are asked first by the next one,
/// rather than the same ones being skipped round after round.
#[tokio::test]
async fn a_recheck_that_gives_up_starts_the_next_round_where_it_stopped() {
    if !on_postgres() {
        return;
    }
    let (server, store) = TestServer::start_split_flaky(|s| s.access_recheck = 3600.0).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut tokens = Vec::new();
    for _ in 0..RECHECK_AT_ONCE + 4 {
        tokens.push(server.login("ada@example.com", PASSWORD).await);
    }
    // In the order a first round asks about them.
    tokens.sort_by_key(|t| token_hash(t));
    let mut live = Vec::new();
    for token in &tokens {
        live.push(Live::connect(&server, &doc, token).await);
    }
    // The first ones are never answered, and the last has ended.
    let hung = tokens[..RECHECK_AT_ONCE].iter().map(|t| token_hash(t));
    store.hang_sessions(hung.collect());
    server
        .account_sql(&format!(
            "DELETE FROM sessions WHERE token_hash = '{}'",
            token_hash(tokens.last().unwrap())
        ))
        .await;
    let wait = Duration::from_secs(2);
    server.state.sessions.set_waits(wait, wait);
    let state = &server.state;
    let recheck = || {
        state
            .hub
            .recheck_access(&*state.accounts, &*state.store, state.clock.now())
    };
    assert_eq!(recheck().await, 0, "given up before the last");
    assert_eq!(recheck().await, 1);
    assert_eq!(live.pop().unwrap().closed().await.0, 4401);
}

#[tokio::test]
async fn a_revoked_session_does_not_come_back_with_the_grace() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let mut other_cut = None;
    let other = server
        .second_node(|s| other_cut = Some(through_a_cut(s)))
        .await;
    server.register("ada@example.com").await;
    let signed_out = server.login("ada@example.com", PASSWORD).await;
    let by_the_tail = server.login("ada@example.com", PASSWORD).await;
    let kept = server.login("ada@example.com", PASSWORD).await;
    for token in [&signed_out, &by_the_tail, &kept] {
        for node in [&server, &other] {
            let answered = node
                .get("/api/projects/none/documents", Some(token))
                .await
                .0;
            assert_eq!(answered, StatusCode::NOT_FOUND);
        }
    }
    let (status, _) = server
        .post("/api/auth/logout", Some(&signed_out), json!({}))
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    // As another region's sign-out arrives: an event only.
    let mut tx = server.state.accounts.begin_accounts().await.unwrap();
    let ended = DirectoryEvent::SessionsEnded {
        tokens: vec![token_hash(&by_the_tail)],
        code: 4401,
        reason: "signed out".to_owned(),
    };
    push_event(&server.state, &mut *tx, None, &[ended])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    server.tailed().await;
    wait_until(|| other.state.sessions.len() == 1).await;
    impatient(&server);
    impatient(&other);

    cut.cut().await;
    other_cut.unwrap().cut().await;
    server.state.clock.advance(TRUST_SECS);
    other.state.clock.advance(TRUST_SECS);
    for node in [&server, &other] {
        // (The one nobody ended has its grace.)
        let answered = node
            .get("/api/projects/none/documents", Some(&kept))
            .await
            .0;
        assert_eq!(answered, StatusCode::NOT_FOUND);
        for token in [&signed_out, &by_the_tail] {
            assert_eq!(
                node.get("/api/projects/none/documents", Some(token)).await,
                busy()
            );
        }
    }
}

/// A sign-out that arrives while the session is being looked up: the grace does not answer with
/// what was remembered before it.
#[tokio::test]
async fn a_session_ended_during_a_lookup_gets_no_grace() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let world = World::new(&server).await.unwrap();
    let server = Arc::new(server);
    let path = format!("/api/projects/{}/documents", world.project);
    assert_eq!(
        server.get(&path, Some(&world.admin)).await.0,
        StatusCode::OK
    );
    server.state.clock.advance(TRUST_SECS);
    impatient(&server);
    cut.blackhole();
    let request = {
        let (server, token) = (server.clone(), world.admin.clone());
        tokio::spawn(async move { server.get(&path, Some(&token)).await })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    server
        .state
        .sessions
        .forget_token(&token_hash(&world.admin));
    assert_eq!(request.await.unwrap(), busy());
    cut.cut().await;
}

/// The recheck of open documents counts as the directory confirming a session, and goes on
/// judging roles while the directory is down.
#[tokio::test]
async fn the_recheck_confirms_sessions_and_keeps_judging_roles() {
    if !on_postgres() {
        return;
    }
    let (server, cut) = cuttable().await;
    let world = World::new(&server).await.unwrap();
    let (cid, cid_id) = world.editor(&server, "cid@example.com").await;
    let doc = world.document(&server, None, None, None).await;
    let _ada = Live::connect(&server, &doc, &world.admin).await;
    let mut cid = Live::connect(&server, &doc, &cid).await;
    let recheck = || async {
        let state = &server.state;
        state
            .hub
            .recheck_access(&*state.accounts, &*state.store, state.clock.now())
            .await
    };
    // Long after the last request of ada's, the directory confirms her session to the recheck.
    server.state.clock.advance(1000.0);
    assert_eq!(recheck().await, 0);
    impatient(&server);
    cut.cut().await;
    server.state.clock.advance(100.0);
    let path = format!("/api/projects/{}/documents", world.project);
    assert_eq!(
        server.get(&path, Some(&world.admin)).await.0,
        StatusCode::OK
    );
    server
        .sql(&format!(
            "UPDATE project_members SET role = 'viewer' WHERE user_id = '{cid_id}'"
        ))
        .await;
    assert_eq!(recheck().await, 1);
    assert_eq!(cid.closed().await.0, 4403);
}

async fn wait_until(done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("it happens");
}

/// A server that answers every PostgreSQL client as one that refuses its password does, naming
/// `role`. Answers its port.
async fn refusing_postgres(role: &'static str) -> u16 {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                loop {
                    let mut length = [0; 4];
                    socket.read_exact(&mut length).await?;
                    let mut rest = vec![0; u32::from_be_bytes(length).saturating_sub(4) as usize];
                    socket.read_exact(&mut rest).await?;
                    // (A request for TLS, its code alone, is answered "no".)
                    if rest == 80_877_103_u32.to_be_bytes() {
                        socket.write_all(b"N").await?;
                        continue;
                    }
                    let fields = format!(
                        "SFATAL\0VFATAL\0C28P01\0Mpassword authentication failed for user \
                         \"{role}\"\0\0"
                    );
                    let mut error = vec![b'E'];
                    error.extend(u32::try_from(fields.len() + 4).unwrap().to_be_bytes());
                    error.extend(fields.as_bytes());
                    socket.write_all(&error).await?;
                    return socket.shutdown().await;
                }
                #[allow(unreachable_code)]
                Ok::<(), std::io::Error>(())
            });
        }
    });
    port
}

/// Jobs that need the directory run every second: an outage is said once, not by each of them,
/// and never with what the database said of the user.
#[tokio::test]
async fn an_outage_of_several_ticks_is_warned_of_once_and_without_the_user() {
    if !on_postgres() {
        return;
    }
    const ROLE: &str = "sentinel_role";
    let base = format!("http://127.0.0.1:{}", refusing_postgres(ROLE).await);
    let log = LogCapture::start();
    let server = TestServer::start_split_custom(
        |s| s.access_recheck = 3600.0,
        |s| reopen_at(s, &base, None, Duration::from_secs(1)),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let ticked = log.text();
    let said: Vec<&str> = ticked
        .lines()
        .filter(|l| l.contains("WARN") || l.contains("ERROR"))
        .filter(|l| l.contains("directory"))
        .collect();
    assert_eq!(said.len(), 1, "{said:#?}");
    let (status, body) = server.get("/api/ready", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["directory"], false, "{body}");
    log.assert_never_logged(&[ROLE]);
    assert!(!body.to_string().contains(ROLE), "{body}");
}

/// The harness's end check of a half catches a row where there must be none.
#[tokio::test]
async fn the_end_check_of_a_half_catches_a_row() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    server
        .sql(
            "INSERT INTO users (id, email, name, password_hash, is_server_admin, disabled, \
             email_verified, created_at) VALUES ('u1', 'u1@example.com', 'u', NULL, FALSE, FALSE, \
             FALSE, 1)",
        )
        .await;
    server
        .sql(
            "INSERT INTO sessions (token_hash, user_id, created_at, expires_at) \
             VALUES ('t', 'u1', 1, 2)",
        )
        .await;
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(server)));
    let said = dropped.expect_err("the check passed");
    let said = said.downcast_ref::<String>().unwrap();
    assert!(said.contains("sessions (1)"), "{said}");
}

/// What a client that gives up at 30 s still gets an answer within, when the directory is gone.
const ANSWERED_WITHIN: Duration = Duration::from_secs(12);

/// Every request that needs the directory answers in time, on a server with its own pools.
async fn requests_are_answered_in_time(never_answers: bool) {
    let (server, cut) = cuttable().await;
    let (token, _) = server.register("ada@example.com").await;
    // (Signed in and never used: there is no grace to answer it with.)
    let unseen = server.login("ada@example.com", PASSWORD).await;
    assert_eq!(
        server.get("/api/orgs", Some(&token)).await.0,
        StatusCode::OK
    );
    // Past the time a session is trusted, within its grace: the list asks the directory twice.
    server.state.clock.advance(31.0);
    if never_answers {
        cut.blackhole();
    } else {
        cut.cut().await;
    }
    let started = Instant::now();
    let took = |what: &'static str| {
        let after = started.elapsed();
        assert!(after < ANSWERED_WITHIN, "{what} answered after {after:?}");
    };
    let body = json!({"email": "ada@example.com", "password": PASSWORD});
    let (info, orgs, me, sign_in, ready) = tokio::join!(
        async {
            let answered = server.get("/api/server", None).await;
            took("/api/server");
            answered
        },
        async {
            let answered = server.get("/api/orgs", Some(&token)).await;
            took("/api/orgs");
            answered
        },
        async {
            let answered = server.get("/api/me", Some(&unseen)).await;
            took("/api/me");
            answered
        },
        async {
            let answered = server.post("/api/auth/login", None, body).await;
            took("sign-in");
            answered
        },
        async {
            let answered = server.get("/api/ready", None).await;
            took("/api/ready");
            answered
        },
    );
    for answered in [info, orgs, me, sign_in] {
        assert_eq!(answered, busy());
    }
    assert_eq!(
        ready,
        (StatusCode::OK, json!({"ok": true, "directory": false}))
    );
}

#[tokio::test]
async fn requests_are_answered_in_time_when_the_directory_is_gone() {
    if !on_postgres() {
        return;
    }
    requests_are_answered_in_time(false).await;
}

#[tokio::test]
async fn requests_are_answered_in_time_when_the_directory_never_answers() {
    if !on_postgres() {
        return;
    }
    requests_are_answered_in_time(true).await;
}

#[tokio::test]
async fn only_the_served_directory_gives_up_on_a_connection_early() {
    if !on_postgres() {
        return;
    }
    let (server, _cut) = cuttable().await;
    let directory = server.state.directory.as_ref().expect("a split server");
    assert_eq!(
        directory.db().acquire_timeouts(),
        [Duration::from_secs(8); 4]
    );
    // What a region's database and a server with one database are opened as.
    let schema = PgSchema::create().await;
    let one = PgStore::connect(&schema.url, PgConfig::default())
        .await
        .unwrap();
    assert_eq!(one.acquire_timeouts(), [Duration::from_secs(30); 4]);
    one.close().await;
}

#[tokio::test]
async fn the_server_says_which_regions_take_new_organisations() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, _) = us.register("ada@example.com").await;
    let accepting = async || {
        let (status, info) = us.get("/api/server", None).await;
        assert_eq!(status, StatusCode::OK);
        let regions = info["regions"].as_array().unwrap().clone();
        regions
            .iter()
            .map(|r| (r["id"].clone(), r["accepting"].clone()))
            .collect::<Vec<_>>()
    };
    let both = |eu: bool| vec![(json!("eu-1"), json!(eu)), (json!("us-1"), json!(true))];
    assert_eq!(accepting().await, both(true));
    let none: Arc<dyn Extensions> = Arc::new(NoExtensions);
    admin::region_add(
        &eu.state.settings,
        none.as_ref(),
        "eu-1",
        None,
        &eu.base,
        Some(false),
    )
    .await
    .unwrap();
    // (Read within the last minute: the answer is that reading's.)
    assert_eq!(accepting().await, both(true));
    let directory = us.state.directory.as_ref().expect("a split server");
    directory.age_regions(REGIONS_FRESH);
    assert_eq!(accepting().await, both(false));
    let (status, body) = us
        .post(
            "/api/orgs",
            Some(&ada),
            json!({"name": "No", "region": "eu-1"}),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
}
