//! A split server: accounts in a directory database, organisations and documents in a region's.
//! PostgreSQL only (two schemas of the test database); on SQLite every test returns early.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{
    PASSWORD, PgSchema, TEST_DIRECTORY_SECRET, TEST_REGION, TestServer, on_postgres, two_regions,
};
use oswx_server::admin::{self, open_server};
use oswx_server::ext::{Extensions, Scope};
use oswx_server::state::PairTx;
use oswx_server::{AppState, Settings};
use reqwest::StatusCode;
use serde_json::json;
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

/// An extension that wants events: a split server cannot record an account's yet.
struct Audited;

impl Extensions for Audited {}

#[tokio::test]
async fn an_account_event_is_refused_rather_than_lost() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split_ext(Arc::new(Audited), |_| {}).await;
    let (status, _) = server
        .post(
            "/api/auth/register",
            None,
            json!({"email": "ada@example.com", "password": PASSWORD, "name": "Ada"}),
        )
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        server
            .account_scalar::<i64>("SELECT COUNT(*) FROM users")
            .await,
        0
    );
    let settings = (*server.state.settings).clone();
    let ext: Arc<dyn Extensions> = Arc::new(Audited);
    let said = admin::create_admin(&settings, &ext, "ada@example.com", None, PASSWORD)
        .await
        .unwrap_err();
    assert!(format!("{said:#}").contains("split server"), "{said:#}");
    assert_eq!(
        server
            .account_scalar::<i64>("SELECT COUNT(*) FROM users")
            .await,
        0
    );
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
