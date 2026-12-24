//! The test harness: a real server per test on a free port, mirroring the Python `conftest.py`.
//!
//! Every test runs against SQLite in its own temporary directory, or, when
//! `OSWX_TEST_DATABASE_URL` names a PostgreSQL database (`tools/test_postgres_rust.py` starts one),
//! against PostgreSQL: each test server then gets a schema of its own in that database
//! ([`PgSchema`]), dropped when the test ends, so tests run side by side as they do on SQLite.
//!
//! Blobs and snapshots are kept in a folder of that temporary directory, or, when
//! `OSWX_TEST_STORAGE` is `s3`, in S3: an S3-compatible server of the test's own inside the test
//! process ([`FakeS3`]), or the real endpoint `OSWX_TEST_S3_URL` names (each test server under a
//! prefix of its own). Tests look at what is stored through [`TestServer::stored_under`].
//!
//! With `OSWX_TEST_SPLIT=1` (on PostgreSQL) every test server is split: its accounts are in a
//! directory, a second schema, and its own schema is the region `us-1`'s. Each half is checked to
//! hold nothing of the other's when its schema is dropped. [`TestServer::start_split`] and
//! [`two_regions`] are split whatever the variable says.
#![allow(dead_code)] // each test file uses part of the harness

mod contract;
mod live;
mod providers;
mod s3;

#[allow(unused_imports)] // (only the storage tests run the storage contract)
pub use contract::*;

#[allow(unused_imports)] // (not every test file uses the live client)
pub use live::*;
#[allow(unused_imports)] // (only the sign-in tests use the fake providers)
pub use providers::*;
#[allow(unused_imports)] // (only the storage tests use the fake S3 themselves)
pub use s3::*;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use oswx_server::blobs::{Blobs, LocalBlobs, S3Blobs};
use oswx_server::directory::index::IndexChange;
use oswx_server::ext::{Extensions, NoExtensions};
use oswx_server::hub::Hub;
use oswx_server::journal::{self, JournalWriter};
use oswx_server::mail::MemoryMailer;
use oswx_server::pgbus::PgBus;
use oswx_server::sessions::Sessions;
use oswx_server::store::{
    AccountStore, AccountTx, AssemblyRefRow, AssemblyUse, AuthoredChange, ChangeEventRow,
    ChangeRow, ChangeSize, DirectoryEvents, DirectoryOrg, Document, Folder, HistoryRow, Id, Invite,
    LoginCode, Member, Membership, NestedRef, NewChange, NewOutboxRow, NodeRow, OAuthIdentity,
    OAuthState, Org, OrgMember, OrgSummary, OutboxRow, OwnedOrg, PartRow, PasswordReset, PgStore,
    PinnedComponent, Project, ProjectKind, ProjectMember, ProjectWithRole, RoomLease, SchemaStatus,
    Session, SnapshotRow, SqliteStore, Store, Tx, UndoTarget, User, Version, VersionWithAuthor,
    WholeTx,
};
use oswx_server::{AppState, Settings};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// The cluster secret of the tests' clustered servers (32 characters).
pub const TEST_CLUSTER_SECRET: &str = "0123456789abcdef0123456789abcdef";

/// A `node_address` that means "this server's own": [`TestServer`] replaces it, once its listener is
/// bound and before the app starts, with its own `base`.
pub const OWN_PORT: &str = "http://127.0.0.1:0";

/// Makes a server a node of a cluster: a cluster secret and its own address.
pub fn clustered(s: &mut Settings) {
    s.cluster_secret = TEST_CLUSTER_SECRET.to_owned();
    s.node_address = OWN_PORT.to_owned();
}

/// The PostgreSQL channel a test's nodes talk on: `oswx_bus_` and the first 16 hex characters of
/// the SHA-256 of the test schema's database URL. Tests run side by side in one database, and
/// `NOTIFY` is per database, so each test's schema gets a channel of its own.
pub fn test_channel(database_url: &str) -> String {
    use sha2::{Digest as _, Sha256};
    let digest = hex::encode(Sha256::digest(database_url.as_bytes()));
    format!("oswx_bus_{}", &digest[..16])
}

/// On PostgreSQL: puts a [`PgBus`] of its own on the test's channel into `state` (as a node on
/// another machine would have), and returns it so that the test can wait for it to listen.
fn pg_bus_for(state: &mut AppState) -> Option<Arc<PgBus>> {
    if !on_postgres() {
        return None;
    }
    let url = state.settings.database_url.clone();
    let bus = PgBus::start(&url, &test_channel(&url));
    state.cluster = oswx_server::cluster::Cluster::new(bus.clone(), state.cluster.timing().clone());
    Some(bus)
}

/// The databases of a test server, and the schemas they are in.
struct Databases {
    db: TestDb,
    directory: Option<PgStore>,
    schema: Option<Arc<PgSchema>>,
    directory_schema: Option<Arc<PgSchema>>,
}

/// Two split servers on one directory, the regions `us-1` and `eu-1`, each with a database,
/// storage and cluster of its own. PostgreSQL only.
pub async fn two_regions() -> (TestServer, TestServer) {
    two_regions_with(Arc::new(NoExtensions), |_| {}).await
}

/// [`two_regions`] with the extension `ext` in both, and each's settings changed by `settings`.
pub async fn two_regions_with(
    ext: Arc<dyn Extensions>,
    settings: fn(&mut Settings),
) -> (TestServer, TestServer) {
    let us = TestServer::start_split_ext(ext.clone(), settings).await;
    let directory = us.directory_schema.clone().expect("a split server");
    let eu = TestServer::start_inner(
        ext,
        Split::Shared(directory, "eu-1"),
        settings,
        |_| {},
        new_journal,
    )
    .await;
    (us, eu)
}

/// [`two_regions`] where `eu-1` is a cluster of two nodes, each with a [`PgBus`] of its own:
/// the region `us-1`'s server, then `eu-1`'s two.
pub async fn two_regions_with_a_cluster(
    settings: fn(&mut Settings),
) -> (TestServer, TestServer, TestServer) {
    let us = TestServer::start_split(settings).await;
    let directory = us.directory_schema.clone().expect("a split server");
    let mut buses = Vec::new();
    let first = TestServer::start_inner(
        Arc::new(NoExtensions),
        Split::Shared(directory, "eu-1"),
        |s| {
            clustered(s);
            settings(s);
        },
        |state| buses.extend(pg_bus_for(state)),
        new_journal,
    )
    .await;
    let second = first
        .second_node_custom(clustered, |state| buses.extend(pg_bus_for(state)))
        .await;
    for bus in &buses {
        bus.listening(oswx_server::pgbus::LISTEN_WAIT)
            .await
            .expect("the node's bus listens");
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let live = first
            .state
            .store
            .live_nodes(0.0)
            .await
            .expect("the nodes are listed");
        let both = [&first, &second]
            .iter()
            .all(|n| live.iter().any(|row| row.node_id == n.state.node_id));
        if both {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "both nodes' rows are live"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (us, first, second)
}

/// A session token as the server hands it out.
pub type Token = String;

/// A running server. Dropping it stops it and closes its database.
pub struct TestServer {
    /// `http://127.0.0.1:<port>`, no trailing slash.
    pub base: String,
    pub state: AppState,
    /// The fake Google and GitHub every server starts with (in `state.oauth`, unless the test put
    /// in something else).
    pub providers: Arc<FakeProviders>,
    /// The test database, for statements of the test's own ([`TestServer::sql`]).
    db: TestDb,
    /// What `state.store` is, so that `restart` can put the reopened database in its place.
    store_kind: StoreKind,
    /// Where blobs and snapshots are kept; kept across `restart`.
    storage: TestStorage,
    /// The database and storage live here; kept across `restart`.
    dir: Arc<TempDir>,
    /// The directory of a split server, as `state` uses it.
    directory: Option<PgStore>,
    /// On PostgreSQL: the test's schema, kept across `restart` and dropped with the last server on
    /// it (declared after `db`, whose connections `Drop` closes first).
    schema: Option<Arc<PgSchema>>,
    /// The directory's schema of a split server, shared by every server of that directory.
    directory_schema: Option<Arc<PgSchema>>,
    /// Whether `node_address` was [`OWN_PORT`] (replaced by `base` once the port is known), so that
    /// `restart` and `second_node` put it back for the port they get.
    own_port: bool,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
    /// Held: the outbox's job waits ([`TestServer::hold_outbox`]).
    outbox_held: Mutex<Option<tokio::sync::OwnedRwLockWriteGuard<()>>>,
    /// The same for the reading of the directory's events (a split flaky server).
    tail_held: Mutex<Option<tokio::sync::OwnedRwLockWriteGuard<()>>>,
}

#[derive(Clone)]
enum StoreKind {
    /// `state.store` is `db` itself.
    Plain,
    /// `state.store` is this `FlakyStore` around `db`.
    Flaky(Arc<FlakyStore>),
    /// A test put in a store of its own; `restart` cannot reopen it.
    Custom,
}

/// The settings every test starts from: everything inside the test's own temporary directory.
fn test_settings(dir: &Path) -> Settings {
    let dir = dir.to_string_lossy().replace('\\', "/");
    Settings {
        database_url: format!("sqlite://{dir}/collab.db"),
        storage_url: format!("{dir}/storage"),
        public_url: "http://testserver".into(),
        // (A node fences itself when its heartbeat stalls for `dead_after - 2` s. With the
        // production 5 s the whole suite on one PostgreSQL still fenced a test server now and then
        // (a test client that keeps its single-threaded runtime busy for seconds), so the servers
        // of the tests take 60 s; the tests of the cluster set their own timing.)
        node_dead_after: 60.0,
        ..Settings::default()
    }
}

/// The environment variable that names the PostgreSQL database the tests run against.
const PG_ENV: &str = "OSWX_TEST_DATABASE_URL";
/// How many connections one test server's PostgreSQL pool for requests holds at most (two for
/// transactions, two for reads; the journal has its default two besides): a few hundred tests,
/// many at once, share one database server's `max_connections`.
const PG_POOL: u32 = 4;

/// The environment variable that makes every test server a split one.
const SPLIT_ENV: &str = "OSWX_TEST_SPLIT";
/// The directory secret of the tests' split servers (32 characters or more).
pub const TEST_DIRECTORY_SECRET: &str = "directory-0123456789abcdef0123456789";
/// The region of a split test server unless it is another.
pub const TEST_REGION: &str = "us-1";
/// What a region's database never holds: the accounts' tables but `users`, which from the first
/// membership on holds copies of members.
const NOT_IN_A_REGION: &[&str] = &[
    "sessions",
    "login_codes",
    "oauth_states",
    "oauth_identities",
    "password_resets",
    "rate_counts",
    "sign_in_networks",
];
/// What a directory never holds.
const NOT_IN_A_DIRECTORY: &[&str] = &["orgs", "org_members", "projects", "documents", "changes"];

/// Whether `OSWX_TEST_SPLIT` asks for split servers (only PostgreSQL can be).
fn split_asked() -> bool {
    on_postgres() && std::env::var(SPLIT_ENV).is_ok_and(|v| v == "1")
}

/// Which directory a new test server has.
enum Split {
    /// None, or one of its own when `OSWX_TEST_SPLIT` asks.
    AsAsked,
    /// One of its own.
    Own,
    /// Another server's, for the region named.
    Shared(Arc<PgSchema>, &'static str),
}

/// Whether the tests run against PostgreSQL (`OSWX_TEST_DATABASE_URL` is set) rather than SQLite.
pub fn on_postgres() -> bool {
    std::env::var_os(PG_ENV).is_some_and(|url| !url.is_empty())
}

/// `bytes` as a literal in a statement of the test's own ([`TestServer::sql`]), in the words of
/// the database the tests run against.
pub fn blob_literal(bytes: &[u8]) -> String {
    if on_postgres() {
        format!("decode('{}', 'hex')", hex::encode(bytes))
    } else {
        format!("X'{}'", hex::encode(bytes))
    }
}

/// A schema of its own in the test PostgreSQL database: created empty, dropped (with everything
/// in it) when the last handle goes.
pub struct PgSchema {
    /// The database as `OSWX_TEST_DATABASE_URL` names it.
    admin: String,
    name: String,
    /// The database URL whose connections work in this schema.
    pub url: String,
    /// Tables of a half of a split server that must be empty when the schema is dropped.
    pub empty_at_the_end: &'static [&'static str],
}

impl PgSchema {
    pub async fn create() -> Self {
        use sqlx::Connection as _;
        let given = std::env::var(PG_ENV).expect("OSWX_TEST_DATABASE_URL is set");
        let admin = match oswx_server::config::parse_database_url(&given) {
            Ok(oswx_server::config::Database::Postgres(url)) => url,
            _ => panic!("OSWX_TEST_DATABASE_URL must be a PostgreSQL URL"),
        };
        let name = format!("t_{}", oswx_server::store::new_id());
        let mut conn = sqlx::PgConnection::connect(&admin)
            .await
            .expect("the test PostgreSQL database answers");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}")))
            .execute(&mut conn)
            .await
            .expect("the test's schema is created");
        let _ = conn.close().await;
        let mut url = url::Url::parse(&admin).expect("a URL");
        url.query_pairs_mut()
            .append_pair("options", &format!("-c search_path={name}"));
        Self {
            admin,
            name,
            url: url.into(),
            empty_at_the_end: &[],
        }
    }
}

impl PgSchema {
    /// Which of the tables that must be empty hold rows. An error when that could not be found
    /// out: each of them must be there to be asked.
    async fn held(&self) -> Result<Vec<String>, sqlx::Error> {
        use sqlx::Connection as _;
        let mut conn = sqlx::PgConnection::connect(&self.admin).await?;
        let mut held = Vec::new();
        for table in self.empty_at_the_end {
            let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT COUNT(*) FROM {}.{table}",
                self.name
            )))
            .fetch_one(&mut conn)
            .await?;
            if rows > 0 {
                held.push(format!("{table} ({rows})"));
            }
        }
        conn.close().await?;
        Ok(held)
    }

    async fn drop_schema(&self) -> Result<(), sqlx::Error> {
        use sqlx::Connection as _;
        let mut conn = sqlx::PgConnection::connect(&self.admin).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS {} CASCADE",
            self.name
        )))
        .execute(&mut conn)
        .await?;
        conn.close().await
    }
}

impl Drop for PgSchema {
    fn drop(&mut self) {
        const LIMIT: Duration = Duration::from_secs(20);
        // (`Drop` cannot await, and the test's runtime is busy running this.)
        let mut wrong = None;
        std::thread::scope(|s| {
            s.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("a runtime to drop the schema");
                if !self.empty_at_the_end.is_empty() {
                    let checked =
                        rt.block_on(async { tokio::time::timeout(LIMIT, self.held()).await });
                    wrong = match checked {
                        Ok(Ok(held)) if held.is_empty() => None,
                        Ok(Ok(held)) => Some(format!(
                            "a half of a split server holds what is the other's: {}",
                            held.join(", ")
                        )),
                        Ok(Err(e)) => Some(format!(
                            "the end check of a split server's half ({:?}) could not be made: {e}",
                            self.empty_at_the_end
                        )),
                        Err(_) => Some(format!(
                            "the end check of a split server's half did not finish in {LIMIT:?}"
                        )),
                    };
                }
                let dropped =
                    rt.block_on(async { tokio::time::timeout(LIMIT, self.drop_schema()).await });
                if !matches!(dropped, Ok(Ok(()))) {
                    eprintln!("the test schema {} was not dropped", self.name);
                }
            });
        });
        // (A test that is failing already says why itself.)
        if let Some(wrong) = wrong
            && !std::thread::panicking()
        {
            panic!("{wrong}");
        }
    }
}

/// The database a test server runs on, as the test itself reaches it.
#[derive(Clone)]
pub enum TestDb {
    Sqlite(SqliteStore),
    Postgres(PgStore),
}

impl TestDb {
    /// The database as the server uses it.
    pub fn store(&self) -> Arc<dyn Store> {
        match self {
            Self::Sqlite(db) => Arc::new(db.clone()),
            Self::Postgres(db) => Arc::new(db.clone()),
        }
    }

    pub async fn health(&self) -> anyhow::Result<()> {
        match self {
            Self::Sqlite(db) => db.health().await,
            Self::Postgres(db) => db.health().await,
        }
    }

    pub async fn close(&self) {
        match self {
            Self::Sqlite(db) => db.close().await,
            Self::Postgres(db) => db.close().await,
        }
    }

    /// Runs one statement in a transaction of its own.
    pub async fn execute(&self, statement: &str) -> anyhow::Result<()> {
        match self {
            Self::Sqlite(db) => {
                let mut tx = db.begin_tx().await?;
                sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
                    .execute(tx.conn())
                    .await?;
                tx.commit_tx().await
            }
            Self::Postgres(db) => {
                let mut tx = db.begin_tx().await?;
                sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
                    .execute(tx.conn())
                    .await?;
                tx.commit_tx().await
            }
        }
    }

    /// The one value a query answers.
    pub async fn scalar<T>(&self, query: &str) -> T
    where
        T: Send
            + Unpin
            + for<'r> sqlx::Decode<'r, sqlx::Sqlite>
            + sqlx::Type<sqlx::Sqlite>
            + for<'r> sqlx::Decode<'r, sqlx::Postgres>
            + sqlx::Type<sqlx::Postgres>,
    {
        match self {
            Self::Sqlite(db) => sqlx::query_scalar(sqlx::AssertSqlSafe(query.to_owned()))
                .fetch_one(&mut *db.reader().await.expect("a connection"))
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}")),
            Self::Postgres(db) => sqlx::query_scalar(sqlx::AssertSqlSafe(query.to_owned()))
                .fetch_one(&mut *db.reader().await.expect("a connection"))
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}")),
        }
    }

    /// An assembly's `assembly_ref_history` rows, by component then `from_seq`.
    pub async fn ref_history(&self, asm: &str) -> Vec<RefHistory> {
        const ROWS: &str = "SELECT component_id, document_id, document_seq, from_seq, to_seq \
             FROM assembly_ref_history WHERE assembly_id = $1 ORDER BY component_id, from_seq";
        match self {
            Self::Sqlite(db) => {
                sqlx::query_as(ROWS)
                    .bind(asm)
                    .fetch_all(&mut *db.reader().await.expect("a connection"))
                    .await
            }
            Self::Postgres(db) => {
                sqlx::query_as(ROWS)
                    .bind(asm)
                    .fetch_all(&mut *db.reader().await.expect("a connection"))
                    .await
            }
        }
        .unwrap_or_else(|e| panic!("{ROWS}: {e}"))
    }
}

/// A row of `assembly_ref_history`: component, document, document seq, `from_seq`, `to_seq`.
pub type RefHistory = (String, String, i64, i64, Option<i64>);

/// An assembly's `assembly_ref_history` rows, by component then `from_seq`, read with the test's
/// own database handle.
pub async fn history(server: &TestServer, asm: &str) -> Vec<RefHistory> {
    server.db.ref_history(asm).await
}

/// Asserts that an assembly's open history rows are exactly its `assembly_refs` rows, and that no
/// component has two open rows.
pub async fn history_matches(server: &TestServer, asm: &str) {
    let open: Vec<(String, String, i64)> = history(server, asm)
        .await
        .into_iter()
        .filter(|h| h.4.is_none())
        .map(|(c, d, s, _, _)| (c, d, s))
        .collect();
    let mut components: Vec<&String> = open.iter().map(|o| &o.0).collect();
    components.sort();
    components.dedup();
    assert_eq!(
        components.len(),
        open.len(),
        "a component with two open rows: {open:?}"
    );
    let refs: Vec<(String, String, i64)> = server
        .state
        .store
        .assembly_refs(asm)
        .await
        .expect("the references")
        .into_iter()
        .map(|r| (r.component_id, r.part_id, r.seq))
        .collect();
    assert_eq!(
        open, refs,
        "open history rows (left) and assembly_refs (right)"
    );
}

/// Opens the databases the settings name, as a server starts. This is the one place that decides
/// what a test runs against: SQLite at `settings.database_url`, or the PostgreSQL schema it names
/// (and, split, the directory's beside it, with the region added to it first).
async fn open_store(settings: &Settings, ext: &dyn Extensions) -> (TestDb, Option<PgStore>) {
    if settings.is_split() {
        add_region(settings, ext, "http://127.0.0.1:1").await;
    }
    let opened = oswx_server::admin::open_server(settings, ext)
        .await
        .expect("the test database opens");
    let db = match opened.region {
        oswx_server::admin::Db::Sqlite(db) => TestDb::Sqlite(db),
        oswx_server::admin::Db::Postgres(db) => TestDb::Postgres(db),
    };
    (db, opened.directory)
}

/// Adds or changes the settings' region in the directory.
async fn add_region(settings: &Settings, ext: &dyn Extensions, api_base: &str) {
    oswx_server::admin::region_add(settings, ext, &settings.region, None, api_base, None)
        .await
        .expect("the region is added");
}

/// The environment variable that says where the tests keep blobs and snapshots: `s3` for S3
/// ([`FakeS3`], or the real endpoint `OSWX_TEST_S3_URL` names); anything else, or unset, for a
/// folder.
const STORAGE_ENV: &str = "OSWX_TEST_STORAGE";

/// Whether the tests keep blobs and snapshots in S3 (`OSWX_TEST_STORAGE=s3`) rather than a folder.
pub fn on_s3() -> bool {
    std::env::var(STORAGE_ENV).is_ok_and(|v| v.trim().eq_ignore_ascii_case("s3"))
}

/// Where a test server keeps blobs and snapshots, as the test itself reaches it.
#[derive(Clone)]
pub enum TestStorage {
    /// A folder in the test's temporary directory.
    Local(PathBuf),
    /// A bucket: of the fake S3 server that is kept alive here, or of a real endpoint.
    S3 {
        blobs: Arc<S3Blobs>,
        fake: Option<Arc<FakeS3>>,
        /// How `blobs` reaches its bucket (to ask a real endpoint for its unfinished uploads).
        config: Arc<oswx_server::blobs::S3Config>,
    },
}

impl TestStorage {
    /// Every key in storage that starts with `prefix`, sorted. In a folder that includes temporary
    /// files (`.tmp-...`); on S3, one `.unfinished-upload/<n>` for what is left of multipart
    /// uploads that were neither completed nor aborted (when `prefix` is empty): on the fake, one
    /// for every part it holds; on a real endpoint, one for every upload under the storage's own
    /// key prefix that `ListMultipartUploads` answers.
    pub async fn stored_under(&self, prefix: &str) -> Vec<String> {
        let mut keys = match self {
            Self::Local(root) => {
                let mut keys = Vec::new();
                let mut todo = vec![root.clone()];
                while let Some(dir) = todo.pop() {
                    for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                        let path = entry.path();
                        if path.is_dir() {
                            todo.push(path);
                        } else if let Ok(inside) = path.strip_prefix(root) {
                            let parts: Vec<_> = inside
                                .components()
                                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                                .collect();
                            keys.push(parts.join("/"));
                        }
                    }
                }
                keys
            }
            Self::S3 {
                blobs,
                fake,
                config,
            } => {
                let mut keys = blobs.keys().await.expect("the test bucket lists its keys");
                let parts = match fake {
                    Some(fake) => fake.parts_held(),
                    None => unfinished_uploads(config)
                        .await
                        .expect("the test bucket lists its unfinished uploads"),
                };
                keys.extend((0..parts).map(|n| format!(".unfinished-upload/{n}")));
                keys
            }
        };
        keys.retain(|k| k.starts_with(prefix));
        keys.sort();
        keys
    }
}

/// Opens the blob storage the tests run against. This is the one place that decides it: the folder
/// the settings name, in the test's temporary directory, or S3 ([`on_s3`]).
async fn open_blobs(settings: &Settings, dir: &Path) -> (Arc<dyn Blobs>, TestStorage) {
    if !on_s3() {
        let local = LocalBlobs::new(&settings.storage_url).expect("the test storage folder");
        let storage = TestStorage::Local(local.root().to_path_buf());
        return (Arc::new(local), storage);
    }
    let (config, fake) = match real_s3() {
        Some(config) => (config, None),
        None => {
            let fake = Arc::new(FakeS3::start(dir).await);
            (fake.config(""), Some(fake))
        }
    };
    let blobs = Arc::new(
        S3Blobs::open(config.clone())
            .await
            .expect("the test bucket works"),
    );
    let storage = TestStorage::S3 {
        blobs: blobs.clone(),
        fake,
        config: Arc::new(config),
    };
    (blobs, storage)
}

impl TestServer {
    pub async fn start() -> Self {
        Self::start_with(|_| {}).await
    }

    /// Starts with the test settings changed by `f`.
    pub async fn start_with(f: impl FnOnce(&mut Settings)) -> Self {
        Self::start_custom(f, |_| {}).await
    }

    /// Starts with the settings changed by `settings`, then the state changed by `state` (to put in
    /// a test double, an extension or a manual clock).
    pub async fn start_custom(
        settings: impl FnOnce(&mut Settings),
        state: impl FnOnce(&mut AppState),
    ) -> Self {
        Self::start_inner(
            Arc::new(NoExtensions),
            Split::AsAsked,
            settings,
            state,
            new_journal,
        )
        .await
    }

    /// [`TestServer::start_with`] for a split server, whatever `OSWX_TEST_SPLIT` says. PostgreSQL
    /// only.
    pub async fn start_split(settings: impl FnOnce(&mut Settings)) -> Self {
        Self::start_split_ext(Arc::new(NoExtensions), settings).await
    }

    /// [`TestServer::start_custom`] for a split server.
    pub async fn start_split_custom(
        settings: impl FnOnce(&mut Settings),
        state: impl FnOnce(&mut AppState),
    ) -> Self {
        Self::start_inner(
            Arc::new(NoExtensions),
            Split::Own,
            settings,
            state,
            new_journal,
        )
        .await
    }

    /// [`TestServer::start_split`] with the extension `ext`.
    pub async fn start_split_ext(
        ext: Arc<dyn Extensions>,
        settings: impl FnOnce(&mut Settings),
    ) -> Self {
        Self::start_inner(ext, Split::Own, settings, |_| {}, new_journal).await
    }

    /// Starts with the extension `ext`: the database is opened with its migrations
    /// (`Db::open(&settings, ext)`) and `state.ext` is `ext`; `restart` and `second_node` keep it.
    pub async fn start_ext(ext: Arc<dyn Extensions>, settings: impl FnOnce(&mut Settings)) -> Self {
        Self::start_inner(ext, Split::AsAsked, settings, |_| {}, new_journal).await
    }

    /// [`TestServer::start_custom`], with the journal (when the test put in a store of its own) made
    /// by `journal` on that store.
    async fn start_inner(
        ext: Arc<dyn Extensions>,
        split: Split,
        settings: impl FnOnce(&mut Settings),
        state: impl FnOnce(&mut AppState),
        journal: impl FnOnce(&Arc<dyn Store>) -> JournalWriter,
    ) -> Self {
        let dir = Arc::new(TempDir::new().expect("a temporary directory"));
        let mut s = test_settings(dir.path());
        let mut schema = None;
        if on_postgres() {
            let made = PgSchema::create().await;
            s.database_url.clone_from(&made.url);
            s.database_pool = PG_POOL;
            schema = Some(made);
        }
        let split = match split {
            Split::AsAsked if !split_asked() => None,
            Split::AsAsked | Split::Own => {
                let mut made = PgSchema::create().await;
                made.empty_at_the_end = NOT_IN_A_DIRECTORY;
                Some((Arc::new(made), TEST_REGION))
            }
            Split::Shared(directory, region) => Some((directory, region)),
        };
        let directory_schema = split.map(|(directory, region)| {
            s.directory_database_url.clone_from(&directory.url);
            s.directory_secret = TEST_DIRECTORY_SECRET.to_owned();
            s.region = region.to_owned();
            schema
                .as_mut()
                .expect("a split server runs on PostgreSQL")
                .empty_at_the_end = NOT_IN_A_REGION;
            directory
        });
        let schema = schema.map(Arc::new);
        settings(&mut s);
        let (db, directory) = open_store(&s, ext.as_ref()).await;
        let (blobs, storage) = open_blobs(&s, dir.path()).await;
        let plain: Arc<dyn Store> = db.store();
        let mut app_state = AppState::new(s, plain.clone(), blobs);
        let providers = Arc::new(FakeProviders::default());
        app_state.oauth = providers.clone();
        app_state.ext = ext;
        if let Some(directory) = &directory {
            app_state.use_directory(directory.clone());
        }
        state(&mut app_state);
        if !std::ptr::addr_eq(Arc::as_ptr(&app_state.store), Arc::as_ptr(&plain)) {
            // The test put in a store of its own: the journal writes through it too.
            app_state.journal = journal(&app_state.store);
        }
        let store_kind = if std::ptr::addr_eq(Arc::as_ptr(&app_state.store), Arc::as_ptr(&plain)) {
            StoreKind::Plain
        } else {
            StoreKind::Custom
        };
        let databases = Databases {
            db,
            directory,
            schema,
            directory_schema,
        };
        Self::serve(app_state, providers, databases, store_kind, storage, dir).await
    }

    /// Starts with the test settings changed by `settings` and the store wrapped in a [`FlakyStore`],
    /// which is returned so the test can make it fail. It stays in place across `restart`.
    pub async fn start_flaky(settings: impl FnOnce(&mut Settings)) -> (Self, Arc<FlakyStore>) {
        Self::start_flaky_journal(settings, new_journal).await
    }

    /// [`TestServer::start_flaky`] with the journal writer `journal` makes on the flaky store (other
    /// batching or a shorter batch timeout). After `restart` the journal is the default one.
    pub async fn start_flaky_journal(
        settings: impl FnOnce(&mut Settings),
        journal: impl FnOnce(&Arc<dyn Store>) -> JournalWriter,
    ) -> (Self, Arc<FlakyStore>) {
        Self::start_flaky_full(settings, journal, |_| {}).await
    }

    /// [`TestServer::start_flaky_journal`], with the state then changed by `state` (room hooks, a
    /// blob double).
    pub async fn start_flaky_full(
        settings: impl FnOnce(&mut Settings),
        journal: impl FnOnce(&Arc<dyn Store>) -> JournalWriter,
        state: impl FnOnce(&mut AppState),
    ) -> (Self, Arc<FlakyStore>) {
        Self::start_flaky_split(Split::AsAsked, settings, journal, state).await
    }

    /// [`TestServer::start_flaky`] for a split server, whatever `OSWX_TEST_SPLIT` says.
    /// PostgreSQL only.
    pub async fn start_split_flaky(
        settings: impl FnOnce(&mut Settings),
    ) -> (Self, Arc<FlakyStore>) {
        Self::start_flaky_split(Split::Own, settings, new_journal, |_| {}).await
    }

    async fn start_flaky_split(
        split: Split,
        settings: impl FnOnce(&mut Settings),
        journal: impl FnOnce(&Arc<dyn Store>) -> JournalWriter,
        state: impl FnOnce(&mut AppState),
    ) -> (Self, Arc<FlakyStore>) {
        let mut handle = None;
        // The outbox is held from the start: its job commits (to claim its lease, every second),
        // and a test that shuts or fails commits means the requests' own.
        let mut held = None;
        // And a split server's reading of the directory's events, until the test waits for it
        // (`tailed`, `drained`).
        let mut tail_held = None;
        let mut server = Self::start_inner(
            Arc::new(NoExtensions),
            split,
            settings,
            |s| {
                let mut flaky = FlakyStore::new(s.store.clone());
                if s.directory.is_some() {
                    flaky.directory = Some(RwLock::new(s.accounts.clone()));
                }
                let flaky = Arc::new(flaky);
                handle = Some(flaky.clone());
                s.accounts = flaky.clone();
                s.store = flaky;
                state(s);
                held = s.room_hooks.outbox_hold.clone().try_write_owned().ok();
                if s.directory.is_some() {
                    tail_held = s.room_hooks.tail_hold.clone().try_write_owned().ok();
                }
            },
            journal,
        )
        .await;
        let flaky = handle.expect("the state function ran");
        server.store_kind = StoreKind::Flaky(flaky.clone());
        server.outbox_held = Mutex::new(held);
        server.tail_held = Mutex::new(tail_held);
        (server, flaky)
    }

    /// Runs one statement of the test's own against the test database, in its own transaction
    /// (to set up rows no route can make yet).
    pub async fn sql(&self, statement: &str) {
        self.db
            .execute(statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }

    /// [`TestServer::sql`] that answers the database's refusal instead of panicking.
    pub async fn try_sql(&self, statement: &str) -> anyhow::Result<()> {
        self.db.execute(statement).await
    }

    /// The database that holds the accounts: the directory of a split server, else the one.
    fn account_db(&self) -> TestDb {
        match &self.directory {
            Some(directory) => TestDb::Postgres(directory.clone()),
            None => self.db.clone(),
        }
    }

    /// [`TestServer::sql`] on the database that holds the accounts.
    pub async fn account_sql(&self, statement: &str) {
        self.account_db()
            .execute(statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }

    /// [`TestServer::scalar`] on the database that holds the accounts.
    pub async fn account_scalar<T>(&self, query: &str) -> T
    where
        T: Send
            + Unpin
            + for<'r> sqlx::Decode<'r, sqlx::Sqlite>
            + sqlx::Type<sqlx::Sqlite>
            + for<'r> sqlx::Decode<'r, sqlx::Postgres>
            + sqlx::Type<sqlx::Postgres>,
    {
        self.account_db().scalar(query).await
    }

    /// The one value a query of the test's own answers.
    pub async fn scalar<T>(&self, query: &str) -> T
    where
        T: Send
            + Unpin
            + for<'r> sqlx::Decode<'r, sqlx::Sqlite>
            + sqlx::Type<sqlx::Sqlite>
            + for<'r> sqlx::Decode<'r, sqlx::Postgres>
            + sqlx::Type<sqlx::Postgres>,
    {
        self.db.scalar(query).await
    }

    /// Stops the server and starts it again on the same database file and storage, as a new process
    /// would: the database is closed and opened again; in-memory state (rooms, the session cache)
    /// starts empty; settings, mailer, extensions and clock are kept, and so is a [`FlakyStore`]
    /// (around the reopened database). The port changes; use the new `base`.
    pub async fn restart(mut self) -> Self {
        self.shutdown().await;
        self.db.close().await;
        if let Some(directory) = &self.directory {
            directory.close().await;
        }
        let mut state = self.state.clone();
        state.hub = Hub::default();
        // (Its own board, and its own "publisher started" flag: a node starts its own.)
        state.online_board = Arc::default();
        state.sessions = Sessions::default();
        // (A new process has a purger of its own, which starts with what is still marked.)
        state.purger = oswx_server::purge::Purger::new(
            self.state.purger.chunk_rows(),
            oswx_server::purge::RETRY,
        );
        state.org_queue = oswx_server::org_queue::OrgQueue::default();
        // (Its own jobs: the first's stay with the first.)
        state.job_set = Arc::default();
        state.outbox = Arc::default();
        state.directory_index = Arc::default();
        state.directory_tail = Arc::default();
        let (db, directory) = open_store(&state.settings, state.ext.as_ref()).await;
        let reopened: Arc<dyn Store> = db.store();
        match &self.store_kind {
            StoreKind::Plain => {
                state.accounts = reopened.clone().account_store();
                state.store = reopened;
                if let Some(directory) = &directory {
                    state.use_directory(directory.clone());
                }
            }
            StoreKind::Flaky(flaky) => {
                flaky.set_inner(reopened);
                if let Some(directory) = &directory {
                    state.use_directory(directory.clone());
                    flaky.set_directory(state.accounts.clone());
                    state.accounts = flaky.clone();
                }
            }
            StoreKind::Custom => panic!("restart() cannot reopen a store the test put in itself"),
        }
        state.journal = new_journal(&state.store);
        state.node_id = oswx_server::store::new_id();
        state.cluster = state.cluster.renewed();
        state.node_task = Arc::default();
        state.limits = Arc::new(oswx_server::limits::Limits::with_secret(
            state.settings.sign_in_alarm,
            state.settings.limits_secret(),
        ));
        if self.own_port {
            Arc::make_mut(&mut state.settings).node_address = OWN_PORT.to_owned();
        }
        let providers = self.providers.clone();
        let databases = Databases {
            db,
            directory,
            schema: self.schema.clone(),
            directory_schema: self.directory_schema.clone(),
        };
        Self::serve(
            state,
            providers,
            databases,
            self.store_kind.clone(),
            self.storage.clone(),
            self.dir.clone(),
        )
        .await
    }

    /// A second server on the **same database** (and storage, directory and clock): the first's
    /// settings changed by `settings`, its own store opened on that database, journal, node id,
    /// hub, sessions, purger, queues, limits and port. Its cluster is the first's
    /// ([`Cluster::renewed`]: the same bus, the node task not started) and it keeps the first's
    /// fake OAuth providers, mailer and extensions. On SQLite it is a second pool on the same file,
    /// fit only for tests that say so.
    pub async fn second_node(&self, settings: impl FnOnce(&mut Settings)) -> TestServer {
        self.second_node_custom(settings, |_| {}).await
    }

    /// [`TestServer::second_node`] with the state then changed by `state` (a bus of its own, a
    /// clock, a store double) before it serves.
    pub async fn second_node_custom(
        &self,
        settings: impl FnOnce(&mut Settings),
        state_fn: impl FnOnce(&mut AppState),
    ) -> TestServer {
        self.second_node_with(self.state.ext.clone(), settings, state_fn)
            .await
    }

    /// [`TestServer::second_node`] with an extension instance of its own (as a second process has:
    /// memory of its own), whose migrations the database has had too.
    pub async fn second_node_ext(
        &self,
        ext: Arc<dyn Extensions>,
        settings: impl FnOnce(&mut Settings),
    ) -> TestServer {
        self.second_node_with(ext, settings, |_| {}).await
    }

    async fn second_node_with(
        &self,
        ext: Arc<dyn Extensions>,
        settings: impl FnOnce(&mut Settings),
        state_fn: impl FnOnce(&mut AppState),
    ) -> TestServer {
        let mut s = (*self.state.settings).clone();
        if self.own_port {
            s.node_address = OWN_PORT.to_owned();
        }
        settings(&mut s);
        let (db, directory) = open_store(&s, ext.as_ref()).await;
        let mut state = self.state.clone();
        state.ext = ext;
        state.store = db.store();
        state.accounts = state.store.clone().account_store();
        state.journal = new_journal(&state.store);
        state.node_id = oswx_server::store::new_id();
        state.cluster = self.state.cluster.renewed();
        state.node_task = Arc::default();
        state.hub = Hub::default();
        // (Its own board, and its own "publisher started" flag: a node starts its own.)
        state.online_board = Arc::default();
        state.sessions = Sessions::default();
        // (After the node's own hub and sessions: the grace is theirs.)
        if let Some(directory) = &directory {
            state.use_directory(directory.clone());
        }
        state.purger = oswx_server::purge::Purger::new(
            self.state.purger.chunk_rows(),
            oswx_server::purge::RETRY,
        );
        state.org_queue = oswx_server::org_queue::OrgQueue::default();
        // (Its own jobs: the first's stay with the first.)
        state.job_set = Arc::default();
        state.outbox = Arc::default();
        state.directory_index = Arc::default();
        state.directory_tail = Arc::default();
        state.after_commits = Arc::default();
        state.http = Arc::default();
        state.mail = Arc::new(oswx_server::mail::MailSends::new(s.max_mail_sends));
        state.room_hooks = Arc::default();
        // With a secret for the limits the node derives its key from it, as a real one does;
        // without one it takes the first's (nodes of a real cluster always have a secret).
        state.limits = Arc::new(if s.limits_secret().is_empty() {
            self.state.limits.sharing_key(s.sign_in_alarm)
        } else {
            oswx_server::limits::Limits::with_secret(s.sign_in_alarm, s.limits_secret())
        });
        // (Its own upload quotas and export slots: they are memory of one process.)
        state.uploads = Arc::new(oswx_server::uploads::Uploads::new(
            s.upload_memory,
            state.blobs.upload_memory(),
            s.max_blob_uploads_per_org,
            s.max_blob_uploads_per_user,
        ));
        state.exports = Arc::new(oswx_server::export::Exports::from_settings(&s));
        state.settings = Arc::new(s);
        state_fn(&mut state);
        let databases = Databases {
            db,
            directory,
            schema: self.schema.clone(),
            directory_schema: self.directory_schema.clone(),
        };
        Self::serve(
            state,
            self.providers.clone(),
            databases,
            StoreKind::Plain,
            self.storage.clone(),
            self.dir.clone(),
        )
        .await
    }

    /// Points this node's row at `address` (the row is read from `live_nodes`, changed, and
    /// registered again), for a test that makes the node unreachable for the others.
    pub async fn set_node_address(&self, address: &str) {
        let store = &self.state.store;
        let mut row = store
            .live_nodes(0.0)
            .await
            .expect("the nodes are listed")
            .into_iter()
            .find(|n| n.node_id == self.state.node_id)
            .expect("the node has a row");
        row.address = address.to_owned();
        store.register_node(&row).await.expect("the row is written");
    }

    /// Two nodes on one database and one bus ([`clustered`], then `settings`, on both): the first
    /// and `second_node` of it. On PostgreSQL each node has a [`PgBus`] of its own on the test's
    /// channel ([`test_channel`]), as two machines would; on SQLite the two share one `LocalBus`.
    /// Returns once both buses listen and both nodes' rows are live.
    pub async fn start_cluster(settings: impl FnOnce(&mut Settings)) -> (TestServer, TestServer) {
        let (first, second, _) =
            Self::start_cluster_ext(Arc::new(NoExtensions), Arc::new(NoExtensions), settings).await;
        (first, second)
    }

    /// [`TestServer::start_cluster`] with an extension instance for each node (as two processes
    /// have: memory of their own). Also returns the nodes' [`PgBus`]es, the first's first (none on
    /// SQLite), for a test that breaks one's connection.
    pub async fn start_cluster_ext(
        first_ext: Arc<dyn Extensions>,
        second_ext: Arc<dyn Extensions>,
        settings: impl FnOnce(&mut Settings),
    ) -> (TestServer, TestServer, Vec<Arc<PgBus>>) {
        let mut settings = Some(settings);
        let mut buses = Vec::new();
        let first = Self::start_inner(
            first_ext,
            Split::AsAsked,
            |s| {
                clustered(s);
                (settings.take().expect("called once"))(s);
            },
            |state| buses.extend(pg_bus_for(state)),
            new_journal,
        )
        .await;
        // (The settings of the first are the second's: `second_node` starts from them.)
        let second = first
            .second_node_with(second_ext, clustered, |state| {
                buses.extend(pg_bus_for(state))
            })
            .await;
        for bus in &buses {
            bus.listening(oswx_server::pgbus::LISTEN_WAIT)
                .await
                .expect("the node's bus listens");
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let live = first
                .state
                .store
                .live_nodes(0.0)
                .await
                .expect("the nodes are listed");
            let both = [&first, &second]
                .iter()
                .all(|n| live.iter().any(|row| row.node_id == n.state.node_id));
            if both {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "both nodes' rows are live"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (first, second, buses)
    }

    async fn serve(
        state: AppState,
        providers: Arc<FakeProviders>,
        databases: Databases,
        store_kind: StoreKind,
        storage: TestStorage,
        dir: Arc<TempDir>,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let base = format!("http://{}", listener.local_addr().expect("an address"));
        let mut state = state;
        // (Before the app starts, so that the node registers the port it listens on.)
        let own_port = state.settings.node_address == OWN_PORT;
        if own_port {
            Arc::make_mut(&mut state.settings)
                .node_address
                .clone_from(&base);
        }
        let (stop, stopped) = oneshot::channel::<()>();
        let serving = state.clone();
        let task = tokio::spawn(async move {
            // As the binary serves: the same loop, limits and orderly stop.
            oswx_server::serve::serve(listener, serving, async {
                let _ = stopped.await;
            })
            .await;
        });
        // (The region's address is where this server turned out to listen.)
        if state.directory.is_some() {
            add_region(&state.settings, state.ext.as_ref(), &base).await;
        }
        let Databases {
            db,
            directory,
            schema,
            directory_schema,
        } = databases;
        Self {
            base,
            state,
            providers,
            db,
            store_kind,
            storage,
            dir,
            directory,
            schema,
            directory_schema,
            own_port,
            stop: Some(stop),
            task: Some(task),
            outbox_held: Mutex::default(),
            tail_held: Mutex::default(),
        }
    }

    /// Kills the node as far as one process can, in this order: its serve task is aborted and
    /// awaited (before the stop sender drops, which would be an orderly stop), its node task is
    /// aborted, its bus is stopped ([`PgBus::stop`]), its rooms leave the hub with no word to
    /// anybody ([`Hub::fence_silently`]: no 4410, no close frame), and its database is closed (the
    /// store's pools, the journal's included). No drain, no snapshot, no lease released, no row
    /// marked stopped. What it had in flight is committed or it is not; the other nodes take its
    /// documents after `dead_after`. The value is then dropped, whose second close of the pools
    /// does no harm.
    ///
    /// A client connected straight to the node sees nothing end: its socket stays open and
    /// silent (see the zombies below). A test that wants a client to see the death cuts its
    /// [`TcpCut`] first (a reset, no close frame; or [`TcpCut::blackhole`] for none at all).
    ///
    /// What stays running, because nothing here can reach it: the WebSocket tasks the upgrade
    /// spawned outside serve's own set (their sockets stay open), the rooms and the journal writer
    /// (their handles leaked: see [`Hub::fence_silently`], so no room closes its connections; one
    /// still loading at the crash is closed 4410 when ready), the purger and the online publisher
    /// (which can still try to `NOTIFY`, though the bus's connections are gone). None can
    /// write to the database any more: its pools are closed, and every journal write is fenced by
    /// the lease epoch. A pool close waits for connections that are checked out, so a journal
    /// transaction in flight finishes rather than dying.
    pub async fn crash(mut self) {
        // (Serve first, and awaited: a dropped `stop` sender is an orderly stop to it.)
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        let node = self
            .state
            .node_task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(node) = node {
            node.abort();
            let _ = node.await;
        }
        self.state.cluster.bus().stop();
        self.state.hub.fence_silently();
        self.db.close().await;
        if let Some(directory) = &self.directory {
            directory.close().await;
        }
        self.stop.take();
    }

    /// Stops the server as a signal stops the binary: it stops accepting and shuts the state down
    /// (the hub, then the journal, which writes what it has queued), within the settings'
    /// `shutdown_timeout`. Whatever that left undone is then waited for without a limit. The
    /// databases stay until the value is dropped.
    pub async fn shutdown(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let abort = task.abort_handle();
            if tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .is_err()
            {
                abort.abort();
            }
        }
        self.state.shutdown().await;
    }

    /// Waits until everything that was deleted has been removed from the database and storage
    /// (the purger has nothing left to do).
    pub async fn purged(&self) {
        tokio::time::timeout(Duration::from_secs(60), self.state.purger.idle())
            .await
            .expect("the purger finishes");
    }

    /// Stops the outbox's job from delivering anything until [`TestServer::release_outbox`] (a
    /// run in progress is waited for first), so that a test can look at the rows.
    pub async fn hold_outbox(&self) {
        let guard = self
            .state
            .room_hooks
            .outbox_hold
            .clone()
            .write_owned()
            .await;
        *self
            .outbox_held
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(guard);
    }

    /// Lets the job that reads the directory's events run.
    fn release_tail(&self) {
        self.tail_held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }

    /// Lets the outbox's job deliver again.
    pub fn release_outbox(&self) {
        self.outbox_held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }

    /// Waits (10 s at most) until every readable `event` row of the outbox has been delivered,
    /// and, on a split server, every row for the directory's index applied and every event of
    /// the directory read by this region.
    pub async fn drained(&self) {
        self.release_tail();
        let delivered = async {
            // (Each job makes work for the other: looked at until both are done at once.)
            while !(self.outbox_empty().await
                && self.caught_up().await
                && self.outbox_empty().await)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(10), delivered)
            .await
            .is_err()
        {
            panic!(
                "the outbox is not drained: outbox empty {}, events read {}",
                self.outbox_empty().await,
                self.caught_up().await
            );
        }
    }

    /// Waits (10 s at most) until this region has applied every event of the directory. At once
    /// with one database.
    pub async fn tailed(&self) {
        self.release_tail();
        let read = async {
            while !self.caught_up().await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .expect("the region reads the directory's events");
    }

    async fn outbox_empty(&self) -> bool {
        let rows = self
            .db
            .store()
            .outbox_after(&["event", "member", "org", "account_region"], 0, 10_000)
            .await
            .expect("the outbox is read");
        !rows
            .iter()
            .any(|row| row.kind != "event" || oswx_server::outbox::readable(row))
    }

    async fn caught_up(&self) -> bool {
        if self.directory.is_none() {
            return true;
        }
        let newest: i64 = self
            .account_scalar("SELECT COALESCE(MAX(id), 0) FROM directory_events")
            .await;
        let read: i64 = self
            .scalar("SELECT COALESCE(MAX(last_id), 0) FROM directory_cursor")
            .await;
        read >= newest
    }

    /// The test database as this server opened it.
    pub fn db(&self) -> &TestDb {
        &self.db
    }

    /// `base` + `path`.
    pub fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// Starts with a mail server configured, and a [`MemoryMailer`] in its place that the test reads.
    pub async fn start_mailing(settings: impl FnOnce(&mut Settings)) -> (Self, Arc<MemoryMailer>) {
        let mailer = Arc::new(MemoryMailer::new(true));
        let kept = mailer.clone();
        let server = Self::start_custom(
            |s| {
                s.smtp_host = "127.0.0.1".into();
                s.smtp_from = "collab@example.org".into();
                settings(s);
            },
            |s| s.mailer = kept,
        )
        .await;
        (server, mailer)
    }

    /// Sends a request with an optional bearer token and JSON body; answers the status and the JSON
    /// body (`Null` for an empty one).
    pub async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = reqwest::Client::new().request(method, self.url(path));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.expect("the request is answered");
        let status = response.status();
        let text = response.text().await.expect("a body");
        let body = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).unwrap_or_else(|e| panic!("not JSON ({e}): {text}"))
        };
        (status, body)
    }

    pub async fn get(&self, path: &str, token: Option<&str>) -> (StatusCode, Value) {
        self.call(reqwest::Method::GET, path, token, None).await
    }

    pub async fn post(&self, path: &str, token: Option<&str>, body: Value) -> (StatusCode, Value) {
        self.call(reqwest::Method::POST, path, token, Some(body))
            .await
    }

    pub async fn patch(&self, path: &str, token: Option<&str>, body: Value) -> (StatusCode, Value) {
        self.call(reqwest::Method::PATCH, path, token, Some(body))
            .await
    }

    pub async fn put(&self, path: &str, token: Option<&str>, body: Value) -> (StatusCode, Value) {
        self.call(reqwest::Method::PUT, path, token, Some(body))
            .await
    }

    pub async fn delete(&self, path: &str, token: Option<&str>) -> (StatusCode, Value) {
        self.call(reqwest::Method::DELETE, path, token, None).await
    }

    /// Registers an account with an invite token (password [`PASSWORD`], named `name` or the
    /// address's local part) and answers its token and id; panics unless the server answers 201.
    pub async fn register_invited(
        &self,
        email: &str,
        name: Option<&str>,
        invite: &str,
    ) -> (Token, Id) {
        let name = name.unwrap_or_else(|| email.split('@').next().unwrap_or_default());
        let (status, body) = self
            .post(
                "/api/auth/register",
                None,
                json!({"email": email, "password": PASSWORD, "name": name, "invite": invite}),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        (
            body["token"].as_str().expect("a token").to_owned(),
            body["user"]["id"].as_str().expect("an id").to_owned(),
        )
    }

    /// Registers an account (password [`PASSWORD`], name the address's local part) and answers its
    /// token and id; panics unless the server answers 201.
    pub async fn register(&self, email: &str) -> (Token, Id) {
        self.register_with(email, PASSWORD).await
    }

    /// [`TestServer::register`] with another password.
    pub async fn register_with(&self, email: &str, password: &str) -> (Token, Id) {
        let name = email.split('@').next().unwrap_or_default();
        let (status, body) = self
            .post(
                "/api/auth/register",
                None,
                json!({"email": email, "password": password, "name": name}),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        (
            body["token"].as_str().expect("a token").to_owned(),
            body["user"]["id"].as_str().expect("an id").to_owned(),
        )
    }

    /// Signs in and answers the token; panics unless the server answers 200.
    pub async fn login(&self, email: &str, password: &str) -> Token {
        let (status, body) = self
            .post(
                "/api/auth/login",
                None,
                json!({"email": email, "password": password}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["token"].as_str().expect("a token").to_owned()
    }
}

/// A node of the cluster that the test plays by hand: a live row that beats every 200 ms (a task,
/// stopped when this is dropped) and, once told to, holds documents. Its address is whatever the test
/// says, so a test can point the other nodes at a holder that does not exist, or at a [`TcpCut`].
///
/// Its address and state are fixed at [`FakeNode::start`]: the heartbeat re-registers the row.
pub struct FakeNode {
    pub node_id: String,
    store: Arc<dyn Store>,
    clock: oswx_server::Clock,
    dead_after: f64,
    beating: JoinHandle<()>,
}

impl FakeNode {
    /// Registers `node_id` at `address` as a live node of `server`'s database and starts its beat.
    pub async fn start(server: &TestServer, node_id: &str, address: &str) -> FakeNode {
        let store = server.state.store.clone();
        let clock = server.state.cluster.timing().clock.clone();
        let dead_after = server.state.settings.node_dead_after;
        let now = clock.now();
        let row = NodeRow {
            node_id: node_id.to_owned(),
            address: address.to_owned(),
            state: oswx_server::cluster::LIVE.to_owned(),
            started_at: now,
            seen_at: now,
            dead_after,
        };
        store.register_node(&row).await.expect("the node registers");
        let beating = {
            let (store, clock) = (store.clone(), clock.clone());
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    let _ = store.refresh_node(&row, &clock).await;
                }
            })
        };
        FakeNode {
            node_id: node_id.to_owned(),
            store,
            clock,
            dead_after,
            beating,
        }
    }

    /// Takes the room lease of `doc` for this node.
    pub async fn hold(&self, doc: &str) {
        oswx_server::lease::acquire(
            self.store.as_ref(),
            doc,
            &self.node_id,
            self.clock.now(),
            self.dead_after,
        )
        .await
        .expect("the fake node takes the lease");
    }

    /// Stops the heartbeat: the row lapses after `dead_after`.
    pub fn stop_beating(&self) {
        self.beating.abort();
    }
}

impl Drop for FakeNode {
    fn drop(&mut self) {
        self.beating.abort();
    }
}

/// A crash between two nodes, for tests: a listener that copies bytes both ways to a server, and
/// that on [`TcpCut::cut`] drops every connection it carries at once (no close frame; a zero linger,
/// so the peer sees a reset) and refuses new ones. A test points the holder's node row at it
/// ([`TestServer::set_node_address`]) to make the holder vanish for the relay alone.
pub struct TcpCut {
    addr: std::net::SocketAddr,
    cut: tokio::sync::watch::Sender<bool>,
    hole: tokio::sync::watch::Sender<bool>,
    slam: tokio::sync::watch::Sender<bool>,
    accepting: Mutex<Option<JoinHandle<()>>>,
}

impl TcpCut {
    /// Listens on `127.0.0.1:0` and carries every connection to `target_base`
    /// (`http://127.0.0.1:<port>`).
    pub fn start(target_base: &str) -> TcpCut {
        let target = target_base
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_owned();
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
        std_listener.set_nonblocking(true).expect("non-blocking");
        let addr = std_listener.local_addr().expect("an address");
        let listener = tokio::net::TcpListener::from_std(std_listener).expect("a listener");
        let (cut, cuts) = tokio::sync::watch::channel(false);
        let (hole, holes) = tokio::sync::watch::channel(false);
        let (slam, slams) = tokio::sync::watch::channel(false);
        // (The task owns the listener: when it ends, the listener is closed.)
        let accepting = tokio::spawn(async move {
            let mut stopped = cuts.clone();
            loop {
                let accepted = tokio::select! {
                    accepted = listener.accept() => accepted,
                    _ = stopped.changed() => return,
                };
                let Ok((client, _)) = accepted else { continue };
                let (cuts, holes) = (cuts.clone(), holes.clone());
                tokio::spawn(carry(client, target.clone(), cuts, holes, slams.clone()));
            }
        });
        TcpCut {
            addr,
            cut,
            hole,
            slam,
            accepting: Mutex::new(Some(accepting)),
        }
    }

    /// `http://127.0.0.1:<port>`.
    pub fn base(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// A silent death (power loss, a partition): every connection it carries stops being copied,
    /// in both directions, and none is ended or reset; new ones are accepted and never answered.
    /// [`TcpCut::cut`] (or dropping this) ends them afterwards.
    pub fn blackhole(&self) {
        let _ = self.hole.send(true);
    }

    /// Ends every connection it carries, and from now on takes new ones and closes them at once
    /// (a proxy whose server is gone).
    pub fn slam(&self) {
        let _ = self.slam.send(true);
    }

    /// Drops every connection at once, with a reset, and refuses new ones: when this returns the
    /// listener is closed.
    pub async fn cut(&self) {
        let _ = self.cut.send(true);
        let accepting = self
            .accepting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(accepting) = accepting {
            let _ = accepting.await;
        }
    }
}

impl Drop for TcpCut {
    fn drop(&mut self) {
        let _ = self.cut.send(true);
        if let Some(accepting) = self
            .accepting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            accepting.abort();
        }
    }
}

/// One connection of a [`TcpCut`]: bytes both ways until either side ends or the cut comes (or the
/// black hole, which keeps both ends open and copies nothing).
async fn carry(
    mut client: tokio::net::TcpStream,
    target: String,
    mut cuts: tokio::sync::watch::Receiver<bool>,
    mut holes: tokio::sync::watch::Receiver<bool>,
    mut slams: tokio::sync::watch::Receiver<bool>,
) {
    if *slams.borrow() {
        return;
    }
    if *cuts.borrow() {
        let _ = client.set_zero_linger();
        return;
    }
    if *holes.borrow() {
        // (Accepted and never answered, until the cut.)
        let _ = cuts.wait_for(|cut| *cut).await;
        let _ = client.set_zero_linger();
        return;
    }
    let connected = tokio::select! {
        _ = cuts.wait_for(|cut| *cut) => {
            let _ = client.set_zero_linger();
            return;
        }
        connected = tokio::net::TcpStream::connect(&target) => connected,
    };
    let Ok(mut upstream) = connected else {
        return;
    };
    tokio::select! {
        _ = tokio::io::copy_bidirectional(&mut client, &mut upstream) => {}
        () = async { let _ = slams.wait_for(|slam| *slam).await; } => {}
        () = async { let _ = cuts.wait_for(|cut| *cut).await; } => {
            // (A zero linger makes dropping a socket reset it instead of closing it in order.)
            let _ = client.set_zero_linger();
            let _ = upstream.set_zero_linger();
        }
        () = async { let _ = holes.wait_for(|hole| *hole).await; } => {
            // (Nothing is copied from here on, and neither socket is ended: they are held until the cut.)
            let _ = cuts.wait_for(|cut| *cut).await;
            let _ = client.set_zero_linger();
            let _ = upstream.set_zero_linger();
        }
    }
}

/// A journal writer on `store` with the server's batch settings.
pub fn new_journal(store: &Arc<dyn Store>) -> JournalWriter {
    JournalWriter::start(store.clone(), journal::MAX_BATCH, journal::MAX_WAIT)
}

/// Waits `d`, and not at all when it is zero (a zero-length tokio sleep still waits for the next
/// timer tick, which on the journal's commit path costs every batch milliseconds).
pub async fn pause(d: Duration) {
    if !d.is_zero() {
        tokio::time::sleep(d).await;
    }
}

/// The password [`TestServer::register`] gives accounts.
pub const PASSWORD: &str = "correct horse";

/// What `tracing` wrote on one thread while a [`LogCapture`] was alive there.
type LogBuffer = Arc<Mutex<Vec<u8>>>;

thread_local! {
    /// The buffer of this thread's live [`LogCapture`], if any.
    static CAPTURING: std::cell::RefCell<Option<LogBuffer>> = const { std::cell::RefCell::new(None) };
}

/// The global subscriber's writer: whatever this thread's [`LogCapture`] collects, or nowhere.
struct ThisThread(Option<LogBuffer>);

impl std::io::Write for ThisThread {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Some(b) = &self.0 {
            b.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend_from_slice(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct ToThisThread;

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for ToThisThread {
    type Writer = ThisThread;

    fn make_writer(&'a self) -> ThisThread {
        ThisThread(CAPTURING.with(|c| c.borrow().clone()))
    }
}

/// Captures every `tracing` event, at every level, emitted on this thread while it is alive. A
/// `#[tokio::test]` runs the test, its server and its client on one thread, so that is everything
/// the server logs (except on the blocking pool, which logs nothing).
///
/// The subscriber is global (one per test binary, installed by the first capture) and writes to the
/// capturing thread's buffer. A scoped default subscriber (`tracing::subscriber::set_default`) is
/// not used: `tracing` caches per call site whether anyone listens, and a call site first reached by
/// a test thread without one can stay switched off for the thread that has one.
pub struct LogCapture {
    buffer: LogBuffer,
}

impl LogCapture {
    pub fn start() -> Self {
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            let subscriber = tracing_subscriber::fmt()
                .with_writer(ToThisThread)
                .with_max_level(tracing::Level::TRACE)
                .finish();
            tracing::subscriber::set_global_default(subscriber)
                .expect("no other global subscriber in the tests");
        });
        let buffer = LogBuffer::default();
        CAPTURING.with(|c| *c.borrow_mut() = Some(buffer.clone()));
        Self { buffer }
    }

    /// Everything captured so far.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.buffer.lock().unwrap_or_else(PoisonError::into_inner))
            .into_owned()
    }

    /// Panics if any captured line contains one of `secrets` (or if nothing was captured at all,
    /// which would make the check meaningless).
    pub fn assert_never_logged(&self, secrets: &[&str]) {
        let text = self.text();
        assert!(!text.is_empty(), "nothing was captured");
        for secret in secrets {
            assert!(!secret.is_empty());
            if let Some(line) = text.lines().find(|l| l.contains(secret)) {
                panic!("a secret was logged: {line}");
            }
        }
    }
}

impl Drop for LogCapture {
    fn drop(&mut self) {
        CAPTURING.with(|c| *c.borrow_mut() = None);
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
        // Close the database before the temporary directory is removed (Windows will not delete
        // open files). `Drop` cannot await, and the test's runtime is busy running this, so the
        // closing runs on a runtime of its own on another thread.
        let db = self.db.clone();
        let directory = self.directory.clone();
        std::thread::scope(|s| {
            s.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("a runtime to close the database");
                rt.block_on(async {
                    let _ = tokio::time::timeout(Duration::from_secs(5), db.close()).await;
                    if let Some(directory) = directory {
                        let _ =
                            tokio::time::timeout(Duration::from_secs(5), directory.close()).await;
                    }
                });
            });
        });
    }
}

/// A store that delegates to a real one and can be told to fail, for the paths a working database
/// never takes. Every [`Store`] method delegates; add yours when you add one to the trait.
pub struct FlakyStore {
    inner: RwLock<Arc<dyn Store>>,
    /// The accounts, when they are not `inner`'s (a split server's).
    directory: Option<RwLock<Arc<dyn AccountStore>>>,
    fail_health: AtomicBool,
    fail_commit: Arc<AtomicBool>,
    fail_reverted_by: Arc<AtomicBool>,
    fail_head_writes: Arc<AtomicBool>,
    fail_outbox_inserts: Arc<AtomicBool>,
    commit_then_fail: Arc<AtomicBool>,
    fail_document_insert: Arc<AtomicUsize>,
    fail_document_reads: AtomicBool,
    project_read_delay: Mutex<Duration>,
    fail_project_reads: AtomicBool,
    panic_on_begin: AtomicBool,
    hang_commit: Arc<AtomicBool>,
    begins: AtomicUsize,
    refuse_change: Arc<Mutex<Option<String>>>,
    refuse_server_change: Arc<AtomicBool>,
    change_lookups: AtomicUsize,
    lookup_delay: Mutex<Duration>,
    duplicate_inserts: Arc<AtomicUsize>,
    /// The order change-id lookups ended and undo targets were asked for in.
    lookup_log: Mutex<Vec<&'static str>>,
    /// Set: the next change-id lookup only parks at [`FlakyStore::next_lookup_gate`].
    hold_next_lookup: AtomicBool,
    preloads: AtomicUsize,
    preload_delay: Mutex<Duration>,
    commit_delay: Arc<Mutex<Duration>>,
    /// Shut: every top-level `commit` parks here (before it commits) until opened.
    pub commit_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every `set_org_name` parks here (a request then holds its organisation's row lock).
    pub org_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every `insert_user` parks here (a registration has then counted the accounts).
    pub user_gate: Arc<oswx_server::room::Gate>,
    /// Holds [`AccountTx::try_lock_user`] while shut.
    pub try_lock_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every `empty_account` parks here (an account's deletion then holds its locks).
    pub erase_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every `release_room_lease` parks here (before it runs) until opened.
    pub release_gate: Arc<oswx_server::room::Gate>,
    /// How many `release_room_lease` calls have returned.
    pub releases_done: AtomicUsize,
    /// Shut: every `refresh_node` (a node registering again) parks here before it writes its row.
    pub refresh_gate: Arc<oswx_server::room::Gate>,
    /// Set: every `insert_oauth_identity` inserts its row twice, so that the database refuses the
    /// second as a duplicate key (a sign-in that meets a taken key on every try).
    duplicate_identities: Arc<AtomicBool>,
    /// Shut: every `mark_org_deleted` parks here once it has marked (a deletion then holds the
    /// rows of the organisation's documents).
    pub mark_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every [`Store::snapshot_at_or_before`] parks here (a room load has then its lease and
    /// its head, and is not yet in the hub).
    pub snapshot_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every `set_document_head` parks here (the journal has then locked and written what a
    /// batch writes, and not yet committed).
    pub head_gate: Arc<oswx_server::room::Gate>,
    /// How long a top-level `commit` is waited for before an error is reported in its place
    /// (the commit itself goes on in the database).
    commit_patience: Arc<Mutex<Option<Duration>>>,
    /// Shut: every [`Store::parts_by_ids`] parks here, after it has read its answer, until opened.
    pub parts_gate: Arc<oswx_server::room::Gate>,
    /// Shut: reads of a change by seq and of an undo target park here until opened.
    pub history_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every [`Store::deleted_orgs`] (the purger's list of organisations) parks here.
    pub list_orgs_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every [`Store::change_seq_by_client`] (a room's change-id lookup) parks here, once
    /// counted.
    pub lookup_gate: Arc<oswx_server::room::Gate>,
    /// Where the one change-id lookup [`FlakyStore::hold_next_lookup`] picked parks until opened.
    pub next_lookup_gate: Arc<oswx_server::room::Gate>,
    /// Shut: every [`Store::begin_journal`] (a journal batch, a lease) parks here before it opens
    /// its transaction. (REST transactions do not pass it.)
    pub journal_gate: Arc<oswx_server::room::Gate>,
    /// How many times `replace_assembly_refs` ran (in a transaction or savepoint).
    ref_writes: Arc<AtomicUsize>,
    fail_rate_counts: Arc<AtomicBool>,
    /// How many `sign_in_network_known` reads and C1 `count_failed_sign_in` updates ran.
    known_reads: Arc<AtomicUsize>,
    c1_counts: Arc<AtomicUsize>,
    /// How many times [`Store::nested_states`] was asked.
    nested_reads: AtomicUsize,
    fail_part_reads: AtomicBool,
    fail_deleted_projects: AtomicBool,
    fail_heartbeats: AtomicBool,
    fail_node_reads: AtomicBool,
    hang_heartbeats: AtomicBool,
    heartbeat_commit_delay: Mutex<Duration>,
    deleted_projects_calls: AtomicUsize,
    /// How many [`Store`] calls were made (each goes through `inner`; transactions count once).
    calls: AtomicUsize,
    /// The token hashes [`AccountStore::session_by_hash`] never answers for.
    hung_sessions: Mutex<Vec<String>>,
}

impl FlakyStore {
    pub fn new(inner: Arc<dyn Store>) -> Self {
        Self {
            inner: RwLock::new(inner),
            directory: None,
            hung_sessions: Mutex::new(Vec::new()),
            fail_health: AtomicBool::new(false),
            fail_commit: Arc::new(AtomicBool::new(false)),
            fail_reverted_by: Arc::new(AtomicBool::new(false)),
            fail_head_writes: Arc::new(AtomicBool::new(false)),
            fail_outbox_inserts: Arc::new(AtomicBool::new(false)),
            project_read_delay: Mutex::new(Duration::ZERO),
            commit_then_fail: Arc::new(AtomicBool::new(false)),
            fail_document_insert: Arc::new(AtomicUsize::new(0)),
            fail_document_reads: AtomicBool::new(false),
            fail_project_reads: AtomicBool::new(false),
            panic_on_begin: AtomicBool::new(false),
            hang_commit: Arc::new(AtomicBool::new(false)),
            begins: AtomicUsize::new(0),
            refuse_change: Arc::new(Mutex::new(None)),
            refuse_server_change: Arc::new(AtomicBool::new(false)),
            change_lookups: AtomicUsize::new(0),
            lookup_delay: Mutex::new(Duration::ZERO),
            duplicate_inserts: Arc::new(AtomicUsize::new(0)),
            lookup_log: Mutex::new(Vec::new()),
            hold_next_lookup: AtomicBool::new(false),
            preloads: AtomicUsize::new(0),
            preload_delay: Mutex::new(Duration::ZERO),
            commit_delay: Arc::new(Mutex::new(Duration::ZERO)),
            commit_gate: Arc::default(),
            head_gate: Arc::default(),
            snapshot_gate: Arc::default(),
            user_gate: Arc::default(),
            try_lock_gate: Arc::default(),
            erase_gate: Arc::default(),
            release_gate: Arc::default(),
            releases_done: AtomicUsize::new(0),
            refresh_gate: Arc::default(),
            duplicate_identities: Arc::default(),
            mark_gate: Arc::default(),
            org_gate: Arc::default(),
            commit_patience: Arc::default(),
            parts_gate: Arc::default(),
            history_gate: Arc::default(),
            list_orgs_gate: Arc::default(),
            lookup_gate: Arc::default(),
            next_lookup_gate: Arc::default(),
            journal_gate: Arc::default(),
            ref_writes: Arc::new(AtomicUsize::new(0)),
            fail_rate_counts: Arc::new(AtomicBool::new(false)),
            known_reads: Arc::new(AtomicUsize::new(0)),
            c1_counts: Arc::new(AtomicUsize::new(0)),
            nested_reads: AtomicUsize::new(0),
            fail_part_reads: AtomicBool::new(false),
            fail_deleted_projects: AtomicBool::new(false),
            fail_heartbeats: AtomicBool::new(false),
            fail_node_reads: AtomicBool::new(false),
            hang_heartbeats: AtomicBool::new(false),
            heartbeat_commit_delay: Mutex::new(Duration::ZERO),
            deleted_projects_calls: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
        }
    }

    /// How many [`Store`] calls (reads, and `begin`) were made so far.
    pub fn store_calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// How many times an assembly's references were rewritten.
    pub fn ref_writes(&self) -> usize {
        self.ref_writes.load(Ordering::SeqCst)
    }

    /// How many times [`Store::nested_states`] was asked (a nesting walk's reads).
    pub fn nested_reads(&self) -> usize {
        self.nested_reads.load(Ordering::SeqCst)
    }

    /// Makes [`Store::parts_by_ids`] fail (`true`) or delegate again (`false`).
    pub fn fail_part_reads(&self, fail: bool) {
        self.fail_part_reads.store(fail, Ordering::SeqCst);
    }

    /// How many sign-in probes (`sign_in_network_known` reads, C1 updates) were made so far.
    pub fn sign_in_probes(&self) -> (usize, usize) {
        (
            self.known_reads.load(Ordering::SeqCst),
            self.c1_counts.load(Ordering::SeqCst),
        )
    }

    /// Makes [`Tx::add_rate_count`] fail (`true`: the limit check cannot count) or delegate again
    /// (`false`).
    pub fn fail_rate_counts(&self, fail: bool) {
        self.fail_rate_counts.store(fail, Ordering::SeqCst);
    }

    /// Makes [`Store::live_nodes`] fail (`true`: the node's row cannot be read) or delegate again
    /// (`false`).
    pub fn fail_node_reads(&self, fail: bool) {
        self.fail_node_reads.store(fail, Ordering::SeqCst);
    }

    /// Makes [`Store::heartbeat_node`] fail (`true`: the database is out of reach for the node's
    /// beat) or delegate again (`false`).
    pub fn fail_heartbeats(&self, fail: bool) {
        self.fail_heartbeats.store(fail, Ordering::SeqCst);
    }

    /// Makes every heartbeat commit slowly: the time it writes is read first, and the row changes
    /// (and the call returns) `delay` later.
    pub fn slow_heartbeat_commits(&self, delay: Duration) {
        *self
            .heartbeat_commit_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = delay;
    }

    /// Makes [`Store::heartbeat_node`] hang (`true`: a partitioned connection that never answers)
    /// until the call is dropped or this is turned off again.
    pub fn hang_heartbeats(&self, hang: bool) {
        self.hang_heartbeats.store(hang, Ordering::SeqCst);
    }

    /// Makes [`AccountStore::session_by_hash`] never answer for these token hashes (an erratic
    /// directory).
    pub fn hang_sessions(&self, token_hashes: Vec<String>) {
        *self
            .hung_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = token_hashes;
    }

    /// Makes [`Store::deleted_projects`] fail at once (`true`) or delegate again (`false`).
    pub fn fail_deleted_projects(&self, fail: bool) {
        self.fail_deleted_projects.store(fail, Ordering::SeqCst);
    }

    /// How many times [`Store::deleted_projects`] was asked (the purger's work list).
    pub fn deleted_projects_calls(&self) -> usize {
        self.deleted_projects_calls.load(Ordering::SeqCst)
    }

    /// Makes the next journal insert of a change the server made (no change id) insert nothing:
    /// the journal refuses that record.
    pub fn refuse_server_change_once(&self) {
        self.refuse_server_change.store(true, Ordering::SeqCst);
    }

    /// Makes the next journal insert of a change with this `change_id` insert nothing, as if the
    /// journal already had it (the journal then refuses that record as a duplicate).
    pub fn refuse_change_once(&self, change_id: &str) {
        *self
            .refuse_change
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(change_id.to_owned());
    }

    /// Makes every [`Store::change_seq_by_client`] wait this long first.
    pub fn lookup_delay(&self, d: Duration) {
        *self
            .lookup_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = d;
    }

    /// Makes the next [`Store::change_seq_by_client`] (only) park at
    /// [`FlakyStore::next_lookup_gate`], shut now, until the test opens it.
    pub fn hold_next_lookup(&self) {
        self.next_lookup_gate.shut();
        self.hold_next_lookup.store(true, Ordering::SeqCst);
    }

    /// In which order change-id lookups ended and undo targets were asked for.
    pub fn lookup_log(&self) -> Vec<&'static str> {
        self.lookup_log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn log_lookup(&self, what: &'static str) {
        self.lookup_log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(what);
    }

    /// How many journal inserts found the change id already there (a duplicate reaching the journal).
    pub fn duplicate_inserts(&self) -> usize {
        self.duplicate_inserts.load(Ordering::SeqCst)
    }

    /// Makes every [`Store::recent_change_ids`] wait this long after it has read its answer (so the
    /// answer can be stale by the time the caller gets it).
    pub fn preload_delay(&self, d: Duration) {
        *self
            .preload_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = d;
    }

    /// Makes every transaction's successful `commit` wait this long before it reports success.
    pub fn commit_delay(&self, d: Duration) {
        *self
            .commit_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = d;
    }

    /// How many times [`Store::recent_change_ids`] was asked.
    pub fn preloads(&self) -> usize {
        self.preloads.load(Ordering::SeqCst)
    }

    /// How many times [`Store::change_seq_by_client`] was asked.
    pub fn change_lookups(&self) -> usize {
        self.change_lookups.load(Ordering::SeqCst)
    }

    /// Makes [`Store::begin`] panic (`true`), as a bug in the caller's task would, or delegate
    /// again (`false`).
    pub fn panic_on_begin(&self, panic: bool) {
        self.panic_on_begin.store(panic, Ordering::SeqCst);
    }

    /// Makes every transaction's `commit` never return (`true`), as a database that stopped
    /// answering; or delegate again (`false`). A transaction dropped while hanging rolls back.
    pub fn hang_commit(&self, hang: bool) {
        self.hang_commit.store(hang, Ordering::SeqCst);
    }

    /// Stops waiting for every transaction's `commit` after `patience` and reports an error in
    /// its place, as a request whose database answer did not come in time: the commit was sent,
    /// and may still take effect afterwards. `None`: wait for it again.
    pub fn give_up_on_commits_after(&self, patience: Option<Duration>) {
        *self
            .commit_patience
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = patience;
    }

    /// What every `begin` (a request's or the journal's) does first.
    fn before_begin(&self) {
        if self.panic_on_begin.load(Ordering::SeqCst) {
            panic!("the flaky store was told to panic in begin");
        }
        self.begins.fetch_add(1, Ordering::SeqCst);
    }

    /// A real transaction wrapped so that it fails, waits and counts as this store was told.
    fn flaky<T: ?Sized>(&self, inner: Box<T>) -> Box<FlakyTx<T>> {
        Box::new(FlakyTx {
            inner,
            savepoint: false,
            fail_commit: self.fail_commit.clone(),
            fail_reverted_by: self.fail_reverted_by.clone(),
            fail_head_writes: self.fail_head_writes.clone(),
            fail_outbox_inserts: self.fail_outbox_inserts.clone(),
            commit_then_fail: self.commit_then_fail.clone(),
            fail_document_insert: self.fail_document_insert.clone(),
            hang_commit: self.hang_commit.clone(),
            refuse_change: self.refuse_change.clone(),
            refuse_server_change: self.refuse_server_change.clone(),
            duplicate_inserts: self.duplicate_inserts.clone(),
            commit_delay: self.commit_delay.clone(),
            commit_gate: self.commit_gate.clone(),
            head_gate: self.head_gate.clone(),
            user_gate: self.user_gate.clone(),
            try_lock_gate: self.try_lock_gate.clone(),
            erase_gate: self.erase_gate.clone(),
            duplicate_identities: self.duplicate_identities.clone(),
            mark_gate: self.mark_gate.clone(),
            org_gate: self.org_gate.clone(),
            commit_patience: self.commit_patience.clone(),
            ref_writes: self.ref_writes.clone(),
            fail_rate_counts: self.fail_rate_counts.clone(),
            known_reads: self.known_reads.clone(),
            c1_counts: self.c1_counts.clone(),
        })
    }

    /// Makes every `insert_oauth_identity` insert its row twice (`true`): the database refuses
    /// the second as a duplicate key.
    pub fn duplicate_identity_inserts(&self, on: bool) {
        self.duplicate_identities.store(on, Ordering::SeqCst);
    }

    /// How many transactions [`Store::begin`] and [`Store::begin_journal`] have opened so far.
    pub fn begins(&self) -> usize {
        self.begins.load(Ordering::SeqCst)
    }

    /// The store this one delegates to.
    fn inner(&self) -> Arc<dyn Store> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The inner store's accounts (counted as a call, like [`FlakyStore::inner`]).
    fn accounts(&self) -> Arc<dyn AccountStore> {
        // (Counted as a call either way.)
        let inner = self.inner();
        match &self.directory {
            Some(directory) => directory
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
            None => inner.account_store(),
        }
    }

    /// The directory's accounts of a split server, after a restart.
    fn set_directory(&self, accounts: Arc<dyn AccountStore>) {
        if let Some(directory) = &self.directory {
            *directory.write().unwrap_or_else(PoisonError::into_inner) = accounts;
        }
    }

    /// Delegates to `inner` from now on (`TestServer::restart` puts the reopened database here).
    pub fn set_inner(&self, inner: Arc<dyn Store>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = inner;
    }

    /// Makes `health` fail (`true`) or delegate again (`false`).
    pub fn fail_health(&self, fail: bool) {
        self.fail_health.store(fail, Ordering::SeqCst);
    }

    /// Makes every transaction's `commit` roll back and fail (`true`), or delegate again (`false`).
    /// Savepoints are not affected: the enclosing transaction's commit is what fails.
    pub fn fail_commit(&self, fail: bool) {
        self.fail_commit.store(fail, Ordering::SeqCst);
    }

    /// Makes every transaction's `commit` take effect and then report an error anyway (`true`), as
    /// a connection lost during `COMMIT` can; or delegate again (`false`).
    pub fn commit_then_fail(&self, fail: bool) {
        self.commit_then_fail.store(fail, Ordering::SeqCst);
    }

    /// Makes the `nth` `insert_document` from now on (counting from 1, across transactions) fail;
    /// 0 turns it off.
    pub fn fail_document_insert(&self, nth: usize) {
        self.fail_document_insert.store(nth, Ordering::SeqCst);
    }

    /// Makes [`Store::document_by_id`] fail (`true`) or delegate again (`false`).
    /// Makes every journal `set_reverted_by` fail (an extra write of an undo or revert).
    pub fn fail_reverted_by(&self, fail: bool) {
        self.fail_reverted_by.store(fail, Ordering::SeqCst);
    }

    /// Makes [`Store::project_by_id`] fail (`true`) or delegate again (`false`).
    pub fn fail_project_reads(&self, fail: bool) {
        self.fail_project_reads.store(fail, Ordering::SeqCst);
    }

    /// Makes every [`Tx::set_document_head`] fail (`true`) or delegate again (`false`): only a
    /// journal batch writes a head, so a batch is answered with an error at once while leases,
    /// loads and everything else go on.
    pub fn fail_head_writes(&self, fail: bool) {
        self.fail_head_writes.store(fail, Ordering::SeqCst);
    }

    /// Makes every transaction's `insert_outbox` write its row and then report an error (`true`),
    /// or delegate again (`false`).
    pub fn fail_outbox_inserts(&self, fail: bool) {
        self.fail_outbox_inserts.store(fail, Ordering::SeqCst);
    }

    /// Makes every [`Store::project_by_id`] wait this long first.
    pub fn project_read_delay(&self, d: Duration) {
        *self
            .project_read_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = d;
    }

    pub fn fail_document_reads(&self, fail: bool) {
        self.fail_document_reads.store(fail, Ordering::SeqCst);
    }
}

#[async_trait]
impl AccountStore for FlakyStore {
    async fn begin_accounts(&self) -> anyhow::Result<Box<dyn AccountTx>> {
        self.before_begin();
        Ok(self.flaky(self.accounts().begin_accounts().await?))
    }

    fn ext_db(&self) -> oswx_server::ext_db::ExtDb {
        self.accounts().ext_db()
    }

    async fn user_count(&self) -> anyhow::Result<u64> {
        self.accounts().user_count().await
    }

    async fn user_by_id(&self, id: &str) -> anyhow::Result<Option<User>> {
        self.accounts().user_by_id(id).await
    }

    async fn user_by_email(&self, email: &str) -> anyhow::Result<Option<User>> {
        self.accounts().user_by_email(email).await
    }

    async fn session_by_hash(&self, token_hash: &str) -> anyhow::Result<Option<Session>> {
        let hung = self
            .hung_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|h| h == token_hash);
        if hung {
            std::future::pending::<()>().await;
        }
        self.accounts().session_by_hash(token_hash).await
    }

    async fn password_reset_by_hash(
        &self,
        token_hash: &str,
    ) -> anyhow::Result<Option<PasswordReset>> {
        self.accounts().password_reset_by_hash(token_hash).await
    }

    async fn oauth_identity(
        &self,
        provider: &str,
        subject: &str,
    ) -> anyhow::Result<Option<OAuthIdentity>> {
        self.accounts().oauth_identity(provider, subject).await
    }

    async fn user_identities(&self, user_id: &str) -> anyhow::Result<Vec<OAuthIdentity>> {
        self.accounts().user_identities(user_id).await
    }

    async fn take_back_rate_count(&self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()> {
        self.accounts()
            .take_back_rate_count(kind, key, bucket)
            .await
    }

    async fn delete_rate_key(&self, kind: &str, key: &str) -> anyhow::Result<u64> {
        self.accounts().delete_rate_key(kind, key).await
    }

    async fn forget_rate_counts(
        &self,
        clears: &[(&str, &str)],
        take_backs: &[(&str, &str, i64)],
    ) -> anyhow::Result<()> {
        self.accounts().forget_rate_counts(clears, take_backs).await
    }

    async fn add_rate_count(&self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()> {
        self.accounts().add_rate_count(kind, key, bucket).await
    }

    async fn rate_total(&self, kind: &str, from_bucket: i64) -> anyhow::Result<i64> {
        self.accounts().rate_total(kind, from_bucket).await
    }

    async fn sweep_rate_counts(&self, kind: &str, before_bucket: i64) -> anyhow::Result<u64> {
        self.accounts().sweep_rate_counts(kind, before_bucket).await
    }

    async fn rate_count_rows(&self) -> anyhow::Result<u64> {
        self.accounts().rate_count_rows().await
    }

    async fn sign_in_network_known(
        &self,
        user_id: &str,
        network: &str,
        since: f64,
    ) -> anyhow::Result<bool> {
        self.known_reads.fetch_add(1, Ordering::SeqCst);
        self.accounts()
            .sign_in_network_known(user_id, network, since)
            .await
    }

    async fn forget_sign_in_networks(&self, before: f64) -> anyhow::Result<u64> {
        self.accounts().forget_sign_in_networks(before).await
    }

    async fn failed_sign_ins(&self, user_id: &str) -> anyhow::Result<i64> {
        self.accounts().failed_sign_ins(user_id).await
    }

    async fn user_sessions(&self, user_id: &str) -> anyhow::Result<Vec<Session>> {
        self.accounts().user_sessions(user_id).await
    }

    async fn directory_events_after(
        &self,
        after: i64,
        limit: i64,
    ) -> anyhow::Result<DirectoryEvents> {
        self.accounts().directory_events_after(after, limit).await
    }

    async fn member_org_region(
        &self,
        user_id: &str,
        org_id: &str,
    ) -> anyhow::Result<Option<String>> {
        self.accounts().member_org_region(user_id, org_id).await
    }

    async fn account_regions(&self, user_id: &str) -> anyhow::Result<Vec<String>> {
        self.accounts().account_regions(user_id).await
    }

    async fn directory_orgs(&self, user_id: &str) -> anyhow::Result<Vec<DirectoryOrg>> {
        self.accounts().directory_orgs(user_id).await
    }

    async fn creating_orgs(
        &self,
        region: &str,
        before: f64,
        after: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<Id>> {
        self.accounts()
            .creating_orgs(region, before, after, limit)
            .await
    }
}

#[async_trait]
impl Store for FlakyStore {
    async fn health(&self) -> anyhow::Result<()> {
        if self.fail_health.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail health");
        }
        self.inner().health().await
    }

    async fn schema_status(&self) -> anyhow::Result<SchemaStatus> {
        self.inner().schema_status().await
    }

    fn ext_db(&self) -> oswx_server::ext_db::ExtDb {
        self.inner().ext_db()
    }

    async fn job_lease(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<oswx_server::store::JobLeaseRow>> {
        self.inner().job_lease(name).await
    }

    async fn outbox_after(
        &self,
        kinds: &[&str],
        after: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<OutboxRow>> {
        self.inner().outbox_after(kinds, after, limit).await
    }

    async fn begin(&self) -> anyhow::Result<Box<dyn Tx>> {
        self.before_begin();
        Ok(self.flaky(self.inner().begin().await?))
    }

    async fn begin_whole(&self) -> anyhow::Result<Box<dyn WholeTx>> {
        self.before_begin();
        Ok(self.flaky(self.inner().begin_whole().await?))
    }

    fn account_store(self: Arc<Self>) -> Arc<dyn AccountStore> {
        self
    }

    async fn person_by_id(&self, id: &str) -> anyhow::Result<Option<User>> {
        self.inner().person_by_id(id).await
    }

    async fn begin_journal(&self) -> anyhow::Result<Box<dyn Tx>> {
        self.journal_gate.pass().await;
        self.before_begin();
        Ok(self.flaky(self.inner().begin_journal().await?))
    }

    async fn deleted_projects(&self, after: &str, limit: i64) -> anyhow::Result<Vec<Id>> {
        self.deleted_projects_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_deleted_projects.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail listing deleted projects");
        }
        self.inner().deleted_projects(after, limit).await
    }

    async fn deleted_orgs(&self, after: &str, limit: i64) -> anyhow::Result<Vec<Id>> {
        self.list_orgs_gate.pass().await;
        self.inner().deleted_orgs(after, limit).await
    }

    async fn documents_of_deleted_project(
        &self,
        project_id: &str,
        after: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<Id>> {
        self.inner()
            .documents_of_deleted_project(project_id, after, limit)
            .await
    }

    async fn directory_cursor(&self, region: &str) -> anyhow::Result<Option<i64>> {
        self.inner().directory_cursor(region).await
    }

    async fn org_by_id(&self, id: &str) -> anyhow::Result<Option<Org>> {
        self.inner().org_by_id(id).await
    }

    async fn org_member(&self, org_id: &str, user_id: &str) -> anyhow::Result<Option<OrgMember>> {
        self.inner().org_member(org_id, user_id).await
    }

    async fn orgs_of_user(&self, user_id: &str) -> anyhow::Result<Vec<OrgSummary>> {
        self.inner().orgs_of_user(user_id).await
    }

    async fn org_members(&self, org_id: &str) -> anyhow::Result<Vec<Member>> {
        self.inner().org_members(org_id).await
    }

    async fn org_member_count(&self, org_id: &str) -> anyhow::Result<u64> {
        self.inner().org_member_count(org_id).await
    }

    async fn project_by_id(&self, id: &str) -> anyhow::Result<Option<Project>> {
        if self.fail_project_reads.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail project reads");
        }
        let delay = *self
            .project_read_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pause(delay).await;
        self.inner().project_by_id(id).await
    }

    async fn project_member(
        &self,
        project_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Option<ProjectMember>> {
        self.inner().project_member(project_id, user_id).await
    }

    async fn projects_in_org(&self, org_id: &str) -> anyhow::Result<Vec<Project>> {
        self.inner().projects_in_org(org_id).await
    }

    async fn org_libraries(&self, org_id: &str) -> anyhow::Result<Vec<Project>> {
        self.inner().org_libraries(org_id).await
    }

    async fn member_projects(
        &self,
        org_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Vec<ProjectWithRole>> {
        self.inner().member_projects(org_id, user_id).await
    }

    async fn project_members(&self, project_id: &str) -> anyhow::Result<Vec<Member>> {
        self.inner().project_members(project_id).await
    }

    async fn invite_by_id(&self, id: &str) -> anyhow::Result<Option<Invite>> {
        self.inner().invite_by_id(id).await
    }

    async fn invite_by_hash(&self, token_hash: &str) -> anyhow::Result<Option<Invite>> {
        self.inner().invite_by_hash(token_hash).await
    }

    async fn open_invites(&self, org_id: &str, now: f64) -> anyhow::Result<Vec<Invite>> {
        self.inner().open_invites(org_id, now).await
    }

    async fn document_by_id(&self, id: &str) -> anyhow::Result<Option<Document>> {
        if self.fail_document_reads.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail document reads");
        }
        self.inner().document_by_id(id).await
    }

    async fn documents_in_project(&self, project_id: &str) -> anyhow::Result<Vec<Document>> {
        self.inner().documents_in_project(project_id).await
    }

    async fn latest_snapshot(&self, document_id: &str) -> anyhow::Result<Option<SnapshotRow>> {
        self.inner().latest_snapshot(document_id).await
    }

    async fn folder_by_id(&self, id: &str) -> anyhow::Result<Option<Folder>> {
        self.inner().folder_by_id(id).await
    }

    async fn folders_in_project(&self, project_id: &str) -> anyhow::Result<Vec<Folder>> {
        self.inner().folders_in_project(project_id).await
    }

    async fn project_sizes(&self, project_id: &str) -> anyhow::Result<(i64, i64)> {
        self.inner().project_sizes(project_id).await
    }

    async fn changes_between(
        &self,
        document_id: &str,
        after: i64,
        upto: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeRow>> {
        self.inner()
            .changes_between(document_id, after, upto, limit)
            .await
    }

    async fn change_by_seq(
        &self,
        document_id: &str,
        seq: i64,
    ) -> anyhow::Result<Option<ChangeRow>> {
        self.history_gate.pass().await;
        self.inner().change_by_seq(document_id, seq).await
    }

    async fn change_events_between(
        &self,
        document_id: &str,
        after: i64,
        upto: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeEventRow>> {
        self.inner()
            .change_events_between(document_id, after, upto, limit)
            .await
    }

    async fn recent_change_ids(
        &self,
        document_id: &str,
        client_id: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<(String, i64)>> {
        self.preloads.fetch_add(1, Ordering::SeqCst);
        let found = self
            .inner()
            .recent_change_ids(document_id, client_id, limit)
            .await;
        let delay = *self
            .preload_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pause(delay).await;
        found
    }

    async fn change_seq_by_client(
        &self,
        document_id: &str,
        client_id: &str,
        change_id: &str,
    ) -> anyhow::Result<Option<i64>> {
        self.change_lookups.fetch_add(1, Ordering::SeqCst);
        if self.hold_next_lookup.swap(false, Ordering::SeqCst) {
            self.next_lookup_gate.pass().await;
        }
        let delay = *self
            .lookup_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pause(delay).await;
        self.lookup_gate.pass().await;
        let found = self
            .inner()
            .change_seq_by_client(document_id, client_id, change_id)
            .await;
        self.log_lookup("change id looked up");
        found
    }

    async fn undo_target(
        &self,
        document_id: &str,
        client_id: &str,
        change_id: &str,
    ) -> anyhow::Result<Option<UndoTarget>> {
        self.history_gate.pass().await;
        self.log_lookup("undo target asked");
        let delay = *self
            .lookup_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pause(delay).await;
        self.inner()
            .undo_target(document_id, client_id, change_id)
            .await
    }

    async fn change_sizes(
        &self,
        document_id: &str,
        before: i64,
        after: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeSize>> {
        self.inner()
            .change_sizes(document_id, before, after, limit)
            .await
    }

    async fn change_sizes_after(
        &self,
        document_id: &str,
        after: i64,
        upto: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<ChangeSize>> {
        self.inner()
            .change_sizes_after(document_id, after, upto, limit)
            .await
    }

    async fn history(
        &self,
        document_id: &str,
        before: i64,
        after: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<HistoryRow>> {
        self.inner()
            .history(document_id, before, after, limit)
            .await
    }

    async fn versions(&self, document_id: &str) -> anyhow::Result<Vec<VersionWithAuthor>> {
        self.inner().versions(document_id).await
    }

    async fn version_by_name(
        &self,
        document_id: &str,
        name: &str,
    ) -> anyhow::Result<Option<Version>> {
        self.inner().version_by_name(document_id, name).await
    }

    async fn snapshot_at_or_before(
        &self,
        document_id: &str,
        seq: i64,
    ) -> anyhow::Result<Option<SnapshotRow>> {
        self.snapshot_gate.pass().await;
        self.inner().snapshot_at_or_before(document_id, seq).await
    }

    async fn snapshot_row(
        &self,
        document_id: &str,
        epoch: i64,
        seq: i64,
    ) -> anyhow::Result<Option<SnapshotRow>> {
        self.inner().snapshot_row(document_id, epoch, seq).await
    }

    async fn room_lease(&self, document_id: &str) -> anyhow::Result<Option<RoomLease>> {
        self.inner().room_lease(document_id).await
    }

    async fn register_node(&self, node: &NodeRow) -> anyhow::Result<()> {
        self.inner().register_node(node).await
    }

    async fn refresh_node(
        &self,
        node: &NodeRow,
        clock: &oswx_server::clock::Clock,
    ) -> anyhow::Result<f64> {
        self.refresh_gate.pass().await;
        self.inner().refresh_node(node, clock).await
    }

    async fn heartbeat_node(
        &self,
        node_id: &str,
        clock: &oswx_server::clock::Clock,
        lapsed_after: f64,
    ) -> anyhow::Result<Option<f64>> {
        if self.fail_heartbeats.load(Ordering::SeqCst) {
            anyhow::bail!("injected heartbeat failure");
        }
        // (A partitioned connection: the call waits, and gives up only when it is dropped.)
        while self.hang_heartbeats.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let delay = *self
            .heartbeat_commit_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if delay.is_zero() {
            return self
                .inner()
                .heartbeat_node(node_id, clock, lapsed_after)
                .await;
        }
        let read = clock.now();
        tokio::time::sleep(delay).await;
        self.inner()
            .heartbeat_node(
                node_id,
                &oswx_server::clock::Clock::manual(read),
                lapsed_after,
            )
            .await
    }

    async fn release_room_lease(
        &self,
        document_id: &str,
        node_id: &str,
        epoch: i64,
    ) -> anyhow::Result<bool> {
        self.release_gate.pass().await;
        let done = self
            .inner()
            .release_room_lease(document_id, node_id, epoch)
            .await;
        self.releases_done.fetch_add(1, Ordering::SeqCst);
        done
    }

    async fn set_node_state(&self, node_id: &str, state: &str) -> anyhow::Result<()> {
        self.inner().set_node_state(node_id, state).await
    }

    async fn live_nodes(&self, alive_since: f64) -> anyhow::Result<Vec<NodeRow>> {
        if self.fail_node_reads.load(Ordering::SeqCst) {
            anyhow::bail!("the node rows cannot be read (a test)");
        }
        self.inner().live_nodes(alive_since).await
    }

    async fn forget_old_nodes(&self, before: f64) -> anyhow::Result<u64> {
        self.inner().forget_old_nodes(before).await
    }

    async fn assembly_refs(&self, assembly_id: &str) -> anyhow::Result<Vec<AssemblyRefRow>> {
        self.inner().assembly_refs(assembly_id).await
    }

    async fn nested_states(&self, states: &[(Id, i64)]) -> anyhow::Result<Vec<NestedRef>> {
        self.nested_reads.fetch_add(1, Ordering::SeqCst);
        self.inner().nested_states(states).await
    }

    async fn parts_by_ids(&self, ids: &[Id]) -> anyhow::Result<Vec<PartRow>> {
        if self.fail_part_reads.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail part reads");
        }
        let found = self.inner().parts_by_ids(ids).await;
        self.parts_gate.pass().await;
        found
    }

    async fn assemblies_using(&self, part_id: &str) -> anyhow::Result<Vec<AssemblyUse>> {
        self.inner().assemblies_using(part_id).await
    }

    async fn pinned_before(&self, part_id: &str, seq: i64) -> anyhow::Result<Vec<PinnedComponent>> {
        self.inner().pinned_before(part_id, seq).await
    }

    async fn versions_of(&self, ids: &[Id]) -> anyhow::Result<Vec<VersionWithAuthor>> {
        self.inner().versions_of(ids).await
    }

    async fn refs_to_part(&self, part_id: &str) -> anyhow::Result<Vec<AssemblyRefRow>> {
        self.inner().refs_to_part(part_id).await
    }

    async fn user_memberships(&self, user_id: &str) -> anyhow::Result<Vec<Membership>> {
        self.inner().user_memberships(user_id).await
    }

    async fn user_project_roles(&self, user_id: &str) -> anyhow::Result<Vec<ProjectWithRole>> {
        self.inner().user_project_roles(user_id).await
    }

    async fn changes_by_author(
        &self,
        user_id: &str,
        after_document: &str,
        after_seq: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<AuthoredChange>> {
        self.inner()
            .changes_by_author(user_id, after_document, after_seq, limit)
            .await
    }

    async fn versions_by_author(
        &self,
        user_id: &str,
        after: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<Version>> {
        self.inner().versions_by_author(user_id, after, limit).await
    }
}

/// What makes a top-level commit of a [`FlakyTx`] fail, hang or wait.
struct CommitKnobs {
    commit_gate: Arc<oswx_server::room::Gate>,
    hang_commit: Arc<AtomicBool>,
    fail_commit: Arc<AtomicBool>,
    commit_then_fail: Arc<AtomicBool>,
    commit_delay: Arc<Mutex<Duration>>,
    commit_patience: Arc<Mutex<Option<Duration>>>,
}

impl CommitKnobs {
    /// Ends a transaction with `end`: `end(true)` commits it, `end(false)` rolls it back.
    async fn run<F, Fut>(self, end: F) -> anyhow::Result<()>
    where
        F: FnOnce(bool) -> Fut + Send,
        Fut: Future<Output = anyhow::Result<()>> + Send,
    {
        self.commit_gate.pass().await;
        if self.hang_commit.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.fail_commit.load(Ordering::SeqCst) {
            end(false).await?;
            anyhow::bail!("the flaky store was told to fail commits");
        }
        if self.commit_then_fail.load(Ordering::SeqCst) {
            end(true).await?;
            anyhow::bail!("the flaky store committed, then was told to report an error");
        }
        let delay = *self
            .commit_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let patience = *self
            .commit_patience
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match patience {
            None => end(true).await?,
            Some(patience) => tokio::time::timeout(patience, end(true))
                .await
                .map_err(|_| anyhow::anyhow!("the flaky store stopped waiting for a commit"))??,
        }
        pause(delay).await;
        Ok(())
    }
}

impl<T: ?Sized> FlakyTx<T> {
    fn commit_knobs(&self) -> CommitKnobs {
        CommitKnobs {
            commit_gate: self.commit_gate.clone(),
            hang_commit: self.hang_commit.clone(),
            fail_commit: self.fail_commit.clone(),
            commit_then_fail: self.commit_then_fail.clone(),
            commit_delay: self.commit_delay.clone(),
            commit_patience: self.commit_patience.clone(),
        }
    }
}

#[async_trait]
impl<T: AccountTx + ?Sized> AccountTx for FlakyTx<T> {
    /// A commit like any other: held, failed or delayed as the knobs say.
    async fn commit_and_chain(&mut self) -> anyhow::Result<()> {
        let knobs = self.commit_knobs();
        let inner = &mut self.inner;
        knobs
            .run(move |commit| async move {
                if commit {
                    inner.commit_and_chain().await
                } else {
                    Ok(())
                }
            })
            .await
    }

    async fn commit(self: Box<Self>) -> anyhow::Result<()> {
        if self.savepoint {
            return self.inner.commit().await;
        }
        let knobs = self.commit_knobs();
        let inner = self.inner;
        knobs
            .run(move |commit| async move {
                if commit {
                    inner.commit().await
                } else {
                    inner.rollback().await
                }
            })
            .await
    }

    async fn rollback(self: Box<Self>) -> anyhow::Result<()> {
        self.inner.rollback().await
    }

    fn ext(&mut self) -> &mut dyn oswx_server::ext_db::ExtConn {
        self.inner.ext()
    }

    async fn apply_index(
        &mut self,
        change: &IndexChange,
        region: Option<&str>,
        now: f64,
    ) -> anyhow::Result<()> {
        self.inner.apply_index(change, region, now).await
    }

    async fn add_account_region(&mut self, user_id: &str, region: &str) -> anyhow::Result<()> {
        self.inner.add_account_region(user_id, region).await
    }

    async fn lock_region_cursor(&mut self, region: &str) -> anyhow::Result<bool> {
        self.inner.lock_region_cursor(region).await
    }

    async fn set_region_cursor(
        &mut self,
        region: &str,
        last_id: i64,
        now: f64,
    ) -> anyhow::Result<()> {
        self.inner.set_region_cursor(region, last_id, now).await
    }

    async fn prune_directory_events(&mut self, before: f64, limit: i64) -> anyhow::Result<u64> {
        self.inner.prune_directory_events(before, limit).await
    }

    async fn orgs_owned_alone_indexed(&mut self, user_id: &str) -> anyhow::Result<Vec<OwnedOrg>> {
        self.inner.orgs_owned_alone_indexed(user_id).await
    }

    async fn insert_directory_events(
        &mut self,
        region: Option<&str>,
        events: &[(&str, String)],
        now: f64,
    ) -> anyhow::Result<()> {
        self.inner
            .insert_directory_events(region, events, now)
            .await
    }

    async fn activate_org(&mut self, org_id: &str) -> anyhow::Result<()> {
        self.inner.activate_org(org_id).await
    }

    async fn forget_creating_org(&mut self, org_id: &str) -> anyhow::Result<()> {
        self.inner.forget_creating_org(org_id).await
    }

    async fn insert_outbox(&mut self, row: &NewOutboxRow) -> anyhow::Result<bool> {
        let written = self.inner.insert_outbox(row).await?;
        if self.fail_outbox_inserts.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail outbox inserts");
        }
        Ok(written)
    }

    async fn user_count(&mut self) -> anyhow::Result<u64> {
        self.inner.user_count().await
    }

    async fn user_by_id(&mut self, id: &str) -> anyhow::Result<Option<User>> {
        self.inner.user_by_id(id).await
    }

    async fn user_by_email(&mut self, email: &str) -> anyhow::Result<Option<User>> {
        self.inner.user_by_email(email).await
    }

    async fn insert_user(&mut self, user: &User) -> anyhow::Result<()> {
        self.user_gate.pass().await;
        self.inner.insert_user(user).await
    }

    async fn set_user_name(&mut self, id: &str, name: &str) -> anyhow::Result<()> {
        self.inner.set_user_name(id, name).await
    }

    async fn set_user_password(
        &mut self,
        id: &str,
        password_hash: Option<&str>,
    ) -> anyhow::Result<()> {
        self.inner.set_user_password(id, password_hash).await
    }

    async fn set_user_email_verified(&mut self, id: &str, verified: bool) -> anyhow::Result<()> {
        self.inner.set_user_email_verified(id, verified).await
    }

    async fn set_user_disabled(&mut self, id: &str, disabled: bool) -> anyhow::Result<()> {
        self.inner.set_user_disabled(id, disabled).await
    }

    async fn set_user_admin(&mut self, id: &str, admin: bool) -> anyhow::Result<()> {
        self.inner.set_user_admin(id, admin).await
    }

    async fn insert_session(&mut self, session: &Session) -> anyhow::Result<()> {
        self.inner.insert_session(session).await
    }

    async fn delete_session(&mut self, token_hash: &str) -> anyhow::Result<()> {
        self.inner.delete_session(token_hash).await
    }

    async fn delete_user_sessions(&mut self, user_id: &str) -> anyhow::Result<Vec<String>> {
        self.inner.delete_user_sessions(user_id).await
    }

    async fn delete_other_user_sessions(
        &mut self,
        user_id: &str,
        keep: &str,
    ) -> anyhow::Result<Vec<String>> {
        self.inner.delete_other_user_sessions(user_id, keep).await
    }

    async fn delete_expired_user_sessions(
        &mut self,
        user_id: &str,
        now: f64,
    ) -> anyhow::Result<()> {
        self.inner.delete_expired_user_sessions(user_id, now).await
    }

    async fn insert_password_reset(&mut self, reset: &PasswordReset) -> anyhow::Result<()> {
        self.inner.insert_password_reset(reset).await
    }

    async fn take_password_reset(
        &mut self,
        token_hash: &str,
    ) -> anyhow::Result<Option<PasswordReset>> {
        self.inner.take_password_reset(token_hash).await
    }

    async fn delete_user_password_resets(&mut self, user_id: &str) -> anyhow::Result<()> {
        self.inner.delete_user_password_resets(user_id).await
    }

    async fn delete_expired_password_resets(&mut self, now: f64) -> anyhow::Result<()> {
        self.inner.delete_expired_password_resets(now).await
    }

    async fn oauth_identity(
        &mut self,
        provider: &str,
        subject: &str,
    ) -> anyhow::Result<Option<OAuthIdentity>> {
        self.inner.oauth_identity(provider, subject).await
    }

    async fn user_identities(&mut self, user_id: &str) -> anyhow::Result<Vec<OAuthIdentity>> {
        self.inner.user_identities(user_id).await
    }

    async fn insert_oauth_identity(&mut self, identity: &OAuthIdentity) -> anyhow::Result<()> {
        self.inner.insert_oauth_identity(identity).await?;
        if self.duplicate_identities.load(Ordering::SeqCst) {
            self.inner.insert_oauth_identity(identity).await?;
        }
        Ok(())
    }

    async fn delete_user_identities(
        &mut self,
        user_id: &str,
        provider: &str,
    ) -> anyhow::Result<()> {
        self.inner.delete_user_identities(user_id, provider).await
    }

    async fn insert_oauth_state(&mut self, state: &OAuthState) -> anyhow::Result<()> {
        self.inner.insert_oauth_state(state).await
    }

    async fn take_oauth_state(&mut self, state_hash: &str) -> anyhow::Result<Option<OAuthState>> {
        self.inner.take_oauth_state(state_hash).await
    }

    async fn delete_expired_oauth_states(&mut self, now: f64) -> anyhow::Result<()> {
        self.inner.delete_expired_oauth_states(now).await
    }

    async fn insert_login_code(&mut self, code: &LoginCode) -> anyhow::Result<()> {
        self.inner.insert_login_code(code).await
    }

    async fn take_login_code(&mut self, code_hash: &str) -> anyhow::Result<Option<LoginCode>> {
        self.inner.take_login_code(code_hash).await
    }

    async fn delete_expired_login_codes(&mut self, now: f64) -> anyhow::Result<()> {
        self.inner.delete_expired_login_codes(now).await
    }

    async fn lock_accounts(&mut self) -> anyhow::Result<()> {
        self.inner.lock_accounts().await
    }

    async fn lock_user(&mut self, id: &str) -> anyhow::Result<bool> {
        self.inner.lock_user(id).await
    }

    async fn try_lock_user(&mut self, id: &str) -> anyhow::Result<bool> {
        self.try_lock_gate.pass().await;
        self.inner.try_lock_user(id).await
    }

    async fn active_admin_count(&mut self) -> anyhow::Result<u64> {
        self.inner.active_admin_count().await
    }

    async fn other_active_user_count(&mut self, user_id: &str) -> anyhow::Result<u64> {
        self.inner.other_active_user_count(user_id).await
    }

    async fn add_rate_count(&mut self, kind: &str, key: &str, bucket: i64) -> anyhow::Result<()> {
        if self.fail_rate_counts.load(Ordering::SeqCst) {
            anyhow::bail!("injected rate count failure");
        }
        self.inner.add_rate_count(kind, key, bucket).await
    }

    async fn rate_buckets(
        &mut self,
        kind: &str,
        key: &str,
        from_bucket: i64,
    ) -> anyhow::Result<Vec<(i64, i64)>> {
        self.inner.rate_buckets(kind, key, from_bucket).await
    }

    async fn count_failed_sign_in(&mut self, user_id: &str, max: i64) -> anyhow::Result<bool> {
        self.c1_counts.fetch_add(1, Ordering::SeqCst);
        self.inner.count_failed_sign_in(user_id, max).await
    }

    async fn clear_failed_sign_ins(&mut self, user_id: &str) -> anyhow::Result<()> {
        self.inner.clear_failed_sign_ins(user_id).await
    }

    async fn remember_sign_in_network(
        &mut self,
        user_id: &str,
        network: &str,
        now: f64,
        keep: i64,
        forget_before: f64,
    ) -> anyhow::Result<()> {
        self.inner
            .remember_sign_in_network(user_id, network, now, keep, forget_before)
            .await
    }

    async fn empty_account(
        &mut self,
        id: &str,
        email: &str,
        name: &str,
        now: f64,
    ) -> anyhow::Result<()> {
        self.erase_gate.pass().await;
        self.inner.empty_account(id, email, name, now).await
    }
}

/// [`FlakyStore`]'s transaction (or a savepoint in one). Every [`Tx`] and [`AccountTx`] method
/// delegates; add yours when you add one.
pub struct FlakyTx<T: ?Sized> {
    inner: Box<T>,
    /// A savepoint: its commit is not made to fail, hang or wait (only the outer one is).
    savepoint: bool,
    fail_commit: Arc<AtomicBool>,
    fail_reverted_by: Arc<AtomicBool>,
    fail_head_writes: Arc<AtomicBool>,
    fail_outbox_inserts: Arc<AtomicBool>,
    commit_then_fail: Arc<AtomicBool>,
    fail_document_insert: Arc<AtomicUsize>,
    hang_commit: Arc<AtomicBool>,
    refuse_change: Arc<Mutex<Option<String>>>,
    refuse_server_change: Arc<AtomicBool>,
    duplicate_inserts: Arc<AtomicUsize>,
    commit_delay: Arc<Mutex<Duration>>,
    commit_gate: Arc<oswx_server::room::Gate>,
    head_gate: Arc<oswx_server::room::Gate>,
    user_gate: Arc<oswx_server::room::Gate>,
    try_lock_gate: Arc<oswx_server::room::Gate>,
    erase_gate: Arc<oswx_server::room::Gate>,
    duplicate_identities: Arc<AtomicBool>,
    mark_gate: Arc<oswx_server::room::Gate>,
    org_gate: Arc<oswx_server::room::Gate>,
    commit_patience: Arc<Mutex<Option<Duration>>>,
    ref_writes: Arc<AtomicUsize>,
    fail_rate_counts: Arc<AtomicBool>,
    /// How many `sign_in_network_known` reads and C1 `count_failed_sign_in` updates ran.
    known_reads: Arc<AtomicUsize>,
    c1_counts: Arc<AtomicUsize>,
}

#[async_trait]
impl<T: Tx + ?Sized> Tx for FlakyTx<T> {
    async fn commit(self: Box<Self>) -> anyhow::Result<()> {
        if self.savepoint {
            return self.inner.commit().await;
        }
        let knobs = self.commit_knobs();
        let inner = self.inner;
        knobs
            .run(move |commit| async move {
                if commit {
                    inner.commit().await
                } else {
                    inner.rollback().await
                }
            })
            .await
    }

    async fn rollback(self: Box<Self>) -> anyhow::Result<()> {
        self.inner.rollback().await
    }

    async fn person_by_id(&mut self, id: &str) -> anyhow::Result<Option<User>> {
        self.inner.person_by_id(id).await
    }

    async fn lock_person(&mut self, id: &str) -> anyhow::Result<bool> {
        self.inner.lock_person(id).await
    }

    async fn savepoint(&mut self) -> anyhow::Result<Box<dyn Tx + '_>> {
        let (fail_commit, fail_reverted_by) =
            (self.fail_commit.clone(), self.fail_reverted_by.clone());
        let (commit_then_fail, hang_commit) =
            (self.commit_then_fail.clone(), self.hang_commit.clone());
        let (refuse_change, duplicate_inserts, commit_delay) = (
            self.refuse_change.clone(),
            self.duplicate_inserts.clone(),
            self.commit_delay.clone(),
        );
        Ok(Box::new(FlakyTx {
            inner: self.inner.savepoint().await?,
            savepoint: true,
            fail_commit,
            fail_reverted_by,
            fail_head_writes: self.fail_head_writes.clone(),
            fail_outbox_inserts: self.fail_outbox_inserts.clone(),
            commit_then_fail,
            fail_document_insert: self.fail_document_insert.clone(),
            hang_commit,
            refuse_change,
            refuse_server_change: self.refuse_server_change.clone(),
            duplicate_inserts,
            commit_delay,
            commit_gate: self.commit_gate.clone(),
            head_gate: self.head_gate.clone(),
            user_gate: self.user_gate.clone(),
            try_lock_gate: self.try_lock_gate.clone(),
            erase_gate: self.erase_gate.clone(),
            duplicate_identities: self.duplicate_identities.clone(),
            mark_gate: self.mark_gate.clone(),
            org_gate: self.org_gate.clone(),
            commit_patience: self.commit_patience.clone(),
            ref_writes: self.ref_writes.clone(),
            fail_rate_counts: self.fail_rate_counts.clone(),
            known_reads: self.known_reads.clone(),
            c1_counts: self.c1_counts.clone(),
        }))
    }

    fn ext(&mut self) -> &mut dyn oswx_server::ext_db::ExtConn {
        self.inner.ext()
    }

    async fn insert_job_lease(&mut self, name: &str) -> anyhow::Result<bool> {
        self.inner.insert_job_lease(name).await
    }

    async fn lock_job_lease(
        &mut self,
        name: &str,
    ) -> anyhow::Result<Option<oswx_server::store::JobLeaseRow>> {
        self.inner.lock_job_lease(name).await
    }

    async fn set_job_lease(&mut self, row: &oswx_server::store::JobLeaseRow) -> anyhow::Result<()> {
        self.inner.set_job_lease(row).await
    }

    async fn release_job_leases(&mut self, node_id: &str) -> anyhow::Result<()> {
        self.inner.release_job_leases(node_id).await
    }

    async fn apply_index(
        &mut self,
        change: &IndexChange,
        region: Option<&str>,
        now: f64,
    ) -> anyhow::Result<()> {
        self.inner.apply_index(change, region, now).await
    }

    async fn free_address_of_other_copies(
        &mut self,
        user_id: &str,
        email: &str,
    ) -> anyhow::Result<()> {
        self.inner
            .free_address_of_other_copies(user_id, email)
            .await
    }

    async fn update_user_copy(&mut self, account: &User) -> anyhow::Result<()> {
        self.inner.update_user_copy(account).await
    }

    async fn empty_user_copy(
        &mut self,
        id: &str,
        email: &str,
        name: &str,
        now: f64,
    ) -> anyhow::Result<()> {
        self.inner.empty_user_copy(id, email, name, now).await
    }

    async fn move_directory_cursor(
        &mut self,
        region: &str,
        from: i64,
        to: i64,
    ) -> anyhow::Result<bool> {
        self.inner.move_directory_cursor(region, from, to).await
    }

    async fn next_owner(&mut self, org_id: &str) -> anyhow::Result<Option<Id>> {
        self.inner.next_owner(org_id).await
    }

    async fn put_user_copy(&mut self, account: &User) -> anyhow::Result<()> {
        self.inner.put_user_copy(account).await
    }

    async fn insert_outbox(&mut self, row: &NewOutboxRow) -> anyhow::Result<bool> {
        let written = self.inner.insert_outbox(row).await?;
        if self.fail_outbox_inserts.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail outbox inserts");
        }
        Ok(written)
    }

    async fn delete_outbox(&mut self, ids: &[i64]) -> anyhow::Result<u64> {
        self.inner.delete_outbox(ids).await
    }

    async fn insert_org(&mut self, org: &Org) -> anyhow::Result<()> {
        self.inner.insert_org(org).await
    }

    async fn set_org_name(&mut self, id: &str, name: &str) -> anyhow::Result<()> {
        self.org_gate.pass().await;
        self.inner.set_org_name(id, name).await
    }

    async fn org_by_id(&mut self, id: &str) -> anyhow::Result<Option<Org>> {
        self.inner.org_by_id(id).await
    }

    async fn org_member(
        &mut self,
        org_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Option<OrgMember>> {
        self.inner.org_member(org_id, user_id).await
    }

    async fn insert_org_member(&mut self, member: &OrgMember) -> anyhow::Result<()> {
        self.inner.insert_org_member(member).await
    }

    async fn set_org_member_role(
        &mut self,
        org_id: &str,
        user_id: &str,
        role: &str,
    ) -> anyhow::Result<()> {
        self.inner.set_org_member_role(org_id, user_id, role).await
    }

    async fn delete_org_member(&mut self, org_id: &str, user_id: &str) -> anyhow::Result<()> {
        self.inner.delete_org_member(org_id, user_id).await
    }

    async fn org_member_count(&mut self, org_id: &str) -> anyhow::Result<u64> {
        self.inner.org_member_count(org_id).await
    }

    async fn org_owner_count(&mut self, org_id: &str) -> anyhow::Result<u64> {
        self.inner.org_owner_count(org_id).await
    }

    async fn delete_project_members_in_org(
        &mut self,
        org_id: &str,
        user_id: &str,
    ) -> anyhow::Result<()> {
        self.inner
            .delete_project_members_in_org(org_id, user_id)
            .await
    }

    async fn invite_by_hash(&mut self, token_hash: &str) -> anyhow::Result<Option<Invite>> {
        self.inner.invite_by_hash(token_hash).await
    }

    async fn insert_invite(&mut self, invite: &Invite) -> anyhow::Result<()> {
        self.inner.insert_invite(invite).await
    }

    async fn open_invite_count(&mut self, org_id: &str, now: f64) -> anyhow::Result<u64> {
        self.inner.open_invite_count(org_id, now).await
    }

    async fn claim_invite(&mut self, id: &str, user_id: &str) -> anyhow::Result<bool> {
        self.inner.claim_invite(id, user_id).await
    }

    async fn delete_invite(&mut self, org_id: &str, id: &str) -> anyhow::Result<bool> {
        self.inner.delete_invite(org_id, id).await
    }

    async fn insert_project(&mut self, project: &Project) -> anyhow::Result<()> {
        self.inner.insert_project(project).await
    }

    async fn set_project_kind(&mut self, id: &str, kind: ProjectKind) -> anyhow::Result<()> {
        self.inner.set_project_kind(id, kind).await
    }

    async fn set_project_name(&mut self, id: &str, name: &str) -> anyhow::Result<()> {
        self.inner.set_project_name(id, name).await
    }

    async fn project_by_id(&mut self, id: &str) -> anyhow::Result<Option<Project>> {
        self.inner.project_by_id(id).await
    }

    async fn project_member(
        &mut self,
        project_id: &str,
        user_id: &str,
    ) -> anyhow::Result<Option<ProjectMember>> {
        self.inner.project_member(project_id, user_id).await
    }

    async fn insert_project_member(&mut self, member: &ProjectMember) -> anyhow::Result<()> {
        self.inner.insert_project_member(member).await
    }

    async fn set_project_member_role(
        &mut self,
        project_id: &str,
        user_id: &str,
        role: &str,
    ) -> anyhow::Result<()> {
        self.inner
            .set_project_member_role(project_id, user_id, role)
            .await
    }

    async fn delete_project_member(
        &mut self,
        project_id: &str,
        user_id: &str,
    ) -> anyhow::Result<bool> {
        self.inner.delete_project_member(project_id, user_id).await
    }

    async fn project_document_ids(&mut self, project_id: &str) -> anyhow::Result<Vec<Id>> {
        self.inner.project_document_ids(project_id).await
    }

    async fn mark_project_documents_deleted(
        &mut self,
        project_id: &str,
        now: f64,
    ) -> anyhow::Result<()> {
        self.inner
            .mark_project_documents_deleted(project_id, now)
            .await
    }

    async fn mark_project_deleted(&mut self, id: &str, now: f64) -> anyhow::Result<bool> {
        self.inner.mark_project_deleted(id, now).await
    }

    async fn mark_org_deleted(&mut self, id: &str, now: f64) -> anyhow::Result<bool> {
        let marked = self.inner.mark_org_deleted(id, now).await?;
        self.mark_gate.pass().await;
        Ok(marked)
    }

    async fn purge_document_rows(&mut self, document_id: &str, limit: i64) -> anyhow::Result<u64> {
        self.inner.purge_document_rows(document_id, limit).await
    }

    async fn purge_document(&mut self, id: &str) -> anyhow::Result<bool> {
        self.inner.purge_document(id).await
    }

    async fn purge_project_rows(&mut self, project_id: &str, limit: i64) -> anyhow::Result<u64> {
        self.inner.purge_project_rows(project_id, limit).await
    }

    async fn purge_project(&mut self, id: &str) -> anyhow::Result<bool> {
        self.inner.purge_project(id).await
    }

    async fn purge_org(&mut self, id: &str) -> anyhow::Result<bool> {
        self.inner.purge_org(id).await
    }

    async fn insert_document(&mut self, document: &Document) -> anyhow::Result<()> {
        if self.fail_document_insert.load(Ordering::SeqCst) > 0
            && self.fail_document_insert.fetch_sub(1, Ordering::SeqCst) == 1
        {
            anyhow::bail!("the flaky store was told to fail a document insert");
        }
        self.inner.insert_document(document).await
    }

    async fn insert_snapshot(&mut self, snapshot: &SnapshotRow) -> anyhow::Result<()> {
        self.inner.insert_snapshot(snapshot).await
    }

    async fn document_by_id(&mut self, id: &str) -> anyhow::Result<Option<Document>> {
        self.inner.document_by_id(id).await
    }

    async fn set_document_name(&mut self, id: &str, name: &str) -> anyhow::Result<()> {
        self.inner.set_document_name(id, name).await
    }

    async fn set_document_folder(
        &mut self,
        id: &str,
        folder_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.inner.set_document_folder(id, folder_id).await
    }

    async fn mark_document_deleted(&mut self, id: &str, now: f64) -> anyhow::Result<bool> {
        self.inner.mark_document_deleted(id, now).await
    }

    async fn insert_folder(&mut self, folder: &Folder) -> anyhow::Result<()> {
        self.inner.insert_folder(folder).await
    }

    async fn folder_by_id(&mut self, id: &str) -> anyhow::Result<Option<Folder>> {
        self.inner.folder_by_id(id).await
    }

    async fn folders_in_project(&mut self, project_id: &str) -> anyhow::Result<Vec<Folder>> {
        self.inner.folders_in_project(project_id).await
    }

    async fn set_folder_name(&mut self, id: &str, name: &str) -> anyhow::Result<()> {
        self.inner.set_folder_name(id, name).await
    }

    async fn set_folder_parent(&mut self, id: &str, parent_id: Option<&str>) -> anyhow::Result<()> {
        self.inner.set_folder_parent(id, parent_id).await
    }

    async fn move_child_folders(
        &mut self,
        folder_id: &str,
        parent_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.inner.move_child_folders(folder_id, parent_id).await
    }

    async fn live_documents_in_folders(&mut self, folder_ids: &[Id]) -> anyhow::Result<Vec<Id>> {
        self.inner.live_documents_in_folders(folder_ids).await
    }

    async fn move_folder_documents(
        &mut self,
        folder_id: &str,
        parent_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.inner.move_folder_documents(folder_id, parent_id).await
    }

    async fn delete_folder(&mut self, id: &str) -> anyhow::Result<()> {
        self.inner.delete_folder(id).await
    }

    async fn insert_change(&mut self, change: &NewChange<'_>) -> anyhow::Result<bool> {
        {
            let mut refuse = self
                .refuse_change
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if refuse.is_some() && refuse.as_deref() == change.change_id {
                *refuse = None;
                return Ok(false);
            }
        }
        if change.change_id.is_none() && self.refuse_server_change.swap(false, Ordering::SeqCst) {
            return Ok(false);
        }
        let inserted = self.inner.insert_change(change).await?;
        if !inserted {
            self.duplicate_inserts.fetch_add(1, Ordering::SeqCst);
        }
        Ok(inserted)
    }

    async fn insert_changes(&mut self, changes: &[NewChange<'_>]) -> anyhow::Result<u64> {
        // A change this store was told to refuse is refused by `insert_change`: while one is
        // waiting, nothing goes in together (as when a row was left out), and the journal writes
        // the batch again one record at a time.
        let waiting = self
            .refuse_change
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
            || self.refuse_server_change.load(Ordering::SeqCst);
        if waiting {
            return Ok(0);
        }
        self.inner.insert_changes(changes).await
    }

    async fn set_document_head(
        &mut self,
        id: &str,
        head_seq: i64,
        updated_at: f64,
    ) -> anyhow::Result<()> {
        self.head_gate.pass().await;
        if self.fail_head_writes.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail head writes");
        }
        self.inner.set_document_head(id, head_seq, updated_at).await
    }

    async fn set_format_version(&mut self, id: &str, version: i64) -> anyhow::Result<()> {
        self.inner.set_format_version(id, version).await
    }

    async fn set_reverted_by(
        &mut self,
        document_id: &str,
        seq: i64,
        by: i64,
    ) -> anyhow::Result<bool> {
        if self.fail_reverted_by.load(Ordering::SeqCst) {
            anyhow::bail!("the flaky store was told to fail set_reverted_by");
        }
        self.inner.set_reverted_by(document_id, seq, by).await
    }

    async fn change_broke(
        &mut self,
        document_id: &str,
        seq: i64,
    ) -> anyhow::Result<Option<Option<String>>> {
        self.inner.change_broke(document_id, seq).await
    }

    async fn set_change_broke(
        &mut self,
        document_id: &str,
        seq: i64,
        broke: &str,
    ) -> anyhow::Result<()> {
        self.inner.set_change_broke(document_id, seq, broke).await
    }

    async fn insert_version(&mut self, version: &Version) -> anyhow::Result<bool> {
        self.inner.insert_version(version).await
    }

    async fn delete_version(&mut self, document_id: &str, id: &str) -> anyhow::Result<bool> {
        self.inner.delete_version(document_id, id).await
    }

    async fn replace_assembly_refs(
        &mut self,
        assembly_id: &str,
        rows: &[AssemblyRefRow],
        at_seq: i64,
    ) -> anyhow::Result<()> {
        self.ref_writes.fetch_add(1, Ordering::SeqCst);
        self.inner
            .replace_assembly_refs(assembly_id, rows, at_seq)
            .await
    }

    async fn lock_live_document(&mut self, id: &str) -> anyhow::Result<bool> {
        self.inner.lock_live_document(id).await
    }

    async fn lock_org(&mut self, id: &str) -> anyhow::Result<bool> {
        self.inner.lock_org(id).await
    }

    async fn lock_documents(&mut self, ids: &[Id]) -> anyhow::Result<()> {
        self.inner.lock_documents(ids).await
    }

    async fn assemblies_using(&mut self, part_id: &str) -> anyhow::Result<Vec<AssemblyUse>> {
        self.inner.assemblies_using(part_id).await
    }

    async fn assemblies_using_project(
        &mut self,
        project_id: &str,
    ) -> anyhow::Result<Vec<AssemblyUse>> {
        self.inner.assemblies_using_project(project_id).await
    }

    async fn snapshot_row(
        &mut self,
        document_id: &str,
        epoch: i64,
        seq: i64,
    ) -> anyhow::Result<Option<SnapshotRow>> {
        self.inner.snapshot_row(document_id, epoch, seq).await
    }

    async fn room_lease(&mut self, document_id: &str) -> anyhow::Result<Option<RoomLease>> {
        self.inner.room_lease(document_id).await
    }

    async fn node(&mut self, node_id: &str) -> anyhow::Result<Option<NodeRow>> {
        self.inner.node(node_id).await
    }

    async fn lock_room_lease(&mut self, document_id: &str) -> anyhow::Result<Option<i64>> {
        self.inner.lock_room_lease(document_id).await
    }

    async fn lock_room_lease_row(
        &mut self,
        document_id: &str,
    ) -> anyhow::Result<Option<RoomLease>> {
        self.inner.lock_room_lease_row(document_id).await
    }

    async fn insert_room_lease(&mut self, lease: &RoomLease) -> anyhow::Result<bool> {
        self.inner.insert_room_lease(lease).await
    }

    async fn take_room_lease(
        &mut self,
        document_id: &str,
        node_id: &str,
        expires_at: f64,
    ) -> anyhow::Result<Option<i64>> {
        self.inner
            .take_room_lease(document_id, node_id, expires_at)
            .await
    }

    async fn orgs_owned_alone(&mut self, user_id: &str) -> anyhow::Result<Vec<Org>> {
        self.inner.orgs_owned_alone(user_id).await
    }

    async fn user_org_ids(&mut self, user_id: &str) -> anyhow::Result<Vec<Id>> {
        self.inner.user_org_ids(user_id).await
    }

    async fn remove_memberships(&mut self, user_id: &str) -> anyhow::Result<Vec<Id>> {
        self.inner.remove_memberships(user_id).await
    }

    async fn org_document_ids(&mut self, org_id: &str) -> anyhow::Result<Vec<Id>> {
        self.inner.org_document_ids(org_id).await
    }

    async fn org_member_ids(&mut self, org_id: &str) -> anyhow::Result<Vec<Id>> {
        self.inner.org_member_ids(org_id).await
    }

    async fn org_view_only_ids(
        &mut self,
        org_id: &str,
        project_id: &str,
    ) -> anyhow::Result<Vec<Id>> {
        self.inner.org_view_only_ids(org_id, project_id).await
    }
}

/// A server admin (Ada, `ada@example.com`, the first account) who owns an organisation, "Robotics",
/// with one project, "Rover": the starting point of most tests, as the Python `World`.
pub struct World {
    pub admin: Token,
    pub admin_id: Id,
    pub org: Id,
    pub project: Id,
}

impl World {
    /// Registers the admin on an empty server and creates the organisation and the project.
    pub async fn new(server: &TestServer) -> anyhow::Result<Self> {
        let (status, body) = server
            .post(
                "/api/auth/register",
                None,
                json!({"email": "ada@example.com", "password": PASSWORD, "name": "Ada"}),
            )
            .await;
        anyhow::ensure!(status == StatusCode::CREATED, "register: {status} {body}");
        let admin = body["token"].as_str().unwrap_or_default().to_owned();
        let admin_id = body["user"]["id"].as_str().unwrap_or_default().to_owned();
        let (status, body) = server
            .post("/api/orgs", Some(&admin), json!({"name": "Robotics"}))
            .await;
        anyhow::ensure!(status == StatusCode::CREATED, "create org: {status} {body}");
        let org = body["id"].as_str().unwrap_or_default().to_owned();
        let (status, body) = server
            .post(
                &format!("/api/orgs/{org}/projects"),
                Some(&admin),
                json!({"name": "Rover"}),
            )
            .await;
        anyhow::ensure!(
            status == StatusCode::CREATED,
            "create project: {status} {body}"
        );
        let project = body["id"].as_str().unwrap_or_default().to_owned();
        Ok(Self {
            admin,
            admin_id,
            org,
            project,
        })
    }

    /// Invites `email` into the organisation with the organisation role `org_role` and, unless
    /// `role` is `None`, the project role `role` in the project, then registers the account with the
    /// invite (named `name`, or the address's local part). Answers its token and id; panics if
    /// either step fails.
    pub async fn invite(
        &self,
        server: &TestServer,
        email: &str,
        name: Option<&str>,
        role: Option<&str>,
        org_role: &str,
    ) -> (Token, Id) {
        let grants = match role {
            Some(role) => json!([{"project_id": self.project, "role": role}]),
            None => json!([]),
        };
        let (status, body) = server
            .post(
                &format!("/api/orgs/{}/invites", self.org),
                Some(&self.admin),
                json!({"email": email, "role": org_role, "projects": grants}),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let token = body["token"].as_str().expect("an invite token");
        server.register_invited(email, name, token).await
    }

    /// [`World::invite`] as a member of the organisation and an editor of the project.
    pub async fn editor(&self, server: &TestServer, email: &str) -> (Token, Id) {
        self.invite(server, email, None, Some("editor"), "member")
            .await
    }

    /// Creates a document in the project, as the Python `World.document`: `content` (default
    /// [`part`]) named `name` (default "Bracket"), by `token` (default the admin). Answers its id;
    /// panics unless the server answers 201.
    pub async fn document(
        &self,
        server: &TestServer,
        content: Option<Value>,
        name: Option<&str>,
        token: Option<&str>,
    ) -> Id {
        let (status, body) = server
            .post(
                &format!("/api/projects/{}/documents", self.project),
                Some(token.unwrap_or(&self.admin)),
                json!({"name": name.unwrap_or("Bracket"), "content": content.unwrap_or_else(part)}),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        body["id"].as_str().expect("an id").to_owned()
    }
}

/// The Python test suite's `PART`: a small openswx part (a sketch and an extrusion).
pub fn part() -> Value {
    json!({
        "format": "openswx-part", "version": 3, "name": "Bracket", "units": "mm",
        "material": {"name": null, "density": 1000.0}, "rollback": null, "active_config": "Default",
        "next_id": 3, "counters": {"Sketch": 1, "Boss-Extrude": 1}, "variables": {},
        "features": [
            {"id": "f1", "name": "Sketch1", "type": "sketch", "suppressed": false,
             "params": {"plane": "Top", "sketch": {"points": {"P1": [0, 0]}, "entities": {}, "counter": 1}}},
            {"id": "f2", "name": "Boss-Extrude1", "type": "extrude", "suppressed": false,
             "params": {"sketch": "Sketch1", "depth": 10}},
        ],
    })
}

/// A server with a [`World`] on it.
pub async fn world() -> (TestServer, World) {
    let server = TestServer::start().await;
    let world = World::new(&server).await.expect("the world is made");
    (server, world)
}

/// Blob storage that delegates to a real one and can be made slow or broken, and counts what it is
/// asked.
pub struct TestBlobs {
    inner: Arc<dyn Blobs>,
    exists_delay: Mutex<Duration>,
    put_delay: Mutex<Duration>,
    fail_exists: AtomicBool,
    fail_put: AtomicBool,
    fail_delete: AtomicBool,
    /// The one prefix whose removal fails, whatever `fail_delete` says.
    fail_delete_of: Mutex<Option<String>>,
    /// How many removals of a prefix were asked for.
    deletes: AtomicUsize,
    /// Shut: every removal of a prefix parks here, inside the storage call.
    pub delete_gate: oswx_server::room::Gate,
    /// Shut: every `exists` parks here, once counted (it is then running).
    pub exists_gate: oswx_server::room::Gate,
    /// Shut: every `put` (snapshots) parks here, once counted.
    pub put_gate: oswx_server::room::Gate,
    exists_calls: AtomicUsize,
    exists_now: AtomicUsize,
    exists_most: AtomicUsize,
    puts: AtomicUsize,
    put_failures: AtomicUsize,
}

impl TestBlobs {
    pub fn new(inner: Arc<dyn Blobs>) -> Self {
        Self {
            inner,
            exists_delay: Mutex::new(Duration::ZERO),
            put_delay: Mutex::new(Duration::ZERO),
            fail_exists: AtomicBool::new(false),
            fail_put: AtomicBool::new(false),
            fail_delete: AtomicBool::new(false),
            fail_delete_of: Mutex::new(None),
            deletes: AtomicUsize::new(0),
            delete_gate: oswx_server::room::Gate::default(),
            exists_gate: oswx_server::room::Gate::default(),
            put_gate: oswx_server::room::Gate::default(),
            exists_calls: AtomicUsize::new(0),
            exists_now: AtomicUsize::new(0),
            exists_most: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
            put_failures: AtomicUsize::new(0),
        }
    }

    /// Every `exists` waits this long first.
    pub fn exists_delay(&self, d: Duration) {
        *self
            .exists_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = d;
    }

    /// Every `put` (snapshots) waits this long first.
    pub fn put_delay(&self, d: Duration) {
        *self
            .put_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = d;
    }

    /// Makes `exists` fail (an outage) or delegate again.
    pub fn fail_exists(&self, fail: bool) {
        self.fail_exists.store(fail, Ordering::SeqCst);
    }

    /// Makes `put` fail or delegate again.
    /// Makes every removal of a prefix fail (`true`), as a storage that is away; or work again.
    pub fn fail_delete(&self, fail: bool) {
        self.fail_delete.store(fail, Ordering::SeqCst);
    }

    /// Makes the removal of this one prefix fail for good (`None`: of none).
    pub fn fail_delete_of(&self, prefix: Option<&str>) {
        *self
            .fail_delete_of
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = prefix.map(str::to_owned);
    }

    /// How many removals of a prefix were asked for so far.
    pub fn deletes(&self) -> usize {
        self.deletes.load(Ordering::SeqCst)
    }

    pub fn fail_put(&self, fail: bool) {
        self.fail_put.store(fail, Ordering::SeqCst);
    }

    /// How many `exists` calls were made.
    pub fn exists_calls(&self) -> usize {
        self.exists_calls.load(Ordering::SeqCst)
    }

    /// How many `exists` calls are running now.
    pub fn exists_running(&self) -> usize {
        self.exists_now.load(Ordering::SeqCst)
    }

    /// The most `exists` calls that were running at once.
    pub fn exists_most(&self) -> usize {
        self.exists_most.load(Ordering::SeqCst)
    }

    /// How many `put` calls were made (failed ones included).
    pub fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }

    /// How many `put` calls failed because the double was told to fail.
    pub fn put_failures(&self) -> usize {
        self.put_failures.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Blobs for TestBlobs {
    async fn put_stream(
        &self,
        key: &str,
        body: oswx_server::blobs::ByteStream,
        limit: u64,
    ) -> anyhow::Result<oswx_server::blobs::PutOutcome> {
        self.inner.put_stream(key, body, limit).await
    }

    async fn get_stream(
        &self,
        key: &str,
    ) -> anyhow::Result<Option<(u64, oswx_server::blobs::ByteStream)>> {
        self.inner.get_stream(key).await
    }

    async fn exists(&self, key: &str) -> anyhow::Result<bool> {
        self.exists_calls.fetch_add(1, Ordering::SeqCst);
        let now = self.exists_now.fetch_add(1, Ordering::SeqCst) + 1;
        self.exists_most.fetch_max(now, Ordering::SeqCst);
        let delay = *self
            .exists_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pause(delay).await;
        self.exists_gate.pass().await;
        self.exists_now.fetch_sub(1, Ordering::SeqCst);
        if self.fail_exists.load(Ordering::SeqCst) {
            anyhow::bail!("the test storage was told to fail exists");
        }
        self.inner.exists(key).await
    }

    async fn put(&self, key: &str, bytes: bytes::Bytes) -> anyhow::Result<()> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        let delay = *self
            .put_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pause(delay).await;
        self.put_gate.pass().await;
        if self.fail_put.load(Ordering::SeqCst) {
            self.put_failures.fetch_add(1, Ordering::SeqCst);
            anyhow::bail!("the test storage was told to fail put");
        }
        self.inner.put(key, bytes).await
    }

    async fn get(&self, key: &str) -> anyhow::Result<Option<bytes::Bytes>> {
        self.inner.get(key).await
    }

    fn upload_memory(&self) -> u64 {
        self.inner.upload_memory()
    }

    async fn delete_prefix(&self, prefix: &str) -> anyhow::Result<()> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        self.delete_gate.pass().await;
        let this_one = self
            .fail_delete_of
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_deref()
            == Some(prefix);
        if this_one || self.fail_delete.load(Ordering::SeqCst) {
            anyhow::bail!("the test storage was told to fail removals");
        }
        self.inner.delete_prefix(prefix).await
    }

    async fn delete(&self, key: &str) -> anyhow::Result<()> {
        self.inner.delete(key).await
    }

    async fn health(&self) -> anyhow::Result<()> {
        self.inner.health().await
    }
}

impl TestServer {
    /// Starts with the test settings changed by `settings` and the blob storage wrapped in a
    /// [`TestBlobs`], which is returned so the test can slow it down or break it. It stays in place
    /// across `restart`.
    pub async fn start_blobs(settings: impl FnOnce(&mut Settings)) -> (Self, Arc<TestBlobs>) {
        let mut handle = None;
        let server = Self::start_custom(settings, |s| {
            let blobs = Arc::new(TestBlobs::new(s.blobs.clone()));
            handle = Some(blobs.clone());
            s.blobs = blobs;
        })
        .await;
        (server, handle.expect("the state function ran"))
    }

    /// Every key in the server's storage that starts with `prefix`, sorted
    /// ([`TestStorage::stored_under`]).
    pub async fn stored_under(&self, prefix: &str) -> Vec<String> {
        self.storage.stored_under(prefix).await
    }

    /// The server's storage as the S3 storage it is, if it is ([`on_s3`]).
    pub fn s3_blobs(&self) -> Option<Arc<S3Blobs>> {
        match &self.storage {
            TestStorage::S3 { blobs, .. } => Some(blobs.clone()),
            TestStorage::Local(_) => None,
        }
    }

    /// The fake S3 server this test server keeps its files in, if it does ([`on_s3`] and no real
    /// endpoint).
    pub fn fake_s3(&self) -> Option<Arc<FakeS3>> {
        match &self.storage {
            TestStorage::S3 { fake, .. } => fake.clone(),
            TestStorage::Local(_) => None,
        }
    }

    /// The open room of a document (panics if there is none).
    pub fn room(&self, doc: &str) -> oswx_server::room::RoomHandle {
        self.state
            .hub
            .loaded(doc)
            .expect("the document's room is open")
    }

    /// What the open room of a document is now.
    pub async fn room_status(&self, doc: &str) -> oswx_server::room::RoomStatus {
        self.room(doc).status().await.expect("the room answers")
    }

    /// Stops the server as a shutdown does (rooms close, the journal writes what it holds), without
    /// starting it again.
    pub async fn stop(&mut self) {
        self.shutdown().await;
    }
}
