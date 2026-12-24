//! The extension's access to the database: its own tables, values, the server's transaction, the
//! scope of its migrations, and `start`.

mod common;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use common::TestServer;
use oswx_server::ext::{Dialect, Extensions, Migration, Scope};
use oswx_server::ext_db::Value;
use oswx_server::state::AppState;

/// The probe extension: one table of every kind of column, and one table for each scope.
struct Items {
    started: Mutex<Vec<AppState>>,
    panic_on_start: bool,
}

impl Items {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: Mutex::new(Vec::new()),
            panic_on_start: false,
        })
    }
}

#[async_trait]
impl Extensions for Items {
    fn migrations(&self, dialect: Dialect) -> Vec<Migration> {
        let items = match dialect {
            Dialect::Sqlite => {
                "CREATE TABLE ext_items (id VARCHAR(16) PRIMARY KEY, n BIGINT, r DOUBLE PRECISION, \
                 t TEXT, b BOOLEAN, x BLOB)"
            }
            Dialect::Postgres => {
                "CREATE TABLE ext_items (id VARCHAR(16) PRIMARY KEY, n BIGINT, r DOUBLE PRECISION, \
                 t TEXT, b BOOLEAN, x BYTEA)"
            }
        };
        vec![
            Migration {
                id: "0001_items",
                scope: Scope::Directory,
                sql: items,
            },
            Migration {
                id: "0002_regional",
                scope: Scope::Region,
                sql: "CREATE TABLE ext_regional (id VARCHAR(16) PRIMARY KEY)",
            },
            Migration {
                id: "0003_everywhere",
                scope: Scope::Both,
                sql: "CREATE TABLE ext_everywhere (id VARCHAR(16) PRIMARY KEY)",
            },
        ]
    }

    fn start(&self, state: AppState) {
        self.started.lock().unwrap().push(state);
        assert!(!self.panic_on_start, "the extension's start panics");
    }
}

/// Waits for the serve task to build the app (it starts there), then a moment more to see that it
/// does not start twice.
async fn started(ext: &Items) -> usize {
    for _ in 0..100 {
        if !ext.started.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    ext.started.lock().unwrap().len()
}

async fn server() -> (TestServer, Arc<Items>) {
    let ext = Items::new();
    (TestServer::start_ext(ext.clone(), |_| {}).await, ext)
}

const INSERT: &str = "INSERT INTO ext_items (id, n, r, t, b, x) VALUES ($1, $2, $3, $4, $5, $6)";

fn s(text: &str) -> Value {
    Value::Text(text.to_owned())
}

/// The rows of `ext_items`, which is the directory's (with one database, the one).
async fn count(server: &TestServer) -> i64 {
    server
        .account_scalar("SELECT COUNT(*) FROM ext_items")
        .await
}

#[tokio::test]
async fn an_extension_writes_and_reads_its_own_table() {
    let (server, _) = server().await;
    let db = server.state.ext_db(Scope::Directory);
    assert_eq!(db.scope(), Scope::Directory);
    assert_eq!(db.clone().with_scope(Scope::Region).scope(), Scope::Region);
    let mut tx = db.begin().await.unwrap();
    for (id, n) in [("a", 1), ("b", 2)] {
        let args = [
            s(id),
            Value::Int(n),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ];
        assert_eq!(tx.execute(INSERT, &args).await.unwrap(), 1);
    }
    assert_eq!(
        tx.execute("UPDATE ext_items SET n = n + $1", &[Value::Int(10)])
            .await
            .unwrap(),
        2
    );
    let inside = tx
        .fetch_optional("SELECT n FROM ext_items WHERE id = $1", &[s("a")])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inside.int("n").unwrap(), 11);
    tx.commit().await.unwrap();

    let rows = db
        .fetch_all("SELECT id, n FROM ext_items ORDER BY id", &[])
        .await
        .unwrap();
    let got: Vec<_> = rows
        .iter()
        .map(|r| (r.text("id").unwrap().to_owned(), r.int("n").unwrap()))
        .collect();
    assert_eq!(got, [("a".to_owned(), 11), ("b".to_owned(), 12)]);
    assert!(
        db.fetch_optional("SELECT n FROM ext_items WHERE id = $1", &[s("zz")])
            .await
            .unwrap()
            .is_none()
    );
    let row = &rows[0];
    assert!(row.get("nope").is_none());
    assert!(row.int("nope").is_err());
    assert!(row.text("n").is_err(), "another type is an error");
    assert!(row.int("id").is_err());
}

/// `fetch_optional` stops at the first row: a second row that cannot be computed is never asked
/// for (`fetch_all` over the same query fails).
#[tokio::test]
async fn fetch_optional_reads_only_the_first_row() {
    let (server, _) = server().await;
    let db = server.state.ext_db(Scope::Both);
    // (SQLite only: PostgreSQL sends the error that ends the query along with the first row, and
    // sqlx reports it, so the second row cannot be shown unread there.)
    if db.dialect() != Dialect::Sqlite {
        return;
    }
    let sql = "SELECT 1 AS n UNION ALL SELECT abs(-9223372036854775807 - 1)";
    assert!(
        db.fetch_all(sql, &[]).await.is_err(),
        "the second row fails"
    );
    let row = db.fetch_optional(sql, &[]).await.unwrap().unwrap();
    assert_eq!(row.int("n").unwrap(), 1);
    let mut tx = db.begin().await.unwrap();
    let row = tx.fetch_optional(sql, &[]).await.unwrap().unwrap();
    assert_eq!(row.int("n").unwrap(), 1);
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn values_round_trip_on_both_databases() {
    let (server, _) = server().await;
    let db = server.state.ext_db(Scope::Directory);
    let mut tx = db.begin().await.unwrap();
    // A row of nulls: the column types are the table's, whatever the dialect.
    tx.execute(
        INSERT,
        &[
            s("nulls"),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    )
    .await
    .unwrap();
    for (id, n) in [("min", i64::MIN), ("max", i64::MAX)] {
        let args = [
            s(id),
            Value::Int(n),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ];
        tx.execute(INSERT, &args).await.unwrap();
    }
    tx.execute(
        INSERT,
        &[
            s("rest"),
            Value::Null,
            Value::Real(-0.5),
            s("Grüße 🎉"),
            Value::Bool(true),
            Value::Bytes(vec![0, 255]),
        ],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let one = |id: &'static str| {
        let db = db.clone();
        async move {
            db.fetch_optional("SELECT * FROM ext_items WHERE id = $1", &[s(id)])
                .await
                .unwrap()
                .unwrap()
        }
    };
    let nulls = one("nulls").await;
    for column in ["n", "r", "t", "b", "x"] {
        assert_eq!(nulls.get(column), Some(&Value::Null), "{column}");
    }
    assert_eq!(nulls.opt_text("t").unwrap(), None);
    assert_eq!(one("min").await.int("n").unwrap(), i64::MIN);
    assert_eq!(one("max").await.int("n").unwrap(), i64::MAX);
    let rest = one("rest").await;
    assert!((rest.real("r").unwrap() - -0.5).abs() < f64::EPSILON);
    assert_eq!(rest.text("t").unwrap(), "Grüße 🎉");
    assert_eq!(rest.opt_text("t").unwrap(), Some("Grüße 🎉"));
    assert!(rest.bool("b").unwrap());
    assert_eq!(rest.bytes("x").unwrap(), [0, 255]);
}

#[tokio::test]
async fn a_write_in_the_servers_transaction_is_all_or_nothing() {
    let (server, _) = server().await;
    let store = &server.state.store;
    let accounts = &server.state.accounts;
    let split = server.state.settings.is_split();
    let args = [
        s("t"),
        Value::Int(1),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
    ];

    // The server's transaction on the database that has the table: split, that is the
    // accounts' (the directory's); else the one there is.
    if split {
        let mut tx = accounts.begin_accounts().await.unwrap();
        assert_eq!(
            tx.ext().dialect(),
            server.state.ext_db(Scope::Directory).dialect()
        );
        tx.ext().execute(INSERT, &args).await.unwrap();
        let seen = tx
            .ext()
            .fetch_all("SELECT id FROM ext_items", &[])
            .await
            .unwrap();
        assert_eq!(seen.len(), 1, "the transaction sees its own write");
        tx.rollback().await.unwrap();
        assert_eq!(count(&server).await, 0);

        let mut tx = accounts.begin_accounts().await.unwrap();
        tx.ext().execute(INSERT, &args).await.unwrap();
        tx.commit().await.unwrap();
    } else {
        let mut tx = store.begin().await.unwrap();
        assert_eq!(
            tx.ext().dialect(),
            server.state.ext_db(Scope::Both).dialect()
        );
        tx.ext().execute(INSERT, &args).await.unwrap();
        let seen = tx
            .ext()
            .fetch_all("SELECT id FROM ext_items", &[])
            .await
            .unwrap();
        assert_eq!(seen.len(), 1, "the transaction sees its own write");
        tx.rollback().await.unwrap();
        assert_eq!(count(&server).await, 0);

        let mut tx = store.begin().await.unwrap();
        tx.ext().execute(INSERT, &args).await.unwrap();
        tx.commit().await.unwrap();
    }
    assert_eq!(count(&server).await, 1);

    // And the region's transaction, on the region's own table.
    const REGIONAL: &str = "INSERT INTO ext_regional (id) VALUES ($1)";
    const KEPT: &str = "SELECT COUNT(*) FROM ext_regional";
    let mut tx = store.begin().await.unwrap();
    tx.ext().execute(REGIONAL, &[s("r")]).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(server.scalar::<i64>(KEPT).await, 0);
    let mut tx = store.begin().await.unwrap();
    tx.ext().execute(REGIONAL, &[s("r")]).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(server.scalar::<i64>(KEPT).await, 1);
}

#[tokio::test]
async fn nan_infinity_and_the_zero_character_are_refused() {
    let (server, _) = server().await;
    let db = server.state.ext_db(Scope::Directory);
    let hostile = [
        Value::Real(f64::NAN),
        Value::Real(f64::INFINITY),
        Value::Real(f64::NEG_INFINITY),
        s("a\0b"),
        s("\0"),
    ];
    for value in hostile {
        let args = [
            s("h"),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ];
        let mut args = args.to_vec();
        // The bad value goes in the column that takes its type, and in the id.
        match &value {
            Value::Real(_) => args[2] = value.clone(),
            _ => args[3] = value.clone(),
        }
        let mut tx = db.begin().await.unwrap();
        let err = tx.execute(INSERT, &args).await.unwrap_err();
        assert!(!format!("{err:#}").is_empty());
        assert!(
            tx.fetch_all("SELECT $1", std::slice::from_ref(&value))
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        assert!(
            db.fetch_all("SELECT $1", std::slice::from_ref(&value))
                .await
                .is_err()
        );
        assert!(
            db.fetch_optional("SELECT $1", std::slice::from_ref(&value))
                .await
                .is_err()
        );
    }
    assert_eq!(count(&server).await, 0);
}

#[tokio::test]
async fn a_nested_begin_is_refused_on_sqlite() {
    if common::on_postgres() {
        return;
    }
    let (server, _) = server().await;
    let mut tx = server.state.store.begin().await.unwrap();
    let Err(err) = server.state.ext_db(Scope::Directory).begin().await else {
        panic!("a second transaction in the same task was opened");
    };
    assert!(err.to_string().contains("use savepoint()"), "{err}");
    // The server's own transaction is still usable, and through it the extension's SQL.
    tx.ext()
        .execute(
            INSERT,
            &[
                s("x"),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(&server).await, 1);
}

#[tokio::test]
async fn the_scope_of_each_extension_migration_is_recorded() {
    let (server, _) = server().await;
    let recorded = async |scope| {
        let rows = server
            .state
            .ext_db(scope)
            .fetch_all(
                "SELECT version, scope FROM extension_migrations ORDER BY version",
                &[],
            )
            .await
            .unwrap();
        rows.iter()
            .map(|r| {
                (
                    r.int("version").unwrap(),
                    r.text("scope").unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>()
    };
    let directory = (1, "directory".to_owned());
    let region = (2, "region".to_owned());
    let both = (3, "both".to_owned());
    // A split server's databases each record what was applied to them.
    if server.state.settings.is_split() {
        assert_eq!(recorded(Scope::Directory).await, [directory, both.clone()]);
        assert_eq!(recorded(Scope::Region).await, [region, both]);
    } else {
        assert_eq!(recorded(Scope::Both).await, [directory, region, both]);
    }
}

#[tokio::test]
async fn start_is_called_once_with_the_state() {
    let (server, ext) = server().await;
    assert_eq!(started(&ext).await, 1);
    let started = ext.started.lock().unwrap();
    assert!(Arc::ptr_eq(&started[0].store, &server.state.store));
    assert!(Arc::ptr_eq(&started[0].ext, &server.state.ext));
}

#[tokio::test]
async fn a_panicking_start_does_not_stop_the_server() {
    let ext = Arc::new(Items {
        started: Mutex::new(Vec::new()),
        panic_on_start: true,
    });
    let server = TestServer::start_ext(ext.clone(), |_| {}).await;
    assert_eq!(started(&ext).await, 1);
    let answer = reqwest::get(format!("{}/api/health", server.base))
        .await
        .unwrap();
    assert_eq!(answer.status(), 200);
}
