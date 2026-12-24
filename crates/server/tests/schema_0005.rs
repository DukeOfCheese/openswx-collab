//! Migration 0005: the scope every later migration declares, the server's lock rows and the job lease
//! rows.

mod common;

use std::path::Path;

use common::TestServer;

/// The migrations of one dialect, by file name, from `0005` on.
fn migrations_from_0005(dialect: &str) -> Vec<(String, String)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("migrations")
        .join(dialect);
    let mut found: Vec<(String, String)> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter_map(|path| {
            let name = path.file_name()?.to_str()?.to_owned();
            let number: u32 = name.get(..4)?.parse().ok()?;
            (number >= 5).then(|| (name, std::fs::read_to_string(&path).unwrap()))
        })
        .collect();
    found.sort();
    found
}

#[test]
fn every_migration_from_0005_declares_its_scope() {
    let sqlite = migrations_from_0005("sqlite");
    let postgres = migrations_from_0005("postgres");
    assert!(!sqlite.is_empty());
    assert_eq!(
        sqlite.iter().map(|m| &m.0).collect::<Vec<_>>(),
        postgres.iter().map(|m| &m.0).collect::<Vec<_>>(),
        "both dialects carry the same migrations"
    );
    for ((name, sqlite), (_, postgres)) in sqlite.iter().zip(&postgres) {
        let first = |text: &str| text.lines().next().unwrap_or_default().trim().to_owned();
        let line = first(sqlite);
        assert!(
            ["-- scope: both", "-- scope: directory", "-- scope: region"].contains(&line.as_str()),
            "{name}: the first line is {line:?}, not a scope"
        );
        assert_eq!(line, first(postgres), "{name}: the scopes differ");
    }
}

/// (In a whole database and in a split server's directory; a region's has no directory events.)
#[tokio::test]
async fn server_locks_holds_the_seats_and_directory_events_rows() {
    let server = TestServer::start().await;
    for name in ["seats", "directory_events"] {
        let query = format!("SELECT COUNT(*) FROM server_locks WHERE name = '{name}'");
        assert_eq!(server.account_scalar::<i64>(&query).await, 1, "{name}");
    }
    assert_eq!(
        server
            .account_scalar::<i64>("SELECT COUNT(*) FROM server_locks")
            .await,
        2
    );
}

#[tokio::test]
async fn job_lease_rows_round_trip() {
    let server = TestServer::start().await;
    let store = &server.state.store;
    assert_eq!(store.job_lease("sweep").await.unwrap(), None);

    let mut tx = store.begin().await.unwrap();
    assert!(tx.insert_job_lease("sweep").await.unwrap());
    assert!(!tx.insert_job_lease("sweep").await.unwrap());
    let mut row = tx.lock_job_lease("sweep").await.unwrap().unwrap();
    assert_eq!(
        (row.name.as_str(), row.node_id.as_str(), row.epoch),
        ("sweep", "", 0)
    );
    assert!(tx.lock_job_lease("other").await.unwrap().is_none());
    row.node_id = "n1".into();
    row.epoch = 3;
    row.expires_at = 42.5;
    tx.set_job_lease(&row).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(store.job_lease("sweep").await.unwrap(), Some(row.clone()));

    let mut tx = store.begin().await.unwrap();
    assert!(tx.insert_job_lease("keep").await.unwrap());
    let mut kept = tx.lock_job_lease("keep").await.unwrap().unwrap();
    kept.node_id = "n2".into();
    tx.set_job_lease(&kept).await.unwrap();
    tx.release_job_leases("n1").await.unwrap();
    tx.commit().await.unwrap();
    let released = store.job_lease("sweep").await.unwrap().unwrap();
    assert_eq!(released.node_id, "");
    assert_eq!(released.epoch, 3, "a release keeps the epoch");
    assert_eq!(
        store.job_lease("keep").await.unwrap().unwrap().node_id,
        "n2"
    );
}
