//! Migration 0007: `projects.kind` is `project` or `library` and nothing else (a CHECK on
//! PostgreSQL, two triggers on SQLite). Runs on whichever database the suite uses.

mod common;

use std::path::Path;

use common::world;

#[test]
fn the_migration_declares_its_scope() {
    for dialect in ["sqlite", "postgres"] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("migrations")
            .join(dialect)
            .join("0007_project_kind_check.sql");
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().next(), Some("-- scope: region"), "{dialect}");
    }
}

#[tokio::test]
async fn a_kind_other_than_project_or_library_is_refused() {
    let (server, world) = world().await;
    // Both kinds are accepted, by an insert and by an update.
    for (n, kind) in ["project", "library"].into_iter().enumerate() {
        server
            .sql(&format!(
                "INSERT INTO projects (id, org_id, name, created_at, kind) \
                 VALUES ('ok{n}', '{}', 'Ok', 1.0, '{kind}')",
                world.org
            ))
            .await;
        server
            .sql(&format!(
                "UPDATE projects SET kind = '{kind}' WHERE id = 'ok{n}'"
            ))
            .await;
    }
    // Anything else is not: not on insert, not on update.
    for bad in ["Library", "", "libraries", "project ", "x"] {
        let insert = server
            .try_sql(&format!(
                "INSERT INTO projects (id, org_id, name, created_at, kind) \
                 VALUES ('bad', '{}', 'Bad', 1.0, '{bad}')",
                world.org
            ))
            .await;
        assert!(insert.is_err(), "an insert of kind {bad:?} was accepted");
        let update = server
            .try_sql(&format!(
                "UPDATE projects SET kind = '{bad}' WHERE id = '{}'",
                world.project
            ))
            .await;
        assert!(update.is_err(), "an update to kind {bad:?} was accepted");
    }
    assert_eq!(
        server
            .scalar::<i64>("SELECT COUNT(*) FROM projects WHERE id = 'bad'")
            .await,
        0
    );
    assert_eq!(
        server
            .scalar::<String>(&format!(
                "SELECT kind FROM projects WHERE id = '{}'",
                world.project
            ))
            .await,
        "project"
    );
}
