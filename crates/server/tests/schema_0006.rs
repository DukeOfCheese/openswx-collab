//! Migration 0006: `projects.kind` and `projects.org_visible`, and the queries around them.

mod common;

use std::path::Path;
use std::str::FromStr;

use common::{TestServer, world};
use oswx_server::store::{Project, ProjectKind, new_id};

#[test]
fn project_kind_parses_exactly() {
    assert_eq!("project".parse::<ProjectKind>(), Ok(ProjectKind::Project));
    assert_eq!("library".parse::<ProjectKind>(), Ok(ProjectKind::Library));
    assert_eq!(ProjectKind::Project.as_str(), "project");
    assert_eq!(ProjectKind::Library.as_str(), "library");
    for bad in [
        "Library",
        "PROJECT",
        "",
        "library ",
        " project",
        "libraries",
        "library\0",
    ] {
        assert!(ProjectKind::from_str(bad).is_err(), "{bad:?} is refused");
    }
}

#[test]
fn the_migration_declares_its_scope() {
    for dialect in ["sqlite", "postgres"] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("migrations")
            .join(dialect)
            .join("0006_libraries.sql");
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().next(), Some("-- scope: region"), "{dialect}");
    }
}

#[tokio::test]
async fn existing_projects_become_plain_visible_projects() {
    let (server, world) = world().await;
    // A project made through the route.
    let project = server
        .state
        .store
        .project_by_id(&world.project)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(project.kind, "project");
    assert!(project.org_visible);
    // A row as a pre-0006 database holds it: the two columns are not named, the defaults fill them.
    server
        .sql(&format!(
            "INSERT INTO projects (id, org_id, name, created_at, deleted_at) \
             VALUES ('old', '{}', 'Old', 1.0, NULL)",
            world.org
        ))
        .await;
    assert_eq!(
        server
            .scalar::<String>("SELECT kind FROM projects WHERE id = 'old'")
            .await,
        "project"
    );
    assert!(
        server
            .scalar::<bool>("SELECT org_visible FROM projects WHERE id = 'old'")
            .await
    );
    let old = server
        .state
        .store
        .project_by_id("old")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((old.kind.as_str(), old.org_visible), ("project", true));
}

#[tokio::test]
async fn set_project_kind_round_trips() {
    let (server, world) = world().await;
    let store = &server.state.store;
    for kind in [
        ProjectKind::Library,
        ProjectKind::Project,
        ProjectKind::Library,
    ] {
        let mut tx = store.begin().await.unwrap();
        tx.set_project_kind(&world.project, kind).await.unwrap();
        tx.commit().await.unwrap();
        let read = store.project_by_id(&world.project).await.unwrap().unwrap();
        assert_eq!(read.kind, kind.as_str());
        let mut tx = store.begin().await.unwrap();
        let read = tx.project_by_id(&world.project).await.unwrap().unwrap();
        assert_eq!(read.kind, kind.as_str());
        tx.rollback().await.unwrap();
        let listed = store.projects_in_org(&world.org).await.unwrap();
        assert_eq!(listed[0].kind, kind.as_str());
        let mine = store
            .member_projects(&world.org, &world.admin_id)
            .await
            .unwrap();
        assert_eq!(mine[0].kind, kind.as_str());
        assert!(mine[0].org_visible);
    }
}

async fn insert(
    server: &TestServer,
    org: &str,
    name: &str,
    kind: ProjectKind,
    visible: bool,
) -> String {
    let id = new_id();
    let mut tx = server.state.store.begin().await.unwrap();
    tx.insert_project(&Project {
        id: id.clone(),
        org_id: org.to_owned(),
        name: name.to_owned(),
        created_at: 1.0,
        kind: kind.as_str().to_owned(),
        org_visible: visible,
    })
    .await
    .unwrap();
    tx.commit().await.unwrap();
    id
}

#[tokio::test]
async fn org_libraries_lists_live_libraries_by_name() {
    let (server, world) = world().await;
    let store = &server.state.store;
    insert(&server, &world.org, "B", ProjectKind::Library, true).await;
    insert(&server, &world.org, "A", ProjectKind::Library, false).await;
    let gone = insert(&server, &world.org, "C", ProjectKind::Library, true).await;
    insert(&server, &world.org, "D", ProjectKind::Project, true).await;
    let mut tx = store.begin().await.unwrap();
    assert!(tx.mark_project_deleted(&gone, 2.0).await.unwrap());
    tx.commit().await.unwrap();

    let libraries = store.org_libraries(&world.org).await.unwrap();
    let names: Vec<_> = libraries.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["A", "B"]);
    assert!(libraries.iter().all(|p| p.kind == "library"));
    assert!(!libraries[0].org_visible && libraries[1].org_visible);
    assert!(store.org_libraries("nobody").await.unwrap().is_empty());
}
