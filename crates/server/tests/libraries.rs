//! Libraries: `kind` at project creation and in `PATCH`, the organisation's libraries route, the
//! kind-change event, and what a kind change does to open documents and to assemblies.
//! (Members with no role row see a library by Task 2's rule; the flow tests of Task 4 cover them.)
//! On SQLite, or on PostgreSQL when the tests run against it.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::*;
use oswx_server::ext::{Context, Event, Extensions};
use reqwest::StatusCode;
use serde_json::{Value, json};

const BAD_KIND: &str = "kind must be \"project\" or \"library\"";

async fn new_project(
    server: &TestServer,
    w: &World,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    server
        .post(&format!("/api/orgs/{}/projects", w.org), Some(token), body)
        .await
}

async fn list(server: &TestServer, w: &World, token: &str, what: &str) -> Vec<Value> {
    let (s, body) = server
        .get(&format!("/api/orgs/{}/{what}", w.org), Some(token))
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    body.as_array().unwrap().clone()
}

fn names(list: &[Value]) -> Vec<&str> {
    list.iter().map(|p| p["name"].as_str().unwrap()).collect()
}

async fn patch(
    server: &TestServer,
    project: &str,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    server
        .patch(&format!("/api/projects/{project}"), Some(token), body)
        .await
}

async fn kind_of(server: &TestServer, project: &str) -> String {
    server
        .state
        .store
        .project_by_id(project)
        .await
        .unwrap()
        .unwrap()
        .kind
}

#[tokio::test]
async fn a_project_is_created_as_a_library_and_listed() {
    let (server, w) = world().await;
    let (bob, _) = w
        .invite(&server, "bob@example.com", None, None, "member")
        .await;
    let (s, body) = new_project(
        &server,
        &w,
        &bob,
        json!({"name": "Fasteners", "kind": "library"}),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    assert_eq!(
        body,
        json!({"id": id, "name": "Fasteners", "org_id": w.org, "role": "owner",
               "kind": "library", "org_visible": true})
    );
    assert_eq!(kind_of(&server, &id).await, "library");
    // a plain project, with `kind` null or absent
    for extra in [json!({}), json!({"kind": null}), json!({"kind": "project"})] {
        let mut b = json!({"name": "Plain"});
        b.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let (s, body) = new_project(&server, &w, &bob, b).await;
        assert_eq!(s, StatusCode::CREATED, "{body}");
        assert_eq!(body["kind"], "project");
        assert_eq!(body["org_visible"], true);
    }
    // listed for its creator, in /projects and in /libraries
    let all = list(&server, &w, &bob, "projects").await;
    let fasteners = all.iter().find(|p| p["name"] == "Fasteners").unwrap();
    assert_eq!(fasteners["kind"], "library");
    assert_eq!(fasteners["org_visible"], true);
    assert_eq!(fasteners["role"], "owner");
    let libraries = list(&server, &w, &bob, "libraries").await;
    assert_eq!(
        libraries,
        vec![
            json!({"id": id, "name": "Fasteners", "org_id": w.org, "role": "owner",
                    "kind": "library", "org_visible": true})
        ]
    );
    // the plain project is not in /libraries; the admin sees the library too
    assert_eq!(
        names(&list(&server, &w, &w.admin, "libraries").await),
        ["Fasteners"]
    );
}

#[tokio::test]
async fn turning_a_library_into_a_project_keeps_members_with_a_row() {
    let (server, w) = world().await;
    let (dan, _) = w
        .invite(&server, "dan@example.com", None, Some("viewer"), "member")
        .await;
    let doc = w.document(&server, None, None, None).await;
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let mut dan = Live::connect(&server, &doc, &dan).await;
    let mut ada = Live::connect(&server, &doc, &w.admin).await;
    // library -> project: dan has a row of his own, so he stays; so does the admin
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": "project"})).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(kind_of(&server, &w.project).await, "project");
    pause(Duration::from_millis(300)).await;
    dan.drain().await;
    ada.drain().await;
    // project -> library closes nothing either
    let (s, _) = patch(&server, &w.project, &w.admin, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::OK);
    pause(Duration::from_millis(300)).await;
    dan.drain().await;
    ada.drain().await;
    assert_eq!(kind_of(&server, &w.project).await, "library");
}

#[tokio::test]
async fn only_an_owner_changes_the_kind() {
    let (server, w) = world().await;
    let (editor, _) = w.editor(&server, "ed@example.com").await;
    let (outsider, _) = w
        .invite(&server, "out@example.com", None, None, "member")
        .await;
    let (s, body) = patch(&server, &w.project, &editor, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    assert_eq!(body, json!({"detail": "needs the project role owner"}));
    let (s, body) = patch(&server, &w.project, &outsider, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"detail": "no such project"}));
    assert_eq!(kind_of(&server, &w.project).await, "project");
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn a_hostile_kind_is_refused() {
    let (server, w) = world().await;
    let long = "x".repeat(1000);
    for bad in [
        json!("Library"),
        json!("PROJECT"),
        json!(""),
        json!(" library"),
        json!(long),
        json!("library\u{0}"),
        json!(7),
        json!(true),
        json!(["library"]),
        json!({"kind": "library"}),
    ] {
        let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": bad})).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
        assert_eq!(body, json!({"detail": BAD_KIND}), "{bad}");
        let (s, body) = new_project(&server, &w, &w.admin, json!({"name": "X", "kind": bad})).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
        assert_eq!(body, json!({"detail": BAD_KIND}), "{bad}");
    }
    // nothing was made or changed
    assert_eq!(kind_of(&server, &w.project).await, "project");
    assert_eq!(list(&server, &w, &w.admin, "projects").await.len(), 1);
    // null is "not given"
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": null})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body, json!({"detail": "nothing to change"}));
    let (s, body) = patch(
        &server,
        &w.project,
        &w.admin,
        json!({"kind": null, "name": "Rover 2"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], "project");
}

#[tokio::test]
async fn patch_with_nothing_to_change_is_422() {
    let (server, w) = world().await;
    for body in [
        json!({}),
        json!({"name": null}),
        json!({"name": null, "kind": null}),
    ] {
        let (s, answer) = patch(&server, &w.project, &w.admin, body.clone()).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(answer, json!({"detail": "nothing to change"}), "{body}");
    }
    // a name that is not text is refused as before
    let (s, _) = patch(&server, &w.project, &w.admin, json!({"name": 1})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn name_and_kind_change_together() {
    let (server, w) = world().await;
    let (s, body) = patch(
        &server,
        &w.project,
        &w.admin,
        json!({"name": " Hardware ", "kind": "library"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"id": w.project, "name": "Hardware", "org_id": w.org, "role": "owner",
               "kind": "library", "org_visible": true})
    );
    let stored = server
        .state
        .store
        .project_by_id(&w.project)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (stored.name.as_str(), stored.kind.as_str()),
        ("Hardware", "library")
    );
    // kind alone keeps the name; name alone keeps the kind
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": "project"})).await;
    assert_eq!(
        (s, body["name"].as_str(), body["kind"].as_str()),
        (StatusCode::OK, Some("Hardware"), Some("project"))
    );
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"name": "Rover"})).await;
    assert_eq!(
        (s, body["name"].as_str(), body["kind"].as_str()),
        (StatusCode::OK, Some("Rover"), Some("project"))
    );
}

/// What a recording extension is told.
#[derive(Clone, Default)]
struct Probe(Arc<Mutex<Vec<(Context, Event)>>>);

#[async_trait]
impl Extensions for Probe {
    async fn on_event(&self, delivery: &oswx_server::ext::Delivery) -> anyhow::Result<()> {
        let ctx = &delivery.ctx;
        let event = &delivery.event;
        self.0.lock().unwrap().push((ctx.clone(), event.clone()));
        Ok(())
    }
}

impl Probe {
    fn events(&self) -> Vec<Event> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, e)| e.clone())
            .collect()
    }

    /// The events of a project (not the setup's), once `n` of them have come.
    async fn project_events(&self, project: &str, n: usize) -> Vec<Event> {
        for _ in 0..100 {
            let found: Vec<Event> = self
                .events()
                .into_iter()
                .filter(|e| match e {
                    Event::ProjectRenamed { project: p, .. }
                    | Event::ProjectKindChanged { project: p, .. } => p == project,
                    _ => false,
                })
                .collect();
            if found.len() >= n {
                return found;
            }
            pause(Duration::from_millis(50)).await;
        }
        panic!("the events did not come: {:?}", self.events());
    }
}

#[tokio::test]
async fn the_kind_change_emits_an_event() {
    let probe = Probe::default();
    let server = TestServer::start_ext(Arc::new(probe.clone()), |_| {}).await;
    let w = World::new(&server).await.unwrap();
    let (s, _) = patch(&server, &w.project, &w.admin, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::OK);
    server.drained().await;
    let seen = probe.project_events(&w.project, 1).await;
    assert_eq!(
        seen,
        vec![Event::ProjectKindChanged {
            org: w.org.clone(),
            project: w.project.clone(),
            kind: "library".into(),
            by: w.admin_id.clone(),
        }]
    );
    let value = serde_json::to_value(&seen[0]).unwrap();
    assert_eq!(value["type"], "project_kind_changed");
    // a kind that does not change announces nothing, and writes nothing
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": "library"})).await;
    assert_eq!(
        (s, body["kind"].as_str()),
        (StatusCode::OK, Some("library"))
    );
    // both at once: the rename comes first, then the kind
    let (s, _) = patch(
        &server,
        &w.project,
        &w.admin,
        json!({"name": "Hardware", "kind": "project"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    server.drained().await;
    let seen = probe.project_events(&w.project, 3).await;
    assert_eq!(seen.len(), 3, "{seen:?}");
    assert!(matches!(seen[1], Event::ProjectRenamed { .. }), "{seen:?}");
    assert!(
        matches!(
            &seen[2],
            Event::ProjectKindChanged { kind, .. } if kind == "project"
        ),
        "{seen:?}"
    );
    // a rename alone emits only the rename
    patch(&server, &w.project, &w.admin, json!({"name": "Rover"})).await;
    server.drained().await;
    let seen = probe.project_events(&w.project, 4).await;
    assert_eq!(probe.project_events(&w.project, 4).await.len(), seen.len());
    assert_eq!(seen.len(), 4);
}

#[tokio::test]
async fn libraries_route_is_404_for_non_members() {
    let (server, w) = world().await;
    // eve once joined, and left (a person with an account and no place in the organisation)
    let (stranger, eve) = w
        .invite(&server, "eve@example.com", None, None, "member")
        .await;
    server
        .sql(&format!("DELETE FROM org_members WHERE user_id = '{eve}'"))
        .await;
    let (s, body) = server
        .get(&format!("/api/orgs/{}/libraries", w.org), Some(&stranger))
        .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"detail": "no such organisation"}));
    let (s, _) = server
        .get(&format!("/api/orgs/{}/libraries", w.org), None)
        .await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    let (s, body) = server.get("/api/orgs/nope/libraries", Some(&w.admin)).await;
    assert_eq!(
        (s, body),
        (
            StatusCode::NOT_FOUND,
            json!({"detail": "no such organisation"})
        )
    );
}

#[tokio::test]
async fn a_hidden_library_is_listed_to_admins_and_rows() {
    let (server, w) = world().await;
    let (bob, bob_id) = w
        .invite(&server, "bob@example.com", None, None, "member")
        .await;
    let (_, body) = new_project(
        &server,
        &w,
        &w.admin,
        json!({"name": "Secret", "kind": "library"}),
    )
    .await;
    let id = body["id"].as_str().unwrap().to_owned();
    server
        .sql(&format!(
            "UPDATE projects SET org_visible = FALSE WHERE id = '{id}'"
        ))
        .await;
    let admin_view = list(&server, &w, &w.admin, "libraries").await;
    assert_eq!(names(&admin_view), ["Secret"]);
    assert_eq!(admin_view[0]["org_visible"], false);
    // a member with no row does not see it (hidden: not in either list)
    assert!(list(&server, &w, &bob, "libraries").await.is_empty());
    assert_eq!(
        names(&list(&server, &w, &bob, "projects").await),
        Vec::<&str>::new()
    );
    // a member with a row of their own does
    let (s, body) = server
        .put(
            &format!("/api/projects/{id}/members/{bob_id}"),
            Some(&w.admin),
            json!({"role": "viewer"}),
        )
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let bob_view = list(&server, &w, &bob, "libraries").await;
    assert_eq!(names(&bob_view), ["Secret"]);
    assert_eq!(bob_view[0]["role"], "viewer");
}

#[tokio::test]
async fn a_used_library_cannot_become_a_project() {
    let (server, w) = world().await;
    let (carol, _) = w
        .invite(&server, "carol@example.com", Some("Carol"), None, "member")
        .await;
    let (_, lib) = new_project(
        &server,
        &w,
        &carol,
        json!({"name": "Hardware", "kind": "library"}),
    )
    .await;
    let lib = lib["id"].as_str().unwrap().to_owned();
    let (s, bolt) = server
        .post(
            &format!("/api/projects/{lib}/documents"),
            Some(&carol),
            json!({"name": "Bolt", "content": {"features": []}}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{bolt}");
    let bolt = bolt["id"].as_str().unwrap();
    // the organisation owner builds on it in a project carol cannot open
    let (s, rover) = server
        .post(
            &format!("/api/projects/{}/documents", w.project),
            Some(&w.admin),
            json!({"name": "TopSecretRover", "kind": "assembly",
                   "content": assembly(vec![component("c1", bolt, 0, None)], vec![])}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{rover}");
    let rover = rover["id"].as_str().unwrap().to_owned();
    // carol: refused; the hidden assembly is neither named nor counted
    let (s, body) = patch(&server, &lib, &carol, json!({"kind": "project"})).await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert!(!body.to_string().contains("TopSecretRover"));
    assert_eq!(
        body["detail"],
        json!({"message": "assemblies in other projects use parts or subassemblies of this library",
               "assemblies": [], "in_projects_you_cannot_open": true, "copy_instead": true})
    );
    assert_eq!(kind_of(&server, &lib).await, "library");
    // the organisation owner is shown the assembly (the name does not change anything)
    let (s, body) = patch(
        &server,
        &lib,
        &w.admin,
        json!({"name": "Hardware 2", "kind": "project"}),
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert_eq!(
        body["detail"],
        json!({"message": "assemblies in other projects use parts or subassemblies of this library",
               "assemblies": [{"id": rover, "name": "TopSecretRover"}],
               "in_projects_you_cannot_open": false, "copy_instead": true})
    );
    // rolled back whole: the rename did not happen either
    let stored = server
        .state
        .store
        .project_by_id(&lib)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (stored.name.as_str(), stored.kind.as_str()),
        ("Hardware", "library")
    );
    // a project's deletion 409 has no `copy_instead`
    let (s, body) = server
        .delete(&format!("/api/projects/{lib}"), Some(&w.admin))
        .await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert!(body["detail"].get("copy_instead").is_none(), "{body}");
    // a library that is only turned into a library again changes nothing and is not refused
    let (s, _) = patch(&server, &lib, &w.admin, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::OK);
    // once the use is gone, it can become a project
    let (s, _) = server
        .delete(&format!("/api/documents/{rover}"), Some(&w.admin))
        .await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let (s, body) = patch(&server, &lib, &carol, json!({"kind": "project"})).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], "project");
}

#[tokio::test]
async fn org_visible_is_not_a_field_a_client_can_set() {
    let (server, w) = world().await;
    let (s, body) = new_project(
        &server,
        &w,
        &w.admin,
        json!({"name": "Lib", "kind": "library", "org_visible": false}),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "{body}");
    assert_eq!(body["org_visible"], true);
    let id = body["id"].as_str().unwrap().to_owned();
    let (s, body) = patch(
        &server,
        &id,
        &w.admin,
        json!({"name": "Lib2", "org_visible": false}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["org_visible"], true);
    let stored = server
        .state
        .store
        .project_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    assert!(stored.org_visible);
}

#[tokio::test]
async fn only_those_who_could_lose_it_are_revoked_when_a_library_becomes_a_project() {
    let (server, w) = world().await;
    let (_, carol) = w
        .invite(&server, "carol@example.com", None, None, "member")
        .await;
    let (_, dan) = w
        .invite(&server, "dan@example.com", None, Some("viewer"), "member")
        .await;
    let (_, eve) = w
        .invite(&server, "eve@example.com", None, None, "admin")
        .await;
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": "library"})).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let (s, body) = patch(&server, &w.project, &w.admin, json!({"kind": "project"})).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let wanted = format!("drop_user {carol} {}", w.org);
    let mut recorded = Vec::new();
    for _ in 0..40 {
        recorded = server.state.hub.recorded();
        if recorded.contains(&wanted) {
            break;
        }
        pause(Duration::from_millis(50)).await;
    }
    assert!(recorded.contains(&wanted), "{recorded:?}");
    pause(Duration::from_millis(200)).await;
    let recorded = server.state.hub.recorded();
    for who in [&dan, &eve, &w.admin_id] {
        assert!(
            !recorded
                .iter()
                .any(|c| c.starts_with(&format!("drop_user {who} "))),
            "{who}: {recorded:?}"
        );
    }
}
