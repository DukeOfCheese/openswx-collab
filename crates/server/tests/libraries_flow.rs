//! Libraries, the whole flow through the routes and sockets: an owner turns a project into a library
//! and back, members with no role row see it by the organisation's rule, and the change of kind
//! reaches the other node. On SQLite, or on PostgreSQL when the tests run against it (the last test
//! needs two nodes, so only on PostgreSQL).

mod common;

use std::time::Duration;

use common::*;
use reqwest::StatusCode;
use serde_json::{Value, json};

const WITHIN: Duration = Duration::from_secs(2);

async fn set_kind(server: &TestServer, project: &str, token: &str, kind: &str) {
    let (s, body) = server
        .patch(
            &format!("/api/projects/{project}"),
            Some(token),
            json!({"kind": kind}),
        )
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], kind);
}

async fn libraries(server: &TestServer, w: &World, token: &str) -> Vec<Value> {
    let (s, body) = server
        .get(&format!("/api/orgs/{}/libraries", w.org), Some(token))
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    body.as_array().unwrap().clone()
}

async fn rows_of(server: &TestServer, user: &str) -> i64 {
    server
        .scalar(&format!(
            "SELECT COUNT(*) FROM project_members WHERE user_id = '{user}'"
        ))
        .await
}

/// `closed()` of a socket, within [`WITHIN`].
async fn closed_within(live: &mut Live) -> (u16, String) {
    tokio::time::timeout(WITHIN, live.closed())
        .await
        .expect("the socket was closed within 2 s")
}

#[tokio::test]
async fn an_owner_turns_a_project_into_a_library_and_back() {
    let (server, w) = world().await;
    let doc = w.document(&server, None, None, None).await;
    let (carol, carol_id) = w
        .invite(&server, "carol@example.com", Some("Carol"), None, "member")
        .await;
    let (dan, dan_id) = w
        .invite(
            &server,
            "dan@example.com",
            Some("Dan"),
            Some("editor"),
            "member",
        )
        .await;
    assert_eq!(rows_of(&server, &carol_id).await, 0);
    assert_eq!(rows_of(&server, &dan_id).await, 1);

    // A plain project: carol, with no row, does not see it.
    assert!(libraries(&server, &w, &carol).await.is_empty());
    let (s, _) = server
        .get(&format!("/api/documents/{doc}/content"), Some(&carol))
        .await;
    assert_eq!(s, StatusCode::NOT_FOUND);

    // The owner makes it a library: carol lists it, and opens a document as a viewer.
    set_kind(&server, &w.project, &w.admin, "library").await;
    let listed = libraries(&server, &w, &carol).await;
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0]["id"], json!(w.project));
    assert_eq!(listed[0]["kind"], "library");
    assert_eq!(listed[0]["role"], "viewer");
    assert_eq!(listed[0]["org_visible"], true);
    assert_eq!(rows_of(&server, &carol_id).await, 0);
    let (s, body) = server
        .get(&format!("/api/documents/{doc}/content"), Some(&carol))
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let mut carol_live = Live::connect(&server, &doc, &carol).await;
    assert_eq!(carol_live.welcome.role, "viewer");
    assert!(carol_live.welcome.read_only);
    let mut dan_live = Live::connect(&server, &doc, &dan).await;
    assert_eq!(dan_live.welcome.role, "editor");

    // Back to a project: carol, who had it by the organisation's rule, is closed (4403, not 4404);
    // dan, who has a row, is not.
    set_kind(&server, &w.project, &w.admin, "project").await;
    assert_eq!(
        closed_within(&mut carol_live).await,
        (4403, "your access changed".to_owned())
    );
    // Her rejoin and her reads are refused as for a project that does not exist.
    let refused = Live::try_connect(&server, &doc, &carol, Hello::default())
        .await
        .err()
        .expect("refused");
    let nothing = Live::try_connect(&server, "no-such-document", &carol, Hello::default())
        .await
        .err()
        .expect("refused");
    assert_eq!(refused, nothing);
    let (s, body) = server
        .get(&format!("/api/documents/{doc}/content"), Some(&carol))
        .await;
    let (s_none, body_none) = server
        .get("/api/documents/no-such-document/content", Some(&carol))
        .await;
    assert_eq!((s, &body), (StatusCode::NOT_FOUND, &body_none));
    assert_eq!(s_none, StatusCode::NOT_FOUND);
    assert!(libraries(&server, &w, &carol).await.is_empty());

    // Dan was never closed: he still edits, and rejoins and edits after a new connection.
    assert_eq!(
        dan_live
            .change(vec![set_depth(3)], vec![], vec![])
            .await
            .seq(),
        1
    );
    dan_live.close().await;
    let mut dan_live = Live::connect(&server, &doc, &dan).await;
    assert_eq!(dan_live.welcome.role, "editor");
    assert_eq!(
        dan_live
            .change(vec![set_depth(4)], vec![], vec![])
            .await
            .seq(),
        2
    );
}

#[tokio::test]
async fn a_member_sees_a_new_library_without_being_added() {
    let (server, w) = world().await;
    let (carol, carol_id) = w
        .invite(&server, "carol@example.com", Some("Carol"), None, "member")
        .await;
    assert!(libraries(&server, &w, &carol).await.is_empty());
    // The admin makes a library through the route; carol is not added to it.
    let (s, lib) = server
        .post(
            &format!("/api/orgs/{}/projects", w.org),
            Some(&w.admin),
            json!({"name": "Hardware", "kind": "library"}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{lib}");
    let lib_id = lib["id"].as_str().unwrap().to_owned();
    let (s, part) = server
        .post(
            &format!("/api/projects/{lib_id}/documents"),
            Some(&w.admin),
            json!({"name": "Bolt", "content": part()}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{part}");
    let part_id = part["id"].as_str().unwrap().to_owned();

    let listed = libraries(&server, &w, &carol).await;
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0]["name"], "Hardware");
    assert_eq!(listed[0]["role"], "viewer");
    // It is among her projects too, and she opens the part.
    let (s, projects) = server
        .get(&format!("/api/orgs/{}/projects", w.org), Some(&carol))
        .await;
    assert_eq!(s, StatusCode::OK, "{projects}");
    let names: Vec<&str> = projects
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["Hardware"]);
    let live = Live::connect(&server, &part_id, &carol).await;
    assert_eq!(live.welcome.role, "viewer");
    live.close().await;
    assert_eq!(rows_of(&server, &carol_id).await, 0);

    // A member who joins the organisation afterwards sees it as well.
    let (erin, erin_id) = w
        .invite(&server, "erin@example.com", Some("Erin"), None, "member")
        .await;
    assert_eq!(libraries(&server, &w, &erin).await.len(), 1);
    assert_eq!(rows_of(&server, &erin_id).await, 0);
}

#[tokio::test]
async fn the_kind_change_reaches_the_other_node() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let w = World::new(&a).await.unwrap();
    let doc = w.document(&a, None, None, None).await;
    let (carol, _) = w
        .invite(&a, "carol@example.com", Some("Carol"), None, "member")
        .await;
    set_kind(&a, &w.project, &w.admin, "library").await;
    // Carol's socket is on node B, whichever node holds the document.
    let mut carol_live = Live::connect(&b, &doc, &carol).await;
    assert_eq!(carol_live.welcome.role, "viewer");
    // Node A makes it a project again.
    set_kind(&a, &w.project, &w.admin, "project").await;
    assert_eq!(
        closed_within(&mut carol_live).await,
        (4403, "your access changed".to_owned())
    );
    let refused = Live::try_connect(&b, &doc, &carol, Hello::default())
        .await
        .err()
        .expect("refused");
    let nothing = Live::try_connect(&b, "no-such-document", &carol, Hello::default())
        .await
        .err()
        .expect("refused");
    assert_eq!(refused, nothing);
}

#[tokio::test]
async fn a_used_library_is_copied_instead() {
    let (server, w) = world().await;
    let (carol, _) = w
        .invite(&server, "carol@example.com", Some("Carol"), None, "member")
        .await;
    set_kind(&server, &w.project, &w.admin, "library").await;
    let part_id = w.document(&server, None, None, None).await;
    // Carol (a member with no row) has the part open.
    let mut carol_live = Live::connect(&server, &part_id, &carol).await;
    assert_eq!(carol_live.welcome.role, "viewer");
    // An assembly in project Q uses the part.
    let (s, q) = server
        .post(
            &format!("/api/orgs/{}/projects", w.org),
            Some(&w.admin),
            json!({"name": "Q"}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{q}");
    let q = q["id"].as_str().unwrap().to_owned();
    let (s, asm) = server
        .post(
            &format!("/api/projects/{q}/documents"),
            Some(&w.admin),
            json!({"name": "Rover", "kind": "assembly",
                   "content": assembly(vec![component("c1", &part_id, 0, None)], vec![])}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{asm}");
    let asm = asm["id"].as_str().unwrap().to_owned();
    let refs = || async {
        let (s, body) = server
            .get(&format!("/api/documents/{asm}/references"), Some(&w.admin))
            .await;
        assert_eq!(s, StatusCode::OK, "{body}");
        body
    };
    let before = refs().await;

    // The owner cannot turn it into a project: 409, which offers a copy.
    let (s, body) = server
        .patch(
            &format!("/api/projects/{}", w.project),
            Some(&w.admin),
            json!({"kind": "project"}),
        )
        .await;
    assert_eq!(s, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["detail"]["copy_instead"], true);
    assert_eq!(body["detail"]["assemblies"][0]["id"], json!(asm));

    // The copy: a new project the caller owns, alone.
    let (s, body) = server
        .post(
            &format!("/api/projects/{}/copy", w.project),
            Some(&w.admin),
            json!({"name": "Hardware copy"}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{body}");
    let copy = &body["project"];
    assert_eq!(copy["kind"], "project");
    assert_eq!(copy["role"], "owner");
    assert_ne!(copy["id"], json!(w.project));
    assert_eq!(
        (&body["from"], &body["documents"]),
        (&json!(w.project), &json!(1))
    );
    let copy_id = copy["id"].as_str().unwrap();
    let (s, members) = server
        .get(&format!("/api/projects/{copy_id}/members"), Some(&w.admin))
        .await;
    assert_eq!(s, StatusCode::OK, "{members}");
    assert_eq!(members.as_array().unwrap().len(), 1);

    // The library is still a library, carol is still connected, and the assembly in Q is as it was.
    assert_eq!(kind_in_store(&server, &w.project).await, "library");
    assert_eq!(libraries(&server, &w, &carol).await.len(), 1);
    carol_live.drain().await;
    assert_eq!(refs().await, before);
}

async fn kind_in_store(server: &TestServer, project: &str) -> String {
    server
        .state
        .store
        .project_by_id(project)
        .await
        .unwrap()
        .unwrap()
        .kind
}
