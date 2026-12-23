//! `POST /api/projects/{project}/copy`: a project (a used library, say) copied as a new one.
//! On SQLite, or on PostgreSQL when the tests run against it.
//!
//! A library is made by SQL (`kind = 'library'`), as the route that does it is another task's.

mod common;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use common::*;
use oswx_core::wire::RejectCode;
use oswx_core::{Op, Pos};
use oswx_server::ext::{Context, Event, Extensions, Quota, Refusal};
use oswx_server::project_copy::{COPIES_AT_ONCE, COPIES_BUSY, TOO_LARGE};
use oswx_server::store::{Document, Id};
use reqwest::StatusCode;
use serde_json::{Value as Json, json};
use sha2::{Digest as _, Sha256};

// ------------------------------------------------------------------ helpers

async fn ok(server: &TestServer, token: &str, path: &str, body: Json) -> Json {
    let (status, body) = server.post(path, Some(token), body).await;
    assert_eq!(status, StatusCode::CREATED, "{path}: {body}");
    body
}

/// A project of the world's organisation, by the admin.
async fn project(server: &TestServer, world: &World, name: &str) -> Id {
    let body = ok(
        server,
        &world.admin,
        &format!("/api/orgs/{}/projects", world.org),
        json!({"name": name}),
    )
    .await;
    body["id"].as_str().unwrap().to_owned()
}

/// A library of the world's organisation (made a library by SQL).
async fn library(server: &TestServer, world: &World, name: &str) -> Id {
    let id = project(server, world, name).await;
    server
        .sql(&format!(
            "UPDATE projects SET kind = 'library' WHERE id = '{id}'"
        ))
        .await;
    id
}

async fn folder(
    server: &TestServer,
    world: &World,
    project: &str,
    name: &str,
    parent: Option<&str>,
) -> Id {
    let body = ok(
        server,
        &world.admin,
        &format!("/api/projects/{project}/folders"),
        json!({"name": name, "parent_id": parent}),
    )
    .await;
    body["id"].as_str().unwrap().to_owned()
}

async fn doc(
    server: &TestServer,
    world: &World,
    project: &str,
    name: &str,
    kind: &str,
    content: Json,
    folder: Option<&str>,
) -> Id {
    let body = ok(
        server,
        &world.admin,
        &format!("/api/projects/{project}/documents"),
        json!({"name": name, "kind": kind, "content": content, "folder_id": folder}),
    )
    .await;
    body["id"].as_str().unwrap().to_owned()
}

async fn part_in(server: &TestServer, world: &World, project: &str, name: &str) -> Id {
    doc(server, world, project, name, "part", part(), None).await
}

async fn asm_in(
    server: &TestServer,
    world: &World,
    project: &str,
    name: &str,
    components: Vec<Json>,
) -> Id {
    doc(
        server,
        world,
        project,
        name,
        "assembly",
        assembly(components, vec![]),
        None,
    )
    .await
}

/// Changes the part's depth `times` times, live (its head is then `times` further).
async fn edit(server: &TestServer, world: &World, part: &str, times: i64) {
    let mut live = Live::connect(server, part, &world.admin).await;
    for n in 0..times {
        live.change(vec![set_depth(20 + n)], vec![], vec![])
            .await
            .seq();
    }
    live.close().await;
}

async fn content_of(server: &TestServer, token: &str, doc: &str) -> (i64, Json) {
    let (status, body) = server
        .get(&format!("/api/documents/{doc}/content"), Some(token))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    (body["seq"].as_i64().unwrap(), body["content"].clone())
}

async fn copy(server: &TestServer, token: &str, source: &str, body: Json) -> (StatusCode, Json) {
    server
        .post(&format!("/api/projects/{source}/copy"), Some(token), body)
        .await
}

async fn copy_ok(server: &TestServer, world: &World, source: &str, name: &str) -> Json {
    let (status, body) = copy(server, &world.admin, source, json!({"name": name})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body
}

async fn docs_of(server: &TestServer, token: &str, project: &str) -> Vec<Json> {
    let (status, body) = server
        .get(&format!("/api/projects/{project}/documents"), Some(token))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body.as_array().unwrap().clone()
}

async fn named(server: &TestServer, token: &str, project: &str, name: &str) -> Id {
    docs_of(server, token, project)
        .await
        .iter()
        .find(|d| d["name"] == name)
        .unwrap_or_else(|| panic!("no document {name}"))["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn folders_of(server: &TestServer, token: &str, project: &str) -> Vec<Json> {
    let (status, body) = server
        .get(&format!("/api/projects/{project}/folders"), Some(token))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body.as_array().unwrap().clone()
}

async fn count(server: &TestServer, query: &str) -> i64 {
    server.scalar::<i64>(query).await
}

async fn projects_in(server: &TestServer, org: &str) -> i64 {
    count(
        server,
        &format!("SELECT COUNT(*) FROM projects WHERE org_id = '{org}'"),
    )
    .await
}

/// The component of `content` with this id, as `(document, seq, version)` of its ref.
fn pin(content: &Json, id: &str) -> (String, i64, Json) {
    let c = content["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == id)
        .unwrap_or_else(|| panic!("no component {id}"));
    (
        c["ref"]["document"].as_str().unwrap().to_owned(),
        c["ref"]["seq"].as_i64().unwrap(),
        c["ref"]["version"].clone(),
    )
}

async fn references(server: &TestServer, token: &str, doc: &str) -> Json {
    let (status, body) = server
        .get(&format!("/api/documents/{doc}/references"), Some(token))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn used_in(server: &TestServer, token: &str, doc: &str) -> Vec<(String, Vec<i64>)> {
    let (status, body) = server
        .get(&format!("/api/documents/{doc}/used-in"), Some(token))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut out: Vec<(String, Vec<i64>)> = body
        .as_array()
        .unwrap()
        .iter()
        .map(|u| {
            (
                u["document"]["id"].as_str().unwrap().to_owned(),
                u["components"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|c| c["seq"].as_i64().unwrap())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            )
        })
        .collect();
    out.sort();
    out
}

// ------------------------------------------------------------------ the copy

#[tokio::test]
async fn a_used_library_is_copied_and_stays_a_library() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    let f = folder(&server, &world, &lib, "F", None).await;
    let g = folder(&server, &world, &lib, "G", Some(&f)).await;
    let p = doc(&server, &world, &lib, "P", "part", part(), Some(&g)).await;
    edit(&server, &world, &p, 3).await;
    let a = doc(
        &server,
        &world,
        &lib,
        "A",
        "assembly",
        assembly(vec![component("c1", &p, 3, Some("v3"))], vec![]),
        Some(&f),
    )
    .await;
    // Assembly B in the world's project (Q) uses the library's P.
    let b = asm_in(
        &server,
        &world,
        &world.project,
        "B",
        vec![component("c1", &p, 3, None)],
    )
    .await;
    let b_before = references(&server, &world.admin, &b).await;

    let answer = copy_ok(&server, &world, &lib, "L work").await;
    let new = answer["project"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        answer["project"],
        json!({"id": new, "name": "L work", "org_id": world.org, "role": "owner",
               "kind": "project", "org_visible": true})
    );
    assert_eq!(answer["from"], json!(lib));
    assert_eq!(answer["documents"], 2);
    assert_eq!(answer["folders"], 2);
    assert_eq!(answer["pins_to_source"], 0);

    // The library is as it was, and so are its users.
    let kind = server
        .scalar::<String>(&format!("SELECT kind FROM projects WHERE id = '{lib}'"))
        .await;
    assert_eq!(kind, "library");
    assert_eq!(references(&server, &world.admin, &b).await, b_before);

    // The folder tree: the same names and structure, new ids.
    let folders = folders_of(&server, &world.admin, &new).await;
    assert_eq!(folders.len(), 2);
    let fc = folders.iter().find(|x| x["name"] == "F").unwrap();
    let gc = folders.iter().find(|x| x["name"] == "G").unwrap();
    assert!(fc["parent_id"].is_null());
    assert_eq!(gc["parent_id"], fc["id"]);
    assert_ne!(fc["id"], json!(f));
    assert_ne!(gc["id"], json!(g));

    // The documents: mapped folders, seq 0, the library's head content.
    let docs = docs_of(&server, &world.admin, &new).await;
    assert_eq!(docs.len(), 2);
    let pc = docs.iter().find(|d| d["name"] == "P").unwrap();
    let ac = docs.iter().find(|d| d["name"] == "A").unwrap();
    assert_eq!(pc["folder_id"], gc["id"]);
    assert_eq!(ac["folder_id"], fc["id"]);
    for d in [pc, ac] {
        assert_eq!(d["seq"], 0);
        assert_eq!(d["project_id"], json!(new));
    }
    let pc_id = pc["id"].as_str().unwrap();
    let (src_seq, src_content) = content_of(&server, &world.admin, &p).await;
    assert_eq!(src_seq, 3);
    let (seq, copied) = content_of(&server, &world.admin, pc_id).await;
    assert_eq!(seq, 0);
    assert_eq!(copied, src_content);
    assert_ne!(pc_id, p);
    assert_ne!(ac["id"], json!(a));

    // No history, no versions.
    for d in [pc_id, ac["id"].as_str().unwrap()] {
        let changes = count(
            &server,
            &format!("SELECT COUNT(*) FROM changes WHERE document_id = '{d}'"),
        )
        .await;
        assert_eq!(changes, 0);
        let (status, versions) = server
            .get(&format!("/api/documents/{d}/versions"), Some(&world.admin))
            .await;
        assert_eq!((status, versions), (StatusCode::OK, json!([])));
    }
}

#[tokio::test]
async fn assemblies_are_repinned_to_the_copies() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    let p = part_in(&server, &world, &lib, "P").await;
    edit(&server, &world, &p, 2).await;
    let s = asm_in(
        &server,
        &world,
        &lib,
        "S",
        vec![component("c1", &p, 2, None)],
    )
    .await;
    let x = part_in(&server, &world, &world.project, "X").await;
    let a = asm_in(
        &server,
        &world,
        &lib,
        "A",
        vec![
            component("c1", &p, 2, Some("two")),
            component("c2", &p, 1, Some("one")),
            component("c3", &s, 0, None),
            component("c4", &x, 0, None),
        ],
    )
    .await;

    let answer = copy_ok(&server, &world, &lib, "Copy").await;
    let new = answer["project"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        answer["documents"], 3,
        "P, S and A (X is in another project)"
    );
    assert_eq!(answer["pins_to_source"], 1);
    let (p2, s2, a2) = (
        named(&server, &world.admin, &new, "P").await,
        named(&server, &world.admin, &new, "S").await,
        named(&server, &world.admin, &new, "A").await,
    );

    let (_, a_content) = content_of(&server, &world.admin, &a2).await;
    assert_eq!(pin(&a_content, "c1"), (p2.clone(), 0, json!("two")));
    assert_eq!(pin(&a_content, "c2"), (p.clone(), 1, json!("one")));
    assert_eq!(pin(&a_content, "c3"), (s2.clone(), 0, Json::Null));
    assert_eq!(pin(&a_content, "c4"), (x.clone(), 0, Json::Null));
    let (_, s_content) = content_of(&server, &world.admin, &s2).await;
    assert_eq!(pin(&s_content, "c1"), (p2.clone(), 0, Json::Null));
    // The other parts of the component are as they were.
    let (_, a_source) = content_of(&server, &world.admin, &a).await;
    for key in ["name", "x", "fixed"] {
        assert_eq!(
            a_content["components"][0][key],
            a_source["components"][0][key]
        );
    }

    // Every component answers, and the references table agrees.
    assert_eq!(
        references(&server, &world.admin, &a2)
            .await
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        references(&server, &world.admin, &s2)
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // Who uses what.
    let sorted = |mut v: Vec<(String, Vec<i64>)>| {
        v.sort();
        v
    };
    assert_eq!(
        used_in(&server, &world.admin, &p2).await,
        sorted(vec![(a2.clone(), vec![0]), (s2.clone(), vec![0])])
    );
    // (The copy's assembly uses the library's part only through its pin at state 1.)
    assert_eq!(
        used_in(&server, &world.admin, &p).await,
        sorted(vec![(a, vec![1, 2]), (s, vec![2]), (a2, vec![1])])
    );
}

#[tokio::test]
async fn a_copy_with_only_head_pins_does_not_use_the_library() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    let p = part_in(&server, &world, &lib, "P").await;
    asm_in(
        &server,
        &world,
        &lib,
        "A",
        vec![component("c1", &p, 0, None)],
    )
    .await;
    let answer = copy_ok(&server, &world, &lib, "Copy").await;
    assert_eq!(answer["pins_to_source"], 0);
    let (status, body) = server
        .delete(&format!("/api/projects/{lib}"), Some(&world.admin))
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test]
async fn the_copy_survives_the_library_and_shares_its_blobs() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    let bytes = b"a picture".to_vec();
    let sha = hex::encode(Sha256::digest(&bytes));
    let put = reqwest::Client::new()
        .put(server.url(&format!("/api/projects/{lib}/blobs/{sha}")))
        .bearer_auth(&world.admin)
        .body(bytes.clone())
        .send()
        .await
        .unwrap();
    assert!(put.status().is_success(), "{}", put.status());
    let mut content = part();
    content["thumb"] = json!({"$blob": sha, "len": bytes.len()});
    let p = doc(&server, &world, &lib, "P", "part", content.clone(), None).await;

    let new = copy_ok(&server, &world, &lib, "Copy").await["project"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, body) = server
        .delete(&format!("/api/projects/{lib}"), Some(&world.admin))
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    server.purged().await;
    assert_eq!(
        count(
            &server,
            &format!("SELECT COUNT(*) FROM documents WHERE id = '{p}'")
        )
        .await,
        0,
        "the library's rows are gone"
    );

    let p2 = named(&server, &world.admin, &new, "P").await;
    let (_, copied) = content_of(&server, &world.admin, &p2).await;
    assert_eq!(copied["thumb"], content["thumb"]);
    let got = reqwest::Client::new()
        .get(server.url(&format!("/api/projects/{new}/blobs/{sha}")))
        .bearer_auth(&world.admin)
        .send()
        .await
        .unwrap();
    assert_eq!(got.status(), StatusCode::OK);
    assert_eq!(got.bytes().await.unwrap().as_ref(), bytes.as_slice());
    // One object in the organisation's storage, not two.
    let blobs = server
        .stored_under(&format!("orgs/{}/blobs/", world.org))
        .await;
    assert_eq!(
        blobs.iter().filter(|k| k.ends_with(&sha)).count(),
        1,
        "{blobs:?}"
    );
}

#[tokio::test]
async fn the_copy_reads_the_durable_head_of_open_documents() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    let p = part_in(&server, &world, &lib, "P").await;
    let mut live = Live::connect(&server, &p, &world.admin).await;
    assert_eq!(
        live.change(vec![set_depth(77)], vec![], vec![]).await.seq(),
        1
    );
    // (Still open: the copy does not wait for it to close.)
    let new = copy_ok(&server, &world, &lib, "Copy").await["project"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let p2 = named(&server, &world.admin, &new, "P").await;
    let (seq, copied) = content_of(&server, &world.admin, &p2).await;
    assert_eq!(seq, 0);
    assert_eq!(copied["features"][1]["params"]["depth"], 77);
    live.close().await;
}

#[tokio::test]
async fn the_copy_reads_a_document_held_by_another_node() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let lib = library(&a, &world, "Lib").await;
    let p = part_in(&a, &world, &lib, "P").await;
    // Opened, and changed, on the second node.
    let mut live = Live::connect(&b, &p, &world.admin).await;
    assert_eq!(
        live.change(vec![set_depth(55)], vec![], vec![]).await.seq(),
        1
    );
    let new = copy_ok(&a, &world, &lib, "Copy").await["project"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let p2 = named(&a, &world.admin, &new, "P").await;
    let (_, copied) = content_of(&a, &world.admin, &p2).await;
    assert_eq!(copied["features"][1]["params"]["depth"], 55);
    live.close().await;
}

#[tokio::test]
async fn deleted_documents_versions_and_members_are_not_copied() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    let p = part_in(&server, &world, &lib, "P").await;
    let gone = part_in(&server, &world, &lib, "Gone").await;
    let (status, body) = server
        .delete(&format!("/api/documents/{gone}"), Some(&world.admin))
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    ok(
        &server,
        &world.admin,
        &format!("/api/documents/{p}/versions"),
        json!({"name": "v1"}),
    )
    .await;
    let (_, dan) = world
        .invite(&server, "dan@example.com", Some("Dan"), None, "member")
        .await;
    let (status, body) = server
        .put(
            &format!("/api/projects/{lib}/members/{dan}"),
            Some(&world.admin),
            json!({"role": "editor"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let answer = copy_ok(&server, &world, &lib, "Copy").await;
    let new = answer["project"]["id"].as_str().unwrap().to_owned();
    assert_eq!(answer["documents"], 1);
    let docs = docs_of(&server, &world.admin, &new).await;
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0]["name"], "P");
    let p2 = docs[0]["id"].as_str().unwrap();
    let (_, versions) = server
        .get(&format!("/api/documents/{p2}/versions"), Some(&world.admin))
        .await;
    assert_eq!(versions, json!([]));
    let (status, members) = server
        .get(&format!("/api/projects/{new}/members"), Some(&world.admin))
        .await;
    assert_eq!(status, StatusCode::OK);
    let members = members.as_array().unwrap();
    assert_eq!(members.len(), 1, "{members:?}");
    assert_eq!(members[0]["id"], json!(world.admin_id));
    assert_eq!(members[0]["role"], "owner");
    // (The source's own members are as they were.)
    let (_, source_members) = server
        .get(&format!("/api/projects/{lib}/members"), Some(&world.admin))
        .await;
    assert_eq!(source_members.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn only_someone_who_opens_the_source_copies_it() {
    let (server, world) = world().await;
    // Eve owns another organisation (she joined by invite: the server is invite-only).
    let (status, other) = server
        .post(
            "/api/orgs",
            Some(&world.admin),
            json!({"name": "Elsewhere"}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{other}");
    let other_org = other["id"].as_str().unwrap();
    let (status, invite) = server
        .post(
            &format!("/api/orgs/{other_org}/invites"),
            Some(&world.admin),
            json!({"email": "eve@example.com", "role": "member", "projects": []}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{invite}");
    let (eve, _) = server
        .register_invited(
            "eve@example.com",
            Some("Eve"),
            invite["token"].as_str().unwrap(),
        )
        .await;
    let (bob, _) = world
        .invite(&server, "bob@example.com", Some("Bob"), None, "member")
        .await;
    let (vic, _) = world
        .invite(
            &server,
            "vic@example.com",
            Some("Vic"),
            Some("viewer"),
            "member",
        )
        .await;
    let hidden = library(&server, &world, "Hidden").await;
    server
        .sql(&format!(
            "UPDATE projects SET org_visible = FALSE WHERE id = '{hidden}'"
        ))
        .await;
    let before = projects_in(&server, &world.org).await;

    // The same answer for a project nobody opens as for one that does not exist.
    let (status, nothing) =
        copy(&server, &world.admin, &"0".repeat(32), json!({"name": "X"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(nothing["detail"], "no such project");
    for (who, project) in [
        (&eve, world.project.as_str()), // another organisation
        (&bob, world.project.as_str()), // a member without a role row
        (&bob, hidden.as_str()),        // a library hidden from the organisation
    ] {
        let (status, body) = copy(&server, who, project, json!({"name": "X"})).await;
        assert_eq!((status, &body), (StatusCode::NOT_FOUND, &nothing));
    }
    assert_eq!(projects_in(&server, &world.org).await, before);

    // A viewer row is enough; the copy is the caller's.
    let (status, body) = copy(&server, &vic, &world.project, json!({"name": "Mine"})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["project"]["role"], "owner");
    let (status, members) = server
        .get(
            &format!(
                "/api/projects/{}/members",
                body["project"]["id"].as_str().unwrap()
            ),
            Some(&vic),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(members.as_array().unwrap().len(), 1);
}

/// An organisation's member opens a library that is visible to it (Task 2's rule), so may copy it.
#[tokio::test]
async fn a_member_without_a_row_copies_a_visible_library() {
    let (server, world) = world().await;
    let (bob, _) = world
        .invite(&server, "bob@example.com", Some("Bob"), None, "member")
        .await;
    let lib = library(&server, &world, "Lib").await;
    part_in(&server, &world, &lib, "P").await;
    let (status, body) = copy(&server, &bob, &lib, json!({"name": "Mine"})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["project"]["role"], "owner");
    assert_eq!(body["documents"], 1);
}

#[tokio::test]
async fn a_hostile_copy_request_is_refused() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    part_in(&server, &world, &lib, "P").await;
    let before = projects_in(&server, &world.org).await;
    let keys = server.stored_under("docs/").await.len();
    let zero = oswx_server::error::ZERO_CHARACTER;
    let long = "x".repeat(1000);

    let names = [
        (json!(""), Some("name must not be empty")),
        (json!(long), None),
        (json!("a\u{0}"), Some(zero)),
        (json!(7), None),
        (Json::Null, None),
    ];
    for (name, message) in names {
        let (status, body) = copy(&server, &world.admin, &lib, json!({"name": name})).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{name}: {body}");
        if let Some(message) = message {
            assert_eq!(body["detail"], message);
        }
    }
    let (status, body) = copy(&server, &world.admin, &lib, json!({})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    for kind in [
        json!("Library"),
        json!(""),
        json!(long),
        json!("library\u{0}"),
        json!(7),
        json!(["library"]),
    ] {
        let (status, body) = copy(
            &server,
            &world.admin,
            &lib,
            json!({"name": "X", "kind": kind}),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{kind}: {body}");
        assert_eq!(body["detail"], "kind must be \"project\" or \"library\"");
    }

    // The path.
    let huge = "9".repeat(300);
    let (status, _) = copy(&server, &world.admin, &huge, json!({"name": "X"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, body) = server
        .post(
            "/api/projects/%00/copy",
            Some(&world.admin),
            json!({"name": "X"}),
        )
        .await;
    assert!(
        status == StatusCode::NOT_FOUND || status == StatusCode::UNPROCESSABLE_ENTITY,
        "{status} {body}"
    );
    let (status, _) = server
        .post(
            "/api/projects/../copy",
            Some(&world.admin),
            json!({"name": "X"}),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // A body that is not JSON, or not an object.
    let response = reqwest::Client::new()
        .post(server.url(&format!("/api/projects/{lib}/copy")))
        .bearer_auth(&world.admin)
        .header("content-type", "application/json")
        .body("not json")
        .send()
        .await
        .unwrap();
    assert!(response.status().is_client_error(), "{}", response.status());
    let (status, body) = copy(&server, &world.admin, &lib, json!(["X"])).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    assert_eq!(projects_in(&server, &world.org).await, before);
    assert_eq!(server.stored_under("docs/").await.len(), keys);

    // Unknown fields are ignored; a null kind is a plain project.
    let (status, body) = copy(
        &server,
        &world.admin,
        &lib,
        json!({"name": "Fine", "kind": null, "org": "elsewhere", "extra": [1]}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["project"]["kind"], "project");
    assert_eq!(body["project"]["org_id"], json!(world.org));
    // A library may be asked for.
    let body = ok(
        &server,
        &world.admin,
        &format!("/api/projects/{lib}/copy"),
        json!({"name": "Lib 2", "kind": "library"}),
    )
    .await;
    assert_eq!(body["project"]["kind"], "library");
}

// ------------------------------------------------------------------ extensions

#[derive(Default)]
struct Seen {
    refuse: bool,
    quotas: Vec<Quota>,
    events: Vec<Event>,
}

#[derive(Clone, Default)]
struct Probe(Arc<Mutex<Seen>>);

#[async_trait]
impl Extensions for Probe {
    async fn quota(&self, _ctx: &Context, _org: &Id, what: Quota) -> Result<(), Refusal> {
        let mut seen = self.0.lock().unwrap();
        seen.quotas.push(what);
        if seen.refuse {
            Err(Refusal::from("over the plan"))
        } else {
            Ok(())
        }
    }

    async fn on_event(&self, delivery: &oswx_server::ext::Delivery) -> anyhow::Result<()> {
        let event = &delivery.event;
        self.0.lock().unwrap().events.push(event.clone());
        Ok(())
    }
}

async fn probed(probe: &Probe) -> (TestServer, World) {
    let probe = probe.clone();
    let server = TestServer::start_ext(Arc::new(probe), |_| {}).await;
    let world = World::new(&server).await.unwrap();
    (server, world)
}

#[tokio::test]
async fn the_copy_asks_the_quotas_and_emits_two_events() {
    let probe = Probe::default();
    let (server, world) = probed(&probe).await;
    let lib = library(&server, &world, "Lib").await;
    part_in(&server, &world, &lib, "P").await;
    asm_in(&server, &world, &lib, "A", vec![]).await;
    server.drained().await;
    {
        let mut seen = probe.0.lock().unwrap();
        seen.quotas.clear();
        seen.events.clear();
    }
    let answer = copy_ok(&server, &world, &lib, "Copy").await;
    let new = answer["project"]["id"].as_str().unwrap().to_owned();
    server.drained().await;
    {
        let seen = probe.0.lock().unwrap();
        assert_eq!(seen.quotas, [Quota::Projects, Quota::MoreDocuments(2)]);
        assert_eq!(
            seen.events,
            [
                Event::ProjectCreated {
                    org: world.org.clone(),
                    project: new.clone(),
                    by: world.admin_id.clone()
                },
                Event::ProjectCopied {
                    org: world.org.clone(),
                    project: new,
                    from: lib.clone(),
                    documents: 2,
                    by: world.admin_id.clone()
                },
            ]
        );
        assert_eq!(
            serde_json::to_value(&seen.events[1]).unwrap()["type"],
            "project_copied"
        );
    }

    // A refusal makes nothing.
    probe.0.lock().unwrap().refuse = true;
    let projects = projects_in(&server, &world.org).await;
    let keys = server.stored_under("docs/").await.len();
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "No"})).await;
    assert_eq!(status, StatusCode::PAYMENT_REQUIRED, "{body}");
    assert_eq!(projects_in(&server, &world.org).await, projects);
    assert_eq!(server.stored_under("docs/").await.len(), keys);
}

#[tokio::test]
async fn a_project_over_the_caps_is_refused_before_the_documents_quota_is_asked() {
    let probe = Probe::default();
    let (server, world) = probed(&probe).await;
    let lib = library(&server, &world, "Lib").await;
    let mut tx = server.state.store.begin().await.unwrap();
    for n in 0..1001 {
        tx.insert_document(&Document {
            id: format!("{n:032x}"),
            project_id: lib.clone(),
            folder_id: None,
            name: format!("D{n}"),
            kind: "part".into(),
            format_version: None,
            head_seq: 0,
            created_by: world.admin_id.clone(),
            created_at: 1.0,
            updated_at: 1.0,
            deleted_at: None,
        })
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    probe.0.lock().unwrap().quotas.clear();
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Big"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    // (The hook heard of one more project and never of the 1,001 documents.)
    assert_eq!(probe.0.lock().unwrap().quotas, vec![Quota::Projects]);
    // The counts: documents not deleted, and folders.
    assert_eq!(
        server.state.store.project_sizes(&lib).await.unwrap(),
        (1001, 0)
    );
    assert_eq!(
        server.state.store.project_sizes("nobody").await.unwrap(),
        (0, 0)
    );
}

// ------------------------------------------------------------------ failures

#[tokio::test]
async fn a_failed_copy_leaves_nothing() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let lib = library(&server, &world, "Lib").await;
    part_in(&server, &world, &lib, "P").await;
    part_in(&server, &world, &lib, "Q").await;
    part_in(&server, &world, &lib, "R").await;
    let projects = projects_in(&server, &world.org).await;
    let keys = server.stored_under("docs/").await.len();

    // The second document's insert fails: nothing stays.
    flaky.fail_document_insert(2);
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Copy"})).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    flaky.fail_document_insert(0);
    assert_eq!(projects_in(&server, &world.org).await, projects);
    assert_eq!(server.stored_under("docs/").await.len(), keys);

    // A commit that fails for good: no project, and the snapshots are removed.
    flaky.fail_commit(true);
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Copy"})).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    flaky.fail_commit(false);
    assert_eq!(projects_in(&server, &world.org).await, projects);
    assert_eq!(server.stored_under("docs/").await.len(), keys);

    // A commit that takes effect and then reports an error: the copy exists.
    flaky.commit_then_fail(true);
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Copy"})).await;
    flaky.commit_then_fail(false);
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let new = body["project"]["id"].as_str().unwrap();
    assert_eq!(projects_in(&server, &world.org).await, projects + 1);
    assert_eq!(docs_of(&server, &world.admin, new).await.len(), 3);
    assert_eq!(server.stored_under("docs/").await.len(), keys + 3);
}

#[tokio::test]
async fn a_copy_too_large_is_refused() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    // 1,001 live documents, as rows only: no snapshot is read (or written) for the refusal.
    let mut tx = server.state.store.begin().await.unwrap();
    for n in 0..1001 {
        tx.insert_document(&Document {
            id: format!("{n:032x}"),
            project_id: lib.clone(),
            folder_id: None,
            name: format!("D{n}"),
            kind: "part".into(),
            format_version: None,
            head_seq: 0,
            created_by: world.admin_id.clone(),
            created_at: 1.0,
            updated_at: 1.0,
            deleted_at: None,
        })
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    let projects = projects_in(&server, &world.org).await;
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Big"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["detail"], TOO_LARGE);
    assert_eq!(projects_in(&server, &world.org).await, projects);
    assert!(server.stored_under("docs/").await.is_empty());
}

#[tokio::test]
async fn the_third_copy_at_once_is_429() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    part_in(&server, &world, &lib, "P").await;
    let permits: Vec<_> = (0..COPIES_AT_ONCE)
        .map(|_| {
            server
                .state
                .copies
                .clone()
                .try_acquire_owned()
                .expect("a permit")
        })
        .collect();
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Late"})).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["detail"], COPIES_BUSY);
    drop(permits);
    copy_ok(&server, &world, &lib, "On time").await;
}

#[tokio::test]
async fn a_copy_dropped_midway_removes_what_it_wrote() {
    // Puts take 2 s and the request 3 s: the parts' files are written (together) after 2 s; the
    // assembly's, which waits for them, cannot finish before 4 s, and is in flight at 3 s.
    let (server, blobs) = TestServer::start_blobs(|s| s.request_timeout = 3.0).await;
    let world = World::new(&server).await.unwrap();
    let lib = library(&server, &world, "Lib").await;
    let mut parts = Vec::new();
    for name in ["P", "Q", "R"] {
        parts.push(part_in(&server, &world, &lib, name).await);
    }
    asm_in(
        &server,
        &world,
        &lib,
        "A",
        vec![component("c1", &parts[0], 0, None)],
    )
    .await;
    let projects = projects_in(&server, &world.org).await;
    let keys = server.stored_under("docs/").await.len();
    let puts = blobs.puts();

    blobs.put_delay(std::time::Duration::from_secs(2));
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Slow"})).await;
    blobs.put_delay(std::time::Duration::ZERO);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        blobs.puts() >= puts + 4,
        "the copy got as far as the assembly"
    );
    server.state.after_commits.idle().await;
    assert_eq!(server.stored_under("docs/").await.len(), keys);
    assert_eq!(projects_in(&server, &world.org).await, projects);
    // (the organisation's slot was released with the dropped request)
    assert!(server.state.copying_orgs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_second_copy_in_one_organisation_is_429_while_another_organisation_copies() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    part_in(&server, &world, &lib, "P").await;
    let other = ok(&server, &world.admin, "/api/orgs", json!({"name": "Other"})).await;
    let other = other["id"].as_str().unwrap().to_owned();
    let theirs = ok(
        &server,
        &world.admin,
        &format!("/api/orgs/{other}/projects"),
        json!({"name": "Theirs"}),
    )
    .await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    part_in(&server, &world, &theirs, "Q").await;
    // a copy of the first organisation is running (its slot is taken)
    let slot = oswx_server::project_copy::OrgCopy::take(&server.state, &world.org).expect("a slot");
    let (status, body) = copy(&server, &world.admin, &lib, json!({"name": "Late"})).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["detail"], COPIES_BUSY);
    let (status, body) = copy(&server, &world.admin, &theirs, json!({"name": "Fine"})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    drop(slot);
    copy_ok(&server, &world, &lib, "On time").await;
    // (a refused or finished copy leaves no slot behind)
    assert!(server.state.copying_orgs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_document_deleted_while_it_is_being_copied_is_409_and_leaves_nothing() {
    let (server, blobs) = TestServer::start_blobs(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let lib = library(&server, &world, "Lib").await;
    part_in(&server, &world, &lib, "P").await;
    let gone = part_in(&server, &world, &lib, "Gone").await;
    let projects = projects_in(&server, &world.org).await;
    let keys = server.stored_under("docs/").await.len();
    blobs.put_delay(std::time::Duration::from_secs(1));
    let (copied, deleted) = tokio::join!(
        copy(&server, &world.admin, &lib, json!({"name": "Racing"})),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            server
                .delete(&format!("/api/documents/{gone}"), Some(&world.admin))
                .await
        }
    );
    blobs.put_delay(std::time::Duration::ZERO);
    assert_eq!(deleted.0, StatusCode::NO_CONTENT, "{}", deleted.1);
    assert_eq!(copied.0, StatusCode::CONFLICT, "{}", copied.1);
    assert_eq!(
        copied.1["detail"],
        "the project changed while it was being copied; try again"
    );
    server.state.after_commits.idle().await;
    assert_eq!(projects_in(&server, &world.org).await, projects);
    // (the deleted document's own snapshots may be purged meanwhile; the copy leaves none)
    assert!(server.stored_under("docs/").await.len() <= keys);
}

// ------------------------------------------------------------------ pins the copier cannot use

/// The copy's assembly named `name`, and its content.
async fn copied_assembly(server: &TestServer, token: &str, new: &str, name: &str) -> (Id, Json) {
    let id = named(server, token, new, name).await;
    let (_, content) = content_of(server, token, &id).await;
    (id, content)
}

#[tokio::test]
async fn a_pin_into_a_project_the_copier_cannot_open_is_dropped() {
    let (server, world) = world().await;
    // Bob is a member of the organisation and a viewer of the world's project; he has no role in
    // "Hidden" (a plain project), and sees the library through the organisation.
    let (bob, _) = world
        .invite(
            &server,
            "bob@example.com",
            Some("Bob"),
            Some("viewer"),
            "member",
        )
        .await;
    let hidden = project(&server, &world, "Hidden").await;
    let lib = library(&server, &world, "Lib").await;
    let own = part_in(&server, &world, &lib, "Own").await;
    let secret = part_in(&server, &world, &hidden, "Secret").await;
    let open = part_in(&server, &world, &world.project, "Open").await;
    asm_in(
        &server,
        &world,
        &lib,
        "A",
        vec![
            component("c1", &own, 0, Some("v1")),
            component("c2", &secret, 0, Some("v2")),
            component("c3", &open, 0, Some("v3")),
        ],
    )
    .await;
    let rows_into =
        |part: &str| format!("SELECT COUNT(*) FROM assembly_refs WHERE part_id = '{part}'");
    assert_eq!(count(&server, &rows_into(&secret)).await, 1);

    let (status, answer) = copy(&server, &bob, &lib, json!({"name": "Bob's"})).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    assert_eq!(answer["pins_dropped"], 1);
    assert_eq!(answer["pins_to_source"], 0);
    assert_eq!(answer["documents"], 2);
    // (Rule 6: nothing in the answer says what was dropped, or where it was.)
    let said = answer.to_string();
    for private in [hidden.as_str(), "Hidden", secret.as_str(), "Secret"] {
        assert!(!said.contains(private), "{private} in {said}");
    }

    let new = answer["project"]["id"].as_str().unwrap();
    let (asm, content) = copied_assembly(&server, &bob, new, "A").await;
    let components = content["components"].as_array().unwrap();
    assert_eq!(components.len(), 3, "the component stays");
    let c2 = components.iter().find(|c| c["id"] == "c2").unwrap();
    assert!(c2.get("ref").is_none(), "{c2}");
    assert_eq!(c2["name"], "Bracket-c2");
    // The others: re-pinned to the copy's part; kept as it was (a project Bob opens).
    let own_copy = named(&server, &bob, new, "Own").await;
    assert_eq!(pin(&content, "c1"), (own_copy, 0, json!("v1")));
    assert_eq!(pin(&content, "c3"), (open.clone(), 0, json!("v3")));

    // No row into the hidden project from the copy; the one into the project Bob opens is there.
    let from_copy = |part: &str| {
        format!(
            "SELECT COUNT(*) FROM assembly_refs WHERE assembly_id = '{asm}' AND part_id = '{part}'"
        )
    };
    assert_eq!(count(&server, &from_copy(&secret)).await, 0);
    assert_eq!(count(&server, &from_copy(&open)).await, 1);
    assert_eq!(
        count(&server, &rows_into(&secret)).await,
        1,
        "the library's own"
    );

    // It opens over the socket (no part for the component, so no "no part" refusal on load).
    let live = Live::connect(&server, &asm, &bob).await;
    assert_eq!(live.welcome.role, "owner");
    live.close().await;
    // Its owner can delete the project: only the library's assembly names it.
    let (status, body) = server
        .delete(&format!("/api/projects/{hidden}"), Some(&world.admin))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let names: Vec<&str> = body["detail"]["assemblies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["A"]);
    let lib_docs = docs_of(&server, &world.admin, &lib).await;
    let lib_asm = lib_docs.iter().find(|d| d["name"] == "A").unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(body["detail"]["assemblies"][0]["id"], json!(asm));
    assert_eq!(body["detail"]["assemblies"][0]["id"], json!(lib_asm));
}

#[tokio::test]
async fn whoever_opens_every_pin_drops_none() {
    let (server, world) = world().await;
    let hidden = project(&server, &world, "Hidden").await;
    let lib = library(&server, &world, "Lib").await;
    let secret = part_in(&server, &world, &hidden, "Secret").await;
    asm_in(
        &server,
        &world,
        &lib,
        "A",
        vec![component("c1", &secret, 0, None)],
    )
    .await;
    // The organisation's admin opens every project.
    let answer = copy_ok(&server, &world, &lib, "Admin's").await;
    assert_eq!(answer["pins_dropped"], 0);
    let new = answer["project"]["id"].as_str().unwrap();
    let (asm, content) = copied_assembly(&server, &world.admin, new, "A").await;
    assert_eq!(pin(&content, "c1").0, secret);
    let rows: i64 = count(
        &server,
        &format!("SELECT COUNT(*) FROM assembly_refs WHERE assembly_id = '{asm}'"),
    )
    .await;
    assert_eq!(rows, 1);
    // A member with a role in the project opens it too.
    let (dan_token, dan) = world
        .invite(&server, "dan@example.com", Some("Dan"), None, "member")
        .await;
    let (status, body) = server
        .put(
            &format!("/api/projects/{hidden}/members/{dan}"),
            Some(&world.admin),
            json!({"role": "viewer"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, answer) = copy(&server, &dan_token, &lib, json!({"name": "Dan's"})).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    assert_eq!(answer["pins_dropped"], 0);
}

#[tokio::test]
async fn a_pin_into_a_deleted_document_of_the_source_is_counted() {
    let (server, world) = world().await;
    let lib = library(&server, &world, "Lib").await;
    let gone = part_in(&server, &world, &lib, "Gone").await;
    asm_in(
        &server,
        &world,
        &lib,
        "A",
        vec![component("c1", &gone, 0, None)],
    )
    .await;
    // (A document in use cannot be deleted by the routes; a pin comes to name one through a
    // restore or a revert, which bring components back unchecked. By SQL here.)
    server
        .sql(&format!(
            "UPDATE documents SET deleted_at = 1.0 WHERE id = '{gone}'"
        ))
        .await;
    let answer = copy_ok(&server, &world, &lib, "Copy").await;
    assert_eq!(answer["documents"], 1);
    assert_eq!(answer["pins_to_source"], 1);
    assert_eq!(answer["pins_dropped"], 0);
    // (It does hold the library: the deletion of a project counts rows into deleted documents.)
    let new = answer["project"]["id"].as_str().unwrap();
    let (_, content) = copied_assembly(&server, &world.admin, new, "A").await;
    assert_eq!(pin(&content, "c1").0, gone);
}

/// Bob (a member, a viewer of the world's project) copies a library whose assembly pins a part of
/// a hidden project (`secret`), one of the world's project (`open`) and one of the library.
async fn bob_copies_with_a_dropped_pin(
    server: &TestServer,
    world: &World,
) -> (Token, Id, Id, Id, Json) {
    let (bob, _) = world
        .invite(
            server,
            "bob@example.com",
            Some("Bob"),
            Some("viewer"),
            "member",
        )
        .await;
    let hidden = project(server, world, "Hidden").await;
    let lib = library(server, world, "Lib").await;
    let own = part_in(server, world, &lib, "Own").await;
    let secret = part_in(server, world, &hidden, "Secret").await;
    let open = part_in(server, world, &world.project, "Open").await;
    asm_in(
        server,
        world,
        &lib,
        "A",
        vec![
            component("c1", &own, 0, None),
            component("c2", &secret, 0, None),
            component("c3", &open, 0, None),
        ],
    )
    .await;
    let answer = copy_ok_as(server, &bob, &lib, "Bob's").await;
    let new = answer["project"]["id"].as_str().unwrap().to_owned();
    let (asm, content) = copied_assembly(server, &bob, &new, "A").await;
    (bob, asm, secret, open, content)
}

async fn copy_ok_as(server: &TestServer, token: &str, source: &str, name: &str) -> Json {
    let (status, body) = copy(server, token, source, json!({"name": name})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["pins_dropped"], 1, "{body}");
    body
}

#[tokio::test]
async fn a_component_without_a_pin_stays_writable_but_never_gains_a_pin_unchecked() {
    let (server, world) = world().await;
    let (bob, asm, secret, open, content) = bob_copies_with_a_dropped_pin(&server, &world).await;
    let mut live = Live::connect(&server, &asm, &bob).await;
    let accepted = |outcome: Outcome, what: &str| match outcome {
        Outcome::Accepted(_) => {}
        other => panic!("{what}: expected acceptance, got {other:?}"),
    };
    let refused = |outcome: Outcome, what: &str, text: &str| match outcome {
        Outcome::Rejected { message, .. } => {
            assert!(message.contains(text), "{what}: {message}");
        }
        other => panic!("{what}: expected a rejection, got {other:?}"),
    };

    // A rename, and a write of the whole list that keeps it bare.
    accepted(
        live.change(
            vec![set(&["components", "c2", "name"], json!("Renamed"))],
            vec![],
            vec![],
        )
        .await,
        "rename",
    );
    let mut whole = content["components"].clone();
    whole[1]["name"] = json!("Whole");
    accepted(
        live.change(vec![set(&["components"], whole)], vec![], vec![])
            .await,
        "whole list",
    );
    // Removing it, and taking the removal back (the kept inverse puts it back bare).
    let removal = live.make_change(live.seq, vec![remove(&["components"], "c2")]);
    live.send_change(&removal).await;
    accepted(live.outcome(&removal.change_id).await, "removal");
    let mut bare = content["components"][1].clone();
    bare.as_object_mut().unwrap().remove("ref");
    bare["name"] = json!("Whole");
    let back = vec![add_component(bare.clone())];
    accepted(
        live.undo(&removal.change_id, back).await,
        "undo of the removal",
    );

    // A bare component cannot be made from nothing, and gains a pin only through the checks.
    let mut fresh = bare.clone();
    fresh["id"] = json!(&*live.new_id());
    fresh["name"] = json!("Fresh");
    refused(
        live.change(vec![add_component(fresh)], vec![], vec![])
            .await,
        "a new bare component",
        "needs ref",
    );
    refused(
        live.change(
            vec![set(
                &["components", "c2", "ref"],
                json!({"document": secret, "seq": 0}),
            )],
            vec![],
            vec![],
        )
        .await,
        "a pin into the hidden project",
        "there is no part",
    );
    accepted(
        live.change(
            vec![set(
                &["components", "c2", "ref"],
                json!({"document": open, "seq": 0}),
            )],
            vec![],
            vec![],
        )
        .await,
        "a pin into a project Bob opens",
    );
    live.close().await;
}

#[tokio::test]
async fn a_pin_cannot_be_stripped_by_an_undo_or_by_any_other_write() {
    let (server, world) = world().await;
    let (bob, asm, _secret, open, content) = bob_copies_with_a_dropped_pin(&server, &world).await;
    let mut live = Live::connect(&server, &asm, &bob).await;
    let invalid = |outcome: Outcome, what: &str| {
        let Outcome::Rejected { code, message, .. } = &outcome else {
            panic!("{what}: {outcome:?}");
        };
        assert_eq!(*code, RejectCode::Invalid, "{what}");
        assert!(message.contains("needs ref"), "{what}: {message}");
    };
    let unset_ref = |id: &str| Op::Unset {
        path: path(&["components", id, "ref"]),
    };

    // A move of a bare component within the list changes no pin.
    let moved = Op::Move {
        list: path(&["components"]),
        id: Arc::from("c2"),
        pos: Pos::between(None, None),
    };
    live.change(vec![moved], vec![], vec![]).await.seq();

    // Remove the bare c2 (A), put it back pinned (B): the undo of A cannot strip that pin.
    let removal = live.make_change(live.seq, vec![remove(&["components"], "c2")]);
    live.send_change(&removal).await;
    live.outcome(&removal.change_id).await.seq();
    let mut pinned = content["components"][1].clone();
    pinned["ref"] = json!({"document": open, "seq": 0});
    live.change(vec![add_component(pinned)], vec![], vec![])
        .await
        .seq();
    invalid(
        live.undo(&removal.change_id, vec![unset_ref("c2")]).await,
        "an undo that strips a pin",
    );
    // Nor can a plain write un-pin a component, one at a time or with the whole list.
    invalid(
        live.change(vec![unset_ref("c1")], vec![], vec![]).await,
        "an unset of a ref",
    );
    let mut stripped = content["components"].clone();
    stripped[0].as_object_mut().unwrap().remove("ref");
    invalid(
        live.change(vec![set(&["components"], stripped)], vec![], vec![])
            .await,
        "a whole list with a ref stripped",
    );
    // An undo that sends a formerly pinned component back bare is refused too.
    let removal = live.make_change(live.seq, vec![remove(&["components"], "c3")]);
    live.send_change(&removal).await;
    live.outcome(&removal.change_id).await.seq();
    let mut bare = content["components"][2].clone();
    bare.as_object_mut().unwrap().remove("ref");
    invalid(
        live.undo(&removal.change_id, vec![add_component(bare)])
            .await,
        "an undo that brings a pinned component back bare",
    );
    live.close().await;
}

#[tokio::test]
async fn the_server_reverts_the_removal_of_a_component_without_a_pin() {
    let (server, world) = world().await;
    let (bob, asm, _secret, _open, _content) = bob_copies_with_a_dropped_pin(&server, &world).await;
    let mut live = Live::connect(&server, &asm, &bob).await;
    let removal = live.make_change(live.seq, vec![remove(&["components"], "c2")]);
    live.send_change(&removal).await;
    let removed_at = live.outcome(&removal.change_id).await.seq();
    live.revert(removed_at).await.seq();
    live.close().await;
    let (_, content) = content_of(&server, &bob, &asm).await;
    let c2 = content["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == "c2")
        .expect("c2 is back");
    assert!(c2.get("ref").is_none(), "{c2}");
}

#[tokio::test]
async fn pins_into_other_libraries_follow_who_can_see_them() {
    let (server, world) = world().await;
    let (bob, _) = world
        .invite(&server, "bob@example.com", Some("Bob"), None, "member")
        .await;
    let lib = library(&server, &world, "Lib").await;
    let visible = library(&server, &world, "Visible").await;
    let restricted = library(&server, &world, "Restricted").await;
    server
        .sql(&format!(
            "UPDATE projects SET org_visible = FALSE WHERE id = '{restricted}'"
        ))
        .await;
    let seen = part_in(&server, &world, &visible, "Seen").await;
    let unseen = part_in(&server, &world, &restricted, "Unseen").await;
    asm_in(
        &server,
        &world,
        &lib,
        "A",
        vec![
            component("c1", &seen, 0, None),
            component("c2", &unseen, 0, None),
        ],
    )
    .await;
    let (status, answer) = copy(&server, &bob, &lib, json!({"name": "Bob's"})).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    assert_eq!(answer["pins_dropped"], 1);
    let new = answer["project"]["id"].as_str().unwrap();
    let (asm, content) = copied_assembly(&server, &bob, new, "A").await;
    assert_eq!(pin(&content, "c1").0, seen);
    let c2 = content["components"][1].clone();
    assert_eq!(c2["id"], "c2");
    assert!(c2.get("ref").is_none(), "{c2}");
    let rows = |part: &str| {
        format!(
            "SELECT COUNT(*) FROM assembly_refs WHERE assembly_id = '{asm}' AND part_id = '{part}'"
        )
    };
    assert_eq!(count(&server, &rows(&seen)).await, 1);
    assert_eq!(count(&server, &rows(&unseen)).await, 0);
}
