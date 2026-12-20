//! The access rule for libraries: a member of an organisation views the libraries that are visible to
//! the organisation without a project role (as `viewer`, at no seat and no quota), a role row wins
//! over that view, and whoever cannot open a library gets the answers for a project that does not
//! exist. A library is made here by SQL (`UPDATE projects SET kind = 'library'`), as the route that
//! makes one is another task's. On SQLite, or on PostgreSQL when the tests run against it.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use common::*;
use oswx_core::wire::RejectCode;
use oswx_server::ext::{Context, Extensions, Quota, Refusal};
use oswx_server::store::Id;
use serde_json::{Value as Json, json};

/// A library (the world's project, "Rover") with a part, carol (an organisation member with no row
/// in it) and her token.
struct Lib {
    server: TestServer,
    world: World,
    part: Id,
    carol: Token,
    carol_id: Id,
}

async fn make_library(server: &TestServer, world: &World) {
    server
        .sql(&format!(
            "UPDATE projects SET kind = 'library' WHERE id = '{}'",
            world.project
        ))
        .await;
}

async fn lib_on(server: TestServer) -> Lib {
    let world = World::new(&server).await.unwrap();
    let part = world.document(&server, None, None, None).await;
    make_library(&server, &world).await;
    let (carol, carol_id) = world
        .invite(&server, "carol@example.com", Some("Carol"), None, "member")
        .await;
    Lib {
        server,
        world,
        part,
        carol,
        carol_id,
    }
}

async fn lib() -> Lib {
    lib_on(TestServer::start().await).await
}

/// An organisation member with no row anywhere, made by the admin.
async fn member(l: &Lib, email: &str) -> (Token, Id) {
    l.world.invite(&l.server, email, None, None, "member").await
}

async fn rows_of(server: &TestServer, user: &str) -> i64 {
    server
        .scalar(&format!(
            "SELECT COUNT(*) FROM project_members WHERE user_id = '{user}'"
        ))
        .await
}

async fn give(l: &Lib, project: &str, user: &str, role: &str) {
    let (status, body) = l
        .server
        .put(
            &format!("/api/projects/{project}/members/{user}"),
            Some(&l.world.admin),
            json!({"role": role}),
        )
        .await;
    assert_eq!(status, 200, "{body}");
}

async fn new_project(l: &Lib, name: &str) -> Id {
    let (status, body) = l
        .server
        .post(
            &format!("/api/orgs/{}/projects", l.world.org),
            Some(&l.world.admin),
            json!({"name": name}),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

async fn assembly_using(l: &Lib, project: &str, name: &str, seq: i64, version: Option<&str>) -> Id {
    let (status, body) = l
        .server
        .post(
            &format!("/api/projects/{project}/documents"),
            Some(&l.world.admin),
            json!({"name": name, "kind": "assembly",
                   "content": assembly(vec![component("c1", &l.part, seq, version)], vec![])}),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn an_org_member_views_a_library_without_a_row() {
    let l = lib().await;
    let doc = &l.part;
    assert_eq!(rows_of(&l.server, &l.carol_id).await, 0);
    let (status, body) = l
        .server
        .get(
            &format!("/api/projects/{}/documents", l.world.project),
            Some(&l.carol),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body.as_array().unwrap().len(), 1);
    assert_eq!(body[0]["id"], json!(doc));
    let (status, body) = l
        .server
        .get(&format!("/api/documents/{doc}/content"), Some(&l.carol))
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["content"]["features"].is_array());
    let mut live = Live::connect(&l.server, doc, &l.carol).await;
    assert_eq!(live.welcome.role, "viewer");
    assert!(live.welcome.read_only);
    assert_eq!(
        live.change(vec![set_depth(3)], vec![], vec![]).await.code(),
        RejectCode::ReadOnly
    );
    // Writing is a viewer's 403, not a 404: she can see it.
    let (status, _) = l
        .server
        .post(
            &format!("/api/projects/{}/documents", l.world.project),
            Some(&l.carol),
            json!({"name": "Mine", "content": part()}),
        )
        .await;
    assert_eq!(status, 403);
    assert_eq!(rows_of(&l.server, &l.carol_id).await, 0);
}

#[tokio::test]
async fn a_non_member_gets_404() {
    let l = lib().await;
    // Eve belongs to an organisation of her own, and has no part in Robotics.
    let (s, other) = l
        .server
        .post(
            "/api/orgs",
            Some(&l.world.admin),
            json!({"name": "Elsewhere"}),
        )
        .await;
    assert_eq!(s, 201, "{other}");
    let (s, invite) = l
        .server
        .post(
            &format!("/api/orgs/{}/invites", other["id"].as_str().unwrap()),
            Some(&l.world.admin),
            json!({"email": "eve@example.com", "role": "member", "projects": []}),
        )
        .await;
    assert_eq!(s, 201, "{invite}");
    let (eve, _) = l
        .server
        .register_invited("eve@example.com", None, invite["token"].as_str().unwrap())
        .await;
    let doc = &l.part;
    for path in [
        format!("/api/projects/{}/documents", l.world.project),
        format!("/api/projects/{}/members", l.world.project),
        format!("/api/documents/{doc}/content"),
        format!("/api/documents/{doc}"),
    ] {
        let (status, body) = l.server.get(&path, Some(&eve)).await;
        assert_eq!(status, 404, "{path}: {body}");
    }
    let nope = Live::try_connect(&l.server, doc, &eve, Hello::default())
        .await
        .err()
        .expect("refused");
    // The same refusal as for a document that does not exist.
    let gone = Live::try_connect(&l.server, "no-such-document", &eve, Hello::default())
        .await
        .err()
        .expect("refused");
    assert_eq!(nope, gone);
    let (status, _) = l
        .server
        .get(&format!("/api/orgs/{}/projects", l.world.org), Some(&eve))
        .await;
    assert_eq!(status, 404);
}

/// What the counting extension was asked.
#[derive(Default)]
struct Counts {
    seats: AtomicUsize,
    quotas: AtomicUsize,
    added: AtomicUsize,
}

struct Counting(Arc<Counts>);

#[async_trait]
impl Extensions for Counting {
    async fn may_add_member(&self, _: &Context, _: &Id, _: usize) -> Result<(), Refusal> {
        self.0.seats.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn quota(&self, _: &Context, _: &Id, _: Quota) -> Result<(), Refusal> {
        self.0.quotas.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn member_added(&self, _: &Context, _: &Id, _: &Id) {
        self.0.added.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn viewing_a_library_costs_no_seat() {
    let counts = Arc::new(Counts::default());
    let l = lib_on(TestServer::start_ext(Arc::new(Counting(counts.clone())), |_| {}).await).await;
    let load = || {
        (
            counts.seats.load(Ordering::SeqCst),
            counts.quotas.load(Ordering::SeqCst),
            counts.added.load(Ordering::SeqCst),
        )
    };
    let before = load();
    assert!(before.0 > 0, "setup made members, so the hooks are live");
    let (status, _) = l
        .server
        .get(
            &format!("/api/orgs/{}/projects", l.world.org),
            Some(&l.carol),
        )
        .await;
    assert_eq!(status, 200);
    let (status, _) = l
        .server
        .get(
            &format!("/api/projects/{}/documents", l.world.project),
            Some(&l.carol),
        )
        .await;
    assert_eq!(status, 200);
    let live = Live::connect(&l.server, &l.part, &l.carol).await;
    assert_eq!(live.welcome.role, "viewer");
    live.close().await;
    assert_eq!(load(), before);
}

#[tokio::test]
async fn a_row_wins_over_the_org_view() {
    let l = lib().await;
    let (dan, dan_id) = member(&l, "dan@example.com").await;
    give(&l, &l.world.project, &l.carol_id, "editor").await;
    give(&l, &l.world.project, &dan_id, "viewer").await;
    let mut carol = Live::connect(&l.server, &l.part, &l.carol).await;
    assert_eq!(carol.welcome.role, "editor");
    assert!(!carol.welcome.read_only);
    assert_eq!(
        carol.change(vec![set_depth(4)], vec![], vec![]).await.seq(),
        1
    );
    let mut dan = Live::connect(&l.server, &l.part, &dan).await;
    assert_eq!(dan.welcome.role, "viewer");
    assert_eq!(
        dan.change(vec![set_depth(5)], vec![], vec![]).await.code(),
        RejectCode::ReadOnly
    );
}

#[tokio::test]
async fn a_library_is_listed_once_among_projects() {
    let l = lib().await;
    let alpha = new_project(&l, "Alpha").await;
    let zulu = new_project(&l, "Zulu").await;
    give(&l, &alpha, &l.carol_id, "editor").await;
    let listed = |token: String| {
        let (server, org) = (&l.server, l.world.org.clone());
        async move {
            let (status, body) = server
                .get(&format!("/api/orgs/{org}/projects"), Some(&token))
                .await;
            assert_eq!(status, 200, "{body}");
            body.as_array()
                .unwrap()
                .iter()
                .map(|p| {
                    (
                        p["name"].as_str().unwrap().to_owned(),
                        p["role"].as_str().unwrap().to_owned(),
                    )
                })
                .collect::<Vec<_>>()
        }
    };
    // No row in the library: it is listed with the organisation's view, among her projects; the
    // plain project she has no row in is not listed.
    let _ = zulu;
    let names = |v: Vec<(String, String)>| -> Vec<String> {
        v.into_iter().map(|(n, r)| format!("{n}:{r}")).collect()
    };
    assert_eq!(
        names(listed(l.carol.clone()).await),
        ["Alpha:editor", "Rover:viewer"]
    );
    // With a row: still one entry, and the row's role.
    give(&l, &l.world.project, &l.carol_id, "editor").await;
    assert_eq!(
        names(listed(l.carol.clone()).await),
        ["Alpha:editor", "Rover:editor"]
    );
    give(&l, &l.world.project, &l.carol_id, "viewer").await;
    assert_eq!(
        names(listed(l.carol.clone()).await),
        ["Alpha:editor", "Rover:viewer"]
    );
}

#[tokio::test]
async fn a_member_removed_from_the_org_loses_the_library_at_once() {
    let l = lib().await;
    let mut live = Live::connect(&l.server, &l.part, &l.carol).await;
    let (status, body) = l
        .server
        .delete(
            &format!("/api/orgs/{}/members/{}", l.world.org, l.carol_id),
            Some(&l.world.admin),
        )
        .await;
    assert_eq!(status, 204, "{body}");
    let closed = tokio::time::timeout(Duration::from_secs(2), live.closed())
        .await
        .expect("closed within two seconds");
    assert_eq!(closed.0, 4403);
    let (status, _) = l
        .server
        .get(
            &format!("/api/documents/{}/content", l.part),
            Some(&l.carol),
        )
        .await;
    assert!(status == 404 || status == 401, "{status}");
}

#[tokio::test]
async fn a_hidden_library_is_404_for_members() {
    let l = lib().await;
    l.server
        .sql(&format!(
            "UPDATE projects SET org_visible = FALSE WHERE id = '{}'",
            l.world.project
        ))
        .await;
    for path in [
        format!("/api/projects/{}/documents", l.world.project),
        format!("/api/documents/{}/content", l.part),
    ] {
        let (status, body) = l.server.get(&path, Some(&l.carol)).await;
        assert_eq!(status, 404, "{path}: {body}");
    }
    let refused = Live::try_connect(&l.server, &l.part, &l.carol, Hello::default())
        .await
        .err()
        .expect("refused");
    assert!(refused.error.is_some() || refused.close.is_some());
    let (_, listed) = l
        .server
        .get(
            &format!("/api/orgs/{}/projects", l.world.org),
            Some(&l.carol),
        )
        .await;
    assert_eq!(listed, json!([]));
    // An organisation admin still owns it.
    let (status, listed) = l
        .server
        .get(
            &format!("/api/orgs/{}/projects", l.world.org),
            Some(&l.world.admin),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(listed[0]["role"], "owner");
    let live = Live::connect(&l.server, &l.part, &l.world.admin).await;
    assert_eq!(live.welcome.role, "owner");
}

async fn used_in(l: &Lib, token: &str) -> Vec<String> {
    let (status, body) = l
        .server
        .get(&format!("/api/documents/{}/used-in", l.part), Some(token))
        .await;
    assert_eq!(status, 200, "{body}");
    body.as_array()
        .unwrap()
        .iter()
        .map(|u| u["document"]["name"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn used_in_shows_only_what_the_caller_opens() {
    let l = lib().await;
    let a = new_project(&l, "A").await;
    let b = new_project(&l, "B").await;
    assembly_using(&l, &a, "In A", 0, None).await;
    assembly_using(&l, &b, "In B", 0, None).await;
    give(&l, &a, &l.carol_id, "viewer").await;
    // She views the library by the organisation's rule and has a row in A only.
    assert_eq!(used_in(&l, &l.carol).await, ["In A"]);
    assert_eq!(used_in(&l, &l.world.admin).await, ["In A", "In B"]);
    // The library's owner (a row, not an organisation admin) has A and not B.
    let (dan, dan_id) = member(&l, "dan@example.com").await;
    give(&l, &l.world.project, &dan_id, "owner").await;
    give(&l, &a, &dan_id, "editor").await;
    assert_eq!(used_in(&l, &dan).await, ["In A"]);
    let (status, body) = l
        .server
        .delete(&format!("/api/documents/{}", l.part), Some(&dan))
        .await;
    assert_eq!(status, 409, "{body}");
    let names: Vec<&str> = body["detail"]["assemblies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["In A"]);
    assert_eq!(body["detail"]["in_projects_you_cannot_open"], true);
}

#[tokio::test]
async fn an_assembly_pins_a_library_part_and_sees_update_available() {
    let l = lib().await;
    let a = new_project(&l, "A").await;
    let mut p = Live::connect(&l.server, &l.part, &l.world.admin).await;
    assert_eq!(p.change(vec![set_depth(11)], vec![], vec![]).await.seq(), 1);
    let name = |n: &str| json!({"name": n});
    let (status, body) = l
        .server
        .post(
            &format!("/api/documents/{}/versions", l.part),
            Some(&l.world.admin),
            name("v1"),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let asm = assembly_using(&l, &a, "Arm", 1, Some("v1")).await;
    let get = || async {
        let (status, body) = l
            .server
            .get(
                &format!("/api/documents/{asm}/references"),
                Some(&l.world.admin),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        body[0].clone()
    };
    assert_eq!(get().await["update_available"], false);
    assert_eq!(p.change(vec![set_depth(12)], vec![], vec![]).await.seq(), 2);
    let (status, body) = l
        .server
        .post(
            &format!("/api/documents/{}/versions", l.part),
            Some(&l.world.admin),
            name("v2"),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let got: Json = get().await;
    assert_eq!(got["update_available"], true);
    assert_eq!(got["latest_version"]["name"], "v2");
}

#[tokio::test]
async fn a_library_of_another_org_cannot_be_placed() {
    let l = lib().await;
    // Another organisation of the same owner, with its own project.
    let (status, other) = l
        .server
        .post("/api/orgs", Some(&l.world.admin), json!({"name": "Other"}))
        .await;
    assert_eq!(status, 201, "{other}");
    let (status, other_project) = l
        .server
        .post(
            &format!("/api/orgs/{}/projects", other["id"].as_str().unwrap()),
            Some(&l.world.admin),
            json!({"name": "X"}),
        )
        .await;
    assert_eq!(status, 201);
    let (status, body) = l
        .server
        .post(
            &format!(
                "/api/projects/{}/documents",
                other_project["id"].as_str().unwrap()
            ),
            Some(&l.world.admin),
            json!({"name": "Arm", "kind": "assembly",
                   "content": assembly(vec![component("c1", &l.part, 0, None)], vec![])}),
        )
        .await;
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["detail"], oswx_server::assemblies::no_part("c1"));
}
