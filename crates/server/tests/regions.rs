//! What happens to accounts in a split server's directory reaches every region: two servers, the
//! regions `us-1` and `eu-1`, on one directory. PostgreSQL only; on SQLite every test returns
//! early (but the one of a single database).

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{
    Live, LogCapture, PASSWORD, TestServer, on_postgres, part, set_depth, two_regions_with,
    two_regions_with_a_cluster,
};
use oswx_server::AppState;
use oswx_server::admin;
use oswx_server::directory::events::{DirectoryEvent, push_event};
use oswx_server::directory::index::{IndexChange, OrgState};
use oswx_server::directory::{projection, tail};
use oswx_server::ext::{Context, Delivery, Event, Extensions, NoExtensions};
use oswx_server::jobs::{self, JobLease};
use oswx_server::security::OrgRole;
use oswx_server::store::OrgMember;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use sqlx::Connection as _;
use tokio::sync::{Semaphore, SemaphorePermit};

/// Held by each test of two regions: each server has pools of its own, and as many tests at once
/// as the machine has threads are more than one database server's connections.
async fn slot() -> SemaphorePermit<'static> {
    static SLOTS: Semaphore = Semaphore::const_new(8);
    SLOTS.acquire().await.expect("never closed")
}

#[derive(Default)]
struct Recorder {
    seen: Mutex<Vec<Delivery>>,
}

impl Recorder {
    fn events(&self) -> Vec<Event> {
        let seen = self.seen.lock().unwrap();
        seen.iter().map(|d| d.event.clone()).collect()
    }
}

#[async_trait]
impl Extensions for Recorder {
    async fn on_event(&self, delivery: &Delivery) -> anyhow::Result<()> {
        self.seen.lock().unwrap().push(delivery.clone());
        Ok(())
    }
}

async fn regions() -> (TestServer, TestServer) {
    two_regions_with(Arc::new(NoExtensions), |s| s.open_registration = true).await
}

async fn recorded_regions() -> (TestServer, TestServer, Arc<Recorder>) {
    let recorder = Arc::new(Recorder::default());
    let (a, b) = two_regions_with(recorder.clone(), |s| s.open_registration = true).await;
    (a, b, recorder)
}

async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let waits = async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), waits)
        .await
        .unwrap_or_else(|_| panic!("never: {what}"));
}

/// Both regions have nothing left to tell each other.
async fn settled(a: &TestServer, b: &TestServer) {
    a.drained().await;
    b.drained().await;
    a.drained().await;
}

async fn created(server: &TestServer, path: &str, token: &str, body: Value) -> String {
    let (status, body) = server.post(path, Some(token), body).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

async fn create_org(server: &TestServer, token: &str, name: &str) -> String {
    created(server, "/api/orgs", token, json!({ "name": name })).await
}

/// A project of `org` with one document.
async fn document(server: &TestServer, token: &str, org: &str) -> (String, String) {
    let path = format!("/api/orgs/{org}/projects");
    let project = created(server, &path, token, json!({"name": "Rover"})).await;
    let path = format!("/api/projects/{project}/documents");
    let body = json!({"name": "Bracket", "content": part()});
    let doc = created(server, &path, token, body).await;
    (project, doc)
}

/// `who` (a token) joins `org` with `role`, and as editor of `project` if there is one.
async fn join(
    server: &TestServer,
    owner: &str,
    who: &str,
    org: &str,
    role: &str,
    project: Option<&str>,
) {
    let projects: Vec<Value> = project
        .iter()
        .map(|p| json!({"project_id": p, "role": "editor"}))
        .collect();
    let path = format!("/api/orgs/{org}/invites");
    let body = json!({"role": role, "projects": projects});
    let (status, body) = server.post(&path, Some(owner), body).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let accept = json!({"token": body["token"]});
    let (status, body) = server.post("/api/invites/accept", Some(who), accept).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn set_role(server: &TestServer, owner: &str, org: &str, user: &str, role: &str) {
    let path = format!("/api/orgs/{org}/members/{user}");
    let (status, body) = server
        .patch(&path, Some(owner), json!({ "role": role }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn delete_me(server: &TestServer, token: &str) -> (StatusCode, Value) {
    let body = json!({ "current_password": PASSWORD });
    server
        .call(Method::DELETE, "/api/me", Some(token), Some(body))
        .await
}

/// The close code of `live`, which must come within 2 s.
async fn closed_within_2s(live: &mut Live) -> u16 {
    tokio::time::timeout(Duration::from_secs(2), live.closed())
        .await
        .expect("the connection is closed within 2 s")
        .0
}

async fn lease(server: &TestServer, job: &str) -> JobLease {
    let state = &server.state;
    jobs::claim(
        state.store.as_ref(),
        job,
        &state.node_id,
        state.cluster.timing().clock.now(),
        state.cluster.timing().dead_after,
    )
    .await
    .unwrap()
    .expect("this node holds the job")
}

async fn run_tail(server: &TestServer) -> u64 {
    let lease = lease(server, tail::JOB).await;
    tail::tail(&server.state, &lease).await.unwrap()
}

/// Makes the job `directory.tail` of `server` wait (a run in progress is waited for first).
async fn hold_tail(server: &TestServer) -> tokio::sync::OwnedRwLockWriteGuard<()> {
    server
        .state
        .room_hooks
        .tail_hold
        .clone()
        .write_owned()
        .await
}

async fn count(server: &TestServer, table: &str, filter: &str) -> i64 {
    let query = format!("SELECT COUNT(*) FROM {table} WHERE {filter}");
    server.scalar(&query).await
}

async fn in_directory(server: &TestServer, table: &str, filter: &str) -> i64 {
    let query = format!("SELECT COUNT(*) FROM {table} WHERE {filter}");
    server.account_scalar(&query).await
}

async fn text(server: &TestServer, query: String) -> String {
    server.scalar(&query).await
}

async fn push(server: &TestServer, events: &[DirectoryEvent]) {
    let mut tx = server.state.accounts.begin_accounts().await.unwrap();
    push_event(&server.state, &mut *tx, None, events)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn a_session_ended_in_one_region_closes_its_connection_in_the_other() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, _) = a.register("ada@example.com").await;
    let org = create_org(&b, &ada, "Robotics").await;
    let (_, doc) = document(&b, &ada, &org).await;
    let mut live = Live::connect(&b, &doc, &ada).await;
    let (status, _) = a.post("/api/auth/logout", Some(&ada), json!({})).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(closed_within_2s(&mut live).await, 4401);
}

#[tokio::test]
async fn a_new_session_survives_the_replay_of_the_old_ones_end() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, _) = a.register("ada@example.com").await;
    let other = a.login("ada@example.com", PASSWORD).await;
    let org = create_org(&b, &ada, "Robotics").await;
    let (_, doc) = document(&b, &ada, &org).await;
    let mut old = Live::connect(&b, &doc, &other).await;
    settled(&a, &b).await;
    let held = hold_tail(&b).await;
    let body = json!({"password": "another password", "current_password": PASSWORD});
    let (status, body) = a.patch("/api/me", Some(&ada), body).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let new = b.login("ada@example.com", "another password").await;
    let mut live = Live::connect(&b, &doc, &new).await;
    drop(held);
    b.tailed().await;
    assert_eq!(closed_within_2s(&mut old).await, 4401);
    live.drain().await;
    assert_eq!(live.closed, None);
}

#[tokio::test]
async fn events_committed_out_of_order_are_both_applied() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, ada_id) = a.register("ada@example.com").await;
    let (_, bob_id) = a.register("bob@example.com").await;
    create_org(&b, &ada, "Robotics").await;
    settled(&a, &b).await;
    let _held = hold_tail(&b).await;
    let mut first = a.state.accounts.begin_accounts().await.unwrap();
    let changed = |user: &str| DirectoryEvent::UserChanged { user: user.into() };
    push_event(&a.state, &mut *first, None, &[changed(&ada_id)])
        .await
        .unwrap();
    let state = a.state.clone();
    let event = changed(&bob_id);
    let second = tokio::spawn(async move {
        let mut tx = state.accounts.begin_accounts().await.unwrap();
        push_event(&state, &mut *tx, None, &[event]).await.unwrap();
        tx.commit().await.unwrap();
    });
    let mut applied = run_tail(&b).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!second.is_finished(), "the second event did not wait");
    applied += run_tail(&b).await;
    assert_eq!(applied, 0);
    first.commit().await.unwrap();
    second.await.unwrap();
    applied += run_tail(&b).await;
    assert_eq!(applied, 2);
}

#[tokio::test]
async fn an_audit_event_arrives_once_across_a_killed_tail() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b, recorder) = recorded_regions().await;
    let (_, _) = a.register("ada@example.com").await;
    settled(&a, &b).await;
    let before = recorder.events().len();
    let _held = hold_tail(&a).await;
    a.hold_outbox().await;
    a.login("ada@example.com", PASSWORD).await;
    let source: i64 = a
        .account_scalar("SELECT MAX(id) FROM directory_events WHERE kind = 'audit'")
        .await;
    let relayed = format!("kind = 'event' AND source_id = {source}");
    let lease = lease(&a, tail::JOB).await;
    let spawned = || {
        let (state, lease) = (a.state.clone(), lease.clone());
        tokio::spawn(async move { tail::tail(&state, &lease).await })
    };
    for (gate, rows) in [
        (&a.state.room_hooks.tail_before_commit, 0),
        (&a.state.room_hooks.tail_before_cursor, 1),
    ] {
        gate.shut();
        let running = spawned();
        tokio::time::timeout(Duration::from_secs(10), gate.until_waiting(1))
            .await
            .expect("the tail reaches the gate");
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());
        gate.open();
        assert_eq!(count(&a, "event_outbox", &relayed).await, rows);
    }
    tail::tail(&a.state, &lease).await.unwrap();
    assert_eq!(count(&a, "event_outbox", &relayed).await, 1);
    a.release_outbox();
    a.drained().await;
    let signed_in = recorder.events()[before..]
        .iter()
        .filter(|e| matches!(e, Event::SignedIn { .. }))
        .count();
    assert_eq!(signed_in, 1);
}

#[tokio::test]
async fn deleting_an_account_empties_it_in_every_region() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, _) = a.register("ada@example.com").await;
    let (bob, bob_id) = a.register("bobby@example.com").await;
    let mut places = Vec::new();
    for server in [&a, &b] {
        let org = create_org(server, &ada, "Robotics").await;
        let (project, doc) = document(server, &ada, &org).await;
        join(server, &ada, &bob, &org, "member", Some(&project)).await;
        let mut live = Live::connect(server, &doc, &bob).await;
        live.change(vec![set_depth(20)], vec![], vec![]).await;
        let path = format!("/api/documents/{doc}/versions");
        created(server, &path, &bob, json!({"name": "v1"})).await;
        places.push((doc, live));
    }
    settled(&a, &b).await;
    let (status, body) = delete_me(&a, &bob).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    settled(&a, &b).await;
    let freed = format!("deleted-{bob_id}@deleted.invalid");
    for (server, (doc, live)) in [&a, &b].into_iter().zip(&mut places) {
        assert_eq!(closed_within_2s(live).await, 4401);
        let person = format!("SELECT name || ' ' || email FROM users WHERE id = '{bob_id}'");
        assert_eq!(text(server, person).await, format!("Deleted user {freed}"));
        let mine = format!("user_id = '{bob_id}'");
        assert_eq!(count(server, "org_members", &mine).await, 0);
        assert_eq!(count(server, "project_members", &mine).await, 0);
        assert_eq!(in_directory(server, "account_orgs", &mine).await, 0);
        for path in ["history", "versions"] {
            let path = format!("/api/documents/{doc}/{path}");
            let (status, body) = server.get(&path, Some(&ada)).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let body = body.to_string();
            assert!(body.contains("Deleted user"), "{body}");
            assert!(!body.contains("bobby"), "{body}");
        }
    }
    // Said again, it does not move the time of the deletion.
    let at = format!("SELECT CAST(deleted_at AS TEXT) FROM users WHERE id = '{bob_id}'");
    let first = text(&b, at.clone()).await;
    let gone = DirectoryEvent::UserDeleted {
        user: bob_id.clone(),
    };
    push(&a, &[gone]).await;
    b.tailed().await;
    assert_eq!(text(&b, at).await, first);
    // The address is free again.
    a.register("bobby@example.com").await;
}

#[tokio::test]
async fn an_organisation_left_without_an_owner_gets_its_oldest_admin() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b, recorder) = recorded_regions().await;
    let (ada, _) = a.register("ada@example.com").await;
    let (carol, carol_id) = a.register("carol@example.com").await;
    let (dan, _) = a.register("dan@example.com").await;
    let (bob, bob_id) = a.register("bob@example.com").await;
    let with_admin = create_org(&b, &ada, "Robotics").await;
    let without = create_org(&b, &ada, "Rovers").await;
    join(&b, &ada, &carol, &with_admin, "admin", None).await;
    join(&b, &ada, &dan, &with_admin, "admin", None).await;
    settled(&a, &b).await;
    // The directory does not learn that bob became the owner of both.
    b.hold_outbox().await;
    for org in [&with_admin, &without] {
        join(&b, &ada, &bob, org, "member", None).await;
        set_role(&b, &ada, org, &bob_id, "owner").await;
    }
    set_role(&b, &bob, &with_admin, &ada_id(&b).await, "member").await;
    set_role(&b, &bob, &without, &ada_id(&b).await, "member").await;
    let (status, body) = delete_me(&a, &bob).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    b.tailed().await;
    let owner = |org: &str| {
        format!(
            "SELECT COALESCE(MAX(user_id), '') FROM org_members \
             WHERE org_id = '{org}' AND role = 'owner'"
        )
    };
    assert_eq!(text(&b, owner(&with_admin)).await, carol_id);
    assert_eq!(text(&b, owner(&without)).await, "");
    b.release_outbox();
    settled(&a, &b).await;
    let promoted = Event::OwnerPromoted {
        org: with_admin.clone(),
        user: carol_id.clone(),
    };
    let ownerless = Event::OrgOwnerless {
        org: without.clone(),
    };
    let events = recorder.events();
    assert_eq!(events.iter().filter(|e| **e == promoted).count(), 1);
    assert_eq!(events.iter().filter(|e| **e == ownerless).count(), 1);
    let state = |org: &str| format!("SELECT state FROM org_directory WHERE org_id = '{org}'");
    let found: String = a.account_scalar(&state(&without)).await;
    assert_eq!(found, "ownerless");
    let found: String = a.account_scalar(&state(&with_admin)).await;
    assert_eq!(found, "active");
    let role = format!("org_id = '{with_admin}' AND user_id = '{carol_id}' AND role = 'owner'");
    assert_eq!(in_directory(&a, "account_orgs", &role).await, 1);
}

async fn ada_id(server: &TestServer) -> String {
    server
        .account_scalar("SELECT id FROM users WHERE email = 'ada@example.com'")
        .await
}

#[tokio::test]
async fn an_account_deleted_while_it_joins_is_emptied_here_too() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, _) = a.register("ada@example.com").await;
    let (bob, bob_id) = a.register("bob@example.com").await;
    let org = create_org(&b, &ada, "Robotics").await;
    settled(&a, &b).await;
    // What a request of the region's read before the deletion, and writes after it.
    let stale = a.state.accounts.user_by_id(&bob_id).await.unwrap().unwrap();
    let (status, body) = delete_me(&a, &bob).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    settled(&a, &b).await;
    let mut tx = b.state.store.begin().await.unwrap();
    projection::project(&b.state, &mut *tx, &stale)
        .await
        .unwrap();
    tx.insert_org_member(&OrgMember {
        org_id: org.clone(),
        user_id: bob_id.clone(),
        role: OrgRole::Member.as_str().into(),
        created_at: 1.0,
    })
    .await
    .unwrap();
    let member = IndexChange::Member {
        org: org.clone(),
        user: bob_id.clone(),
        role: Some(OrgRole::Member),
    };
    oswx_server::directory::index::index(&b.state, &mut *tx, &member)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let name = format!("SELECT name FROM users WHERE id = '{bob_id}'");
    eventually("the copy is emptied", async || {
        text(&b, name.clone()).await == "Deleted user"
    })
    .await;
    settled(&a, &b).await;
    let mine = format!("user_id = '{bob_id}'");
    assert_eq!(count(&b, "org_members", &mine).await, 0);
    assert_eq!(in_directory(&b, "account_orgs", &mine).await, 0);
}

#[tokio::test]
async fn a_name_changed_in_one_region_is_changed_in_the_other() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, ada_id) = a.register("ada@example.com").await;
    create_org(&b, &ada, "Robotics").await;
    settled(&a, &b).await;
    let (status, body) = a
        .patch("/api/me", Some(&ada), json!({"name": "Countess"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    b.tailed().await;
    let name = format!("SELECT name FROM users WHERE id = '{ada_id}'");
    assert_eq!(text(&b, name).await, "Countess");
}

#[tokio::test]
async fn pruning_waits_for_the_slowest_region() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (_, ada_id) = a.register("ada@example.com").await;
    settled(&a, &b).await;
    let held = hold_tail(&b).await;
    push(&a, &[DirectoryEvent::UserChanged { user: ada_id }]).await;
    a.tailed().await;
    a.account_sql("UPDATE directory_events SET created_at = created_at - 8 * 86400")
        .await;
    let newest: i64 = a
        .account_scalar("SELECT MAX(id) FROM directory_events")
        .await;
    let behind = format!("region = 'eu-1' AND last_id < {newest}");
    assert_eq!(in_directory(&a, "region_cursors", &behind).await, 1);
    let prune = lease(&a, tail::PRUNE_JOB).await;
    tail::prune(&a.state, &prune).await.unwrap();
    let last = format!("id = {newest}");
    assert_eq!(in_directory(&a, "directory_events", &last).await, 1);
    drop(held);
    let passed = format!("last_id >= {newest}");
    eventually("both regions pass it", async || {
        in_directory(&a, "region_cursors", &passed).await == 2
    })
    .await;
    tail::prune(&a.state, &prune).await.unwrap();
    assert_eq!(in_directory(&a, "directory_events", "TRUE").await, 0);
}

/// The statements the self-hosting guide gives for retiring a region, run in the directory.
const RETIRE_US_1: &str = "BEGIN;
    DELETE FROM region_cursors WHERE region = 'us-1';
    DELETE FROM account_orgs WHERE org_id IN
        (SELECT org_id FROM org_directory WHERE region = 'us-1');
    DELETE FROM org_directory WHERE region = 'us-1';
    DELETE FROM account_regions WHERE region = 'us-1';
    DELETE FROM regions WHERE id = 'us-1';
    COMMIT;";

#[tokio::test]
async fn a_retired_region_holds_nobody_back() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (mut a, b) = regions().await;
    // (The first account is the server's admin, who cannot be deleted while the only one.)
    a.register("root@example.com").await;
    let (ada, ada_id) = a.register("ada@example.com").await;
    let (bob, _) = a.register("bob@example.com").await;
    // Ada owns an organisation of us-1 alone, and is a member of one of eu-1.
    create_org(&a, &ada, "Left behind").await;
    let kept = create_org(&b, &bob, "Kept").await;
    join(&b, &bob, &ada, &kept, "member", None).await;
    settled(&a, &b).await;
    let names = async |b: &TestServer| {
        let (status, body) = b.get("/api/orgs", Some(&ada)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let orgs = body.as_array().unwrap().iter();
        orgs.map(|o| o["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&b).await, ["Kept", "Left behind"]);
    let (status, body) = delete_me(&b, &ada).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.to_string().contains("Left behind"), "{body}");

    a.shutdown().await;
    // The region that is gone never passes this, so nothing after it is pruned.
    push(
        &b,
        &[DirectoryEvent::UserChanged {
            user: ada_id.clone(),
        }],
    )
    .await;
    b.tailed().await;
    b.account_sql("UPDATE directory_events SET created_at = created_at - 8 * 86400")
        .await;
    let waiting: i64 = b
        .account_scalar(
            "SELECT COUNT(*) FROM directory_events WHERE id > \
             (SELECT last_id FROM region_cursors WHERE region = 'us-1')",
        )
        .await;
    assert!(waiting > 0);
    let prune = lease(&b, tail::PRUNE_JOB).await;
    tail::prune(&b.state, &prune).await.unwrap();
    assert!(in_directory(&b, "directory_events", "TRUE").await >= waiting);

    let directory = &b.state.settings.directory_database_url;
    let mut conn = sqlx::PgConnection::connect(directory).await.unwrap();
    sqlx::raw_sql(RETIRE_US_1).execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();

    assert_eq!(names(&b).await, ["Kept"]);
    // Events go on being applied, one still addressed to the region that is gone passed by.
    b.account_sql(&format!(
        "UPDATE users SET name = 'Countess' WHERE id = '{ada_id}'"
    ))
    .await;
    let changed = DirectoryEvent::UserChanged {
        user: ada_id.clone(),
    };
    let mut tx = b.state.accounts.begin_accounts().await.unwrap();
    push_event(
        &b.state,
        &mut *tx,
        Some("us-1"),
        std::slice::from_ref(&changed),
    )
    .await
    .unwrap();
    push_event(&b.state, &mut *tx, None, &[changed])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    b.tailed().await;
    let name = format!("SELECT name FROM users WHERE id = '{ada_id}'");
    assert_eq!(text(&b, name.clone()).await, "Countess");

    let (status, body) = delete_me(&b, &ada).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    b.drained().await;
    assert_eq!(text(&b, name).await, "Deleted user");

    b.account_sql("UPDATE directory_events SET created_at = created_at - 8 * 86400")
        .await;
    tail::prune(&b.state, &prune).await.unwrap();
    assert_eq!(in_directory(&b, "directory_events", "TRUE").await, 0);

    let Err(e) = AppState::from_settings((*a.state.settings).clone()).await else {
        panic!("a server of the retired region started")
    };
    let said = format!("{e:#}");
    assert!(said.contains("is not in the directory"), "{said}");
}

#[tokio::test]
async fn a_disabled_account_is_signed_out_everywhere() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, _) = a.register("ada@example.com").await;
    let (bob, bob_id) = a.register("bob@example.com").await;
    let mut docs = Vec::new();
    for server in [&a, &b] {
        let org = create_org(server, &ada, "Robotics").await;
        let (project, doc) = document(server, &ada, &org).await;
        join(server, &ada, &bob, &org, "member", Some(&project)).await;
        docs.push(doc);
    }
    let sign_in = json!({"email": "bob@example.com", "password": PASSWORD});
    let path = format!("/api/admin/users/{bob_id}/disabled");
    for by_command in [false, true] {
        let bob = b.login("bob@example.com", PASSWORD).await;
        let mut on_a = Live::connect(&a, &docs[0], &bob).await;
        let mut on_b = Live::connect(&b, &docs[1], &bob).await;
        if by_command {
            admin::disable_account(&a.state.settings, &a.state.ext, "bob@example.com")
                .await
                .unwrap();
        } else {
            let (status, body) = a.put(&path, Some(&ada), json!({"disabled": true})).await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
        assert_eq!(closed_within_2s(&mut on_a).await, 4401);
        assert_eq!(closed_within_2s(&mut on_b).await, 4401);
        let (status, _) = b.post("/api/auth/login", None, sign_in.clone()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        b.tailed().await;
        let disabled = format!("id = '{bob_id}' AND disabled");
        assert_eq!(count(&b, "users", &disabled).await, 1);
        let (status, body) = a.put(&path, Some(&ada), json!({"disabled": false})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        b.tailed().await;
        assert_eq!(count(&b, "users", &disabled).await, 0);
    }
    drop(bob);
}

#[tokio::test]
async fn an_operators_password_reset_closes_connections_in_both_regions() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, _) = a.register("ada@example.com").await;
    let org = create_org(&b, &ada, "Robotics").await;
    let (_, doc) = document(&b, &ada, &org).await;
    for create_admin in [false, true] {
        let token = a
            .login(
                "ada@example.com",
                if create_admin { "reset it" } else { PASSWORD },
            )
            .await;
        let mut live = Live::connect(&b, &doc, &token).await;
        let settings = &a.state.settings;
        let ext = &a.state.ext;
        if create_admin {
            admin::create_admin(settings, ext, "ada@example.com", None, "reset it").await
        } else {
            admin::reset_password(settings, ext, "ada@example.com", "reset it").await
        }
        .unwrap();
        assert_eq!(closed_within_2s(&mut live).await, 4401);
    }
}

#[tokio::test]
async fn an_event_this_version_does_not_know_stops_the_tail() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (ada, ada_id) = a.register("ada@example.com").await;
    create_org(&b, &ada, "Robotics").await;
    settled(&a, &b).await;
    let held = hold_tail(&b).await;
    a.account_sql(
        "INSERT INTO directory_events (region, kind, payload, created_at) VALUES \
         (NULL, 'recheck_org', '{\"kind\":\"recheck_org\",\"org\":\"o\"}', 1)",
    )
    .await;
    a.account_sql(&format!(
        "UPDATE users SET name = 'Countess' WHERE id = '{ada_id}'"
    ))
    .await;
    push(
        &a,
        &[DirectoryEvent::UserChanged {
            user: ada_id.clone(),
        }],
    )
    .await;
    assert_eq!(run_tail(&b).await, 0);
    let name = format!("SELECT name FROM users WHERE id = '{ada_id}'");
    assert_eq!(text(&b, name.clone()).await, "ada");
    a.account_sql("DELETE FROM directory_events WHERE kind = 'recheck_org'")
        .await;
    assert_eq!(run_tail(&b).await, 1);
    assert_eq!(text(&b, name).await, "Countess");
    drop(held);
}

#[tokio::test]
async fn an_organisation_still_being_made_counts_only_if_it_may_exist() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (_, _) = a.register("ada@example.com").await;
    for (region, status) in [
        ("eu-1", StatusCode::CONFLICT),
        ("us-1", StatusCode::NO_CONTENT),
    ] {
        let (bob, bob_id) = a.register("bob@example.com").await;
        // What a creation that stopped half way leaves.
        let org = oswx_server::store::new_id();
        let mut tx = a.state.accounts.begin_accounts().await.unwrap();
        let creating = IndexChange::Org {
            org: org.clone(),
            name: Some("Half".into()),
            state: Some(OrgState::Creating),
        };
        let owner = IndexChange::Member {
            org: org.clone(),
            user: bob_id,
            role: Some(OrgRole::Owner),
        };
        for change in [creating, owner] {
            tx.apply_index(&change, Some(region), 1.0).await.unwrap();
        }
        tx.commit().await.unwrap();
        let (got, body) = delete_me(&a, &bob).await;
        assert_eq!(got, status, "{region}: {body}");
        if got == StatusCode::CONFLICT {
            assert_eq!(body["detail"]["orgs"], json!([{"id": org, "name": "Half"}]));
            a.account_sql("DELETE FROM users WHERE email = 'bob@example.com'")
                .await;
        }
    }
    drop(b);
}

#[tokio::test]
async fn one_database_tells_no_region_anything() {
    if on_postgres() && std::env::var("OSWX_TEST_SPLIT").is_ok_and(|v| v == "1") {
        return;
    }
    let server = TestServer::start_ext(Arc::new(Recorder::default()), |s| {
        s.open_registration = true;
    })
    .await;
    let (ada, _) = server.register("ada@example.com").await;
    let (bob, bob_id) = server.register("bob@example.com").await;
    let path = format!("/api/admin/users/{bob_id}/disabled");
    for disabled in [true, false] {
        let (status, body) = server
            .put(&path, Some(&ada), json!({ "disabled": disabled }))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    drop(bob);
    let bob = server.login("bob@example.com", PASSWORD).await;
    let (status, body) = delete_me(&server, &bob).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, _) = server.post("/api/auth/logout", Some(&ada), json!({})).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    for table in [
        "directory_events",
        "regions",
        "directory_cursor",
        "region_cursors",
    ] {
        assert_eq!(count(&server, table, "TRUE").await, 0, "{table}");
    }
    let jobs = "name LIKE 'directory.%' OR name = 'outbox.index'";
    assert_eq!(count(&server, "job_leases", jobs).await, 0);
}

/// An extension whose `member_removed` notes who left, and never returns when told to hang.
#[derive(Default)]
struct Removals {
    left: Mutex<Vec<(String, String)>>,
    hang: bool,
}

#[async_trait]
impl Extensions for Removals {
    fn hook_timeout(&self) -> Duration {
        Duration::from_secs(60)
    }

    async fn member_removed(&self, _: &Context, org: &String, user: &String) {
        self.left.lock().unwrap().push((org.clone(), user.clone()));
        if self.hang {
            std::future::pending::<()>().await;
        }
    }
}

/// Two regions, `ada` owning an organisation of the second that `bob` is a member of.
async fn hooked(hang: bool) -> (TestServer, TestServer, Arc<Removals>, [String; 5]) {
    let removals = Arc::new(Removals {
        hang,
        ..Removals::default()
    });
    let (a, b) = two_regions_with(removals.clone(), |s| s.open_registration = true).await;
    let (ada, _) = a.register("ada@example.com").await;
    let (bob, bob_id) = a.register("bob@example.com").await;
    let org = create_org(&b, &ada, "Robotics").await;
    let (_, doc) = document(&b, &ada, &org).await;
    join(&b, &ada, &bob, &org, "member", None).await;
    settled(&a, &b).await;
    (a, b, removals, [ada, bob, bob_id, org, doc])
}

#[tokio::test]
async fn a_directory_that_fails_after_the_regions_commit_loses_no_member_hook() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, _b, removals, [_, bob, bob_id, org, _]) = hooked(false).await;
    a.account_sql(
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'no'; END $$",
    )
    .await;
    a.account_sql(
        "CREATE TRIGGER refuse BEFORE UPDATE ON region_cursors FOR EACH ROW \
         WHEN (OLD.region = 'eu-1') EXECUTE FUNCTION refuse()",
    )
    .await;
    let (status, body) = delete_me(&a, &bob).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let expected = vec![(org, bob_id)];
    eventually("the hook is called", async || {
        *removals.left.lock().unwrap() == expected
    })
    .await;
}

#[tokio::test]
async fn a_hanging_member_hook_does_not_delay_the_next_event() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b, removals, [ada, bob, _, _, doc]) = hooked(true).await;
    let mut live = Live::connect(&b, &doc, &ada).await;
    let (status, body) = delete_me(&a, &bob).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    eventually("the hook is called", async || {
        !removals.left.lock().unwrap().is_empty()
    })
    .await;
    let (status, _) = a.post("/api/auth/logout", Some(&ada), json!({})).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(closed_within_2s(&mut live).await, 4401);
}

#[tokio::test]
async fn an_account_deleted_in_the_same_batch_is_not_made_owner() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b, recorder) = recorded_regions().await;
    let (ada, ada_id) = a.register("ada@example.com").await;
    let (bob, bob_id) = a.register("bob@example.com").await;
    let (carol, carol_id) = a.register("carol@example.com").await;
    let org = create_org(&b, &ada, "Robotics").await;
    join(&b, &ada, &bob, &org, "admin", None).await;
    join(&b, &ada, &carol, &org, "admin", None).await;
    settled(&a, &b).await;
    let held = hold_tail(&b).await;
    let deleted = |user: &String| DirectoryEvent::UserDeleted { user: user.clone() };
    push(&a, &[deleted(&ada_id), deleted(&bob_id)]).await;
    drop(held);
    settled(&a, &b).await;
    let owners = "SELECT string_agg(user_id, ',') FROM org_members WHERE role = 'owner'";
    assert_eq!(text(&b, owners.into()).await, carol_id);
    let promoted: Vec<Event> = recorder
        .events()
        .into_iter()
        .filter(|e| matches!(e, Event::OwnerPromoted { .. }))
        .collect();
    let expected = Event::OwnerPromoted {
        org,
        user: carol_id,
    };
    assert_eq!(promoted, [expected]);
}

/// The value of the gauge of how far the region's reading of the directory is behind.
fn behind(server: &TestServer) -> f64 {
    oswx_server::metrics::render(&server.state)
        .lines()
        .find_map(|l| l.strip_prefix("oswx_collab_directory_tail_oldest_seconds "))
        .expect("the gauge")
        .parse()
        .unwrap()
}

#[tokio::test]
async fn a_stopped_or_cut_off_tail_is_seen_in_the_metrics() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    a.register("ada@example.com").await;
    settled(&a, &b).await;
    assert!(behind(&b) == 0.0, "{}", behind(&b));
    let held = hold_tail(&b).await;
    a.account_sql(
        "INSERT INTO directory_events (region, kind, payload, created_at) VALUES \
         (NULL, 'recheck_org', '{}', 1)",
    )
    .await;
    assert_eq!(run_tail(&b).await, 0);
    assert!(behind(&b) > 1_000_000.0, "{}", behind(&b));
    a.account_sql("DELETE FROM directory_events WHERE kind = 'recheck_org'")
        .await;
    run_tail(&b).await;
    assert!(behind(&b) == 0.0, "{}", behind(&b));
    // The directory goes away: how long since it was last read, and growing.
    let lease = lease(&b, tail::JOB).await;
    b.state.directory.as_ref().unwrap().db().close().await;
    assert!(tail::tail(&b.state, &lease).await.is_err());
    let first = behind(&b);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(behind(&b) > first, "{first}");
    drop(held);
}

#[tokio::test]
async fn a_draining_node_reports_no_waiting_directory_events() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = two_regions_with(Arc::new(NoExtensions), common::clustered).await;
    a.account_sql(
        "INSERT INTO directory_events (region, kind, payload, created_at) VALUES \
         (NULL, 'recheck_org', '{}', 1)",
    )
    .await;
    eventually("the event is seen to wait", async || behind(&b) > 0.0).await;
    // The jobs are handed over: what waits is another node's to report.
    assert!(b.state.begin_drain().await);
    assert!(behind(&b) == 0.0, "{}", behind(&b));
}

/// What a restore of the directory from a backup does to its events: they are gone, and ids are
/// given again from before what the regions have read.
async fn roll_back_the_directorys_events(server: &TestServer) {
    server.account_sql("DELETE FROM directory_events").await;
    server
        .account_sql("ALTER TABLE directory_events ALTER COLUMN id RESTART WITH 1")
        .await;
}

/// `count` events that every region has read: ids that a directory which went back gives again.
async fn read_by_all(a: &TestServer, b: &TestServer, user: &str, count: usize) {
    for _ in 0..count {
        let user = user.to_owned();
        push(a, &[DirectoryEvent::UserChanged { user }]).await;
    }
    settled(a, b).await;
}

async fn region_cursor_row(server: &TestServer, region: &str) -> String {
    server
        .account_scalar(&format!(
            "SELECT last_id || ' ' || moved_at FROM region_cursors WHERE region = '{region}'"
        ))
        .await
}

const CURSOR: &str = "SELECT last_id FROM directory_cursor";

#[tokio::test]
async fn a_region_ahead_of_its_directory_is_refused_at_a_start() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (mut a, mut b) = regions().await;
    let (_, ada_id) = a.register("ada@example.com").await;
    read_by_all(&a, &b, &ada_id, 5).await;
    let cursor: i64 = b.scalar(CURSOR).await;
    assert!(cursor > 0);
    a.shutdown().await;
    b.shutdown().await;
    let start = || AppState::from_settings((*b.state.settings).clone());
    // Pruned empty, the directory has still given out those ids.
    a.account_sql("DELETE FROM directory_events").await;
    let started = start().await.expect("a pruned directory is not behind");
    started.shutdown().await;

    roll_back_the_directorys_events(&a).await;
    let row = region_cursor_row(&a, "eu-1").await;
    let Err(e) = start().await else {
        panic!("a region ahead of its directory started")
    };
    let said = format!("{e:#}");
    assert!(said.contains("restored from a backup"), "{said}");
    assert!(said.contains("Restoring"), "{said}");
    assert_eq!(b.scalar::<i64>(CURSOR).await, cursor);
    assert_eq!(region_cursor_row(&a, "eu-1").await, row);
}

#[tokio::test]
async fn a_running_tail_stops_when_the_directory_falls_behind() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, b) = regions().await;
    let (_, ada_id) = a.register("ada@example.com").await;
    create_org(&b, &a.login("ada@example.com", PASSWORD).await, "Robotics").await;
    read_by_all(&a, &b, &ada_id, 5).await;
    let _held = (hold_tail(&a).await, hold_tail(&b).await);
    let cursor: i64 = b.scalar(CURSOR).await;
    let row = region_cursor_row(&a, "eu-1").await;
    let log = LogCapture::start();
    roll_back_the_directorys_events(&a).await;
    assert_eq!(run_tail(&b).await, 0);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let first = behind(&b);
    assert!(first > 0.0);
    // Ids catch up with the cursor and pass it: the tail stays stopped all the same.
    a.account_sql(&format!(
        "UPDATE users SET name = 'Countess' WHERE id = '{ada_id}'"
    ))
    .await;
    for _ in 0..=cursor {
        let user = ada_id.clone();
        push(&a, &[DirectoryEvent::UserChanged { user }]).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(run_tail(&b).await, 0);
    assert!(behind(&b) > first, "{first}");
    assert_eq!(b.scalar::<i64>(CURSOR).await, cursor);
    assert_eq!(region_cursor_row(&a, "eu-1").await, row);
    let name = format!("SELECT name FROM users WHERE id = '{ada_id}'");
    assert_ne!(text(&b, name).await, "Countess");
    let logged = log.text();
    let errors = logged
        .lines()
        .filter(|l| l.contains("ERROR") && l.contains("the directory is behind this region"))
        .count();
    assert_eq!(errors, 1, "{logged}");
}

/// The statements of the self-hosting guide's "Restoring".
const READ_CURSOR: &str = "SELECT region, last_id FROM directory_cursor;";
const READ_GIVEN: &str = "SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END \
     FROM directory_events_id_seq;";
const RESTART_IDS: &str = "ALTER TABLE directory_events ALTER COLUMN id RESTART WITH";
const QUEUE_COPIES: &str = "INSERT INTO event_outbox (created_at, kind, payload) \
     SELECT extract(epoch FROM now()), 'account_region', \
     json_build_object('kind', 'account_region', 'user', id)::text FROM users;";

/// The guide says these statements as the test runs them.
#[test]
fn the_guide_gives_the_restoring_statements() {
    let words = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    let guide = words(include_str!("../../../docs/self-hosting.md"));
    for statement in [READ_CURSOR, READ_GIVEN, RESTART_IDS, QUEUE_COPIES] {
        assert!(guide.contains(&words(statement)), "{statement}");
    }
}

#[tokio::test]
async fn the_guides_statements_bring_a_restored_directory_back() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (mut a, mut b) = regions().await;
    a.register("root@example.com").await;
    let (ada, _) = a.register("ada@example.com").await;
    let (bob, bob_id) = a.register("bob@example.com").await;
    let org = create_org(&b, &ada, "Robotics").await;
    join(&b, &ada, &bob, &org, "member", None).await;
    read_by_all(&a, &b, &bob_id, 20).await;
    let name = format!("SELECT name FROM users WHERE id = '{bob_id}'");
    assert_ne!(text(&b, name.clone()).await, "Deleted user");

    // The directory is restored, and bob deletes his account before anybody notices: the event
    // gets an id the region `eu-1` has passed.
    {
        let _held = (hold_tail(&a).await, hold_tail(&b).await);
        roll_back_the_directorys_events(&a).await;
        let (status, body) = delete_me(&a, &bob).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert_eq!(run_tail(&b).await, 0);
    }
    assert_ne!(text(&b, name.clone()).await, "Deleted user");

    // Stop the servers of every region.
    a.shutdown().await;
    b.shutdown().await;
    let directory = a.state.settings.directory_database_url.clone();
    let regions = [&a, &b].map(|s| s.state.settings.database_url.clone());
    let mut highest = 0;
    for region in &regions {
        let mut conn = sqlx::PgConnection::connect(region).await.unwrap();
        let (_, last): (String, i64) = sqlx::query_as(READ_CURSOR)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        highest = highest.max(last);
        conn.close().await.unwrap();
    }
    let mut conn = sqlx::PgConnection::connect(&directory).await.unwrap();
    let given: i64 = sqlx::query_scalar(READ_GIVEN)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(given < highest, "{given} {highest}");
    let next = given.max(highest) + 1;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("{RESTART_IDS} {next};")))
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    for region in &regions {
        let mut conn = sqlx::PgConnection::connect(region).await.unwrap();
        sqlx::raw_sql(QUEUE_COPIES)
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }
    let a = a.restart().await;
    let b = b.restart().await;
    settled(&a, &b).await;
    assert_eq!(text(&b, name).await, "Deleted user");
    assert!(behind(&b) == 0.0, "{}", behind(&b));

    // And what happens from now on arrives.
    let (_, doc) = document(&b, &ada, &org).await;
    let mut live = Live::connect(&b, &doc, &ada).await;
    let (status, body) = a.post("/api/auth/logout", Some(&ada), json!({})).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(closed_within_2s(&mut live).await, 4401);
}

/// The spec's two clusters: the connection is on a node of `eu-1` whether or not it is the one
/// that reads the directory's events.
#[tokio::test]
async fn a_session_ended_elsewhere_closes_on_every_node_of_a_cluster() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, first, second) = two_regions_with_a_cluster(|s| s.open_registration = true).await;
    let (ada, _) = a.register("ada@example.com").await;
    let org = create_org(&first, &ada, "Robotics").await;
    settled(&a, &first).await;
    let (project, one) = document(&first, &ada, &org).await;
    let path = format!("/api/projects/{project}/documents");
    let body = json!({"name": "Wheel", "content": part()});
    let two = created(&first, &path, &ada, body).await;
    let mut on_first = Live::connect(&first, &one, &ada).await;
    let mut on_second = Live::connect(&second, &two, &ada).await;
    let (status, body) = a.post("/api/auth/logout", Some(&ada), json!({})).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(closed_within_2s(&mut on_first).await, 4401);
    assert_eq!(closed_within_2s(&mut on_second).await, 4401);
}

/// The events' lock is taken before any id is given, and the ids follow the order asked for.
#[tokio::test]
async fn an_event_gets_its_id_only_with_the_events_lock() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, _b) = regions().await;
    let directory = &a.state.settings.directory_database_url;
    let mut holder = sqlx::PgConnection::connect(directory).await.unwrap();
    sqlx::raw_sql(
        "BEGIN; SELECT name FROM server_locks WHERE name = 'directory_events' FOR UPDATE",
    )
    .execute(&mut holder)
    .await
    .unwrap();
    let before: i64 = a.account_scalar(READ_GIVEN).await;
    let users: Vec<String> = (0..20).map(|n| format!("u{n}")).collect();
    let events: Vec<DirectoryEvent> = users
        .iter()
        .map(|user| DirectoryEvent::UserChanged { user: user.clone() })
        .collect();
    let state = a.state.clone();
    let pushing = tokio::spawn(async move {
        let mut tx = state.accounts.begin_accounts().await.unwrap();
        push_event(&state, &mut *tx, Some("nowhere"), &events)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!pushing.is_finished(), "the events did not wait");
    assert_eq!(a.account_scalar::<i64>(READ_GIVEN).await, before);
    sqlx::raw_sql("COMMIT").execute(&mut holder).await.unwrap();
    holder.close().await.unwrap();
    pushing.await.unwrap();
    let written: String = a
        .account_scalar(
            "SELECT string_agg(payload::json ->> 'user', ' ' ORDER BY id) \
             FROM directory_events WHERE region = 'nowhere'",
        )
        .await;
    assert_eq!(written, users.join(" "));
}

/// The events' lock waited for too long is 503 `busy`, not "another request changed it".
#[tokio::test]
async fn waiting_too_long_for_the_events_lock_is_busy() {
    if !on_postgres() {
        return;
    }
    let _slot = slot().await;
    let (a, _b) = two_regions_with(Arc::new(NoExtensions), |s| {
        s.open_registration = true;
        s.database_lock_timeout = 1.0;
    })
    .await;
    let (ada, _) = a.register("ada@example.com").await;
    let directory = &a.state.settings.directory_database_url;
    let mut holder = sqlx::PgConnection::connect(directory).await.unwrap();
    sqlx::raw_sql(
        "BEGIN; SELECT name FROM server_locks WHERE name = 'directory_events' FOR UPDATE",
    )
    .execute(&mut holder)
    .await
    .unwrap();
    let (status, body) = a.post("/api/auth/logout", Some(&ada), json!({})).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["detail"], oswx_server::error::BUSY, "{body}");
    sqlx::raw_sql("ROLLBACK")
        .execute(&mut holder)
        .await
        .unwrap();
    holder.close().await.unwrap();
}
