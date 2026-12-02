//! Subassemblies: components that point at another assembly, pinned to a state of it. A state
//! never changes, so neither does its tree: a cycle is refused at the state chosen (an older state
//! of an assembly may well be inside another), and so is a tree too deep or too large to walk.
//! References, `used-in`, `reference.update` and deletion treat a subassembly as they treat a part.

mod common;

use std::collections::BTreeMap;

use common::*;
use oswx_core::wire::{RejectCode, ServerMsg};
use oswx_server::assemblies::{
    MAX_NESTING, MAX_WALK_STATES, nested_too_deeply, no_part, too_large_to_check, uses_this,
};
use oswx_server::store::Id;
use serde_json::{Value as Json, json};

// ------------------------------------------------------------------ helpers

/// Creates an assembly with `content` named `name` in `project`, by `token`.
async fn make(
    server: &TestServer,
    content: Json,
    name: &str,
    token: &str,
    project: &str,
) -> (u16, Json) {
    let (status, body) = server
        .post(
            &format!("/api/projects/{project}/documents"),
            Some(token),
            json!({"name": name, "kind": "assembly", "content": content}),
        )
        .await;
    (status.as_u16(), body)
}

/// [`make`] in the world's project by the admin; panics unless 201.
async fn make_ok(server: &TestServer, world: &World, content: Json, name: &str) -> Id {
    make_in(server, world, &world.project, content, name).await
}

/// [`make`] in `project` by the admin; panics unless 201.
async fn make_in(
    server: &TestServer,
    world: &World,
    project: &str,
    content: Json,
    name: &str,
) -> Id {
    let (status, body) = make(server, content, name, &world.admin, project).await;
    assert_eq!(status, 201, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

/// An assembly named `name` whose one component `c1` uses `document` at `seq`.
async fn on(server: &TestServer, world: &World, document: &str, seq: i64, name: &str) -> Id {
    make_ok(
        server,
        world,
        assembly(vec![component("c1", document, seq, None)], vec![]),
        name,
    )
    .await
}

/// `GET /references`, by component id (panics unless 200).
async fn refs(server: &TestServer, doc: &str, token: &str) -> BTreeMap<String, Json> {
    let (status, body) = server
        .get(&format!("/api/documents/{doc}/references"), Some(token))
        .await;
    assert_eq!(status, 200, "{body}");
    body.as_array()
        .unwrap()
        .iter()
        .map(|r| (r["component"].as_str().unwrap().to_owned(), r.clone()))
        .collect()
}

/// A project of the world's organisation, made by the admin.
async fn project(server: &TestServer, world: &World, name: &str) -> Id {
    let (status, body) = server
        .post(
            &format!("/api/orgs/{}/projects", world.org),
            Some(&world.admin),
            json!({"name": name}),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

/// A folder of the world's project, made by the admin.
async fn folder(server: &TestServer, world: &World, name: &str) -> Id {
    let (status, body) = server
        .post(
            &format!("/api/projects/{}/folders", world.project),
            Some(&world.admin),
            json!({"name": name}),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

async fn move_to(server: &TestServer, world: &World, doc: &str, folder: &str) {
    let (status, body) = server
        .patch(
            &format!("/api/documents/{doc}"),
            Some(&world.admin),
            json!({"folder_id": folder}),
        )
        .await;
    assert_eq!(status, 200, "{body}");
}

async fn delete(server: &TestServer, path: &str, token: &str) -> (u16, Json) {
    let (status, body) = server.delete(path, Some(token)).await;
    (status.as_u16(), body)
}

async fn version(server: &TestServer, doc: &str, token: &str, name: &str) {
    let (status, body) = server
        .post(
            &format!("/api/documents/{doc}/versions"),
            Some(token),
            json!({"name": name}),
        )
        .await;
    assert_eq!(status, 201, "{body}");
}

async fn bob(server: &TestServer, world: &World, role: &str) -> (Token, Id) {
    world
        .invite(server, "bob@example.com", Some("Bob"), Some(role), "member")
        .await
}

fn rejected_message(outcome: &Outcome) -> &str {
    match outcome {
        Outcome::Rejected { message, .. } => message,
        other => panic!("expected a rejection, got {other:?}"),
    }
}

/// Asserts `outcome` is `invalid` with `message`.
#[track_caller]
fn refused(outcome: &Outcome, message: &str) {
    assert_eq!(outcome.code(), RejectCode::Invalid, "{outcome:?}");
    assert_eq!(rejected_message(outcome), message);
}

/// Inserts a new component of `live`'s client pointing at `document@seq`; answers its id and the
/// outcome.
async fn choose(live: &mut Live, document: &str, seq: i64) -> (std::sync::Arc<str>, Outcome) {
    let id = live.new_id();
    let outcome = live
        .change(
            vec![add_component(component(&id, document, seq, None))],
            vec![],
            vec![],
        )
        .await;
    (id, outcome)
}

/// `L1` (an assembly holding a part) ... `Ln`, each `Li` holding `L(i-1)@0`: `n` levels. Answers
/// their ids, `L1` first.
async fn levels(server: &TestServer, world: &World, n: usize) -> Vec<Id> {
    let leaf = world.document(server, None, Some("Leaf"), None).await;
    let mut out = vec![on(server, world, &leaf, 0, "L1").await];
    for i in 2..=n {
        let below = out.last().unwrap().clone();
        out.push(on(server, world, &below, 0, &format!("L{i}")).await);
    }
    out
}

/// A document id that no real document has: `tag` then `n`, 32 hex digits.
fn sid(tag: u8, n: usize) -> String {
    format!("{tag:02x}{n:030x}")
}

/// Rows of `documents` written directly: assemblies `(id, head_seq)` in the world's project.
async fn sql_assemblies(server: &TestServer, world: &World, docs: &[(&str, i64)]) {
    let rows: Vec<String> = docs
        .iter()
        .map(|(id, head)| {
            format!(
                "('{id}', '{}', 'A{id}', 'assembly', {head}, '{}', 0, 0)",
                world.project, world.admin_id
            )
        })
        .collect();
    server
        .sql(&format!(
            "INSERT INTO documents (id, project_id, name, kind, head_seq, created_by, created_at, \
             updated_at) VALUES {}",
            rows.join(", ")
        ))
        .await;
}

/// Rows of `assembly_ref_history` written directly: `(assembly, component, document, seq)`,
/// each valid from the assembly's state 0 on.
async fn sql_history(server: &TestServer, rows: &[(String, String, String, i64)]) {
    for chunk in rows.chunks(500) {
        let values: Vec<String> = chunk
            .iter()
            .map(|(a, c, d, s)| format!("('{a}', '{c}', '{d}', {s}, 0, NULL)"))
            .collect();
        server
            .sql(&format!(
                "INSERT INTO assembly_ref_history (assembly_id, component_id, document_id, \
                 document_seq, from_seq, to_seq) VALUES {}",
                values.join(", ")
            ))
            .await;
    }
}

fn h(assembly: &str, component: &str, document: &str, seq: i64) -> (String, String, String, i64) {
    (
        assembly.to_owned(),
        component.to_owned(),
        document.to_owned(),
        seq,
    )
}

/// Waits until `n` changes of the room of `doc` wait for the journal.
async fn until_tentative(server: &TestServer, doc: &str, n: usize) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while server.room_status(doc).await.tentative < n {
        assert!(tokio::time::Instant::now() < deadline, "never decided");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

// ------------------------------------------------------------------ friendly

#[tokio::test]
async fn an_assembly_can_use_another_at_a_state() {
    let (server, world) = world().await;
    let part = world.document(&server, None, Some("Bolt"), None).await;
    let other = world.document(&server, None, Some("Nut"), None).await;
    let sub = on(&server, &world, &part, 0, "Sub").await;
    let top = make_ok(
        &server,
        &world,
        assembly(
            vec![
                component("c1", &sub, 0, None),
                component("c2", &other, 0, None),
            ],
            vec![],
        ),
        "Top",
    )
    .await;
    history_matches(&server, &top).await;
    let mut a = Live::connect(&server, &top, &world.admin).await;
    assert_eq!(
        a.change(vec![repin("c2", &sub, 0)], vec![], vec![])
            .await
            .seq(),
        1
    );
    let (_, outcome) = choose(&mut a, &sub, 0).await;
    assert_eq!(outcome.seq(), 2);
    history_matches(&server, &top).await;
    let got = refs(&server, &top, &world.admin).await;
    assert_eq!(got.len(), 3);
    assert!(got.values().all(|r| r["document"]["id"] == json!(sub)));
}

#[tokio::test]
async fn references_say_what_kind_each_document_is() {
    let (server, world) = world().await;
    let (bob, _) = bob(&server, &world, "viewer").await;
    let part = world.document(&server, None, Some("Bolt"), None).await;
    let sub = on(&server, &world, &part, 0, "Sub").await;
    let secret = project(&server, &world, "Secret").await;
    let hidden = make_in(
        &server,
        &world,
        &secret,
        assembly(vec![component("c1", &part, 0, None)], vec![]),
        "HiddenSub",
    )
    .await;
    let top = make_ok(
        &server,
        &world,
        assembly(
            vec![
                component("c1", &part, 0, None),
                component("c2", &sub, 0, None),
                component("c3", &hidden, 0, None),
            ],
            vec![],
        ),
        "Top",
    )
    .await;
    let got = refs(&server, &top, &world.admin).await;
    assert_eq!(got["c1"]["document"]["kind"], "part");
    assert_eq!(got["c2"]["document"]["kind"], "assembly");
    assert_eq!(got["c2"]["newer_edits"], false);
    assert_eq!(got["c2"]["update_available"], false);
    // The subassembly is edited and given a named version: told as for a part.
    let mut s = Live::connect(&server, &sub, &world.admin).await;
    assert_eq!(
        s.change(vec![move_component("c1", 2.0)], vec![], vec![])
            .await
            .seq(),
        1
    );
    version(&server, &sub, &world.admin, "Rev B").await;
    let got = refs(&server, &top, &world.admin).await;
    assert_eq!(
        got["c2"]["document"],
        json!({"id": sub, "name": "Sub", "project_id": world.project, "kind": "assembly",
               "accessible": true, "deleted": false})
    );
    assert_eq!(got["c2"]["newer_edits"], true);
    assert_eq!(got["c2"]["update_available"], true);
    assert_eq!(got["c2"]["head_seq"], 1);
    assert_eq!(got["c2"]["changes_since_pinned"], 1);
    assert_eq!(got["c2"]["latest_version"]["name"], "Rev B");
    assert_eq!(got["c2"]["latest_version"]["seq"], 1);
    // A viewer who cannot open a subassembly learns nothing the assembly does not say.
    let seen = refs(&server, &top, &bob).await;
    assert_eq!(seen["c2"]["document"]["kind"], "assembly");
    assert_eq!(
        seen["c3"],
        json!({"component": "c3", "document": {"id": hidden, "accessible": false},
               "pinned": {"seq": 0}})
    );
    assert!(!seen["c3"].to_string().contains("HiddenSub"));
}

#[tokio::test]
async fn used_in_lists_the_assemblies_that_use_a_subassembly() {
    let (server, world) = world().await;
    let (bob, _) = bob(&server, &world, "viewer").await;
    let part = world.document(&server, None, Some("Bolt"), None).await;
    let s0 = on(&server, &world, &part, 0, "S0").await;
    let s = on(&server, &world, &s0, 0, "S").await;
    let _top = on(&server, &world, &s, 0, "A").await;
    let secret = project(&server, &world, "Secret").await;
    let hidden = make_in(
        &server,
        &world,
        &secret,
        assembly(vec![component("k1", &s0, 0, None)], vec![]),
        "Hidden",
    )
    .await;
    let used = |doc: String, token: String| {
        let server = &server;
        async move {
            server
                .get(&format!("/api/documents/{doc}/used-in"), Some(&token))
                .await
        }
    };
    // Direct users only: S, not the A above it.
    let (status, body) = used(s0.clone(), world.admin.clone()).await;
    assert_eq!(status, 200);
    let names: Vec<&str> = body
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u["document"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["Hidden", "S"]);
    let (_, body) = used(s0.clone(), bob.clone()).await;
    assert_eq!(
        body,
        json!([{"document": {"id": s, "name": "S", "project_id": world.project},
                "components": [{"component": "c1", "seq": 0}]}])
    );
    let (status, _) = used(hidden, bob).await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn a_named_version_of_a_subassembly_reaches_the_assemblies_above_it() {
    let (server, world) = world().await;
    let part = world.document(&server, None, Some("Bolt"), None).await;
    let sub = on(&server, &world, &part, 0, "Sub").await;
    let top = on(&server, &world, &sub, 0, "Top").await;
    let mut a = Live::connect(&server, &top, &world.admin).await;
    let mut s = Live::connect(&server, &sub, &world.admin).await;
    assert_eq!(
        s.change(vec![move_component("c1", 2.0)], vec![], vec![])
            .await
            .seq(),
        1
    );
    version(&server, &sub, &world.admin, "Rev B").await;
    let ev = loop {
        match a.recv().await {
            m @ ServerMsg::ReferenceUpdate { .. } => break m,
            _ => continue,
        }
    };
    assert_eq!(
        ev,
        ServerMsg::ReferenceUpdate {
            document: sub.clone(),
            components: vec!["c1".into()],
        }
    );
}

#[tokio::test]
async fn sixteen_levels_are_allowed() {
    let (server, world) = world().await;
    let chain = levels(&server, &world, MAX_NESTING).await;
    assert_eq!(chain.len(), 16);
    let x = make_ok(&server, &world, assembly(vec![], vec![]), "X").await;
    let mut a = Live::connect(&server, &x, &world.admin).await;
    // X on L15 is sixteen levels, as L16 on L15 is.
    let (_, outcome) = choose(&mut a, &chain[14], 0).await;
    assert_eq!(outcome.seq(), 1);
    history_matches(&server, &x).await;
}

#[tokio::test]
async fn an_undo_and_a_revert_bring_back_a_subassembly_without_a_walk() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let part = world.document(&server, None, Some("Bolt"), None).await;
    let sub = on(&server, &world, &part, 0, "Sub").await;
    let walks = flaky.nested_reads();
    let top = make_ok(
        &server,
        &world,
        assembly(
            vec![
                component("c1", &part, 0, None),
                component("c2", &sub, 0, None),
            ],
            vec![],
        ),
        "Top",
    )
    .await;
    assert!(flaky.nested_reads() > walks, "choosing it walks");
    let mut a = Live::connect(&server, &top, &world.admin).await;
    let walks = flaky.nested_reads();
    let removal = a.make_change(a.seq, vec![remove(&["components"], "c2")]);
    a.send_change(&removal).await;
    assert_eq!(a.outcome(&removal.change_id).await.seq(), 1);
    let back = vec![add_component(component("c2", &sub, 0, None))];
    assert_eq!(a.undo(&removal.change_id, back).await.seq(), 2);
    let removal = a.make_change(a.seq, vec![remove(&["components"], "c2")]);
    a.send_change(&removal).await;
    let removed = a.outcome(&removal.change_id).await.seq();
    assert!(a.revert(removed).await.ok);
    assert_eq!(flaky.nested_reads(), walks, "no walk for either");
    history_matches(&server, &top).await;
    assert_eq!(refs(&server, &top, &world.admin).await.len(), 2);
}

#[tokio::test]
async fn a_walk_reads_the_store_a_bounded_number_of_times() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let chain = levels(&server, &world, MAX_NESTING - 1).await;
    let x = make_ok(&server, &world, assembly(vec![], vec![]), "X").await;
    let mut a = Live::connect(&server, &x, &world.admin).await;
    let before = flaky.store_calls();
    let (_, outcome) = choose(&mut a, &chain[14], 0).await;
    let calls = flaky.store_calls() - before;
    assert_eq!(outcome.seq(), 1);
    assert!(calls <= 20, "{calls} store calls for a walk of 15 levels");
}

// ------------------------------------------------------------------ hostile

#[tokio::test]
async fn choosing_the_assembly_itself_is_refused() {
    let (server, world) = world().await;
    let x = make_ok(&server, &world, assembly(vec![], vec![]), "X").await;
    let mut a = Live::connect(&server, &x, &world.admin).await;
    let (id, outcome) = choose(&mut a, &x, 0).await;
    refused(&outcome, &uses_this(&id));
    history_matches(&server, &x).await;
}

#[tokio::test]
async fn a_cycle_at_the_new_state_is_refused_and_through_an_older_state_allowed() {
    let (server, world) = world().await;
    let a_id = make_ok(&server, &world, assembly(vec![], vec![]), "A").await;
    let b_id = make_ok(&server, &world, assembly(vec![], vec![]), "B").await;
    let mut a = Live::connect(&server, &a_id, &world.admin).await;
    let mut b = Live::connect(&server, &b_id, &world.admin).await;
    let (in_a, outcome) = choose(&mut a, &b_id, 0).await;
    assert_eq!(outcome.seq(), 1);
    // A@1 holds B: B cannot hold A@1 ...
    let (id, outcome) = choose(&mut b, &a_id, 1).await;
    refused(&outcome, &uses_this(&id));
    // ... but A@0, from before A took B, is another state, which holds nothing.
    let (_, outcome) = choose(&mut b, &a_id, 0).await;
    assert_eq!(outcome.seq(), 1);
    // And now A cannot move on to B@1, which holds A@0.
    refused(
        &a.change(vec![repin(&in_a, &b_id, 1)], vec![], vec![]).await,
        &uses_this(&in_a),
    );
    history_matches(&server, &a_id).await;
    history_matches(&server, &b_id).await;
}

#[tokio::test]
async fn a_three_level_cycle_is_refused() {
    let (server, world) = world().await;
    let a_id = make_ok(&server, &world, assembly(vec![], vec![]), "A").await;
    let b_id = make_ok(&server, &world, assembly(vec![], vec![]), "B").await;
    let c_id = make_ok(&server, &world, assembly(vec![], vec![]), "C").await;
    let mut b = Live::connect(&server, &b_id, &world.admin).await;
    assert_eq!(choose(&mut b, &c_id, 0).await.1.seq(), 1);
    let mut a = Live::connect(&server, &a_id, &world.admin).await;
    assert_eq!(choose(&mut a, &b_id, 1).await.1.seq(), 1);
    let mut c = Live::connect(&server, &c_id, &world.admin).await;
    let (id, outcome) = choose(&mut c, &a_id, 1).await;
    refused(&outcome, &uses_this(&id));
}

/// What holds the two changes back so that neither sees the other.
#[derive(Debug, Clone, Copy)]
enum Hold {
    /// Both checks read before either commits.
    Checks,
    /// Both records reach the journal in one batch.
    Journal,
}

/// A takes `B@0` and B takes `A@0` at once (B's first when `b_first`): both go in (neither state
/// holds anything), then neither can move on to the other's newest state.
async fn race(server: &TestServer, flaky: &FlakyStore, world: &World, hold: Hold, b_first: bool) {
    let tag = format!("{hold:?}{b_first}");
    let a_id = make_ok(server, world, assembly(vec![], vec![]), &format!("A{tag}")).await;
    let b_id = make_ok(server, world, assembly(vec![], vec![]), &format!("B{tag}")).await;
    let mut a = Live::connect(server, &a_id, &world.admin).await;
    let mut b = Live::connect(server, &b_id, &world.admin).await;
    let (in_a, in_b) = (a.new_id(), b.new_id());
    let take_b = a.make_change(0, vec![add_component(component(&in_a, &b_id, 0, None))]);
    let take_a = b.make_change(0, vec![add_component(component(&in_b, &a_id, 0, None))]);
    let mut blocker = None;
    match hold {
        Hold::Checks => flaky.parts_gate.shut(),
        Hold::Journal => {
            // A change of another document holds the journal at its commit: what comes next
            // waits in its queue, and goes in the next batch together.
            let part = world
                .document(server, None, Some(&format!("P{tag}")), None)
                .await;
            let mut p = Live::connect(server, &part, &world.admin).await;
            flaky.commit_gate.shut();
            let change = p.make_change(0, vec![set_depth(5)]);
            p.send_change(&change).await;
            flaky.commit_gate.until_waiting(1).await;
            blocker = Some((p, change));
        }
    }
    let sends: [(&mut Live, &oswx_core::Change, &str); 2] = if b_first {
        [(&mut b, &take_a, &b_id), (&mut a, &take_b, &a_id)]
    } else {
        [(&mut a, &take_b, &a_id), (&mut b, &take_a, &b_id)]
    };
    for (n, (live, change, doc)) in sends.into_iter().enumerate() {
        live.send_change(change).await;
        match hold {
            Hold::Checks => flaky.parts_gate.until_waiting(n + 1).await,
            Hold::Journal => until_tentative(server, doc, 1).await,
        }
    }
    match hold {
        Hold::Checks => flaky.parts_gate.open(),
        Hold::Journal => flaky.commit_gate.open(),
    }
    if let Some((mut p, change)) = blocker {
        assert_eq!(p.outcome(&change.change_id).await.seq(), 1);
    }
    assert_eq!(a.outcome(&take_b.change_id).await.seq(), 1, "{tag}");
    assert_eq!(b.outcome(&take_a.change_id).await.seq(), 1, "{tag}");
    refused(
        &a.change(vec![repin(&in_a, &b_id, 1)], vec![], vec![]).await,
        &uses_this(&in_a),
    );
    refused(
        &b.change(vec![repin(&in_b, &a_id, 1)], vec![], vec![]).await,
        &uses_this(&in_b),
    );
    history_matches(server, &a_id).await;
    history_matches(server, &b_id).await;
}

#[tokio::test]
async fn concurrent_cycles_in_two_rooms_cannot_close() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    for hold in [Hold::Checks, Hold::Journal] {
        for b_first in [false, true] {
            race(&server, &flaky, &world, hold, b_first).await;
        }
    }
}

#[tokio::test]
async fn seventeen_levels_are_refused() {
    let (server, world) = world().await;
    let chain = levels(&server, &world, MAX_NESTING).await;
    let (status, body) = make(
        &server,
        assembly(vec![component("c1", &chain[15], 0, None)], vec![]),
        "L17",
        &world.admin,
        &world.project,
    )
    .await;
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["detail"], nested_too_deeply("c1"));
    let x = make_ok(&server, &world, assembly(vec![], vec![]), "X").await;
    let mut a = Live::connect(&server, &x, &world.admin).await;
    let (id, outcome) = choose(&mut a, &chain[15], 0).await;
    refused(&outcome, &nested_too_deeply(&id));
    history_matches(&server, &x).await;
}

#[tokio::test]
async fn the_long_way_round_is_refused() {
    let (server, world) = world().await;
    // Y@0 holds D@0 directly (level 2) and through C1 ... C14 (level 16); Y2@0 the same through
    // C2 ... C14 (level 15).
    let (y, y2, d) = (sid(0xa1, 0), sid(0xa2, 0), sid(0xd0, 0));
    let c: Vec<String> = (0..=14).map(|i| sid(0xc0, i)).collect();
    let mut docs: Vec<(&str, i64)> = vec![(&y, 0), (&y2, 0), (&d, 0)];
    docs.extend(c[1..].iter().map(|id| (id.as_str(), 0)));
    sql_assemblies(&server, &world, &docs).await;
    let mut rows = vec![
        h(&y, "k1", &d, 0),
        h(&y, "k2", &c[1], 0),
        h(&y2, "k1", &d, 0),
        h(&y2, "k2", &c[2], 0),
        h(&c[14], "k1", &d, 0),
    ];
    rows.extend((1..14).map(|i| h(&c[i], "k1", &c[i + 1], 0)));
    sql_history(&server, &rows).await;
    let x = make_ok(&server, &world, assembly(vec![], vec![]), "X").await;
    let mut a = Live::connect(&server, &x, &world.admin).await;
    let (id, outcome) = choose(&mut a, &y, 0).await;
    refused(&outcome, &nested_too_deeply(&id));
    let (_, outcome) = choose(&mut a, &y2, 0).await;
    assert_eq!(outcome.seq(), 1);
}

#[tokio::test]
async fn a_walk_past_4096_states_is_refused() {
    let (server, world) = world().await;
    let (y, z) = (sid(0xa1, 0), sid(0xb1, 0));
    sql_assemblies(&server, &world, &[(&y, 0), (&z, 5000)]).await;
    // Y@0 and Z@0 ... Z@4095: 4,097 states.
    let rows: Vec<_> = (0..MAX_WALK_STATES)
        .map(|s| h(&y, &format!("k{s:04}"), &z, i64::try_from(s).unwrap()))
        .collect();
    sql_history(&server, &rows).await;
    let x = make_ok(&server, &world, assembly(vec![], vec![]), "X").await;
    let mut a = Live::connect(&server, &x, &world.admin).await;
    let (id, outcome) = choose(&mut a, &y, 0).await;
    refused(&outcome, &too_large_to_check(&id));
    let (status, body) = make(
        &server,
        assembly(vec![component("c1", &y, 0, None)], vec![]),
        "Big",
        &world.admin,
        &world.project,
    )
    .await;
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["detail"], too_large_to_check("c1"));
}

#[tokio::test]
async fn every_subassembly_one_cannot_use_says_the_same() {
    let (server, world) = world().await;
    let (bob, _) = bob(&server, &world, "editor").await;
    let part = world.document(&server, None, Some("Bolt"), None).await;
    let usable = on(&server, &world, &part, 0, "Usable").await;
    let secret = project(&server, &world, "Secret").await;
    let unseen = make_in(&server, &world, &secret, assembly(vec![], vec![]), "Unseen").await;
    let gone = on(&server, &world, &part, 0, "Gone").await;
    let (status, _) = delete(&server, &format!("/api/documents/{gone}"), &world.admin).await;
    assert_eq!(status, 204);
    let (_, other_org) = server
        .post("/api/orgs", Some(&world.admin), json!({"name": "Other"}))
        .await;
    let (_, other_project) = server
        .post(
            &format!("/api/orgs/{}/projects", other_org["id"].as_str().unwrap()),
            Some(&world.admin),
            json!({"name": "X"}),
        )
        .await;
    let foreign = make_in(
        &server,
        &world,
        other_project["id"].as_str().unwrap(),
        assembly(vec![], vec![]),
        "Foreign",
    )
    .await;
    let asm = make_ok(&server, &world, assembly(vec![], vec![]), "Rover").await;
    let mut b = Live::connect(&server, &asm, &bob).await;
    let cases = [
        (foreign.as_str(), 0),
        (unseen.as_str(), 0),
        (gone.as_str(), 0),
        (usable.as_str(), 1),
    ];
    for (doc, seq) in cases {
        let id = b.new_id();
        let outcome = b
            .change_on(0, vec![add_component(component(&id, doc, seq, None))])
            .await;
        refused(&outcome, &no_part(&id));
        let (status, body) = make(
            &server,
            assembly(vec![component("c1", doc, seq, None)], vec![]),
            "Bad",
            &bob,
            &world.project,
        )
        .await;
        assert_eq!(status, 422, "{doc}@{seq}: {body}");
        assert_eq!(body["detail"], no_part("c1"), "{doc}@{seq}");
    }
    let (_, outcome) = choose(&mut b, &usable, 0).await;
    assert_eq!(outcome.seq(), 1);
    history_matches(&server, &asm).await;
}

#[tokio::test]
async fn a_subassembly_deleted_after_the_check_refuses_the_change() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let (bob, _) = bob(&server, &world, "editor").await;
    let part = world.document(&server, None, Some("Keep"), None).await;
    let doomed = on(&server, &world, &part, 0, "Doomed").await;
    let asm = on(&server, &world, &part, 0, "Rover").await;
    let mut a = Live::connect(&server, &asm, &world.admin).await;
    let mut b = Live::connect(&server, &asm, &bob).await;
    // Ada's change is checked; the answer waits while the subassembly is deleted.
    flaky.parts_gate.shut();
    let id = a.new_id();
    let change = a.make_change(0, vec![add_component(component(&id, &doomed, 0, None))]);
    a.send_change(&change).await;
    flaky.parts_gate.until_waiting(1).await;
    let (status, _) = delete(&server, &format!("/api/documents/{doomed}"), &world.admin).await;
    assert_eq!(status, 204, "nothing used it yet");
    // Her record reaches the journal, which holds it; Bob's change is decided after it.
    flaky.commit_gate.shut();
    flaky.parts_gate.open();
    flaky.commit_gate.until_waiting(1).await;
    let move_c1 = b.make_change(0, vec![move_component("c1", 4.0)]);
    b.send_change(&move_c1).await;
    until_tentative(&server, &asm, 2).await;
    flaky.commit_gate.open();
    refused(&a.outcome(&change.change_id).await, &no_part(&id));
    // Bob's is judged again without it, and goes in.
    assert_eq!(b.outcome(&move_c1.change_id).await.seq(), 1);
    history_matches(&server, &asm).await;
    assert_eq!(
        history(&server, &asm).await,
        vec![("c1".to_owned(), part.clone(), 0, 0, None)]
    );
}

#[tokio::test]
async fn a_used_subassembly_cannot_be_deleted() {
    let (server, world) = world().await;
    let part = world.document(&server, None, Some("Bolt"), None).await;
    let sub = on(&server, &world, &part, 0, "Sub").await;
    let top = on(&server, &world, &sub, 0, "Top").await;
    let (status, body) = delete(&server, &format!("/api/documents/{sub}"), &world.admin).await;
    assert_eq!(status, 409);
    assert_eq!(
        body["detail"],
        json!({"message": "assemblies use this part or subassembly; remove it from them first",
               "assemblies": [{"id": top, "name": "Top"}],
               "in_projects_you_cannot_open": false})
    );
    // A folder holding only the subassembly is not deleted with its contents ...
    let holder = folder(&server, &world, "Subs").await;
    move_to(&server, &world, &sub, &holder).await;
    let (status, body) = delete(
        &server,
        &format!("/api/folders/{holder}?contents=delete"),
        &world.admin,
    )
    .await;
    assert_eq!(status, 409);
    assert_eq!(
        body["detail"],
        json!({"message":
                   "assemblies use parts or subassemblies in this folder; remove them from them first",
               "assemblies": [{"id": top, "name": "Top"}],
               "in_projects_you_cannot_open": false})
    );
    // ... but one holding its user too is: the user goes with it.
    move_to(&server, &world, &top, &holder).await;
    let (status, body) = delete(
        &server,
        &format!("/api/folders/{holder}?contents=delete"),
        &world.admin,
    )
    .await;
    assert_eq!(status, 204, "{body}");
    // A project whose subassembly an assembly of another project uses.
    let library = project(&server, &world, "Library").await;
    let shared = make_in(
        &server,
        &world,
        &library,
        assembly(vec![component("c1", &part, 0, None)], vec![]),
        "Shared",
    )
    .await;
    let user = on(&server, &world, &shared, 0, "User").await;
    let (status, body) = delete(&server, &format!("/api/projects/{library}"), &world.admin).await;
    assert_eq!(status, 409);
    assert_eq!(
        body["detail"],
        json!({"message": "assemblies in other projects use parts or subassemblies of this project",
               "assemblies": [{"id": user, "name": "User"}],
               "in_projects_you_cannot_open": false})
    );
}

#[tokio::test]
async fn a_purged_subassembly_is_walked_until_purged() {
    let (server, world) = world().await;
    let x = make_ok(&server, &world, assembly(vec![], vec![]), "X").await;
    // S (in another project) holds X@0; A held S@0, and no longer does.
    let library = project(&server, &world, "Library").await;
    let sub = make_in(
        &server,
        &world,
        &library,
        assembly(vec![component("c1", &x, 0, None)], vec![]),
        "Sub",
    )
    .await;
    let a_id = on(&server, &world, &sub, 0, "A").await;
    let mut a = Live::connect(&server, &a_id, &world.admin).await;
    assert_eq!(
        a.change(vec![remove(&["components"], "c1")], vec![], vec![])
            .await
            .seq(),
        1
    );
    let (status, _) = delete(&server, &format!("/api/documents/{sub}"), &world.admin).await;
    assert_eq!(status, 204);
    // A@0 still holds the deleted S@0, which holds X@0.
    let mut live_x = Live::connect(&server, &x, &world.admin).await;
    let (id, outcome) = choose(&mut live_x, &a_id, 0).await;
    refused(&outcome, &uses_this(&id));
    // Once its project is purged, its rows are gone, and nothing is left to hold X.
    let (status, _) = delete(&server, &format!("/api/projects/{library}"), &world.admin).await;
    assert_eq!(status, 204);
    server.purged().await;
    assert_eq!(history(&server, &sub).await, vec![]);
    let (_, outcome) = choose(&mut live_x, &a_id, 0).await;
    assert_eq!(outcome.seq(), 1);
}
