//! Online lists across nodes: a node publishes who is in the rooms it holds, and the document list
//! of every node shows them.

mod common;

use std::time::Duration;

use common::*;
use oswx_server::bus::{BusMsg, Envelope};
use oswx_server::hub::Online;
use oswx_server::store::Id;
use serde_json::{Value, json};

/// The document `doc` as the list of `server` shows it.
async fn listed(server: &TestServer, project: &str, token: &str, doc: &str) -> Value {
    let (status, body) = server
        .get(&format!("/api/projects/{project}/documents"), Some(token))
        .await;
    assert_eq!(status, 200, "{body}");
    body.as_array()
        .unwrap()
        .iter()
        .find(|d| d["id"] == doc)
        .expect("the document is listed")
        .clone()
}

/// The next `Online` message on `inbox` that `wanted` accepts, within `within`.
async fn next_online(
    inbox: &mut tokio::sync::broadcast::Receiver<Envelope>,
    within: Duration,
    wanted: impl Fn(&Id, &[Online], u32) -> bool,
) -> Option<(Id, Vec<Online>, u32)> {
    let deadline = tokio::time::Instant::now() + within;
    while let Ok(received) = tokio::time::timeout_at(deadline, inbox.recv()).await {
        if let BusMsg::Online { doc, people, count } = received.expect("the bus stays open").msg
            && wanted(&doc, &people, count)
        {
            return Some((doc, people, count));
        }
    }
    None
}

/// Waits until `server` lists `count` people online in `doc`; answers the listing then.
async fn wait_for_count(
    server: &TestServer,
    project: &str,
    token: &str,
    doc: &str,
    count: u64,
    within: Duration,
) -> Value {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let item = listed(server, project, token, doc).await;
        if item["online_count"] == count {
            return item;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "never {count} online in {doc}: {item}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn the_document_list_shows_who_is_online_on_any_node() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, _) = world
        .invite(&a, "bob@example.com", Some("Bob"), Some("editor"), "member")
        .await;
    let ada_live = Live::connect(&a, &doc, &world.admin).await;
    let bob_live = Live::connect(&a, &doc, &bob).await;

    let here = listed(&a, &world.project, &world.admin, &doc).await;
    let there = wait_for_count(
        &b,
        &world.project,
        &world.admin,
        &doc,
        2,
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(there["online"], here["online"]);
    assert_eq!(there["online"][0]["name"], "Ada");
    assert_eq!(there["online"][1]["name"], "Bob");

    ada_live.close().await;
    bob_live.close().await;
    let gone = wait_for_count(
        &b,
        &world.project,
        &world.admin,
        &doc,
        0,
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(gone["online"], json!([]));
}

#[tokio::test]
async fn online_lists_of_a_dead_node_disappear() {
    if !on_postgres() {
        return;
    }
    // (Both nodes run with this `dead_after`: the ghost must lapse within seconds.)
    let (a, b) = TestServer::start_cluster(|s| s.node_dead_after = 5.0).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let ghost = FakeNode::start(&b, "ghost", "http://ghost.example:8787").await;
    a.state
        .cluster
        .bus()
        .publish(Envelope {
            from: "ghost".into(),
            msg: BusMsg::Online {
                doc: doc.clone(),
                people: vec![Online {
                    name: "Ada".into(),
                    colour: "#aabbcc".into(),
                }],
                count: 1,
            },
        })
        .await
        .unwrap();
    let item = wait_for_count(
        &b,
        &world.project,
        &world.admin,
        &doc,
        1,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(item["online"][0]["name"], "Ada");

    // It stops beating: after `dead_after` (and a tick) it is not alive, and its list goes.
    ghost.stop_beating();
    wait_for_count(
        &b,
        &world.project,
        &world.admin,
        &doc,
        0,
        Duration::from_secs(7),
    )
    .await;
}

#[tokio::test]
async fn a_long_name_is_cut_on_the_bus() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let long = "é".repeat(200);
    let (eve, _) = world
        .invite(&a, "eve@example.com", Some(&long), Some("editor"), "member")
        .await;
    let mut inbox = a.state.cluster.bus().subscribe().soft;
    let _live = Live::connect(&a, &doc, &eve).await;
    // What is on the bus is cut already (and this is the positive control of
    // `one_server_publishes_nothing`: a clustered node does publish).
    let (_, people, count) =
        next_online(&mut inbox, Duration::from_secs(3), |_, p, _| !p.is_empty())
            .await
            .expect("the clustered node publishes");
    assert_eq!(count, 1);
    assert_eq!(people[0].name.chars().count(), 64, "{:?}", people[0].name);
    let item = wait_for_count(
        &b,
        &world.project,
        &world.admin,
        &doc,
        1,
        Duration::from_secs(3),
    )
    .await;
    let name = item["online"][0]["name"].as_str().unwrap();
    assert_eq!(name.chars().count(), 64, "{name}");
    assert!(long.starts_with(name));
}

#[tokio::test]
async fn one_server_publishes_nothing() {
    // (No cluster secret: nobody to tell.)
    let (server, world) = world().await;
    let doc = world.document(&server, None, None, None).await;
    let mut inbox = server.state.cluster.bus().subscribe().soft;
    let _live = Live::connect(&server, &doc, &world.admin).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while let Ok(received) = tokio::time::timeout_at(deadline, inbox.recv()).await {
        let envelope = received.expect("the bus stays open");
        assert!(
            !matches!(envelope.msg, BusMsg::Online { .. }),
            "{envelope:?}"
        );
    }
}

#[tokio::test]
async fn a_stopping_node_takes_its_lists_back() {
    let server = TestServer::start_with(clustered).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut inbox = server.state.cluster.bus().subscribe().soft;
    let _live = Live::connect(&server, &doc, &world.admin).await;
    next_online(&mut inbox, Duration::from_secs(3), |d, p, _| {
        d == &doc && !p.is_empty()
    })
    .await
    .expect("the list is published");
    server.state.shutdown().await;
    next_online(&mut inbox, Duration::from_secs(3), |d, p, c| {
        d == &doc && p.is_empty() && c == 0
    })
    .await
    .expect("the list is taken back as the node stops");
}
