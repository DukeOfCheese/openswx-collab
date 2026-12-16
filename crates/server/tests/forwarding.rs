//! A restore on a node that does not hold the document is forwarded to the holder (the REST half
//! of several machines). Most tests need two nodes on one PostgreSQL database and return at once on
//! SQLite; the no-secret one runs on both.
//!
//! The header names are written as literals: `client_addr` is not public.

mod common;

use std::time::{Duration, Instant};

use common::*;
use oswx_core::wire::ChangeEvent;
use serde_json::{Value as Json, json};

const BUSY: &str = "the server is busy; try again";

/// `POST /restore` on `server` with `token`.
async fn restore(server: &TestServer, doc: &str, token: &str, body: Json) -> (u16, Json) {
    let (status, body) = server
        .post(&format!("/api/documents/{doc}/restore"), Some(token), body)
        .await;
    (status.as_u16(), body)
}

/// A document on `a`, opened there by a client who made `changes` changes (depth 21, 22, ...).
async fn held_by_a(a: &TestServer, world: &World, changes: u64) -> (String, Live) {
    let doc = world.document(a, None, None, None).await;
    let mut live = Live::connect(a, &doc, &world.admin).await;
    for n in 0..changes {
        let outcome = live
            .change(vec![set_depth(21 + n as i64)], vec![], vec![])
            .await;
        assert_eq!(outcome.seq(), n + 1);
    }
    (doc, live)
}

async fn head_seq(server: &TestServer, doc: &str) -> i64 {
    let doc = server.state.store.document_by_id(doc).await.unwrap();
    doc.unwrap().head_seq
}

#[tokio::test]
async fn a_restore_on_the_other_node_is_forwarded_to_the_holder() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let (doc, mut live) = held_by_a(&a, &world, 2).await;

    let (status, body) = restore(&b, &doc, &world.admin, json!({"seq": 1})).await;
    assert_eq!((status, body), (200, json!({"seq": 3})));

    // The client on `a` got the restore's change.
    loop {
        let ev: ChangeEvent = live.expect().await;
        if ev.seq == 3 {
            assert_eq!(&*ev.command, "restore to 1");
            break;
        }
    }
    assert!(b.state.hub.loaded(&doc).is_none(), "b opened no room");
    assert_eq!(head_seq(&a, &doc).await, 3);
}

#[tokio::test]
async fn a_forwarded_restore_passes_the_holders_refusal_back() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let (doc, _live) = held_by_a(&a, &world, 2).await;

    // Someone else holds a lock on the part: the restore is refused, by the holder.
    let (bob, _) = world.editor(&a, "bob@example.com").await;
    let mut other = Live::connect(&a, &doc, &bob).await;
    assert_eq!(other.lock(&[&["features", "f1"]]).await.granted.len(), 1);

    let (on_a_status, on_a) = restore(&a, &doc, &world.admin, json!({"seq": 1})).await;
    assert_eq!(on_a_status, 409, "{on_a}");
    assert_eq!(on_a["detail"]["code"], json!("locked"));
    let (status, body) = restore(&b, &doc, &world.admin, json!({"seq": 1})).await;
    assert_eq!((status, &body), (409, &on_a));

    // A state that never was: the holder's 404, word for word.
    let (on_a_status, on_a) = restore(&a, &doc, &world.admin, json!({"seq": 99})).await;
    assert_eq!(on_a_status, 404, "{on_a}");
    let (status, body) = restore(&b, &doc, &world.admin, json!({"seq": 99})).await;
    assert_eq!((status, &body), (404, &on_a));

    // No seq and no version: b refuses it itself (422), before any forward.
    let (status, _) = restore(&b, &doc, &world.admin, json!({})).await;
    assert_eq!(status, 422);

    // A viewer's restore is refused by b itself too.
    let (vi, _) = world
        .invite(&b, "vi@example.com", Some("Vi"), Some("viewer"), "member")
        .await;
    assert_eq!(restore(&b, &doc, &vi, json!({"seq": 1})).await.0, 403);
}

#[tokio::test]
async fn a_forwarded_request_is_not_forwarded_again() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let (doc, _live) = held_by_a(&a, &world, 2).await;

    let response = reqwest::Client::new()
        .post(b.url(&format!("/api/documents/{doc}/restore")))
        .bearer_auth(&world.admin)
        .header("x-oswx-cluster", TEST_CLUSTER_SECRET)
        .header("x-oswx-client-address", "203.0.113.9")
        .json(&json!({"seq": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 503);
    let body: Json = response.json().await.unwrap();
    assert_eq!(body, json!({"detail": BUSY}));
    assert_eq!(head_seq(&a, &doc).await, 2, "a saw no restore");
}

#[tokio::test]
async fn a_wrong_secret_is_the_clients_own_header() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let (doc, _live) = held_by_a(&a, &world, 2).await;

    let wrong = "x".repeat(32);
    assert_ne!(wrong, TEST_CLUSTER_SECRET);
    let response = reqwest::Client::new()
        .post(b.url(&format!("/api/documents/{doc}/restore")))
        .bearer_auth(&world.admin)
        .header("x-oswx-cluster", &wrong)
        .header("x-oswx-client-address", "203.0.113.9")
        .json(&json!({"seq": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(
        response.json::<Json>().await.unwrap(),
        json!({"seq": 3}),
        "forwarded as any client's"
    );
}

#[tokio::test]
async fn a_stranger_gets_404_not_a_forward() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let (doc, _live) = held_by_a(&a, &world, 1).await;
    let (out, _) = world
        .invite(&b, "out@example.com", None, None, "member")
        .await;

    let (status, _) = restore(&b, &doc, &out, json!({"seq": 0})).await;
    assert_eq!(status, 404);
    assert_eq!(head_seq(&a, &doc).await, 1);
}

#[tokio::test]
async fn an_unreachable_holder_is_busy() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|s| s.request_timeout = 5.0).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let holder = FakeNode::start(&b, "dead-end", "http://127.0.0.1:1").await;
    holder.hold(&doc).await;

    let started = Instant::now();
    let (status, body) = restore(&b, &doc, &world.admin, json!({"seq": 0})).await;
    assert_eq!((status, body), (503, json!({"detail": BUSY})));
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn a_holder_that_never_answers_is_busy_before_the_request_times_out() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|s| s.request_timeout = 5.0).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    // A black hole: accepts, reads nothing, answers nothing.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let hole = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    let holder = FakeNode::start(&b, "black-hole", &address).await;
    holder.hold(&doc).await;

    let started = Instant::now();
    let (status, body) = restore(&b, &doc, &world.admin, json!({"seq": 0})).await;
    // The forward gives up before the route's own limit: the body is busy, not request_timeout.
    assert_eq!((status, body), (503, json!({"detail": BUSY})));
    assert!(started.elapsed() < Duration::from_secs(5));
    hole.abort();
}

#[tokio::test]
async fn without_a_cluster_secret_nothing_is_forwarded() {
    // (SQLite as well: a stale or fake row must not make a server without a secret send a request.)
    let server = TestServer::start().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let holder = FakeNode::start(&server, "fake-holder", &address).await;
    holder.hold(&doc).await;

    let started = Instant::now();
    let (status, body) = restore(&server, &doc, &world.admin, json!({"seq": 0})).await;
    assert_eq!((status, body), (503, json!({"detail": BUSY})));
    assert!(started.elapsed() < Duration::from_secs(2));
    let connected = tokio::time::timeout(Duration::from_millis(300), listener.accept()).await;
    assert!(connected.is_err(), "nobody connected to the holder");
}

#[tokio::test]
async fn content_is_read_from_the_store_on_the_other_node() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let mut live = Live::connect(&a, &doc, &world.admin).await;
    for n in 0..5i64 {
        let seq = live
            .change(vec![set_depth(30 + n)], vec![], vec![])
            .await
            .seq();
        let (status, body) = b
            .get(&format!("/api/documents/{doc}/content"), Some(&world.admin))
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["seq"], json!(seq));
        assert_eq!(
            body["content"]["features"][1]["params"]["depth"],
            json!(30 + n)
        );
    }
}
