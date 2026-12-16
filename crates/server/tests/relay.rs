//! The WebSocket relay: a client whose socket lands on a node that does not hold its document is
//! carried to the holder. These tests need two nodes on one database (PostgreSQL).

mod common;

use std::time::{Duration, Instant};

use common::{
    FakeNode, Hello, Live, TEST_CLUSTER_SECRET, TcpCut, TestServer, World, hello_frame, set_depth,
    ws_url,
};
use futures_util::{SinkExt, StreamExt};
use oswx_core::wire::{self, ServerMsg};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

type RawSocket = common::Socket;

/// Two nodes, a world on the first, one document and a second editor, `bob`.
struct Pair {
    a: TestServer,
    b: TestServer,
    world: World,
    doc: String,
    bob: String,
}

async fn pair(settings: impl FnOnce(&mut oswx_server::config::Settings)) -> Option<Pair> {
    if !common::on_postgres() {
        return None;
    }
    let (a, b) = TestServer::start_cluster(settings).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, _) = world.editor(&a, "bob@example.com").await;
    Some(Pair {
        a,
        b,
        world,
        doc,
        bob,
    })
}

/// A raw socket to `server`'s document, with the cluster headers given (if any), its hello sent.
async fn raw(server: &TestServer, doc: &str, token: &str, cluster: Option<&str>) -> RawSocket {
    let mut request = ws_url(server, doc).into_client_request().unwrap();
    if let Some(secret) = cluster {
        request
            .headers_mut()
            .insert("x-oswx-cluster", secret.parse().unwrap());
        request
            .headers_mut()
            .insert("x-oswx-client-address", "203.0.113.9".parse().unwrap());
    }
    let (mut ws, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("the WebSocket opens");
    ws.send(Message::Binary(
        hello_frame(token, &Hello::default(), "raw-client").into(),
    ))
    .await
    .unwrap();
    ws
}

/// What a raw socket is told next: the first server message, and then the close code (None if the
/// socket ended without a close frame or the wait ran out).
async fn first_and_close(ws: &mut RawSocket, wait: Duration) -> (Option<ServerMsg>, Option<u16>) {
    let mut first = None;
    let read = async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Binary(frame))) => {
                    let msg = wire::decode_server(&frame).expect("a valid frame");
                    first.get_or_insert(msg);
                }
                Some(Ok(Message::Close(frame))) => return frame.map(|f| u16::from(f.code)),
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return None,
            }
        }
    };
    let code = tokio::time::timeout(wait, read).await.ok().flatten();
    (first, code)
}

fn error_code(msg: &Option<ServerMsg>) -> Option<&str> {
    match msg {
        Some(ServerMsg::Error { code, .. }) => Some(code),
        _ => None,
    }
}

async fn content(server: &TestServer, doc: &str, token: &str) -> serde_json::Value {
    let (status, body) = server
        .get(&format!("/api/documents/{doc}/content"), Some(token))
        .await;
    assert_eq!(status, 200, "{body}");
    body
}

async fn within(wait: Duration, what: &str, mut ok: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + wait;
    while !ok().await {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_client_on_the_other_node_edits_through_the_relay() {
    let Some(p) = pair(|_| {}).await else { return };
    let mut ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    assert_eq!(
        ada.change(vec![set_depth(25)], vec![], vec![]).await.seq(),
        1
    );
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    assert_eq!(bob.welcome.seq, 1, "the welcome carries the holder's head");
    assert_eq!(bob.welcome.role, "editor");
    for i in 0..10 {
        let (op, _) = ada.add_feature(&format!("A{i}"));
        ada.change(vec![op], vec![], vec![]).await.seq();
        let (op, _) = bob.add_feature(&format!("B{i}"));
        bob.change(vec![op], vec![], vec![]).await.seq();
        ada.drain().await;
        bob.drain().await;
    }
    ada.drain().await;
    bob.drain().await;
    assert_eq!((ada.seq, bob.seq), (21, 21));
    let on_a = content(&p.a, &p.doc, &p.world.admin).await;
    let on_b = content(&p.b, &p.doc, &p.bob).await;
    assert_eq!(on_a, on_b);
    assert_eq!(on_a["seq"], 21);
    assert_eq!(on_a["content"]["features"].as_array().unwrap().len(), 22);

    assert!(p.b.state.hub.loaded(&p.doc).is_none(), "b opened no room");
    let (people, n) = p.a.room(&p.doc).online();
    assert_eq!(n, 2, "{people:?}");
    ada.close().await;
    bob.close().await;
}

#[tokio::test]
async fn close_codes_pass_through_unchanged() {
    let Some(p) = pair(|_| {}).await else { return };
    let mut ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;

    // The holder alone closes the document: b's own hub is not asked to.
    p.a.state
        .hub
        .close_document(&p.doc, "closed for the test")
        .await;
    let (code, reason) = bob.closed().await;
    assert_eq!(
        (code, reason.as_str()),
        (4404, "closed for the test"),
        "the holder's code and reason"
    );
    assert!(
        !p.b.state
            .hub
            .recorded()
            .iter()
            .any(|r| r.starts_with("close_document")),
        "b closed nothing itself: {:?}",
        p.b.state.hub.recorded()
    );
    ada.closed().await;

    // The client's own close reaches the holder.
    let doc2 = p.world.document(&p.a, None, Some("Second"), None).await;
    let mut ada = Live::connect(&p.a, &doc2, &p.world.admin).await;
    let bob = Live::connect(&p.b, &doc2, &p.bob).await;
    assert_eq!(p.a.room(&doc2).online().1, 2);
    bob.close().await;
    within(Duration::from_secs(2), "bob left a's room", async || {
        p.a.room(&doc2).online().1 == 1
    })
    .await;
    ada.drain().await;
}

#[tokio::test]
async fn a_relayed_client_is_closed_when_its_session_ends() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let (a_before, b_before) = (
        p.a.state.hub.gauges().connections,
        p.b.state.hub.gauges().connections,
    );
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    assert_eq!(p.a.state.hub.gauges().connections, a_before + 1);
    assert_eq!(p.b.state.hub.gauges().connections, b_before + 1);

    let (status, _) =
        p.a.call(
            reqwest::Method::POST,
            "/api/auth/logout",
            Some(&p.bob),
            None,
        )
        .await;
    assert_eq!(status, 204);
    let closed = tokio::time::timeout(Duration::from_secs(2), bob.closed())
        .await
        .expect("closed within 2 s");
    assert_eq!(closed.0, 4401);
    within(Duration::from_secs(2), "both nodes let go", async || {
        p.a.state.hub.gauges().connections == a_before
            && p.b.state.hub.gauges().connections == b_before
    })
    .await;
    drop(ada);
}

#[tokio::test]
async fn a_forwarded_socket_is_not_relayed_again() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let before = p.a.state.hub.gauges().connections;
    let mut ws = raw(&p.b, &p.doc, &p.bob, Some(TEST_CLUSTER_SECRET)).await;
    let sampling = async {
        let end = Instant::now() + Duration::from_secs(1);
        while Instant::now() < end {
            assert_eq!(
                p.a.state.hub.gauges().connections,
                before,
                "a second hop reached the holder"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let (answer, _) = tokio::join!(first_and_close(&mut ws, Duration::from_secs(5)), sampling);
    assert_eq!(error_code(&answer.0), Some("moved"), "{:?}", answer.0);
    assert_eq!(answer.1, Some(4410));
    drop(ada);
}

#[tokio::test]
async fn a_wrong_secret_is_relayed_as_a_client() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let wrong = "x".repeat(32);
    let mut ws = raw(&p.b, &p.doc, &p.bob, Some(&wrong)).await;
    let (first, _) = first_and_close(&mut ws, Duration::from_millis(1500)).await;
    assert!(
        matches!(first, Some(ServerMsg::Welcome { .. })),
        "relayed as any client: {first:?}"
    );
    drop(ada);
}

#[tokio::test]
async fn a_stranger_is_refused_before_any_relay() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let (stranger, _) = p
        .world
        .invite(&p.a, "eve@example.com", None, None, "member")
        .await;
    let before = p.a.state.hub.gauges().connections;
    let refused = Live::try_connect(&p.b, &p.doc, &stranger, Hello::default())
        .await
        .err()
        .expect("refused");
    assert_eq!(refused.code(), "not_found");
    assert_eq!(refused.close, Some(4404));
    assert_eq!(p.a.state.hub.gauges().connections, before);
    drop(ada);
}

#[tokio::test]
async fn a_reader_that_stops_is_closed_and_the_relay_lets_go() {
    let Some(p) = pair(|s| {
        s.max_change_bytes = 64 * 1024;
        // What the client's own node gives a socket that takes nothing (the relay stops reading the
        // holder while the client is behind, and the holder's bounds then close its side).
        s.write_timeout = 5.0;
    })
    .await
    else {
        return;
    };
    let mut ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let b_before = p.b.state.hub.gauges().connections;
    // Never read: the socket is kept open and unread.
    let mut stuck = raw(&p.b, &p.doc, &p.bob, None).await;
    within(Duration::from_secs(10), "bob is in a's room", async || {
        p.a.room(&p.doc).online().1 == 2
    })
    .await;
    let a_before = p.a.state.hub.gauges().connections;
    assert_eq!(p.b.state.hub.gauges().connections, b_before + 1);
    for i in 0..300 {
        let big = serde_json::Value::String(format!("{i:05}{}", "x".repeat(32 * 1024)));
        ada.change(vec![set_depth(big)], vec![], vec![]).await;
    }
    within(
        Duration::from_secs(30),
        "b let the connection go",
        async || p.b.state.hub.gauges().connections == b_before,
    )
    .await;
    within(
        Duration::from_secs(30),
        "a let the connection go",
        async || {
            p.a.state.hub.gauges().connections == a_before - 1 && p.a.room(&p.doc).online().1 == 1
        },
    )
    .await;
    assert!(ada.closed.is_none(), "ada was never closed");
    ada.drain().await;
    let _ = stuck.close(None).await;
}

#[tokio::test]
async fn a_relay_whose_holder_vanishes_closes_4410() {
    let Some(p) = pair(|_| {}).await else { return };
    let cut = TcpCut::start(&p.a.base);
    p.a.set_node_address(&cut.base()).await;
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    cut.cut().await;
    let closed = tokio::time::timeout(Duration::from_secs(2), bob.closed())
        .await
        .expect("closed within 2 s");
    assert_eq!(closed.0, 4410, "{closed:?}");
    within(
        Duration::from_secs(2),
        "b holds nothing for it",
        async || p.b.state.hub.gauges().connections == 0 && p.b.state.hub.sockets() == 0,
    )
    .await;
    drop(ada);
}

#[tokio::test]
async fn a_silent_holder_is_given_up_on() {
    let Some(p) = pair(|_| {}).await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let accepting = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket); // accepted, never answered
        }
    });
    let fake = FakeNode::start(&p.a, "black-hole", &address).await;
    fake.hold(&p.doc).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    let sent = Instant::now();
    let (first, code) = first_and_close(&mut ws, Duration::from_secs(8)).await;
    assert!(
        sent.elapsed() < Duration::from_secs(6),
        "{:?}",
        sent.elapsed()
    );
    assert_eq!(error_code(&first), Some("moved"), "{first:?}");
    assert_eq!(code, Some(4410));
    accepting.abort();
}

#[tokio::test]
async fn a_holder_without_an_address_is_answered_moved() {
    let Some(p) = pair(|_| {}).await else { return };
    let fake = FakeNode::start(&p.a, "nowhere", "").await;
    fake.hold(&p.doc).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    let (first, code) = first_and_close(&mut ws, Duration::from_secs(2)).await;
    assert_eq!(error_code(&first), Some("moved"), "{first:?}");
    assert_eq!(code, Some(4410));
}

#[tokio::test]
async fn without_a_cluster_secret_nothing_is_relayed() {
    // One server, a fake holder at an address that would need a lookup: the answer is at once.
    let server = TestServer::start().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let fake = FakeNode::start(&server, "other", "http://other.example:8787").await;
    fake.hold(&doc).await;
    let mut ws = raw(&server, &doc, &world.admin, None).await;
    let sent = Instant::now();
    let (first, code) = first_and_close(&mut ws, Duration::from_secs(2)).await;
    assert!(sent.elapsed() < Duration::from_secs(1));
    assert_eq!(error_code(&first), Some("moved"), "{first:?}");
    assert_eq!(code, Some(4410));
}

#[tokio::test]
async fn a_relayed_client_is_told_going_away_at_a_stop() {
    let Some(mut p) = pair(|_| {}).await else {
        return;
    };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    p.b.stop().await;
    let closed = tokio::time::timeout(Duration::from_secs(2), bob.closed())
        .await
        .expect("closed within 2 s");
    assert_eq!(closed.0, 1001, "{closed:?}");
    drop(ada);
}
