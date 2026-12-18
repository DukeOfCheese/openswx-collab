//! The WebSocket relay: a client whose socket lands on a node that does not hold its document is
//! carried to the holder. These tests need two nodes on one database (PostgreSQL).

// (The upgrade callback of a fake holder answers a large `Err` type.)
#![allow(clippy::result_large_err)]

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
    bob_id: String,
}

async fn pair(settings: impl FnOnce(&mut oswx_server::config::Settings)) -> Option<Pair> {
    if !common::on_postgres() {
        return None;
    }
    let (a, b) = TestServer::start_cluster(settings).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, bob_id) = world.editor(&a, "bob@example.com").await;
    Some(Pair {
        a,
        b,
        world,
        doc,
        bob,
        bob_id,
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

/// The first server message of a raw socket (not waiting for a close).
async fn first_message(ws: &mut RawSocket, wait: Duration) -> Option<ServerMsg> {
    let read = async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Binary(frame))) => {
                    return Some(wire::decode_server(&frame).expect("a valid frame"));
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return None,
                Some(Ok(_)) => {}
            }
        }
    };
    tokio::time::timeout(wait, read).await.ok().flatten()
}

/// What a fake holder saw: the upgrade request's headers, and each message it was sent.
struct Seen {
    headers:
        std::sync::Arc<std::sync::Mutex<Option<tokio_tungstenite::tungstenite::http::HeaderMap>>>,
    messages: tokio::sync::mpsc::UnboundedReceiver<Message>,
}

/// A holder that upgrades, records what it is sent and answers nothing. Returns its address.
async fn capture_holder() -> (String, Seen) {
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let headers = std::sync::Arc::new(std::sync::Mutex::new(None));
    let (tx, messages) = tokio::sync::mpsc::unbounded_channel();
    let seen = headers.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let (seen, tx) = (seen.clone(), tx.clone());
            tokio::spawn(async move {
                let callback = |req: &Request, resp: Response| {
                    *seen.lock().unwrap() = Some(req.headers().clone());
                    Ok(resp)
                };
                let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(socket, callback).await else {
                    return;
                };
                while let Some(Ok(message)) = ws.next().await {
                    let done = matches!(message, Message::Close(_));
                    let _ = tx.send(message);
                    if done {
                        break;
                    }
                }
            });
        }
    });
    (address, Seen { headers, messages })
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
    within(Duration::from_secs(6), "bob left a's room", async || {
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
    within(Duration::from_secs(6), "both nodes let go", async || {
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
    let first = first_message(&mut ws, Duration::from_secs(10)).await;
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
        Duration::from_secs(6),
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
async fn a_relayed_client_is_told_to_reconnect_at_a_drained_stop() {
    let Some(mut p) = pair(|s| s.drain_grace = 0.0).await else {
        return;
    };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    p.b.stop().await;
    let closed = tokio::time::timeout(Duration::from_secs(2), bob.closed())
        .await
        .expect("closed within 2 s");
    assert_eq!(closed.0, 4410, "{closed:?}");
    assert_eq!(closed.1, "this server is stopping; reconnect", "{closed:?}");
    drop(ada);
}

#[tokio::test]
async fn a_holder_that_upgrades_and_goes_silent_is_given_up_on() {
    let Some(p) = pair(|_| {}).await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let accepting = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            // Upgraded, then neither read nor written.
            if let Ok(ws) = tokio_tungstenite::accept_async(socket).await {
                held.push(ws);
            }
        }
    });
    let fake = FakeNode::start(&p.a, "mute", &address).await;
    fake.hold(&p.doc).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    let sent = Instant::now();
    let wait = Duration::from_secs(19);
    let (first, code) = first_and_close(&mut ws, wait + Duration::from_secs(2)).await;
    assert!(sent.elapsed() < wait, "{:?}", sent.elapsed());
    assert_eq!(error_code(&first), Some("moved"), "{first:?}");
    assert_eq!(code, Some(4410));
    within(Duration::from_secs(5), "b holds nothing", async || {
        p.b.state.hub.sockets() == 0
    })
    .await;
    accepting.abort();
}

#[tokio::test]
async fn the_relay_carries_the_secret_and_the_clients_address() {
    let Some(p) = pair(|_| {}).await else { return };
    let (address, mut seen) = capture_holder().await;
    let fake = FakeNode::start(&p.a, "capture", &address).await;
    fake.hold(&p.doc).await;
    let mut request = ws_url(&p.b, &p.doc).into_client_request().unwrap();
    request
        .headers_mut()
        .insert("x-forwarded-for", "203.0.113.7".parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    ws.send(Message::Binary(
        hello_frame(&p.bob, &Hello::default(), "raw-client").into(),
    ))
    .await
    .unwrap();
    // The client's close reaches the holder with its code and reason.
    let hello = tokio::time::timeout(WAIT_FOR, seen.messages.recv())
        .await
        .unwrap()
        .expect("the hello arrives");
    assert!(matches!(hello, Message::Binary(_)));
    ws.send(Message::Close(Some(
        tokio_tungstenite::tungstenite::protocol::CloseFrame {
            code: 4000.into(),
            reason: "bye".into(),
        },
    )))
    .await
    .unwrap();
    let close = tokio::time::timeout(WAIT_FOR, seen.messages.recv())
        .await
        .unwrap()
        .expect("the close arrives");
    match close {
        Message::Close(Some(frame)) => {
            assert_eq!(
                (u16::from(frame.code), frame.reason.as_str()),
                (4000, "bye")
            );
        }
        other => panic!("{other:?}"),
    }
    let headers = seen.headers.lock().unwrap().clone().expect("an upgrade");
    assert_eq!(headers["x-oswx-cluster"], TEST_CLUSTER_SECRET);
    assert_eq!(headers["x-oswx-client-address"], "203.0.113.7");
    assert!(headers.get("authorization").is_none());
}

const WAIT_FOR: Duration = Duration::from_secs(5);

#[tokio::test]
async fn a_node_that_holds_itself_refuses_the_relay_at_once() {
    let Some(p) = pair(|_| {}).await else { return };
    // The row says the holder is b itself: the relay reaches b with the secret and is refused.
    let fake = FakeNode::start(&p.a, "loop", &p.b.base).await;
    fake.hold(&p.doc).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    let sent = Instant::now();
    let (first, code) = first_and_close(&mut ws, Duration::from_secs(3)).await;
    assert!(
        sent.elapsed() < Duration::from_secs(4),
        "{:?}",
        sent.elapsed()
    );
    assert_eq!(error_code(&first), Some("moved"), "{first:?}");
    assert_eq!(code, Some(4410));
    within(Duration::from_secs(6), "b holds nothing", async || {
        p.b.state.hub.sockets() == 0 && p.b.state.hub.gauges().connections == 0
    })
    .await;
}

#[tokio::test]
async fn an_unreadable_frame_closes_a_relayed_client_1002() {
    let Some(p) = pair(|s| s.max_change_bytes = 64 * 1024).await else {
        return;
    };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    let first = first_message(&mut ws, Duration::from_secs(10)).await;
    assert!(
        matches!(first, Some(ServerMsg::Welcome { .. })),
        "{first:?}"
    );
    let size = oswx_server::ws::frame_limit(&p.b.state.settings) + 10;
    let _ = ws.send(Message::Binary(vec![0u8; size].into())).await;
    let (_, code) = first_and_close(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(code, Some(1002));
    within(Duration::from_secs(3), "a's room lets go", async || {
        p.a.room(&p.doc).online().1 == 1
    })
    .await;
    drop(ada);
}

#[tokio::test]
async fn a_drop_on_the_relay_node_alone_lets_the_holder_go_too() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    assert_eq!(p.a.room(&p.doc).online().1, 2);
    // Only b's hub is asked: nothing reaches a.
    p.b.state
        .hub
        .drop_account_with(&p.bob_id, 4403, "access changed")
        .await;
    let closed = tokio::time::timeout(Duration::from_secs(2), bob.closed())
        .await
        .expect("closed within 2 s");
    assert_eq!(closed.0, 4403);
    within(Duration::from_secs(3), "a's room lets go", async || {
        p.a.room(&p.doc).online().1 == 1
    })
    .await;
    drop(ada);
}

#[tokio::test]
async fn a_holder_that_goes_silent_after_the_welcome_is_given_up_on() {
    let Some(p) = pair(|_| {}).await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let accepting = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            let Ok(mut ws) = tokio_tungstenite::accept_async(socket).await else {
                continue;
            };
            // One frame (the welcome), then the socket is kept and never polled: no pongs.
            let frame = wire::encode_server(&ServerMsg::Error {
                code: "welcome".into(),
                message: "stand-in".into(),
                request_id: None,
            });
            let _ = ws.send(Message::Binary(frame)).await;
            held.push(ws);
        }
    });
    let fake = FakeNode::start(&p.a, "mute-after-welcome", &address).await;
    fake.hold(&p.doc).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    let sent = Instant::now();
    let (first, code) = first_and_close(&mut ws, Duration::from_secs(16)).await;
    let limit = oswx_server::relay::RELAY_SILENT_AFTER
        + oswx_server::relay::RELAY_PING_EVERY
        + Duration::from_secs(3);
    assert!(sent.elapsed() < limit, "{:?}", sent.elapsed());
    assert_eq!(error_code(&first), Some("welcome"), "{first:?}");
    assert_eq!(code, Some(4410));
    within(Duration::from_secs(6), "b holds nothing", async || {
        p.b.state.hub.sockets() == 0 && p.b.state.hub.gauges().connections == 0
    })
    .await;
    accepting.abort();
}

#[tokio::test]
async fn an_idle_relayed_client_on_a_healthy_holder_is_not_closed() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    // A quiet document: only the holder's pongs reach the relay for longer than RELAY_SILENT_AFTER.
    let quiet = oswx_server::relay::RELAY_SILENT_AFTER + Duration::from_secs(2);
    let end = Instant::now() + quiet;
    while Instant::now() < end {
        bob.try_recv(Duration::from_millis(500)).await;
    }
    assert!(bob.closed.is_none(), "{:?}", bob.closed);
    bob.drain().await;
    drop(ada);
}

// ------------------------------------------------------------------ the final fix wave

#[tokio::test]
async fn a_holder_at_an_https_address_that_does_not_speak_tls_closes_the_client_4410() {
    let Some(p) = pair(|_| {}).await else { return };
    // Accepts, answers what is no TLS at all and hangs up: the handshake fails, at once.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("https://{}", listener.local_addr().unwrap());
    let accepting = tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        while let Ok((mut socket, _)) = listener.accept().await {
            let _ = socket.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
            let _ = socket.shutdown().await;
        }
    });
    let fake = FakeNode::start(&p.a, "no-tls-here", &address).await;
    fake.hold(&p.doc).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    let (first, code) = first_and_close(&mut ws, Duration::from_secs(8)).await;
    assert_eq!(error_code(&first), Some("moved"), "{first:?}");
    assert_eq!(code, Some(4410));
    // Nothing is left behind on b: no socket place, no registration.
    within(Duration::from_secs(6), "b holds nothing", async || {
        p.b.state.hub.sockets() == 0 && p.b.state.hub.gauges().connections == 0
    })
    .await;
    accepting.abort();
}

#[tokio::test]
async fn a_takeover_at_the_connection_limit_on_the_relay_node_clears() {
    let Some(p) = pair(|s| s.max_connections_per_user = 2).await else {
        return;
    };
    let _ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let desk = Hello::client("desk-computer");
    let mut first = Live::connect_with(&p.b, &p.doc, &p.bob, desk.clone()).await;
    let _other = Live::connect(&p.b, &p.doc, &p.bob).await;
    // The same client again, at the limit: it takes the first one over (4409 comes from the holder).
    let mut second = Live::connect_with(&p.b, &p.doc, &p.bob, desk.clone()).await;
    assert_eq!(first.closed().await.0, 4409);
    // And once more: that needs the second's take-over to be done, as it is once it was welcomed.
    let _third = Live::connect_with(&p.b, &p.doc, &p.bob, desk).await;
    assert_eq!(second.closed().await.0, 4409);
}

#[tokio::test]
async fn a_holder_that_is_heard_from_is_not_pinged() {
    let Some(p) = pair(|_| {}).await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let pings = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = pings.clone();
    let holder = tokio::spawn(async move {
        let Ok((socket, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut ws) = tokio_tungstenite::accept_async(socket).await else {
            return;
        };
        // The welcome stand-in, and then a frame every half second, which the client ignores.
        let frame = wire::encode_server(&ServerMsg::Error {
            code: "welcome".into(),
            message: "stand-in".into(),
            request_id: None,
        });
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if ws.send(Message::Binary(frame.clone())).await.is_err() {
                        return;
                    }
                }
                message = ws.next() => match message {
                    Some(Ok(Message::Ping(_))) => {
                        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    Some(Ok(_)) => {}
                    _ => return,
                },
            }
        }
    });
    let fake = FakeNode::start(&p.a, "chatty", &address).await;
    fake.hold(&p.doc).await;
    let mut ws = raw(&p.b, &p.doc, &p.bob, None).await;
    // Long enough for several ping intervals.
    let end = Instant::now() + oswx_server::relay::RELAY_PING_EVERY * 3;
    while Instant::now() < end {
        let _ = first_message(&mut ws, Duration::from_millis(400)).await;
    }
    assert_eq!(
        pings.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a holder that sends frames is not pinged"
    );
    holder.abort();
}

#[tokio::test]
async fn a_relay_that_panics_closes_its_client_and_lets_go() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    assert_eq!(p.b.state.hub.gauges().connections, 1);
    let (_, n) = p.a.room(&p.doc).online();
    assert_eq!(n, 2, "bob is in a's room");

    // The relay on b fails at bob's next frame.
    p.b.state
        .room_hooks
        .panic_in_relay
        .store(true, std::sync::atomic::Ordering::SeqCst);
    bob.presence(serde_json::json!({"x": 1})).await;
    let (code, reason) = bob.closed().await;
    assert_eq!((code, reason.as_str()), (1011, "try again"));

    within(Duration::from_secs(2), "b lets go", async || {
        p.b.state.hub.gauges().connections == 0 && p.b.state.hub.sockets() == 0
    })
    .await;
    within(Duration::from_secs(3), "a's room lost bob", async || {
        p.a.room(&p.doc).online().1 == 1
    })
    .await;
    assert!(
        !p.b.state
            .room_hooks
            .panic_in_relay
            .load(std::sync::atomic::Ordering::SeqCst),
        "the flag was taken"
    );

    // Bob connects again through b and is relayed.
    let mut again = Live::connect(&p.b, &p.doc, &p.bob).await;
    assert_eq!(again.welcome.role, "editor");
    let outcome = again.change(vec![set_depth(33)], vec![], vec![]).await;
    assert_eq!(outcome.seq(), 1);
    assert!(p.b.state.hub.loaded(&p.doc).is_none(), "still relayed");
    again.close().await;
    ada.close().await;
}

/// A holder that lapsed and came back: the board still says it left until its next refresh of the
/// live set, up to a second later. A relay that starts in that window must not be closed for it:
/// finding the holder alive, in the database, says it has not.
#[tokio::test]
async fn a_holder_that_came_back_is_not_taken_for_one_that_left() {
    let Some(p) = pair(|_| {}).await else { return };
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let (a_id, board) = (p.a.state.node_id.clone(), &p.b.state.online_board);
    // (As an earlier refresh saw it: alive, then gone. The refresh that would take it back out is
    // up to a second away; no await between this and the open below, but the open.)
    let now = p.b.state.cluster.timing().clock.now();
    board.set_live([a_id.clone()].into(), now);
    board.set_live(Default::default(), now);
    assert!(board.has_left(&a_id));
    // Node b opens the document: a holds it, and its row says it is alive.
    match p.b.state.hub.open(&p.b.state, &p.doc).await {
        Err(oswx_server::hub::OpenError::HeldElsewhere { node_id, .. }) => {
            assert_eq!(node_id, a_id)
        }
        other => panic!("{:?}", other.map(|_| ())),
    }
    assert!(
        !board.has_left(&a_id),
        "a holder found alive in the database has not left"
    );
    drop(ada);
}
