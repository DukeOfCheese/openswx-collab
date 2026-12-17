//! A restore on a node that does not hold the document is forwarded to the holder (the REST half
//! of several machines). Most tests need two nodes on one PostgreSQL database and return at once on
//! SQLite; the no-secret one runs on both.
//!
//! The header names are written as literals: `client_addr` is not public.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use common::*;
use oswx_core::wire::ChangeEvent;
use serde_json::{Value as Json, json};

const BUSY: &str = "the server is busy; try again";
const UNKNOWN: &str = "the restore may have been done; reload the document";

/// The body of 504 `outcome_unknown`.
fn unknown() -> Json {
    json!({"detail": {"code": "outcome_unknown", "message": UNKNOWN}})
}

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
async fn a_holder_that_never_answers_is_outcome_unknown_before_the_request_times_out() {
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
    // The forward gives up before the route's own limit: the body is outcome_unknown, not
    // request_timeout.
    assert_eq!((status, body), (504, unknown()));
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

// ------------------------------------------------------------------ hostile holders

/// The request heads a fake holder was sent, one per connection.
type Heads = Arc<std::sync::Mutex<Vec<String>>>;

/// A fake holder: for every connection it reads the request (the head, and the body up to its
/// `content-length`, so that the client never races a reset), then runs `answer` on the stream.
/// Answers its address and how many connections it got.
async fn fake_holder<F, Fut>(answer: F) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>)
where
    F: Fn(tokio::net::TcpStream) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (address, count, _, task) = recording_holder(answer).await;
    (address, count, task)
}

/// [`fake_holder`], and the heads of the requests it was sent as well.
async fn recording_holder<F, Fut>(
    answer: F,
) -> (String, Arc<AtomicUsize>, Heads, tokio::task::JoinHandle<()>)
where
    F: Fn(tokio::net::TcpStream) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let count = Arc::new(AtomicUsize::new(0));
    let heads: Heads = Arc::default();
    let (seen, recorded) = (count.clone(), heads.clone());
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            seen.fetch_add(1, Ordering::SeqCst);
            let mut data = Vec::new();
            let mut buf = [0u8; 1024];
            let head_end = loop {
                if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                    break Some(at + 4);
                }
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => break None,
                    Ok(n) => data.extend_from_slice(&buf[..n]),
                }
            };
            if let Some(end) = head_end {
                let head = String::from_utf8_lossy(&data[..end]).into_owned();
                let length = head
                    .lines()
                    .filter_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(str::to_owned)
                    })
                    .find_map(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                while data.len() < end + length {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => data.extend_from_slice(&buf[..n]),
                    }
                }
                recorded.lock().unwrap().push(head);
            }
            let handled = answer(stream);
            tokio::spawn(handled);
        }
    });
    (address, count, heads, task)
}

/// Two nodes, a document held by a fake holder at `address`; the restore on `b` and its answer.
async fn restore_via(address: &str) -> (u16, Json) {
    let (status, body, _) = timed_restore_via(address).await;
    (status, body)
}

/// [`restore_via`], with how long the restore itself took (the set-up not counted).
async fn timed_restore_via(address: &str) -> (u16, Json, Duration) {
    let (a, b) = TestServer::start_cluster(|s| s.request_timeout = 10.0).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let holder = FakeNode::start(&b, "hostile", address).await;
    holder.hold(&doc).await;
    let started = Instant::now();
    let (status, body) = restore(&b, &doc, &world.admin, json!({"seq": 0})).await;
    (status, body, started.elapsed())
}

#[tokio::test]
async fn a_holder_answer_over_the_limit_by_length_is_outcome_unknown() {
    if !on_postgres() {
        return;
    }
    let (address, _, task) = fake_holder(|mut s| async move {
        let head =
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2000000\r\n\r\n";
        let _ = s.write_all(head.as_bytes()).await;
        let _ = s.write_all(&vec![b' '; 70_000]).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
    })
    .await;
    let (status, body) = restore_via(&address).await;
    assert_eq!((status, body), (504, unknown()));
    task.abort();
}

#[tokio::test]
async fn a_chunked_holder_answer_over_the_limit_is_outcome_unknown() {
    if !on_postgres() {
        return;
    }
    let (address, _, task) = fake_holder(|mut s| async move {
        let head = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\n\r\n";
        let _ = s.write_all(head.as_bytes()).await;
        // No length: only the bounded read can stop it. Ends when the client hangs up.
        let chunk = vec![b' '; 65_536];
        for _ in 0..64 {
            if s.write_all(b"10000\r\n").await.is_err()
                || s.write_all(&chunk).await.is_err()
                || s.write_all(b"\r\n").await.is_err()
            {
                return;
            }
        }
    })
    .await;
    let (status, body, took) = timed_restore_via(&address).await;
    assert_eq!((status, body), (504, unknown()));
    assert!(took < Duration::from_secs(8), "{took:?}");
    task.abort();
}

#[tokio::test]
async fn a_holder_that_does_not_speak_http_is_outcome_unknown() {
    if !on_postgres() {
        return;
    }
    let (address, _, task) = fake_holder(|mut s| async move {
        let _ = s
            .write_all(b"\x00\x01 this is not HTTP at all\r\n\r\n")
            .await;
        let _ = s.shutdown().await;
    })
    .await;
    let (status, body) = restore_via(&address).await;
    assert_eq!((status, body), (504, unknown()));
    task.abort();
}

#[tokio::test]
async fn a_redirect_from_the_holder_is_outcome_unknown_and_never_followed() {
    if !on_postgres() {
        return;
    }
    // The second listener is where the redirect points: nobody may connect to it.
    let (elsewhere, reached, other) = fake_holder(|mut s| async move {
        let _ = s
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}")
            .await;
    })
    .await;
    let location = elsewhere.clone();
    let (address, _, task) = fake_holder(move |mut s| {
        let location = location.clone();
        async move {
            let head = format!(
                "HTTP/1.1 302 Found\r\nlocation: {location}/api/x\r\ncontent-length: 0\r\n\r\n"
            );
            let _ = s.write_all(head.as_bytes()).await;
        }
    })
    .await;
    // A redirect is not an answer a holder gives: it is turned into 504, not passed on.
    let (status, body) = restore_via(&address).await;
    assert_eq!((status, body), (504, unknown()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        reached.load(Ordering::SeqCst),
        0,
        "the redirect was followed"
    );
    task.abort();
    other.abort();
}

#[tokio::test]
async fn the_holders_status_retry_after_and_content_type_pass_back() {
    if !on_postgres() {
        return;
    }
    let (address, _, task) = fake_holder(|mut s| async move {
        let body = r#"{"detail":"slow down"}"#;
        let head = format!(
            "HTTP/1.1 429 Too Many Requests\r\nretry-after: 17\r\ncontent-type: application/problem+json\r\nx-private: no\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        let _ = s.write_all(head.as_bytes()).await;
    })
    .await;
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let holder = FakeNode::start(&b, "limiter", &address).await;
    holder.hold(&doc).await;
    let response = reqwest::Client::new()
        .post(b.url(&format!("/api/documents/{doc}/restore")))
        .bearer_auth(&world.admin)
        .json(&json!({"seq": 0}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 429);
    assert_eq!(response.headers()["retry-after"], "17");
    assert_eq!(
        response.headers()["content-type"],
        "application/problem+json"
    );
    assert!(response.headers().get("x-private").is_none());
    assert_eq!(
        response.json::<Json>().await.unwrap(),
        json!({"detail": "slow down"})
    );
    task.abort();
}

#[tokio::test]
async fn a_holder_that_takes_the_request_and_never_answers_is_504_outcome_unknown() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|s| s.request_timeout = 5.0).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    // It reads the whole request, and then says nothing: the restore may be under way.
    let (address, reached, task) = fake_holder(|stream| async move {
        let _held = stream;
        tokio::time::sleep(Duration::from_secs(30)).await;
    })
    .await;
    let holder = FakeNode::start(&b, "silent-after-request", &address).await;
    holder.hold(&doc).await;

    let started = Instant::now();
    let (status, body) = restore(&b, &doc, &world.admin, json!({"seq": 0})).await;
    assert_eq!((status, body), (504, unknown()));
    assert_eq!(reached.load(Ordering::SeqCst), 1, "the request was sent");
    assert!(started.elapsed() < Duration::from_secs(5));
    task.abort();
}

#[tokio::test]
async fn a_holder_that_drops_the_connection_after_the_request_is_outcome_unknown() {
    if !on_postgres() {
        return;
    }
    let (address, _, task) = fake_holder(|mut s| async move {
        let _ = s.shutdown().await;
    })
    .await;
    let (status, body) = restore_via(&address).await;
    assert_eq!((status, body), (504, unknown()));
    task.abort();
}

#[tokio::test]
async fn a_forward_sends_one_authorization_and_none_of_the_clients_other_headers() {
    if !on_postgres() {
        return;
    }
    let (address, _, heads, task) = recording_holder(|mut s| async move {
        let body = r#"{"seq":1}"#;
        let head = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        let _ = s.write_all(head.as_bytes()).await;
        let _ = s.shutdown().await;
    })
    .await;
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let holder = FakeNode::start(&b, "recorder", &address).await;
    holder.hold(&doc).await;

    let response = reqwest::Client::new()
        .post(b.url(&format!("/api/documents/{doc}/restore")))
        .header("authorization", format!("Bearer {}", world.admin))
        .header("authorization", "Bearer a-second-one")
        .header("x-other-client-header", "yes")
        .header("cookie", "session=abc")
        .header("x-forwarded-for", "198.51.100.7")
        .json(&json!({"seq": 0}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let heads = heads.lock().unwrap();
    assert_eq!(heads.len(), 1);
    let head = heads[0].to_ascii_lowercase();
    let names: Vec<&str> = head
        .lines()
        .skip(1)
        .filter_map(|l| l.split_once(':').map(|(n, _)| n))
        .collect();
    assert_eq!(
        names.iter().filter(|n| **n == "authorization").count(),
        1,
        "{head}"
    );
    assert!(head.contains(&format!(
        "authorization: bearer {}",
        world.admin.to_ascii_lowercase()
    )));
    for name in ["x-other-client-header", "cookie", "x-forwarded-for"] {
        assert!(!names.contains(&name), "{name} was forwarded: {head}");
    }
    // What the holder is sent besides: the host, the type of the body (ours), the secret and the
    // client's address.
    for name in &names {
        assert!(
            [
                "host",
                "authorization",
                "content-type",
                "content-length",
                "x-oswx-cluster",
                "x-oswx-client-address",
                "accept",
            ]
            .contains(name),
            "unexpected header {name}: {head}"
        );
    }
    task.abort();
}
