//! Extension messages on the bus: `Everywhere::ext` tells this node's extension and, over the bus,
//! the other nodes' (each has an extension instance of its own); a gap is told to the extension;
//! a slow extension holds up nothing.

mod common;

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use common::{Live, TestServer, World};
use oswx_server::bus::{EXT_PAYLOAD_MAX, EXT_TOPIC_MAX};
use oswx_server::ext::Extensions;
use oswx_server::security::token_hash;
use serde_json::{Value, json};
use sqlx::Connection as _;

/// An extension that records what the bus tells it.
#[derive(Default)]
struct Recorder {
    got: Mutex<Vec<(String, Value)>>,
    gaps: AtomicUsize,
    /// How long `on_bus` takes.
    slow: Duration,
}

impl Recorder {
    fn count(&self) -> usize {
        self.got.lock().unwrap().len()
    }
}

#[async_trait]
impl Extensions for Recorder {
    async fn on_bus(&self, topic: &str, payload: &Value) {
        self.got
            .lock()
            .unwrap()
            .push((topic.to_owned(), payload.clone()));
        tokio::time::sleep(self.slow).await;
    }

    async fn on_bus_gap(&self) {
        self.gaps.fetch_add(1, Ordering::SeqCst);
    }
}

async fn until(what: &str, secs: u64, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(secs), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[tokio::test]
async fn an_extension_message_reaches_this_node_once() {
    let rec = Arc::new(Recorder::default());
    let server = TestServer::start_ext(rec.clone(), |_| {}).await;
    server
        .state
        .everywhere()
        .ext("licence", json!({"v": 1}))
        .await
        .unwrap();
    until("the extension was told", 2, || rec.count() == 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let got = rec.got.lock().unwrap().clone();
    assert_eq!(got, vec![("licence".to_owned(), json!({"v": 1}))]);
}

#[tokio::test]
async fn an_extension_message_reaches_each_node_once() {
    if !common::on_postgres() {
        return;
    }
    // (An instance for each node: a bus that did not work would leave b's with nothing.)
    let (on_a, on_b) = (Arc::new(Recorder::default()), Arc::new(Recorder::default()));
    let (a, _b, _) = TestServer::start_cluster_ext(on_a.clone(), on_b.clone(), |_| {}).await;
    a.state
        .everywhere()
        .ext("licence", json!({"v": 1, "s": "x"}))
        .await
        .unwrap();
    until("both were told", 2, || {
        on_a.count() == 1 && on_b.count() == 1
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(on_a.count(), 1);
    assert_eq!(on_b.count(), 1);
    assert_eq!(
        on_b.got.lock().unwrap()[0],
        ("licence".to_owned(), json!({"v": 1, "s": "x"}))
    );
}

#[tokio::test]
async fn a_bus_gap_tells_the_extension() {
    if !common::on_postgres() {
        return;
    }
    let (on_a, on_b) = (Arc::new(Recorder::default()), Arc::new(Recorder::default()));
    let (a, _b, buses) = TestServer::start_cluster_ext(on_a.clone(), on_b.clone(), |_| {}).await;
    let mut conn = sqlx::PgConnection::connect(&a.state.settings.database_url)
        .await
        .unwrap();
    let killed: i64 = sqlx::query_scalar(
        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
         WHERE application_name = $1 AND query LIKE 'LISTEN%'",
    )
    .bind(buses[1].application_name())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(killed, 1, "b's LISTEN connection was found");
    until("b's extension was told of the gap", 5, || {
        on_b.gaps.load(Ordering::SeqCst) >= 1
    })
    .await;
    assert_eq!(on_a.gaps.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_slow_extension_does_not_hold_up_the_bus() {
    if !common::on_postgres() {
        return;
    }
    let on_a = Arc::new(Recorder::default());
    let on_b = Arc::new(Recorder {
        slow: Duration::from_secs(60),
        ..Recorder::default()
    });
    let (a, b, _) = TestServer::start_cluster_ext(on_a, on_b.clone(), |_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let mut ada = Live::connect(&b, &doc, &world.admin).await;
    a.state
        .everywhere()
        .ext("licence", json!({"v": 1}))
        .await
        .unwrap();
    a.state
        .everywhere()
        .drop_session_with(&token_hash(&world.admin), 4401, "sign in again")
        .await;
    let closed = tokio::time::timeout(Duration::from_secs(2), ada.closed())
        .await
        .expect("b's connection was closed in time");
    assert_eq!(closed.0, 4401);
    // (The extension did get the message, and is still busy with it.)
    until("b's extension was told", 2, || on_b.count() == 1).await;
}

#[tokio::test]
async fn an_oversized_or_badly_named_topic_is_refused() {
    let rec = Arc::new(Recorder::default());
    let server = TestServer::start_ext(rec.clone(), |_| {}).await;
    let e = server.state.everywhere();
    let long = "a".repeat(EXT_TOPIC_MAX + 1);
    assert!(e.ext(&long, json!(1)).await.is_err());
    for bad in ["Licence", "", "li cence", "licence\0", "lic/ence"] {
        assert!(e.ext(bad, json!(1)).await.is_err(), "{bad:?}");
    }
    // (4,097 bytes of JSON text: the quotes count.)
    let big = Value::String("x".repeat(EXT_PAYLOAD_MAX - 1));
    assert_eq!(big.to_string().len(), EXT_PAYLOAD_MAX + 1);
    assert!(e.ext("licence", big).await.is_err());
    assert!(
        e.ext("licence", json!("a\u{0}b")).await.is_err(),
        "a zero character in the payload"
    );
    assert!(
        e.ext("licence", json!({"a\u{0}": 1})).await.is_err(),
        "a zero character in a key"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rec.count(), 0, "nothing was delivered");

    // (The bounds themselves are allowed.)
    let exact = Value::String("x".repeat(EXT_PAYLOAD_MAX - 2));
    assert_eq!(exact.to_string().len(), EXT_PAYLOAD_MAX);
    e.ext(&"a".repeat(EXT_TOPIC_MAX), exact).await.unwrap();
    until("the bounds were accepted", 2, || rec.count() == 1).await;
}

#[tokio::test]
async fn a_message_dropped_for_a_slow_extension_is_told_as_a_gap() {
    use oswx_server::everywhere::EXT_AT_ONCE;
    let on_a = Arc::new(Recorder::default());
    let on_b = Arc::new(Recorder {
        slow: Duration::from_secs(60),
        ..Recorder::default()
    });
    let (a, _b, _) = TestServer::start_cluster_ext(on_a, on_b.clone(), |_| {}).await;
    for n in 0..EXT_AT_ONCE + 6 {
        a.state
            .everywhere()
            .ext("licence", json!({"n": n}))
            .await
            .unwrap();
    }
    until("b's extension was told of the gap", 5, || {
        on_b.gaps.load(Ordering::SeqCst) >= 1
    })
    .await;
    assert!(on_b.count() <= EXT_AT_ONCE);
}
