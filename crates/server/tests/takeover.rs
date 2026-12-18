//! Crash takeover (D8): when a node dies, another takes its documents after `dead_after`, with no
//! acknowledged change lost. A crash is [`TestServer::crash`]: the serve task, the node task, the
//! bus and the database connections end at once, with no orderly step. These tests need two nodes
//! on one database and one bus (PostgreSQL).
//!
//! Every test runs with the production `node_dead_after` of 5 s, and the tests of this binary take
//! turns (P12): on one PostgreSQL they would otherwise fence each other's nodes under load.

mod common;

use std::time::Duration;

use common::*;
use oswx_core::Op;
use oswx_server::online::ONLINE_EVERY;
use serde_json::Value;
use tokio::time::Instant;

/// The tests of this binary take turns.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `dead_after` of these tests, in seconds.
const DEAD_AFTER: f64 = 5.0;

/// What a client is given to take a document over: `dead_after` and 2 s (D8).
const TAKEOVER_WITHIN: Duration = Duration::from_secs(7);

fn var(name: &str, v: impl Into<Value>) -> Op {
    set(&["variables", name], v.into())
}

/// Two nodes with the production `dead_after`, a world on the first, a document, and a second
/// editor.
struct Pair {
    a: TestServer,
    b: TestServer,
    world: World,
    doc: String,
    bob: String,
}

async fn pair() -> Pair {
    let (a, b) = TestServer::start_cluster(|s| s.node_dead_after = DEAD_AFTER).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, _) = world.editor(&a, "bob@example.com").await;
    Pair {
        a,
        b,
        world,
        doc,
        bob,
    }
}

/// Connects to `server` as `client`, trying again every 250 ms for as long as it is refused (the
/// document is not yet this node's to open), until `within` has passed since `since`. (A real
/// client's attempt can be held for `RELAY_CONNECT_WAIT` by a holder that does not answer; here an
/// attempt is given up after 2 s.)
async fn welcomed(
    server: &TestServer,
    doc: &str,
    token: &str,
    client: &str,
    since: Instant,
    within: Duration,
) -> (Live, Duration) {
    loop {
        let attempt = tokio::time::timeout(
            Duration::from_secs(2),
            Live::try_connect(server, doc, token, Hello::client(client)),
        )
        .await;
        if let Ok(Ok(live)) = attempt {
            return (live, since.elapsed());
        }
        assert!(
            since.elapsed() < within,
            "not welcomed within {within:?} of the crash"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn lease(server: &TestServer, doc: &str) -> oswx_server::store::RoomLease {
    server
        .state
        .store
        .room_lease(doc)
        .await
        .unwrap()
        .expect("a lease row")
}

/// The change ids of the journal, in seq order, with their seqs.
async fn journal(server: &TestServer, doc: &str) -> Vec<(i64, Option<String>)> {
    server
        .state
        .store
        .changes_between(doc, 0, i64::MAX, 100_000)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.seq, r.change_id))
        .collect()
}

/// A connection to `server` through a fresh [`TcpCut`] to `target`.
async fn through(cut: &TcpCut, server: &TestServer, doc: &str, token: &str, client: &str) -> Live {
    let tcp = tokio::net::TcpStream::connect(cut.base().trim_start_matches("http://"))
        .await
        .expect("the cut carries a connection");
    Live::connect_on(tcp, server, doc, token, Hello::client(client)).await
}

#[tokio::test]
async fn a_crashed_holders_documents_are_taken_over_without_losing_an_acknowledged_change() {
    if !on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let p = pair().await;
    let cut = TcpCut::start(&p.a.base);
    p.a.set_node_address(&cut.base()).await;
    let mut ada = through(&cut, &p.a, &p.doc, &p.world.admin, "ada-takeover-1").await;

    let mut sent = Vec::new();
    for n in 0..20 {
        let change = ada.make_change(ada.seq, vec![var(&format!("acked{n}"), n)]);
        ada.send_change(&change).await;
        ada.outcome(&change.change_id).await.seq();
        sent.push(change);
    }
    // Three more, sent and not waited for.
    let mut unanswered = Vec::new();
    for n in 0..3 {
        let change = ada.make_change(ada.seq, vec![var(&format!("flying{n}"), n)]);
        ada.send_change(&change).await;
        unanswered.push(change);
    }
    let epoch_before = lease(&p.a, &p.doc).await.epoch;

    let t0 = Instant::now();
    cut.cut().await;
    p.a.crash().await;
    let ended = ada.closed().await;
    assert_eq!(ended.0, 1006, "a reset and no close frame: {ended:?}");

    let (mut ada, t1) = welcomed(
        &p.b,
        &p.doc,
        &p.world.admin,
        "ada-takeover-1",
        t0,
        TAKEOVER_WITHIN,
    )
    .await;
    assert!(t1 <= TAKEOVER_WITHIN, "welcomed after {t1:?}");
    // (a's last beat was at most a second before t0, and it counts as dead 5 s after it.)
    assert!(
        t1 >= Duration::from_secs_f64(DEAD_AFTER - 1.0 - 0.5),
        "no node takes a live holder's document: {t1:?}"
    );
    for change in &unanswered {
        let outcome = ada.resend(change).await;
        outcome.seq();
    }

    let rows = journal(&p.b, &p.doc).await;
    let wanted: Vec<&str> = sent
        .iter()
        .chain(&unanswered)
        .map(|c| &*c.change_id)
        .collect();
    for id in &wanted {
        let n = rows
            .iter()
            .filter(|(_, row)| row.as_deref() == Some(*id))
            .count();
        assert_eq!(n, 1, "{id} is in the journal {n} times");
    }
    assert_eq!(rows.len(), 23, "{rows:?}");
    assert!(
        rows.windows(2).all(|w| w[1].0 == w[0].0 + 1),
        "the seqs are contiguous: {rows:?}"
    );
    let row = lease(&p.b, &p.doc).await;
    assert_eq!(row.node_id, p.b.state.node_id, "the lease is b's");
    assert!(row.epoch > epoch_before, "{} > {epoch_before}", row.epoch);
}

#[tokio::test]
async fn a_client_relayed_to_a_crashed_holder_moves_to_the_survivor() {
    if !on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let p = pair().await;
    let cut = TcpCut::start(&p.a.base);
    p.a.set_node_address(&cut.base()).await;
    let mut ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    let mut acknowledged = 0;
    for n in 0..5 {
        ada.change(vec![var(&format!("ada{n}"), n)], vec![], vec![])
            .await
            .seq();
        bob.change(vec![var(&format!("bob{n}"), n)], vec![], vec![])
            .await
            .seq();
        acknowledged += 2;
    }

    let t0 = Instant::now();
    cut.cut().await;
    p.a.crash().await;
    let closed = tokio::time::timeout(Duration::from_secs(2), bob.closed())
        .await
        .expect("bob is closed within 2 s");
    assert_eq!(closed.0, 4410, "{closed:?}");

    let (live, t1) = welcomed(&p.b, &p.doc, &p.bob, "bob-takeover-2", t0, TAKEOVER_WITHIN).await;
    assert!(t1 <= TAKEOVER_WITHIN, "welcomed after {t1:?}");
    assert_eq!(
        live.welcome.seq, acknowledged,
        "every change anyone was told of is there"
    );
    assert_eq!(journal(&p.b, &p.doc).await.len(), acknowledged as usize);
    drop(ada);
}

#[tokio::test]
async fn a_crashed_nodes_lists_and_connections_are_gone_from_the_survivor() {
    if !on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let p = pair().await;
    let other = p.world.document(&p.b, None, Some("Other"), None).await;
    let cut = TcpCut::start(&p.a.base);
    p.a.set_node_address(&cut.base()).await;
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let _bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    // (Held by b itself: its own client.)
    let _eve = Live::connect(&p.b, &other, &p.world.admin).await;

    let listed = async || {
        let (status, body) =
            p.b.get(
                &format!("/api/projects/{}/documents", p.world.project),
                Some(&p.world.admin),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        body.as_array()
            .unwrap()
            .iter()
            .find(|d| d["id"] == p.doc.as_str())
            .expect("the document is listed")["online_count"]
            .as_u64()
            .unwrap()
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while listed().await != 2 {
        assert!(Instant::now() < deadline, "b lists ada and bob");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(p.b.state.hub.gauges().connections, 2, "bob and eve");

    let t0 = Instant::now();
    cut.cut().await;
    p.a.crash().await;
    let within = Duration::from_secs_f64(DEAD_AFTER + ONLINE_EVERY.as_secs_f64() + 1.0);
    while listed().await != 0 || p.b.state.hub.gauges().connections != 1 {
        assert!(
            t0.elapsed() < within,
            "after {:?}: {} listed, {} connections",
            t0.elapsed(),
            listed().await,
            p.b.state.hub.gauges().connections
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(ada);
}

#[tokio::test]
async fn a_crashed_node_says_nothing_to_its_clients() {
    if !on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let p = pair().await;
    let mut ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    p.a.crash().await;
    // A dead process sends no close frame; the socket just stops answering.
    let heard = ada.try_recv(Duration::from_millis(1500)).await;
    assert!(heard.is_none(), "{heard:?}");
    assert_eq!(ada.closed, None, "no close frame");
}

#[tokio::test]
async fn a_relayed_client_of_a_holder_that_goes_silent_is_moved_when_the_holder_leaves_the_live_set()
 {
    if !on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let p = pair().await;
    let cut = TcpCut::start(&p.a.base);
    p.a.set_node_address(&cut.base()).await;
    let ada = Live::connect(&p.a, &p.doc, &p.world.admin).await;
    let mut bob = Live::connect(&p.b, &p.doc, &p.bob).await;
    bob.change(vec![var("bob", 1)], vec![], vec![]).await.seq();

    // A power loss, not a reset: nothing more is copied and no connection is ended.
    let t0 = Instant::now();
    cut.blackhole();
    p.a.crash().await;
    let closed = tokio::time::timeout(Duration::from_secs(8), bob.closed())
        .await
        .expect("bob is closed");
    let closed_after = t0.elapsed();
    assert_eq!(closed.0, 4410, "{closed:?}");

    let (_live, t1) = welcomed(
        &p.b,
        &p.doc,
        &p.bob,
        "bob-takeover-2",
        t0,
        Duration::from_secs(8),
    )
    .await;
    eprintln!(
        "black hole: bob closed after {closed_after:?}, welcomed on b after {t1:?} \
         (D8's target {:?}; RELAY_SILENT_AFTER = {:?})",
        TAKEOVER_WITHIN,
        oswx_server::relay::RELAY_SILENT_AFTER
    );
    // The relay ends when the holder leaves the live set (its row lapses after `dead_after`, and
    // the board's set is refreshed every ONLINE_EVERY), not 8 s after its last frame.
    let limit = Duration::from_secs_f64(DEAD_AFTER + ONLINE_EVERY.as_secs_f64() + 1.0);
    assert!(
        closed_after <= limit,
        "bob was closed after {closed_after:?}, over {limit:?}"
    );
    assert!(
        t1 <= TAKEOVER_WITHIN,
        "welcomed on b after {t1:?}, over D8's 7 s"
    );
    drop(ada);
}
