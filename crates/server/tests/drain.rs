//! A server that is told to stop hands its documents to the others: ready says 503 and its row
//! says `draining` for the grace; then each room writes its snapshot, releases its lease and only
//! then sends its clients elsewhere (4410). The cluster tests need PostgreSQL.

#![allow(clippy::await_holding_lock)]

mod common;

use std::time::{Duration, Instant};

use common::{Hello, Live, TestServer, World, clustered};
use oswx_server::store::NodeRow;

/// The tests of this binary time a stop that lasts seconds, on one PostgreSQL: one at a time (P12).
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

const STOPPING: &str = "this server is stopping; reconnect";

async fn row(server: &TestServer) -> Option<NodeRow> {
    server
        .state
        .store
        .live_nodes(0.0)
        .await
        .unwrap()
        .into_iter()
        .find(|n| n.node_id == server.state.node_id)
}

async fn ready(base: &str) -> u16 {
    reqwest::get(format!("{base}/api/ready"))
        .await
        .map_or(0, |r| r.status().as_u16())
}

/// Connects to `doc` as ada's desktop, trying again until welcomed (at most `secs`).
async fn welcomed_within(server: &TestServer, doc: &str, token: &str, secs: u64) -> Live {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        match Live::try_connect(server, doc, token, Hello::client("ada-desktop")).await {
            Ok(live) => return live,
            Err(refused) => assert!(
                Instant::now() < until,
                "the node never took the connection: {refused:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A cluster of two on PostgreSQL, ada's world on the first, and a document.
async fn cluster(grace: f64) -> Option<(TestServer, TestServer, World, String)> {
    if !common::on_postgres() {
        return None;
    }
    let (a, b) = TestServer::start_cluster(|s| {
        s.drain_grace = grace;
        s.node_dead_after = 5.0;
    })
    .await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    Some((a, b, world, doc))
}

#[tokio::test]
async fn a_draining_node_hands_its_documents_over() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some((mut a, b, world, doc)) = cluster(2.0).await else {
        return;
    };
    let mut ada = Live::connect_with(&a, &doc, &world.admin, Hello::client("ada-desktop")).await;
    for n in 0..10 {
        let (op, _) = ada.add_feature(&format!("f{n}"));
        ada.change(vec![op], vec![], vec![]).await.seq();
    }
    // Her list is on b's board once a's publisher has said so.
    let until = Instant::now() + Duration::from_secs(5);
    while b.state.online_board.get(&doc).is_none() {
        assert!(Instant::now() < until, "a's list never reached b");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (a_base, a_state) = (a.base.clone(), a.state.clone());
    let begun = Instant::now();
    let stop = tokio::spawn(async move {
        a.stop().await;
        a
    });
    // Within 0.5 s: not ready, and the row says so.
    let until = begun + Duration::from_millis(500);
    loop {
        let draining = a_state
            .store
            .live_nodes(0.0)
            .await
            .unwrap()
            .into_iter()
            .any(|n| n.node_id == a_state.node_id && n.state == "draining");
        if draining && ready(&a_base).await == 503 {
            break;
        }
        assert!(Instant::now() < until, "a never said it was draining");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Her next change is still accepted.
    let (op, _) = ada.add_feature("during the grace");
    ada.change(vec![op], vec![], vec![]).await.seq();
    // Closed 4410 after the grace.
    let closed = tokio::time::timeout(Duration::from_secs(4), ada.closed())
        .await
        .expect("closed within 4 s of the stop");
    let at = begun.elapsed();
    assert_eq!(closed, (4410, STOPPING.to_owned()));
    assert!(
        at >= Duration::from_secs(2),
        "closed after the grace: {at:?}"
    );
    assert!(at <= Duration::from_secs(4), "closed in time: {at:?}");
    // The document is free by now: she is welcomed by b at once, with every change.
    let last = ada.seq;
    let closed_at = Instant::now();
    let again = welcomed_within(&b, &doc, &world.admin, 1).await;
    assert!(closed_at.elapsed() < Duration::from_secs(1));
    assert_eq!(again.welcome.seq, last);
    assert_eq!(again.welcome.seq, 11);
    // (b holds it: a's lease is gone.)
    let lease = b.state.store.room_lease(&doc).await.unwrap();
    assert_eq!(lease.map(|l| l.node_id), Some(b.state.node_id.clone()));
    let a = tokio::time::timeout(Duration::from_secs(12), stop)
        .await
        .expect("the stop ends inside drain_grace + shutdown_timeout")
        .unwrap();
    assert!(begun.elapsed() < Duration::from_secs_f64(2.0 + a.state.settings.shutdown_timeout));
    let stopped_at = Instant::now();
    // (`live_nodes` lists every row that is not `stopped`, `draining` ones included.)
    assert!(
        row(&a).await.is_none(),
        "a's row is stopped (not in the live list)"
    );
    let nodes = a.state.store.live_nodes(0.0).await.unwrap();
    assert!(nodes.iter().all(|n| n.node_id != a.state.node_id));
    // b's board has nothing from a within a second of the stop's end.
    while b.state.online_board.get(&doc).is_some() {
        assert!(
            stopped_at.elapsed() < Duration::from_secs(1),
            "a's list is still on b's board"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(again);
}

#[tokio::test]
async fn a_draining_node_opens_no_new_room() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some((a, b, world, d)) = cluster(5.0).await else {
        return;
    };
    // D is held by a; E by nobody.
    let _held = Live::connect(&a, &d, &world.admin).await;
    let e = world.document(&a, None, None, None).await;
    let mut a = a;
    let (a_state, a_base) = (a.state.clone(), a.base.clone());
    let stop = tokio::spawn(async move {
        a.stop().await;
        a
    });
    let until = Instant::now() + Duration::from_secs(1);
    while ready(&a_base).await != 503 {
        assert!(Instant::now() < until, "a never drained");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The client of a for E is moved at once, and no lease of a's appears.
    let started = Instant::now();
    let refused = Live::try_connect_at(&a_base, &e, &world.admin, Hello::client("ada-desktop"))
        .await
        .err()
        .expect("a draining node opens no room");
    assert_eq!(refused.code(), "moved");
    assert_eq!(refused.close, Some(4410));
    assert_eq!(
        refused.error.as_ref().map(|(_, m)| m.as_str()),
        Some(STOPPING)
    );
    assert!(started.elapsed() < Duration::from_secs(1));
    let lease = a_state.store.room_lease(&e).await.unwrap();
    assert!(lease.is_none_or(|l| l.node_id != a_state.node_id));
    // On b the same client is welcomed by b's own room.
    let on_b = Live::connect(&b, &e, &world.admin).await;
    let lease = b.state.store.room_lease(&e).await.unwrap();
    assert_eq!(lease.map(|l| l.node_id), Some(b.state.node_id.clone()));
    // A client of a for D, held by a, is welcomed.
    let _again = Live::try_connect_at(&a_base, &d, &world.admin, Hello::client("ada-laptop"))
        .await
        .expect("a document a draining node holds is still served");
    drop(on_b);
    stop.await.unwrap();
}

#[tokio::test]
async fn a_document_still_held_by_a_draining_node_is_relayed_to_it() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some((mut a, b, world, doc)) = cluster(5.0).await else {
        return;
    };
    let (bob, _) = world.editor(&a, "bob@example.com").await;
    let _ada = Live::connect(&a, &doc, &world.admin).await;
    let a_base = a.base.clone();
    let a_state = a.state.clone();
    let stop = tokio::spawn(async move {
        a.stop().await;
        a
    });
    let until = Instant::now() + Duration::from_secs(1);
    while ready(&a_base).await != 503 {
        assert!(Instant::now() < until, "a never drained");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Bob's socket lands on b, which relays it to a (draining counts as alive).
    let mut bob = Live::connect(&b, &doc, &bob).await;
    let (op, _) = bob.add_feature("by bob");
    bob.change(vec![op], vec![], vec![]).await.seq();
    // (a still holds the document, and b opened no room of its own for it.)
    let lease = a_state.store.room_lease(&doc).await.unwrap();
    assert_eq!(lease.map(|l| l.node_id), Some(a_state.node_id.clone()));
    assert!(b.state.hub.loaded(&doc).is_none());
    drop(bob);
    stop.await.unwrap();
}

#[tokio::test]
async fn a_change_in_flight_at_the_drain_lands_once() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !common::on_postgres() {
        return;
    }
    let (mut a, flaky) = TestServer::start_flaky(|s| {
        clustered(s);
        s.drain_grace = 0.0;
    })
    .await;
    let b = a.second_node(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let mut ada = Live::connect_with(&a, &doc, &world.admin, Hello::client("ada-desktop")).await;
    flaky.commit_delay(Duration::from_millis(500));
    let (op, _) = ada.add_feature("in flight");
    let x = ada.make_change(ada.seq, vec![op]);
    ada.send_change(&x).await;
    // X is decided and waits for the journal (the commit is delayed) when the stop begins.
    let until = Instant::now() + Duration::from_secs(5);
    while a.room_status(&doc).await.tentative < 1 {
        assert!(Instant::now() < until, "X never waited for the journal");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let begun = Instant::now();
    let stop = tokio::spawn(async move {
        a.stop().await;
        a
    });
    // The drain settles the journal's answer: X is acknowledged, then she is closed, well before
    // the 5 s a room would wait for an answer it no longer settles.
    let closed = ada.closed().await;
    let at = begun.elapsed();
    assert_eq!(closed.0, 4410, "{closed:?}");
    assert!(at < Duration::from_secs(2), "closed after {at:?}");
    let acknowledged = ada.seen.iter().any(|m| {
        matches!(m, oswx_core::wire::ServerMsg::Accepted { change_id, .. }
            if **change_id == *x.change_id)
    });
    assert!(acknowledged, "X was acknowledged before her close");
    let _a = stop.await.unwrap();
    // She resends X to b: answered accepted, and written once.
    let mut again = welcomed_within(&b, &doc, &world.admin, 5).await;
    let outcome = again.resend(&x).await;
    let seq = outcome.seq();
    let rows = b
        .state
        .store
        .changes_between(&doc, 0, i64::MAX, 1000)
        .await
        .unwrap();
    let mine = rows
        .iter()
        .filter(|r| r.change_id.as_deref() == Some(&*x.change_id))
        .count();
    assert_eq!(mine, 1, "X is in the document exactly once");
    let seqs: Vec<i64> = rows.iter().map(|r| r.seq).collect();
    assert_eq!(
        seqs,
        (1..=i64::try_from(seqs.len()).unwrap()).collect::<Vec<_>>()
    );
    assert!(i64::try_from(seq).unwrap() <= i64::try_from(seqs.len()).unwrap());
}

#[tokio::test]
async fn one_server_stops_as_before() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut server = TestServer::start_custom(|s| s.drain_grace = 5.0, |_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    let state = server.state.clone();
    let begun = Instant::now();
    let stop = tokio::spawn(async move {
        server.stop().await;
        server
    });
    let closed = tokio::time::timeout(Duration::from_secs(1), ada.closed())
        .await
        .expect("closed within 1 s");
    assert_eq!(closed.0, 1001, "{closed:?}");
    // (Never said draining, so never answered 503 for it: the server drained nothing.)
    assert!(!state.hub.is_draining() && !state.cluster.is_draining());
    let _server = stop.await.unwrap();
    let took = begun.elapsed();
    assert!(took < Duration::from_secs(2), "the stop took {took:?}");
}

/// A node registering again as the drain begins: its row was built before the drain (it said `live`),
/// and is written after the drain's own write of `draining`. Once the drain has returned, no row
/// of the node says `live` again.
#[tokio::test]
async fn a_registration_in_flight_at_the_drain_does_not_write_live_after_it() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !common::on_postgres() {
        return;
    }
    let (server, flaky) = TestServer::start_flaky_full(
        |s| {
            clustered(s);
            s.node_dead_after = 5.0;
        },
        common::new_journal,
        |_| {},
    )
    .await;
    let until = Instant::now() + Duration::from_secs(5);
    while row(&server).await.is_none() {
        assert!(Instant::now() < until, "the node never registered");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The row is marked stopped (by someone else): the node's next beat finds it lapsed and
    // registers again, and the registration waits at the gate, its row built as `live`.
    flaky.refresh_gate.shut();
    server
        .state
        .store
        .set_node_state(&server.state.node_id, "stopped")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), flaky.refresh_gate.until_waiting(1))
        .await
        .expect("the node registers again");
    // The drain begins meanwhile, and the registration goes on a moment after.
    let state = server.state.clone();
    let drain = tokio::spawn(async move { state.begin_drain().await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    flaky.refresh_gate.open();
    assert!(drain.await.unwrap());
    // (The registration lands now, if it was not waited for: look for `live` for a while.)
    let until = Instant::now() + Duration::from_millis(1_500);
    let mut seen = Vec::new();
    while Instant::now() < until {
        if let Some(r) = row(&server).await {
            seen.push(r.state);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        seen.iter().any(|s| s == "draining") && seen.iter().all(|s| s == "draining"),
        "the row said {:?}",
        seen.iter().collect::<std::collections::BTreeSet<_>>()
    );
}
