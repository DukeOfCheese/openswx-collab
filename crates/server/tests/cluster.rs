//! Several server nodes sharing one database: who holds a document's room lease.

mod common;

use std::time::{Duration, Instant};

use common::{
    FakeNode, Hello, Live, LogCapture, TestServer, World, clustered, new_journal, set_depth, world,
};
use oswx_server::bus::LocalBus;
use oswx_server::cluster::{Cluster, ClusterTiming, may_start};
use oswx_server::config::Settings;
use oswx_server::lease::{HeldElsewhere, acquire, release};
use oswx_server::store::Store;
use oswx_server::store::{NodeRow, RoomLease};
use serde_json::json;
use std::sync::Arc;

const DEAD_AFTER: f64 = 5.0;

fn node(id: &str, state: &str, seen_at: f64) -> NodeRow {
    NodeRow {
        node_id: id.into(),
        address: format!("http://{id}.example:8787"),
        state: state.into(),
        started_at: seen_at,
        seen_at,
        dead_after: DEAD_AFTER,
    }
}

async fn setup() -> (TestServer, String) {
    let (server, world) = setup_world().await;
    let doc = world.document(&server, None, None, None).await;
    (server, doc)
}

/// A server whose node task never runs: the tests of the guard and of the leases play the other
/// nodes (and this one) by hand.
async fn start_quiet() -> TestServer {
    TestServer::start_custom(|_| {}, |s| s.cluster.mark_started()).await
}

async fn setup_world() -> (TestServer, World) {
    let server = start_quiet().await;
    let world = World::new(&server).await.unwrap();
    (server, world)
}

async fn lease_row(server: &TestServer, doc: &str) -> RoomLease {
    server
        .state
        .store
        .room_lease(doc)
        .await
        .unwrap()
        .expect("a lease row")
}

#[tokio::test]
async fn a_live_holder_keeps_its_document() {
    let (server, doc) = setup().await;
    let store = server.state.store.as_ref();
    let now = 1_000.0;
    store
        .register_node(&node("other", "live", now))
        .await
        .unwrap();
    assert_eq!(
        acquire(store, &doc, "other", now, DEAD_AFTER)
            .await
            .unwrap(),
        1
    );

    let refused = acquire(store, &doc, &server.state.node_id, now, DEAD_AFTER)
        .await
        .unwrap_err();
    assert_eq!(
        refused.downcast_ref::<HeldElsewhere>(),
        Some(&HeldElsewhere {
            node_id: "other".into(),
            address: "http://other.example:8787".into(),
        })
    );
    let row = lease_row(&server, &doc).await;
    assert_eq!((row.node_id.as_str(), row.epoch), ("other", 1));
}

#[tokio::test]
async fn a_dead_or_stopped_holder_gives_its_document_up() {
    let (server, doc) = setup().await;
    let store = server.state.store.as_ref();
    let me = server.state.node_id.clone();
    let now = 1_000.0;
    // Seen longer ago than `dead_after`.
    store
        .register_node(&node("other", "live", now - 6.0))
        .await
        .unwrap();
    assert_eq!(
        acquire(store, &doc, "other", now, DEAD_AFTER)
            .await
            .unwrap(),
        1
    );
    assert_eq!(acquire(store, &doc, &me, now, DEAD_AFTER).await.unwrap(), 2);

    // Stopped, though seen just now.
    store
        .register_node(&node("other", "live", now))
        .await
        .unwrap();
    assert_eq!(
        acquire(store, &doc, "other", now, DEAD_AFTER)
            .await
            .unwrap(),
        3
    );
    store.set_node_state("other", "stopped").await.unwrap();
    assert_eq!(acquire(store, &doc, &me, now, DEAD_AFTER).await.unwrap(), 4);
    assert_eq!(lease_row(&server, &doc).await.node_id, me);
}

#[tokio::test]
async fn a_holder_with_no_node_row_is_dead() {
    let (server, doc) = setup().await;
    let store = server.state.store.as_ref();
    let me = server.state.node_id.clone();
    assert_eq!(
        acquire(store, &doc, "ghost", 1_000.0, DEAD_AFTER)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        acquire(store, &doc, &me, 1_000.0, DEAD_AFTER)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn a_released_lease_is_free() {
    let (server, doc) = setup().await;
    let store = server.state.store.as_ref();
    let now = 1_000.0;
    store
        .register_node(&node("other", "live", now))
        .await
        .unwrap();
    assert_eq!(
        acquire(store, &doc, "other", now, DEAD_AFTER)
            .await
            .unwrap(),
        1
    );
    assert!(release(store, &doc, "other", 1).await.unwrap());
    assert_eq!(lease_row(&server, &doc).await.node_id, "");
    assert_eq!(
        acquire(store, &doc, &server.state.node_id, now, DEAD_AFTER)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn releasing_an_older_epoch_changes_nothing() {
    let (server, doc) = setup().await;
    let store = server.state.store.as_ref();
    let me = server.state.node_id.clone();
    assert_eq!(
        acquire(store, &doc, &me, 1_000.0, DEAD_AFTER)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        acquire(store, &doc, &me, 1_000.0, DEAD_AFTER)
            .await
            .unwrap(),
        2
    );
    assert!(!release(store, &doc, &me, 1).await.unwrap());
    let row = lease_row(&server, &doc).await;
    assert_eq!((row.node_id.as_str(), row.epoch), (me.as_str(), 2));
    assert!(!release(store, &doc, "other", 2).await.unwrap());
    assert_eq!(lease_row(&server, &doc).await.node_id, me);
}

#[tokio::test]
async fn two_acquires_at_once_leave_one_holder() {
    if !common::on_postgres() {
        return;
    }
    let (server, world) = setup_world().await;
    let store = server.state.store.as_ref();
    let now = 1_000.0;
    for id in ["a", "b"] {
        store.register_node(&node(id, "live", now)).await.unwrap();
    }
    for _ in 0..50 {
        let doc = world.document(&server, None, None, None).await;
        let (a, b) = tokio::join!(
            acquire(store, &doc, "a", now, DEAD_AFTER),
            acquire(store, &doc, "b", now, DEAD_AFTER)
        );
        let refused = |r: &anyhow::Result<u64>| {
            r.as_ref()
                .err()
                .is_some_and(|e| e.downcast_ref::<HeldElsewhere>().is_some())
        };
        assert!(
            a.is_ok() != b.is_ok() && (refused(&a) || refused(&b)),
            "{a:?} {b:?}"
        );
    }
}

async fn wait_unloaded(server: &TestServer, doc: &str) {
    let until = Instant::now() + Duration::from_secs(10);
    while server.state.hub.loaded(doc).is_some() {
        assert!(Instant::now() < until, "the room never unloaded");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_document_held_by_a_live_node_is_answered_moved() {
    let server = TestServer::start_with(|s| s.room_idle = 0.2).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let store = server.state.store.as_ref();
    let now = server.state.cluster.timing().clock.now();
    store
        .register_node(&node("other", "live", now))
        .await
        .unwrap();
    acquire(store, &doc, "other", now, DEAD_AFTER)
        .await
        .unwrap();

    let refused = Live::try_connect(&server, &doc, &world.admin, Hello::client("ada-desktop"))
        .await
        .err()
        .expect("refused");
    assert_eq!(refused.code(), "moved");
    assert_eq!(refused.close, Some(4410));
    let (status, _) = server
        .post(
            &format!("/api/documents/{doc}/restore"),
            Some(&world.admin),
            json!({"seq": 0}),
        )
        .await;
    assert_eq!(status.as_u16(), 503);

    store.set_node_state("other", "stopped").await.unwrap();
    let live = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    assert_eq!(server.room_status(&doc).await.epoch, 2);
    live.close().await;
}

#[tokio::test]
async fn an_idle_room_gives_its_lease_back() {
    let server = TestServer::start_with(|s| s.room_idle = 0.2).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    a.change(vec![set_depth(1)], vec![], vec![]).await;
    let epoch = lease_row(&server, &doc).await.epoch;
    a.close().await;
    wait_unloaded(&server, &doc).await;
    // (`loaded` stops answering once the room begins to unload; the release comes at its end.)
    let until = Instant::now() + Duration::from_secs(10);
    while !lease_row(&server, &doc).await.node_id.is_empty() {
        assert!(Instant::now() < until, "the lease was never released");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let row = lease_row(&server, &doc).await;
    assert_eq!(row.node_id, "");
    assert_eq!(row.epoch, epoch as i64);
}

#[tokio::test]
async fn a_closed_server_gives_its_leases_back() {
    let (server, world) = world().await;
    let doc = world.document(&server, None, None, None).await;
    let live = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    assert_eq!(lease_row(&server, &doc).await.node_id, server.state.node_id);
    let server = server.restart().await;
    assert_eq!(lease_row(&server, &doc).await.node_id, "");
    drop(live);
}

#[tokio::test]
async fn a_room_that_ends_after_its_successor_opened_keeps_the_successors_lease() {
    let (server, flaky) = TestServer::start_flaky_full(|_| {}, new_journal, |_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    assert_eq!(a.change(vec![set_depth(1)], vec![], vec![]).await.seq(), 1);
    let epoch = server.room_status(&doc).await.epoch;
    let me = server.state.node_id.clone();
    // The old room's release waits; meanwhile this node takes the document again (its own second
    // load), which stops the old room.
    flaky.release_gate.shut();
    let taken = acquire(
        server.state.store.as_ref(),
        &doc,
        &me,
        server.state.cluster.timing().clock.now(),
        DEAD_AFTER,
    )
    .await
    .unwrap();
    assert_eq!(taken, epoch + 1);
    let change = a.make_change(1, vec![set_depth(2)]);
    a.send_change(&change).await;
    assert_eq!(a.closed().await.0, 4410);
    flaky.release_gate.until_waiting(1).await;
    // The successor room opens (epoch + 2) while the old room still has to release.
    let a2 = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    assert_eq!(server.room_status(&doc).await.epoch, epoch + 2);
    flaky.release_gate.open();
    let until = Instant::now() + Duration::from_secs(10);
    while flaky
        .releases_done
        .load(std::sync::atomic::Ordering::SeqCst)
        == 0
    {
        assert!(Instant::now() < until, "the old room never released");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let row = lease_row(&server, &doc).await;
    assert_eq!(
        (row.node_id.as_str(), row.epoch),
        (me.as_str(), (epoch + 2) as i64)
    );
    a2.close().await;
}

// The start guard.

/// The timing of these tests: a beat every 50 ms, dead after half a second.
fn quick() -> ClusterTiming {
    let mut timing = ClusterTiming::for_dead_after(0.5);
    timing.heartbeat_every = Duration::from_millis(50);
    timing
}

/// Registers `id` (with `dead_after`) and keeps it beating every 50 ms until the task is aborted.
async fn beating(
    store: &Arc<dyn Store>,
    timing: &ClusterTiming,
    id: &str,
    dead_after: f64,
) -> tokio::task::JoinHandle<()> {
    let now = timing.clock.now();
    let mut row = node(id, "live", now);
    row.dead_after = dead_after;
    store.register_node(&row).await.unwrap();
    let (store, clock, id) = (store.clone(), timing.clock.clone(), id.to_owned());
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = store.heartbeat_node(&id, &clock, 1e12).await;
        }
    })
}

fn cluster_settings() -> Settings {
    Settings {
        database_url: "postgres://u:p@db.invalid/x".into(),
        cluster_secret: "s".repeat(32),
        node_address: "http://second.example:8787".into(),
        ..Settings::default()
    }
}

async fn live_ids(store: &Arc<dyn Store>, timing: &ClusterTiming) -> Vec<String> {
    let alive_since = timing.clock.now() - 60.0;
    let mut ids: Vec<_> = store
        .live_nodes(alive_since)
        .await
        .unwrap()
        .into_iter()
        .map(|n| n.node_id)
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn a_second_server_on_the_same_sqlite_database_is_refused() {
    if common::on_postgres() {
        return;
    }
    let server = start_quiet().await;
    let store = server.state.store.clone();
    let timing = quick();
    let first = beating(&store, &timing, "first", timing.dead_after).await;
    let refused = may_start(store.as_ref(), &Settings::default(), "second", &timing)
        .await
        .unwrap_err()
        .to_string();
    first.abort();
    assert!(refused.contains("first"), "{refused}");
    assert!(
        refused.contains("a SQLite database takes one server"),
        "{refused}"
    );
    assert_eq!(live_ids(&store, &timing).await, ["first"]);
}

#[tokio::test]
async fn a_crashed_servers_row_only_delays_a_start() {
    let server = start_quiet().await;
    let store = server.state.store.clone();
    let timing = quick();
    let mut crashed = node("crashed", "live", timing.clock.now());
    crashed.dead_after = timing.dead_after;
    store.register_node(&crashed).await.unwrap();
    let begun = Instant::now();
    may_start(store.as_ref(), &Settings::default(), "second", &timing)
        .await
        .unwrap();
    let took = begun.elapsed();
    assert!(took >= Duration::from_millis(400), "{took:?}");
    assert!(took <= Duration::from_secs(3), "{took:?}");
    assert_eq!(live_ids(&store, &timing).await, ["crashed", "second"]);
}

#[tokio::test]
async fn several_servers_need_the_secret() {
    if !common::on_postgres() {
        return;
    }
    let server = start_quiet().await;
    let store = server.state.store.clone();
    let timing = quick();
    let first = beating(&store, &timing, "first", timing.dead_after).await;

    let mut no_secret = cluster_settings();
    no_secret.cluster_secret.clear();
    let refused = may_start(store.as_ref(), &no_secret, "second", &timing)
        .await
        .unwrap_err()
        .to_string();
    assert!(refused.contains("first"), "{refused}");
    assert!(
        refused.contains("OSWX_COLLAB_CLUSTER_SECRET")
            && refused.contains("OSWX_COLLAB_NODE_ADDRESS"),
        "{refused}"
    );
    assert_eq!(live_ids(&store, &timing).await, ["first"]);

    may_start(store.as_ref(), &cluster_settings(), "second", &timing)
        .await
        .unwrap();
    first.abort();
    assert_eq!(live_ids(&store, &timing).await, ["first", "second"]);
    let nodes = store.live_nodes(timing.clock.now() - 60.0).await.unwrap();
    let first_row = nodes.iter().find(|n| n.node_id == "first").unwrap();
    assert_eq!(first_row.dead_after, 0.5);
    let second_row = nodes.iter().find(|n| n.node_id == "second").unwrap();
    assert_eq!(second_row.address, "http://second.example:8787");
}

#[tokio::test]
async fn a_node_with_another_dead_after_is_refused() {
    if !common::on_postgres() {
        return;
    }
    let server = start_quiet().await;
    let store = server.state.store.clone();
    let timing = quick();
    let first = beating(&store, &timing, "first", 7.0).await;
    let begun = Instant::now();
    let refused = may_start(store.as_ref(), &cluster_settings(), "second", &timing)
        .await
        .unwrap_err()
        .to_string();
    first.abort();
    assert!(begun.elapsed() < Duration::from_millis(300));
    assert!(
        refused.contains("OSWX_COLLAB_NODE_DEAD_AFTER=7"),
        "{refused}"
    );
    assert!(refused.contains("first"), "{refused}");
    assert_eq!(live_ids(&store, &timing).await, ["first"]);
}

// The heartbeat and fencing.

/// A manual cluster clock and a beat every 50 ms.
fn manual_cluster(state: &mut oswx_server::AppState) -> oswx_server::clock::Clock {
    let clock = oswx_server::clock::Clock::manual(1_000_000.0);
    let mut timing = ClusterTiming::for_dead_after(DEAD_AFTER);
    timing.clock = clock.clone();
    timing.heartbeat_every = Duration::from_millis(50);
    state.cluster = Cluster::new(state.cluster.bus().clone(), timing);
    clock
}

/// The settings of a server that shares its database with others (a cluster secret and an
/// address): only such a node fences itself for a slow or failing heartbeat.
fn shared(s: &mut Settings) {
    s.cluster_secret = "s".repeat(32);
    s.node_address = "http://first.example:8787".into();
}

async fn own_row(server: &TestServer) -> Option<NodeRow> {
    server
        .state
        .store
        .live_nodes(0.0)
        .await
        .unwrap()
        .into_iter()
        .find(|n| n.node_id == server.state.node_id)
}

/// Waits (at most `secs`) until the node's row satisfies `ok`.
async fn row_where(server: &TestServer, secs: u64, ok: impl Fn(&NodeRow) -> bool) -> NodeRow {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        if let Some(row) = own_row(server).await
            && ok(&row)
        {
            return row;
        }
        assert!(Instant::now() < until, "the node's row never came right");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn closed_within(live: &mut Live, secs: u64) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(secs), live.closed())
        .await
        .expect("the socket was closed in time")
}

/// The epoch of the lease row of `doc`, 0 where there is none.
async fn lease_epoch(server: &TestServer, doc: &str) -> i64 {
    server
        .state
        .store
        .room_lease(doc)
        .await
        .unwrap()
        .map_or(0, |l| l.epoch)
}

/// A connection to `doc` is refused: the node is out of place (4410, `moved`).
async fn refused_as_moved(server: &TestServer, doc: &str, token: &str) {
    let refused = Live::try_connect(server, doc, token, Hello::client("ada-desktop"))
        .await
        .err()
        .expect("a node out of place opens nothing");
    assert_eq!(refused.code(), "moved");
    assert_eq!(refused.close, Some(4410));
}

/// Connects to `doc`, trying again until it is welcomed (at most `secs`).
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

#[tokio::test]
async fn a_node_beats_while_it_runs_and_stops_when_it_ends() {
    let server = TestServer::start().await;
    let old = server.state.node_id.clone();
    let row = row_where(&server, 1, |_| true).await;
    assert_eq!(row.state, "live");
    let server = server.restart().await;
    assert_ne!(server.state.node_id, old);
    let nodes = server.state.store.live_nodes(0.0).await.unwrap();
    assert!(
        nodes.iter().all(|n| n.node_id != old),
        "the old node's row is stopped"
    );
    row_where(&server, 1, |_| true).await;
}

#[tokio::test]
async fn a_node_whose_row_lapsed_fences_and_comes_back() {
    let mut clock = None;
    let server = TestServer::start_custom(shared, |s| {
        clock = Some(manual_cluster(s));
    })
    .await;
    let clock = clock.unwrap();
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    let epoch = lease_row(&server, &doc).await.epoch;
    let before = row_where(&server, 2, |_| true).await.seen_at;
    // (Past `dead_after` (5 s): on SQLite a row is lapsed only then.)
    clock.advance(6.0);
    assert_eq!(closed_within(&mut live, 2).await.0, 4410);
    let row = row_where(&server, 2, |r| r.seen_at >= before + 6.0).await;
    assert_eq!(row.state, "live");
    let again = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    assert_eq!(lease_row(&server, &doc).await.epoch, epoch + 1);
    again.close().await;
}

#[tokio::test]
async fn a_node_whose_heartbeats_fail_fences_and_recovers() {
    // (A database that takes one server (SQLite, or PostgreSQL without a cluster secret) never
    // fences its node for a slow or failing heartbeat: see `a_one_server_node_keeps_its_rooms`.)
    if !common::on_postgres() {
        return;
    }
    let mut clock = None;
    let (server, flaky) = TestServer::start_flaky_full(shared, new_journal, |s| {
        clock = Some(manual_cluster(s));
    })
    .await;
    let clock = clock.unwrap();
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    let before = row_where(&server, 2, |_| true).await.seen_at;
    let epoch = lease_epoch(&server, &doc).await;
    flaky.fail_heartbeats(true);
    clock.advance(2.0);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), live.closed())
            .await
            .is_err(),
        "no close before the node has gone unseen for 3 s"
    );
    clock.advance(1.5);
    assert_eq!(closed_within(&mut live, 2).await.0, 4410);
    // A node out of place opens nothing: during the outage a connection is refused, and no lease
    // is written (another node may hold the document by now).
    refused_as_moved(&server, &doc, &world.admin).await;
    assert_eq!(lease_epoch(&server, &doc).await, epoch);
    flaky.fail_heartbeats(false);
    let row = row_where(&server, 2, |r| r.seen_at >= before + 3.5).await;
    assert_eq!(row.state, "live");
    welcomed_within(&server, &doc, &world.admin, 5)
        .await
        .close()
        .await;
}

#[tokio::test]
async fn a_node_whose_heartbeats_hang_fences_and_recovers() {
    // (A database that takes one server (SQLite, or PostgreSQL without a cluster secret) never
    // fences its node for a slow or failing heartbeat: see `a_one_server_node_keeps_its_rooms`.)
    if !common::on_postgres() {
        return;
    }
    let mut clock = None;
    let (server, flaky) = TestServer::start_flaky_full(shared, new_journal, |s| {
        clock = Some(manual_cluster(s));
    })
    .await;
    let clock = clock.unwrap();
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    let before = row_where(&server, 2, |_| true).await.seen_at;
    let epoch = lease_epoch(&server, &doc).await;
    flaky.hang_heartbeats(true);
    clock.advance(2.0);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), live.closed())
            .await
            .is_err(),
        "no close before the node has gone unseen for 3 s"
    );
    clock.advance(1.5);
    // (The call never answers: the fence does not wait for it.)
    assert_eq!(closed_within(&mut live, 2).await.0, 4410);
    refused_as_moved(&server, &doc, &world.admin).await;
    assert_eq!(lease_epoch(&server, &doc).await, epoch);
    flaky.hang_heartbeats(false);
    let row = row_where(&server, 4, |r| r.seen_at >= before + 3.5).await;
    assert_eq!(row.state, "live");
    welcomed_within(&server, &doc, &world.admin, 5)
        .await
        .close()
        .await;
}

/// A node on a database that takes one server (SQLite, or PostgreSQL without a cluster secret)
/// keeps its rooms through a failing or hanging heartbeat, and closes them only when its row
/// lapses (after `dead_after`).
async fn a_one_server_node_keeps_its_rooms() {
    let mut clock = None;
    let (server, flaky) = TestServer::start_flaky_full(
        |_| {},
        new_journal,
        |s| {
            clock = Some(manual_cluster(s));
        },
    )
    .await;
    let clock = clock.unwrap();
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&server, 2, |_| true).await;
    for hang in [false, true] {
        flaky.fail_heartbeats(!hang);
        flaky.hang_heartbeats(hang);
        clock.advance(4.0);
        // (Past the 3 s a node on a shared database has in hand, and a real second to try.)
        assert!(
            tokio::time::timeout(Duration::from_millis(1200), live.closed())
                .await
                .is_err(),
            "a slow or failing heartbeat fenced a one-server node (hang: {hang})"
        );
    }
    // A lapsed row does fence (there the others may have taken the leases). (Real seconds to
    // spare: a whole workspace's tests run beside it.)
    flaky.fail_heartbeats(false);
    flaky.hang_heartbeats(false);
    assert_eq!(closed_within(&mut live, 10).await.0, 4410);
}

#[tokio::test]
async fn a_sqlite_node_whose_heartbeats_fail_or_hang_keeps_its_rooms() {
    if common::on_postgres() {
        return;
    }
    a_one_server_node_keeps_its_rooms().await;
}

#[tokio::test]
async fn a_postgres_node_without_a_secret_whose_heartbeats_fail_or_hang_keeps_its_rooms() {
    // (Without OSWX_COLLAB_CLUSTER_SECRET no second server may start on the database, as on
    // SQLite.)
    if !common::on_postgres() {
        return;
    }
    a_one_server_node_keeps_its_rooms().await;
}

#[tokio::test]
async fn a_busy_journal_does_not_fence_the_node() {
    let mut timing_set = false;
    let server = TestServer::start_custom(shared, |s| {
        let mut timing = ClusterTiming::for_dead_after(4.0);
        timing.heartbeat_every = Duration::from_millis(50);
        s.cluster = Cluster::new(s.cluster.bus().clone(), timing);
        timing_set = true;
    })
    .await;
    assert!(timing_set);
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&server, 2, |_| true).await;
    // Every connection of the journal is held (on SQLite: the one writer) for longer than the
    // 2 s the node has in hand.
    let mut held = vec![server.state.store.begin_journal().await.unwrap()];
    if common::on_postgres() {
        held.push(server.state.store.begin_journal().await.unwrap());
    }
    let beaten = if common::on_postgres() {
        row_where(&server, 2, |_| true).await.seen_at
    } else {
        0.0
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(3000), live.closed())
            .await
            .is_err(),
        "a busy journal fenced the node"
    );
    if common::on_postgres() {
        // (The node's heartbeats have their own connection.)
        let row = row_where(&server, 2, |_| true).await;
        assert!(row.seen_at > beaten + 2.0, "{} {}", row.seen_at, beaten);
    }
    for tx in held {
        tx.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn a_sqlite_writer_held_past_the_fence_time_does_not_fence() {
    if common::on_postgres() {
        return;
    }
    let server = TestServer::start_custom(
        |_| {},
        |s| {
            // (2 s in hand, and 4 s until the row is taken for lapsed.)
            let mut timing = ClusterTiming::for_dead_after(4.0);
            timing.heartbeat_every = Duration::from_millis(50);
            s.cluster = Cluster::new(s.cluster.bus().clone(), timing);
        },
    )
    .await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&server, 2, |_| true).await;
    // The one writer is held for 3 s (an upload, a purge): longer than the node has in hand,
    // shorter than `dead_after`. The first heartbeat after it finds the row 3 s old.
    let held = server.state.store.begin_journal().await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    held.rollback().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), live.closed())
            .await
            .is_err(),
        "a writer held for 3 s fenced a SQLite node"
    );
}

#[tokio::test]
async fn a_slow_commit_does_not_lengthen_what_the_node_has_in_hand() {
    if !common::on_postgres() {
        return;
    }
    let (server, flaky) = TestServer::start_flaky_full(shared, new_journal, |s| {
        let mut timing = ClusterTiming::for_dead_after(4.0);
        timing.heartbeat_every = Duration::from_millis(50);
        s.cluster = Cluster::new(s.cluster.bus().clone(), timing);
    })
    .await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    // Every heartbeat reads its time, and shows 0.8 s later.
    flaky.slow_heartbeat_commits(Duration::from_millis(800));
    let mut seen = row_where(&server, 3, |_| true).await.seen_at;
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        let row = row_where(&server, 3, |_| true).await;
        if row.seen_at != seen {
            break;
        }
        seen = row.seen_at;
        assert!(Instant::now() < until, "the row never changed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    flaky.hang_heartbeats(true);
    assert_eq!(closed_within(&mut live, 6).await.0, 4410);
    let fenced_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let last = row_where(&server, 3, |_| true).await.seen_at;
    // The others count from the time the row shows: the node is out by then (2 s in hand), not
    // 0.8 s later.
    assert!(
        fenced_at <= last + 2.0 + 0.4,
        "fenced {:.2} s after the last seen_at",
        fenced_at - last
    );
    flaky.hang_heartbeats(false);
}

#[tokio::test]
async fn a_room_that_loaded_across_a_fence_is_loaded_again() {
    let (server, flaky) =
        TestServer::start_flaky_full(|_| {}, new_journal, |s| s.cluster.mark_started()).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    flaky.snapshot_gate.shut();
    let opening = {
        let (state, doc) = (server.state.clone(), doc.clone());
        tokio::spawn(async move { state.hub.open(&state, &doc).await })
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        flaky.snapshot_gate.until_waiting(1),
    )
    .await
    .expect("the load reached the gate");
    assert_eq!(server.state.hub.fence("reconnect"), 0);
    flaky.snapshot_gate.open();
    let room = tokio::time::timeout(Duration::from_secs(10), opening)
        .await
        .expect("the open ended")
        .unwrap()
        .expect("the document opened");
    // The first load (epoch 1) is stale; the room kept is the second (epoch 2).
    assert_eq!(room.status().await.unwrap().epoch, 2);
    assert!(server.state.hub.loaded(&doc).is_some());
}

#[tokio::test]
async fn a_stopped_node_stays_stopped() {
    let server = TestServer::start_custom(
        |_| {},
        |s| {
            let mut timing = s.cluster.timing().clone();
            timing.heartbeat_every = Duration::from_millis(50);
            s.cluster = Cluster::new(s.cluster.bus().clone(), timing);
        },
    )
    .await;
    let old = server.state.node_id.clone();
    row_where(&server, 1, |_| true).await;
    let server = server.restart().await;
    // (Beats of the old node would have written its row live again within a few intervals.)
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut tx = server.state.store.begin().await.unwrap();
    let row = tx.node(&old).await.unwrap().expect("the old row is kept");
    tx.rollback().await.unwrap();
    assert_eq!(row.state, "stopped");
}

#[tokio::test]
async fn moving_the_app_clock_does_not_fence() {
    let mut app_clock = None;
    let server = TestServer::start_custom(
        |_| {},
        |s| {
            let clock = oswx_server::clock::Clock::manual(1_000_000.0);
            s.clock = clock.clone();
            app_clock = Some(clock);
        },
    )
    .await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    app_clock.unwrap().advance(30.0 * 86_400.0);
    // (Sessions did expire on the app clock: whatever closes it is not a fence.)
    if let Ok((code, _)) = tokio::time::timeout(Duration::from_secs(2), live.closed()).await {
        assert_ne!(code, 4410, "the node fenced itself");
    }
    assert_eq!(own_row(&server).await.unwrap().state, "live");
}

// The bus.

#[tokio::test]
async fn effects_reach_the_other_node_over_the_bus() {
    let bus = LocalBus::new();
    let on_bus = |s: &mut oswx_server::AppState| {
        s.cluster = Cluster::new(bus.clone(), ClusterTiming::default());
    };
    let a = TestServer::start_custom(|_| {}, on_bus).await;
    // (B beats once an hour: its heartbeats do not count among the store calls below.)
    let (b, flaky) = TestServer::start_flaky_full(
        |_| {},
        new_journal,
        |s| {
            let timing = ClusterTiming {
                heartbeat_every: Duration::from_secs(3600),
                ..ClusterTiming::default()
            };
            s.cluster = Cluster::new(bus.clone(), timing);
        },
    )
    .await;
    let world = World::new(&b).await.unwrap();
    let doc = world.document(&b, None, None, None).await;
    let b_user = world.admin_id.clone();

    // An account dropped on A is dropped on B.
    let mut live = Live::connect_with(&b, &doc, &world.admin, Hello::client("ada-desktop")).await;
    a.state
        .everywhere()
        .drop_account_with(&b_user, 4401, "sign in again")
        .await;
    assert_eq!(closed_within(&mut live, 2).await.0, 4401);
    // ... and what A did once it did once (the local effect is not applied again on A).
    tokio::time::sleep(Duration::from_millis(300)).await;
    let own = format!("drop_account {b_user}");
    let recorded = a.state.hub.recorded();
    assert_eq!(
        recorded.iter().filter(|c| **c == own).count(),
        1,
        "{recorded:?}"
    );

    // A message A sends to a document's clients reaches the clients of B.
    let mut live = Live::connect_with(&b, &doc, &world.admin, Hello::client("ada-tablet")).await;
    let msg = oswx_core::wire::ServerMsg::ReferenceUpdate {
        document: "part".into(),
        components: vec!["c1".into()],
    };
    a.state.everywhere().notify(&doc, msg.clone()).await;
    let got = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let m = live.recv().await;
            if matches!(m, oswx_core::wire::ServerMsg::ReferenceUpdate { .. }) {
                break m;
            }
        }
    })
    .await
    .expect("the message reached B's client");
    assert_eq!(got, msg);
    drop(live);

    // A document closed on A is closed on B.
    let mut live = Live::connect_with(&b, &doc, &world.admin, Hello::client("ada-laptop")).await;
    a.state
        .everywhere()
        .close_document(&doc, "the document was deleted")
        .await;
    assert_eq!(closed_within(&mut live, 2).await.0, 4404);

    // A session forgotten on A is forgotten on B: its cache reads the database again (a request
    // costs the same number of store calls every time until then, and more after).
    async fn calls_of_a_request(b: &TestServer, flaky: &common::FlakyStore, token: &str) -> usize {
        let before = flaky.store_calls();
        assert_eq!(b.get("/api/me", Some(token)).await.0, 200);
        flaky.store_calls() - before
    }
    calls_of_a_request(&b, &flaky, &world.admin).await;
    let cached = calls_of_a_request(&b, &flaky, &world.admin).await;
    assert_eq!(
        calls_of_a_request(&b, &flaky, &world.admin).await,
        cached,
        "a cached session costs the same every time"
    );
    a.state.everywhere().forget_user(&b_user).await;
    let deadline = Instant::now() + Duration::from_secs(2);
    while calls_of_a_request(&b, &flaky, &world.admin).await <= cached {
        assert!(Instant::now() < deadline, "B read the session again");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// The node task: supervised, on time, out of place.

/// Serialises the timing tests of this binary that run with the production `dead_after` of 5 s
/// (P12): on one PostgreSQL the tests of a binary run in parallel threads.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Beats every 1.4 s: a fence that waits for the next beat comes at 4.2 s, a fence that lands on
/// time at 3.0 s.
fn slow_beats(state: &mut oswx_server::AppState) {
    let mut timing = state.cluster.timing().clone();
    timing.heartbeat_every = Duration::from_millis(1400);
    state.cluster = Cluster::new(state.cluster.bus().clone(), timing);
}

/// The settings of a clustered node that fences itself after 3 s (`dead_after` 5).
fn five_seconds(s: &mut Settings) {
    clustered(s);
    s.node_dead_after = 5.0;
}

#[tokio::test]
async fn a_heartbeat_that_panics_is_started_again() {
    if common::on_postgres() {
        return;
    }
    let logs = LogCapture::start();
    let server = TestServer::start().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&server, 2, |_| true).await;
    server.state.cluster.panic_next_beat();
    let until = Instant::now() + Duration::from_secs(3);
    while !logs.text().contains("heartbeat task panicked") {
        assert!(
            Instant::now() < until,
            "the panic was never logged as an error"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let text = logs.text();
    let line = text
        .lines()
        .find(|l| l.contains("heartbeat task panicked"))
        .unwrap();
    assert!(line.contains("ERROR"), "{line}");
    // Beating again: the row moves on past what it was when the part panicked.
    let seen = row_where(&server, 1, |_| true).await.seen_at;
    row_where(&server, 3, |r| r.seen_at > seen).await;
    assert!(
        server.state.hub.loaded(&doc).is_some(),
        "the rooms stayed open"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), live.closed())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn the_fence_lands_on_time() {
    if !common::on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let logs = LogCapture::start();
    let (server, flaky) = TestServer::start_flaky_full(five_seconds, new_journal, slow_beats).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&server, 3, |_| true).await;
    flaky.fail_heartbeats(true);
    let closed = closed_within(&mut live, 8).await;
    let at = server.state.cluster.timing().clock.now();
    assert_eq!(closed.0, 4410);
    // (No beat has been written since the failing began: the row is the last good one.)
    let last = own_row(&server).await.expect("the node's row").seen_at;
    let after = at - last;
    assert!(
        (3.0..3.6).contains(&after),
        "the fence came {after:.3} s after the last good beat"
    );
    // The operator is told why, once for the outage.
    let text = logs.text();
    let told: Vec<_> = text
        .lines()
        .filter(|l| l.contains("a heartbeat failed"))
        .collect();
    assert_eq!(told.len(), 1, "{told:#?}");
}

#[tokio::test]
async fn a_restarted_heartbeat_keeps_the_fence_deadline() {
    if !common::on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (server, flaky) = TestServer::start_flaky_full(five_seconds, new_journal, |_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&server, 3, |_| true).await;
    // The database is out of reach, and the heartbeat part panics: when it starts again, its
    // deadline is still the one the last good beat set.
    flaky.fail_heartbeats(true);
    flaky.fail_node_reads(true);
    server.state.cluster.panic_next_beat();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let last: f64 = server
        .scalar(&format!(
            "SELECT seen_at FROM nodes WHERE node_id = '{}'",
            server.state.node_id
        ))
        .await;
    let closed = closed_within(&mut live, 10).await;
    let at = server.state.cluster.timing().clock.now();
    assert_eq!(closed.0, 4410);
    let after = at - last;
    assert!(
        (3.0..3.6).contains(&after),
        "the fence came {after:.3} s after the last good beat"
    );
}

/// The node's first start: its deadline is counted from the first `now`, so that a heartbeat part that
/// ends before its first beat (here: it panics as it starts, with the node's row unreadable) and starts
/// again does not push the fence back by the time the restart took.
#[tokio::test]
async fn a_heartbeat_restarted_before_its_first_beat_keeps_its_first_deadline() {
    if !common::on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (server, flaky) =
        TestServer::start_flaky_full(five_seconds, new_journal, |s| s.cluster.mark_started()).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    // The node task starts now (the server's own never did), with no beat yet: its row cannot be
    // read, and its heartbeat part panics as it starts, and again runs a second later.
    flaky.fail_node_reads(true);
    let mut node = server.state.clone();
    node.cluster = server.state.cluster.renewed();
    node.cluster.panic_next_beat();
    let clock = node.cluster.timing().clock.clone();
    let began = clock.now();
    oswx_server::cluster::start_node(&node);
    let closed = closed_within(&mut live, 10).await;
    let after = clock.now() - began;
    assert_eq!(closed.0, 4410);
    // (`dead_after` 5: the node fences itself 3 s after it started, not 3 s after its restart.)
    assert!(
        (2.9..3.6).contains(&after),
        "the fence came {after:.3} s after the node started"
    );
}

#[tokio::test]
async fn the_fence_lands_before_another_node_may_take() {
    if !common::on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (a, flaky) = TestServer::start_flaky_full(five_seconds, new_journal, slow_beats).await;
    let clock = a.state.cluster.timing().clock.clone();
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    // Node b's clock runs 0.9 s ahead of a's: it takes a's documents that much sooner.
    let b = a
        .second_node_custom(
            |_| {},
            |state| {
                let mut timing = state.cluster.timing().clone();
                timing.clock = oswx_server::clock::Clock::offset(&clock, 0.9);
                state.cluster = Cluster::new(state.cluster.bus().clone(), timing);
            },
        )
        .await;
    let mut live = Live::connect_with(&a, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&a, 3, |_| true).await;
    flaky.hang_heartbeats(true);
    let closing = {
        let clock = clock.clone();
        tokio::spawn(async move {
            let closed = tokio::time::timeout(Duration::from_secs(10), live.closed())
                .await
                .expect("a closed its room");
            (closed.0, clock.now())
        })
    };
    // A client keeps asking b for the document; a loop of its own reads the lease row every 20 ms
    // (so that a late reading cannot favour a pass), and says when b held it.
    let knocking = async {
        loop {
            if let Ok(other) =
                Live::try_connect(&b, &doc, &world.admin, Hello::client("ada-laptop")).await
            {
                other.close().await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let reading = async {
        loop {
            let lease = a.state.store.room_lease(&doc).await.unwrap();
            if lease.is_some_and(|l| l.node_id == b.state.node_id) {
                return clock.now();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let taken = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::select! {
            at = reading => at,
            () = knocking => unreachable!("the knocking never ends"),
        }
    })
    .await
    .expect("b took the document");
    let (code, closed_at) = closing.await.unwrap();
    assert_eq!(code, 4410);
    assert!(
        closed_at < taken,
        "a closed its room at {closed_at}, b took the lease at {taken}"
    );
    flaky.hang_heartbeats(false);
}

#[tokio::test]
async fn a_fenced_node_opens_nothing_until_it_beats_again() {
    if !common::on_postgres() {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (server, flaky) = TestServer::start_flaky_full(five_seconds, new_journal, |_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let other = world.document(&server, None, None, None).await;
    let mut live =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    row_where(&server, 2, |_| true).await;
    flaky.fail_heartbeats(true);
    assert_eq!(closed_within(&mut live, 8).await.0, 4410);
    refused_as_moved(&server, &other, &world.admin).await;
    assert!(
        server
            .state
            .store
            .room_lease(&other)
            .await
            .unwrap()
            .is_none(),
        "no lease was written while out of place"
    );
    flaky.fail_heartbeats(false);
    welcomed_within(&server, &other, &world.admin, 4)
        .await
        .close()
        .await;
}

#[tokio::test]
async fn a_lapsed_sqlite_node_does_not_come_back_while_another_holds_the_database() {
    if common::on_postgres() {
        return;
    }
    let logs = LogCapture::start();
    let server = TestServer::start().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let me = server.state.node_id.clone();
    row_where(&server, 2, |_| true).await;
    let fake = FakeNode::start(&server, "intruder", "http://intruder.example:8787").await;
    server
        .sql(&format!(
            "UPDATE nodes SET seen_at = seen_at - 100 WHERE node_id = '{me}'"
        ))
        .await;
    let lapsed = own_row(&server).await.unwrap().seen_at;
    // Out of place within a beat or two, and not back for as long as the other server beats.
    let until = Instant::now() + Duration::from_secs(4);
    let mut refusals = 0;
    while Instant::now() < until {
        match Live::try_connect(&server, &doc, &world.admin, Hello::client("ada-desktop")).await {
            Ok(live) => {
                assert_eq!(refusals, 0, "welcomed again while the other server beats");
                live.close().await;
            }
            Err(refused) => {
                assert_eq!(refused.close, Some(4410));
                refusals += 1;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(refusals > 10, "{refusals}");
    assert_eq!(
        own_row(&server).await.unwrap().seen_at,
        lapsed,
        "its row was refreshed"
    );
    let text = logs.text();
    let lines: Vec<_> = text.lines().filter(|l| l.contains("intruder")).collect();
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert!(
        lines[0].contains("uses this database; this server serves nothing until it stops"),
        "{}",
        lines[0]
    );
    fake.stop_beating();
    server
        .state
        .store
        .set_node_state("intruder", "stopped")
        .await
        .unwrap();
    row_where(&server, 3, |r| r.seen_at > lapsed + 50.0).await;
    welcomed_within(&server, &doc, &world.admin, 3)
        .await
        .close()
        .await;
}
