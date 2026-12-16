//! Several server nodes sharing one database: who holds a document's room lease.

mod common;

use common::{TestServer, World};
use oswx_server::lease::{HeldElsewhere, acquire, release};
use oswx_server::store::{NodeRow, RoomLease};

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

async fn setup_world() -> (TestServer, World) {
    let server = TestServer::start().await;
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
