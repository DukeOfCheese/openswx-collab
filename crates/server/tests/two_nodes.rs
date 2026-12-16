//! Two clustered nodes in one test: the harness the forwarding tests stand on.

mod common;

use std::time::Duration;

use tokio::io::AsyncReadExt;

use common::{FakeNode, Hello, Live, PASSWORD, TcpCut, TestServer, World};
use oswx_server::lease::{HeldElsewhere, acquire};
use oswx_server::store::NodeRow;

async fn live_rows(server: &TestServer) -> Vec<NodeRow> {
    server.state.store.live_nodes(0.0).await.unwrap()
}

#[tokio::test]
async fn two_nodes_share_a_database_and_a_bus() {
    if !common::on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let rows = live_rows(&a).await;
    for server in [&a, &b] {
        let row = rows
            .iter()
            .find(|n| n.node_id == server.state.node_id)
            .expect("the node's row is live");
        assert_eq!(row.address, server.base);
    }
    assert_eq!(rows.len(), 2);

    // A user registered on the first signs in on the second.
    let world = World::new(&a).await.unwrap();
    let token = b.login("ada@example.com", PASSWORD).await;
    assert!(!token.is_empty());

    // What the first publishes reaches a client of the second.
    let doc = world.document(&a, None, None, None).await;
    let mut live = Live::connect(&b, &doc, &world.admin).await;
    a.state
        .everywhere()
        .drop_account_with(&world.admin_id, 4401, "gone")
        .await;
    let closed = tokio::time::timeout(Duration::from_secs(2), live.closed())
        .await
        .expect("the client is closed within 2 s");
    assert_eq!(closed.0, 4401);
}

#[tokio::test]
async fn a_document_held_by_a_fake_node_is_held_elsewhere() {
    let server = TestServer::start().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let fake = FakeNode::start(&server, "fake-node", "http://fake.example:8787").await;
    fake.hold(&doc).await;

    let timing = server.state.cluster.timing();
    let refused = acquire(
        server.state.store.as_ref(),
        &doc,
        &server.state.node_id,
        timing.clock.now(),
        timing.dead_after,
    )
    .await
    .unwrap_err();
    assert_eq!(
        refused.downcast_ref::<HeldElsewhere>(),
        Some(&HeldElsewhere {
            node_id: "fake-node".into(),
            address: "http://fake.example:8787".into(),
        })
    );

    // It beats: its row stays live while it does, and lapses once it stops.
    let seen = |server: &TestServer| {
        let store = server.state.store.clone();
        async move {
            store
                .live_nodes(0.0)
                .await
                .unwrap()
                .into_iter()
                .find(|n| n.node_id == "fake-node")
                .map(|n| n.seen_at)
        }
    };
    let first = seen(&server).await.expect("a row");
    tokio::time::sleep(Duration::from_millis(600)).await;
    let later = seen(&server).await.expect("a row");
    assert!(later > first, "the fake node beats");
    fake.stop_beating();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stopped = seen(&server).await.expect("a row");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(seen(&server).await, Some(stopped));
}

#[tokio::test]
async fn a_cut_ends_every_connection_it_carries() {
    let server = TestServer::start().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let cut = TcpCut::start(&server.base);
    assert_ne!(cut.base(), server.base);

    let tcp = tokio::net::TcpStream::connect(cut.base().trim_start_matches("http://"))
        .await
        .expect("the cut carries a connection");
    let mut live = Live::connect_on(tcp, &server, &doc, &world.admin, Hello::default()).await;

    // A raw connection through the cut too: its read must be a reset, not an end of stream.
    let mut raw = tokio::net::TcpStream::connect(cut.base().trim_start_matches("http://"))
        .await
        .expect("the cut carries a connection");
    tokio::time::sleep(Duration::from_millis(200)).await;

    cut.cut().await;
    let ended = tokio::time::timeout(Duration::from_secs(1), live.closed())
        .await
        .expect("the connection ends within 1 s");
    assert_eq!(ended.0, 1006, "an error, not a close frame: {ended:?}");

    let mut byte = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(1), raw.read(&mut byte))
        .await
        .expect("the raw read ends within 1 s");
    let kind = read.expect_err("a reset, not an end of stream").kind();
    assert!(
        matches!(
            kind,
            std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
        ),
        "{kind:?}"
    );

    let again = tokio::net::TcpStream::connect(cut.base().trim_start_matches("http://")).await;
    assert!(again.is_err(), "a cut refuses new connections");
}
