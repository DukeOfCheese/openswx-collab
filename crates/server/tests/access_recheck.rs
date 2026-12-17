//! The periodic access recheck (`Hub::recheck_access`): a change made in the database without the bus
//! (a lost message, a node that was away) still closes the connections it concerns, and a hub that
//! lost its place opens no room.

mod common;

use std::sync::Arc;

use common::*;
use oswx_server::security::token_hash;

/// A server whose own recheck never runs (the tests call it), with ada (the owner) in a document.
async fn setup() -> (TestServer, Arc<FlakyStore>, World, String) {
    let (server, flaky) = TestServer::start_flaky(|s| s.access_recheck = 3600.0).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    (server, flaky, world, doc)
}

async fn recheck(server: &TestServer) -> usize {
    server
        .state
        .hub
        .recheck_access(&*server.state.store, server.state.clock.now())
        .await
}

fn edit() -> Vec<oswx_core::op::Op> {
    vec![set_depth(7)]
}

#[tokio::test]
async fn a_session_ended_in_the_database_is_closed_by_a_recheck() {
    let (server, _flaky, world, doc) = setup().await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    server
        .sql(&format!(
            "DELETE FROM sessions WHERE token_hash = '{}'",
            token_hash(&world.admin)
        ))
        .await;
    assert_eq!(recheck(&server).await, 1);
    assert_eq!(ada.closed().await, (4401, "sign in again".to_owned()));
}

#[tokio::test]
async fn a_role_taken_or_changed_in_the_database_is_closed() {
    let (server, _flaky, world, doc) = setup().await;
    let (bob, _) = world.editor(&server, "bob@example.com").await;
    let (cid, _) = world.editor(&server, "cid@example.com").await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    let mut bob = Live::connect(&server, &doc, &bob).await;
    let mut cid = Live::connect(&server, &doc, &cid).await;
    server
        .sql("DELETE FROM project_members WHERE user_id = (SELECT id FROM users WHERE email = 'bob@example.com')")
        .await;
    server
        .sql("UPDATE project_members SET role = 'viewer' WHERE user_id = (SELECT id FROM users WHERE email = 'cid@example.com')")
        .await;
    assert_eq!(recheck(&server).await, 2);
    assert_eq!(bob.closed().await, (4403, "your access changed".to_owned()));
    assert_eq!(cid.closed().await, (4403, "your access changed".to_owned()));
    assert_eq!(ada.change(edit(), vec![], vec![]).await.seq(), 1);
}

#[tokio::test]
async fn an_unchanged_connection_survives_rechecks() {
    let (server, _flaky, world, doc) = setup().await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    for _ in 0..3 {
        assert_eq!(recheck(&server).await, 0);
    }
    assert_eq!(ada.change(edit(), vec![], vec![]).await.seq(), 1);
}

#[tokio::test]
async fn a_recheck_that_cannot_read_closes_nobody() {
    let (server, flaky, world, doc) = setup().await;
    let (cid, _) = world.editor(&server, "cid@example.com").await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    let mut cid = Live::connect(&server, &doc, &cid).await;
    server
        .sql("UPDATE project_members SET role = 'viewer' WHERE user_id = (SELECT id FROM users WHERE email = 'cid@example.com')")
        .await;
    flaky.fail_project_reads(true);
    // (The database fails: the round fails open.)
    assert_eq!(recheck(&server).await, 0);
    assert_eq!(ada.change(edit(), vec![], vec![]).await.seq(), 1);
    flaky.fail_project_reads(false);
    server
        .sql(&format!(
            "DELETE FROM sessions WHERE token_hash = '{}'",
            token_hash(&world.admin)
        ))
        .await;
    assert_eq!(recheck(&server).await, 2);
    assert_eq!(ada.closed().await.0, 4401);
    assert_eq!(cid.closed().await.0, 4403);
}

#[tokio::test]
async fn an_expired_session_is_closed() {
    // (The room's own tick would close it too, but it knows the expiry the connection joined
    // with; here the database changed it, which only a recheck sees.)
    let (server, _flaky, world, doc) = setup().await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    server
        .sql(&format!(
            "UPDATE sessions SET expires_at = 1 WHERE token_hash = '{}'",
            token_hash(&world.admin)
        ))
        .await;
    assert_eq!(recheck(&server).await, 1);
    assert_eq!(ada.closed().await, (4401, "sign in again".to_owned()));
}

#[tokio::test]
async fn a_disabled_account_is_closed() {
    let (server, _flaky, world, doc) = setup().await;
    let (bob, _) = world.editor(&server, "bob@example.com").await;
    let mut bob = Live::connect(&server, &doc, &bob).await;
    server
        .sql("UPDATE users SET disabled = TRUE WHERE email = 'bob@example.com'")
        .await;
    assert_eq!(recheck(&server).await, 1);
    assert_eq!(bob.closed().await.0, 4401);
}

#[tokio::test]
async fn rechecks_that_overlap_each_see_a_round_after_their_call() {
    let (server, _flaky, world, doc) = setup().await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    server
        .sql(&format!(
            "DELETE FROM sessions WHERE token_hash = '{}'",
            token_hash(&world.admin)
        ))
        .await;
    let (a, b, c) = tokio::join!(recheck(&server), recheck(&server), recheck(&server));
    // (One round closed her; the calls that were covered by it answer 0.)
    assert_eq!(a + b + c, 1);
    assert_eq!(ada.closed().await.0, 4401);
}

#[tokio::test]
async fn an_out_of_place_hub_opens_nothing() {
    let (server, flaky, world, doc) = setup().await;
    let hub = &server.state.hub;
    assert!(!hub.is_out_of_place());
    hub.set_out_of_place(true);
    assert!(hub.is_out_of_place());
    let before = flaky.store_calls();
    let refused = hub.open(&server.state, &doc).await;
    assert!(
        matches!(refused, Err(oswx_server::hub::OpenError::LostPlace)),
        "{refused:?}"
    );
    assert_eq!(flaky.store_calls(), before, "the store was not touched");
    hub.set_out_of_place(false);
    hub.open(&server.state, &doc).await.expect("it opens");
    drop(world);
}

#[tokio::test]
async fn a_document_open_while_out_of_place_is_moved() {
    let (server, _flaky, world, doc) = setup().await;
    server.state.hub.set_out_of_place(true);
    let refused = Live::try_connect(&server, &doc, &world.admin, Hello::default())
        .await
        .err()
        .expect("refused");
    assert_eq!(refused.code(), "moved");
    assert_eq!(refused.close, Some(4410));
    let leases: i64 = server.scalar("SELECT COUNT(*) FROM room_leases").await;
    assert_eq!(leases, 0);
    // Back in place, the same client is welcomed.
    server.state.hub.set_out_of_place(false);
    Live::connect(&server, &doc, &world.admin).await;
}
