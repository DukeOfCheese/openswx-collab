//! The journal back-off: a document whose journal answered `Unknown` opens again ever more slowly,
//! until a change is made durable.

mod common;

use std::time::{Duration, Instant};

use common::*;
use oswx_core::Op;

fn var(name: &str, v: impl Into<serde_json::Value>) -> Op {
    set(&["variables", name], v.into())
}

/// Sends a change on `c` (whose journal write fails) and waits for the close.
async fn lose(c: &mut Live, n: i64) -> Instant {
    let change = c.make_change(0, vec![var("n", n)]);
    c.send_change(&change).await;
    assert_eq!(c.closed().await.0, 4410);
    Instant::now()
}

#[tokio::test]
async fn a_document_whose_journal_keeps_failing_reopens_ever_more_slowly() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    flaky.fail_head_writes(true);
    let mut c = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    let mut gaps = Vec::new();
    for n in 0..5 {
        let closed = lose(&mut c, n).await;
        c = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
        gaps.push(closed.elapsed());
    }
    for (gap, least) in gaps.iter().zip([100u64, 200, 400, 800, 1600]) {
        // (The back-off starts when the journal failed, a little before the client saw the close.)
        assert!(*gap >= Duration::from_millis(least * 8 / 10), "{gaps:?}");
        assert!(*gap < Duration::from_millis(5500), "{gaps:?}");
    }
    assert!(server.state.hub.backoff_of(&doc).is_some());
}

#[tokio::test]
async fn a_working_journal_clears_the_backoff() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    flaky.fail_head_writes(true);
    let mut c = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    for n in 0..3 {
        lose(&mut c, n).await;
        c = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    }
    assert!(server.state.hub.backoff_of(&doc).is_some());
    flaky.fail_head_writes(false);
    assert!(matches!(
        c.change(vec![var("ok", 1)], vec![], vec![]).await,
        Outcome::Accepted(_)
    ));
    assert_eq!(server.state.hub.backoff_of(&doc), None);
}

#[tokio::test]
async fn another_document_is_not_held_up() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let other = world.document(&server, None, None, None).await;
    flaky.fail_head_writes(true);
    let mut c = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    for n in 0..4 {
        lose(&mut c, n).await;
        c = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    }
    // The next reconnect to `doc` waits at least 1600 ms (the fifth delay); meanwhile `other` opens.
    let lost = lose(&mut c, 4).await;
    let mut reopen = Box::pin(Live::connect_with(
        &server,
        &doc,
        &world.admin,
        Hello::client("ada-desktop"),
    ));
    tokio::select! {
        biased;
        _ = &mut reopen => panic!("the backing-off document opened at once"),
        _b = Live::connect_with(&server, &other, &world.admin, Hello::client("ben-desktop")) => {}
    }
    // (Less than the fifth delay, whose least is the 1,400 ms below: `other` did not wait for it.)
    assert!(
        lost.elapsed() < Duration::from_millis(1400),
        "{:?}",
        lost.elapsed()
    );
    // (`other` was welcomed while `doc`'s reconnect was still waiting.)
    let _c = reopen.await;
    assert!(
        lost.elapsed() >= Duration::from_millis(1400),
        "{:?}",
        lost.elapsed()
    );
}
