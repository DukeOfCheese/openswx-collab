//! Moving a document to a newer format: an editor whose app speaks a newer format than the
//! document's is told it may upgrade it (`welcome.upgradable`), and its upgrade (a change carrying
//! `format_version`) moves the document's format version; every other connection is closed 4403,
//! and clients at the old format then only look. What a hostile client cannot do with it: upgrade
//! as a viewer or without the offer, name another format than its own, leave another `version` in
//! the document, or write `version` with an ordinary change; and races with other changes.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use oswx_core::wire::{ChangeEvent, RejectCode};
use oswx_core::{Change, Op, Seq, Value};
use oswx_server::room::Hooks;
use serde_json::json;

/// The test part at format version `version`.
fn part_at(version: i64) -> serde_json::Value {
    let mut p = part();
    p["version"] = json!(version);
    p
}

/// A document of the test part at format version 2.
async fn old_document(server: &TestServer, world: &World) -> String {
    world.document(server, Some(part_at(2)), None, None).await
}

fn hello(version: i64) -> Hello {
    Hello::default().format_version(Some(version))
}

/// What an app at format 3 does to a format 2 part: the new version, and a key it adds.
fn migrate() -> Vec<Op> {
    vec![
        set(&["version"], json!(3)),
        set(&["variables", "migrated"], json!(true)),
    ]
}

/// An upgrade to `version` on `base` with `ops`, not sent.
fn upgrade(live: &mut Live, base: Seq, version: i64, ops: Vec<Op>) -> Change {
    let mut change = live.make_change(base, ops);
    change.format_version = Some(version);
    change.command = Arc::from("upgrade");
    change
}

async fn send_upgrade(live: &mut Live, base: Seq, version: i64, ops: Vec<Op>) -> Outcome {
    let change = upgrade(live, base, version, ops);
    live.send_change(&change).await;
    live.outcome(&change.change_id).await
}

async fn rest_format_version(server: &TestServer, doc: &str, token: &str) -> serde_json::Value {
    let (status, body) = server
        .get(&format!("/api/documents/{doc}"), Some(token))
        .await;
    assert_eq!(status, 200, "{body}");
    body["format_version"].clone()
}

async fn content(server: &TestServer, doc: &str, token: &str) -> serde_json::Value {
    let (status, body) = server
        .get(&format!("/api/documents/{doc}/content"), Some(token))
        .await;
    assert_eq!(status, 200, "{body}");
    body
}

/// A server whose rooms remember one change id, and its world.
async fn forgetful() -> (TestServer, World) {
    let hooks = Arc::new(Hooks {
        max_remembered: 1,
        ..Hooks::default()
    });
    let server = TestServer::start_custom(|_| {}, move |s| s.room_hooks = hooks).await;
    let world = World::new(&server).await.unwrap();
    (server, world)
}

/// Waits until the room holds `n` changes decided and not yet durable.
async fn until_tentative(server: &TestServer, doc: &str, n: usize) {
    let deadline = Instant::now() + WAIT;
    while server.room_status(doc).await.tentative < n {
        assert!(Instant::now() < deadline, "{n} changes are tentative");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ------------------------------------------------------------------ friendly

#[tokio::test]
async fn an_editor_at_a_newer_format_upgrades_the_document() {
    let (server, world) = world().await;
    let (viewer, _) = world
        .invite(&server, "vi@example.com", None, Some("viewer"), "member")
        .await;
    let doc = old_document(&server, &world).await;

    // A client at the document's format edits; it is told the format, and nothing to upgrade.
    let mut old = Live::connect_with(&server, &doc, &world.admin, hello(2)).await;
    assert!(!old.welcome.read_only);
    assert!(!old.welcome.upgradable);
    assert_eq!(old.welcome.format_version, Some(2));
    // A viewer at the newer format only looks.
    let mut v = Live::connect_with(&server, &doc, &viewer, hello(3)).await;
    assert!(v.welcome.read_only);
    assert!(!v.welcome.upgradable);
    // An editor at the newer format may only look, and may upgrade.
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert!(new.welcome.read_only);
    assert!(new.welcome.upgradable);
    assert_eq!(new.welcome.format_version, Some(2));
    // ... but not edit.
    assert_eq!(
        new.change(vec![set_depth(1)], vec![], vec![]).await.code(),
        RejectCode::ReadOnly
    );

    assert_eq!(send_upgrade(&mut new, 0, 3, migrate()).await.seq(), 1);
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
    let body = content(&server, &doc, &world.admin).await;
    assert_eq!(body["content"]["version"], 3);
    assert_eq!(body["content"]["variables"]["migrated"], true);

    // Everyone else hears of it, then is closed: their access changed.
    let ev: ChangeEvent = old.expect().await;
    assert_eq!((ev.seq, &*ev.command), (1, "upgrade"));
    assert_eq!(old.closed().await.0, 4403);
    assert_eq!(v.expect::<ChangeEvent>().await.seq, 1);
    assert_eq!(v.closed().await.0, 4403);

    // The upgrader edits at once.
    assert_eq!(
        new.change(vec![set_depth(12)], vec![], vec![]).await.seq(),
        2
    );
    // An old client rejoining may only look, and has nothing to upgrade.
    let mut back = Live::connect_with(&server, &doc, &world.admin, hello(2)).await;
    assert!(back.welcome.read_only);
    assert!(!back.welcome.upgradable);
    assert_eq!(back.welcome.format_version, Some(3));
    let reason = back.welcome.read_only_reason.clone().unwrap();
    assert!(reason.contains("format 3"), "{reason}");
    assert_eq!(
        back.change(vec![set_depth(1)], vec![], vec![]).await.code(),
        RejectCode::ReadOnly
    );
    // A client at the new format rejoining edits.
    let again = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert!(!again.welcome.read_only);
    assert!(!again.welcome.upgradable);
    new.close().await;
    back.close().await;
    again.close().await;

    // A restart loads the document at its new format: the column and the journal agree.
    let server = server.restart().await;
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
    let after = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert!(!after.welcome.read_only);
    assert_eq!(after.welcome.seq, 2);
    let content = after.welcome.content.clone().unwrap();
    assert_eq!(content.at(&["version"]), Some(&Value::Int(3)));
    let old = Live::connect_with(&server, &doc, &world.admin, hello(2)).await;
    assert!(old.welcome.read_only);
    assert_eq!(old.welcome.format_version, Some(3));
}

#[tokio::test]
async fn an_upgrade_resent_after_a_reconnect_is_answered_once() {
    let (server, world) = world().await;
    let doc = old_document(&server, &world).await;
    let mut new =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("new-client-1")).await;
    assert!(new.welcome.upgradable);
    let change = upgrade(&mut new, 0, 3, migrate());
    new.send_change(&change).await;
    assert_eq!(new.outcome(&change.change_id).await.seq(), 1);
    new.close().await;
    // The same client again, the room still open: its resend is answered from the room's memory
    // of recent ids, though the welcome no longer offers an upgrade.
    let mut again =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("new-client-1")).await;
    assert!(!again.welcome.read_only);
    assert!(!again.welcome.upgradable);
    assert_eq!(again.resend(&change).await.seq(), 1);
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
}

#[tokio::test]
async fn an_upgrade_resent_after_the_room_forgot_it_is_answered_once() {
    // (The room remembers one id, so that the upgrade's is forgotten and the resend is looked up.)
    let (server, world) = forgetful().await;
    let doc = old_document(&server, &world).await;
    let desk = || Hello::client("new-client-1");
    let mut new = Live::connect_with(&server, &doc, &world.admin, desk()).await;
    assert!(new.welcome.upgradable);
    let change = upgrade(&mut new, 0, 3, migrate());
    new.send_change(&change).await;
    assert_eq!(new.outcome(&change.change_id).await.seq(), 1);
    new.close().await;
    // The room unloads; the next one loads the client's ids again ...
    server
        .room(&doc)
        .close(oswx_server::room::close::GOING_AWAY, "test", true)
        .await;
    let mut again = Live::connect_with(&server, &doc, &world.admin, desk().last_seq(0)).await;
    assert!(!again.welcome.read_only);
    assert!(!again.welcome.upgradable);
    assert_eq!(again.welcome.format_version, Some(3));
    // ... and forgets the upgrade's when someone else's change is remembered.
    let mut other = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert_eq!(
        other
            .change(vec![set_depth(12)], vec![], vec![])
            .await
            .seq(),
        2
    );
    // The resend is answered with its seq: the journal holds it, whatever the welcome now says.
    assert_eq!(again.resend(&change).await.seq(), 1);
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
    assert_eq!(content(&server, &doc, &world.admin).await["seq"], 2);
}

#[tokio::test]
async fn an_old_clients_change_resent_after_the_upgrade_is_answered_once() {
    // (The room remembers one id, so that the change's is forgotten and the resend is looked up.)
    let (server, world) = forgetful().await;
    let doc = old_document(&server, &world).await;
    let desk = || Hello::client("old-client-1").format_version(Some(2));
    let mut old = Live::connect_with(&server, &doc, &world.admin, desk()).await;
    let change = old.make_change(0, vec![set_depth(20)]);
    assert_eq!(old.resend(&change).await.seq(), 1);
    old.close().await;
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert_eq!(send_upgrade(&mut new, 1, 3, migrate()).await.seq(), 2);
    // The old client comes back read-only; the room forgets its change's id ...
    let mut back = Live::connect_with(&server, &doc, &world.admin, desk().last_seq(0)).await;
    assert!(back.welcome.read_only);
    assert_eq!(
        new.change(vec![set_depth(12)], vec![], vec![]).await.seq(),
        3
    );
    // ... and its resend is answered with its seq, not refused as read-only.
    assert_eq!(back.resend(&change).await.seq(), 1);
    assert_eq!(content(&server, &doc, &world.admin).await["seq"], 3);
}

// ------------------------------------------------------------------ hostile

#[tokio::test]
async fn a_viewer_cannot_upgrade() {
    let (server, world) = world().await;
    let (viewer, _) = world
        .invite(&server, "vi@example.com", None, Some("viewer"), "member")
        .await;
    let doc = old_document(&server, &world).await;
    let mut v = Live::connect_with(&server, &doc, &viewer, hello(3)).await;
    assert_eq!(
        send_upgrade(&mut v, 0, 3, migrate()).await.code(),
        RejectCode::ReadOnly
    );
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 2);
}

#[tokio::test]
async fn an_upgrade_must_name_the_clients_own_newer_format() {
    let (server, world) = world().await;
    let doc = old_document(&server, &world).await;
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert!(new.welcome.upgradable);
    // Lower than the document's, equal to it, and newer than the document's but not the client's
    // own: each with a document that says that version.
    for version in [1, 2, 4] {
        let ops = vec![set(&["version"], json!(version))];
        let refused = send_upgrade(&mut new, 0, version, ops).await;
        assert_eq!(refused.code(), RejectCode::Invalid, "version {version}");
    }
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 2);
    let body = content(&server, &doc, &world.admin).await;
    assert_eq!(
        (body["seq"].clone(), body["content"]["version"].clone()),
        (json!(0), json!(2))
    );
    // The right one goes through.
    assert_eq!(send_upgrade(&mut new, 0, 3, migrate()).await.seq(), 1);
}

#[tokio::test]
async fn an_upgrade_must_leave_its_version_in_the_document() {
    let (server, world) = world().await;
    let doc = old_document(&server, &world).await;
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    let wrong = [
        // Another version than it names.
        vec![set(&["version"], json!(4))],
        // Not an integer.
        vec![set(&["version"], json!(3.0))],
        vec![set(&["version"], json!("3"))],
        // No version at all.
        vec![Op::Unset {
            path: path(&["version"]),
        }],
        // The version left as it was.
        vec![set(&["variables", "migrated"], json!(true))],
    ];
    for ops in wrong {
        let refused = send_upgrade(&mut new, 0, 3, ops.clone()).await;
        assert_eq!(refused.code(), RejectCode::Invalid, "{ops:?}");
    }
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 2);
    assert_eq!(content(&server, &doc, &world.admin).await["seq"], 0);
}

#[tokio::test]
async fn an_ordinary_change_may_not_write_the_version() {
    let (server, world) = world().await;
    // A document at the client's own format.
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    assert!(!a.welcome.read_only);
    let writes = [
        vec![set(&["version"], json!(4))],
        vec![set(&["version"], json!(3))],
        vec![set(&["version"], json!("four"))],
        vec![Op::Unset {
            path: path(&["version"]),
        }],
        vec![set_depth(5), set(&["version"], json!(4))],
    ];
    for ops in writes {
        let refused = a.change_on(0, ops.clone()).await;
        assert_eq!(refused.code(), RejectCode::Invalid, "{ops:?}");
    }
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
    assert_eq!(a.change_on(0, vec![set_depth(5)]).await.seq(), 1);
    // A document without a format version: the same.
    let mut bare = part();
    bare.as_object_mut().unwrap().remove("version");
    let doc = world
        .document(&server, Some(bare), Some("Bare"), None)
        .await;
    let mut b = Live::connect(&server, &doc, &world.admin).await;
    assert!(!b.welcome.read_only);
    assert!(!b.welcome.upgradable, "nothing to upgrade from");
    assert_eq!(b.welcome.format_version, None);
    assert_eq!(
        b.change_on(0, vec![set(&["version"], json!(3))])
            .await
            .code(),
        RejectCode::Invalid
    );
    assert_eq!(
        send_upgrade(&mut b, 0, 3, vec![set(&["version"], json!(3))])
            .await
            .code(),
        RejectCode::Invalid
    );
    assert_eq!(
        rest_format_version(&server, &doc, &world.admin).await,
        json!(null)
    );
}

#[tokio::test]
async fn an_app_past_the_largest_format_an_upgrade_can_name_is_not_offered_one() {
    let (server, world) = world().await;
    let doc = old_document(&server, &world).await;
    let max = oswx_core::wire::MAX_FORMAT_VERSION;
    let at_max = Live::connect_with(&server, &doc, &world.admin, hello(max)).await;
    assert!(at_max.welcome.read_only);
    assert!(at_max.welcome.upgradable);
    let mut past = Live::connect_with(&server, &doc, &world.admin, hello(max + 1)).await;
    assert!(past.welcome.read_only);
    assert!(!past.welcome.upgradable);
    let reason = past.welcome.read_only_reason.clone().unwrap();
    assert!(!reason.contains("moved to format"), "{reason}");
    // (An upgrade naming it cannot be sent: the wire refuses it; one naming the limit is refused
    // as not its own.)
    let ops = vec![set(&["version"], json!(max))];
    assert_eq!(
        send_upgrade(&mut past, 0, max, ops).await.code(),
        RejectCode::Invalid
    );
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 2);
}

#[tokio::test]
async fn only_a_welcome_that_offered_it_allows_an_upgrade() {
    let (server, world) = world().await;
    // An editor at the document's own format.
    let doc = world.document(&server, None, None, None).await;
    let mut same = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert!(!same.welcome.upgradable);
    let ops = vec![set(&["version"], json!(4))];
    assert_eq!(
        send_upgrade(&mut same, 0, 4, ops.clone()).await.code(),
        RejectCode::Invalid
    );
    assert_eq!(
        send_upgrade(&mut same, 0, 3, vec![set(&["variables", "x"], json!(1))])
            .await
            .code(),
        RejectCode::Invalid
    );
    // An editor at an older format (read-only, nothing to upgrade).
    let mut older = Live::connect_with(&server, &doc, &world.admin, hello(2)).await;
    assert!(older.welcome.read_only);
    assert!(!older.welcome.upgradable);
    assert_eq!(
        send_upgrade(&mut older, 0, 4, ops).await.code(),
        RejectCode::Invalid
    );
    // A client without a format version.
    let mut none = Live::connect_with(
        &server,
        &doc,
        &world.admin,
        Hello::default().format_version(None),
    )
    .await;
    assert!(!none.welcome.upgradable);
    assert_eq!(
        send_upgrade(&mut none, 0, 4, vec![set(&["version"], json!(4))])
            .await
            .code(),
        RejectCode::Invalid
    );
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
    assert_eq!(content(&server, &doc, &world.admin).await["seq"], 0);
}

#[tokio::test]
async fn two_upgrades_race_and_one_is_stale() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = old_document(&server, &world).await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    let mut b =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("second-new-1")).await;
    assert!(a.welcome.upgradable && b.welcome.upgradable);
    // Both upgrade the document as they saw it; the journal holds the first until the second is
    // judged.
    flaky.journal_gate.shut();
    let first = upgrade(&mut a, 0, 3, migrate());
    a.send_change(&first).await;
    until_tentative(&server, &doc, 1).await;
    let second = upgrade(&mut b, 0, 3, migrate());
    b.send_change(&second).await;
    let refused = b.outcome(&second.change_id).await;
    assert_eq!(refused.code(), RejectCode::Stale);
    tokio::time::timeout(WAIT, flaky.journal_gate.until_waiting(1))
        .await
        .expect("the journal is held");
    flaky.journal_gate.open();
    assert_eq!(a.outcome(&first.change_id).await.seq(), 1);
    assert_eq!(b.expect::<ChangeEvent>().await.seq, 1);
    assert_eq!(b.closed().await.0, 4403);
    // The loser's client, back, edits: there is nothing left to upgrade.
    let mut back =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("second-new-1")).await;
    assert!(!back.welcome.read_only);
    assert!(!back.welcome.upgradable);
    assert_eq!(
        back.change(vec![set_depth(7)], vec![], vec![]).await.seq(),
        2
    );
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
}

#[tokio::test]
async fn an_old_clients_change_before_the_upgrade_makes_it_stale() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = old_document(&server, &world).await;
    let mut old = Live::connect_with(&server, &doc, &world.admin, hello(2)).await;
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    flaky.journal_gate.shut();
    // The old client's change is decided first (it writes nothing the upgrade writes) ...
    let edit = old.make_change(0, vec![set_depth(20)]);
    old.send_change(&edit).await;
    until_tentative(&server, &doc, 1).await;
    // ... so the upgrade, made on the document before it, is stale.
    let up = upgrade(&mut new, 0, 3, migrate());
    new.send_change(&up).await;
    assert_eq!(new.outcome(&up.change_id).await.code(), RejectCode::Stale);
    tokio::time::timeout(WAIT, flaky.journal_gate.until_waiting(1))
        .await
        .expect("the journal is held");
    flaky.journal_gate.open();
    assert_eq!(old.outcome(&edit.change_id).await.seq(), 1);
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 2);
    // Made again on the new head, it lands.
    assert_eq!(new.expect::<ChangeEvent>().await.seq, 1);
    assert_eq!(send_upgrade(&mut new, 1, 3, migrate()).await.seq(), 2);
    assert_eq!(old.closed().await.0, 4403);
}

#[tokio::test]
async fn an_old_clients_change_after_the_upgrade_is_read_only() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = old_document(&server, &world).await;
    let mut old = Live::connect_with(&server, &doc, &world.admin, hello(2)).await;
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    // Something the old client could ask to revert later.
    assert_eq!(
        old.change(vec![set(&["variables", "x"], json!(1))], vec![], vec![])
            .await
            .seq(),
        1
    );
    assert_eq!(new.expect::<ChangeEvent>().await.seq, 1);
    flaky.journal_gate.shut();
    let up = upgrade(&mut new, 1, 3, migrate());
    new.send_change(&up).await;
    until_tentative(&server, &doc, 1).await;
    // The upgrade is decided but not yet durable: the old client's change, which writes nothing
    // the upgrade writes, is not applied on top of the new format.
    let edit = old.make_change(1, vec![set_depth(20)]);
    old.send_change(&edit).await;
    assert_eq!(
        old.outcome(&edit.change_id).await.code(),
        RejectCode::ReadOnly
    );
    // Nor is a revert it asks for.
    let reverted = old.revert(1).await;
    assert_eq!(reverted.code.as_deref(), Some("read_only"), "{reverted:?}");
    tokio::time::timeout(WAIT, flaky.journal_gate.until_waiting(1))
        .await
        .expect("the journal is held");
    flaky.journal_gate.open();
    assert_eq!(new.outcome(&up.change_id).await.seq(), 2);
    assert_eq!(old.expect::<ChangeEvent>().await.seq, 2);
    assert_eq!(old.closed().await.0, 4403);
    let body = content(&server, &doc, &world.admin).await;
    assert_eq!(body["seq"], 2);
    assert_eq!(body["content"]["features"][1]["params"]["depth"], 10);
    assert_eq!(body["content"]["variables"]["x"], 1);
}

#[tokio::test]
async fn a_revert_of_the_upgrade_is_refused() {
    let (server, world) = world().await;
    let doc = old_document(&server, &world).await;
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert_eq!(send_upgrade(&mut new, 0, 3, migrate()).await.seq(), 1);
    // Taking the upgrade back would put the old version back with an ordinary change.
    let reverted = new.revert(1).await;
    assert_eq!(reverted.code.as_deref(), Some("invalid"), "{reverted:?}");
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
}

#[tokio::test]
async fn a_restore_to_a_state_before_the_upgrade_is_refused() {
    let (server, world) = world().await;
    let doc = old_document(&server, &world).await;
    let mut new = Live::connect_with(&server, &doc, &world.admin, hello(3)).await;
    assert_eq!(send_upgrade(&mut new, 0, 3, migrate()).await.seq(), 1);
    assert_eq!(
        new.change(vec![set_depth(12)], vec![], vec![]).await.seq(),
        2
    );
    // Seq 0 is the document at format 2: restoring it would put the old version back.
    let (status, body) = server
        .post(
            &format!("/api/documents/{doc}/restore"),
            Some(&world.admin),
            json!({"seq": 0}),
        )
        .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["detail"]["code"], "invalid", "{body}");
    let message = body["detail"]["message"].as_str().unwrap();
    assert!(message.contains("older file format"), "{message}");
    assert_eq!(rest_format_version(&server, &doc, &world.admin).await, 3);
    assert_eq!(content(&server, &doc, &world.admin).await["seq"], 2);
    // A state after it restores.
    let (status, body) = server
        .post(
            &format!("/api/documents/{doc}/restore"),
            Some(&world.admin),
            json!({"seq": 1}),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["seq"], 3);
}
