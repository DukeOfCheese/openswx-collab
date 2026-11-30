//! The change pipeline's harder paths: a record the journal refuses (judging the rest again),
//! resends the room's memory no longer holds, resends while a change is being written, answer order
//! when big changes are judged off the task, the bounds on what one connection may queue, changes
//! the server makes itself, and what snapshots and pruning leave behind.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use oswx_core::wire::{ChangeEvent, RejectCode, ServerMsg};
use oswx_core::{Op, Refusal, Seq};
use oswx_server::journal::{self, JournalWriter};
use oswx_server::room::{Hooks, ServerChangeError, ServerChangeOptions};
use oswx_server::store::Store;
use serde_json::json;

/// A journal that waits `ms` for more records after the first of a batch, so that a burst lands in
/// one batch.
fn slow(ms: u64) -> impl FnOnce(&Arc<dyn Store>) -> JournalWriter {
    move |store| JournalWriter::start(store.clone(), journal::MAX_BATCH, Duration::from_millis(ms))
}

fn var(name: &str, v: impl Into<serde_json::Value>) -> Op {
    set(&["variables", name], v.into())
}

async fn head_seq(server: &TestServer, doc: &str) -> i64 {
    let doc = server.state.store.document_by_id(doc).await.unwrap();
    doc.unwrap().head_seq
}

/// The change ids in the journal, in seq order.
async fn journal_ids(server: &TestServer, doc: &str) -> Vec<Option<String>> {
    let rows = server
        .state
        .store
        .changes_between(doc, 0, i64::MAX, 100_000)
        .await
        .unwrap();
    rows.into_iter().map(|r| r.change_id).collect()
}

fn rejections(msgs: &[ServerMsg]) -> Vec<&ServerMsg> {
    msgs.iter()
        .filter(|m| matches!(m, ServerMsg::Rejected { .. }))
        .collect()
}

#[tokio::test]
async fn a_refused_record_is_answered_alone_and_the_rest_are_judged_again() {
    let (server, flaky) = TestServer::start_flaky_journal(|_| {}, slow(300)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let mut b = Live::connect(&server, &doc, &world.admin).await;
    // Fifty changes from two clients, interleaved; the journal refuses the tenth.
    let mut sent = Vec::new();
    for n in 0..25 {
        for (who, live) in [(0, &mut a), (1, &mut b)] {
            let change = live.make_change(0, vec![var(&format!("c{who}x{n}"), n)]);
            if sent.len() == 9 {
                flaky.refuse_change_once(&change.change_id);
            }
            live.send_change(&change).await;
            sent.push((who, change));
        }
    }
    let mut seqs = [Vec::new(), Vec::new()];
    for (i, (who, change)) in sent.iter().enumerate() {
        let live = if *who == 0 { &mut a } else { &mut b };
        let outcome = live.outcome(&change.change_id).await;
        if i == 9 {
            assert_eq!(outcome.code(), RejectCode::ServerError, "the refused one");
        } else {
            seqs[*who].push(outcome.seq());
        }
    }
    for s in &seqs {
        assert!(
            s.windows(2).all(|w| w[0] < w[1]),
            "in each client's order: {s:?}"
        );
    }
    assert!(rejections(&a.seen).is_empty() && rejections(&b.seen).is_empty());
    let all: BTreeSet<Seq> = seqs.iter().flatten().copied().collect();
    assert_eq!(all, (1..=49).collect(), "one seq each, none lost");
    assert_eq!(head_seq(&server, &doc).await, 49);
    let ids = journal_ids(&server, &doc).await;
    assert_eq!(
        ids.iter().collect::<BTreeSet<_>>().len(),
        49,
        "one row per change"
    );
}

#[tokio::test]
async fn a_resend_of_an_id_memory_forgot_is_answered_and_hurts_nobody() {
    // (The one path left to a journal duplicate: memory lost an id it believed it held, as a race
    // would leave it. The others' changes in the same batch are judged again.)
    let (server, flaky) = TestServer::start_flaky_journal(|_| {}, slow(300)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let mut b = Live::connect(&server, &doc, &world.admin).await;
    let mut c = Live::connect(&server, &doc, &world.admin).await;
    let x = a.make_change(0, vec![var("a", 1)]);
    assert_eq!(a.resend(&x).await.seq(), 1);
    b.drain().await;
    c.drain().await;
    // The room no longer remembers it; A sends it again on the current head.
    server.room(&doc).forget_change_ids().await;
    let duplicates = flaky.duplicate_inserts();
    let b1 = b.make_change(1, vec![var("b", 1)]);
    b.send_change(&b1).await;
    let mut again = x.clone();
    again.base = 1;
    a.send_change(&again).await;
    let c1 = c.make_change(1, vec![var("c", 1)]);
    c.send_change(&c1).await;
    let b2 = b.make_change(1, vec![var("b2", 2)]);
    b.send_change(&b2).await;
    let c2 = c.make_change(1, vec![var("c2", 2)]);
    c.send_change(&c2).await;
    assert_eq!(
        a.outcome(&x.change_id).await,
        Outcome::Accepted(1),
        "the original seq"
    );
    for (live, changes) in [(&mut b, [&b1, &b2]), (&mut c, [&c1, &c2])] {
        for ch in changes {
            assert!(matches!(
                live.outcome(&ch.change_id).await,
                Outcome::Accepted(_)
            ));
        }
        assert!(rejections(&live.seen).is_empty(), "{:?}", live.seen);
    }
    let ids = journal_ids(&server, &doc).await;
    assert_eq!(ids.len(), 5);
    assert_eq!(
        ids.iter().collect::<BTreeSet<_>>().len(),
        5,
        "one row per change id"
    );
    assert_eq!(
        flaky.duplicate_inserts(),
        duplicates + 1,
        "it went through the journal's duplicate refusal and the re-judging"
    );
    // Everyone converges on the same document.
    let head = server.room(&doc).durable_head().await.unwrap();
    for live in [&mut a, &mut b, &mut c] {
        live.drain().await;
        assert_eq!(live.seq, head.seq);
    }
    let fresh = Live::connect(&server, &doc, &world.admin).await;
    assert_eq!(fresh.welcome.content, Some(head.doc));
}

#[tokio::test]
async fn after_a_restart_a_resend_with_a_new_base_is_known_from_the_join() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-laptop")).await;
    let mut b = Live::connect(&server, &doc, &world.admin).await;
    let x = a.make_change(0, vec![var("a", 1)]);
    assert_eq!(a.resend(&x).await.seq(), 1);
    assert_eq!(b.change(vec![var("b", 1)], vec![], vec![]).await.seq(), 2);
    assert_eq!(b.change(vec![var("b", 2)], vec![], vec![]).await.seq(), 3);
    a.close().await;
    let server = server.restart().await;
    let mut a2 = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-laptop")).await;
    let lookups = flaky.change_lookups();
    let mut again = x.clone();
    again.base = 3;
    assert_eq!(a2.resend(&again).await, Outcome::Accepted(1));
    assert_eq!(flaky.change_lookups(), lookups, "answered from memory");
    assert_eq!(head_seq(&server, &doc).await, 3);
}

#[tokio::test]
async fn while_a_duplicates_seq_is_looked_up_its_sender_hears_everything_in_order() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let mut b = Live::connect(&server, &doc, &world.admin).await;
    let x = a.make_change(0, vec![var("a", 1)]);
    assert_eq!(a.resend(&x).await.seq(), 1);
    b.drain().await;
    // The room forgets X; A sends it again, the journal refuses it as a duplicate, and the room
    // looks its seq up (held).
    server.room(&doc).forget_change_ids().await;
    flaky.hold_next_lookup();
    let mut again = x.clone();
    again.base = 1;
    a.send_change(&again).await;
    tokio::time::timeout(WAIT, flaky.next_lookup_gate.until_waiting(1))
        .await
        .expect("X's seq is being looked up");
    // A's next two changes are written meanwhile, and then one of B's.
    let a2 = a.make_change(1, vec![var("a2", 2)]);
    let a3 = a.make_change(1, vec![var("a3", 3)]);
    a.send_change(&a2).await;
    a.send_change(&a3).await;
    tokio::time::timeout(WAIT, async {
        while head_seq(&server, &doc).await < 3 {
            pause(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("A's two changes are durable");
    assert_eq!(b.change(vec![var("b", 1)], vec![], vec![]).await.seq(), 4);
    flaky.next_lookup_gate.open();
    // A hears the answers in the order it sent the changes, and every seq in order.
    let mut heard = Vec::new();
    while heard.len() < 4 {
        match a.recv().await {
            ServerMsg::Accepted { change_id, seq } => heard.push((change_id.to_string(), seq)),
            ServerMsg::Change(ev) => heard.push((format!("event {}", ev.seq), ev.seq)),
            ServerMsg::Rejected { .. } => panic!("refused: {:?}", a.seen),
            _ => {}
        }
    }
    assert_eq!(
        heard,
        [
            (x.change_id.to_string(), 1),
            (a2.change_id.to_string(), 2),
            (a3.change_id.to_string(), 3),
            ("event 4".to_owned(), 4),
        ]
    );
}

#[tokio::test]
async fn a_client_that_keeps_causing_duplicates_is_closed() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    for n in 0..3 {
        let change = a.make_change(a.seq, vec![var("a", n)]);
        flaky.refuse_change_once(&change.change_id);
        // (The journal says duplicate, but has no such row: it was not written.)
        assert_eq!(a.resend(&change).await.code(), RejectCode::ServerError);
    }
    let change = a.make_change(a.seq, vec![var("a", 4)]);
    flaky.refuse_change_once(&change.change_id);
    a.send_change(&change).await;
    assert_eq!(a.closed().await, (1008, "misbehaving client".into()));
}

#[tokio::test]
async fn a_resend_while_the_change_is_being_written_gets_its_seq_once() {
    let (server, _) = TestServer::start_flaky_journal(|_| {}, slow(400)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    let x = a.make_change(0, vec![var("a", 1)]);
    a.send_change(&x).await;
    // It reconnects while X is in the journal's batch, and sends X again.
    let mut a2 =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("ada-desktop")).await;
    assert_eq!(a.closed().await.0, 4409);
    assert_eq!(a2.resend(&x).await, Outcome::Accepted(1));
    let rest = a2.drain().await;
    assert!(
        rest.iter()
            .all(|m| !matches!(m, ServerMsg::Accepted { .. } | ServerMsg::Change(_))),
        "answered once: {rest:?}"
    );
    assert_eq!(
        journal_ids(&server, &doc).await,
        [Some(x.change_id.to_string())]
    );
}

#[tokio::test]
async fn a_clients_answers_stay_in_order_when_big_changes_are_judged_off_the_task() {
    let hooks = Arc::new(Hooks {
        // (So that B's ids are not all in memory, and its changes are looked up first.)
        max_remembered: 1,
        ..Hooks::default()
    });
    let h = hooks.clone();
    let (server, flaky) =
        TestServer::start_flaky_full(|_| {}, new_journal, move |s| s.room_hooks = h).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut first =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("order-b1")).await;
    many_changes(&mut first, 2, "first").await;
    first.close().await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let mut b = Live::connect_with(&server, &doc, &world.admin, Hello::client("order-b1")).await;
    let lookups = flaky.change_lookups();
    let big = |who: &str| -> Vec<Op> { (0..300).map(|n| var(&format!("{who}{n}"), n)).collect() };
    // B's big change waits for the journal lookup ...
    flaky.lookup_gate.shut();
    hooks.judge_gate.shut();
    let b1 = b.make_change(0, big("b"));
    b.send_change(&b1).await;
    tokio::time::timeout(WAIT, flaky.lookup_gate.until_waiting(1))
        .await
        .expect("B1 is being looked up");
    // ... while A's big change is being judged off the task, and B sends one that builds on B1.
    let a1 = a.make_change(2, big("a"));
    a.send_change(&a1).await;
    tokio::time::timeout(WAIT, hooks.judge_gate.until_waiting(1))
        .await
        .expect("A1 is being judged");
    let mut b2 = b.make_change(2, vec![var("b-after", 1)]);
    b2.depends = vec![b1.change_id.clone()];
    b.send_change(&b2).await;
    // B1's lookup comes back while A1 is still being judged; then A1's judgement comes back.
    let looked_up = || {
        flaky
            .lookup_log()
            .iter()
            .filter(|l| **l == "change id looked up")
            .count()
    };
    let before = looked_up();
    flaky.lookup_gate.open();
    let deadline = std::time::Instant::now() + WAIT;
    while looked_up() == before {
        assert!(
            std::time::Instant::now() < deadline,
            "B1's lookup never returned"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    hooks.judge_gate.open();
    let first_answer: Answer = b.expect().await;
    assert_eq!(
        first_answer.change_id, &*b1.change_id,
        "B1 is answered first"
    );
    let s1 = first_answer.outcome.seq();
    let s2 = b.outcome(&b2.change_id).await.seq();
    assert!(s1 < s2, "{s1} {s2}");
    assert!(matches!(
        a.outcome(&a1.change_id).await,
        Outcome::Accepted(_)
    ));
    assert!(
        flaky.change_lookups() > lookups,
        "B1 went through the journal lookup"
    );
}

#[tokio::test]
async fn what_a_connection_may_queue_is_bounded() {
    // A room that remembers one id, so that these clients' ids are not all in memory and each new
    // change is looked up in the (slow) journal first.
    let hooks = Hooks {
        max_remembered: 1,
        ..Hooks::default()
    };
    let (server, flaky) = TestServer::start_flaky_full(
        |s| s.max_change_bytes = 20000,
        new_journal,
        |s| s.room_hooks = Arc::new(hooks),
    )
    .await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    for client in ["queue-a1", "queue-b1"] {
        let mut first =
            Live::connect_with(&server, &doc, &world.admin, Hello::client(client)).await;
        many_changes(&mut first, 2, client).await;
        first.close().await;
    }
    flaky.lookup_delay(Duration::from_secs(3));
    // Bytes: behind a change that waits for the journal, 96 kB of changes (the limit is 80 kB).
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("queue-a1")).await;
    let wait = a.make_change(0, vec![var("wait", 1)]);
    a.send_change(&wait).await;
    let pad = "p".repeat(16_000);
    for n in 0..6 {
        let change = a.make_change(1, vec![var(&format!("pad{n}"), pad.clone())]);
        a.send_change(&change).await;
    }
    assert_eq!(a.closed().await.0, 4408);
    // Count: 1,100 small messages behind one that waits.
    let mut b = Live::connect_with(&server, &doc, &world.admin, Hello::client("queue-b1")).await;
    let wait = b.make_change(0, vec![var("wait", 2)]);
    b.send_change(&wait).await;
    for _ in 0..1100 {
        b.send(&oswx_core::wire::ClientMsg::Ping).await;
    }
    assert_eq!(b.closed().await.0, 4408);
}

#[tokio::test]
async fn an_unreadable_frame_is_answered_after_the_answers_before_it() {
    let (server, _) = TestServer::start_flaky_journal(|_| {}, slow(300)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let change = a.make_change(0, vec![var("a", 1)]);
    a.send_change(&change).await;
    a.send_raw(vec![0xc1]).await;
    a.send_text("text").await;
    match a.recv().await {
        ServerMsg::Accepted { change_id, seq } => {
            assert_eq!((&*change_id, seq), (&*change.change_id, 1));
        }
        other => panic!("the change's answer comes first, got {other:?}"),
    }
    assert_eq!(a.expect::<ErrorMsg>().await.code, "bad_message");
    assert_eq!(a.expect::<ErrorMsg>().await.code, "bad_message");
}

#[tokio::test]
async fn a_read_only_connection_is_never_looked_up_in_the_journal() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let (viewer, _) = world
        .invite(&server, "vi@example.com", None, Some("viewer"), "member")
        .await;
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    assert_eq!(a.change(vec![var("a", 1)], vec![], vec![]).await.seq(), 1);
    a.close().await;
    let server = server.restart().await;
    let mut v = Live::connect(&server, &doc, &viewer).await;
    let lookups = flaky.change_lookups();
    let old_base = v.change_on(0, vec![var("v", 1)]).await;
    assert_eq!(old_base.code(), RejectCode::ReadOnly);
    assert_eq!(flaky.change_lookups(), lookups);
}

#[tokio::test]
async fn a_change_may_refer_to_at_most_4096_blobs() {
    let (server, blobs) = TestServer::start_blobs(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let refs: serde_json::Map<String, serde_json::Value> = (0..4097)
        .map(|n| (format!("r{n}"), json!({"$blob": format!("{n:064x}")})))
        .collect();
    let outcome = a.change(vec![var("refs", refs)], vec![], vec![]).await;
    assert_eq!(outcome.code(), RejectCode::Invalid);
    assert_eq!(blobs.exists_calls(), 0, "storage was not asked");
}

#[tokio::test]
async fn the_server_can_make_a_change_that_everyone_hears_and_a_reload_judges_alike() {
    let (server, world) = world().await;
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let mut b = Live::connect(&server, &doc, &world.admin).await;
    assert_eq!(a.change(vec![set_depth(5)], vec![], vec![]).await.seq(), 1);
    let room = server.room(&doc);
    let seq = room
        .server_change(
            vec![set_depth(42), var("restored", true)],
            "restore to 0",
            &world.admin_id,
            "Ada",
            ServerChangeOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(seq, 2);
    for live in [&mut a, &mut b] {
        let ev = loop {
            let ev: ChangeEvent = live.expect().await;
            if ev.seq == 2 {
                break ev;
            }
        };
        assert_eq!((&*ev.client_id, &*ev.change_id), ("~server", ""));
        assert_eq!(
            (&*ev.command, ev.author_name.as_str()),
            ("restore to 0", "Ada")
        );
        assert_eq!(ev.ops, vec![set_depth(42), var("restored", true)]);
    }
    // Refused on its merits like any change.
    let refused = room
        .server_change(
            vec![set(&["features", "gone", "x"], json!(1))],
            "restore",
            &world.admin_id,
            "Ada",
            ServerChangeOptions::default(),
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(ServerChangeError::Refused(Refusal::Invalid(_)))
        ),
        "{refused:?}"
    );
    let catch_up =
        Live::connect_with(&server, &doc, &world.admin, Hello::default().last_seq(0)).await;
    let events = catch_up.welcome.changes.unwrap();
    assert_eq!(
        (&*events[1].client_id, &*events[1].change_id),
        ("~server", "")
    );
    let memory = room.durable_head().await.unwrap();
    a.close().await;
    b.close().await;
    let server = server.restart().await;
    let (loaded, _) = oswx_server::snapshot::load_head(
        server.state.store.as_ref(),
        server.state.blobs.as_ref(),
        &doc,
    )
    .await
    .unwrap();
    assert_eq!(loaded.seq, memory.seq);
    assert_eq!(loaded.doc, memory.doc);
    assert_eq!(loaded.index.to_wire(), memory.index.to_wire());
}

#[tokio::test]
async fn a_snapshot_taken_while_changes_are_in_flight_holds_only_durable_state() {
    let (server, _) = TestServer::start_flaky_journal(|s| s.snapshot_every = 2, slow(100)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let mut changes = Vec::new();
    for n in 0..20 {
        let change = a.make_change(0, vec![var(&format!("v{n}"), n)]);
        a.send_change(&change).await;
        changes.push(change);
    }
    for change in &changes {
        a.outcome(&change.change_id).await.seq();
    }
    // (A burst lands in one batch, and one snapshot is written at a time: a few more changes give
    // the next one.)
    for n in 0..4 {
        a.change(vec![var("after", n)], vec![], vec![]).await.seq();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let deadline = tokio::time::Instant::now() + WAIT;
    while server.room_status(&doc).await.snapshot_seq < 20 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let store = server.state.store.as_ref();
    let mut rows = BTreeSet::new();
    for s in 1..=24 {
        if let Some(row) = store.snapshot_at_or_before(&doc, s).await.unwrap() {
            rows.insert((row.seq, row.key));
        }
    }
    assert!(rows.len() >= 3, "{rows:?}"); // (with the one the document was created with)
    for (seq, key) in rows {
        let bytes = server.state.blobs.get(&key).await.unwrap().unwrap();
        let (snap, _, at) = oswx_server::snapshot::decode(&bytes).unwrap();
        assert_eq!(at as i64, seq);
        let replayed =
            oswx_server::snapshot::state_at(store, server.state.blobs.as_ref(), &doc, seq)
                .await
                .unwrap();
        assert_eq!(
            snap, replayed,
            "the snapshot at {seq} is the durable state at {seq}"
        );
    }
}

#[tokio::test]
async fn the_index_is_pruned_before_a_snapshot_and_a_reload_judges_the_same() {
    let hooks = Hooks {
        index_keep: 5,
        ..Hooks::default()
    };
    let server =
        TestServer::start_custom(|s| s.snapshot_every = 5, |s| s.room_hooks = Arc::new(hooks))
            .await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    for n in 0..25 {
        let seq = a
            .change(vec![var(&format!("v{n}"), n)], vec![], vec![])
            .await
            .seq();
        if seq % 5 == 0 {
            // Each snapshot is waited for, so that the next is due five changes after it whatever
            // time the store takes to write one (the last is then of seq 25).
            let deadline = tokio::time::Instant::now() + WAIT;
            while server.room_status(&doc).await.snapshot_seq < seq {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    assert_eq!(server.room_status(&doc).await.snapshot_seq, 25);
    let memory = server.room(&doc).durable_head().await.unwrap();
    assert_eq!(memory.index.floor(), 20, "pruned to 25 - 5");
    // A change on a base below the floor is too old now.
    assert_eq!(
        a.change_on(3, vec![var("late", 1)]).await.code(),
        RejectCode::TooOld
    );
    a.close().await;
    let server = server.restart().await;
    let (loaded, _) = oswx_server::snapshot::load_head(
        server.state.store.as_ref(),
        server.state.blobs.as_ref(),
        &doc,
    )
    .await
    .unwrap();
    assert_eq!(loaded.seq, 25);
    assert_eq!(loaded.index.to_wire(), memory.index.to_wire());
}

// ------------------------------------------------------------------ fix round 2

/// `n` changes from `live`, pipelined, each on its own variable; answers their change ids in order.
async fn many_changes(live: &mut Live, n: usize, tag: &str) -> Vec<oswx_core::Change> {
    let mut changes = Vec::new();
    for i in 0..n {
        let change = live.make_change(live.seq, vec![var(&format!("{tag}{i}"), i as i64)]);
        live.send_change(&change).await;
        changes.push(change);
    }
    for change in &changes {
        live.outcome(&change.change_id).await.seq();
    }
    changes
}

#[tokio::test]
async fn old_ids_resent_ahead_of_others_never_reach_the_journal_or_hurt_anyone() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    // The hostile client has more changes here than a join loads.
    let mut h = Live::connect_with(&server, &doc, &world.admin, Hello::client("hostile-1")).await;
    let old = many_changes(&mut h, 1005, "h").await;
    h.close().await;
    let server = server.restart().await;
    let mut h = Live::connect_with(&server, &doc, &world.admin, Hello::client("hostile-1")).await;
    let mut v = Live::connect(&server, &doc, &world.admin).await;
    let head = v.welcome.seq;
    let duplicates = flaky.duplicate_inserts();
    for change in &old[..4] {
        let mut again = change.clone();
        again.base = head;
        h.send_change(&again).await;
    }
    let mine = v.make_change(head, vec![var("victim", 1)]);
    v.send_change(&mine).await;
    for (n, change) in old[..4].iter().enumerate() {
        assert_eq!(
            h.outcome(&change.change_id).await,
            Outcome::Accepted(n as Seq + 1),
            "the original seq"
        );
    }
    assert_eq!(v.outcome(&mine.change_id).await.seq(), head + 1);
    assert!(rejections(&v.seen).is_empty(), "{:?}", v.seen);
    assert_eq!(
        flaky.duplicate_inserts(),
        duplicates,
        "no duplicate reached the journal"
    );
    assert!(h.closed.is_none());
}

#[tokio::test]
async fn an_ordinary_client_sends_new_changes_without_store_lookups() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("ordinary-1")).await;
    many_changes(&mut a, 20, "a").await;
    a.close().await;
    let server = server.restart().await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("ordinary-1")).await;
    let lookups = flaky.change_lookups();
    // New changes, one of them made offline on an old base.
    assert!(matches!(
        a.change_on(3, vec![var("offline", 1)]).await,
        Outcome::Accepted(_)
    ));
    many_changes(&mut a, 20, "b").await;
    assert_eq!(
        flaky.change_lookups(),
        lookups,
        "the hot path asks the store nothing"
    );
}

#[tokio::test]
async fn reconnecting_again_and_again_does_not_grow_the_rooms_memory() {
    let (server, world) = world().await;
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect_with(&server, &doc, &world.admin, Hello::client("looping-1")).await;
    many_changes(&mut a, 1001, "a").await;
    a.close().await;
    let _watcher = Live::connect(&server, &doc, &world.admin).await;
    let again = Live::connect_with(&server, &doc, &world.admin, Hello::client("looping-1")).await;
    again.close().await;
    let before = server.room_status(&doc).await.remembered;
    for _ in 0..1000 {
        let again =
            Live::connect_with(&server, &doc, &world.admin, Hello::client("looping-1")).await;
        again.close().await;
    }
    assert_eq!(server.room_status(&doc).await.remembered, before);
}

#[tokio::test]
async fn a_change_that_builds_on_a_resent_one_is_judged_with_it() {
    let (server, _) = TestServer::start_flaky_journal(|_| {}, slow(300)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let x = a.make_change(0, vec![var("x", 1)]);
    assert_eq!(a.resend(&x).await.seq(), 1);
    // The room lost X from memory (a race), then A sends X again and Y on top of it.
    server.room(&doc).forget_change_ids().await;
    let mut again = x.clone();
    again.base = 1;
    a.send_change(&again).await;
    let mut y = a.make_change(1, vec![var("y", 1)]);
    y.depends = vec![x.change_id.clone()];
    a.send_change(&y).await;
    assert_eq!(a.outcome(&x.change_id).await, Outcome::Accepted(1));
    assert_eq!(a.outcome(&y.change_id).await, Outcome::Accepted(2));
}

#[tokio::test]
async fn the_server_puts_an_item_back_with_its_original_id_after_its_tombstone_is_pruned() {
    let hooks = Hooks {
        index_keep: 1,
        ..Hooks::default()
    };
    let server =
        TestServer::start_custom(|s| s.snapshot_every = 2, |s| s.room_hooks = Arc::new(hooks))
            .await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    assert_eq!(
        a.change(vec![remove(&["features"], "f2")], vec![], vec![])
            .await
            .seq(),
        1
    );
    for n in 0..5 {
        a.change(vec![var("v", n)], vec![], vec![]).await.seq();
    }
    let deadline = tokio::time::Instant::now() + WAIT;
    while server.room_status(&doc).await.snapshot_seq < 4 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let head = server.room(&doc).durable_head().await.unwrap();
    assert!(head.index.floor() > 1, "the removal's mark is pruned");
    let mut f2 = feature("f2", "Boss-Extrude1");
    f2["type"] = json!("extrude");
    let put_back = insert(&["features"], f2, after_f2());
    let seq = server
        .room(&doc)
        .server_change(
            vec![put_back],
            "restore to 0",
            &world.admin_id,
            "Ada",
            ServerChangeOptions::default(),
        )
        .await;
    assert_eq!(seq, Ok(7));
}

#[tokio::test]
async fn a_viewer_joining_loads_no_change_ids() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let (viewer, _) = world
        .invite(&server, "vi@example.com", None, Some("viewer"), "member")
        .await;
    let doc = world.document(&server, None, None, None).await;
    let preloads = flaky.preloads();
    let _v = Live::connect(&server, &doc, &viewer).await;
    assert_eq!(flaky.preloads(), preloads);
    let _e = Live::connect(&server, &doc, &world.admin).await;
    assert_eq!(flaky.preloads(), preloads + 1);
}

#[tokio::test]
async fn once_memory_forgets_a_clients_id_its_next_unknown_id_is_looked_up() {
    let hooks = Hooks {
        max_remembered: 50,
        ..Hooks::default()
    };
    let (server, flaky) =
        TestServer::start_flaky_full(|_| {}, new_journal, |s| s.room_hooks = Arc::new(hooks)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    many_changes(&mut a, 40, "a").await;
    let lookups = flaky.change_lookups();
    assert!(matches!(
        a.change(vec![var("n", 1)], vec![], vec![]).await,
        Outcome::Accepted(_)
    ));
    assert_eq!(
        flaky.change_lookups(),
        lookups,
        "nothing forgotten yet: no lookup"
    );
    // Past the room's maximum, its oldest ids are forgotten ...
    many_changes(&mut a, 20, "b").await;
    let status = server.room_status(&doc).await;
    assert!(status.remembered.1 <= 50, "{:?}", status.remembered);
    // ... and from then on an id memory does not hold is asked of the journal.
    let lookups = flaky.change_lookups();
    assert!(matches!(
        a.change(vec![var("n", 2)], vec![], vec![]).await,
        Outcome::Accepted(_)
    ));
    assert_eq!(flaky.change_lookups(), lookups + 1);
}

// ------------------------------------------------------------------ fix round 3

#[tokio::test]
async fn a_reconnect_whose_preload_raced_a_lost_room_still_knows_its_changes() {
    let (server, flaky) = TestServer::start_flaky_journal(|_| {}, slow(300)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut c1 = Live::connect_with(&server, &doc, &world.admin, Hello::client("flaky-net")).await;
    // Four changes wait in the journal's batch; that batch will land but report an error, so the
    // room is lost (4410).
    let mut changes = Vec::new();
    for n in 0..4 {
        let change = c1.make_change(0, vec![var(&format!("x{n}"), n)]);
        c1.send_change(&change).await;
        changes.push(change);
    }
    flaky.commit_then_fail(true);
    // The client reconnects meanwhile; its preload reads before the batch lands, and answers late.
    flaky.preload_delay(Duration::from_millis(1000));
    let reconnect = Live::connect_with(&server, &doc, &world.admin, Hello::client("flaky-net"));
    let lost = async {
        assert_eq!(c1.closed().await.0, 4410);
        flaky.commit_then_fail(false);
    };
    let (mut c2, ()) = tokio::join!(reconnect, lost);
    flaky.preload_delay(Duration::ZERO);
    let duplicates = flaky.duplicate_inserts();
    for (n, change) in changes.iter().enumerate() {
        let mut again = change.clone();
        again.base = c2.seq;
        assert_eq!(c2.resend(&again).await, Outcome::Accepted(n as Seq + 1));
    }
    assert_eq!(flaky.duplicate_inserts(), duplicates);
    assert!(c2.closed.is_none(), "{:?}", c2.closed);
    assert_eq!(head_seq(&server, &doc).await, 4);
}

#[tokio::test]
async fn a_long_standing_client_stays_complete_through_thousands_of_changes() {
    let (server, flaky) = TestServer::start_flaky(|s| s.snapshot_every = 100).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a =
        Live::connect_with(&server, &doc, &world.admin, Hello::client("long-standing")).await;
    assert!(matches!(
        a.change(vec![var("a", 0)], vec![], vec![]).await,
        Outcome::Accepted(_)
    ));
    // Someone else makes more changes than the room used to keep before a snapshot. `a` reads
    // after every 400 (a client that read nothing for 5,200 would pass `MAX_QUEUED` wherever the
    // socket's buffers are small, as on macOS, and be closed as too slow).
    let mut b = Live::connect(&server, &doc, &world.admin).await;
    for round in 0..13 {
        many_changes(&mut b, 400, &format!("b{round}-")).await;
        a.drain().await;
    }
    assert!(
        server.room_status(&doc).await.snapshot_seq >= 1000,
        "snapshots were written"
    );
    let lookups = flaky.change_lookups();
    assert!(matches!(
        a.change(vec![var("a", 1)], vec![], vec![]).await,
        Outcome::Accepted(_)
    ));
    assert_eq!(
        flaky.change_lookups(),
        lookups,
        "still no store lookup for it"
    );
}

#[tokio::test]
async fn a_preload_never_turns_a_change_being_written_into_a_durable_one() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut c1 = Live::connect_with(&server, &doc, &world.admin, Hello::client("racing-1")).await;
    let x = c1.make_change(0, vec![var("x", 1)]);
    // The journal's commit lands at once but is reported a second later.
    flaky.commit_delay(Duration::from_millis(1000));
    c1.send_change(&x).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    // A reconnect now reads X from the journal; the room still has it as being written.
    let mut c2 = Live::connect_with(&server, &doc, &world.admin, Hello::client("racing-1")).await;
    flaky.commit_delay(Duration::ZERO);
    let sent = std::time::Instant::now();
    assert_eq!(c2.resend(&x).await, Outcome::Accepted(1));
    assert!(
        sent.elapsed() >= Duration::from_millis(300),
        "answered when the journal reported it, not from the preload ({:?})",
        sent.elapsed()
    );
}

#[tokio::test]
async fn clients_that_leave_are_not_kept_as_complete() {
    let (server, world) = world().await;
    let doc = world.document(&server, None, None, None).await;
    let _watcher = Live::connect(&server, &doc, &world.admin).await;
    for _ in 0..30 {
        let live = Live::connect(&server, &doc, &world.admin).await;
        live.close().await;
    }
    let deadline = tokio::time::Instant::now() + WAIT;
    while server.room_status(&doc).await.complete_clients != 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} complete clients",
            server.room_status(&doc).await.complete_clients
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn resending_one_change_over_and_over_while_it_is_written_is_bounded() {
    // (A batch that lands only after 5 s: the answers wait that long.)
    let (server, _) = TestServer::start_flaky_journal(|_| {}, slow(5000)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut a = Live::connect(&server, &doc, &world.admin).await;
    let x = a.make_change(0, vec![var("x", 1)]);
    let started = std::time::Instant::now();
    for _ in 0..2100 {
        a.send_change(&x).await;
    }
    // Closed as soon as its waiting answers pass the bound, not when they are all sent at once.
    assert_eq!(a.closed().await.0, 4408);
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
}
