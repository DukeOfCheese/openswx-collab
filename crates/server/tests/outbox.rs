//! The outbox: an event is written in the change's own transaction and delivered to the extension
//! by a job, again if need be. Runs on whichever database the suite uses.

mod common;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{LogCapture, PASSWORD, TestServer, World, new_journal};
use oswx_server::clock::Clock;
use oswx_server::ext::{Context, Delivery, Event, Extensions};
use oswx_server::jobs::{self, JobLease, LostJobLease};
use oswx_server::outbox::{self, OUTBOX_BATCH, OUTBOX_PAYLOAD_MAX, WARNED_MAX};
use oswx_server::room::Gate;
use oswx_server::state::AppState;
use oswx_server::store::{NewOutboxRow, OutboxRow};
use reqwest::StatusCode;
use serde_json::json;

fn row(kind: &'static str, source_id: Option<i64>) -> NewOutboxRow {
    NewOutboxRow {
        created_at: 1.0,
        org_id: None,
        kind,
        payload: "{}".to_owned(),
        source_id,
    }
}

async fn insert(server: &TestServer, rows: &[NewOutboxRow]) -> Vec<bool> {
    let mut tx = server.state.store.begin().await.unwrap();
    let mut written = Vec::new();
    for row in rows {
        written.push(tx.insert_outbox(row).await.unwrap());
    }
    tx.commit().await.unwrap();
    written
}

#[tokio::test]
async fn rows_come_back_in_id_order_by_kind() {
    let server = TestServer::start().await;
    insert(
        &server,
        &[row("event", None), row("other", None), row("event", None)],
    )
    .await;
    let store = &server.state.store;
    let got = store.outbox_after(&["event"], 0, 10).await.unwrap();
    assert_eq!(got.len(), 2);
    assert!(got[0].id < got[1].id);
    let rest = store.outbox_after(&["event"], got[0].id, 10).await.unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(
        store
            .outbox_after(&["event", "other"], 0, 2)
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn a_repeated_source_is_ignored() {
    let server = TestServer::start().await;
    let written = insert(
        &server,
        &[
            row("event", Some(7)),
            row("event", Some(7)),
            row("event", None),
            row("event", None),
        ],
    )
    .await;
    assert_eq!(written, [true, false, true, true]);
}

/// A delivered row is deleted, and its id is how a repeat is recognised: it is not given again.
#[tokio::test]
async fn the_id_of_a_deleted_row_is_not_given_again() {
    let server = TestServer::start().await;
    insert(&server, &[row("event", None)]).await;
    let first = server
        .state
        .store
        .outbox_after(&["event"], 0, 10)
        .await
        .unwrap()[0]
        .id;
    let mut tx = server.state.store.begin().await.unwrap();
    assert_eq!(tx.delete_outbox(&[first]).await.unwrap(), 1);
    tx.commit().await.unwrap();
    insert(&server, &[row("event", None)]).await;
    let second = server
        .state
        .store
        .outbox_after(&["event"], 0, 10)
        .await
        .unwrap()[0]
        .id;
    assert!(second > first, "{second} after {first}");
}

#[test]
fn the_migration_declares_its_scope() {
    for dialect in ["sqlite", "postgres"] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("migrations")
            .join(dialect)
            .join("0008_outbox.sql");
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().next(), Some("-- scope: region"), "{dialect}");
    }
}

// ------------------------------------------------------------------ delivery

/// How [`Recorder`] refuses its next event.
#[derive(Clone, Copy, Debug)]
enum Refuse {
    Err,
    Panic,
    Hang,
}

/// An extension that keeps every delivery it was asked to take, and can be told to fail, panic
/// or hang on the next one (or on a chosen event), to refuse everything, or to wait at its gate.
#[derive(Default)]
struct Recorder {
    seen: Mutex<Vec<Delivery>>,
    refuse: Mutex<Option<Refuse>>,
    /// Refused once, when it is delivered.
    refused: Mutex<Option<Event>>,
    closed: AtomicBool,
    gate: Gate,
    /// The calls that got past the gate.
    passed: AtomicUsize,
}

impl Recorder {
    fn seen(&self) -> Vec<Delivery> {
        self.seen.lock().unwrap().clone()
    }

    fn ids(&self) -> Vec<i64> {
        self.seen().iter().map(|d| d.id).collect()
    }

    fn refuse_next(&self, how: Refuse) {
        *self.refuse.lock().unwrap() = Some(how);
    }
}

#[async_trait]
impl Extensions for Recorder {
    fn hook_timeout(&self) -> Duration {
        Duration::from_secs(2)
    }

    async fn on_event(&self, delivery: &Delivery) -> anyhow::Result<()> {
        self.seen.lock().unwrap().push(delivery.clone());
        self.gate.pass().await;
        self.passed.fetch_add(1, Ordering::SeqCst);
        if self.closed.load(Ordering::SeqCst) {
            anyhow::bail!("closed");
        }
        if self
            .refused
            .lock()
            .unwrap()
            .take_if(|e| *e == delivery.event)
            .is_some()
        {
            anyhow::bail!("not this one");
        }
        let refuse = self.refuse.lock().unwrap().take();
        match refuse {
            None => Ok(()),
            Some(Refuse::Err) => anyhow::bail!("not this time"),
            Some(Refuse::Panic) => panic!("not this time"),
            Some(Refuse::Hang) => {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            }
        }
    }
}

async fn start() -> (TestServer, Arc<Recorder>) {
    let recorder = Arc::new(Recorder::default());
    let server = TestServer::start_ext(recorder.clone(), |_| {}).await;
    (server, recorder)
}

fn event(n: usize) -> Event {
    Event::SignedIn {
        user: format!("user{n}"),
    }
}

async fn record(server: &TestServer, event: &Event) {
    let ctx = Context::cli().with_actor("someone");
    outbox::record_alone(&server.state, &ctx, event)
        .await
        .unwrap();
}

async fn rows(server: &TestServer) -> i64 {
    server.scalar("SELECT COUNT(*) FROM event_outbox").await
}

/// The job's lease, taken for this server's own node.
async fn lease(server: &TestServer) -> JobLease {
    let timing = server.state.cluster.timing();
    jobs::claim(
        server.state.store.as_ref(),
        outbox::JOB,
        &server.state.node_id,
        timing.clock.now(),
        timing.dead_after,
    )
    .await
    .unwrap()
    .expect("the job is this node's to take")
}

#[tokio::test]
async fn an_event_is_delivered_once_and_removed() {
    let (server, recorder) = start().await;
    let before = server.state.clock.now();
    record(&server, &event(1)).await;
    server.drained().await;
    let seen = recorder.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].event, event(1));
    assert_eq!(seen[0].ctx.actor.as_deref(), Some("someone"));
    assert_eq!(seen[0].ctx.client.as_deref(), Some("cli"));
    assert_eq!(seen[0].source_id, None);
    assert!(seen[0].created_at >= before);
    assert!(seen[0].id > 0);
    assert_eq!(rows(&server).await, 0);
}

#[tokio::test]
async fn a_held_outbox_delivers_nothing() {
    let (server, recorder) = start().await;
    server.hold_outbox().await;
    record(&server, &event(1)).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(recorder.seen().is_empty());
    assert_eq!(rows(&server).await, 1);
    server.release_outbox();
    server.drained().await;
    assert_eq!(recorder.seen().len(), 1);
}

#[tokio::test]
async fn an_event_survives_a_crash_before_delivery() {
    let (first, recorder) = start().await;
    first.hold_outbox().await;
    let mut held = None;
    let second = first
        .second_node_custom(
            |_| {},
            |s| held = Some(s.room_hooks.outbox_hold.clone().try_write_owned().unwrap()),
        )
        .await;
    record(&first, &event(1)).await;
    let gone = first.state.node_id.clone();
    first.crash().await;
    // (The dead node's row is made old, rather than waiting `dead_after` out.)
    second
        .sql(&format!(
            "UPDATE nodes SET seen_at = 0 WHERE node_id = '{gone}'"
        ))
        .await;
    assert!(recorder.seen().is_empty());
    drop(held);
    second.drained().await;
    assert_eq!(recorder.seen().len(), 1);
    assert_eq!(rows(&second).await, 0);
}

#[tokio::test]
async fn a_crash_after_delivery_repeats_the_same_id() {
    let (server, recorder) = start().await;
    let hooks = server.state.room_hooks.clone();
    hooks.outbox_before_delete.shut();
    record(&server, &event(1)).await;
    hooks.outbox_before_delete.until_waiting(1).await;
    // (Stopping the server ends the run where it stands: delivered, not yet deleted.)
    let server = server.restart().await;
    hooks.outbox_before_delete.open();
    server.drained().await;
    let ids = recorder.ids();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1]);
}

#[tokio::test]
async fn a_failing_extension_is_tried_again_in_order() {
    for how in [Refuse::Err, Refuse::Panic, Refuse::Hang] {
        let (server, recorder) = start().await;
        server.hold_outbox().await;
        for n in 0..3 {
            record(&server, &event(n)).await;
        }
        recorder.refuse_next(how);
        server.release_outbox();
        server.drained().await;
        let seen = recorder.seen();
        let events: Vec<Event> = seen.iter().map(|d| d.event.clone()).collect();
        assert_eq!(events, [event(0), event(0), event(1), event(2)], "{how:?}");
        assert_eq!(seen[0].id, seen[1].id, "{how:?}");
    }
}

#[tokio::test]
async fn what_was_delivered_before_a_failure_is_removed() {
    let (server, recorder) = start().await;
    server.hold_outbox().await;
    for n in 0..3 {
        record(&server, &event(n)).await;
    }
    *recorder.refused.lock().unwrap() = Some(event(1));
    let lease = lease(&server).await;
    assert_eq!(outbox::drain(&server.state, &lease).await.unwrap(), 1);
    assert_eq!(rows(&server).await, 2);
    assert_eq!(outbox::drain(&server.state, &lease).await.unwrap(), 2);
    let events: Vec<Event> = recorder.seen().into_iter().map(|d| d.event).collect();
    assert_eq!(events, [event(0), event(1), event(1), event(2)]);
    assert_eq!(rows(&server).await, 0);
}

#[tokio::test]
async fn a_holder_that_lost_its_lease_deletes_nothing() {
    let (first, recorder) = start().await;
    first.hold_outbox().await;
    let mut held = None;
    let second = first
        .second_node_custom(
            |_| {},
            |s| held = Some(s.room_hooks.outbox_hold.clone().try_write_owned().unwrap()),
        )
        .await;
    record(&first, &event(1)).await;
    record(&first, &event(2)).await;
    age_rows(&first).await;
    let stale = lease(&first).await;
    recorder.gate.shut();
    let state = first.state.clone();
    let paused = tokio::spawn(async move { outbox::drain(&state, &stale).await });
    recorder.gate.until_waiting(1).await;
    // The first node is silent for longer than `dead_after`, as the second sees it.
    let timing = second.state.cluster.timing();
    jobs::claim(
        second.state.store.as_ref(),
        outbox::JOB,
        &second.state.node_id,
        timing.clock.now() + 2.0 * timing.dead_after,
        timing.dead_after,
    )
    .await
    .unwrap()
    .expect("the second node takes the job");
    recorder.gate.open();
    let error = paused.await.unwrap().unwrap_err();
    assert!(error.downcast_ref::<LostJobLease>().is_some(), "{error:#}");
    assert_eq!(rows(&first).await, 2);
    assert_eq!(oldest(&first), 0.0, "the rows are no longer this node's");
}

#[tokio::test]
async fn an_unreadable_row_is_kept_and_passed_over() {
    let (server, recorder) = start().await;
    server.hold_outbox().await;
    // More than a batch of them, so that they cannot hold up the next batch either.
    let unreadable = i64::from(u16::try_from(OUTBOX_BATCH).unwrap()) + 1;
    for _ in 0..unreadable {
        server
            .sql(
                "INSERT INTO event_outbox (created_at, kind, payload) \
                 VALUES (1.0, 'event', '{\"event\":{\"type\":\"from_the_future\"}}')",
            )
            .await;
    }
    record(&server, &event(1)).await;
    let lease = lease(&server).await;
    assert_eq!(outbox::drain(&server.state, &lease).await.unwrap(), 1);
    assert_eq!(recorder.seen().len(), 1);
    assert_eq!(rows(&server).await, unreadable);
    assert!(oldest(&server) > 1_000.0, "they still wait");
}

/// The gauge of the oldest waiting row, as `/metrics` tells it.
fn oldest(server: &TestServer) -> f64 {
    oswx_server::metrics::render(&server.state)
        .lines()
        .find_map(|l| l.strip_prefix("oswx_collab_outbox_oldest_seconds "))
        .expect("the gauge")
        .parse()
        .unwrap()
}

#[tokio::test]
async fn the_gauge_tells_how_long_the_oldest_row_has_waited() {
    let (server, recorder) = start().await;
    server.hold_outbox().await;
    assert_eq!(oldest(&server), 0.0);
    record(&server, &event(1)).await;
    age_rows(&server).await;
    let lease = lease(&server).await;
    recorder.refuse_next(Refuse::Err);
    outbox::drain(&server.state, &lease).await.unwrap();
    assert!(oldest(&server) >= 100.0);
    outbox::drain(&server.state, &lease).await.unwrap();
    assert_eq!(oldest(&server), 0.0);
}

#[tokio::test]
async fn without_an_extension_nothing_is_written() {
    let server = TestServer::start().await;
    record(&server, &event(1)).await;
    let mut tx = server.state.store.begin().await.unwrap();
    outbox::record(
        tx.as_mut(),
        server.state.ext.as_ref(),
        1.0,
        &Context::cli(),
        &event(1),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(rows(&server).await, 0);
}

#[tokio::test]
async fn a_row_carries_its_organisation() {
    let (server, _recorder) = start().await;
    server.hold_outbox().await;
    record(
        &server,
        &Event::OrgRenamed {
            org: "an_org".into(),
            by: "someone".into(),
        },
    )
    .await;
    let row: OutboxRow = server
        .state
        .store
        .outbox_after(&["event"], 0, 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(row.org_id.as_deref(), Some("an_org"));
}

#[tokio::test]
async fn a_payload_over_the_limit_is_refused() {
    let (server, _recorder) = start().await;
    let event = Event::ProviderLinked {
        user: "someone".into(),
        provider: "x".repeat(OUTBOX_PAYLOAD_MAX),
    };
    let refused = outbox::record_alone(&server.state, &Context::cli(), &event).await;
    assert!(refused.is_err());
    assert_eq!(rows(&server).await, 0);
}

/// Makes every waiting row 100 s older.
async fn age_rows(server: &TestServer) {
    server
        .sql("UPDATE event_outbox SET created_at = created_at - 100")
        .await;
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let waited = async {
        while !ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), waited)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
}

#[tokio::test]
async fn the_gauge_is_told_while_a_run_is_still_delivering() {
    let (server, recorder) = start().await;
    server.hold_outbox().await;
    record(&server, &event(1)).await;
    age_rows(&server).await;
    let lease = lease(&server).await;
    recorder.gate.shut();
    let state = server.state.clone();
    let run = tokio::spawn(async move { outbox::drain(&state, &lease).await });
    recorder.gate.until_waiting(1).await;
    assert!(oldest(&server) >= 100.0);
    recorder.gate.open();
    run.await.unwrap().unwrap();
    assert_eq!(oldest(&server), 0.0);
}

#[tokio::test]
async fn a_node_that_finds_the_job_held_elsewhere_reports_nothing_waiting() {
    let (first, recorder) = start().await;
    recorder.closed.store(true, Ordering::SeqCst);
    let mut held = None;
    let second = first
        .second_node_custom(
            |_| {},
            |s| held = Some(s.room_hooks.outbox_hold.clone().try_write_owned().unwrap()),
        )
        .await;
    record(&first, &event(1)).await;
    age_rows(&first).await;
    until("the first node's gauge", || oldest(&first) >= 100.0).await;
    let timing = second.state.cluster.timing();
    jobs::claim(
        second.state.store.as_ref(),
        outbox::JOB,
        &second.state.node_id,
        timing.clock.now() + 2.0 * timing.dead_after,
        timing.dead_after,
    )
    .await
    .unwrap()
    .expect("the second node takes the job");
    until("the first node's gauge to clear", || oldest(&first) == 0.0).await;
    assert_eq!(rows(&first).await, 1);
}

// ------------------------------------------------------------------ a run that is ended

#[tokio::test]
async fn a_run_that_is_ended_ends_its_delivery() {
    let recorder = Arc::new(Recorder::default());
    let server = TestServer::start_ext(recorder.clone(), common::clustered).await;
    recorder.gate.shut();
    record(&server, &event(1)).await;
    recorder.gate.until_waiting(1).await;
    // (Ends the jobs and releases their leases: another node may deliver the row from here on.)
    assert!(server.state.begin_drain().await);
    recorder.gate.open();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(recorder.passed.load(Ordering::SeqCst), 0);
    assert_eq!(rows(&server).await, 1);
}

// ------------------------------------------------------------------ a stopped row

/// A server with a [`Recorder`], a clock the test moves and a held job: the test drains.
async fn start_timed() -> (TestServer, Arc<Recorder>, Clock, JobLease) {
    let recorder = Arc::new(Recorder::default());
    let clock = Clock::manual(Clock::system().now());
    let (ext, for_state) = (recorder.clone(), clock.clone());
    let server = TestServer::start_custom(
        |_| {},
        move |s| {
            s.ext = ext;
            s.clock = for_state;
        },
    )
    .await;
    server.hold_outbox().await;
    let lease = lease(&server).await;
    (server, recorder, clock, lease)
}

fn lines(logs: &LogCapture, saying: &str) -> Vec<String> {
    logs.text()
        .lines()
        .filter(|l| l.contains(saying))
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn a_stopped_row_is_warned_about_at_most_once_a_minute() {
    const STOPPED: &str = "did not take an outbox row";
    let logs = LogCapture::start();
    let (server, recorder, clock, lease) = start_timed().await;
    recorder.closed.store(true, Ordering::SeqCst);
    record(&server, &event(1)).await;
    record(&server, &event(2)).await;
    let drain = || async { outbox::drain(&server.state, &lease).await.unwrap() };
    for _ in 0..3 {
        drain().await;
    }
    assert_eq!(lines(&logs, STOPPED).len(), 1);
    clock.advance(59.0);
    drain().await;
    assert_eq!(lines(&logs, STOPPED).len(), 1);
    clock.advance(1.0);
    drain().await;
    drain().await;
    assert_eq!(lines(&logs, STOPPED).len(), 2);
    // Another row stops it: said at once.
    recorder.closed.store(false, Ordering::SeqCst);
    *recorder.refused.lock().unwrap() = Some(event(2));
    assert_eq!(drain().await, 1);
    let warned = lines(&logs, STOPPED);
    assert_eq!(warned.len(), 3, "{warned:?}");
}

#[tokio::test]
async fn a_delivery_that_keeps_panicking_is_logged_at_most_once_a_minute() {
    const PANICKED: &str = "an extension hook panicked";
    let logs = LogCapture::start();
    let (server, recorder, clock, lease) = start_timed().await;
    record(&server, &event(1)).await;
    for _ in 0..3 {
        recorder.refuse_next(Refuse::Panic);
        outbox::drain(&server.state, &lease).await.unwrap();
    }
    assert_eq!(lines(&logs, PANICKED).len(), 1);
    clock.advance(60.0);
    recorder.refuse_next(Refuse::Panic);
    outbox::drain(&server.state, &lease).await.unwrap();
    assert_eq!(lines(&logs, PANICKED).len(), 2);
}

// ------------------------------------------------------------------ unreadable rows

/// Writes `n` rows that no version of this server can read.
async fn insert_unreadable(server: &TestServer, n: usize) {
    let row = "(1.0, 'event', '{\"event\":{\"type\":\"from_the_future\"}}')";
    let rows = vec![row; n].join(", ");
    server
        .sql(&format!(
            "INSERT INTO event_outbox (created_at, kind, payload) VALUES {rows}"
        ))
        .await;
}

/// The captured lines that say a row cannot be read.
fn warnings(logs: &LogCapture) -> Vec<String> {
    logs.text()
        .lines()
        .filter(|l| l.contains("cannot be read by this version"))
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn an_unreadable_row_is_warned_about_once() {
    let logs = LogCapture::start();
    let (server, _recorder) = start().await;
    server.hold_outbox().await;
    let lease = lease(&server).await;
    insert_unreadable(&server, 1).await;
    outbox::drain(&server.state, &lease).await.unwrap();
    outbox::drain(&server.state, &lease).await.unwrap();
    assert_eq!(warnings(&logs).len(), 1);
    // A later one gets its own.
    insert_unreadable(&server, 1).await;
    outbox::drain(&server.state, &lease).await.unwrap();
    let lines = warnings(&logs);
    assert_eq!(lines.len(), 2, "{lines:?}");
    // (Not the whole capture: on PostgreSQL `sqlx` logs this test's own insert.)
    assert!(
        lines.iter().all(|l| !l.contains("from_the_future")),
        "{lines:?}"
    );
}

#[tokio::test]
async fn more_unreadable_rows_than_are_remembered_do_not_flood_the_log() {
    let logs = LogCapture::start();
    let (server, _recorder) = start().await;
    server.hold_outbox().await;
    let lease = lease(&server).await;
    insert_unreadable(&server, WARNED_MAX + 3).await;
    outbox::drain(&server.state, &lease).await.unwrap();
    outbox::drain(&server.state, &lease).await.unwrap();
    // One for each row that is remembered, and one to say that no more are named.
    assert_eq!(warnings(&logs).len(), WARNED_MAX);
    let full = logs
        .text()
        .matches("too many unreadable outbox rows")
        .count();
    assert_eq!(full, 1);
}

// ------------------------------------------------------------------ starting

/// Refuses until its server has been started a second time, then takes what it is given, noting
/// anything that arrives before that `start` has returned.
#[derive(Default)]
struct SlowToStart {
    starts: AtomicUsize,
    ready: AtomicBool,
    early: AtomicUsize,
    taken: AtomicUsize,
}

#[async_trait]
impl Extensions for SlowToStart {
    fn start(&self, _state: AppState) {
        if self.starts.fetch_add(1, Ordering::SeqCst) == 1 {
            // (Long enough for a job spawned before this to have claimed and delivered. In
            // place, so that such a job is not stuck behind this thread and could run.)
            tokio::task::block_in_place(|| std::thread::sleep(Duration::from_secs(2)));
            self.ready.store(true, Ordering::SeqCst);
        }
    }

    async fn on_event(&self, _delivery: &Delivery) -> anyhow::Result<()> {
        if self.starts.load(Ordering::SeqCst) < 2 {
            anyhow::bail!("not before the restart");
        }
        if !self.ready.load(Ordering::SeqCst) {
            self.early.fetch_add(1, Ordering::SeqCst);
        }
        self.taken.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_from_before_a_restart_waits_for_the_extension_to_start() {
    let ext = Arc::new(SlowToStart::default());
    let server = TestServer::start_ext(ext.clone(), |_| {}).await;
    record(&server, &event(1)).await;
    let server = server.restart().await;
    server.drained().await;
    assert_eq!(ext.taken.load(Ordering::SeqCst), 1);
    assert_eq!(ext.early.load(Ordering::SeqCst), 0);
}

/// An event's time is its request's, read before the request waited for anything: the events of
/// one registration with an invite carry the same `created_at`.
#[tokio::test]
async fn the_events_of_a_registration_with_an_invite_carry_one_time() {
    let clock = Clock::manual(1_000_000.0);
    let kept = clock.clone();
    let (server, flaky) = TestServer::start_flaky_full(
        |_| {},
        new_journal,
        |s| {
            s.ext = Arc::new(Recorder::default());
            s.clock = kept;
        },
    )
    .await;
    let world = World::new(&server).await.unwrap();
    let (status, invite) = server
        .post(
            &format!("/api/orgs/{}/invites", world.org),
            Some(&world.admin),
            json!({"email": "bob@example.com"}),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{invite}");
    // (Split: the first account's event comes by the directory.)
    server.tailed().await;
    server.sql("DELETE FROM event_outbox").await;

    flaky.user_gate.shut();
    let registration = server.post(
        "/api/auth/register",
        None,
        json!({"email": "bob@example.com", "password": PASSWORD, "invite": invite["token"]}),
    );
    let later = async {
        flaky.user_gate.until_waiting(1).await;
        clock.advance(10.0);
        flaky.user_gate.open();
    };
    let ((status, body), ()) = tokio::join!(registration, later);
    assert_eq!(status, StatusCode::CREATED, "{body}");

    server.tailed().await;
    // (A split server also has rows for the directory's index there; one database must not.)
    let counted = if server.state.directory.is_some() {
        "FROM event_outbox WHERE kind = 'event'"
    } else {
        "FROM event_outbox"
    };
    let events = format!("SELECT COUNT(*) {counted}");
    assert_eq!(server.scalar::<i64>(&events).await, 3);
    let times: i64 = server
        .scalar(&format!("SELECT COUNT(DISTINCT created_at) {counted}"))
        .await;
    assert_eq!(times, 1);
}
