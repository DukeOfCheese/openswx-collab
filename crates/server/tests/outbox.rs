//! The outbox: an event is written in the change's own transaction and delivered to the extension
//! by a job, again if need be. Runs on whichever database the suite uses.

mod common;

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::TestServer;
use oswx_server::ext::{Context, Delivery, Event, Extensions};
use oswx_server::jobs::{self, JobLease, LostJobLease};
use oswx_server::outbox::{self, OUTBOX_BATCH, OUTBOX_PAYLOAD_MAX};
use oswx_server::room::Gate;
use oswx_server::store::{NewOutboxRow, OutboxRow};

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
/// or hang on the next one, or to wait at its gate.
#[derive(Default)]
struct Recorder {
    seen: Mutex<Vec<Delivery>>,
    refuse: Mutex<Option<Refuse>>,
    gate: Gate,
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
    record(&server, &event(0)).await;
    let lease = lease(&server).await;
    assert_eq!(outbox::drain(&server.state, &lease).await.unwrap(), 1);
    record(&server, &event(1)).await;
    record(&server, &event(2)).await;
    recorder.refuse_next(Refuse::Err);
    assert_eq!(outbox::drain(&server.state, &lease).await.unwrap(), 0);
    assert_eq!(rows(&server).await, 2);
    assert_eq!(recorder.seen().len(), 2);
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
    server
        .sql("UPDATE event_outbox SET created_at = created_at - 100")
        .await;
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
