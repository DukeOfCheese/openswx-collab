//! Named jobs run once per cluster under an epoch-fenced lease: one node runs a job, another takes
//! it when that node dies (after `dead_after`) or stops (at once), and a node that lost its lease
//! cannot write under it.

mod common;

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::TestServer;
use oswx_server::ext::{Dialect, Extensions, Migration, Scope};
use oswx_server::jobs::{self, JobLease, LostJobLease};
use oswx_server::state::AppState;

const JOB: &str = "probe.tick";

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Count,
    /// The first run errs, the second panics, the others succeed.
    ErrThenPanic,
    /// Starts, then sleeps for a minute; notes when it begins and when it is cancelled.
    Long,
}

/// Notes the moment it is dropped.
struct Cancelled(Arc<Mutex<Option<Instant>>>);

impl Drop for Cancelled {
    fn drop(&mut self) {
        *self.0.lock().unwrap() = Some(Instant::now());
    }
}

/// Stops the node's heartbeat task for good (as `crash` does), so that nothing clears the hub's
/// out-of-place flag or refreshes the node's row.
async fn stop_beating(server: &TestServer) {
    let task = server.state.node_task.lock().unwrap().take();
    if let Some(task) = task {
        task.abort();
        let _ = task.await;
    }
}

/// An extension that registers one job, and records the epoch of every run.
struct Probe {
    mode: Mode,
    runs: Arc<Mutex<Vec<i64>>>,
    calls: Arc<AtomicUsize>,
    began: Arc<Mutex<Option<Instant>>>,
    cancelled: Arc<Mutex<Option<Instant>>>,
}

impl Probe {
    fn new(mode: Mode) -> Arc<Self> {
        Arc::new(Self {
            mode,
            runs: Arc::default(),
            calls: Arc::default(),
            began: Arc::default(),
            cancelled: Arc::default(),
        })
    }

    fn epochs(&self) -> Vec<i64> {
        self.runs.lock().unwrap().clone()
    }
}

#[async_trait]
impl Extensions for Probe {
    fn migrations(&self, _dialect: Dialect) -> Vec<Migration> {
        vec![Migration {
            id: "0001_probe",
            scope: Scope::Both,
            sql: "CREATE TABLE ext_probe (id VARCHAR(8) PRIMARY KEY)",
        }]
    }

    fn start(&self, state: AppState) {
        let runs = self.runs.clone();
        let calls = self.calls.clone();
        let mode = self.mode;
        let (began, cancelled) = (self.began.clone(), self.cancelled.clone());
        state.jobs().run_once(
            JOB,
            Duration::from_secs(1),
            move |_state, lease: JobLease| {
                let runs = runs.clone();
                let (began, cancelled) = (began.clone(), cancelled.clone());
                let n = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    runs.lock().unwrap().push(lease.epoch);
                    if mode == Mode::Long {
                        *began.lock().unwrap() = Some(Instant::now());
                        let _noted = Cancelled(cancelled);
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        return Ok(());
                    }
                    if mode == Mode::ErrThenPanic {
                        if n == 0 {
                            anyhow::bail!("this run fails");
                        }
                        if n == 1 {
                            panic!("this run panics");
                        }
                    }
                    Ok(())
                }
            },
        );
    }
}

async fn until(limit: Duration, what: &str, mut ok: impl FnMut() -> bool) {
    let end = Instant::now() + limit;
    while !ok() {
        assert!(Instant::now() < end, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_job_runs_every_tick_on_one_server() {
    let probe = Probe::new(Mode::Count);
    let _server = TestServer::start_ext(probe.clone(), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let epochs = probe.epochs();
    assert!(epochs.len() >= 3, "ran {} times", epochs.len());
    assert!(
        epochs.iter().all(|e| *e == epochs[0]),
        "one epoch: {epochs:?}"
    );
}

#[tokio::test]
async fn a_job_runs_on_one_node_of_two() {
    if !common::on_postgres() {
        return;
    }
    let (p1, p2) = (Probe::new(Mode::Count), Probe::new(Mode::Count));
    let (_a, _b, _) = TestServer::start_cluster_ext(p1.clone(), p2.clone(), |_| {}).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (n1, n2) = (p1.epochs().len(), p2.epochs().len());
    assert!(
        (n1 >= 3 && n2 == 0) || (n2 >= 3 && n1 == 0),
        "the node runs were {n1} and {n2}"
    );
}

/// The two nodes, and which of them runs the job once one does: (holder, other).
async fn holder_of(
    a: (TestServer, Arc<Probe>),
    b: (TestServer, Arc<Probe>),
) -> ((TestServer, Arc<Probe>), (TestServer, Arc<Probe>)) {
    let (pa, pb) = (a.1.clone(), b.1.clone());
    until(Duration::from_secs(10), "a first run", || {
        !pa.epochs().is_empty() || !pb.epochs().is_empty()
    })
    .await;
    if a.1.epochs().is_empty() {
        (b, a)
    } else {
        (a, b)
    }
}

#[tokio::test]
async fn a_job_moves_when_its_node_dies() {
    if !common::on_postgres() {
        return;
    }
    const DEAD_AFTER: f64 = 5.0;
    let (p1, p2) = (Probe::new(Mode::Count), Probe::new(Mode::Count));
    let (a, b, _) =
        TestServer::start_cluster_ext(p1.clone(), p2.clone(), |s| s.node_dead_after = DEAD_AFTER)
            .await;
    let ((holder, held), (_other, taker)) = holder_of((a, p1), (b, p2)).await;
    let first = *held.epochs().last().unwrap();
    holder.crash().await;
    until(
        Duration::from_secs_f64(DEAD_AFTER + 4.0),
        "the other node to run the job",
        || !taker.epochs().is_empty(),
    )
    .await;
    assert_eq!(taker.epochs()[0], first + 1);
}

#[tokio::test]
async fn a_job_moves_at_once_when_its_node_stops() {
    if !common::on_postgres() {
        return;
    }
    let (p1, p2) = (Probe::new(Mode::Count), Probe::new(Mode::Count));
    let (a, b, _) = TestServer::start_cluster_ext(p1.clone(), p2.clone(), |_| {}).await;
    let ((holder, held), (_other, taker)) = holder_of((a, p1), (b, p2)).await;
    let first = *held.epochs().last().unwrap();
    holder.state.shutdown().await;
    let ran_before = held.epochs().len();
    until(
        Duration::from_secs(4),
        "the other node to run the job",
        || !taker.epochs().is_empty(),
    )
    .await;
    assert_eq!(taker.epochs()[0], first + 1);
    assert_eq!(
        held.epochs().len(),
        ran_before,
        "the stopped node ran no more"
    );
}

#[tokio::test]
async fn a_stale_job_lease_cannot_write() {
    if !common::on_postgres() {
        return;
    }
    // (Nodes with no job of their own: the test claims by hand.)
    let (a, b, _) =
        TestServer::start_cluster_ext(Probe::new(Mode::Count), Probe::new(Mode::Count), |_| {})
            .await;
    // (The probe's own job is on; use another name for the hand-made claims.)
    let name = "hand.made";
    let now = a.state.cluster.timing().clock.now();
    let held = jobs::claim(a.state.store.as_ref(), name, &a.state.node_id, now, 60.0)
        .await
        .unwrap()
        .expect("A takes a free job");
    // A is held up: its heartbeat is gone and its row is stale. B takes the job.
    stop_beating(&a).await;
    a.sql(&format!(
        "UPDATE nodes SET seen_at = 0 WHERE node_id = '{}'",
        a.state.node_id
    ))
    .await;
    let now = b.state.cluster.timing().clock.now();
    let taken = jobs::claim(b.state.store.as_ref(), name, &b.state.node_id, now, 60.0)
        .await
        .unwrap()
        .expect("B takes it from a holder that is not alive");
    assert_eq!(taken.epoch, held.epoch + 1);

    let mut tx = a.state.store.begin().await.unwrap();
    tx.ext()
        .execute("INSERT INTO ext_probe (id) VALUES ('stale')", &[])
        .await
        .unwrap();
    let err = held.fence(tx.as_mut()).await.expect_err("A lost the job");
    assert!(err.downcast_ref::<LostJobLease>().is_some(), "{err:#}");
    tx.rollback().await.unwrap();
    assert_eq!(
        a.scalar::<i64>("SELECT COUNT(*) FROM ext_probe").await,
        0,
        "the stale write is gone"
    );

    // B's lease fences fine.
    let mut tx = b.state.store.begin().await.unwrap();
    taken.fence(tx.as_mut()).await.expect("B holds it");
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn a_job_that_fails_or_panics_runs_again_next_tick() {
    let probe = Probe::new(Mode::ErrThenPanic);
    let _server = TestServer::start_ext(probe.clone(), |_| {}).await;
    until(Duration::from_secs(6), "four runs", || {
        probe.calls.load(Ordering::SeqCst) >= 4
    })
    .await;
}

#[tokio::test]
async fn a_draining_or_out_of_place_node_runs_no_job() {
    let probe = Probe::new(Mode::Count);
    let server = TestServer::start_ext(probe.clone(), |_| {}).await;
    until(Duration::from_secs(3), "a first run", || {
        !probe.epochs().is_empty()
    })
    .await;

    // (The heartbeat clears the flag whenever it is well: stop it, so that the flag stays.)
    stop_beating(&server).await;
    server.state.hub.set_out_of_place(true);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let n = probe.epochs().len();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(probe.epochs().len(), n, "out of place: no run");

    server.state.hub.set_out_of_place(false);
    until(Duration::from_secs(3), "runs again", || {
        probe.epochs().len() > n
    })
    .await;

    server.state.hub.begin_drain();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let n = probe.epochs().len();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(probe.epochs().len(), n, "draining: no run");
}

#[tokio::test]
async fn job_names_are_checked() {
    let server = TestServer::start().await;
    let ok = |name: &'static str, every: Duration| {
        std::panic::catch_unwind(AssertUnwindSafe(|| {
            server
                .state
                .jobs()
                .run_once(name, every, |_s, _l| async { Ok(()) });
        }))
        .is_ok()
    };
    let long: &'static str = Box::leak("a".repeat(65).into_boxed_str());
    let full: &'static str = Box::leak("a".repeat(64).into_boxed_str());
    let s = Duration::from_secs(60);
    assert!(!ok("", s));
    assert!(!ok("Upper", s));
    assert!(!ok("1digit", s));
    assert!(!ok("has-dash", s));
    assert!(!ok("has space", s));
    assert!(!ok(long, s));
    assert!(!ok("fine.name", Duration::from_millis(999)));
    assert!(ok(full, s));
    assert!(ok("fine.name_1", s));
    assert_eq!(jobs::JOB_NAME_MAX, 64);
    assert_eq!(jobs::MIN_EVERY, Duration::from_secs(1));
    // Twice on one node: logged and ignored, no panic.
    assert!(ok("fine.name_1", s));
}

#[tokio::test]
async fn a_job_moves_when_its_node_drains() {
    if !common::on_postgres() {
        return;
    }
    let (p1, p2) = (Probe::new(Mode::Count), Probe::new(Mode::Count));
    let (a, b, _) = TestServer::start_cluster_ext(p1.clone(), p2.clone(), |_| {}).await;
    let ((holder, held), (_other, taker)) = holder_of((a, p1), (b, p2)).await;
    let first = *held.epochs().last().unwrap();
    assert!(holder.state.begin_drain().await);
    let ran_before = held.epochs().len();
    until(
        Duration::from_secs(4),
        "the other node to run the job",
        || !taker.epochs().is_empty(),
    )
    .await;
    assert_eq!(taker.epochs()[0], first + 1);
    assert_eq!(
        held.epochs().len(),
        ran_before,
        "the draining node ran no more"
    );
}

#[tokio::test]
async fn released_leases_are_taken_while_the_node_still_lives() {
    if !common::on_postgres() {
        return;
    }
    let (a, b, _) =
        TestServer::start_cluster_ext(Probe::new(Mode::Count), Probe::new(Mode::Count), |_| {})
            .await;
    let name = "hand.released";
    let now = a.state.cluster.timing().clock.now();
    let held = jobs::claim(a.state.store.as_ref(), name, &a.state.node_id, now, 60.0)
        .await
        .unwrap()
        .unwrap();
    let now = b.state.cluster.timing().clock.now();
    assert!(
        jobs::claim(b.state.store.as_ref(), name, &b.state.node_id, now, 60.0)
            .await
            .unwrap()
            .is_none(),
        "A is alive and holds it"
    );
    jobs::release_all(a.state.store.as_ref(), &a.state.node_id)
        .await
        .unwrap();
    let taken = jobs::claim(b.state.store.as_ref(), name, &b.state.node_id, now, 60.0)
        .await
        .unwrap()
        .expect("a released job is taken");
    assert_eq!(taken.epoch, held.epoch + 1);
}

#[tokio::test]
async fn a_run_ends_when_its_node_goes_out_of_place_before_the_other_node_starts_it() {
    if !common::on_postgres() {
        return;
    }
    const DEAD_AFTER: f64 = 5.0;
    let (p1, p2) = (Probe::new(Mode::Long), Probe::new(Mode::Long));
    let (a, b, _) =
        TestServer::start_cluster_ext(p1.clone(), p2.clone(), |s| s.node_dead_after = DEAD_AFTER)
            .await;
    let ((holder, held), (_other, taker)) = holder_of((a, p1), (b, p2)).await;
    until(Duration::from_secs(2), "the run to begin", || {
        held.began.lock().unwrap().is_some()
    })
    .await;
    // The node can no longer beat, and (as its self-fence does, `SKEW_AND_BEAT` before anyone may
    // take its leases) goes out of place.
    stop_beating(&holder).await;
    holder.state.hub.set_out_of_place(true);
    until(Duration::from_secs(1), "the run to be cancelled", || {
        held.cancelled.lock().unwrap().is_some()
    })
    .await;
    until(
        Duration::from_secs_f64(DEAD_AFTER + 4.0),
        "the other node to start the job",
        || taker.began.lock().unwrap().is_some(),
    )
    .await;
    let (cancelled, began) = (
        held.cancelled.lock().unwrap().unwrap(),
        taker.began.lock().unwrap().unwrap(),
    );
    assert!(cancelled < began, "the old run ended before the new began");
}
