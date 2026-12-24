//! Background jobs that run once per cluster.
//!
//! An extension registers a named job with [`Jobs::run_once`] (from [`crate::ext::Extensions::start`]).
//! Every node registers it; every `every` each node tries to [`claim`] the job's lease (a row in
//! `job_leases`), and the node that holds it runs the job. The lease is taken from a node only when
//! that node is not alive or has released it (as [`crate::lease::acquire`] judges a room's holder),
//! and the epoch rises every time the holder changes. A job that writes passes the [`JobLease`] it
//! was given to [`JobLease::fence`] inside its transaction: the row is locked, and a node whose
//! lease moved on gets [`LostJobLease`] and writes nothing. The one working path is the server's
//! own transaction: `state.store.begin()`, then [`JobLease::fence`] on it, then the writes through
//! `tx.ext()` (an [`crate::ext_db::ExtConn`]), then `tx.commit()`. A transaction of
//! [`crate::ext_db::ExtDb::begin`] cannot be fenced: it is not a [`Tx`].
//!
//! A node that is draining or out of place claims nothing. Beginning a drain ends the node's jobs and
//! releases their leases ([`crate::state::AppState::begin_drain`]), so another node takes them at
//! its next tick; a node that stops does the same ([`release_all`]). A run in progress is ended when
//! its node goes out of place (polled every [`OUT_OF_PLACE_POLL`]): that happens `SKEW_AND_BEAT`
//! seconds before the node's row lapses and another node may take the job.
//!
//! What this guarantees, plainly: a job holds its lease on one node at a time, and the runs of one
//! job do not overlap in the normal course of things. They can overlap in a failure (a run that
//! does not end promptly when its node is cut off, or clock skew beyond `SKEW_AND_BEAT`); the only
//! thing that is exclusive is what the job writes through [`JobLease::fence`]. A job that must not
//! act twice does its writes in a fenced transaction; work that is not a database write (mail,
//! blobs, bus messages) is at-least-once. Keep a job's work async: a run is ended by dropping its
//! future, and a blocking task it spawned is not ended with it.

use std::collections::HashSet;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context as _;
use tokio::task::JoinHandle;

use crate::sessions::DirectoryDown;
use crate::state::AppState;
use crate::store::{JobLeaseRow, Store, Tx};

/// The longest job name, in bytes.
pub const JOB_NAME_MAX: usize = 64;

/// How often a run in progress looks at whether its node is out of place.
const OUT_OF_PLACE_POLL: Duration = Duration::from_millis(100);

/// The shortest interval between two claims of a job.
pub const MIN_EVERY: Duration = Duration::from_secs(1);

/// Whether `name` is a job name: `^[a-z][a-z0-9_.]{0,63}$`.
fn name_is_valid(name: &str) -> bool {
    let b = name.as_bytes();
    !b.is_empty()
        && b.len() <= JOB_NAME_MAX
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_' || *c == b'.')
}

/// This node's lease on a job, as [`claim`] gave it.
#[derive(Clone, Debug)]
pub struct JobLease {
    pub name: String,
    pub node_id: String,
    pub epoch: i64,
}

/// A job's lease moved to another node.
#[derive(Debug, thiserror::Error)]
#[error("this node no longer holds the job {0}")]
pub struct LostJobLease(pub String);

impl JobLease {
    /// Locks the job's lease row in `tx` and checks that this node still holds it under this epoch,
    /// so that nothing `tx` writes lands after the job moved on (the row stays locked until `tx`
    /// ends, and nobody takes it meanwhile). Fails with [`LostJobLease`] otherwise; the caller
    /// rolls `tx` back.
    pub async fn fence(&self, tx: &mut dyn Tx) -> anyhow::Result<()> {
        match tx.lock_job_lease(&self.name).await? {
            Some(row) if row.node_id == self.node_id && row.epoch == self.epoch => Ok(()),
            _ => Err(LostJobLease(self.name.clone()).into()),
        }
    }
}

/// Takes the lease of the job `name` for `node_id`, in one transaction, when this node holds it,
/// nobody does, or its holder is not alive ([`crate::lease::holder_is_alive`] with `dead_after`);
/// `None` when a node that is alive holds it. The epoch rises by one when the holder changes
/// and stays while this node renews; `expires_at` becomes `now + dead_after`.
pub async fn claim(
    store: &dyn Store,
    name: &str,
    node_id: &str,
    now: f64,
    dead_after: f64,
) -> anyhow::Result<Option<JobLease>> {
    let mut tx = store.begin_journal().await?;
    tx.insert_job_lease(name).await?;
    let row = tx
        .lock_job_lease(name)
        .await?
        .context("the job's lease row went while it was being claimed")?;
    let mine = row.node_id == node_id;
    if !mine && !row.node_id.is_empty() {
        let holder = tx.node(&row.node_id).await?;
        if crate::lease::holder_is_alive(holder.as_ref(), now, dead_after) {
            tx.rollback().await?;
            return Ok(None);
        }
    }
    let epoch = if mine { row.epoch } else { row.epoch + 1 };
    tx.set_job_lease(&JobLeaseRow {
        name: name.to_owned(),
        node_id: node_id.to_owned(),
        epoch,
        expires_at: now + dead_after,
    })
    .await?;
    tx.commit().await.context("claiming a job")?;
    Ok(Some(JobLease {
        name: name.to_owned(),
        node_id: node_id.to_owned(),
        epoch,
    }))
}

/// Frees every job lease `node_id` holds (a node stopping); the epochs stay.
pub async fn release_all(store: &dyn Store, node_id: &str) -> anyhow::Result<()> {
    let mut tx = store.begin_journal().await?;
    tx.release_job_leases(node_id).await?;
    tx.commit().await.context("releasing job leases")
}

/// The jobs this node registered: their names and their tasks.
#[derive(Default)]
pub struct JobSet {
    inner: Mutex<JobSetInner>,
}

#[derive(Default)]
struct JobSetInner {
    names: HashSet<&'static str>,
    tasks: Vec<JoinHandle<()>>,
    stopped: bool,
}

impl JobSet {
    /// Ends every job's task, and waits for them to be gone; later registrations are ignored.
    pub(crate) async fn stop(&self) {
        let tasks = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            inner.stopped = true;
            std::mem::take(&mut inner.tasks)
        };
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }
}

/// Ends the task it holds when dropped (so that aborting a job's loop ends the run it is in).
pub(crate) struct AbortOnDrop<T>(pub(crate) JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Registers jobs ([`AppState::jobs`]).
pub struct Jobs<'a> {
    state: &'a AppState,
}

impl AppState {
    /// The registration of this node's background jobs.
    pub fn jobs(&self) -> Jobs<'_> {
        Jobs { state: self }
    }
}

impl Jobs<'_> {
    /// Runs `job` every `every`, on one node of the cluster at a time: each tick the node claims
    /// the job's lease and, when it holds it, runs `job` with the lease (see [`JobLease::fence`]).
    /// A run that errs or panics is logged, and the next tick runs again. A node that is draining
    /// or out of place does not claim. A name registered twice on one node is logged and ignored.
    ///
    /// Call it from [`crate::ext::Extensions::start`] on every node.
    ///
    /// # Panics
    ///
    /// If `name` is not `^[a-z][a-z0-9_.]{0,63}$`, or `every` is under [`MIN_EVERY`].
    pub fn run_once<F, Fut>(&self, name: &'static str, every: Duration, job: F)
    where
        F: Fn(AppState, JobLease) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.run_once_or_else(name, every, job, |_| {});
    }

    /// [`Jobs::run_once`], calling `elsewhere` at each tick at which this node may not run the
    /// job: another node holds it, or this one is draining or out of place.
    pub(crate) fn run_once_or_else<F, Fut>(
        &self,
        name: &'static str,
        every: Duration,
        job: F,
        elsewhere: fn(&AppState),
    ) where
        F: Fn(AppState, JobLease) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        assert!(name_is_valid(name), "{name:?} is not a job name");
        assert!(every >= MIN_EVERY, "a job runs at most once a second");
        let set = &self.state.job_set;
        let mut inner = set
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if inner.stopped {
            return;
        }
        if !inner.names.insert(name) {
            tracing::warn!(
                "the job {name} is registered twice on this node; the second is ignored"
            );
            return;
        }
        let state = self.state.clone();
        inner.tasks.push(tokio::spawn(job_loop(
            state,
            name,
            every,
            Arc::new(job),
            elsewhere,
        )));
    }
}

async fn job_loop<F, Fut>(
    state: AppState,
    name: &'static str,
    every: Duration,
    job: Arc<F>,
    elsewhere: fn(&AppState),
) where
    F: Fn(AppState, JobLease) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        if state.hub.is_draining() || state.hub.is_out_of_place() {
            elsewhere(&state);
            continue;
        }
        let timing = state.cluster.timing();
        let lease = match claim(
            state.store.as_ref(),
            name,
            &state.node_id,
            timing.clock.now(),
            timing.dead_after,
        )
        .await
        {
            Ok(Some(lease)) => lease,
            Ok(None) => {
                elsewhere(&state);
                continue;
            }
            Err(e) => {
                tracing::warn!("the job {name} could not be claimed: {e:#}");
                continue;
            }
        };
        let (job, for_job) = (job.clone(), state.clone());
        let mut run = AbortOnDrop(tokio::spawn(async move {
            match job(for_job, lease).await {
                Ok(()) => {}
                // (The directory is down: its pool says so once a minute, and what it says of the
                // failure must not be logged with every run.)
                Err(e) if e.is::<DirectoryDown>() => {}
                Err(e) => tracing::error!("the job {name} failed: {e:#}"),
            }
        }));
        let outcome = loop {
            tokio::select! {
                done = &mut run.0 => break Some(done),
                () = tokio::time::sleep(OUT_OF_PLACE_POLL) => {
                    if state.hub.is_out_of_place() {
                        break None;
                    }
                }
            }
        };
        match outcome {
            // (`run` is dropped here, which ends it.)
            None => tracing::warn!("the job {name} was ended: this node is out of place"),
            Some(Err(e)) if e.is_panic() => tracing::error!("the job {name} panicked"),
            Some(_) => {}
        }
    }
}
