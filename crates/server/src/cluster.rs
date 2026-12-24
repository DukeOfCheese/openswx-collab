//! Several server nodes sharing one database: the timing and the node states.
//!
//! Liveness and heartbeats read the cluster clock ([`ClusterTiming::clock`], the system clock by
//! default), never `AppState::clock`: tests move that one by days (sessions, invites), which must
//! not fence the node.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::bus::Bus;
use crate::clock::Clock;
use crate::config::{Database, Settings};
use crate::hub::Hub;
use crate::state::AppState;
use crate::store::{NodeRow, Store};

/// How often a node says it is alive.
pub const HEARTBEAT_EVERY: Duration = Duration::from_secs(1);
/// How long without a heartbeat before the other nodes take a node for dead (the default of the
/// setting).
pub const DEAD_AFTER: f64 = 5.0;
/// What a node keeps in hand: it fences itself after `dead_after - SKEW_AND_BEAT`.
pub const SKEW_AND_BEAT: f64 = 2.0;
/// How long a room waits for its lease to be released when it ends.
pub const RELEASE_WAIT: Duration = Duration::from_secs(2);
/// Nodes not seen for this long are forgotten (seconds).
pub const FORGET_NODES_AFTER: f64 = 86_400.0;

/// A node that serves.
pub const LIVE: &str = "live";
/// A node that serves what it has and takes nothing new (it is stopping).
pub const DRAINING: &str = "draining";
/// A node that has ended: its leases are free.
pub const STOPPED: &str = "stopped";

/// The times a node keeps.
#[derive(Debug, Clone)]
pub struct ClusterTiming {
    /// How often the node writes its heartbeat.
    pub heartbeat_every: Duration,
    /// Without a successful heartbeat for this long (seconds) the node closes its rooms.
    pub self_fence_after: f64,
    /// Without a heartbeat for this long (seconds) the other nodes take a node for dead.
    pub dead_after: f64,
    /// The clock of liveness.
    pub clock: Clock,
}

impl Default for ClusterTiming {
    fn default() -> Self {
        Self::for_dead_after(DEAD_AFTER)
    }
}

impl ClusterTiming {
    /// The defaults with `dead_after`, fencing itself `SKEW_AND_BEAT` earlier.
    pub fn for_dead_after(dead_after: f64) -> Self {
        Self {
            heartbeat_every: HEARTBEAT_EVERY,
            self_fence_after: dead_after - SKEW_AND_BEAT,
            dead_after,
            clock: Clock::system(),
        }
    }
}

/// What a node knows of its cluster: the bus to the other nodes, how it keeps time, and whether its
/// node task runs.
#[derive(Clone)]
pub struct Cluster {
    bus: Arc<dyn Bus>,
    timing: ClusterTiming,
    started: Arc<AtomicBool>,
    panic_beat: Arc<AtomicBool>,
    /// The node is stopping: its row says `draining` from now on.
    draining: Arc<AtomicBool>,
    /// Held while the node writes its whole row (a registration, which reads `draining` to say
    /// what the row's state is) and by the drain's own write of the state, so that a registration
    /// that began before the drain cannot land after it.
    row_writes: Arc<tokio::sync::Mutex<()>>,
}

impl Cluster {
    /// A cluster over `bus`; the node task is not started.
    pub fn new(bus: Arc<dyn Bus>, timing: ClusterTiming) -> Cluster {
        Cluster {
            bus,
            timing,
            started: Arc::default(),
            panic_beat: Arc::default(),
            draining: Arc::default(),
            row_writes: Arc::default(),
        }
    }

    /// Whether the node drains: it is stopping, and its row says `draining`.
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Marks the node draining: every row it writes from now on (a re-registration) says so.
    pub(crate) fn set_draining(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    /// Writes the node's row as `draining` ([`Cluster::set_draining`] first), after any
    /// registration that is writing its row now: that one read `draining` before the drain began
    /// and would say `live` over what is written here; the ones that begin after this has the
    /// turn read it set.
    pub(crate) async fn write_draining(
        &self,
        store: &dyn Store,
        node_id: &str,
    ) -> anyhow::Result<()> {
        let _turn = self.row_writes.lock().await;
        store.set_node_state(node_id, DRAINING).await
    }

    /// The same bus and timing, with the node task not started (a server started again in the same
    /// process).
    #[must_use]
    pub fn renewed(&self) -> Cluster {
        Cluster::new(self.bus.clone(), self.timing.clone())
    }

    /// How the node keeps time.
    pub fn timing(&self) -> &ClusterTiming {
        &self.timing
    }

    /// The bus to the other nodes.
    pub fn bus(&self) -> &Arc<dyn Bus> {
        &self.bus
    }

    /// Makes the heartbeat part of the node task panic at its next beat, or when it starts if it
    /// has not (for tests of the supervision: the part starts again).
    #[doc(hidden)]
    pub fn panic_next_beat(&self) {
        self.panic_beat.store(true, Ordering::SeqCst);
    }

    /// Says the node task runs, so that [`start_node`] starts none (for tests that play the node
    /// by hand).
    #[doc(hidden)]
    pub fn mark_started(&self) {
        self.started.store(true, Ordering::SeqCst);
    }
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("timing", &self.timing)
            .field("started", &self.started.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

/// A server that may not start: the text says why and what to do.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct StartRefused(pub String);

/// What a start finds of the other servers on the database.
enum Others {
    /// None is alive, or those alive may share the database.
    Free,
    /// One is alive, and the database takes one server.
    Busy(NodeRow),
}

/// Looks at the live nodes other than `node_id`: refuses at once one that has another
/// `dead_after` (it will not change it); says whether one is alive where only one server may be.
async fn others(
    store: &dyn Store,
    node_id: &str,
    timing: &ClusterTiming,
    one_server_only: bool,
) -> anyhow::Result<Others> {
    let now = timing.clock.now();
    let live = store.live_nodes(now - timing.dead_after).await?;
    let mut busy = None;
    for other in live.into_iter().filter(|n| n.node_id != node_id) {
        if (other.dead_after - timing.dead_after).abs() > 1e-9 {
            return Err(StartRefused(format!(
                "node {} uses OSWX_COLLAB_NODE_DEAD_AFTER={}; every server of a cluster needs the \
                 same value",
                other.node_id, other.dead_after
            ))
            .into());
        }
        busy.get_or_insert(other);
    }
    Ok(match busy {
        Some(other) if one_server_only => Others::Busy(other),
        _ => Others::Free,
    })
}

fn refusal(other: &NodeRow, sqlite: bool, now: f64) -> StartRefused {
    let ending = if sqlite {
        "a SQLite database takes one server"
    } else {
        "set OSWX_COLLAB_CLUSTER_SECRET and OSWX_COLLAB_NODE_ADDRESS on every server to run several"
    };
    let ago = (now - other.seen_at).max(0.0).floor();
    StartRefused(format!(
        "another server (node {} at {}, seen {ago} s ago) is using this database; {ending}",
        other.node_id, other.address
    ))
}

/// Whether the database takes one server only: SQLite, or PostgreSQL without a cluster secret
/// (where [`may_start`] refuses a second live server). A node on such a database cannot lose its
/// leases to another while its row lives, so only a lapsed row (after `dead_after`) fences it. (A
/// database URL that does not read counts as one server: [`may_start`] refuses it first.)
pub(crate) fn one_server_only(settings: &Settings) -> bool {
    !matches!(settings.database(), Ok(Database::Postgres(_))) || settings.cluster_secret.is_empty()
}

/// How long after the one before a heartbeat is late (and said so once): a beat and half of what
/// the node has in hand. (Never negative: [`ClusterTiming`]'s fields are public.)
fn late_after(timing: &ClusterTiming) -> Duration {
    timing.heartbeat_every + Duration::from_secs_f64((timing.self_fence_after / 2.0).max(0.0))
}

/// The guard of a start, after the store opens and before the listener: forgets nodes not seen
/// for a day; waits (up to `dead_after` + 1 s) for a live node on a database that takes one
/// server (a server that crashed only delays the start); registers this node; looks once more (two
/// servers starting together both refuse) and, on refusal, marks its own row `stopped`.
pub async fn may_start(
    store: &dyn Store,
    settings: &Settings,
    node_id: &str,
    timing: &ClusterTiming,
) -> anyhow::Result<()> {
    store
        .forget_old_nodes(timing.clock.now() - FORGET_NODES_AFTER)
        .await?;
    let sqlite = matches!(settings.database()?, Database::Sqlite(_));
    let one_server_only = one_server_only(settings);
    let give_up = tokio::time::Instant::now() + Duration::from_secs_f64(timing.dead_after + 1.0);
    while let Others::Busy(other) = others(store, node_id, timing, one_server_only).await? {
        if tokio::time::Instant::now() >= give_up {
            return Err(refusal(&other, sqlite, timing.clock.now()).into());
        }
        tokio::time::sleep(timing.heartbeat_every).await;
    }
    let now = timing.clock.now();
    store
        .register_node(&NodeRow {
            node_id: node_id.to_owned(),
            address: settings.node_address.clone(),
            state: LIVE.to_owned(),
            started_at: now,
            seen_at: now,
            dead_after: timing.dead_after,
        })
        .await?;
    match others(store, node_id, timing, one_server_only).await {
        Ok(Others::Free) => Ok(()),
        Ok(Others::Busy(other)) => {
            stop_own_row(store, node_id).await;
            Err(refusal(&other, sqlite, timing.clock.now()).into())
        }
        Err(e) => {
            stop_own_row(store, node_id).await;
            Err(e)
        }
    }
}

async fn stop_own_row(store: &dyn Store, node_id: &str) {
    if let Err(e) = store.set_node_state(node_id, STOPPED).await {
        tracing::warn!("the node's row could not be marked stopped: {e:#}");
    }
}

/// What a node's clients are told when it loses its place.
const FENCE_REASON: &str = "this server lost its place; reconnect";

/// How often, in real time, the node looks at its fence deadline (`last_ok + self_fence_after` on
/// the cluster clock) while a call runs and while it waits between beats.
const FENCE_CHECK: Duration = Duration::from_millis(100);

/// How long a part of the node task that ended or panicked waits before it starts again.
const RESTART_AFTER: Duration = Duration::from_secs(1);

/// The longest a part that keeps ending waits before it starts again.
const RESTART_AFTER_MAX: Duration = Duration::from_secs(30);

/// A run this long counts as having worked: the waits before a restart begin again.
const RAN_WELL: Duration = Duration::from_secs(30);

/// Runs `make()` as one part of the node task, and when it panics or ends (neither should happen:
/// a part runs as long as the node does) says so at error level and starts it again after
/// [`RESTART_AFTER`]. A part that keeps ending without a panic (a bus that is closed for good)
/// waits twice as long each time, up to [`RESTART_AFTER_MAX`], until a run lasts [`RAN_WELL`]. The
/// part runs inside this future, so dropping it (aborting the task that owns it) drops the part
/// before the abort is done.
pub(crate) async fn supervise<F, Fut>(name: &'static str, make: F)
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    use futures_util::FutureExt as _;
    let mut ended_in_a_row = 0u32;
    loop {
        let began = tokio::time::Instant::now();
        let ended = match std::panic::AssertUnwindSafe(make()).catch_unwind().await {
            Ok(()) => "ended",
            Err(_) => "panicked",
        };
        if ended == "ended" {
            if began.elapsed() >= RAN_WELL {
                ended_in_a_row = 0;
            }
            ended_in_a_row += 1;
        } else {
            ended_in_a_row = 0;
        }
        let wait = RESTART_AFTER
            .saturating_mul(1 << ended_in_a_row.saturating_sub(1).min(5))
            .min(RESTART_AFTER_MAX);
        tracing::error!("the node's {name} task {ended}; it starts again");
        tokio::time::sleep(wait).await;
    }
}

/// Runs one store call of the node's task, and answers its result. With `stall_fences` (a
/// database that several servers may share: PostgreSQL with a cluster secret): every
/// [`FENCE_CHECK`] of real time, while the call runs, the cluster clock is read, and once
/// `self_fence_after` seconds have passed since `last_ok` the rooms are closed (once per outage,
/// `fenced`) whatever the call is doing, so that a call that hangs (a partitioned connection that
/// never answers) cannot keep the node serving past its deadline; a call not answered after
/// `self_fence_after` real seconds is given up (dropped) and counts as a failure. (Both clocks are
/// needed: the cluster clock is what the other nodes judge by, and a manual one in a test does not
/// move by itself.) Without it (SQLite, or PostgreSQL without a cluster secret: one server only, so
/// no other node can take what this one holds while its row lives) the call is awaited as long as
/// it takes.
async fn watched<T>(
    call: impl Future<Output = anyhow::Result<T>>,
    hub: &Hub,
    timing: &ClusterTiming,
    last_ok: f64,
    fenced: &mut bool,
    stall_fences: bool,
) -> anyhow::Result<T> {
    if !stall_fences {
        return call.await;
    }
    tokio::pin!(call);
    let cap = tokio::time::sleep(Duration::from_secs_f64(timing.self_fence_after.max(0.05)));
    tokio::pin!(cap);
    let mut ticks = tokio::time::interval(FENCE_CHECK);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = &mut call => return result,
            () = &mut cap => anyhow::bail!("the call did not answer in time"),
            _ = ticks.tick() => {
                if timing.clock.now() - last_ok >= timing.self_fence_after {
                    fence_for_outage(hub, fenced, "a call to the database does not answer");
                }
            }
        }
    }
}

/// Waits `timing.heartbeat_every`, and (with `stall_fences`) looks at the fence deadline every
/// [`FENCE_CHECK`] meanwhile, so that the fence lands when it is due and not up to a beat later.
async fn pause(
    hub: &Hub,
    timing: &ClusterTiming,
    last_ok: f64,
    fenced: &mut bool,
    stall_fences: bool,
) {
    if !stall_fences {
        tokio::time::sleep(timing.heartbeat_every).await;
        return;
    }
    let end = tokio::time::Instant::now() + timing.heartbeat_every;
    loop {
        if timing.clock.now() - last_ok >= timing.self_fence_after {
            fence_for_outage(hub, fenced, "heartbeats do not succeed");
        }
        let left = end.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            return;
        }
        tokio::time::sleep(left.min(FENCE_CHECK)).await;
    }
}

/// Closes every room, once per outage, and puts the hub out of place (it opens nothing until a
/// heartbeat succeeds again).
fn fence_for_outage(hub: &Hub, fenced: &mut bool, why: &str) {
    if !std::mem::replace(fenced, true) {
        tracing::warn!("{why}, so this server closes its documents");
        hub.set_out_of_place(true);
        hub.fence(FENCE_REASON);
    }
}

/// What the heartbeat part of the node task needs; cloned for every start of the part.
#[derive(Clone)]
struct Beats {
    store: Arc<dyn Store>,
    hub: Hub,
    timing: ClusterTiming,
    node_id: String,
    address: String,
    one_server_only: bool,
    panic_beat: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    row_writes: Arc<tokio::sync::Mutex<()>>,
    /// The `seen_at` (f64 bits; 0: none yet) of the last successful beat, kept across restarts of
    /// the part, so that a restart does not push the fence deadline back.
    last_good: Arc<AtomicU64>,
}

impl Beats {
    /// The part itself: finds or makes the node's row, then beats every `heartbeat_every`. It
    /// does not end by itself; a restart reads its state again from the row.
    async fn run(self) {
        let Beats {
            store,
            hub,
            timing,
            node_id,
            address,
            one_server_only,
            panic_beat,
            draining,
            row_writes,
            last_good,
        } = self;
        let stall_fences = !one_server_only;
        // How long unseen makes the row lapsed (another node may have taken the leases): on a
        // shared database what the node has in hand; on one that takes one server, where only a
        // second server that passed `may_start` could take them, `dead_after` (a writer held for
        // seconds by an upload or a purge, or a database that stalls, delays a heartbeat, and must
        // not close every document).
        let lapsed_after = if one_server_only {
            timing.dead_after
        } else {
            timing.self_fence_after
        };
        // (A restart goes on from the last good beat: only the very first run starts at now, where
        // `may_start` has just written the row.)
        let remember = |seen_at: f64| last_good.store(seen_at.to_bits(), Ordering::SeqCst);
        let remembered = f64::from_bits(last_good.load(Ordering::SeqCst));
        let mut last_ok = if remembered > 0.0 {
            remembered
        } else {
            // (Remembered at once: a restart before the first beat goes on from here, and does
            // not push the fence deadline back.)
            let now = timing.clock.now();
            remember(now);
            now
        };
        // (A test's bug: the flag is taken, so that it panics once. Here the part has not begun to
        // beat: what a restart does from here is what the first deadline above is for.)
        assert!(
            !panic_beat.swap(false, Ordering::SeqCst),
            "the heartbeat was told to panic (a test)"
        );
        let mut started_at = timing.clock.now();
        let mut fenced = hub.is_out_of_place();
        // The node's row: kept if `may_start` made it, made here if not. (An error is not "no
        // row": it is tried again.)
        let own = loop {
            let found = watched(
                store.live_nodes(0.0),
                &hub,
                &timing,
                last_ok,
                &mut fenced,
                stall_fences,
            )
            .await;
            match found {
                Ok(nodes) => break nodes.into_iter().find(|n| n.node_id == node_id),
                Err(e) => {
                    tracing::warn!("the node's row could not be read: {e:#}");
                    pause(&hub, &timing, last_ok, &mut fenced, stall_fences).await;
                }
            }
        };
        if let Some(row) = own {
            started_at = row.started_at;
            last_ok = row.seen_at;
            remember(last_ok);
        } else {
            // (The turn is held from reading `draining` to the row being written.)
            let turn = row_writes.lock().await;
            let row = node_row(&node_id, &address, started_at, &timing, &draining);
            let made = watched(
                store.refresh_node(&row, &timing.clock),
                &hub,
                &timing,
                last_ok,
                &mut fenced,
                stall_fences,
            )
            .await;
            drop(turn);
            match made {
                Ok(seen_at) => {
                    last_ok = seen_at;
                    remember(seen_at);
                    hub.set_out_of_place(false);
                }
                Err(e) => tracing::warn!("the node could not register: {e:#}"),
            }
        }
        let mut previous = None::<tokio::time::Instant>;
        let mut warned_late = false;
        let mut warned_busy = false;
        let mut warned_others = false;
        let mut warned_beat = false;
        loop {
            assert!(
                !panic_beat.swap(false, Ordering::SeqCst),
                "the heartbeat was told to panic (a test)"
            );
            // (Real time: the beat that comes well after the one before is the sign of a node
            // near its fence, and said once until the beats are on time again.)
            let began = tokio::time::Instant::now();
            if let Some(before) = previous {
                let gap = began.duration_since(before);
                if gap > late_after(&timing) {
                    if !std::mem::replace(&mut warned_late, true) {
                        tracing::warn!(
                            "a heartbeat came {:.1} s after the one before (every {:.1} s): this \
                             server or its database is slow; {}",
                            gap.as_secs_f64(),
                            timing.heartbeat_every.as_secs_f64(),
                            if stall_fences {
                                format!(
                                    "it closes its documents after {:.1} s without one",
                                    timing.self_fence_after
                                )
                            } else {
                                format!(
                                    "(this database takes one server (SQLite, or no cluster \
                                     secret), so it closes its documents only if its row lapses, \
                                     after {:.1} s without one)",
                                    timing.dead_after
                                )
                            }
                        );
                    }
                } else if gap <= timing.heartbeat_every * 2 {
                    warned_late = false;
                }
            }
            previous = Some(began);
            let beat = watched(
                store.heartbeat_node(&node_id, &timing.clock, lapsed_after),
                &hub,
                &timing,
                last_ok,
                &mut fenced,
                stall_fences,
            )
            .await;
            match beat {
                // (The time the row says, not the time the call ended: a slow commit does not
                // lengthen what the node has in hand.)
                Ok(Some(seen_at)) => {
                    last_ok = seen_at;
                    remember(seen_at);
                    warned_beat = false;
                    fenced = false;
                    hub.set_out_of_place(false);
                }
                Ok(None) => {
                    // Others may have taken its leases: every room goes, those opened during an
                    // outage too, and none opens until the node is back.
                    hub.set_out_of_place(true);
                    hub.fence(FENCE_REASON);
                    // On a database that takes one server, another server that registered after
                    // the row lapsed holds it now: this one waits until that one stops.
                    let free = !one_server_only
                        || match others(store.as_ref(), &node_id, &timing, true).await {
                            Ok(Others::Free) => {
                                warned_busy = false;
                                warned_others = false;
                                true
                            }
                            Ok(Others::Busy(other)) => {
                                if !std::mem::replace(&mut warned_busy, true) {
                                    tracing::error!(
                                        "another server (node {} at {}) uses this database; this \
                                         server serves nothing until it stops",
                                        other.node_id,
                                        other.address
                                    );
                                }
                                false
                            }
                            Err(e) => {
                                if !std::mem::replace(&mut warned_others, true) {
                                    tracing::warn!(
                                        "the node could not look for other servers: {e:#}"
                                    );
                                }
                                false
                            }
                        };
                    if free {
                        let turn = row_writes.lock().await;
                        let row = node_row(&node_id, &address, started_at, &timing, &draining);
                        let again = watched(
                            store.refresh_node(&row, &timing.clock),
                            &hub,
                            &timing,
                            last_ok,
                            &mut fenced,
                            stall_fences,
                        )
                        .await;
                        drop(turn);
                        match again {
                            Ok(seen_at) => {
                                last_ok = seen_at;
                                remember(seen_at);
                                warned_beat = false;
                                fenced = false;
                                hub.set_out_of_place(false);
                            }
                            Err(e) => tracing::warn!("the node could not register again: {e:#}"),
                        }
                    }
                }
                Err(e) => {
                    // (Said once per outage, so that an operator sees that the node cannot
                    // beat, and why; the next good beat says it is over.)
                    if !std::mem::replace(&mut warned_beat, true) {
                        tracing::warn!(
                            "a heartbeat failed ({e:#}); this server keeps trying{}",
                            if stall_fences {
                                format!(
                                    " and closes its documents after {:.1} s without one",
                                    timing.self_fence_after
                                )
                            } else {
                                String::new()
                            }
                        );
                    }
                }
            }
            pause(&hub, &timing, last_ok, &mut fenced, stall_fences).await;
        }
    }
}

/// Starts the node's task, at most once per state. One task runs three parts, each
/// [supervised](supervise) (one that panics or ends starts again): the heartbeat, the bus listener
/// and the periodic access recheck. Aborting the task ([`AppState::shutdown`]) drops them all.
///
/// - The heartbeat finds the node's row (made by `may_start`, its `started_at` kept) or makes it,
///   then every `heartbeat_every` records a heartbeat. A node whose row lapsed (another node may
///   have taken its leases) closes every room with 4410 at once, opens nothing, and registers
///   again (on a database that takes one server, only when no other server is alive on it). On a
///   database that several servers may share (PostgreSQL with a cluster secret), a node that has
///   had no successful heartbeat for `self_fence_after` seconds (counted from the `seen_at` of the
///   last one, which is what the other nodes read) does the same, once per outage, on time (the
///   deadline is looked at every [`FENCE_CHECK`], whatever the node is waiting for), even when the
///   call hangs, and goes on trying. On a database that takes one server (SQLite, or PostgreSQL
///   without a cluster secret) a slow or failing heartbeat fences nothing: only a row that has
///   lapsed, unseen for `dead_after` seconds (when a second server that passed [`may_start`] could
///   have taken the leases), closes the rooms. While the node is out of place its hub opens no
///   room; a successful heartbeat or registration puts it back in place.
/// - The listener applies what the other nodes publish on the bus
///   ([`crate::everywhere::Everywhere`]). Its first run is the one subscribed before this function
///   returns (so that nothing published after the call is missed); each later run is a gap, and
///   begins with [`crate::everywhere::recover`].
/// - The access recheck reads again, every `access_recheck` seconds, the access of every
///   connection ([`Hub::recheck_access`]).
///
/// Must be called inside a tokio runtime.
pub fn start_node(state: &AppState) {
    if state.cluster.started.swap(true, Ordering::SeqCst) {
        return;
    }
    let beats = Beats {
        store: state.store.clone(),
        hub: state.hub.clone(),
        timing: state.cluster.timing().clone(),
        node_id: state.node_id.clone(),
        address: state.settings.node_address.clone(),
        // (As `may_start` judges it.)
        one_server_only: one_server_only(&state.settings),
        panic_beat: state.cluster.panic_beat.clone(),
        draining: state.cluster.draining.clone(),
        row_writes: state.cluster.row_writes.clone(),
        last_good: Arc::default(),
    };
    // (Subscribed now, so that nothing published after this call is missed.)
    let first = std::sync::Mutex::new(Some(crate::everywhere::listener(state)));
    let app = state.clone();
    let listening = move || {
        let first = first
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let app = app.clone();
        async move {
            if let Some(first) = first {
                first.await;
            } else {
                // (A restart is a gap: subscribed first, so that nothing more is missed, then
                // what was missed is made up.)
                let listening = crate::everywhere::listener(&app);
                crate::everywhere::recover(&app).await;
                listening.await;
            }
        }
    };
    let (hub, store, clock) = (state.hub.clone(), state.store.clone(), state.clock.clone());
    let accounts = state.accounts.clone();
    let every = Duration::from_secs_f64(state.settings.access_recheck);
    let rechecking = move || {
        let (hub, store, clock) = (hub.clone(), store.clone(), clock.clone());
        let accounts = accounts.clone();
        async move {
            loop {
                tokio::time::sleep(every).await;
                hub.recheck_access(accounts.as_ref(), store.as_ref(), clock.now())
                    .await;
            }
        }
    };
    let task = tokio::spawn(async move {
        // (The parts run inside this task: aborting it drops every one of them before the abort
        // is done. None ends by itself.)
        tokio::join!(
            supervise("heartbeat", move || beats.clone().run()),
            supervise("bus listener", listening),
            supervise("access recheck", rechecking),
        );
    });
    *state
        .node_task
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task);
}

/// The node's row (its `seen_at` is read by the store when it writes it).
fn node_row(
    node_id: &str,
    address: &str,
    started_at: f64,
    timing: &ClusterTiming,
    draining: &AtomicBool,
) -> NodeRow {
    NodeRow {
        node_id: node_id.to_owned(),
        address: address.to_owned(),
        state: if draining.load(Ordering::SeqCst) {
            DRAINING
        } else {
            LIVE
        }
        .to_owned(),
        started_at,
        seen_at: started_at,
        dead_after: timing.dead_after,
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use super::{ClusterTiming, late_after, one_server_only, supervise};
    use crate::config::Settings;

    #[tokio::test]
    async fn a_supervised_part_that_panics_or_ends_starts_again() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Stopped(Arc<AtomicBool>);
        impl Drop for Stopped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let runs = Arc::new(AtomicUsize::new(0));
        let stopped = Arc::new(AtomicBool::new(false));
        let handle = {
            let (runs, stopped) = (runs.clone(), stopped.clone());
            tokio::spawn(supervise("test", move || {
                let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                let stopped = stopped.clone();
                async move {
                    match run {
                        1 => panic!("the first run panics"),
                        2 => {}
                        _ => {
                            let _stopped = Stopped(stopped);
                            std::future::pending::<()>().await;
                        }
                    }
                }
            }))
        };
        let until = tokio::time::Instant::now() + Duration::from_millis(2500);
        while runs.load(Ordering::SeqCst) < 3 {
            assert!(
                tokio::time::Instant::now() < until,
                "{} runs in 2.5 s",
                runs.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The third run loops: it is not started again, until the handle is aborted.
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        assert!(!stopped.load(Ordering::SeqCst));
        handle.abort();
        let _ = handle.await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            stopped.load(Ordering::SeqCst),
            "aborting the handle aborts the run"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn a_late_beat_is_judged_even_with_no_time_in_hand() {
        // (`for_dead_after` below `SKEW_AND_BEAT` leaves a negative `self_fence_after`.)
        let mut timing = ClusterTiming::for_dead_after(1.0);
        timing.heartbeat_every = Duration::from_millis(50);
        assert!(timing.self_fence_after < 0.0);
        assert_eq!(late_after(&timing), Duration::from_millis(50));
        timing.self_fence_after = 3.0;
        assert_eq!(late_after(&timing), Duration::from_millis(1550));
    }

    #[test]
    fn only_postgres_with_a_secret_may_be_shared() {
        let postgres = |secret: &str| Settings {
            database_url: "postgres://u:p@db.invalid/x".into(),
            cluster_secret: secret.into(),
            ..Settings::default()
        };
        assert!(one_server_only(&postgres("")));
        assert!(!one_server_only(&postgres(&"s".repeat(32))));
        let sqlite = Settings {
            database_url: "sqlite:///tmp/x.db".into(),
            cluster_secret: "s".repeat(32),
            ..Settings::default()
        };
        assert!(one_server_only(&sqlite));
    }

    fn sources(dir: &Path, out: &mut Vec<(String, String)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if name != "room" {
                    sources(&path, out);
                }
            } else if name.ends_with(".rs")
                && !["hub.rs", "sessions.rs", "cluster.rs", "everywhere.rs"]
                    .contains(&name.as_str())
            {
                out.push((
                    path.display().to_string(),
                    std::fs::read_to_string(&path).unwrap(),
                ));
            }
        }
    }

    /// What the other nodes must hear goes through `AppState::everywhere()`; a call straight to the
    /// hub or the session cache reaches this node only.
    #[test]
    fn no_route_reaches_the_hub_or_the_session_cache_directly() {
        let mut files = Vec::new();
        sources(
            Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/src")),
            &mut files,
        );
        assert!(files.len() > 20, "the sources were found");
        let mut found = Vec::new();
        for (path, text) in files {
            // (Without whitespace: a call split over lines is a call all the same.)
            let squeezed: String = text.chars().filter(|c| !c.is_whitespace()).collect();
            for pattern in [
                ".hub.drop_",
                ".hub.close_document(",
                ".hub.notify(",
                ".sessions.forget_",
            ] {
                if squeezed.contains(pattern) {
                    found.push(format!("{path}: {pattern}"));
                }
            }
        }
        assert!(found.is_empty(), "{found:#?}");
    }
}
