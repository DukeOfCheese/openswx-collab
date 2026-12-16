//! Several server nodes sharing one database: the timing and the node states.
//!
//! Liveness and heartbeats read the cluster clock ([`ClusterTiming::clock`], the system clock by
//! default), never `AppState::clock`: tests move that one by days (sessions, invites), which must
//! not fence the node.

use std::sync::atomic::Ordering;
use std::time::Duration;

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
/// A node that serves what it has and takes nothing new (used from 3c).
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
    let one_server_only = sqlite || settings.cluster_secret.is_empty();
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

/// Runs one store call of the node's task, and answers its result. With `stall_fences` (a
/// database that several servers may share): every `heartbeat_every` of real time, while the call
/// runs, the cluster clock is read, and once `self_fence_after` seconds have passed since `last_ok`
/// the rooms are closed (once per outage, `fenced`) whatever the call is doing, so that a call that
/// hangs (a partitioned connection that never answers) cannot keep the node serving past its
/// deadline; a call not answered after `self_fence_after` real seconds is given up (dropped) and
/// counts as a failure. (Both clocks are needed: the cluster clock is what the other nodes judge
/// by, and a manual one in a test does not move by itself.) Without it (SQLite takes one server, so
/// no other node can take what this one holds) the call is awaited as long as it takes.
async fn watched<T>(
    call: impl std::future::Future<Output = anyhow::Result<T>>,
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
    let mut ticks = tokio::time::interval(timing.heartbeat_every.max(Duration::from_millis(1)));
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

/// Closes every room, once per outage.
fn fence_for_outage(hub: &Hub, fenced: &mut bool, why: &str) {
    if !std::mem::replace(fenced, true) {
        tracing::warn!("{why}, so this server closes its documents");
        hub.fence(FENCE_REASON);
    }
}

/// Starts the node's task, at most once per state: it finds the node's row (made by `may_start`,
/// its `started_at` kept) or makes it, then every `heartbeat_every` records a heartbeat. A node
/// whose row lapsed (another node may have taken its leases) closes every room with 4410 at once
/// and registers again. On a database that several servers may share, a node that has had no
/// successful heartbeat for `self_fence_after` seconds (counted from the `seen_at` of the last one,
/// which is what the other nodes read) does the same, once per outage, even when the call hangs,
/// and goes on trying; on SQLite (one server only) a slow or failing heartbeat fences nothing. It
/// keeps beating until [`AppState::shutdown`] aborts it, after the rooms have closed. Must be
/// called inside a tokio runtime.
pub fn start_node(state: &AppState) {
    if state.node_started.swap(true, Ordering::SeqCst) {
        return;
    }
    let store = state.store.clone();
    let hub = state.hub.clone();
    let timing = state.cluster_timing.clone();
    let node_id = state.node_id.clone();
    let address = state.settings.node_address.clone();
    let stall_fences = !matches!(state.settings.database(), Ok(Database::Sqlite(_)));
    // How long unseen makes the row lapsed (another node may have taken the leases): on a shared
    // database what the node has in hand; on SQLite, where only a second server that passed
    // `may_start` could take them, `dead_after` (a writer held for seconds by an upload or a
    // purge delays a heartbeat, and must not close every document).
    let lapsed_after = if stall_fences {
        timing.self_fence_after
    } else {
        timing.dead_after
    };
    let task = tokio::spawn(async move {
        let mut last_ok = timing.clock.now();
        let mut started_at = last_ok;
        let mut fenced = false;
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
                    if stall_fences && timing.clock.now() - last_ok >= timing.self_fence_after {
                        fence_for_outage(&hub, &mut fenced, "the database does not answer");
                    }
                    tokio::time::sleep(timing.heartbeat_every).await;
                }
            }
        };
        if let Some(row) = own {
            started_at = row.started_at;
            last_ok = row.seen_at;
        } else {
            let row = node_row(&node_id, &address, started_at, &timing);
            let made = watched(
                store.refresh_node(&row, &timing.clock),
                &hub,
                &timing,
                last_ok,
                &mut fenced,
                stall_fences,
            )
            .await;
            match made {
                Ok(seen_at) => last_ok = seen_at,
                Err(e) => tracing::warn!("the node could not register: {e:#}"),
            }
        }
        let mut previous = None::<tokio::time::Instant>;
        let mut warned_late = false;
        loop {
            // (Real time: the beat that comes well after the one before is the sign of a node
            // near its fence, and said once until the beats are on time again.)
            let began = tokio::time::Instant::now();
            if let Some(before) = previous {
                let gap = began.duration_since(before);
                let late =
                    timing.heartbeat_every + Duration::from_secs_f64(timing.self_fence_after / 2.0);
                if gap > late {
                    if !std::mem::replace(&mut warned_late, true) {
                        tracing::warn!(
                            "a heartbeat came {:.1} s after the one before (every {:.1} s): this \
                             server or its database is slow; it closes its documents after {:.1} s \
                             without one",
                            gap.as_secs_f64(),
                            timing.heartbeat_every.as_secs_f64(),
                            timing.self_fence_after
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
                    fenced = false;
                }
                Ok(None) => {
                    // Others may have taken its leases: every room goes, those opened during an
                    // outage too.
                    hub.fence(FENCE_REASON);
                    let row = node_row(&node_id, &address, started_at, &timing);
                    let again = watched(
                        store.refresh_node(&row, &timing.clock),
                        &hub,
                        &timing,
                        last_ok,
                        &mut fenced,
                        stall_fences,
                    )
                    .await;
                    match again {
                        Ok(seen_at) => {
                            last_ok = seen_at;
                            fenced = false;
                        }
                        Err(e) => tracing::warn!("the node could not register again: {e:#}"),
                    }
                }
                Err(e) => {
                    if stall_fences && timing.clock.now() - last_ok >= timing.self_fence_after {
                        fence_for_outage(&hub, &mut fenced, &format!("heartbeats fail ({e:#})"));
                    }
                }
            }
            tokio::time::sleep(timing.heartbeat_every).await;
        }
    });
    *state
        .node_task
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task);
}

/// The node's row (its `seen_at` is read by the store when it writes it).
fn node_row(node_id: &str, address: &str, started_at: f64, timing: &ClusterTiming) -> NodeRow {
    NodeRow {
        node_id: node_id.to_owned(),
        address: address.to_owned(),
        state: LIVE.to_owned(),
        started_at,
        seen_at: started_at,
        dead_after: timing.dead_after,
    }
}
