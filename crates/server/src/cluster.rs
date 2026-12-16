//! Several server nodes sharing one database: the timing and the node states.
//!
//! Liveness and heartbeats read the cluster clock ([`ClusterTiming::clock`], the system clock by
//! default), never `AppState::clock`: tests move that one by days (sessions, invites), which must
//! not fence the node.

use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::clock::Clock;
use crate::config::{Database, Settings};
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

/// What a node says to the other nodes and to its own clients when it loses its place.
const FENCE_REASON: &str = "this server lost its place; reconnect";

/// Starts the node's task, at most once per state: it registers the node if `may_start` did not
/// (a row it finds is kept), then every `heartbeat_every` records a heartbeat. A node whose row
/// lapsed (another node may have taken its leases) closes every room with 4410 at once and
/// registers again; a node whose heartbeats fail for `self_fence_after` seconds does the same, once
/// per outage, and goes on trying. It stops when the hub shuts down. Must be called inside a tokio
/// runtime.
pub fn start_node(state: &AppState) {
    if state.node_started.swap(true, Ordering::SeqCst) {
        return;
    }
    let store = state.store.clone();
    let hub = state.hub.clone();
    let timing = state.cluster_timing.clone();
    let node_id = state.node_id.clone();
    let address = state.settings.node_address.clone();
    tokio::spawn(async move {
        let started_at = timing.clock.now();
        let mut last_ok = started_at;
        let mut fenced = false;
        loop {
            if hub.is_closing() {
                return;
            }
            let now = timing.clock.now();
            match store
                .heartbeat_node(&node_id, now, now - timing.self_fence_after)
                .await
            {
                Ok(true) => {
                    last_ok = now;
                    fenced = false;
                }
                Ok(false) => {
                    // (A stopping server marks its row stopped: it must not come back.)
                    if hub.is_closing() {
                        return;
                    }
                    if !fenced {
                        hub.fence(FENCE_REASON);
                    }
                    let row = NodeRow {
                        node_id: node_id.clone(),
                        address: address.clone(),
                        state: LIVE.to_owned(),
                        started_at,
                        seen_at: now,
                        dead_after: timing.dead_after,
                    };
                    match store.register_node(&row).await {
                        Ok(()) => {
                            last_ok = now;
                            fenced = false;
                        }
                        Err(e) => tracing::warn!("the node could not register again: {e:#}"),
                    }
                }
                Err(e) => {
                    if !fenced && now - last_ok >= timing.self_fence_after {
                        fenced = true;
                        tracing::warn!(
                            "heartbeats keep failing, so this server closes its documents: {e:#}"
                        );
                        hub.fence(FENCE_REASON);
                    }
                }
            }
            tokio::time::sleep(timing.heartbeat_every).await;
        }
    });
}
