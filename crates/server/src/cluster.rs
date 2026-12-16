//! Several server nodes sharing one database: the timing and the node states.
//!
//! Liveness and heartbeats read the cluster clock ([`ClusterTiming::clock`], the system clock by
//! default), never `AppState::clock`: tests move that one by days (sessions, invites), which must
//! not fence the node.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::broadcast::error::RecvError;

use crate::bus::{Bus, BusMsg, Envelope};
use crate::clock::Clock;
use crate::config::{Database, Settings};
use crate::hub::Hub;
use crate::online::OnlineBoard;
use crate::sessions::Sessions;
use crate::state::AppState;
use crate::store::{Id, NodeRow, Store};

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

/// What a node knows of its cluster: the bus to the other nodes, how it keeps time, and whether its
/// node task runs.
#[derive(Clone)]
pub struct Cluster {
    bus: Arc<dyn Bus>,
    timing: ClusterTiming,
    started: Arc<AtomicBool>,
}

impl Cluster {
    /// A cluster over `bus`; the node task is not started.
    pub fn new(bus: Arc<dyn Bus>, timing: ClusterTiming) -> Cluster {
        Cluster {
            bus,
            timing,
            started: Arc::default(),
        }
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

/// Effects on this node and on the others: each does what it does here, then publishes it on the
/// bus ([`AppState::everywhere`]). A publish that fails is logged and goes unheeded: what this node
/// did stands.
pub struct Everywhere<'a> {
    state: &'a AppState,
}

impl AppState {
    /// What must happen on every node (closing connections, forgetting sessions, telling a room's
    /// clients) goes through this, never straight to the hub or the session cache.
    pub fn everywhere(&self) -> Everywhere<'_> {
        Everywhere { state: self }
    }
}

impl Everywhere<'_> {
    async fn publish(&self, msg: BusMsg) {
        let envelope = Envelope {
            from: self.state.node_id.clone(),
            msg,
        };
        if let Err(e) = self.state.cluster.bus().publish(envelope).await {
            tracing::warn!("the other nodes could not be told: {e:#}");
        }
    }

    /// [`Hub::drop_account_with`] here and on the other nodes.
    pub async fn drop_account_with(&self, user: &Id, code: u16, reason: &str) {
        self.state.hub.drop_account_with(user, code, reason).await;
        self.publish(BusMsg::DropAccount {
            user: user.clone(),
            code,
            reason: reason.to_owned(),
        })
        .await;
    }

    /// [`Hub::drop_session_with`] here and on the other nodes.
    pub async fn drop_session_with(&self, token_hash: &str, code: u16, reason: &str) {
        self.state
            .hub
            .drop_session_with(token_hash, code, reason)
            .await;
        self.publish(BusMsg::DropSession {
            token_hash: token_hash.to_owned(),
            code,
            reason: reason.to_owned(),
        })
        .await;
    }

    /// [`Hub::drop_user`] here and on the other nodes.
    pub async fn drop_user(&self, user: &Id, org: &Id) {
        self.state
            .hub
            .drop_user(self.state.store.as_ref(), user, org)
            .await;
        self.publish(BusMsg::DropUser {
            user: user.clone(),
            org: org.clone(),
        })
        .await;
    }

    /// [`Hub::close_document`] here and on the other nodes.
    pub async fn close_document(&self, doc: &Id, reason: &str) {
        self.state.hub.close_document(doc, reason).await;
        self.publish(BusMsg::CloseDocument {
            doc: doc.clone(),
            reason: reason.to_owned(),
        })
        .await;
    }

    /// [`Hub::notify`] here and on the other nodes (which are handed the encoded message).
    pub async fn notify(&self, doc: &str, msg: oswx_core::wire::ServerMsg) {
        let frame = oswx_core::wire::encode_server(&msg);
        self.state.hub.notify(doc, msg).await;
        self.publish(BusMsg::Notify {
            doc: doc.to_owned(),
            frame,
        })
        .await;
    }

    /// [`Sessions::forget_token`] here and on the other nodes.
    pub async fn forget_token(&self, token_hash: &str) {
        self.state.sessions.forget_token(token_hash);
        self.publish(BusMsg::ForgetToken {
            token_hash: token_hash.to_owned(),
        })
        .await;
    }

    /// [`Sessions::forget_user`] here and on the other nodes.
    pub async fn forget_user(&self, user: &str) {
        self.state.sessions.forget_user(user);
        self.publish(BusMsg::ForgetUser {
            user: user.to_owned(),
        })
        .await;
    }

    /// Tells the other nodes who is online in a document this node holds (an empty list: nobody
    /// any more). There is no effect here: this node reads its own rooms.
    pub async fn online(&self, doc: &Id, people: Vec<crate::hub::Online>, count: u32) {
        self.publish(BusMsg::Online {
            doc: doc.clone(),
            people,
            count,
        })
        .await;
    }
}

/// What a node knows to apply what another sent: the effects' targets, and the clock that dates
/// the lists.
struct Listener {
    node_id: String,
    hub: Hub,
    sessions: Sessions,
    store: Arc<dyn Store>,
    online: Arc<OnlineBoard>,
    clock: Clock,
}

/// What this node does for a message `from` another node sent: the local effect, nothing more.
async fn apply(l: &Listener, from: &str, msg: BusMsg) {
    let (hub, sessions, store) = (&l.hub, &l.sessions, l.store.as_ref());
    match msg {
        BusMsg::DropAccount { user, code, reason } => {
            hub.drop_account_with(&user, code, &reason).await;
        }
        BusMsg::DropSession {
            token_hash,
            code,
            reason,
        } => hub.drop_session_with(&token_hash, code, &reason).await,
        BusMsg::DropUser { user, org } => hub.drop_user(store, &user, &org).await,
        BusMsg::CloseDocument { doc, reason } => hub.close_document(&doc, &reason).await,
        BusMsg::Notify { doc, frame } => hub.notify_frame(&doc, Bytes::clone(&frame)).await,
        BusMsg::ForgetToken { token_hash } => sessions.forget_token(&token_hash),
        BusMsg::ForgetUser { user } => sessions.forget_user(&user),
        BusMsg::Online { doc, people, count } => {
            l.online
                .put(from, &doc, people, count as usize, l.clock.now());
        }
    }
}

/// Applies what the other nodes publish, until the bus ends.
async fn listen(mut inbox: tokio::sync::broadcast::Receiver<Envelope>, l: Listener) {
    loop {
        match inbox.recv().await {
            Ok(envelope) if envelope.from == l.node_id => {}
            Ok(envelope) => apply(&l, &envelope.from, envelope.msg).await,
            Err(RecvError::Lagged(missed)) => {
                tracing::warn!("this node missed {missed} messages of the other nodes");
            }
            Err(RecvError::Closed) => return,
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

/// Whether the database takes one server only: SQLite, or PostgreSQL without a cluster secret
/// (where [`may_start`] refuses a second live server). A node on such a database cannot lose its
/// leases to another while its row lives, so only a lapsed row (after `dead_after`) fences it. (A
/// database URL that does not read counts as one server: [`may_start`] refuses it first.)
fn one_server_only(settings: &Settings) -> bool {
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

/// Runs one store call of the node's task, and answers its result. With `stall_fences` (a
/// database that several servers may share: PostgreSQL with a cluster secret): every `heartbeat_every` of real time, while the call
/// runs, the cluster clock is read, and once `self_fence_after` seconds have passed since `last_ok`
/// the rooms are closed (once per outage, `fenced`) whatever the call is doing, so that a call that
/// hangs (a partitioned connection that never answers) cannot keep the node serving past its
/// deadline; a call not answered after `self_fence_after` real seconds is given up (dropped) and
/// counts as a failure. (Both clocks are needed: the cluster clock is what the other nodes judge
/// by, and a manual one in a test does not move by itself.) Without it (SQLite, or PostgreSQL
/// without a cluster secret: one server only, so no other node can take what this one holds
/// while its row lives) the call is awaited as long as it takes.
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
/// and registers again. On a database that several servers may share (PostgreSQL with a cluster
/// secret), a node that has had no successful heartbeat for `self_fence_after` seconds (counted
/// from the `seen_at` of the last one, which is what the other nodes read) does the same, once per
/// outage, even when the call hangs, and goes on trying. On a database that takes one server
/// (SQLite, or PostgreSQL without a cluster secret) a slow or failing heartbeat fences nothing:
/// only a row that has lapsed, unseen for `dead_after` seconds (when a second server that passed
/// [`may_start`] could have taken the leases), closes the rooms. The task also applies what the
/// other nodes publish on the bus ([`Everywhere`]). It keeps beating until [`AppState::shutdown`]
/// aborts it, after the rooms have closed. Must be
/// called inside a tokio runtime.
pub fn start_node(state: &AppState) {
    if state.cluster.started.swap(true, Ordering::SeqCst) {
        return;
    }
    // (Subscribed now, so that nothing published after this call is missed.)
    let inbox = state.cluster.bus().subscribe();
    let listener = listen(
        inbox,
        Listener {
            node_id: state.node_id.clone(),
            hub: state.hub.clone(),
            sessions: state.sessions.clone(),
            store: state.store.clone(),
            online: state.online_board.clone(),
            clock: state.cluster.timing().clock.clone(),
        },
    );
    let store = state.store.clone();
    let hub = state.hub.clone();
    let timing = state.cluster.timing().clone();
    let node_id = state.node_id.clone();
    let address = state.settings.node_address.clone();
    // (As `may_start` judges it.)
    let one_server_only = one_server_only(&state.settings);
    let stall_fences = !one_server_only;
    // How long unseen makes the row lapsed (another node may have taken the leases): on a shared
    // database what the node has in hand; on one that takes one server, where only a second
    // server that passed `may_start` could take them, `dead_after` (a writer held for seconds by
    // an upload or a purge, or a database that stalls, delays a heartbeat, and must not close
    // every document).
    let lapsed_after = if one_server_only {
        timing.dead_after
    } else {
        timing.self_fence_after
    };
    let beats = async move {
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
    };
    let task = tokio::spawn(async move {
        // (Neither ends by itself; shutdown aborts the task.)
        tokio::join!(beats, listener);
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

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use super::{ClusterTiming, late_after, one_server_only};
    use crate::config::Settings;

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
                && !["hub.rs", "sessions.rs", "cluster.rs"].contains(&name.as_str())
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
