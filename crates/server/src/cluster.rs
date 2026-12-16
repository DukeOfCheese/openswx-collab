//! Several server nodes sharing one database: the timing and the node states.
//!
//! Liveness and heartbeats read the cluster clock ([`ClusterTiming::clock`], the system clock by
//! default), never `AppState::clock`: tests move that one by days (sessions, invites), which must
//! not fence the node.

use std::time::Duration;

use crate::clock::Clock;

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
