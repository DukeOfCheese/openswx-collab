//! What the directory tells the regions: rows of `directory_events`, which each region reads
//! past a cursor of its own.
//!
//! **A stored format**, as [`crate::ext::Event`] is: a region reads a row with whichever version
//! it runs. A new field is an `Option` or has a `#[serde(default)]`; a variant or a field is never
//! renamed or removed. A row carries ids and token hashes, never names, addresses or tokens
//! ([`DirectoryEvent::Audit`] holds an outbox payload, whose [`Context`] has the client's address).

use serde::{Deserialize, Serialize};

use crate::ext::{Context, Event};
use crate::state::AppState;
use crate::store::{AccountTx, Id};

/// What [`push_event`] fails with when another write held the events' lock for longer than the
/// database waits for one; routes answer 503 `busy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the directory's events are locked by another write")]
pub struct EventsLocked;

/// The most sessions one [`DirectoryEvent::SessionsEnded`] names.
pub const SESSIONS_PER_EVENT: usize = 100;

/// One thing a region is told.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
// (Made one at a time, on their way to and from a row: the sizes do not matter.)
#[allow(clippy::large_enum_variant)]
pub enum DirectoryEvent {
    /// These sessions (the hashes of their tokens, at most [`SESSIONS_PER_EVENT`]) ended: close
    /// their connections with this code and reason.
    SessionsEnded {
        tokens: Vec<String>,
        code: u16,
        reason: String,
    },
    /// The account changed: read it again.
    UserChanged { user: Id },
    /// The account was deleted: empty its copy.
    UserDeleted { user: Id },
    /// An event for the region's extension.
    Audit { ctx: Context, event: Event },
}

impl DirectoryEvent {
    /// The events that say the sessions `tokens` (their hashes) ended: as many as it takes, none
    /// for none.
    pub(crate) fn sessions_ended(tokens: &[String], code: u16, reason: &str) -> Vec<Self> {
        tokens
            .chunks(SESSIONS_PER_EVENT)
            .map(|tokens| Self::SessionsEnded {
                tokens: tokens.to_vec(),
                code,
                reason: reason.to_owned(),
            })
            .collect()
    }

    /// The row's `kind`, as its payload names it.
    fn kind(&self) -> &'static str {
        match self {
            Self::SessionsEnded { .. } => "sessions_ended",
            Self::UserChanged { .. } => "user_changed",
            Self::UserDeleted { .. } => "user_deleted",
            Self::Audit { .. } => "audit",
        }
    }
}

/// Writes `events` for `region` (`None`: every region) in the directory's transaction `tx`.
/// Nothing with one database. Otherwise takes the lock that makes the ids of the rows the order
/// of their commits (the regions read past a cursor, so a row committed late behind it would never
/// be read), and inserts: **the last write before the commit**, since that lock is held until then.
///
/// # Errors
///
/// The database's; [`EventsLocked`] when the lock was waited for too long.
pub async fn push_event(
    state: &AppState,
    tx: &mut dyn AccountTx,
    region: Option<&str>,
    events: &[DirectoryEvent],
) -> anyhow::Result<()> {
    if state.directory.is_none() {
        return Ok(());
    }
    push_event_at(tx, state.clock.now(), region, events).await
}

/// [`push_event`] on a split server's directory, for the operator's commands too, which have no
/// [`AppState`].
pub(crate) async fn push_event_at(
    tx: &mut dyn AccountTx,
    now: f64,
    region: Option<&str>,
    events: &[DirectoryEvent],
) -> anyhow::Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let too_many = |event: &DirectoryEvent| {
        matches!(event, DirectoryEvent::SessionsEnded { tokens, .. }
            if tokens.len() > SESSIONS_PER_EVENT)
    };
    anyhow::ensure!(
        !events.iter().any(too_many),
        "a directory event names at most {SESSIONS_PER_EVENT} sessions"
    );
    let rows = events
        .iter()
        .map(|event| Ok((event.kind(), serde_json::to_string(event)?)))
        .collect::<serde_json::Result<Vec<_>>>()?;
    tx.insert_directory_events(region, &rows, now)
        .await
        .map_err(|e| {
            if crate::store::is_lock_timeout(&e) {
                e.context(EventsLocked)
            } else {
                e
            }
        })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    /// The stored format: what one version wrote another must read, and write alike.
    #[test]
    fn every_variant_reads_and_writes_as_it_is_stored() {
        let stored = [
            json!({"kind": "sessions_ended", "tokens": ["ab", "cd"], "code": 4401,
                   "reason": "signed out"}),
            json!({"kind": "user_changed", "user": "u1"}),
            json!({"kind": "user_deleted", "user": "u1"}),
            json!({"kind": "audit",
                   "ctx": {"actor": "u1", "session_hash": "ab", "address": "192.0.2.1",
                           "user_agent": "openswx", "client": "cli", "request_id": "r1"},
                   "event": {"type": "member_removed", "org": "o1", "user": "u1", "by": "u2"}}),
        ];
        for row in stored {
            let event: DirectoryEvent = serde_json::from_value(row.clone()).unwrap();
            assert_eq!(serde_json::to_value(&event).unwrap(), row);
            assert_eq!(row["kind"], Value::from(event.kind()));
        }
    }
}
