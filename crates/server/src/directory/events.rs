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
/// The database's.
pub async fn push_event(
    state: &AppState,
    tx: &mut dyn AccountTx,
    region: Option<&str>,
    events: &[DirectoryEvent],
) -> anyhow::Result<()> {
    if state.directory.is_none() || events.is_empty() {
        return Ok(());
    }
    tx.lock_directory_events().await?;
    let now = state.clock.now();
    for event in events {
        let payload = serde_json::to_string(event)?;
        tx.insert_directory_event(region, event.kind(), &payload, now)
            .await?;
    }
    Ok(())
}
