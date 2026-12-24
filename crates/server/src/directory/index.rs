//! The directory's index of organisations and their members (`org_directory`, `account_orgs`):
//! which organisation is in which region, and who belongs to it.
//!
//! With one database it is written in the transaction of the change. On a split server the change
//! is in the region's database and the index in the directory's, so the change writes an outbox
//! row ([`index`]) and the job `outbox.index` applies it ([`drain_index`]).
//!
//! **Why it ends right.** Every row says what a thing now is (never what to add or take away), and
//! rows are applied in the order of their ids, then deleted: a run that stops in between is
//! repeated from its first row and ends in the same state. The ids of one organisation's rows are
//! in the order of its commits, because a change to its members, its name or itself holds its row
//! lock. One drain of a region runs at a time, whatever the job's lease says: it reads its rows and
//! writes the directory holding the region's `region_cursors` row there.

use std::collections::BTreeSet;
use std::time::Duration;

use anyhow::ensure;
use serde::{Deserialize, Serialize};

use crate::directory::events::{DirectoryEvent, push_event};
use crate::jobs::JobLease;
use crate::outbox::OUTBOX_BATCH;
use crate::security::OrgRole;
use crate::state::AppState;
use crate::store::{Id, NewOutboxRow, OutboxRow, Tx};

/// The job that applies the rows.
pub const JOB: &str = "outbox.index";
/// How often it runs.
pub(crate) const EVERY: Duration = Duration::from_secs(1);
/// The `kind`s of the outbox rows that are the index's.
const MEMBER: &str = "member";
const ORG: &str = "org";
const ACCOUNT_REGION: &str = "account_region";
pub(crate) const KINDS: [&str; 3] = [MEMBER, ORG, ACCOUNT_REGION];

/// Where an organisation stands in the directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrgState {
    /// The directory has it and its region may not yet: not listed.
    Creating,
    Active,
    /// Its last owner's account was deleted and nobody could take over.
    Ownerless,
}

impl OrgState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Creating => "creating",
            Self::Active => "active",
            Self::Ownerless => "ownerless",
        }
    }
}

/// One change to the index. **A stored format** (the outbox's), as [`crate::ext::Event`] is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IndexChange {
    /// The account's role in the organisation; `None`: it was removed.
    Member {
        org: Id,
        user: Id,
        role: Option<OrgRole>,
    },
    /// The organisation's name, its state, or both (which also makes its row if there is none);
    /// neither: it was deleted.
    Org {
        org: Id,
        name: Option<String>,
        state: Option<OrgState>,
    },
    /// The region keeps a copy of the account.
    AccountRegion { user: Id },
}

impl IndexChange {
    fn kind(&self) -> &'static str {
        match self {
            Self::Member { .. } => MEMBER,
            Self::Org { .. } => ORG,
            Self::AccountRegion { .. } => ACCOUNT_REGION,
        }
    }

    fn org(&self) -> Option<&str> {
        match self {
            Self::Member { org, .. } | Self::Org { org, .. } => Some(org),
            Self::AccountRegion { .. } => None,
        }
    }
}

/// Records `change` in `tx`, the transaction of the change it is about. With one database it is
/// applied to the index here; on a split server it is an outbox row, applied to the directory by
/// the job.
///
/// # Errors
///
/// The database's.
pub async fn index(state: &AppState, tx: &mut dyn Tx, change: &IndexChange) -> anyhow::Result<()> {
    let now = state.clock.now();
    if state.directory.is_none() {
        return tx.apply_index(change, None, now).await;
    }
    tx.insert_outbox(&NewOutboxRow {
        created_at: now,
        org_id: change.org().map(str::to_owned),
        kind: change.kind(),
        payload: serde_json::to_string(change)?,
        source_id: None,
    })
    .await?;
    Ok(())
}

/// The changes `rows` hold, up to the first this version cannot read (a newer node's): passing
/// over it would apply what comes after it out of order.
fn readable(state: &AppState, rows: &[OutboxRow]) -> Vec<(i64, IndexChange)> {
    let mut changes = Vec::new();
    for row in rows {
        let Ok(change) = serde_json::from_str(&row.payload) else {
            if state.directory_index.say_stopped(row.id, state.clock.now()) {
                tracing::warn!(
                    id = row.id,
                    kind = %row.kind,
                    "a row for the directory's index cannot be read by this version; it and \
                     those after it wait for one that can"
                );
            }
            break;
        };
        changes.push((row.id, change));
    }
    changes
}

/// Applies the region's waiting rows to the directory, in id order, and deletes them. Answers how
/// many. Nothing with one database. What the job runs, and the tests.
///
/// A copy of an account (`account_region`) is noted in `account_regions`, and the region is told
/// what has become of the account since it was copied: `user_deleted` if it is gone (so that a
/// region that copied it just before still empties its copy), else `user_changed`.
///
/// # Errors
///
/// Either database's; [`crate::jobs::LostJobLease`] when another node has the job (what was applied is applied
/// again by it, to the same end).
pub async fn drain_index(state: &AppState, lease: &JobLease) -> anyhow::Result<u64> {
    let Some(directory) = &state.directory else {
        return Ok(0);
    };
    let region = directory.region();
    let mut applied = 0;
    loop {
        // (Looked at first: an idle server opens no transaction in the directory.)
        let first = state.store.outbox_after(&KINDS, 0, 1).await?;
        // (Told before the applying, which may fail.)
        let oldest = first.first().map(|row| row.created_at);
        state.directory_index.waiting(oldest, state.clock.now());
        if first.is_empty() {
            break;
        }
        let mut tx = state.accounts.begin_accounts().await?;
        ensure!(
            tx.lock_region_cursor(region).await?,
            "the directory does not list this server's region `{region}`"
        );
        // Read under the lock: what another drain has applied and deleted is not applied again
        // after something newer.
        let rows = state.store.outbox_after(&KINDS, 0, OUTBOX_BATCH).await?;
        let changes = readable(state, &rows);
        if changes.is_empty() {
            break;
        }
        // The accounts are locked first, in id order (the lock order), and the events' lock is
        // taken last.
        let copied: BTreeSet<&str> = changes
            .iter()
            .filter_map(|(_, change)| match change {
                IndexChange::AccountRegion { user } => Some(user.as_str()),
                _ => None,
            })
            .collect();
        for user in &copied {
            tx.lock_user(user).await?;
        }
        let now = state.clock.now();
        for (_, change) in &changes {
            tx.apply_index(change, Some(region), now).await?;
        }
        let mut events = Vec::new();
        for user in copied {
            tx.add_account_region(user, region).await?;
            let there = tx
                .user_by_id(user)
                .await?
                .is_some_and(|account| account.deleted_at.is_none());
            let user = user.to_owned();
            events.push(if there {
                DirectoryEvent::UserChanged { user }
            } else {
                DirectoryEvent::UserDeleted { user }
            });
        }
        push_event(state, &mut *tx, Some(region), &events).await?;
        tx.commit().await?;

        let done: Vec<i64> = changes.iter().map(|(id, _)| *id).collect();
        let mut tx = state.store.begin().await?;
        lease.fence(tx.as_mut()).await?;
        tx.delete_outbox(&done).await?;
        tx.commit().await?;
        applied += done.len() as u64;
        let left = rows.get(done.len()).map(|row| row.created_at);
        state.directory_index.waiting(left, state.clock.now());
        if done.len() < rows.len() || i64::try_from(rows.len())? < OUTBOX_BATCH {
            break;
        }
    }
    Ok(applied)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// The stored format (the outbox's payloads).
    #[test]
    fn every_change_reads_and_writes_as_it_is_stored() {
        let stored = [
            json!({"kind": "member", "org": "o1", "user": "u1", "role": "owner"}),
            json!({"kind": "member", "org": "o1", "user": "u1", "role": "admin"}),
            json!({"kind": "member", "org": "o1", "user": "u1", "role": "member"}),
            json!({"kind": "member", "org": "o1", "user": "u1", "role": null}),
            json!({"kind": "org", "org": "o1", "name": "Robotics", "state": "creating"}),
            json!({"kind": "org", "org": "o1", "name": null, "state": "active"}),
            json!({"kind": "org", "org": "o1", "name": null, "state": "ownerless"}),
            json!({"kind": "org", "org": "o1", "name": null, "state": null}),
            json!({"kind": "account_region", "user": "u1"}),
        ];
        for row in stored {
            let change: IndexChange = serde_json::from_value(row.clone()).unwrap();
            assert_eq!(serde_json::to_value(&change).unwrap(), row);
            assert_eq!(row["kind"], change.kind());
        }
    }
}
