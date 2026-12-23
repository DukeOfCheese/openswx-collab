//! A region's reading of the directory's events: the job `directory.tail` applies what has
//! happened to accounts to this region's connections, copies and memberships, and
//! `directory.prune` removes what every region has read.
//!
//! **Each batch, in order.** The events after the region's `directory_cursor` are applied to the
//! session caches and connections of the region's nodes ([`crate::everywhere`]); then one
//! transaction of the region, fenced by the job's lease, moves the cursor and writes what the
//! events say; then the directory is told how far the region has read (`region_cursors`).
//!
//! **A stop in between.** Before the region's commit everything is done again, and closing a
//! connection twice does no harm: the events name the sessions that ended (never "every session of
//! this account", which would end one started since) and accounts that are gone or disabled. The
//! rows are written with the cursor, so once. After that commit only the directory's note of the
//! region's place is behind, which the next run puts right. The closing is published before the
//! cursor commits: the other order could lose it.
//!
//! The job holds no lock of the directory, and reads what it needs there before its transaction
//! begins. Its transaction locks the accounts it writes, then their organisations, each in id
//! order ([`crate::store`]).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use anyhow::Context as _;

use crate::directory::events::DirectoryEvent;
use crate::directory::index::{IndexChange, OrgState, index};
use crate::ext::{Context, Event, notify_member_removed};
use crate::jobs::JobLease;
use crate::outbox;
use crate::room::close::SIGN_IN;
use crate::routes::lifecycle::{DELETED_NAME, freed_address};
use crate::security::OrgRole;
use crate::state::AppState;
use crate::store::{DirectoryEventRow, Id, NewOutboxRow, Tx, User};

/// The job that reads the events.
pub const JOB: &str = "directory.tail";
/// How often it runs.
pub(crate) const EVERY: Duration = Duration::from_secs(1);
/// The job that removes them.
pub const PRUNE_JOB: &str = "directory.prune";
/// How often it runs.
pub(crate) const PRUNE_EVERY: Duration = Duration::from_secs(3600);
/// How many events are read, and applied in one transaction.
pub const TAIL_BATCH: i64 = 500;
/// How old an event that every region has read is when it is removed, in seconds.
pub const PRUNE_AFTER: f64 = 7.0 * 86400.0;
/// How many are removed in one transaction.
const PRUNE_BATCH: i64 = 1000;

/// The reason connections of an ended session or a deleted account close with (code 4401).
pub(crate) const SIGN_IN_AGAIN: &str = "sign in again";
/// The same for a disabled account.
pub(crate) const DISABLED_REASON: &str = "this account is disabled";

/// What this node remembers of its reading ([`AppState::directory_tail`]).
#[derive(Debug, Default)]
pub struct Status {
    /// The event this version cannot read that was last said to stop it.
    stopped: outbox::Status,
    /// The place last written to `region_cursors`.
    told: AtomicI64,
}

/// One event of this region, with what had to be read of the directory for it.
enum Step {
    Sessions {
        tokens: Vec<String>,
        code: u16,
        reason: String,
    },
    /// The account as it is now.
    Changed(Box<User>),
    Deleted(Id),
    Audit(Box<NewOutboxRow>),
    /// Nothing left to do: an account changed and then was deleted.
    Nothing,
}

/// Applies the directory's events this region has not had, in order. Answers how many were for
/// it. Nothing with one database. What the job runs, and the tests.
///
/// An event this version cannot read (a newer node's) stops it there, with an error in the log:
/// passing over it could keep a session alive.
///
/// # Errors
///
/// Either database's; [`crate::jobs::LostJobLease`] when another node has the job.
pub async fn tail(state: &AppState, lease: &JobLease) -> anyhow::Result<u64> {
    let Some(directory) = &state.directory else {
        return Ok(0);
    };
    let region = directory.region();
    let mut applied = 0;
    loop {
        let from = state
            .store
            .directory_cursor(region)
            .await?
            .with_context(|| format!("this database has no cursor for the region `{region}`"))?;
        let rows = state
            .accounts
            .directory_events_after(from, TAIL_BATCH)
            .await?;
        let mut to = from;
        let mut steps = Vec::new();
        let mut stopped = false;
        for row in &rows {
            if row.region.as_deref().is_none_or(|r| r == region) {
                let Some(step) = step(state, row).await? else {
                    stop_at(state, row);
                    stopped = true;
                    break;
                };
                steps.push(step);
            }
            to = row.id;
        }
        if to > from {
            for step in &steps {
                close(state, step).await;
            }
            state.room_hooks.tail_before_commit.pass().await;
            let count = steps.len() as u64;
            let Some(removed) = apply(state, lease, region, from, to, steps).await? else {
                // (Another run has been here: it goes on from where that one got.)
                return Ok(applied);
            };
            applied += count;
            state.room_hooks.tail_before_cursor.pass().await;
            tell(state, region, to).await?;
            for (org, user) in removed {
                let ctx = Context::default().with_actor(&user);
                notify_member_removed(&state.ext, &ctx, &org, &user).await;
            }
        } else {
            // (A run that stopped before it could say so.)
            tell(state, region, to).await?;
        }
        if stopped || i64::try_from(rows.len())? < TAIL_BATCH {
            return Ok(applied);
        }
    }
}

/// What `row` asks for; `None` when this version cannot read it.
async fn step(state: &AppState, row: &DirectoryEventRow) -> anyhow::Result<Option<Step>> {
    if row.kind == "audit" {
        let relayed = outbox::relayed_row(row.id, row.created_at, &row.payload);
        return Ok(relayed.map(|row| Step::Audit(Box::new(row))));
    }
    Ok(Some(match serde_json::from_str(&row.payload) {
        Ok(DirectoryEvent::SessionsEnded {
            tokens,
            code,
            reason,
        }) => Step::Sessions {
            tokens,
            code,
            reason,
        },
        Ok(DirectoryEvent::UserChanged { user }) => {
            match state.accounts.user_by_id(&user).await? {
                // (A deleted one has its own event.)
                Some(account) if account.deleted_at.is_none() => Step::Changed(Box::new(account)),
                _ => Step::Nothing,
            }
        }
        Ok(DirectoryEvent::UserDeleted { user }) => Step::Deleted(user),
        Ok(DirectoryEvent::Audit { .. }) | Err(_) => return Ok(None),
    }))
}

fn stop_at(state: &AppState, row: &DirectoryEventRow) {
    let status = &state.directory_tail.stopped;
    if status.say_stopped(row.id, state.clock.now()) {
        tracing::error!(
            id = row.id,
            kind = %row.kind,
            "a directory event cannot be read by this version; it and those after it wait for \
             one that can"
        );
    }
}

/// What `step` does to the caches and connections of the region's nodes.
async fn close(state: &AppState, step: &Step) {
    let everywhere = state.everywhere();
    match step {
        Step::Sessions {
            tokens,
            code,
            reason,
        } => {
            for token in tokens {
                everywhere.forget_token(token).await;
                everywhere.drop_session_with(token, *code, reason).await;
            }
        }
        Step::Changed(account) => {
            everywhere.forget_user(&account.id).await;
            if account.disabled {
                everywhere
                    .drop_account_with(&account.id, SIGN_IN, DISABLED_REASON)
                    .await;
            }
        }
        Step::Deleted(user) => {
            everywhere.forget_user(user).await;
            everywhere
                .drop_account_with(user, SIGN_IN, SIGN_IN_AGAIN)
                .await;
        }
        Step::Audit(_) | Step::Nothing => {}
    }
}

/// The region's transaction: the cursor from `from` to `to`, and what `steps` say. Answers the
/// memberships it removed, `(organisation, account)`; `None` when the cursor was not at `from`.
async fn apply(
    state: &AppState,
    lease: &JobLease,
    region: &str,
    from: i64,
    to: i64,
    steps: Vec<Step>,
) -> anyhow::Result<Option<Vec<(Id, Id)>>> {
    let mut tx = state.store.begin().await?;
    lease.fence(tx.as_mut()).await?;
    if !tx.move_directory_cursor(region, from, to).await? {
        tx.rollback().await?;
        return Ok(None);
    }
    // The accounts first, then their organisations, each in id order.
    let mut people = BTreeSet::new();
    for step in &steps {
        match step {
            Step::Changed(account) => people.insert(account.id.as_str()),
            Step::Deleted(user) => people.insert(user.as_str()),
            Step::Sessions { .. } | Step::Audit(_) | Step::Nothing => false,
        };
    }
    for user in &people {
        tx.lock_person(user).await?;
    }
    let mut orgs = BTreeSet::new();
    for step in &steps {
        if let Step::Deleted(user) = step {
            orgs.extend(tx.user_org_ids(user).await?);
        }
    }
    for org in &orgs {
        tx.lock_org(org).await?;
    }
    let mut removed = Vec::new();
    for step in &steps {
        match step {
            Step::Sessions { .. } | Step::Nothing => {}
            Step::Changed(account) => {
                tx.free_address_of_other_copies(&account.id, &account.email)
                    .await?;
                tx.update_user_copy(account).await?;
            }
            Step::Deleted(user) => {
                for org in empty(state, tx.as_mut(), user).await? {
                    removed.push((org, user.clone()));
                }
            }
            Step::Audit(row) => {
                if state.ext.wants_events() {
                    tx.insert_outbox(row).await?;
                }
            }
        }
    }
    tx.commit().await?;
    Ok(Some(removed))
}

/// Empties the region's copy of the deleted account `user`, removes its memberships and sees to
/// the organisations it was the last owner of. Answers the organisations it was in.
async fn empty(state: &AppState, tx: &mut dyn Tx, user: &str) -> anyhow::Result<Vec<Id>> {
    let now = state.clock.now();
    let mut owned = BTreeSet::new();
    for org in tx.user_org_ids(user).await? {
        let owner = tx.org_member(&org, user).await?;
        if owner.is_some_and(|m| m.role == OrgRole::Owner.as_str()) {
            owned.insert(org);
        }
    }
    tx.empty_user_copy(user, &freed_address(user), DELETED_NAME, now)
        .await?;
    let orgs = tx.remove_memberships(user).await?;
    for org in &orgs {
        let left = IndexChange::Member {
            org: org.clone(),
            user: user.to_owned(),
            role: None,
        };
        index(state, tx, &left).await?;
        let event = Event::MemberRemoved {
            org: org.clone(),
            user: user.to_owned(),
            by: user.to_owned(),
        };
        let ctx = Context::default().with_actor(user);
        outbox::record(tx, state.ext.as_ref(), now, &ctx, &event).await?;
        if !owned.contains(org) || tx.org_owner_count(org).await? > 0 {
            continue;
        }
        let (change, event) = if let Some(next) = tx.next_owner(org).await? {
            tx.set_org_member_role(org, &next, OrgRole::Owner.as_str())
                .await?;
            let change = IndexChange::Member {
                org: org.clone(),
                user: next.clone(),
                role: Some(OrgRole::Owner),
            };
            let event = Event::OwnerPromoted {
                org: org.clone(),
                user: next,
            };
            (change, event)
        } else {
            let change = IndexChange::Org {
                org: org.clone(),
                name: None,
                state: Some(OrgState::Ownerless),
            };
            (change, Event::OrgOwnerless { org: org.clone() })
        };
        index(state, tx, &change).await?;
        outbox::record(tx, state.ext.as_ref(), now, &Context::default(), &event).await?;
    }
    Ok(orgs)
}

/// Writes to the directory that the region has read up to `id`, if this node has not said so.
async fn tell(state: &AppState, region: &str, id: i64) -> anyhow::Result<()> {
    if state.directory_tail.told.load(Ordering::Relaxed) == id {
        return Ok(());
    }
    let mut tx = state.accounts.begin_accounts().await?;
    tx.set_region_cursor(region, id, state.clock.now()).await?;
    tx.commit().await?;
    state.directory_tail.told.store(id, Ordering::Relaxed);
    Ok(())
}

/// Removes the events older than [`PRUNE_AFTER`] that every region of the directory has read.
/// Answers how many. Nothing with one database.
///
/// Its writes are the directory's, which a region's job lease cannot fence: two runs at once
/// remove what one would.
///
/// # Errors
///
/// The directory's.
pub async fn prune(state: &AppState, _lease: &JobLease) -> anyhow::Result<u64> {
    if state.directory.is_none() {
        return Ok(0);
    }
    let before = state.clock.now() - PRUNE_AFTER;
    let mut removed = 0;
    loop {
        let mut tx = state.accounts.begin_accounts().await?;
        let count = tx.prune_directory_events(before, PRUNE_BATCH).await?;
        tx.commit().await?;
        removed += count;
        if count < u64::try_from(PRUNE_BATCH)? {
            return Ok(removed);
        }
    }
}
