//! The outbox: what an extension is to be told is written to `event_outbox` in the transaction
//! of the change it is about ([`record`]), so that it exists exactly when the change does, and a
//! job delivers it afterwards ([`drain`]), on one node of the cluster at a time.
//!
//! Delivery is in id order and at least once: a row is deleted only after the extension has taken
//! it, so a crash in between repeats it with the same id. An extension that does not take one is
//! asked again at the next run, and the rows after it wait. A row this version cannot read
//! (written by a newer node) is kept and passed over.
//!
//! A row is never logged beyond its id and kind: its payload holds the request's address.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::directory::events::{DirectoryEvent, push_event_at};
use crate::ext::{self, Context, Delivery, Event, Extensions};
use crate::jobs::{JobLease, LostJobLease};
use crate::state::AppState;
use crate::store::{AccountTx, NewOutboxRow, OutboxRow, Tx};

/// The job that delivers.
pub const JOB: &str = "outbox.events";
/// How often it runs.
const EVERY: Duration = Duration::from_secs(1);
/// The longest payload of a row, in bytes of JSON text.
pub const OUTBOX_PAYLOAD_MAX: usize = 16_384;
/// How many rows are read, delivered and then deleted together.
pub const OUTBOX_BATCH: i64 = 200;
/// The most unreadable rows that are warned about by id ([`Status`]).
pub const WARNED_MAX: usize = 1024;
/// How often it is said again that the same row stops the delivery, in seconds.
const STOPPED_AGAIN: f64 = 60.0;
/// The `kind` of a row that holds an [`Event`].
const EVENT: &str = "event";

/// What this node remembers of its deliveries ([`AppState::outbox`]).
#[derive(Debug, Default)]
pub struct Status {
    /// The age in seconds (an `f64`'s bits) of the oldest waiting row.
    oldest: AtomicU64,
    /// The unreadable rows already warned about, at most [`WARNED_MAX`]. (A set, not the highest
    /// id: on PostgreSQL a lower id can be committed after a higher one.)
    warned: Mutex<HashSet<i64>>,
    /// Set once it has been said that more rows than that are unreadable; they are not named.
    full: AtomicBool,
    /// The row last said to stop the delivery, and when.
    stopped: Mutex<Option<(i64, f64)>>,
}

impl Status {
    /// How long the oldest row still waiting had waited when this node last looked; 0 when none
    /// waited, or when the job is another node's.
    pub fn oldest_seconds(&self) -> f64 {
        f64::from_bits(self.oldest.load(Ordering::Relaxed))
    }

    /// Notes the oldest waiting row by when it was written.
    pub(crate) fn waiting(&self, written: Option<f64>, now: f64) {
        let age = written.map_or(0.0, |written| (now - written).max(0.0));
        self.oldest.store(age.to_bits(), Ordering::Relaxed);
    }

    /// This node does not hold the job: what waits is another's to report.
    pub(crate) fn not_holding(&self) {
        self.waiting(None, 0.0);
    }

    /// Whether to say now that the row `id` stops the delivery: when it is not the row last said
    /// to, and every [`STOPPED_AGAIN`] seconds while it is.
    pub(crate) fn say_stopped(&self, id: i64, now: f64) -> bool {
        let mut stopped = self.stopped.lock().unwrap_or_else(PoisonError::into_inner);
        // (A clock set back says it again rather than falling silent.)
        let said = stopped
            .is_some_and(|(last, at)| last == id && (0.0..STOPPED_AGAIN).contains(&(now - at)));
        if !said {
            *stopped = Some((id, now));
        }
        !said
    }

    /// Warns that `row` cannot be read, once for each row.
    fn unreadable(&self, row: &OutboxRow) {
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        if warned.contains(&row.id) {
            return;
        }
        if warned.len() < WARNED_MAX {
            warned.insert(row.id);
            tracing::warn!(
                id = row.id,
                kind = %row.kind,
                "an outbox row cannot be read by this version; it is kept"
            );
        } else if !self.full.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                id = row.id,
                kind = %row.kind,
                "too many unreadable outbox rows to name each; they are kept, and no more are \
                 logged"
            );
        }
    }
}

/// The payload of an [`EVENT`] row, as it is written.
#[derive(Serialize)]
struct Written<'a> {
    ctx: &'a Context,
    event: &'a Event,
}

/// The same, as it is read back.
#[derive(Deserialize)]
struct Read {
    ctx: Context,
    event: Event,
}

/// Writes `event` to the outbox in `tx`, the transaction of the change it is about. Writes
/// nothing when the extension does not want events.
pub async fn record(
    tx: &mut dyn Tx,
    ext: &dyn Extensions,
    now: f64,
    ctx: &Context,
    event: &Event,
) -> anyhow::Result<()> {
    if !ext.wants_events() {
        return Ok(());
    }
    tx.insert_outbox(&row(now, ctx, event)?).await?;
    Ok(())
}

/// [`record`] for the event of an account (sign-in and out, password, providers, disabling), in
/// the transaction of the accounts. With one database that is the same `event_outbox`. A split
/// server's directory has none: there the event is a [`DirectoryEvent::Audit`] for this node's
/// region, whose tail writes it to that region's outbox ([`crate::directory::tail`]). That takes
/// the directory events' lock, so it is among the transaction's last writes.
pub async fn record_account(
    state: &AppState,
    tx: &mut dyn AccountTx,
    now: f64,
    ctx: &Context,
    event: &Event,
) -> anyhow::Result<()> {
    let region = state.directory.as_ref().map(|d| d.region());
    record_account_at(tx, state.ext.as_ref(), region, now, ctx, event).await
}

/// [`record_account`] for the operator's commands, which have no [`AppState`]. `region` is the
/// node's on a split server.
pub(crate) async fn record_account_at(
    tx: &mut dyn AccountTx,
    ext: &dyn Extensions,
    region: Option<&str>,
    now: f64,
    ctx: &Context,
    event: &Event,
) -> anyhow::Result<()> {
    if !ext.wants_events() {
        return Ok(());
    }
    let Some(region) = region else {
        tx.insert_outbox(&row(now, ctx, event)?).await?;
        return Ok(());
    };
    // (Refused here, not by the region that is to store it.)
    row(now, ctx, event)?;
    let audit = DirectoryEvent::Audit {
        ctx: ctx.clone(),
        event: event.clone(),
    };
    push_event_at(tx, now, Some(region), &[audit]).await
}

/// The outbox row of an audit event of the directory: `payload` is the directory row's, whose
/// `ctx` and `event` are copied as they are (a newer node's event is kept, and passed over by the
/// delivery), keyed by the directory event `id`. `None` when it holds no such two.
pub(crate) fn relayed_row(id: i64, now: f64, payload: &str) -> Option<NewOutboxRow> {
    let mut read: serde_json::Value = serde_json::from_str(payload).ok()?;
    let ctx = read.get_mut("ctx")?.take();
    let event = read.get_mut("event")?.take();
    if !ctx.is_object() || !event.is_object() {
        return None;
    }
    let org_id = event.get("org").and_then(|o| o.as_str()).map(str::to_owned);
    Some(NewOutboxRow {
        created_at: now,
        org_id,
        kind: EVENT,
        payload: serde_json::json!({"ctx": ctx, "event": event}).to_string(),
        source_id: Some(id),
    })
}

/// [`record`] for each of `events` in turn, with the extension and clock of `state`: what a
/// request records in its own transaction.
pub(crate) async fn record_all(
    tx: &mut dyn Tx,
    state: &AppState,
    ctx: &Context,
    events: &[Event],
) -> anyhow::Result<()> {
    for event in events {
        record(tx, state.ext.as_ref(), state.clock.now(), ctx, event).await?;
    }
    Ok(())
}

/// The row that holds `event`, for a write that is not the caller's own transaction (a restore's
/// goes to the journal with its record). Errs for a payload over [`OUTBOX_PAYLOAD_MAX`].
pub(crate) fn row(now: f64, ctx: &Context, event: &Event) -> anyhow::Result<NewOutboxRow> {
    let payload = serde_json::to_string(&Written { ctx, event })?;
    anyhow::ensure!(
        payload.len() <= OUTBOX_PAYLOAD_MAX,
        "an event of {} bytes is too long for the outbox",
        payload.len()
    );
    Ok(NewOutboxRow {
        created_at: now,
        org_id: event.org().map(str::to_owned),
        kind: EVENT,
        payload,
        source_id: None,
    })
}

/// [`record`] in a transaction of its own, for an event with no change behind it. Call before
/// answering.
pub async fn record_alone(state: &AppState, ctx: &Context, event: &Event) -> anyhow::Result<()> {
    if !state.ext.wants_events() {
        return Ok(());
    }
    let mut tx = state.store.begin().await?;
    record(
        tx.as_mut(),
        state.ext.as_ref(),
        state.clock.now(),
        ctx,
        event,
    )
    .await?;
    tx.commit().await
}

/// What a row delivers; `None` when this version cannot read it.
fn delivery(row: &OutboxRow) -> Option<Delivery> {
    let Read { ctx, event } = serde_json::from_str(&row.payload).ok()?;
    Some(Delivery {
        id: row.id,
        created_at: row.created_at,
        source_id: row.source_id,
        ctx,
        event,
    })
}

/// Whether this version can deliver `row` (for tests that wait for a drained outbox).
#[doc(hidden)]
pub fn readable(row: &OutboxRow) -> bool {
    delivery(row).is_some()
}

/// Delivers what is waiting, once: each row in id order until the extension does not take one,
/// deleting what it took. Answers how many it took. What the job runs, and the tests.
pub async fn drain(state: &AppState, lease: &JobLease) -> anyhow::Result<u64> {
    let mut taken = 0;
    let mut after = 0;
    // The oldest row this run leaves behind: when it was written.
    let mut left = None;
    loop {
        let rows = state
            .store
            .outbox_after(&[EVENT], after, OUTBOX_BATCH)
            .await?;
        // Told before the delivering, which may be slow or fail.
        let oldest = left.or_else(|| rows.first().map(|row| row.created_at));
        state.outbox.waiting(oldest, state.clock.now());
        let mut done = Vec::new();
        let mut refused = false;
        for row in &rows {
            after = row.id;
            let Some(delivery) = delivery(row) else {
                state.outbox.unreadable(row);
                left.get_or_insert(row.created_at);
                continue;
            };
            let Err(why) = ext::deliver(&state.ext, delivery).await else {
                done.push(row.id);
                continue;
            };
            if state.outbox.say_stopped(row.id, state.clock.now()) {
                if let Some(why) = why {
                    why.log("on_event", "");
                }
                tracing::warn!(
                    id = row.id,
                    kind = %row.kind,
                    "the extension did not take an outbox row; it is tried again"
                );
            }
            left.get_or_insert(row.created_at);
            refused = true;
            break;
        }
        if !done.is_empty() {
            state.room_hooks.outbox_before_delete.pass().await;
            let mut tx = state.store.begin().await?;
            if let Err(e) = lease.fence(tx.as_mut()).await {
                if e.is::<LostJobLease>() {
                    state.outbox.not_holding();
                }
                return Err(e);
            }
            tx.delete_outbox(&done).await?;
            tx.commit().await?;
            taken += done.len() as u64;
        }
        if refused || i64::try_from(rows.len())? < OUTBOX_BATCH {
            break;
        }
    }
    state.outbox.waiting(left, state.clock.now());
    Ok(taken)
}

/// Registers the job on this node, when the extension wants events.
pub(crate) fn start(state: &AppState) {
    if !state.ext.wants_events() {
        return;
    }
    state.jobs().run_once_or_else(
        JOB,
        EVERY,
        |state, lease| async move {
            let _running = state.room_hooks.outbox_hold.read().await;
            drain(&state, &lease).await?;
            Ok(())
        },
        |state| state.outbox.not_holding(),
    );
}
