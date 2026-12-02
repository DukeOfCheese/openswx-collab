//! The client engine: the state a client keeps to edit while the server has not answered yet.
//!
//! Sans-I/O: it never reads a clock, a socket or a random number; the caller passes in ids and
//! messages. The engine keeps
//!
//! - `confirmed`: the document as of the last server message it processed, and that message's seq;
//! - `pending`: its own changes the server has not answered yet, in the order it sent them;
//! - `live`: what the user sees, `confirmed` with the pending changes applied in order.
//!
//! A new change `depends` on every pending change whose writes or removals overlap (equal, contain
//! or lie inside) what the new change writes, removes or reads; a pending change's reads are not
//! counted.
//!
//! Every pending change keeps the inverse it got when it was last applied to `live`, so that a
//! refused change can be taken out of `live` without starting again from `confirmed`. A pending
//! change that no longer applies (something it built on was changed by someone else, or by one of
//! the client's own changes that was refused) stays queued without effect: the server judges it
//! against the same history and will refuse it.
//!
//! One kind of pending change is known to be refused before the answer comes: one writing in an
//! atomic path (`Rules::openswx().atomic`, a component's `ref`) that someone else's change has
//! since written at, under or above. Merged field by field over that change, it would show a value
//! nobody chose (one re-pin's document with the other's seq), so it is rolled back at once with
//! what depends on it, as if refused `stale` (`Event::Refused`); if it went out, it is kept as
//! dropped until the server's `stale`, which then adds nothing. A welcome carrying the whole
//! document does the same for a pending change writing in an atomic path whose value there is
//! neither the confirmed one nor one the client's own pending changes gave it.
//!
//! The engine also keeps the client's undo history: its own changes, accepted or pending, newest
//! last, each with the inverse it got when it was made. Undoing a change sends that inverse as a new
//! change with `undo_of` set; the undo can itself be undone, which is redo. A change made after an
//! undo ends the redo side. A change the server refused, and what was rolled back with it and will
//! get no answer, leaves the history (one rolled back while its answer is still to come stays until
//! that answer, below).
//!
//! Server frames go in through `receive` (in `receive.rs`), which says what to apply to the open
//! document, what to send and what to show.
//!
//! At most `MAX_IN_FLIGHT` changes are in flight (sent and not answered yet, dropped ones
//! included), and changes go out in the order they were made: a change made while others wait
//! waits too, and goes out in some later `Outcome::send` as answers free room. Nothing counts as
//! sent before a welcome on the current connection (none after `disconnected`, a load or a
//! desync), nor while the last welcome said `read_only`; the welcome's resends send the first ones.
//! The one exception is an upgrade (`upgrade`, a change carrying `format_version`): it goes out on a
//! read-only connection whose welcome said `upgradable`, and its acceptance ends read-only.
//!
//! A server frame the engine cannot follow (operations that do not apply to `confirmed`, or a seq
//! that skips one) gives `Event::Desync`: the engine keeps its pending changes, forgets where it
//! was (`hello_last_seq` is `None`, so the next `hello` asks for the whole document), and ignores
//! the server's changes and answers until the next welcome, which rebases the pending changes on
//! the document it carries.
//!
//! The state saves to bytes and loads again (`save`, `load`, `load_with_tail`, in `state.rs`), with
//! one record per local change (`LocalChange::record`) to append between snapshots.
//!
//! A change rolled back here while its answer is still to come (dropped) keeps its place in the
//! undo history until that answer: a refusal takes it out, an acceptance keeps it as for any
//! accepted change. Meanwhile `undo` and `redo` pass over it.
//!
//! What the app must expect (the contract the convergence tests hold it to):
//!
//! - **A restart from a snapshot older than answers received** brings back as pending the
//!   changes those answers settled, and resends them at the next welcome. An accepted one is
//!   settled again, idempotently (`accepted` with its old seq, or its event in the catch-up). A
//!   refused one is judged again: it may now be accepted although the user was told it was rolled
//!   back, or be refused for what it did itself (an insert `id_taken` when a change remade from it
//!   was taken, an undo `invalid` when another undo of the same change was taken), and changes
//!   made on top of it may be `invalid`. So the app must write a snapshot after every rollback,
//!   before it tells the user; acceptances alone need no snapshot.
//! - **A change whose answer was lost with a connection**, when the next welcome carries the
//!   whole document, is applied again on that document until its resend is answered: if the
//!   server took it, the document may already hold it (it then does not apply) or hold what
//!   others did to it since (an item it inserted and someone removed shows again meanwhile).
//!   Changes made on that may be `invalid`. A catch-up welcome has no such window: the change's
//!   own event settles it.
//! - **A change rolled back with a `too_old` one** that went out is dropped, not refused: the
//!   server judges it on its own and may still take it. Taken live or in a catch-up, it comes back
//!   as an `Accepted` event; taken before a welcome that carries the whole document, it is simply
//!   in that document, with no `Accepted` event. Changes made meanwhile, on the rolled-back
//!   `live`, may then be `invalid` (they touch something that change removed).

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use crate::wire::{MAX_NODES, MAX_OPS, encode_client, scan};
use crate::{
    Change, ClientId, ClientMsg, Op, OpError, Path, Plain, Rules, Seq, Value, ValueError, Write,
    apply, diff, removed, without_protected_paths, writes,
};

mod receive;
mod state;
#[cfg(test)]
mod tests;

pub use receive::{Event, Outcome, RolledBack};
pub use state::{PendingRecord, RecordKind, StateError, save_change};

/// How many changes may be in flight at once: the protocol's "at most about 1,000".
const MAX_IN_FLIGHT: usize = 1000;

/// How many changes the undo history (and the redo side) keeps.
const HISTORY_CAP: usize = 100;

/// The largest `change` frame the engine makes, in bytes: the protocol's default
/// `max_change_bytes` (8 MiB), the largest change a server takes unless its operator raised it.
pub const MAX_CHANGE_BYTES: usize = 8 * 1024 * 1024;

/// A change the user can undo (or, on the redo side, an undo they can take back).
#[derive(Clone, Debug)]
struct Entry {
    change_id: Arc<str>,
    /// The operations that take the change back out of the document, as of when it was made.
    inverse: Vec<Op>,
}

/// A change made on the client, ready to send.
#[derive(Clone, Debug, PartialEq)]
pub struct LocalChange {
    pub change: Change,
    /// `change` as the `change` message to send now; `None` when it has to wait (no welcome on
    /// this connection yet, the connection dropped, the document is read-only, or earlier changes
    /// are waiting for room in flight): it goes out later in an `Outcome::send`.
    pub frame: Option<ClientMsg>,
    /// What to append to the file of records, durably, before `frame` goes out: `load_with_tail`
    /// rebuilds the change from it (see `save_change`).
    pub record: Vec<u8>,
}

/// Which side of the history an undo or redo takes from.
#[derive(Clone, Copy, Debug)]
enum Side {
    Undo,
    Redo,
}

/// One of the client's own changes that the server has not answered yet.
#[derive(Clone, Debug)]
struct Pending {
    change: Change,
    /// Whether it was made without a connection.
    offline: bool,
    /// When it was made, in milliseconds, by the caller's clock.
    at_ms: i64,
    /// What the change wrote or removed, for working out which later changes build on it.
    wrote: BTreeSet<Path>,
    /// The operations that take it back out of `live`; `None` if it did not apply last time.
    inverse: Option<Vec<Op>>,
    /// Whether it went out on the current connection. The sent changes are the first ones.
    sent: bool,
}

/// One client's view of one document.
#[derive(Debug)]
pub struct Engine {
    id: ClientId,
    confirmed: Value,
    seq: Seq,
    live: Value,
    pending: VecDeque<Pending>,
    /// Changes rolled back with a refused one whose answers are still to come, with their
    /// operations: the server refuses one that depended on the refused change, but may take one
    /// rolled back with a `too_old` change.
    dropped: HashMap<Arc<str>, Vec<Op>>,
    /// Whether `seq` is the server's, to catch up from: a welcome was processed and no desync
    /// happened since.
    welcomed: bool,
    /// Whether the current connection has been welcomed: changes go out only then. Not saved; a
    /// load, `disconnected` and a desync clear it.
    online: bool,
    /// Whether the last welcome said `read_only`: nothing is sent meanwhile (but an upgrade).
    read_only: bool,
    /// Whether the last welcome said `upgradable`: an upgrade may be made and sent. Not saved.
    upgradable: bool,
    /// A server frame could not be followed: the server's changes and answers are ignored until
    /// the next welcome.
    desynced: bool,
    /// The changes `undo` can take back, newest last.
    undo: Vec<Entry>,
    /// The undos `redo` can take back, newest last.
    redo: Vec<Entry>,
    /// For each undo or redo the server has not answered yet: the entry it took and the side it
    /// took it from. Kept here, not on the stacks, because a new change can clear the redo side
    /// while the undo is in flight. When the undo is refused, the entry goes back.
    taken: Vec<(Arc<str>, Side, Entry)>,
    /// The `change_id` of the newest local change made, even once accepted or refused: what a
    /// saved snapshot covers, so that `load_with_tail` skips the records up to it.
    last_made: Option<Arc<str>>,
}

impl Engine {
    /// An engine on `doc` as of `seq`. `client_id` is `<user id>.<client id>`, as the welcome's
    /// `you.client_id`.
    pub fn new(client_id: &str, doc: Value, seq: Seq) -> Engine {
        Engine {
            id: Arc::from(client_id),
            confirmed: doc.clone(),
            seq,
            live: doc,
            pending: VecDeque::new(),
            dropped: HashMap::new(),
            welcomed: false,
            online: false,
            read_only: false,
            upgradable: false,
            desynced: false,
            undo: Vec::new(),
            redo: Vec::new(),
            taken: Vec::new(),
            last_made: None,
        }
    }

    /// This client's id, `<user id>.<client id>`.
    pub fn client_id(&self) -> &str {
        &self.id
    }

    /// The document as of the last server message processed.
    pub fn confirmed(&self) -> &Value {
        &self.confirmed
    }

    /// What the user sees: `confirmed` with the pending changes applied.
    pub fn live(&self) -> &Value {
        &self.live
    }

    /// The seq of the last server message processed.
    pub fn seq(&self) -> Seq {
        self.seq
    }

    /// Whether the last welcome said the client may only look (until its own upgrade, if it makes
    /// one, is accepted).
    pub fn read_only(&self) -> bool {
        self.read_only
    }

    /// Whether `upgrade` may be called now: the last welcome said `upgradable` (so it also said
    /// `read_only`), the connection is up and nothing of this client waits for an answer.
    pub fn can_upgrade(&self) -> bool {
        self.online && !self.desynced && self.read_only && self.upgradable && !self.has_pending()
    }

    /// How many of the client's own changes wait for the server's answer.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Whether any change of this client still waits for its answer: a pending one, or one dropped
    /// with a refused change it depended on (the server refuses it too, and that answer may still be
    /// on its way).
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty() || !self.dropped.is_empty()
    }

    /// For tests only: makes an edit the user did on `live` from its operations, applies it locally
    /// at once and returns the change to send. `reads` are the paths the edit relies on without
    /// writing them. `change_id` and `command` (the label shown in history) come from the caller.
    /// An app uses `local_change`, which also gives the record to keep and the frame to send.
    #[doc(hidden)]
    pub fn edit(
        &mut self,
        ops: Vec<Op>,
        reads: BTreeSet<Path>,
        change_id: &str,
        command: &str,
    ) -> Change {
        let Ok((change, inverse)) =
            self.record(ops, reads, change_id, command, None, None, false, 0)
        else {
            panic!("an edit is made against the live document, and is small enough");
        };
        self.remember(&change, inverse);
        change
    }

    /// Makes the change that turns `live` into `after`, the document as the user left it. `None`
    /// when nothing differs. Otherwise the change is applied and queued, and returned with the
    /// message to send. `offline` says the client has no connection; `at_ms` is the time, by the
    /// caller's clock.
    ///
    /// A change has at most `MAX_OPS` operations (the protocol's 10,000). When the difference
    /// needs more, the change sets each top-level key it touches to its new value whole (or unsets
    /// it), which sends more data but fewer operations; when even that is too many, it is
    /// `ValueError::TooManyOps` and nothing is recorded. A change whose `change` frame would be over
    /// `MAX_CHANGE_BYTES` or hold more than the wire's `MAX_NODES` values is
    /// `ValueError::ChangeTooLarge`, and nothing is recorded either.
    pub fn local_change(
        &mut self,
        after: &Plain,
        reads: BTreeSet<Path>,
        change_id: &str,
        command: &str,
        offline: bool,
        at_ms: i64,
    ) -> Result<Option<LocalChange>, ValueError> {
        let mut ops = diff(&self.live, after)?;
        if ops.is_empty() {
            return Ok(None);
        }
        if ops.len() > MAX_OPS {
            ops = whole_keys(&ops, after)?;
            if ops.len() > MAX_OPS {
                return Err(ValueError::TooManyOps);
            }
        }
        let made = self.record(ops, reads, change_id, command, None, None, offline, at_ms);
        let (change, inverse) = match made {
            Ok(made) => made,
            Err(Unmade::TooLarge(e)) => return Err(e),
            Err(Unmade::Apply(e)) => {
                panic!("a difference applies to the document it was made against: {e}")
            }
        };
        self.remember(&change, inverse.clone());
        let at = PendingRecord::new(RecordKind::Edit, &change, offline, at_ms, inverse);
        Ok(Some(self.local(change, at)))
    }

    /// Undoes the newest change nobody has undone yet: returns the operations to apply to the open
    /// document and the change to send (`undo_of` the undone change, its kept inverse as the
    /// operations). `None` when there is nothing to undo. A change whose inverse no longer applies
    /// (something it touched was changed since) is skipped and leaves the history; when none
    /// applies, nothing changes. An undo whose frame would be too large (as for `local_change`) is
    /// `ValueError::ChangeTooLarge`, and nothing changes either.
    pub fn undo(
        &mut self,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> Result<Option<(Vec<Op>, LocalChange)>, ValueError> {
        let Some((entry, ops, change, inverse)) =
            self.take_back(Side::Undo, "undo", change_id, offline, at_ms)?
        else {
            return Ok(None);
        };
        self.taken
            .push((change.change_id.clone(), Side::Undo, entry));
        self.redo.push(Entry {
            change_id: change.change_id.clone(),
            inverse: inverse.clone(),
        });
        cap(&mut self.redo);
        let at = PendingRecord::new(RecordKind::Undo, &change, offline, at_ms, inverse);
        Ok(Some((ops, self.local(change, at))))
    }

    /// Takes back the newest undo, as an undo of that undo. Same shape as `undo`. A change made
    /// since the undo ends the redo side, so this is `None` then.
    pub fn redo(
        &mut self,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> Result<Option<(Vec<Op>, LocalChange)>, ValueError> {
        let Some((entry, ops, change, inverse)) =
            self.take_back(Side::Redo, "redo", change_id, offline, at_ms)?
        else {
            return Ok(None);
        };
        self.taken
            .push((change.change_id.clone(), Side::Redo, entry));
        self.undo.push(Entry {
            change_id: change.change_id.clone(),
            inverse: inverse.clone(),
        });
        cap(&mut self.undo);
        let at = PendingRecord::new(RecordKind::Redo, &change, offline, at_ms, inverse);
        Ok(Some((ops, self.local(change, at))))
    }

    /// Moves the document to a newer format: `doc` is `live` as the app migrated it, whose top-level
    /// `version` is `format_version` (the app's own, as its `hello` said). Allowed only while
    /// `can_upgrade`: the welcome said `upgradable` and nothing waits for an answer. Returns the
    /// change (the whole difference, as for `local_change`, carrying `format_version`), applied to
    /// `live` and sent at once although the document is read-only. Its acceptance ends read-only;
    /// a refusal (`stale` when anything changed since, say) rolls it back and leaves the document
    /// read-only, and the app may make it again, on the document as it now is, while the welcome's
    /// `upgradable` offer stands (a welcome that does not say it withdraws the offer). The
    /// upgrade cannot be undone, and it clears the undo history: what came before was made in the
    /// old format.
    pub fn upgrade(
        &mut self,
        doc: Value,
        format_version: i64,
        change_id: &str,
        command: &str,
    ) -> Result<LocalChange, UpgradeError> {
        if !self.can_upgrade() {
            return Err(if self.has_pending() {
                UpgradeError::Pending
            } else {
                UpgradeError::NotUpgradable
            });
        }
        if !(1..=crate::wire::MAX_FORMAT_VERSION).contains(&format_version)
            || doc.at(&["version"]) != Some(&Value::Int(format_version))
            || matches!(self.live.at(&["version"]), Some(Value::Int(now)) if *now >= format_version)
        {
            return Err(UpgradeError::Version);
        }
        let after = doc.to_plain();
        let mut ops = diff(&self.live, &after)?;
        if ops.is_empty() {
            return Err(UpgradeError::Version);
        }
        if ops.len() > MAX_OPS {
            ops = whole_keys(&ops, &after)?;
            if ops.len() > MAX_OPS {
                return Err(ValueError::TooManyOps.into());
            }
        }
        let made = self.record(
            ops,
            BTreeSet::new(),
            change_id,
            command,
            None,
            Some(format_version),
            false,
            0,
        );
        let (change, inverse) = match made {
            Ok(made) => made,
            Err(Unmade::TooLarge(e)) => return Err(e.into()),
            Err(Unmade::Apply(e)) => {
                panic!("a difference applies to the document it was made against: {e}")
            }
        };
        // What came before was made in the old format: none of it is undone on the new one.
        self.undo.clear();
        self.redo.clear();
        let at = PendingRecord::new(RecordKind::Upgrade, &change, false, 0, inverse);
        Ok(self.local(change, at))
    }

    /// Whether `change` may go out now: the connection is welcomed and not read-only, or the
    /// change is an upgrade and the welcome said `upgradable`.
    fn may_send(&self, change: &Change) -> bool {
        self.online && (!self.read_only || (self.upgradable && change.format_version.is_some()))
    }

    /// Whether `undo` would make a change now: an entry waits in the history whose inverse still
    /// applies to `live` (entries waiting for an answer are not counted, as `undo` passes over them
    /// too).
    pub fn can_undo(&self) -> bool {
        self.can_take_back(&self.undo)
    }

    /// Whether `redo` would make a change now; see `can_undo`.
    pub fn can_redo(&self) -> bool {
        self.can_take_back(&self.redo)
    }

    fn can_take_back(&self, stack: &[Entry]) -> bool {
        stack.iter().any(|e| {
            !self.dropped.contains_key(&e.change_id)
                && apply(&self.live, &e.inverse, &Rules::default(), None).is_ok()
        })
    }

    /// The connection dropped: nothing counts as sent from now until the next welcome, so a change
    /// made meanwhile comes back with `frame: None` and goes out with that welcome's resends. The
    /// seq reached is kept, so the next `hello` still catches up from it.
    pub fn disconnected(&mut self) {
        self.online = false;
    }

    /// Gives up every pending change at once: rolls them all back out of `live`, newest first, and
    /// takes them out of the undo history as a refusal would. Returns `live` as it was before and
    /// what was rolled back, oldest first (the app keeps a copy if the user may want the work
    /// back); `None` when nothing is pending. For a read-only document, or a change that never
    /// gets an answer. A change that went out and has no answer yet is dropped, as one rolled back
    /// with a `too_old` change is: its answer, if one comes, settles it then (the server may still
    /// take it, and it then comes in as an `Accepted` event).
    pub fn discard_pending(&mut self) -> Option<(Value, Vec<RolledBack>)> {
        if self.pending.is_empty() {
            return None;
        }
        let before = self.live.clone();
        let mut gone = HashSet::new();
        let mut rolled_back = Vec::with_capacity(self.pending.len());
        for p in std::mem::take(&mut self.pending) {
            rolled_back.push(RolledBack {
                change_id: p.change.change_id.clone(),
                command: p.change.command.clone(),
                offline: p.offline,
                at_ms: p.at_ms,
            });
            if p.sent {
                self.dropped.insert(p.change.change_id, p.change.ops);
            } else {
                gone.insert(p.change.change_id);
            }
        }
        self.forget(&gone);
        // `live` with every pending change taken back out, newest first, is `confirmed`.
        self.live = self.confirmed.clone();
        Some((before, rolled_back))
    }

    /// The newest pending change, `change`, with its frame if it went out, and its `record`.
    fn local(&self, change: Change, record: PendingRecord) -> LocalChange {
        let sent = self.pending.back().is_some_and(|p| p.sent);
        LocalChange {
            frame: sent.then(|| ClientMsg::Change(change.clone())),
            change,
            record: save_change(&record),
        }
    }

    /// A new change of the user's: undoable, and the end of the redo side.
    fn remember(&mut self, change: &Change, inverse: Vec<Op>) {
        self.undo.push(Entry {
            change_id: change.change_id.clone(),
            inverse,
        });
        cap(&mut self.undo);
        self.redo.clear();
    }

    /// Takes entries from `side`, newest first, until one's inverse applies, and makes the change
    /// that undoes it; an entry whose inverse does not apply leaves the history. Entries of dropped
    /// changes stay where they are, waiting for their answers. Returns the entry, the operations,
    /// the change and the change's own inverse; when the change would be too large to send, the
    /// history stays as it was.
    #[allow(clippy::type_complexity)]
    fn take_back(
        &mut self,
        side: Side,
        command: &str,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> Result<Option<(Entry, Vec<Op>, Change, Vec<Op>)>, ValueError> {
        // Entries are skipped only by an undo that is made (its record lets a load skip them
        // too): when none applies, the history stays as it was.
        let kept = match side {
            Side::Undo => self.undo.clone(),
            Side::Redo => self.redo.clone(),
        };
        loop {
            let stack = match side {
                Side::Undo => &mut self.undo,
                Side::Redo => &mut self.redo,
            };
            let Some(at) = stack
                .iter()
                .rposition(|e| !self.dropped.contains_key(&e.change_id))
            else {
                *stack = kept;
                return Ok(None);
            };
            let entry = stack.remove(at);
            let ops = entry.inverse.clone();
            let undone = Some(entry.change_id.clone());
            let made = self.record(
                ops.clone(),
                BTreeSet::new(),
                change_id,
                command,
                undone,
                None,
                offline,
                at_ms,
            );
            match made {
                Ok((change, inverse)) => return Ok(Some((entry, ops, change, inverse))),
                Err(Unmade::Apply(_)) => {}
                Err(Unmade::TooLarge(e)) => {
                    match side {
                        Side::Undo => self.undo = kept,
                        Side::Redo => self.redo = kept,
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Applies `ops` to `live` and queues them as a change of this client. A change that undoes
    /// another (`undo_of`) also depends on it while that is pending. Returns the change and the
    /// inverse `live` gave; the history is the caller's to update. Nothing changes when the
    /// operations do not apply or the change would be too large to send.
    #[allow(clippy::too_many_arguments)]
    fn record(
        &mut self,
        ops: Vec<Op>,
        reads: BTreeSet<Path>,
        change_id: &str,
        command: &str,
        undo_of: Option<Arc<str>>,
        format_version: Option<i64>,
        offline: bool,
        at_ms: i64,
    ) -> Result<(Change, Vec<Op>), Unmade> {
        // Every change leaves the engine through here (edits, undo, redo, upgrades, a restart's
        // resend); an inverse made against a document that still holds a protected path (a legacy
        // `explode.active`) must not carry it out, as the codec refuses it.
        let ops: Vec<Op> = ops.into_iter().map(without_protected_op).collect();
        let applied = apply(&self.live, &ops, &Rules::default(), None).map_err(Unmade::Apply)?;
        let wrote = written_paths(&ops);
        let touched: BTreeSet<Path> = wrote.iter().chain(&reads).cloned().collect();
        let depends = self
            .pending
            .iter()
            .filter(|p| {
                overlaps(&touched, &p.wrote) || undo_of.as_ref() == Some(&p.change.change_id)
            })
            .map(|p| p.change.change_id.clone())
            .collect();
        let change = Change {
            change_id: Arc::from(change_id),
            base: self.seq,
            ops,
            reads,
            depends,
            undo_of,
            command: Arc::from(command),
            format_version,
        };
        check_size(&change).map_err(Unmade::TooLarge)?;
        self.live = applied.doc;
        self.last_made = Some(change.change_id.clone());
        // It goes out now if the connection is welcomed and may send it, nothing waits before it,
        // and there is room.
        let sent = self.may_send(&change)
            && self.pending.back().is_none_or(|p| p.sent)
            && self.pending.len() + self.dropped.len() < MAX_IN_FLIGHT;
        self.pending.push_back(Pending {
            change: change.clone(),
            offline,
            at_ms,
            wrote,
            inverse: Some(applied.inverse.clone()),
            sent,
        });
        Ok((change, applied.inverse))
    }

    /// `live` again from `confirmed` and the pending changes, refreshing their inverses.
    fn rebuild(&mut self) {
        self.live = self.confirmed.clone();
        self.reapply(0);
    }

    /// Applies `pending[from..]` to `live` in order, keeping each change's new inverse.
    fn reapply(&mut self, from: usize) {
        for p in self.pending.iter_mut().skip(from) {
            p.inverse = match apply(&self.live, &p.change.ops, &Rules::default(), None) {
                Ok(applied) => {
                    self.live = applied.doc;
                    Some(applied.inverse)
                }
                Err(_) => None,
            };
        }
    }

    /// Takes the `gone` changes out of the history. An undo or redo among them gives back the
    /// entry it took, to the side it came from, unless that entry is gone too (then the entry it
    /// took is given back by its own record, and so on down a chain). An undo still waiting whose
    /// entry is gone keeps nothing to give back.
    fn forget(&mut self, gone: &HashSet<Arc<str>>) {
        self.undo.retain(|e| !gone.contains(&e.change_id));
        self.redo.retain(|e| !gone.contains(&e.change_id));
        let taken = std::mem::take(&mut self.taken);
        for (made, side, entry) in taken {
            if !gone.contains(&made) {
                if !gone.contains(&entry.change_id) {
                    self.taken.push((made, side, entry));
                }
            } else if !gone.contains(&entry.change_id) {
                match side {
                    Side::Undo => self.undo.push(entry),
                    Side::Redo => self.redo.push(entry),
                }
            }
        }
        cap(&mut self.undo);
        cap(&mut self.redo);
    }

    /// `confirmed` with the pending changes applied: what `live` must always equal.
    #[doc(hidden)]
    pub fn expected_live(&self) -> Value {
        let mut doc = self.confirmed.clone();
        for p in &self.pending {
            if let Ok(applied) = apply(&doc, &p.change.ops, &Rules::default(), None) {
                doc = applied.doc;
            }
        }
        doc
    }
}

/// Why `Engine::upgrade` made no change.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum UpgradeError {
    /// The last welcome did not say `upgradable`, or the connection is not up.
    #[error("the document cannot be upgraded now: the server did not offer it")]
    NotUpgradable,
    /// Changes of this client still wait for their answers.
    #[error("the document cannot be upgraded while changes wait for the server")]
    Pending,
    /// The document's top-level `version` is not the format version given (an integer from 1 to
    /// 2^31 - 1), or not newer than the version of `live`.
    #[error("the upgraded document must have the new format version as its version")]
    Version,
    /// The change would be too large to send.
    #[error(transparent)]
    Value(#[from] ValueError),
}

/// Why `record` made no change.
enum Unmade {
    /// The operations do not apply to `live`.
    Apply(OpError),
    /// The change would be too large to send (`ValueError::ChangeTooLarge`).
    TooLarge(ValueError),
}

/// Refuses a change whose `change` frame would be over `MAX_CHANGE_BYTES` or hold more than
/// `MAX_NODES` values: the server would not read it.
fn check_size(change: &Change) -> Result<(), ValueError> {
    let frame = encode_client(&ClientMsg::Change(change.clone()));
    let too_many = scan(&frame, None).map_or(true, |s| s.nodes > MAX_NODES);
    if frame.len() > MAX_CHANGE_BYTES || too_many {
        return Err(ValueError::ChangeTooLarge);
    }
    Ok(())
}

/// `ops` (a difference that turns the live document into `after`) as whole-value operations on the
/// top-level keys they touch: a `Set` of each one's new value, or an `Unset` where it is gone.
/// Every operation of a difference starts at a top-level key, and protected keys are never among
/// them.
fn whole_keys(ops: &[Op], after: &Plain) -> Result<Vec<Op>, ValueError> {
    let Value::Map(after) = Value::from_plain(after)? else {
        return Err(ValueError::Unsupported);
    };
    let touched: BTreeSet<&Arc<str>> = ops
        .iter()
        .filter_map(|op| match op {
            Op::Set { path, .. } | Op::Unset { path } => path.first(),
            Op::Insert { list, .. } | Op::Remove { list, .. } | Op::Move { list, .. } => {
                list.first()
            }
        })
        .collect();
    Ok(touched
        .into_iter()
        .map(|key| match after.get(key) {
            Some(value) => Op::Set {
                path: vec![key.clone()],
                value: without_protected_paths(std::slice::from_ref(key), value.clone()),
            },
            None => Op::Unset {
                path: vec![key.clone()],
            },
        })
        .collect())
}

/// `op` with the `PROTECTED_PATHS` entries removed from the value it writes.
fn without_protected_op(op: Op) -> Op {
    match op {
        Op::Set { path, value } => Op::Set {
            value: without_protected_paths(&path, value),
            path,
        },
        Op::Insert { list, item, pos } => {
            let id = match &item {
                Value::Map(m) => match m.get("id") {
                    Some(Value::Str(id)) => Some(id.clone()),
                    _ => None,
                },
                _ => None,
            };
            let item = match id {
                Some(id) => {
                    let mut at = list.clone();
                    at.push(id);
                    without_protected_paths(&at, item)
                }
                None => item,
            };
            Op::Insert { list, item, pos }
        }
        other => other,
    }
}

/// Drops the oldest entries beyond `HISTORY_CAP`.
fn cap(stack: &mut Vec<Entry>) {
    if stack.len() > HISTORY_CAP {
        stack.drain(..stack.len() - HISTORY_CAP);
    }
}

/// The paths a change writes or removes; a move writes the moved item's path. A path at or under
/// an atomic path (`Rules::openswx().atomic`, a component's `ref`) counts as that path, as the
/// server's conflicts take it: two changes writing different fields of one `ref` overlap, so the
/// later depends on the earlier and is rolled back with it, never left to show (and make durable)
/// a pin nobody chose.
fn written_paths(ops: &[Op]) -> BTreeSet<Path> {
    let rules = Rules::openswx();
    let whole = |p: Path| match rules.atomic_prefix(&p) {
        Some(n) => p[..n].to_vec(),
        None => p,
    };
    let mut out: BTreeSet<Path> = writes(ops)
        .into_iter()
        .map(|w| match w {
            Write::At(p) => whole(p),
            Write::Position(mut list, id) => {
                list.push(id);
                list
            }
        })
        .collect();
    out.extend(removed(ops).into_iter().map(whole));
    out
}

/// Whether any path of `a` equals, contains or lies inside a path of `b`.
fn overlaps(a: &BTreeSet<Path>, b: &BTreeSet<Path>) -> bool {
    a.iter()
        .any(|x| b.iter().any(|y| x.starts_with(y) || y.starts_with(x)))
}
