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
//! The engine also keeps the client's undo history: its own changes, accepted or pending, newest
//! last, each with the inverse it got when it was made. Undoing a change sends that inverse as a new
//! change with `undo_of` set; the undo can itself be undone, which is redo. A change made after an
//! undo ends the redo side. A change the server refused, and what was dropped with it, leaves the
//! history.

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::sync::Arc;

use crate::{
    Change, ClientId, ClientMsg, Op, OpError, Path, Plain, Refusal, Rules, Seq, Value, ValueError,
    Write, apply, diff, removed, writes,
};

#[cfg(test)]
mod tests;

/// What the server sends one client, in the order it decided things (the engine's entry point
/// until it reads wire messages itself).
#[doc(hidden)]
#[derive(Clone, Debug)]
pub enum ToClient {
    /// Someone else's accepted change.
    Change { seq: Seq, ops: Vec<Op> },
    /// This client's change was accepted as `seq`.
    Accepted { change_id: Arc<str>, seq: Seq },
    /// This client's change was refused; it never becomes part of the document.
    Refused {
        change_id: Arc<str>,
        refusal: Refusal,
    },
}

/// How many changes the undo history (and the redo side) keeps.
const HISTORY_CAP: usize = 100;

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
    /// `change` as the `change` message to send.
    pub frame: ClientMsg,
}

impl LocalChange {
    fn new(change: Change) -> LocalChange {
        LocalChange {
            frame: ClientMsg::Change(change.clone()),
            change,
        }
    }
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
    #[allow(dead_code)] // Kept for the queue that is saved to disk.
    offline: bool,
    /// When it was made, in milliseconds, by the caller's clock.
    #[allow(dead_code)] // Kept for the queue that is saved to disk.
    at_ms: i64,
    /// What the change wrote or removed, for working out which later changes build on it.
    wrote: BTreeSet<Path>,
    /// The operations that take it back out of `live`; `None` if it did not apply last time.
    inverse: Option<Vec<Op>>,
}

/// One client's view of one document.
#[derive(Debug)]
pub struct Engine {
    id: ClientId,
    confirmed: Value,
    seq: Seq,
    live: Value,
    pending: VecDeque<Pending>,
    /// Changes dropped because one they depend on was refused; the server refuses them too.
    dropped: HashSet<Arc<str>>,
    /// The changes `undo` can take back, newest last.
    undo: Vec<Entry>,
    /// The undos `redo` can take back, newest last.
    redo: Vec<Entry>,
    /// For each undo or redo the server has not answered yet: the entry it took and the side it
    /// took it from. Kept here, not on the stacks, because a new change can clear the redo side
    /// while the undo is in flight. When the undo is refused, the entry goes back.
    taken: Vec<(Arc<str>, Side, Entry)>,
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
            dropped: HashSet::new(),
            undo: Vec::new(),
            redo: Vec::new(),
            taken: Vec::new(),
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

    /// Makes an edit the user did on `live`: applies it locally at once and returns the change to
    /// send. `reads` are the paths the edit relies on without writing them.
    /// `change_id` and `command` (the label shown in history) come from the caller.
    pub fn edit(
        &mut self,
        ops: Vec<Op>,
        reads: BTreeSet<Path>,
        change_id: &str,
        command: &str,
    ) -> Change {
        let (change, inverse) = self
            .record(ops, reads, change_id, command, None, false, 0)
            .expect("an edit is made against the live document");
        self.remember(&change, inverse);
        change
    }

    /// Makes the change that turns `live` into `after`, the document as the user left it. `None`
    /// when nothing differs. Otherwise the change is applied and queued, and returned with the
    /// message to send. `offline` says the client has no connection; `at_ms` is the time, by the
    /// caller's clock.
    pub fn local_change(
        &mut self,
        after: &Plain,
        reads: BTreeSet<Path>,
        change_id: &str,
        command: &str,
        offline: bool,
        at_ms: i64,
    ) -> Result<Option<LocalChange>, ValueError> {
        let ops = diff(&self.live, after)?;
        if ops.is_empty() {
            return Ok(None);
        }
        let (change, inverse) = self
            .record(ops, reads, change_id, command, None, offline, at_ms)
            .expect("a difference applies to the document it was made against");
        self.remember(&change, inverse);
        Ok(Some(LocalChange::new(change)))
    }

    /// Undoes the newest change nobody has undone yet: returns the operations to apply to the open
    /// document and the change to send (`undo_of` the undone change, its kept inverse as the
    /// operations). `None` when there is nothing to undo. A change whose inverse no longer applies
    /// (something it touched was changed since) is skipped and leaves the history.
    pub fn undo(
        &mut self,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> Option<(Vec<Op>, LocalChange)> {
        let (entry, ops, change, inverse) =
            self.take_back(Side::Undo, "undo", change_id, offline, at_ms)?;
        self.taken
            .push((change.change_id.clone(), Side::Undo, entry));
        self.redo.push(Entry {
            change_id: change.change_id.clone(),
            inverse,
        });
        cap(&mut self.redo);
        Some((ops, LocalChange::new(change)))
    }

    /// Takes back the newest undo, as an undo of that undo. Same shape as `undo`. A change made
    /// since the undo ends the redo side, so this is `None` then.
    pub fn redo(
        &mut self,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> Option<(Vec<Op>, LocalChange)> {
        let (entry, ops, change, inverse) =
            self.take_back(Side::Redo, "redo", change_id, offline, at_ms)?;
        self.taken
            .push((change.change_id.clone(), Side::Redo, entry));
        self.undo.push(Entry {
            change_id: change.change_id.clone(),
            inverse,
        });
        cap(&mut self.undo);
        Some((ops, LocalChange::new(change)))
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

    /// Pops entries from `side` until one's inverse applies, and makes the change that undoes it.
    /// Returns the entry, the operations, the change and the change's own inverse.
    fn take_back(
        &mut self,
        side: Side,
        command: &str,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> Option<(Entry, Vec<Op>, Change, Vec<Op>)> {
        loop {
            let entry = match side {
                Side::Undo => self.undo.pop()?,
                Side::Redo => self.redo.pop()?,
            };
            let ops = entry.inverse.clone();
            let undone = Some(entry.change_id.clone());
            let made = self.record(
                ops.clone(),
                BTreeSet::new(),
                change_id,
                command,
                undone,
                offline,
                at_ms,
            );
            if let Ok((change, inverse)) = made {
                return Some((entry, ops, change, inverse));
            }
        }
    }

    /// Applies `ops` to `live` and queues them as a change of this client. A change that undoes
    /// another (`undo_of`) also depends on it while that is pending. Returns the change and the
    /// inverse `live` gave; the history is the caller's to update.
    #[allow(clippy::too_many_arguments)]
    fn record(
        &mut self,
        ops: Vec<Op>,
        reads: BTreeSet<Path>,
        change_id: &str,
        command: &str,
        undo_of: Option<Arc<str>>,
        offline: bool,
        at_ms: i64,
    ) -> Result<(Change, Vec<Op>), OpError> {
        let applied = apply(&self.live, &ops, &Rules::default(), None)?;
        self.live = applied.doc;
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
        };
        self.pending.push_back(Pending {
            change: change.clone(),
            offline,
            at_ms,
            wrote,
            inverse: Some(applied.inverse.clone()),
        });
        Ok((change, applied.inverse))
    }

    /// Processes one server message.
    #[doc(hidden)]
    pub fn receive_simple(&mut self, msg: ToClient) {
        match msg {
            ToClient::Change { seq, ops } => {
                assert_eq!(seq, self.seq + 1, "changes arrive in order, none missing");
                self.confirmed = apply(&self.confirmed, &ops, &Rules::default(), None)
                    .expect("an accepted change applies to the document it was accepted on")
                    .doc;
                self.seq = seq;
                self.rebuild();
            }
            ToClient::Accepted { change_id, seq } => {
                assert_eq!(seq, self.seq + 1, "changes arrive in order, none missing");
                assert!(
                    !self.dropped.contains(&change_id),
                    "a dropped change is never accepted"
                );
                let first = self
                    .pending
                    .pop_front()
                    .expect("an answer to a pending change");
                assert_eq!(
                    first.change.change_id, change_id,
                    "answers come in the order of sending"
                );
                // `confirmed` was the server's document just before this change, and `live` was
                // last rebuilt on it, so the change applied there too: `live` stays as it is.
                assert!(
                    first.inverse.is_some(),
                    "an accepted change applied locally"
                );
                self.taken.retain(|(made, _, _)| *made != change_id);
                self.confirmed = apply(&self.confirmed, &first.change.ops, &Rules::default(), None)
                    .expect("an accepted change applies to the document it was accepted on")
                    .doc;
                self.seq = seq;
            }
            ToClient::Refused {
                change_id,
                refusal: _,
            } => {
                if self.dropped.remove(&change_id) {
                    return; // Already taken out with the change it depended on.
                }
                assert_eq!(
                    self.pending.front().map(|p| &p.change.change_id),
                    Some(&change_id),
                    "answers come in the order of sending"
                );
                self.roll_back(&change_id);
            }
        }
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

    /// Takes a refused change, and every pending change that depends on it directly or through
    /// others, out of `live`: undoes the pending changes from the newest back to the refused one
    /// with their inverses, drops the doomed ones, and applies the survivors again.
    fn roll_back(&mut self, refused: &Arc<str>) {
        let at = self
            .pending
            .iter()
            .position(|p| &p.change.change_id == refused)
            .expect("the refused change is pending");
        for p in self.pending.iter().skip(at).rev() {
            if let Some(inverse) = &p.inverse {
                self.live = apply(&self.live, inverse, &Rules::default(), None)
                    .expect("an inverse restores the document it was made on")
                    .doc;
            }
        }
        let mut doomed: HashSet<Arc<str>> = HashSet::from([refused.clone()]);
        for p in self.pending.iter().skip(at + 1) {
            if p.change.depends.iter().any(|d| doomed.contains(d)) {
                doomed.insert(p.change.change_id.clone());
            }
        }
        self.pending
            .retain(|p| !doomed.contains(&p.change.change_id));
        self.forget(&doomed);
        doomed.remove(refused);
        self.dropped.extend(doomed);
        self.reapply(at);
    }

    /// Takes the `gone` changes out of the history. An undo or redo among them gives back the
    /// entry it took, to the side it came from, unless that entry is gone too (then the entry it
    /// took is given back by its own record, and so on down a chain).
    fn forget(&mut self, gone: &HashSet<Arc<str>>) {
        self.undo.retain(|e| !gone.contains(&e.change_id));
        self.redo.retain(|e| !gone.contains(&e.change_id));
        let taken = std::mem::take(&mut self.taken);
        for (made, side, entry) in taken {
            if !gone.contains(&made) {
                self.taken.push((made, side, entry));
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

/// Drops the oldest entries beyond `HISTORY_CAP`.
fn cap(stack: &mut Vec<Entry>) {
    if stack.len() > HISTORY_CAP {
        stack.drain(..stack.len() - HISTORY_CAP);
    }
}

/// The paths a change writes or removes; a move writes the moved item's path.
fn written_paths(ops: &[Op]) -> BTreeSet<Path> {
    let mut out: BTreeSet<Path> = writes(ops)
        .into_iter()
        .map(|w| match w {
            Write::At(p) => p,
            Write::Position(mut list, id) => {
                list.push(id);
                list
            }
        })
        .collect();
    out.extend(removed(ops));
    out
}

/// Whether any path of `a` equals, contains or lies inside a path of `b`.
fn overlaps(a: &BTreeSet<Path>, b: &BTreeSet<Path>) -> bool {
    a.iter()
        .any(|x| b.iter().any(|y| x.starts_with(y) || y.starts_with(x)))
}
