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

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::sync::Arc;

use crate::{
    Change, ClientId, Op, Path, Refusal, Rules, Seq, Value, Write, apply, removed, writes,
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

/// One of the client's own changes that the server has not answered yet.
#[derive(Clone, Debug)]
struct Pending {
    change: Change,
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
        let applied = apply(&self.live, &ops, &Rules::default(), None)
            .expect("an edit is made against the live document");
        self.live = applied.doc;
        let wrote = written_paths(&ops);
        let touched: BTreeSet<Path> = wrote.iter().chain(&reads).cloned().collect();
        let depends = self
            .pending
            .iter()
            .filter(|p| overlaps(&touched, &p.wrote))
            .map(|p| p.change.change_id.clone())
            .collect();
        let change = Change {
            change_id: Arc::from(change_id),
            base: self.seq,
            ops,
            reads,
            depends,
            undo_of: None,
            command: Arc::from(command),
        };
        self.pending.push_back(Pending {
            change: change.clone(),
            wrote,
            inverse: Some(applied.inverse),
        });
        change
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
        doomed.remove(refused);
        self.dropped.extend(doomed);
        self.reapply(at);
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
