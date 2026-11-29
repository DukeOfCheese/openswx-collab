//! Server frames in, outcomes out: how the engine reads what the server sends and tells its caller
//! what to apply to the open document, what to send and what to show.
//!
//! The rules are those of `docs/protocol.md` ("Joining", "Making a change", "Changes from others",
//! "Undo and revert", "Reconnecting"): answers are idempotent (an answer for a change already
//! settled changes nothing, and the seq never moves backwards); a change of this client that arrives
//! as an event (in a catch-up, or live after a reconnect) settles it; `server_error` is resent with
//! the same fields; any other refusal rolls the change back with what depends on it, and `too_old`
//! with every later pending change.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use crate::{
    Change, ChangeEvent, ClientMsg, Conflict, Op, OpError, RejectCode, Rules, Seq, ServerMsg,
    Value, apply, diff,
};

use super::{Engine, MAX_IN_FLIGHT};

/// What one server frame did.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Outcome {
    /// Operations that turn what the open document showed before the frame into the new `live`,
    /// in order. Compare plain forms: positions in keyed lists may differ.
    pub apply: Vec<Op>,
    /// Frames to send, in order: the resends after a welcome, a change the server asked for again,
    /// and changes that waited for room in flight.
    pub send: Vec<ClientMsg>,
    /// What happened, for the UI, in order.
    pub events: Vec<Event>,
    /// A frame the engine does not own (presence, drafts, peers, locks, rebuild reports, errors,
    /// lock results, ...), handed back unchanged; and the welcome, without its `content` and
    /// `changes`, for its peers, locks, role and broken features.
    pub other: Option<ServerMsg>,
}

/// Something the UI may show or act on.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A connection is ready. `replaced`: the welcome carried the whole document.
    Welcome { replaced: bool, read_only: bool },
    /// A change of this client is durable at `seq`.
    Accepted { change_id: Arc<str>, seq: Seq },
    /// A change of this client was refused; it and what depended on it are rolled back. `before`
    /// is `live` just before the rollback.
    Refused {
        change_id: Arc<str>,
        code: RejectCode,
        message: String,
        conflicts: Vec<Conflict>,
        rolled_back: Vec<RolledBack>,
        before: Value,
    },
    /// A change of this client would repeat the feature name `name`: rolled back as for any
    /// refusal. The app renames in `before` and makes a new change of it.
    NameTaken {
        name: Arc<str>,
        rolled_back: Vec<RolledBack>,
        before: Value,
    },
    /// A change's base was older than the server judges: it and every later pending change are
    /// rolled back.
    TooOld {
        rolled_back: Vec<RolledBack>,
        before: Value,
    },
    /// Someone else's change, now in the document (or one of this client's from before, not
    /// pending here).
    Remote {
        seq: Seq,
        client_id: Arc<str>,
        change_id: Arc<str>,
        author_name: String,
        command: Arc<str>,
        /// For a client's undo: the change id it undoes.
        undo_of: Option<Arc<str>>,
        /// The seq of the change it takes back (an undo, or a revert from history).
        reverts: Option<Seq>,
    },
    /// The answer to a `change.revert`.
    Reverted {
        request_id: String,
        ok: bool,
        code: Option<String>,
        message: Option<String>,
    },
}

/// A change of this client taken back out of `live`, oldest first.
#[derive(Clone, Debug, PartialEq)]
pub struct RolledBack {
    pub change_id: Arc<str>,
    pub command: Arc<str>,
    /// Whether it was made without a connection.
    pub offline: bool,
    /// When it was made, in milliseconds, by the caller's clock.
    pub at_ms: i64,
}

/// How the open document has to change, worked out while a frame is handled.
enum Shown {
    /// Not at all.
    Same,
    /// By these operations (someone else's change with nothing pending).
    Ops(Vec<Op>),
    /// Some other way (a rebase or a rollback): the difference is computed at the end.
    Rebuilt,
}

impl Shown {
    fn then(self, next: Shown) -> Shown {
        match (self, next) {
            (Shown::Same, next) => next,
            (done, Shown::Same) => done,
            (Shown::Ops(mut a), Shown::Ops(b)) => {
                a.extend(b);
                Shown::Ops(a)
            }
            _ => Shown::Rebuilt,
        }
    }
}

impl Engine {
    /// Handles one server frame.
    pub fn receive(&mut self, msg: ServerMsg) -> Outcome {
        let old_live = self.live.clone();
        let mut out = Outcome::default();
        let shown = match msg {
            ServerMsg::Welcome {
                seq,
                project_id,
                role,
                read_only,
                read_only_reason,
                you,
                peers,
                locks,
                broken,
                content,
                changes,
            } => {
                let shown = self.welcome(seq, read_only, content, changes, &mut out);
                out.other = Some(ServerMsg::Welcome {
                    seq,
                    project_id,
                    role,
                    read_only,
                    read_only_reason,
                    you,
                    peers,
                    locks,
                    broken,
                    content: None,
                    changes: None,
                });
                shown
            }
            ServerMsg::Change(ev) => self.change_event(ev, &mut out.events),
            ServerMsg::Accepted { change_id, seq } => {
                self.accepted(change_id, seq, &mut out.events)
            }
            ServerMsg::Rejected {
                change_id,
                code,
                message,
                conflicts,
            } => self.rejected(change_id, code, message, conflicts, &mut out),
            ServerMsg::RevertResult {
                request_id,
                ok,
                seq,
                ops,
                code,
                message,
            } => {
                let shown = match seq {
                    Some(seq) if ok && seq > self.seq => self.advance(ops, seq),
                    _ => Shown::Same,
                };
                out.events.push(Event::Reverted {
                    request_id,
                    ok,
                    code,
                    message,
                });
                shown
            }
            other => {
                out.other = Some(other);
                Shown::Same
            }
        };
        self.fill(&mut out.send);
        out.apply = match shown {
            Shown::Same => Vec::new(),
            Shown::Ops(ops) => ops,
            Shown::Rebuilt => {
                diff(&old_live, &self.live.to_plain()).expect("live is a valid document")
            }
        };
        out
    }

    /// The `last_seq` for a `hello`: the seq reached, once a welcome has been processed; `None`
    /// before (the server then sends the whole document).
    pub fn hello_last_seq(&self) -> Option<Seq> {
        self.welcomed.then_some(self.seq)
    }

    /// Every pending change as it was first sent (same `change_id`, `base`, `depends`), oldest
    /// first, at most 1,000: what a welcome sends (the rest go out as answers free room).
    pub fn resends(&self) -> Vec<ClientMsg> {
        self.pending
            .iter()
            .take(MAX_IN_FLIGHT)
            .map(|p| ClientMsg::Change(p.change.clone()))
            .collect()
    }

    /// Sends waiting changes, in order, while fewer than `MAX_IN_FLIGHT` are in flight. Nothing
    /// goes out before a welcome.
    fn fill(&mut self, send: &mut Vec<ClientMsg>) {
        if !self.welcomed {
            return;
        }
        let sent = self.pending.iter().take_while(|p| p.sent).count();
        let room = MAX_IN_FLIGHT.saturating_sub(sent + self.dropped.len());
        for p in self.pending.iter_mut().skip(sent).take(room) {
            p.sent = true;
            send.push(ClientMsg::Change(p.change.clone()));
        }
    }

    fn welcome(
        &mut self,
        seq: Seq,
        read_only: bool,
        content: Option<Value>,
        changes: Option<Vec<ChangeEvent>>,
        out: &mut Outcome,
    ) -> Shown {
        self.welcomed = true;
        out.events.push(Event::Welcome {
            replaced: content.is_some(),
            read_only,
        });
        let mut shown = Shown::Same;
        if let Some(content) = content {
            self.confirmed = content;
            self.seq = seq;
            self.rebuild();
            shown = Shown::Rebuilt;
        }
        for ev in changes.into_iter().flatten() {
            shown = shown.then(self.change_event(ev, &mut out.events));
        }
        // Changes dropped with a refused one are not resent: their answers went with the old
        // connection, so they count as refused. (One the server took anyway is in the content, or
        // came as an event above.)
        let gone: HashSet<Arc<str>> = self.dropped.drain().map(|(id, _)| id).collect();
        self.forget(&gone);
        // Nothing is in flight on the new connection; `receive` sends the first ones again.
        for p in &mut self.pending {
            p.sent = false;
        }
        shown
    }

    /// A durable change: someone else's, or one of this client's (a catch-up, or a change the old
    /// connection had sent), which settles it.
    fn change_event(&mut self, ev: ChangeEvent, events: &mut Vec<Event>) -> Shown {
        if ev.seq <= self.seq {
            return Shown::Same; // Already in `confirmed`.
        }
        if *ev.client_id == *self.id {
            if let Some(at) = self.position(&ev.change_id) {
                let shown = self.settle(at, &ev.ops, ev.seq);
                events.push(Event::Accepted {
                    change_id: ev.change_id,
                    seq: ev.seq,
                });
                return shown;
            }
            if self.dropped_accepted(&ev.change_id).is_some() {
                // Rolled back here, but the server took it: it comes in as any change does.
                events.push(Event::Accepted {
                    change_id: ev.change_id,
                    seq: ev.seq,
                });
                return self.advance(ev.ops, ev.seq);
            }
        }
        events.push(Event::Remote {
            seq: ev.seq,
            client_id: ev.client_id,
            change_id: ev.change_id,
            author_name: ev.author_name,
            command: ev.command,
            undo_of: ev.undo_of,
            reverts: ev.reverts,
        });
        self.advance(ev.ops, ev.seq)
    }

    fn accepted(&mut self, change_id: Arc<str>, seq: Seq, events: &mut Vec<Event>) -> Shown {
        if let Some(at) = self.position(&change_id) {
            let shown = if seq <= self.seq {
                // Already in `confirmed` (a welcome's content had it): it only leaves the queue.
                self.unqueue(at);
                self.rebuild();
                Shown::Rebuilt
            } else {
                let ops = self.pending[at].change.ops.clone();
                self.settle(at, &ops, seq)
            };
            events.push(Event::Accepted { change_id, seq });
            return shown;
        }
        if let Some(ops) = self.dropped_accepted(&change_id)
            && seq > self.seq
        {
            // Rolled back with a `too_old` one, but the server took it.
            events.push(Event::Accepted { change_id, seq });
            return self.advance(ops, seq);
        }
        Shown::Same // Settled already (by its event, or an earlier answer).
    }

    /// A dropped change the server took after all: no longer waited for, and kept in the history
    /// as any accepted change (an undo keeps the entry it took). Its operations, if it was dropped.
    fn dropped_accepted(&mut self, change_id: &Arc<str>) -> Option<Vec<Op>> {
        let ops = self.dropped.remove(change_id)?;
        self.taken.retain(|(made, _, _)| made != change_id);
        Some(ops)
    }

    fn rejected(
        &mut self,
        change_id: Arc<str>,
        code: RejectCode,
        message: String,
        conflicts: Vec<Conflict>,
        out: &mut Outcome,
    ) -> Shown {
        if self.dropped.remove(&change_id).is_some() {
            // Already taken out with the change it depended on; its reason adds nothing. Only its
            // place in the history was still kept.
            self.forget(&HashSet::from([change_id]));
            return Shown::Same;
        }
        let Some(at) = self.position(&change_id) else {
            return Shown::Same; // Settled already.
        };
        if code == RejectCode::ServerError {
            out.send
                .push(ClientMsg::Change(self.pending[at].change.clone()));
            return Shown::Same;
        }
        let before = self.live.clone();
        let name = (code == RejectCode::NameTaken)
            .then(|| self.taken_name(&self.pending[at].change, &message));
        let rolled_back = self.roll_back(at, code == RejectCode::TooOld);
        out.events.push(match (code, name) {
            (_, Some(name)) => Event::NameTaken {
                name,
                rolled_back,
                before,
            },
            (RejectCode::TooOld, _) => Event::TooOld {
                rolled_back,
                before,
            },
            _ => Event::Refused {
                change_id,
                code,
                message,
                conflicts,
                rolled_back,
                before,
            },
        });
        Shown::Rebuilt
    }

    /// The feature name a `name_taken` change would repeat. `confirmed` is the document the server
    /// judged it on (answers come in order), so applying the change there with the server's rules
    /// meets the same name; failing that, the name from the server's message ("the name X is
    /// taken"), or the message itself.
    fn taken_name(&self, change: &Change, message: &str) -> Arc<str> {
        if let Err(OpError::NameTaken(name)) =
            apply(&self.confirmed, &change.ops, &Rules::openswx(), None)
        {
            return name;
        }
        let name = message
            .strip_prefix("the name ")
            .and_then(|m| m.strip_suffix(" is taken"))
            .unwrap_or(message);
        Arc::from(name)
    }

    fn position(&self, change_id: &str) -> Option<usize> {
        self.pending
            .iter()
            .position(|p| &*p.change.change_id == change_id)
    }

    /// Takes `pending[at]` out of the queue as answered (it stays in the undo history).
    fn unqueue(&mut self, at: usize) -> super::Pending {
        let p = self.pending.remove(at).expect("a pending change");
        self.taken
            .retain(|(made, _, _)| *made != p.change.change_id);
        p
    }

    /// `pending[at]` is durable at `seq`, the server having applied `ops`.
    fn settle(&mut self, at: usize, ops: &[Op], seq: Seq) -> Shown {
        let p = self.unqueue(at);
        self.confirmed = apply(&self.confirmed, ops, &Rules::default(), None)
            .expect("an accepted change applies to the document it was accepted on")
            .doc;
        self.seq = seq;
        if at == 0 && p.inverse.is_some() && ops == p.change.ops.as_slice() {
            // `live` was `confirmed` with this change first: it stays as it is.
            Shown::Same
        } else {
            self.rebuild();
            Shown::Rebuilt
        }
    }

    /// A change the server made durable at `seq` without it being pending here: into `confirmed`,
    /// and `live` again on top.
    fn advance(&mut self, ops: Vec<Op>, seq: Seq) -> Shown {
        self.confirmed = apply(&self.confirmed, &ops, &Rules::default(), None)
            .expect("a durable change applies to the document it was made on")
            .doc;
        self.seq = seq;
        if self.pending.is_empty() {
            self.live = self.confirmed.clone();
            Shown::Ops(ops)
        } else {
            self.rebuild();
            Shown::Rebuilt
        }
    }

    /// Takes `pending[at]` out of `live` with every pending change that depends on it directly or
    /// through others (or, `to_the_end`, every later one): undoes them from the newest back with
    /// their inverses, drops them, and applies the survivors again. Those besides the refused one
    /// that were sent are kept as dropped, with their place in the history, until the server
    /// answers them; the others leave the history now. Returns what was taken out, oldest first.
    fn roll_back(&mut self, at: usize, to_the_end: bool) -> Vec<RolledBack> {
        let refused = self.pending[at].change.change_id.clone();
        for p in self.pending.iter().skip(at).rev() {
            if let Some(inverse) = &p.inverse {
                self.live = apply(&self.live, inverse, &Rules::default(), None)
                    .expect("an inverse restores the document it was made on")
                    .doc;
            }
        }
        let mut doomed: HashSet<Arc<str>> = HashSet::from([refused.clone()]);
        for p in self.pending.iter().skip(at + 1) {
            if to_the_end || p.change.depends.iter().any(|d| doomed.contains(d)) {
                doomed.insert(p.change.change_id.clone());
            }
        }
        let mut rolled_back = Vec::new();
        let mut kept = VecDeque::with_capacity(self.pending.len());
        for p in std::mem::take(&mut self.pending) {
            if !doomed.contains(&p.change.change_id) {
                kept.push_back(p);
                continue;
            }
            rolled_back.push(RolledBack {
                change_id: p.change.change_id.clone(),
                command: p.change.command.clone(),
                offline: p.offline,
                at_ms: p.at_ms,
            });
            if p.sent && p.change.change_id != refused {
                doomed.remove(&p.change.change_id);
                self.dropped.insert(p.change.change_id, p.change.ops);
            }
        }
        self.pending = kept;
        self.forget(&doomed);
        self.reapply(at);
        rolled_back
    }
}
