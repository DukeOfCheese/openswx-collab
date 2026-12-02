//! Server frames in, outcomes out: how the engine reads what the server sends and tells its caller
//! what to apply to the open document, what to send and what to show.
//!
//! The rules are those of `docs/protocol.md` ("Joining", "Making a change", "Changes from others",
//! "Undo and revert", "Reconnecting"): answers are idempotent (an answer for a change already
//! settled changes nothing, and the seq never moves backwards); a change of this client that arrives
//! as an event (in a catch-up, or live after a reconnect) settles it; `server_error` is resent with
//! the same fields; any other refusal rolls the change back with what depends on it, and `too_old`
//! with every later pending change.
//!
//! Change events and answers reach a client in seq order with no seq missing (a change of this
//! client's comes as its `accepted`, a revert it asked for as its `change.revert.result`). A frame
//! that breaks this, or whose operations do not apply to `confirmed`, is a desync
//! (`Event::Desync`): nothing of it is applied, the pending changes are kept, and the server's
//! changes and answers are ignored until the next welcome, which the next `hello` (without
//! `last_seq`) makes carry the whole document. Refusals are still handled meanwhile: they only
//! take changes out of `live`.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use crate::{
    Change, ChangeEvent, ClientMsg, Conflict, ConflictKind, Op, OpError, Path, RejectCode, Rules,
    Seq, ServerMsg, Value, Write, apply, diff, removed, writes,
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
    /// A connection is ready. `replaced`: the welcome carried the whole document. `read_only`:
    /// the client may only look; nothing is sent until a welcome says otherwise, and the
    /// `pending` changes (how many there are once the welcome is handled) are held: the app shows
    /// that, and may give them up with `Engine::discard_pending`. `upgradable`: the client may move
    /// the document to its newer format (`Engine::upgrade`), when nothing is pending.
    Welcome {
        replaced: bool,
        read_only: bool,
        upgradable: bool,
        pending: usize,
    },
    /// A change of this client is durable at `seq`.
    Accepted { change_id: Arc<str>, seq: Seq },
    /// A change of this client was refused; it and what depended on it are rolled back. `before`
    /// is `live` just before the rollback. Also emitted, `stale`, ahead of the server's answer for
    /// a change someone else's has doomed (see the module doc of `client`): `before` is then `live`
    /// before that other change was applied, and the event follows its `Remote` event (or the
    /// `Welcome` whose document doomed it).
    Refused {
        change_id: Arc<str>,
        code: RejectCode,
        message: String,
        conflicts: Vec<Conflict>,
        rolled_back: Vec<RolledBack>,
        before: Value,
    },
    /// A change of this client would repeat the name `name` in the list `list` (`features`,
    /// `components` or `mates`): rolled back as for any refusal. The app renames in `before` and
    /// makes a new change of it.
    NameTaken {
        list: Arc<str>,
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
    /// The engine could not follow the server (operations that do not apply here, or a seq that
    /// skips one): nothing of that frame was applied and the pending changes are kept. The app
    /// reconnects; the next `hello` asks for the whole document, and its welcome rebases the
    /// pending changes on it. Until then the server's changes and answers are ignored. `reason`
    /// says what went wrong, without document content.
    Desync { reason: String },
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
                format_version,
                upgradable,
                you,
                peers,
                locks,
                broken,
                content,
                changes,
            } => {
                let shown = self.welcome(seq, read_only, upgradable, content, changes, &mut out);
                out.other = Some(ServerMsg::Welcome {
                    seq,
                    project_id,
                    role,
                    read_only,
                    read_only_reason,
                    format_version,
                    upgradable,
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
                list,
            } => self.rejected(change_id, code, message, conflicts, list, &mut out),
            ServerMsg::RevertResult {
                request_id,
                ok,
                seq,
                ops,
                code,
                message,
            } => {
                let shown = match seq {
                    Some(seq) if ok && !self.desynced && seq > self.seq => {
                        match self.next(&ops, seq) {
                            Ok(doc) => self.advance(doc, ops, seq),
                            Err(why) => self.desync(why, &mut out.events),
                        }
                    }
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
    /// before, and after a desync until the next welcome (the server then sends the whole
    /// document).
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
    /// goes out before a welcome on this connection, nor while it is read-only, but for an upgrade
    /// (first in line) that the welcome said `upgradable` to.
    fn fill(&mut self, send: &mut Vec<ClientMsg>) {
        if !self.online {
            return;
        }
        if self.read_only {
            if self.upgradable
                && self.dropped.is_empty()
                && let Some(p) = self.pending.front_mut()
                && p.change.format_version.is_some()
                && !p.sent
            {
                p.sent = true;
                send.push(ClientMsg::Change(p.change.clone()));
            }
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
        upgradable: bool,
        content: Option<Value>,
        changes: Option<Vec<ChangeEvent>>,
        out: &mut Outcome,
    ) -> Shown {
        self.welcomed = true;
        self.online = true;
        self.read_only = read_only;
        self.upgradable = upgradable;
        self.desynced = false;
        let at = out.events.len();
        out.events.push(Event::Welcome {
            replaced: content.is_some(),
            read_only,
            upgradable,
            pending: 0,
        });
        if content
            .as_ref()
            .is_some_and(|c| !matches!(c, Value::Map(_)))
        {
            if let Some(Event::Welcome { pending, .. }) = out.events.get_mut(at) {
                *pending = self.pending.len();
            }
            let why = "the welcome's document is not a map".to_owned();
            return self.desync(why, &mut out.events);
        }
        let mut shown = Shown::Same;
        if let Some(content) = content {
            let refused = self.doomed_at_welcome(&content);
            out.events.extend(refused);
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
        if let Some(Event::Welcome { pending, .. }) = out.events.get_mut(at) {
            *pending = self.pending.len();
        }
        shown
    }

    /// The server's frame could not be followed: `Event::Desync`, and the engine forgets where it
    /// was until the next welcome. Nothing is applied.
    fn desync(&mut self, reason: String, events: &mut Vec<Event>) -> Shown {
        self.welcomed = false;
        self.online = false;
        self.desynced = true;
        events.push(Event::Desync { reason });
        Shown::Same
    }

    /// `confirmed` with the server's change at `seq` applied: it must be the next seq, and its
    /// operations must apply. Otherwise why not (without document content).
    fn next(&self, ops: &[Op], seq: Seq) -> Result<Value, String> {
        if Some(seq) != self.seq.checked_add(1) {
            return Err(format!(
                "the server's change at seq {seq} does not follow seq {}, the last one here",
                self.seq
            ));
        }
        apply(&self.confirmed, ops, &Rules::default(), None)
            .map(|applied| applied.doc)
            .map_err(|_| format!("the server's change at seq {seq} does not apply here"))
    }

    /// A durable change: someone else's, or one of this client's (a catch-up, or a change the old
    /// connection had sent), which settles it.
    fn change_event(&mut self, ev: ChangeEvent, events: &mut Vec<Event>) -> Shown {
        if self.desynced || ev.seq <= self.seq {
            return Shown::Same; // Already in `confirmed`, or ignored until the next welcome.
        }
        let doc = match self.next(&ev.ops, ev.seq) {
            Ok(doc) => doc,
            Err(why) => return self.desync(why, events),
        };
        if *ev.client_id == *self.id {
            if let Some(at) = self.position(&ev.change_id) {
                let shown = self.settle(at, doc, &ev.ops, ev.seq);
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
                return self.advance(doc, ev.ops, ev.seq);
            }
        }
        // Pending changes that write a value this change also writes, as one value for
        // conflicts (a component's `ref`), are certain to be refused `stale`: taken out now, so
        // that `live` never shows their fields merged over this change's value.
        let refused = if *ev.client_id == *self.id {
            Vec::new()
        } else {
            self.doomed_by(&ev)
        };
        events.push(Event::Remote {
            seq: ev.seq,
            client_id: ev.client_id,
            change_id: ev.change_id,
            author_name: ev.author_name,
            command: ev.command,
            undo_of: ev.undo_of,
            reverts: ev.reverts,
        });
        let rolled = !refused.is_empty();
        events.extend(refused);
        match self.advance(doc, ev.ops, ev.seq) {
            Shown::Ops(_) if rolled => Shown::Rebuilt,
            shown => shown,
        }
    }

    /// Rolls back, as if refused `stale`, every pending change that writes at or under an atomic
    /// path (`Rules::openswx().atomic`: a component's `ref`) that `ev`, another client's change,
    /// writes at, under or above (or removes). The server judges such a change after `ev`, on a
    /// base before it, and refuses it: it would have been accepted, and its answer received,
    /// before `ev` otherwise. The `Refused` events, oldest change first; their `before` is `live`
    /// before `ev` is applied (the rollback comes first, on the old `confirmed`).
    fn doomed_by(&mut self, ev: &ChangeEvent) -> Vec<Event> {
        let theirs: Vec<Path> = writes(&ev.ops)
            .into_iter()
            .filter_map(|w| match w {
                Write::At(p) => Some(p),
                Write::Position(..) => None,
            })
            .chain(removed(&ev.ops))
            .collect();
        self.roll_back_doomed(
            |_, _, atomic| {
                theirs
                    .iter()
                    .any(|q| q.starts_with(atomic) || atomic.starts_with(q))
            },
            Some((ev.seq, ev.client_id.clone())),
        )
    }

    /// At a welcome carrying the whole document, `content`: rolls back, as if refused `stale`,
    /// every pending change that writes in an atomic path whose value in `content` is neither the
    /// one in `confirmed` nor one that this client's pending changes, applied in order on
    /// `confirmed`, gave it. Someone else wrote it after those changes were made (one of them
    /// taken since would have left its own value, unless someone else overwrote it after: the
    /// document then shows that, and the change, rolled back here, is only reported refused).
    /// What depends on it is rolled back too, and its answers will not come (the welcome counts
    /// dropped changes as refused); but such a dependant may have been taken (its answer lost
    /// with the connection) or would have been: the document shows what the server holds, and
    /// the app is told it was refused.
    fn doomed_at_welcome(&mut self, content: &Value) -> Vec<Event> {
        let at = |doc: &Value, path: &[Arc<str>]| {
            let path: Vec<&str> = path.iter().map(|s| &**s).collect();
            doc.at(&path).cloned()
        };
        self.roll_back_doomed(
            |confirmed, pending, atomic| {
                let now = at(content, atomic);
                if now == at(confirmed, atomic) {
                    return false;
                }
                let mut doc = confirmed.clone();
                for p in pending {
                    if let Ok(applied) = apply(&doc, &p.change.ops, &Rules::default(), None) {
                        doc = applied.doc;
                        if now == at(&doc, atomic) {
                            return false;
                        }
                    }
                }
                true
            },
            None,
        )
    }

    /// Rolls back, as if refused `stale`, the first pending change (with what depends on it) that
    /// writes at or under an atomic path for which `doomed(confirmed, pending, path)` holds, and
    /// so on until none does. One that went out stays dropped until the server's answer, which
    /// then adds nothing. `by`: the seq and client of the change that dooms them, for the
    /// conflict. The `Refused` events, oldest change first.
    fn roll_back_doomed(
        &mut self,
        doomed: impl Fn(&Value, &VecDeque<super::Pending>, &Path) -> bool,
        by: Option<(Seq, Arc<str>)>,
    ) -> Vec<Event> {
        let rules = Rules::openswx();
        let mut events = Vec::new();
        loop {
            let found = self.pending.iter().enumerate().find_map(|(at, p)| {
                writes(&p.change.ops).into_iter().find_map(|w| {
                    let Write::At(path) = w else { return None };
                    let atomic = path[..rules.atomic_prefix(&path)?].to_vec();
                    doomed(&self.confirmed, &self.pending, &atomic).then_some((at, atomic))
                })
            });
            let Some((at, atomic)) = found else {
                return events;
            };
            let before = self.live.clone();
            let change_id = self.pending[at].change.change_id.clone();
            let rolled_back = self.roll_back(at, false, false);
            let message = format!("{} was changed by someone else meanwhile", atomic.join("/"));
            let conflicts = by
                .iter()
                .map(|(seq, client)| Conflict {
                    path: atomic.clone(),
                    seq: *seq,
                    by: client.clone(),
                    kind: ConflictKind::Written,
                })
                .collect();
            events.push(Event::Refused {
                change_id,
                code: RejectCode::Stale,
                message,
                conflicts,
                rolled_back,
                before,
            });
        }
    }

    fn accepted(&mut self, change_id: Arc<str>, seq: Seq, events: &mut Vec<Event>) -> Shown {
        if self.desynced {
            return Shown::Same; // Ignored until the next welcome; the resend is answered again.
        }
        if let Some(at) = self.position(&change_id) {
            let shown = if seq <= self.seq {
                // Already in `confirmed` (a welcome's content had it): it only leaves the queue.
                self.unqueue(at);
                self.rebuild();
                Shown::Rebuilt
            } else {
                let ops = self.pending[at].change.ops.clone();
                match self.next(&ops, seq) {
                    Ok(doc) => self.settle(at, doc, &ops, seq),
                    Err(why) => return self.desync(why, events),
                }
            };
            events.push(Event::Accepted { change_id, seq });
            return shown;
        }
        if let Some(ops) = self.dropped.get(&change_id).cloned() {
            if seq <= self.seq {
                // Already in `confirmed`: no longer waited for.
                self.dropped_accepted(&change_id);
                return Shown::Same;
            }
            // Rolled back with a `too_old` one, but the server took it.
            let doc = match self.next(&ops, seq) {
                Ok(doc) => doc,
                Err(why) => return self.desync(why, events),
            };
            self.dropped_accepted(&change_id);
            events.push(Event::Accepted { change_id, seq });
            return self.advance(doc, ops, seq);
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
        list: Option<Arc<str>>,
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
            // Sent again at once, unless nothing may go out now (the next welcome resends it).
            if self.may_send(&self.pending[at].change) {
                out.send
                    .push(ClientMsg::Change(self.pending[at].change.clone()));
            }
            return Shown::Same;
        }
        let before = self.live.clone();
        let name = (code == RejectCode::NameTaken)
            .then(|| self.taken_name(&self.pending[at].change, &message, list.as_ref()));
        let rolled_back = self.roll_back(at, code == RejectCode::TooOld, true);
        out.events.push(match (code, name) {
            (_, Some((list, name))) => Event::NameTaken {
                list,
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

    /// The list and the name a `name_taken` change would repeat. `confirmed` is normally the
    /// document the server judged it on: answers and change events reach this client in the order
    /// the server made them (though answers need not come in the order the changes were sent: one
    /// resent after `server_error` is answered after later ones), so applying the change there with
    /// the server's rules meets the same name in the same list. Failing that (after a desync,
    /// say), the list the rejection named (else `features`) and the name from the server's message
    /// ("the name X is taken"), or the message itself.
    fn taken_name(
        &self,
        change: &Change,
        message: &str,
        list: Option<&Arc<str>>,
    ) -> (Arc<str>, Arc<str>) {
        if let Err(OpError::NameTaken { list, name }) =
            apply(&self.confirmed, &change.ops, &Rules::openswx(), None)
        {
            return (list, name);
        }
        let name = message
            .strip_prefix("the name ")
            .and_then(|m| m.strip_suffix(" is taken"))
            .unwrap_or(message);
        let list = list.cloned().unwrap_or_else(|| Arc::from("features"));
        (list, Arc::from(name))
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
        if p.change.format_version.is_some() {
            // The document is in this client's format now: it may edit.
            self.read_only = false;
            self.upgradable = false;
        }
        p
    }

    /// `pending[at]` is durable at `seq`, the server having applied `ops` to make `doc` (`next`).
    fn settle(&mut self, at: usize, doc: Value, ops: &[Op], seq: Seq) -> Shown {
        let p = self.unqueue(at);
        self.confirmed = doc;
        self.seq = seq;
        if at == 0 && p.inverse.is_some() && ops == p.change.ops.as_slice() {
            // `live` was `confirmed` with this change first: it stays as it is.
            Shown::Same
        } else {
            self.rebuild();
            Shown::Rebuilt
        }
    }

    /// A change the server made durable at `seq` without it being pending here, its `ops` making
    /// `doc` (`next`): into `confirmed`, and `live` again on top.
    fn advance(&mut self, doc: Value, ops: Vec<Op>, seq: Seq) -> Shown {
        self.confirmed = doc;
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
    /// answers them; the others leave the history now. `answered`: the server refused
    /// `pending[at]`; otherwise it is certain to (`doomed_by`), and is kept as dropped too if it
    /// went out. Returns what was taken out, oldest first.
    fn roll_back(&mut self, at: usize, to_the_end: bool, answered: bool) -> Vec<RolledBack> {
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
            if p.sent && (p.change.change_id != refused || !answered) {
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
