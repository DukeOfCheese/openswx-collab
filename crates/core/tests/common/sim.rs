//! What the convergence tests share: a seeded random generator, the starting document, and a
//! simulated client ([`SimClient`]: an engine, what became of its changes, and its saved state to
//! restart from) with its random turns: edits on its live document, undos, redos and snapshots. It
//! answers `name_taken` by renaming, as the app does. A part's edits touch features and variables;
//! an assembly's ([`random_assembly_edit`]) drag components (with those mated to them), re-pin
//! them to other states of the documents in its [`Catalogue`], insert and remove components and
//! mates, and make component patterns.
//! Used by the core's `tests/convergence.rs` and, through `#[path]`, by the server's socket-driven
//! convergence test.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use oswx_core::client::{Engine, Event, LocalChange, RolledBack};
use oswx_core::wire::Peer;
use oswx_core::{
    Change, ChangeEvent, ClientMsg, Op, Path, Plain, Pos, RejectCode, Rules, Seq, ServerMsg, Value,
    apply,
};
use serde_json::json;

/// The `welcome` a client `id` gets: `content` or the `changes` since its `last_seq`.
pub fn welcome(
    id: &str,
    seq: Seq,
    content: Option<Value>,
    changes: Option<Vec<ChangeEvent>>,
) -> ServerMsg {
    welcome_at(id, seq, content, changes, Format::default())
}

/// What a welcome says about the document's format and the client's.
#[derive(Clone, Copy, Debug, Default)]
pub struct Format {
    /// The document's format version.
    pub version: Option<i64>,
    /// The client may only look (its format is another).
    pub read_only: bool,
    /// The client may upgrade the document to its own, newer format.
    pub upgradable: bool,
}

/// [`welcome`], saying `format`.
pub fn welcome_at(
    id: &str,
    seq: Seq,
    content: Option<Value>,
    changes: Option<Vec<ChangeEvent>>,
    format: Format,
) -> ServerMsg {
    let user = id.split('.').next().unwrap();
    ServerMsg::Welcome {
        seq,
        project_id: "p".to_owned(),
        role: "editor".to_owned(),
        read_only: format.read_only,
        read_only_reason: format
            .read_only
            .then(|| "this file uses another format".to_owned()),
        format_version: format.version,
        upgradable: format.upgradable,
        you: Peer {
            client_id: Arc::from(id),
            user_id: user.to_owned(),
            name: user.to_owned(),
            colour: "#000000".to_owned(),
            read_only: false,
            presence: None,
            draft: None,
        },
        peers: Vec::new(),
        locks: Vec::new(),
        broken: BTreeMap::new(),
        content,
        changes,
    }
}

/// The change a `change` frame carries.
fn change_of(msg: ClientMsg) -> Change {
    match msg {
        ClientMsg::Change(change) => change,
        other => panic!("the engine sends only changes here: {other:?}"),
    }
}

/// The `(document, seq)` pins an assembly's edits may choose.
pub type Catalogue = Vec<Pin>;

/// A pin: a document and one of its states.
pub type Pin = (Arc<str>, Seq);

/// A simulated client: an engine, the ids it hands out, how its own changes ended, and its saved
/// state (a snapshot and the records of the local changes made since), to restart from.
pub struct SimClient {
    pub engine: Engine,
    /// The last frames it heard and what it did (newest last), for the message when the engine
    /// loses track of the server.
    heard: VecDeque<String>,
    next_change: u64,
    next_item: u64,
    /// The caller's clock, in milliseconds: one tick per local change.
    clock: i64,
    /// Every change this client made, in order.
    pub made: Vec<Arc<str>>,
    /// The changes it was told the server took (`accepted` events; a restart may repeat one).
    pub accepted: HashSet<Arc<str>>,
    /// The changes it was told were rolled back (refused, or dropped with a refused one).
    pub rolled_back: HashSet<Arc<str>>,
    /// The code of each refusal that rolled a change back, by change id (the last one).
    pub refusals: HashMap<Arc<str>, RejectCode>,
    /// Refusals of changes rolled back already (or settled): they give no event.
    pub late_refusals: Vec<(Arc<str>, RejectCode)>,
    /// Every change made, by id.
    changes: HashMap<Arc<str>, Change>,
    /// The message of the last refusal of each change.
    messages: HashMap<Arc<str>, String>,
    /// `name_taken` refusals answered by renaming, in all and by list.
    pub renames: usize,
    pub renames_by_list: HashMap<Arc<str>, usize>,
    /// The pins an assembly's edits choose from (empty for a part).
    pub catalogue: Catalogue,
    /// Drags made, and those refused `stale`.
    pub drags: usize,
    pub stale_drags: usize,
    /// Re-pins and component patterns made, and re-pins refused `stale`.
    pub repins: usize,
    pub stale_repins: usize,
    /// For each `rename` change, the components whose positions the changes rolled back with the
    /// refused one wrote.
    rename_may_move: HashMap<Arc<str>, HashSet<Arc<str>>>,
    pub patterns: usize,
    pub undos: usize,
    pub redos: usize,
    pub restarts: usize,
    /// Restarts from a snapshot older than a frame received: what the frames since said is lost,
    /// and changes the server answered may be pending again.
    pub lossy_restarts: usize,
    /// Changes that may be refused for what the client could not know, `id_taken` or `invalid`:
    /// - after a lossy restart, the pending changes from the first one whose answer had come
    ///   (judged again: an insert repeats its id, an undo is a second one; and a change remade
    ///   after a refusal repeats what the refused one, now perhaps taken, does);
    /// - at a welcome carrying the whole document, the pending changes that went out before it
    ///   (the answer may have been lost with the connection: applied again on that document, they
    ///   may show what the server has removed since);
    /// - those made while one of these, or a change rolled back with a `too_old` one, still
    ///   awaited its answer (a change to an item the server removed does not apply);
    /// - a known engine gap: a rename remade after an undo that restored another client's item
    ///   carries that item and is refused `invalid`.
    ///
    /// Each such refusal must still have one of those causes in the server's log ([`explained`]).
    pub tainted: HashSet<Arc<str>>,
    /// Changes rolled back with a `too_old` one whose answers are still to come.
    uncertain: HashSet<Arc<str>>,
    /// Every change rolled back with a `too_old` one: the server may have taken it anyway.
    pub too_old_rolled_back: HashSet<Arc<str>>,
    snapshot: Vec<u8>,
    records: Vec<Vec<u8>>,
    received_since_snapshot: bool,
    /// The changes whose answers (acceptance, refusal, rollback) came since the snapshot.
    answered_since_snapshot: HashSet<Arc<str>>,
    /// The changes whose frames were handed to the caller to send (on some connection).
    handed_out: HashSet<Arc<str>>,
    /// The server may refuse this client's changes `read_only`: it speaks an older format than a
    /// document someone upgraded, and some of its changes were on their way then.
    pub may_be_read_only: bool,
    /// Upgrades it made.
    pub upgrades: Vec<Arc<str>>,
    /// Changes it gave up (`discard_pending`) because the document became read-only for it.
    pub discarded: usize,
}

impl SimClient {
    /// A client that joined and got `doc` at `seq` in its welcome.
    pub fn new(id: &str, doc: Value, seq: Seq) -> SimClient {
        let mut engine = Engine::new(id, doc.clone(), seq);
        let out = engine.receive(welcome(id, seq, Some(doc), None));
        assert!(out.send.is_empty());
        SimClient {
            snapshot: engine.save(),
            engine,
            next_change: 0,
            next_item: 0,
            clock: 0,
            made: Vec::new(),
            accepted: HashSet::new(),
            rolled_back: HashSet::new(),
            refusals: HashMap::new(),
            late_refusals: Vec::new(),
            changes: HashMap::new(),
            messages: HashMap::new(),
            renames: 0,
            renames_by_list: HashMap::new(),
            catalogue: Catalogue::new(),
            drags: 0,
            stale_drags: 0,
            repins: 0,
            stale_repins: 0,
            rename_may_move: HashMap::new(),
            patterns: 0,
            undos: 0,
            redos: 0,
            restarts: 0,
            lossy_restarts: 0,
            tainted: HashSet::new(),
            uncertain: HashSet::new(),
            heard: VecDeque::new(),
            too_old_rolled_back: HashSet::new(),
            records: Vec::new(),
            received_since_snapshot: false,
            answered_since_snapshot: HashSet::new(),
            handed_out: HashSet::new(),
            may_be_read_only: false,
            upgrades: Vec::new(),
            discarded: 0,
        }
    }

    /// Moves the document to format `version`, as an app at that format does when its welcome
    /// offered it and nothing is pending: `live` with the new `version` and a key the migration
    /// adds. The frames to send; `None` when the engine does not allow it now.
    pub fn upgrade(&mut self, version: i64) -> Option<Vec<Change>> {
        if !self.engine.can_upgrade() {
            return None;
        }
        let ops = vec![
            Op::Set {
                path: path(&["version"]),
                value: Value::Int(version),
            },
            Op::Set {
                path: path(&["variables", "migrated"]),
                value: Value::Int(version),
            },
        ];
        let doc = apply(self.live(), &ops, &Rules::default(), None)
            .expect("a migration applies to live")
            .doc;
        let id = self.new_change_id();
        let lc = self
            .engine
            .upgrade(doc.clone(), version, &id, "upgrade")
            .expect("the engine allows the upgrade it said it would");
        assert_eq!(self.live(), &doc, "the upgrade shows at once");
        assert!(!self.engine.can_undo(), "an upgrade clears the history");
        self.upgrades.push(lc.change.change_id.clone());
        Some(self.made(lc))
    }

    /// What the app does with changes held on a document it may only look at: gives them up
    /// (keeping copies, which this simulation does not model). How many it gave up.
    pub fn discard(&mut self) -> usize {
        let Some((_, rolled_back)) = self.engine.discard_pending() else {
            return 0;
        };
        let n = rolled_back.len();
        self.rolled_back_now(rolled_back);
        self.discarded += n;
        n
    }

    /// `<user>.<client>`.
    pub fn id(&self) -> &str {
        self.engine.client_id()
    }

    /// A fresh item id, `<user>.<client>.<counter>`.
    pub fn new_item_id(&mut self) -> Arc<str> {
        self.next_item += 1;
        Arc::from(format!("{}.{}", self.id(), self.next_item))
    }

    fn new_change_id(&mut self) -> String {
        self.next_change += 1;
        self.clock += 1;
        format!("{}#{}", self.id(), self.next_change)
    }

    /// A local change made: kept, its record appended; the frame to send, if it went out.
    fn made(&mut self, lc: LocalChange) -> Vec<Change> {
        let pending = self.engine.resends();
        let tainted_pending = pending
            .iter()
            .any(|m| matches!(m, ClientMsg::Change(c) if self.tainted.contains(&c.change_id)));
        if tainted_pending || !self.uncertain.is_empty() {
            self.tainted.insert(lc.change.change_id.clone());
        }
        self.made.push(lc.change.change_id.clone());
        self.changes
            .insert(lc.change.change_id.clone(), lc.change.clone());
        self.records.push(lc.record);
        let send: Vec<Change> = lc.frame.map(change_of).into_iter().collect();
        self.hand_out(&send);
        send
    }

    fn hand_out(&mut self, send: &[Change]) {
        self.handed_out
            .extend(send.iter().map(|c| c.change_id.clone()));
    }

    /// Makes `ops` (on `live`) as a local change labelled `command`, through `local_change`: the
    /// frames to send.
    pub fn edit(
        &mut self,
        ops: Vec<Op>,
        reads: BTreeSet<Path>,
        command: &str,
        offline: bool,
    ) -> Vec<Change> {
        let after = apply(self.live(), &ops, &Rules::default(), None)
            .expect("an edit applies to live")
            .doc
            .to_plain();
        let made = self.made.len();
        let send = self.make(&after, reads, command, offline);
        if self.made.len() > made {
            match command {
                "drag" => self.drags += 1,
                "repin" => self.repins += 1,
                "pattern" => self.patterns += 1,
                _ => {}
            }
        }
        send
    }

    /// The change that turns `live` into `after`.
    fn make(
        &mut self,
        after: &Plain,
        reads: BTreeSet<Path>,
        command: &str,
        offline: bool,
    ) -> Vec<Change> {
        let id = self.new_change_id();
        let made = self
            .engine
            .local_change(after, reads, &id, command, offline, self.clock)
            .expect("a valid document");
        assert_eq!(&self.live().to_plain(), after, "live is what the user left");
        match made {
            Some(lc) => self.made(lc),
            None => Vec::new(),
        }
    }

    /// Undoes (or, `redo`, redoes) the newest change it can: the frames to send.
    pub fn undo(&mut self, redo: bool, offline: bool) -> Vec<Change> {
        let id = self.new_change_id();
        let shown = self.live().clone();
        let taken = if redo {
            self.engine.redo(&id, offline, self.clock)
        } else {
            self.engine.undo(&id, offline, self.clock)
        };
        let Some((ops, lc)) = taken.expect("an undo is small enough to send") else {
            return Vec::new();
        };
        let shown = apply(&shown, &ops, &Rules::default(), None)
            .expect("an undo's operations apply to what was shown")
            .doc;
        assert_eq!(shown.to_plain(), self.live().to_plain(), "undo gives live");
        if redo {
            self.redos += 1;
        } else {
            self.undos += 1;
        }
        self.made(lc)
    }

    /// Hands a server frame to the engine, checks that what it says to apply turns what the client
    /// showed into its new live document, and answers a `name_taken` by renaming. Returns the
    /// frames to send: the engine's (resends after a welcome), then any new change.
    pub fn receive(&mut self, msg: ServerMsg) -> Vec<Change> {
        self.hear(heard(&msg));
        let rejected = match &msg {
            ServerMsg::Rejected {
                change_id, code, ..
            } => Some((change_id.clone(), *code)),
            _ => None,
        };
        if let ServerMsg::Rejected {
            change_id, message, ..
        } = &msg
        {
            self.messages.insert(change_id.clone(), message.clone());
        }
        if let Some((change_id, _)) = &rejected {
            self.uncertain.remove(change_id);
            self.answered_since_snapshot.insert(change_id.clone());
        }
        self.received_since_snapshot = true;
        if let ServerMsg::Welcome {
            content: Some(_), ..
        } = &msg
        {
            // A welcome with the whole document after a connection dropped: a pending change
            // that went out on it may be in that document already (its answer was lost with the
            // connection), and is applied again on top of it, showing again what the server may
            // have removed since. Settled only when its resend is answered.
            let again: Vec<Arc<str>> = self
                .engine
                .resends()
                .into_iter()
                .map(|m| change_of(m).change_id)
                .filter(|id| self.handed_out.contains(id))
                .collect();
            self.tainted.extend(again);
        }
        let shown = self.live().clone();
        let out = self.engine.receive(msg);
        let now = self.engine.seq();
        if let Some(note) = self.heard.back_mut() {
            note.push_str(&format!(" (now at {now})"));
        }
        let shown = apply(&shown, &out.apply, &Rules::default(), None)
            .expect("what to apply applies to what was shown")
            .doc;
        assert_eq!(
            shown.to_plain(),
            self.live().to_plain(),
            "what to apply gives live"
        );
        let mut send: Vec<Change> = out.send.into_iter().map(change_of).collect();
        let mut rolled = false;
        for event in out.events {
            match event {
                Event::Welcome { .. } => {
                    // Changes dropped earlier are given up; one the server took is in the
                    // welcome.
                    self.uncertain.clear();
                }
                Event::Accepted { change_id, .. } => {
                    self.uncertain.remove(&change_id);
                    self.answered_since_snapshot.insert(change_id.clone());
                    self.accepted.insert(change_id);
                }
                Event::TooOld { rolled_back, .. } => {
                    rolled = true;
                    for r in rolled_back {
                        self.answered_since_snapshot.insert(r.change_id.clone());
                        self.uncertain.insert(r.change_id.clone());
                        self.too_old_rolled_back.insert(r.change_id.clone());
                        self.rolled_back.insert(r.change_id);
                    }
                }
                Event::Refused {
                    change_id,
                    code,
                    rolled_back,
                    ..
                } => {
                    rolled = true;
                    self.rolled_back_now(rolled_back);
                    if rejected.is_none() {
                        // Rolled back on someone else's change, ahead of the server's answer
                        // (which then comes as a late refusal).
                        self.count_stale(&change_id, code);
                        self.refusals.insert(change_id, code);
                    }
                }
                Event::NameTaken {
                    list,
                    name,
                    rolled_back,
                    before,
                } => {
                    rolled = true;
                    let moved: HashSet<Arc<str>> = rolled_back
                        .iter()
                        .filter_map(|r| self.changes.get(&r.change_id))
                        .flat_map(|c| positions_written(&c.ops))
                        .collect();
                    self.rolled_back_now(rolled_back);
                    send.extend(self.rename(&list, &name, &before, moved));
                }
                Event::Desync { reason } => {
                    let heard: Vec<&str> = self.heard.iter().map(String::as_str).collect();
                    panic!(
                        "{}: the engine lost track of the server: {reason}; it heard, oldest                          first:
{}",
                        self.id(),
                        heard.join("
")
                    )
                }
                _ => {}
            }
        }
        if let Some((change_id, code)) = rejected {
            if rolled {
                self.count_stale(&change_id, code);
                self.refusals.insert(change_id, code);
            } else {
                self.late_refusals.push((change_id, code));
            }
        }
        self.hand_out(&send);
        send
    }

    /// Counts a drag or a re-pin refused `stale`.
    fn count_stale(&mut self, change_id: &Arc<str>, code: RejectCode) {
        if code == RejectCode::Stale {
            match &*self.changes[change_id].command {
                "drag" => self.stale_drags += 1,
                "repin" => self.stale_repins += 1,
                _ => {}
            }
        }
    }

    fn rolled_back_now(&mut self, rolled_back: Vec<RolledBack>) {
        for r in rolled_back {
            self.answered_since_snapshot.insert(r.change_id.clone());
            self.rolled_back.insert(r.change_id);
        }
    }

    /// What the app does with `name_taken`: renames its own item of `list` (`features`,
    /// `components` or `mates`) called `name` in `before` (the live document before the rollback)
    /// to `<name>-<n>`, free in that list, and makes the change from the rolled back `live` to
    /// that. `moved`: the components whose positions the rolled-back changes wrote, the only ones
    /// the remade change may write ([`SimClient::check_rename_positions`]).
    pub fn rename(
        &mut self,
        list: &Arc<str>,
        name: &Arc<str>,
        before: &Value,
        moved: HashSet<Arc<str>>,
    ) -> Vec<Change> {
        let theirs: HashSet<(Arc<str>, Arc<str>)> = items(self.confirmed(), list)
            .into_iter()
            .map(|(id, _, n)| (id, n))
            .collect();
        let mine = items(before, list)
            .into_iter()
            .find(|(id, _, n)| n == name && !theirs.contains(&(id.clone(), n.clone())));
        let mut after = before.clone();
        if let Some((id, _, _)) = mine {
            let taken: HashSet<Arc<str>> = items(before, list)
                .into_iter()
                .chain(items(self.live(), list))
                .map(|(_, _, n)| n)
                .collect();
            let new: Arc<str> = (1..)
                .map(|n| Arc::from(format!("{name}-{n}")))
                .find(|n| !taken.contains(n))
                .unwrap();
            let op = Op::Set {
                path: path(&[list, &id, "name"]),
                value: Value::Str(new),
            };
            after = apply(&after, &[op], &Rules::default(), None)
                .expect("a rename applies")
                .doc;
            self.renames += 1;
            *self.renames_by_list.entry(list.clone()).or_default() += 1;
        }
        // The remade change carries no `reads`: the app works them out from what the change relies
        // on, which this simulation does not model.
        let made = self.made.len();
        let send = self.make(&after.to_plain(), BTreeSet::new(), "rename", false);
        if self.made.len() > made {
            // A known engine gap: a rename remade after an undo that restored another client's
            // item carries that item and is refused `invalid` (only an undo may insert an id that
            // is not the client's).
            let id = self.made[made].clone();
            self.rename_may_move.insert(id.clone(), moved);
            let mine = format!("{}.", self.id());
            if inserted(&self.changes[&id].ops)
                .iter()
                .any(|item| !item.starts_with(&mine))
            {
                self.tainted.insert(id);
            }
        }
        send
    }

    /// Writes a snapshot. `keep_records`: the file of records is not started anew (a crash between
    /// the two), so the tail holds records the snapshot covers.
    pub fn save(&mut self, keep_records: bool) {
        self.snapshot = self.engine.save();
        if !keep_records {
            self.records.clear();
        }
        self.received_since_snapshot = false;
        self.answered_since_snapshot.clear();
    }

    /// The app restarts: the engine comes back from the snapshot and the records since. With
    /// nothing received since the snapshot, it comes back exactly as it was.
    pub fn restart(&mut self) {
        self.hear("(restarted)".to_owned());
        let tail: Vec<&[u8]> = self.records.iter().map(Vec::as_slice).collect();
        let loaded = Engine::load_with_tail(&self.snapshot, &tail).expect("the saved state loads");
        assert_eq!(
            loaded.live(),
            &loaded.expected_live(),
            "loaded live is confirmed plus pending"
        );
        if self.received_since_snapshot {
            self.lossy_restarts += 1;
            // Pending again although answered: resent, they are judged again. So are the pending
            // changes made after the first of them, on a `live` that showed those answers (a
            // change remade after a refusal repeats what the refused one does, and that one may
            // now be taken).
            let again = loaded
                .resends()
                .into_iter()
                .map(|m| change_of(m).change_id)
                .skip_while(|id| !self.answered_since_snapshot.contains(id));
            self.tainted.extend(again);
        } else {
            assert_eq!(
                loaded.live().to_plain(),
                self.live().to_plain(),
                "{}: the restarted engine shows what it showed",
                self.id()
            );
            assert_eq!(
                loaded.resends(),
                self.engine.resends(),
                "{}: the same changes are pending",
                self.id()
            );
            assert_eq!(
                loaded.save(),
                self.engine.save(),
                "{}: the restarted engine is the one saved",
                self.id()
            );
        }
        self.engine = loaded;
        self.restarts += 1;
    }

    /// Every change made was settled (heard accepted, or rolled back).
    pub fn check_settled(&self, ctx: &str) {
        for id in &self.made {
            assert!(
                self.accepted.contains(id) || self.rolled_back.contains(id),
                "{ctx}: {}'s change {id} was neither accepted nor rolled back",
                self.id()
            );
        }
    }

    /// Positions are written only by drags, never in reply to others' changes: every component
    /// position a `rename` change writes was written by one of this client's own changes rolled
    /// back with the refused one (a rename made after a restart that lost answers: by any it rolled
    /// back, which the restart showed again).
    pub fn check_rename_positions(&self, ctx: &str) {
        for id in &self.made {
            let change = &self.changes[id];
            if &*change.command != "rename" {
                continue;
            }
            let allowed = self.rename_may_move.get(id);
            // A rename made after a restart that lost answers (tainted) may be made on a document
            // that shows again what an earlier rollback took away (the answers it lost): then it
            // writes the positions of what those rolled-back changes inserted too.
            let shown_again: HashSet<Arc<str>> = if self.tainted.contains(id) {
                self.made
                    .iter()
                    .take_while(|m| *m != id)
                    .filter(|m| self.rolled_back.contains(*m))
                    .flat_map(|m| positions_written(&self.changes[m].ops))
                    .collect()
            } else {
                HashSet::new()
            };
            for c in positions_written(&change.ops) {
                assert!(
                    allowed.is_some_and(|a| a.contains(&c)) || shown_again.contains(&c),
                    "{ctx}: {}'s rename {id} writes the position of {c}, which no change rolled \
                     back with the refused one wrote: {:?}",
                    self.id(),
                    change.ops
                );
            }
        }
    }

    /// Every refusal, of a pending change or a late one, had a reason the scenarios can give:
    /// `stale`, `dependency`, `name_taken`, `too_old`; or `id_taken` or `invalid` with a cause
    /// found in the server's `log` ([`explained`]), and, for a change still pending, only a
    /// tainted one. An undo of a change older than the history the server keeps (`keep` changes)
    /// is `invalid` too, as the room words it. Returns how many `id_taken` and `invalid` refusals
    /// there were: of pending changes, of late ones, and of undos too old.
    pub fn check_refusals(
        &self,
        ctx: &str,
        log: &[ChangeEvent],
        keep: Seq,
    ) -> (usize, usize, usize) {
        let pending = self.refusals.iter().map(|(id, code)| (id, *code, false));
        let late = self
            .late_refusals
            .iter()
            .map(|(id, code)| (id, *code, true));
        let mut odd = (0, 0, 0);
        for (id, code, late) in pending.chain(late) {
            if self.tainted.contains(id) && self.accepted.contains(id) {
                // Refused, then pending again after a restart that lost the answer, and taken
                // when it was sent again: judged again on a later head, as anything resent is.
                continue;
            }
            match code {
                RejectCode::Stale
                | RejectCode::Dependency
                | RejectCode::NameTaken
                | RejectCode::TooOld => {}
                RejectCode::ReadOnly if self.may_be_read_only => {}
                RejectCode::Invalid if undo_too_old(self.id(), &self.changes[id], log, keep) => {
                    odd.2 += 1;
                }
                RejectCode::IdTaken | RejectCode::Invalid => {
                    if late {
                        odd.1 += 1;
                    } else {
                        odd.0 += 1;
                    }
                    assert!(
                        late || self.tainted.contains(id),
                        "{ctx}: {id} was refused {code:?} ({}) for nothing the client could not \
                         know: {:?}",
                        self.messages[id],
                        self.changes[id]
                    );
                    let change = &self.changes[id];
                    assert!(
                        explained(self.id(), change, code, log),
                        "{ctx}: {id} was refused {code:?} ({}) with no cause in the log: \
                         {change:?}",
                        self.messages[id]
                    );
                }
                other => panic!("{ctx}: {id} was refused {other:?}"),
            }
        }
        odd
    }

    pub fn has_pending(&self) -> bool {
        self.engine.has_pending()
    }

    pub fn seq(&self) -> Seq {
        self.engine.seq()
    }

    pub fn live(&self) -> &Value {
        self.engine.live()
    }

    pub fn confirmed(&self) -> &Value {
        self.engine.confirmed()
    }

    pub fn expected_live(&self) -> Value {
        self.engine.expected_live()
    }

    /// The connection dropped: what the client makes now waits for the next welcome.
    /// Notes what happened, keeping the last [`HEARD`] notes.
    fn hear(&mut self, note: String) {
        if self.heard.len() == HEARD {
            self.heard.pop_front();
        }
        self.heard.push_back(note);
    }

    pub fn disconnected(&mut self) {
        self.hear("(disconnected)".to_owned());
        self.engine.disconnected();
    }

    /// The `last_seq` for a reconnect's `hello`.
    pub fn last_seq(&self) -> Option<Seq> {
        self.engine.hello_last_seq()
    }
}

/// Whether the server's `log` shows why `change` of client `me` was refused `code` (`id_taken` or
/// `invalid`) although the client could not see it coming:
///
/// - `id_taken`: an item it inserts was inserted by an accepted change (the same insert, judged
///   again after a restart, or one remade from it);
/// - `invalid`, for an undo: the undone change was never accepted (it was refused, and the undo
///   went with it), or another undo of it was accepted (an undo judged again after a restart);
/// - `invalid`, for an upgrade: an upgrade was accepted already (one judged again after a
///   restart);
/// - `invalid`, otherwise: it touches an item an accepted change removed (one taken after being
///   rolled back with a `too_old` change, or one the client showed again after a restart), or it
///   re-pins a component that a change of the same client taken after its base re-pinned already.
pub fn explained(me: &str, change: &Change, code: RejectCode, log: &[ChangeEvent]) -> bool {
    match code {
        RejectCode::IdTaken => inserted(&change.ops)
            .iter()
            .any(|id| log.iter().any(|e| inserted(&e.ops).contains(id))),
        // An upgrade judged again (after a restart) once an upgrade landed: there is no format
        // left to move to.
        RejectCode::Invalid if change.format_version.is_some() => log.iter().any(|e| {
            e.ops
                .iter()
                .any(|op| matches!(op, Op::Set { path, .. } if path.len() == 1 && &*path[0] == "version"))
        }),
        // A change remade after `name_taken` from the document as it was before the rollback: an
        // undo among the rolled-back changes may have brought back an item another client made,
        // and only an undo may insert an id that is not this client's.
        RejectCode::Invalid
            if change.undo_of.is_none()
                && &*change.command == "rename"
                && inserted(&change.ops)
                    .iter()
                    .any(|id| !id.starts_with(&format!("{me}."))) =>
        {
            true
        }
        RejectCode::Invalid => {
            if let Some(target) = &change.undo_of {
                let accepted = log
                    .iter()
                    .any(|e| &*e.client_id == me && e.change_id == *target);
                let undone = log.iter().any(|e| {
                    &*e.client_id == me
                        && e.undo_of.as_ref() == Some(target)
                        && e.change_id != change.change_id
                });
                if !accepted || undone {
                    return true;
                }
            }
            let removed = touched(&change.ops).iter().any(|id| {
                log.iter().any(|e| {
                    e.ops
                        .iter()
                        .any(|op| matches!(op, Op::Remove { id: gone, .. } if gone == id))
                })
            });
            // A re-pin of a component whose `ref` an earlier change of the same client re-pinned:
            // the server does not count a client's own earlier writes as conflicts (the later
            // change is taken to have seen them), but this one was made on a document that did
            // not show them (their answer lost to a restart, or the change rolled back before
            // its answer came), so it unsets a `version` already gone, or writes one field of a
            // pin whose other fields now name another document.
            let pins = pinned(&change.ops);
            removed
                || log.iter().any(|e| {
                    &*e.client_id == me
                        && e.change_id != change.change_id
                        && e.seq > change.base
                        && pinned(&e.ops).iter().any(|id| pins.contains(id))
                })
        }
        _ => false,
    }
}

/// Whether `change` is an undo of a change of `me` whose seq the history kept by the server (`keep`
/// changes, as of the head the `log` reaches) no longer covers: the room refuses it `invalid`
/// ("too old to take back"), not `too_old`. (An undo of a change the history still covers, judged
/// from an older base, is `too_old`.)
pub fn undo_too_old(me: &str, change: &Change, log: &[ChangeEvent], keep: Seq) -> bool {
    let Some(target) = &change.undo_of else {
        return false;
    };
    log.iter()
        .find(|e| &*e.client_id == me && e.change_id == *target)
        .is_some_and(|e| e.seq + keep <= log.len() as Seq)
}

/// The ids of the items `ops` insert.
fn inserted(ops: &[Op]) -> Vec<Arc<str>> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Insert { item, .. } => match item.at(&["id"]) {
                Some(Value::Str(id)) => Some(id.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The ids of the items (features, components, mates) `ops` write in, move or remove.
fn touched(ops: &[Op]) -> Vec<Arc<str>> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Set { path, .. } | Op::Unset { path } => {
                (path.len() >= 2 && LISTS.contains(&&*path[0])).then(|| path[1].clone())
            }
            Op::Move { id, .. } | Op::Remove { id, .. } => Some(id.clone()),
            Op::Insert { .. } => None,
        })
        .collect()
}

/// The ids of the components whose `ref` (or a field of it) `ops` write.
fn pinned(ops: &[Op]) -> Vec<Arc<str>> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Set { path, .. } | Op::Unset { path } => {
                (path.len() >= 3 && is_components(&path[..1]) && &*path[2] == "ref")
                    .then(|| path[1].clone())
            }
            _ => None,
        })
        .collect()
}

/// The components whose position (`x`) `ops` write: a `set` or `unset` of `components/<id>/x`, of
/// the whole component, or an insert of one.
pub fn positions_written(ops: &[Op]) -> HashSet<Arc<str>> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Set { path, .. } | Op::Unset { path } => (path.len() >= 2
                && is_components(&path[..1])
                && (path.len() == 2 || &*path[2] == "x"))
                .then(|| path[1].clone()),
            Op::Insert { list, item, .. } if is_components(list) => str_at(item, &["id"]),
            _ => None,
        })
        .collect()
}

/// Whether `ops`, a re-pin's, keep every pin's document: they write `ref` fields, but neither
/// `ref/document` nor a whole `ref`.
pub fn same_document_repin(ops: &[Op]) -> bool {
    let mut any = false;
    for op in ops {
        let (Op::Set { path, .. } | Op::Unset { path }) = op else {
            continue;
        };
        if path.len() >= 3 && is_components(&path[..1]) && &*path[2] == "ref" {
            any = true;
            if path.len() == 3 || &*path[3] == "document" {
                return false;
            }
        }
    }
    any
}

/// Names are unique within each of [`LISTS`] in `doc`.
pub fn check_unique_names(doc: &Value, ctx: &str) {
    for list in LISTS {
        let names: Vec<Arc<str>> = items(doc, list).into_iter().map(|(_, _, n)| n).collect();
        let distinct: HashSet<&Arc<str>> = names.iter().collect();
        assert_eq!(
            distinct.len(),
            names.len(),
            "{ctx}: names in {list} are unique: {names:?}"
        );
    }
}

/// A restart: half the time the app wrote a snapshot just before (nothing is lost), otherwise it
/// comes back from whatever snapshot it last wrote.
/// How many notes of what it heard a client keeps.
const HEARD: usize = 40;

/// A frame, briefly: its kind, and the seq and change id it carries.
fn heard(msg: &ServerMsg) -> String {
    match msg {
        ServerMsg::Welcome {
            seq,
            content,
            changes,
            ..
        } => {
            let changes: Vec<Seq> = changes.iter().flatten().map(|e| e.seq).collect();
            format!(
                "welcome seq {seq} content {} changes {changes:?}",
                content.is_some()
            )
        }
        ServerMsg::Accepted { change_id, seq } => format!("accepted {change_id} seq {seq}"),
        ServerMsg::Rejected {
            change_id, code, ..
        } => format!("rejected {change_id} {code:?}"),
        ServerMsg::Change(e) => format!("change seq {} {} by {}", e.seq, e.change_id, e.client_id),
        other => format!("{:?}", std::mem::discriminant(other)),
    }
}

pub fn random_restart(rng: &mut Rng, client: &mut SimClient) {
    if rng.chance(0.5) {
        client.save(rng.chance(0.3));
    }
    client.restart();
}

/// One client's turn: now and then a snapshot, then up to two local changes (edits, now and then
/// an undo or a redo). Returns the frames to send (dropped by the caller while offline).
pub fn random_turn(rng: &mut Rng, client: &mut SimClient, offline: bool) -> Vec<Change> {
    if rng.chance(0.25) {
        client.save(rng.chance(0.3));
    }
    let mut send = Vec::new();
    for _ in 0..rng.below(3) {
        let roll = rng.unit();
        send.extend(if roll < 0.1 {
            client.undo(false, offline)
        } else if roll < 0.15 {
            client.undo(true, offline)
        } else {
            let (ops, reads, command) = random_edit(rng, client);
            client.edit(ops, reads, command, offline)
        });
    }
    send
}

/// A small seeded generator (SplitMix64), so that a run is the same on every machine and the
/// crates need no extra dependency.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n`; `n` > 0.
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    /// Uniform in [0, 1).
    pub fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    pub fn chance(&mut self, p: f64) -> bool {
        self.unit() < p
    }
}

fn to_plain(j: serde_json::Value) -> Plain {
    match j {
        serde_json::Value::Null => Plain::Nil,
        serde_json::Value::Bool(b) => Plain::Boolean(b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => Plain::from(i),
            None => Plain::F64(n.as_f64().unwrap()),
        },
        serde_json::Value::String(s) => Plain::from(s),
        serde_json::Value::Array(a) => Plain::Array(a.into_iter().map(to_plain).collect()),
        serde_json::Value::Object(o) => Plain::Map(
            o.into_iter()
                .map(|(k, v)| (Plain::from(k), to_plain(v)))
                .collect(),
        ),
    }
}

fn load(j: serde_json::Value) -> Value {
    Value::from_plain(&to_plain(j)).unwrap()
}

fn path(segments: &[&str]) -> Path {
    segments.iter().map(|s| Arc::from(*s)).collect()
}

/// The starting document, as JSON. (The server drops its `name` when the document is created: a
/// client there starts from the welcome.)
pub fn initial_json() -> serde_json::Value {
    json!({
        "name": "Part1",
        "variables": {"x": 1, "y": 2},
        "features": [
            {"id": "f1", "name": "Sketch1", "type": "Sketch", "params": {"a": 1, "b": 2}},
            {"id": "f2", "name": "Extrude1", "type": "Extrude", "params": {"a": 3, "b": 4}},
            {"id": "f3", "name": "Fillet1", "type": "Fillet", "params": {"a": 5}},
        ],
    })
}

/// The starting document.
pub fn initial() -> Value {
    load(initial_json())
}

/// The lists whose items have names unique within the list (`Rules::openswx`).
pub const LISTS: [&str; 3] = ["features", "components", "mates"];

/// The features of a document: (id, position, name), in order.
pub fn features(doc: &Value) -> Vec<(Arc<str>, Pos, Arc<str>)> {
    items(doc, "features")
}

/// The items of the keyed list `list` of a document: (id, position, name), in order.
pub fn items(doc: &Value, list: &str) -> Vec<(Arc<str>, Pos, Arc<str>)> {
    let Some(Value::Keyed(list)) = doc.at(&[list]) else {
        return Vec::new();
    };
    list.iter()
        .map(|(id, pos, item)| {
            let name = match item.at(&["name"]) {
                Some(Value::Str(s)) => s.clone(),
                _ => Arc::from(""),
            };
            (id.clone(), pos.clone(), name)
        })
        .collect()
}

/// A position in a random gap between the given positions (any order, repeats allowed).
fn random_pos(rng: &mut Rng, positions: impl Iterator<Item = Pos>) -> Pos {
    let distinct: Vec<Pos> = positions.collect::<BTreeSet<_>>().into_iter().collect();
    let gap = rng.below(distinct.len() + 1);
    Pos::between(gap.checked_sub(1).map(|i| &distinct[i]), distinct.get(gap))
}

/// The first of `Sketch1`, `Sketch2`, ... (for `kind` Sketch) that no feature of `doc` has.
fn free_name(doc: &Value, kind: &str) -> Arc<str> {
    free_names(doc, "features", kind, 1).remove(0)
}

/// The first `n` of `<prefix>1`, `<prefix>2`, ... that no item of `list` in `doc` has.
fn free_names(doc: &Value, list: &str, prefix: &str, n: usize) -> Vec<Arc<str>> {
    let taken: HashSet<Arc<str>> = items(doc, list).into_iter().map(|(_, _, n)| n).collect();
    (1..)
        .map(|i| Arc::from(format!("{prefix}{i}")))
        .filter(|name| !taken.contains(name))
        .take(n)
        .collect()
}

fn feature_path(id: &str, rest: &[&str]) -> Path {
    let mut p = path(&["features", id]);
    p.extend(rest.iter().map(|s| Arc::from(*s)));
    p
}

/// A random edit of the client's live document: its operations, what it reads and its command
/// label (`edit` for a part's; an assembly's, one with a `components` keyed list, are
/// [`random_assembly_edit`]'s). Edits cluster on a few features and fields so that clients get in
/// each other's way.
pub fn random_edit(
    rng: &mut Rng,
    client: &mut SimClient,
) -> (Vec<Op>, BTreeSet<Path>, &'static str) {
    if matches!(client.live().at(&["components"]), Some(Value::Keyed(_))) {
        return random_assembly_edit(rng, client);
    }
    let live = client.live().clone();
    let feats = features(&live);
    let pick = |rng: &mut Rng| feats[rng.below(feats.len())].0.clone();
    let roll = rng.unit();
    let kinds = ["Sketch", "Extrude", "Fillet"];
    if feats.len() < 2 || (0.55..0.7).contains(&roll) {
        // Insert a feature, now and then one that refers to another.
        let id = client.new_item_id();
        let kind = kinds[rng.below(kinds.len())];
        let mut reads = BTreeSet::new();
        let mut item =
            json!({"id": &*id, "name": &*free_name(&live, kind), "type": kind, "params": {"a": 0}});
        if !feats.is_empty() && rng.chance(0.5) {
            let other = pick(rng);
            item["ref"] = json!(&*other);
            reads.insert(path(&["features", &other]));
        }
        let pos = random_pos(rng, feats.iter().map(|(_, p, _)| p.clone()));
        let op = Op::Insert {
            list: path(&["features"]),
            item: load(item),
            pos,
        };
        return (vec![op], reads, "edit");
    }
    let ops = if roll < 0.45 {
        // Set a parameter, sometimes suppressing the feature in the same change.
        let id = pick(rng);
        let key = ["a", "b"][rng.below(2)];
        let mut ops = vec![Op::Set {
            path: feature_path(&id, &["params", key]),
            value: Value::Int(rng.below(10) as i64),
        }];
        if rng.chance(0.2) {
            ops.push(Op::Set {
                path: feature_path(&id, &["suppressed"]),
                value: Value::Bool(rng.chance(0.5)),
            });
        }
        ops
    } else if roll < 0.55 {
        // Rename to a free name.
        let id = pick(rng);
        let kind = kinds[rng.below(kinds.len())];
        vec![Op::Set {
            path: feature_path(&id, &["name"]),
            value: Value::Str(free_name(&live, kind)),
        }]
    } else if roll < 0.8 && feats.len() >= 3 {
        vec![Op::Remove {
            list: path(&["features"]),
            id: pick(rng),
        }]
    } else if roll < 0.9 {
        let id = pick(rng);
        let others = feats
            .iter()
            .filter(|(f, _, _)| *f != id)
            .map(|(_, p, _)| p.clone());
        let pos = random_pos(rng, others);
        vec![Op::Move {
            list: path(&["features"]),
            id,
            pos,
        }]
    } else {
        let var = ["x", "y", "z"][rng.below(3)];
        vec![Op::Set {
            path: path(&["variables", var]),
            value: Value::Int(rng.below(100) as i64),
        }]
    };
    (ops, BTreeSet::new(), "edit")
}

/// An assembly's starting document, as JSON: no features, three components (`k1`, fixed, and `k2`
/// and `k3`) pinned to the first three pins of `catalogue` (round again when it holds fewer), at
/// float positions, and one mate `m1` joining `k1` and `k2`. Mates name components by id here
/// (rewriting names in mates after a rename is the app's).
pub fn initial_assembly_json(catalogue: &Catalogue) -> serde_json::Value {
    let pin = |i: usize| {
        let (document, seq) = &catalogue[i % catalogue.len()];
        json!({"document": &**document, "seq": seq, "version": "Rev A"})
    };
    json!({
        "features": [],
        "components": [
            {"id": "k1", "name": "Base1", "fixed": true, "x": 0.5, "ref": pin(0)},
            {"id": "k2", "name": "Bracket1", "fixed": false, "x": 10.5, "ref": pin(1)},
            {"id": "k3", "name": "Bracket2", "fixed": false, "x": 20.5, "ref": pin(2)},
        ],
        "mates": [
            {"id": "m1", "name": "Coincident1", "type": "Coincident", "a": "k1", "b": "k2"},
        ],
    })
}

/// [`initial_assembly_json`] as a document.
pub fn initial_assembly(catalogue: &Catalogue) -> Value {
    load(initial_assembly_json(catalogue))
}

/// A component of an assembly, as the edits see it.
struct Component {
    id: Arc<str>,
    pos: Pos,
    x: f64,
    fixed: bool,
    /// Its `ref`, whole, and the pin in it.
    reference: Option<Value>,
    pin: Option<Pin>,
    /// The pattern (feature id) that made it.
    derived: Option<Arc<str>>,
}

fn str_at(v: &Value, path: &[&str]) -> Option<Arc<str>> {
    match v.at(path) {
        Some(Value::Str(s)) => Some(s.clone()),
        _ => None,
    }
}

fn components(doc: &Value) -> Vec<Component> {
    let Some(Value::Keyed(list)) = doc.at(&["components"]) else {
        return Vec::new();
    };
    list.iter()
        .map(|(id, pos, c)| {
            let pin = match (c.at(&["ref", "document"]), c.at(&["ref", "seq"])) {
                (Some(Value::Str(d)), Some(Value::Int(s))) => Some((d.clone(), *s as Seq)),
                _ => None,
            };
            Component {
                id: id.clone(),
                pos: pos.clone(),
                x: match c.at(&["x"]) {
                    Some(Value::Float(x)) => *x,
                    Some(Value::Int(x)) => *x as f64,
                    _ => 0.0,
                },
                fixed: c.at(&["fixed"]) == Some(&Value::Bool(true)),
                reference: c.at(&["ref"]).cloned(),
                pin,
                derived: str_at(c, &["derived", "pattern"]),
            }
        })
        .collect()
}

/// Each component of an assembly with the pin (`(document, seq)`) its `ref` holds.
pub fn pins(doc: &Value) -> Vec<(Arc<str>, Option<Pin>)> {
    components(doc).into_iter().map(|c| (c.id, c.pin)).collect()
}

/// Every pin of `doc` is one a client chose: a state in `catalogue`, never one made of two
/// re-pins (the conflict rule takes a component's `ref` whole, and the engine never shows a pending
/// re-pin's fields over someone else's re-pin of the same component).
pub fn check_pins(doc: &Value, catalogue: &Catalogue, ctx: &str) {
    for (id, pin) in pins(doc) {
        assert!(
            pin.as_ref().is_some_and(|p| catalogue.contains(p)),
            "{ctx}: component {id} has the pin {pin:?}"
        );
    }
}

/// A mate of an assembly: its id, position and the two components it names.
type Mate = (Arc<str>, Pos, Option<Arc<str>>, Option<Arc<str>>);

fn mates(doc: &Value) -> Vec<Mate> {
    let Some(Value::Keyed(list)) = doc.at(&["mates"]) else {
        return Vec::new();
    };
    list.iter()
        .map(|(id, pos, m)| {
            (
                id.clone(),
                pos.clone(),
                str_at(m, &["a"]),
                str_at(m, &["b"]),
            )
        })
        .collect()
}

/// The component patterns of an assembly: (feature id, seed, count).
fn patterns(doc: &Value) -> Vec<(Arc<str>, Option<Arc<str>>, i64)> {
    let Some(Value::Keyed(list)) = doc.at(&["features"]) else {
        return Vec::new();
    };
    list.iter()
        .filter(|(_, _, f)| str_at(f, &["type"]).as_deref() == Some("ComponentPattern"))
        .map(|(id, _, f)| {
            let count = match f.at(&["count"]) {
                Some(Value::Int(n)) => *n,
                _ => 1,
            };
            (id.clone(), str_at(f, &["seed"]), count)
        })
        .collect()
}

fn component_path(id: &str, rest: &[&str]) -> Path {
    let mut p = path(&["components", id]);
    p.extend(rest.iter().map(|s| Arc::from(*s)));
    p
}

/// The first position of a component after `at`: new instances go between, so that no two
/// components share a position (two that did could be put in order by a later diff with a `Move`,
/// tying unrelated changes together).
fn next_pos(doc: &Value, at: &Pos) -> Option<Pos> {
    components(doc)
        .into_iter()
        .map(|c| c.pos)
        .filter(|p| p > at)
        .min()
}

/// The insert of a pattern instance: a component `name` carrying `reference` at `x`, made by the
/// pattern `pattern`, at `pos`.
fn instance(
    client: &mut SimClient,
    name: &str,
    reference: &Value,
    x: f64,
    pattern: &str,
    pos: Pos,
) -> Op {
    let id = client.new_item_id();
    let mut item = load(json!({"id": &*id, "name": name, "fixed": false, "x": x,
                               "derived": {"pattern": pattern}}));
    if let Value::Map(m) = &mut item {
        m.insert(Arc::from("ref"), reference.clone());
    }
    Op::Insert {
        list: path(&["components"]),
        item,
        pos,
    }
}

/// An edit: its operations, what it reads and its command label.
type Edit = (Vec<Op>, BTreeSet<Path>, &'static str);

/// A random edit of an assembly (a client whose live document has a `components` keyed list): its
/// operations, what it reads and its command label.
///
/// - `drag`: a component and every component joined to it through mates (fixed ones and pattern
///   instances stay where they are), all moved by one delta, in one change.
/// - `repin`: every component with the same pin as a random one, set to another pin of the
///   catalogue (its `version` dropped). The change carries only the fields of each `ref` that
///   differ (a re-pin to another state of the same document writes only `ref/seq`), and two
///   re-pins of one component conflict whichever fields they write.
/// - `insert_component` (a free `Bracket<n>`, a catalogue pin), `remove_component` (one that no
///   mate or pattern names, not fixed and not a pattern instance).
/// - `insert_mate`: a free `Coincident<n>` joining two components, reading both.
/// - `pattern`: a `ComponentPattern` feature (`LocalPattern<n>`) on a seed, with `count - 1`
///   instances carrying the seed's `ref` at `seed.x + i`, reading the seed; `pattern_count` sets a
///   pattern's `count`, inserting or removing instances to match.
pub fn random_assembly_edit(rng: &mut Rng, client: &mut SimClient) -> Edit {
    let live = client.live().clone();
    let roll = rng.unit();
    let chosen = if components(&live).len() < 3 {
        None
    } else if roll < 0.4 {
        drag(rng, &live)
    } else if roll < 0.5 {
        repin(rng, client, &live)
    } else if roll < 0.6 {
        remove_component(rng, &live)
    } else if roll < 0.72 {
        insert_mate(rng, client, &live)
    } else if roll < 0.8 {
        pattern(rng, client, &live)
    } else if roll < 0.87 {
        pattern_count(rng, client, &live)
    } else {
        None
    };
    chosen.unwrap_or_else(|| insert_component(rng, client, &live))
}

fn is_components(list: &[Arc<str>]) -> bool {
    list.len() == 1 && &*list[0] == "components"
}

fn drag(rng: &mut Rng, live: &Value) -> Option<Edit> {
    let movable: BTreeMap<Arc<str>, f64> = components(live)
        .into_iter()
        .filter(|c| !c.fixed && c.derived.is_none())
        .map(|c| (c.id, c.x))
        .collect();
    if movable.is_empty() {
        return None;
    }
    let first = movable
        .keys()
        .nth(rng.below(movable.len()))
        .unwrap()
        .clone();
    let joins = mates(live);
    let mut group = BTreeSet::from([first.clone()]);
    let mut todo = vec![first];
    while let Some(c) = todo.pop() {
        for (_, _, a, b) in &joins {
            let other = match (a, b) {
                (Some(a), Some(b)) if *a == c => b,
                (Some(a), Some(b)) if *b == c => a,
                _ => continue,
            };
            if movable.contains_key(other) && group.insert(other.clone()) {
                todo.push(other.clone());
            }
        }
    }
    let step = 0.5 * (1 + rng.below(6)) as f64;
    let delta = if rng.chance(0.5) { step } else { -step };
    let ops = group
        .iter()
        .map(|id| Op::Set {
            path: component_path(id, &["x"]),
            value: Value::Float(movable[id] + delta),
        })
        .collect();
    Some((ops, BTreeSet::new(), "drag"))
}

fn repin(rng: &mut Rng, client: &SimClient, live: &Value) -> Option<Edit> {
    let comps: Vec<Component> = components(live)
        .into_iter()
        .filter(|c| c.pin.is_some())
        .collect();
    if comps.is_empty() {
        return None;
    }
    let old = comps[rng.below(comps.len())].pin.clone().unwrap();
    let others: Vec<&Pin> = client.catalogue.iter().filter(|p| **p != old).collect();
    if others.is_empty() {
        return None;
    }
    let (document, seq) = others[rng.below(others.len())];
    let reference = load(json!({"document": &**document, "seq": seq}));
    let ops = comps
        .iter()
        .filter(|c| c.pin.as_ref() == Some(&old))
        .map(|c| Op::Set {
            path: component_path(&c.id, &["ref"]),
            value: reference.clone(),
        })
        .collect();
    Some((ops, BTreeSet::new(), "repin"))
}

fn insert_component(rng: &mut Rng, client: &mut SimClient, live: &Value) -> Edit {
    let id = client.new_item_id();
    let name = free_names(live, "components", "Bracket", 1).remove(0);
    let (document, seq) = client.catalogue[rng.below(client.catalogue.len())].clone();
    let x = 0.5 * rng.below(60) as f64;
    let item = json!({"id": &*id, "name": &*name, "fixed": false, "x": x,
                      "ref": {"document": &*document, "seq": seq}});
    let pos = random_pos(rng, components(live).into_iter().map(|c| c.pos));
    let op = Op::Insert {
        list: path(&["components"]),
        item: load(item),
        pos,
    };
    (vec![op], BTreeSet::new(), "insert_component")
}

fn remove_component(rng: &mut Rng, live: &Value) -> Option<Edit> {
    let named: HashSet<Arc<str>> = mates(live)
        .into_iter()
        .flat_map(|(_, _, a, b)| [a, b])
        .flatten()
        .chain(patterns(live).into_iter().filter_map(|(_, seed, _)| seed))
        .collect();
    let free: Vec<Arc<str>> = components(live)
        .into_iter()
        .filter(|c| !c.fixed && c.derived.is_none() && !named.contains(&c.id))
        .map(|c| c.id)
        .collect();
    if free.is_empty() {
        return None;
    }
    let op = Op::Remove {
        list: path(&["components"]),
        id: free[rng.below(free.len())].clone(),
    };
    Some((vec![op], BTreeSet::new(), "remove_component"))
}

fn insert_mate(rng: &mut Rng, client: &mut SimClient, live: &Value) -> Option<Edit> {
    let comps = components(live);
    if comps.len() < 2 {
        return None;
    }
    let a = rng.below(comps.len());
    let b = (a + 1 + rng.below(comps.len() - 1)) % comps.len();
    let (a, b) = (comps[a].id.clone(), comps[b].id.clone());
    let id = client.new_item_id();
    let name = free_names(live, "mates", "Coincident", 1).remove(0);
    let item = json!({"id": &*id, "name": &*name, "type": "Coincident", "a": &*a, "b": &*b});
    let pos = random_pos(rng, mates(live).into_iter().map(|m| m.1));
    let op = Op::Insert {
        list: path(&["mates"]),
        item: load(item),
        pos,
    };
    let reads = BTreeSet::from([path(&["components", &a]), path(&["components", &b])]);
    Some((vec![op], reads, "insert_mate"))
}

fn pattern(rng: &mut Rng, client: &mut SimClient, live: &Value) -> Option<Edit> {
    let seeds: Vec<Component> = components(live)
        .into_iter()
        .filter(|c| c.derived.is_none() && c.reference.is_some())
        .collect();
    if seeds.is_empty() {
        return None;
    }
    let seed = &seeds[rng.below(seeds.len())];
    let count = 2 + rng.below(2);
    let fid = client.new_item_id();
    let name = free_name(live, "LocalPattern");
    let feature = json!({"id": &*fid, "type": "ComponentPattern", "name": &*name,
                         "seed": &*seed.id, "count": count});
    let mut ops = vec![Op::Insert {
        list: path(&["features"]),
        item: load(feature),
        pos: random_pos(rng, features(live).into_iter().map(|f| f.1)),
    }];
    let reference = seed.reference.clone().unwrap();
    let mut at = seed.pos.clone();
    let next = next_pos(live, &at);
    for (i, name) in free_names(live, "components", "Bracket", count - 1)
        .iter()
        .enumerate()
    {
        at = Pos::between(Some(&at), next.as_ref());
        let x = seed.x + (i + 1) as f64;
        ops.push(instance(client, name, &reference, x, &fid, at.clone()));
    }
    let reads = BTreeSet::from([path(&["components", &seed.id])]);
    Some((ops, reads, "pattern"))
}

fn pattern_count(rng: &mut Rng, client: &mut SimClient, live: &Value) -> Option<Edit> {
    let all = patterns(live);
    if all.is_empty() {
        return None;
    }
    let (fid, seed, count) = all[rng.below(all.len())].clone();
    let counts: Vec<i64> = (1..=4).filter(|n| *n != count).collect();
    let new = counts[rng.below(counts.len())];
    let comps = components(live);
    let seed = seed.and_then(|s| comps.iter().find(|c| c.id == s));
    let instances: Vec<&Component> = comps
        .iter()
        .filter(|c| c.derived.as_ref() == Some(&fid))
        .collect();
    let target = (new - 1) as usize;
    let mut ops = vec![Op::Set {
        path: path(&["features", &fid, "count"]),
        value: Value::Int(new),
    }];
    if instances.len() > target {
        ops.extend(instances[target..].iter().map(|c| Op::Remove {
            list: path(&["components"]),
            id: c.id.clone(),
        }));
    } else if instances.len() < target {
        // New instances copy the seed: with the seed gone there is nothing to copy.
        let seed = seed?;
        let reference = seed.reference.clone()?;
        let names = free_names(live, "components", "Bracket", target - instances.len());
        let mut at = instances.last().map_or(seed.pos.clone(), |c| c.pos.clone());
        let next = next_pos(live, &at);
        for (i, name) in names.iter().enumerate() {
            at = Pos::between(Some(&at), next.as_ref());
            let x = seed.x + (instances.len() + i + 1) as f64;
            ops.push(instance(client, name, &reference, x, &fid, at.clone()));
        }
    }
    let reads = seed
        .map(|s| BTreeSet::from([path(&["components", &s.id])]))
        .unwrap_or_default();
    Some((ops, reads, "pattern_count"))
}
