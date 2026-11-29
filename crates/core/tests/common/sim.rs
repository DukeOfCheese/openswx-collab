//! What the convergence tests share: a seeded random generator, the starting document, and a
//! simulated client ([`SimClient`]: an engine, what became of its changes, and its saved state to
//! restart from) with its random turns: edits on its live document, undos, redos and snapshots. It
//! answers `name_taken` by renaming, as the app does.
//! Used by the core's `tests/convergence.rs` and, through `#[path]`, by the server's socket-driven
//! convergence test.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use oswx_core::client::{Engine, Event, LocalChange};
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
    let user = id.split('.').next().unwrap();
    ServerMsg::Welcome {
        seq,
        project_id: "p".to_owned(),
        role: "editor".to_owned(),
        read_only: false,
        read_only_reason: None,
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

/// A simulated client: an engine, the ids it hands out, how its own changes ended, and its saved
/// state (a snapshot and the records of the local changes made since), to restart from.
pub struct SimClient {
    pub engine: Engine,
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
    /// The codes of refusals of changes rolled back already (or settled): they give no event.
    pub late_refusals: Vec<RejectCode>,
    /// `name_taken` refusals answered by renaming.
    pub renames: usize,
    pub undos: usize,
    pub redos: usize,
    pub restarts: usize,
    /// Restarts from a snapshot older than a frame received: what the frames since said is lost,
    /// and changes the server answered may be pending again.
    pub lossy_restarts: usize,
    /// Changes that may be refused for what the client could not know, `id_taken` or `invalid`:
    /// those pending again after a lossy restart (judged again, an insert repeats its id, an undo
    /// is a second one), and those made while one of them, or a change rolled back with a
    /// `too_old` one, still awaited its answer (the server may have taken it: a change to an item
    /// it removed does not apply).
    pub tainted: HashSet<Arc<str>>,
    /// Changes rolled back with a `too_old` one whose answers are still to come.
    uncertain: HashSet<Arc<str>>,
    /// Every change rolled back with a `too_old` one: the server may have taken it anyway.
    pub too_old_rolled_back: HashSet<Arc<str>>,
    snapshot: Vec<u8>,
    records: Vec<Vec<u8>>,
    received_since_snapshot: bool,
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
            renames: 0,
            undos: 0,
            redos: 0,
            restarts: 0,
            lossy_restarts: 0,
            tainted: HashSet::new(),
            uncertain: HashSet::new(),
            too_old_rolled_back: HashSet::new(),
            records: Vec::new(),
            received_since_snapshot: false,
        }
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
        self.records.push(lc.record);
        lc.frame.map(change_of).into_iter().collect()
    }

    /// Makes `ops` (on `live`) as a local change, through `local_change`: the frames to send.
    pub fn edit(&mut self, ops: Vec<Op>, reads: BTreeSet<Path>, offline: bool) -> Vec<Change> {
        let after = apply(self.live(), &ops, &Rules::default(), None)
            .expect("an edit applies to live")
            .doc
            .to_plain();
        self.make(&after, reads, "edit", offline)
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
        let Some((ops, lc)) = taken else {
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
        let rejected = match &msg {
            ServerMsg::Rejected {
                change_id, code, ..
            } => Some((change_id.clone(), *code)),
            _ => None,
        };
        if let Some((change_id, _)) = &rejected {
            self.uncertain.remove(change_id);
        }
        self.received_since_snapshot = true;
        let shown = self.live().clone();
        let out = self.engine.receive(msg);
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
                    self.accepted.insert(change_id);
                }
                Event::TooOld { rolled_back, .. } => {
                    rolled = true;
                    for r in rolled_back {
                        self.uncertain.insert(r.change_id.clone());
                        self.too_old_rolled_back.insert(r.change_id.clone());
                        self.rolled_back.insert(r.change_id);
                    }
                }
                Event::Refused { rolled_back, .. } => {
                    rolled = true;
                    self.rolled_back
                        .extend(rolled_back.into_iter().map(|r| r.change_id));
                }
                Event::NameTaken {
                    name,
                    rolled_back,
                    before,
                } => {
                    rolled = true;
                    self.rolled_back
                        .extend(rolled_back.into_iter().map(|r| r.change_id));
                    send.extend(self.rename(&name, &before));
                }
                _ => {}
            }
        }
        if let Some((change_id, code)) = rejected {
            if rolled {
                self.refusals.insert(change_id, code);
            } else {
                self.late_refusals.push(code);
            }
        }
        send
    }

    /// What the app does with `name_taken`: renames its own feature called `name` in `before` (the
    /// live document before the rollback) to `<name>-<n>`, and makes the change from the rolled
    /// back `live` to that.
    fn rename(&mut self, name: &Arc<str>, before: &Value) -> Vec<Change> {
        let theirs: HashSet<(Arc<str>, Arc<str>)> = features(self.confirmed())
            .into_iter()
            .map(|(id, _, n)| (id, n))
            .collect();
        let mine = features(before)
            .into_iter()
            .find(|(id, _, n)| n == name && !theirs.contains(&(id.clone(), n.clone())));
        let mut after = before.clone();
        if let Some((id, _, _)) = mine {
            let taken: HashSet<Arc<str>> = features(before)
                .into_iter()
                .chain(features(self.live()))
                .map(|(_, _, n)| n)
                .collect();
            let new: Arc<str> = (1..)
                .map(|n| Arc::from(format!("{name}-{n}")))
                .find(|n| !taken.contains(n))
                .unwrap();
            let op = Op::Set {
                path: feature_path(&id, &["name"]),
                value: Value::Str(new),
            };
            after = apply(&after, &[op], &Rules::default(), None)
                .expect("a rename applies")
                .doc;
            self.renames += 1;
        }
        self.make(&after.to_plain(), BTreeSet::new(), "rename", false)
    }

    /// Writes a snapshot. `keep_records`: the file of records is not started anew (a crash between
    /// the two), so the tail holds records the snapshot covers.
    pub fn save(&mut self, keep_records: bool) {
        self.snapshot = self.engine.save();
        if !keep_records {
            self.records.clear();
        }
        self.received_since_snapshot = false;
    }

    /// The app restarts: the engine comes back from the snapshot and the records since. With
    /// nothing received since the snapshot, it comes back exactly as it was.
    pub fn restart(&mut self) {
        let tail: Vec<&[u8]> = self.records.iter().map(Vec::as_slice).collect();
        let loaded = Engine::load_with_tail(&self.snapshot, &tail).expect("the saved state loads");
        assert_eq!(
            loaded.live(),
            &loaded.expected_live(),
            "loaded live is confirmed plus pending"
        );
        if self.received_since_snapshot {
            self.lossy_restarts += 1;
            self.tainted
                .extend(loaded.resends().into_iter().map(|m| change_of(m).change_id));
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

    /// Whether a refusal `code` of change `id` is one the scenarios can give: `id_taken` and
    /// `invalid` only for a tainted change.
    pub fn expected_refusal(&self, id: &str, code: RejectCode) -> bool {
        match code {
            RejectCode::Stale
            | RejectCode::Dependency
            | RejectCode::NameTaken
            | RejectCode::TooOld => true,
            RejectCode::IdTaken | RejectCode::Invalid => self.tainted.contains(id),
            _ => false,
        }
    }

    /// Every change made was settled (heard accepted, or rolled back), and every refusal that
    /// rolled one back had a reason the scenarios can give.
    pub fn check_settled(&self, ctx: &str) {
        for id in &self.made {
            assert!(
                self.accepted.contains(id) || self.rolled_back.contains(id),
                "{ctx}: {}'s change {id} was neither accepted nor rolled back",
                self.id()
            );
        }
        for (id, code) in &self.refusals {
            assert!(
                self.expected_refusal(id, *code),
                "{ctx}: {id} was refused {code:?}"
            );
        }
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

    /// The `last_seq` for a reconnect's `hello`.
    pub fn last_seq(&self) -> Option<Seq> {
        self.engine.hello_last_seq()
    }
}

/// One client's turn: now and then a snapshot, then up to two local changes (edits, now and then
/// an undo or a redo). Returns the frames to send (dropped by the caller while offline).
pub fn random_turn(rng: &mut Rng, client: &mut SimClient, offline: bool) -> Vec<Change> {
    if rng.chance(0.15) {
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
            let (ops, reads) = random_edit(rng, client);
            client.edit(ops, reads, offline)
        });
    }
    send
}

// A small seeded generator (SplitMix64), so that a run is the same on every machine and the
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

/// The features of a document: (id, position, name), in order.
pub fn features(doc: &Value) -> Vec<(Arc<str>, Pos, Arc<str>)> {
    let Some(Value::Keyed(list)) = doc.at(&["features"]) else {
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
    let taken: HashSet<Arc<str>> = features(doc).into_iter().map(|(_, _, n)| n).collect();
    (1..)
        .map(|n| Arc::from(format!("{kind}{n}")))
        .find(|n| !taken.contains(n))
        .unwrap()
}

fn feature_path(id: &str, rest: &[&str]) -> Path {
    let mut p = path(&["features", id]);
    p.extend(rest.iter().map(|s| Arc::from(*s)));
    p
}

/// A random edit of the client's live document: its operations and what it reads. Edits cluster
/// on a few features and fields so that clients get in each other's way.
pub fn random_edit(rng: &mut Rng, client: &mut SimClient) -> (Vec<Op>, BTreeSet<Path>) {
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
        return (vec![op], reads);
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
    (ops, BTreeSet::new())
}
