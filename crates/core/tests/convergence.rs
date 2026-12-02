//! Several clients edit one document at random without waiting for each other: they go offline for
//! stretches and keep editing, restart from saved state, undo and redo, and rename a feature when
//! the server says its name is taken. Whatever the server accepts or refuses, once everyone is back
//! online and quiet everyone must have the server's document, no change may be lost or left
//! unanswered, and replaying the accepted changes from the start must give the document again. (A
//! port of `tests/test_convergence.py`, extended.) In a second test one client speaks a newer format
//! than the document and upgrades it mid-run: the others are closed and may then only look. In a
//! third the document is an assembly whose components are pinned to states of parts and of
//! subassemblies: clients drag components (and those mated to them), re-pin them, insert and remove
//! components and mates, and make component patterns; positions, instances and pins converge with
//! the rest, and a name taken in `components` or `mates` is renamed in that list.

mod common;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use common::sim::{
    Catalogue, Format, Rng, SimClient, check_pins, check_unique_names, initial, initial_assembly,
    random_restart, random_turn, same_document_repin, welcome_at,
};
use oswx_core::{
    Change, ChangeEvent, ClientId, Head, Index, Known, Op, Refusal, RejectCode, Rules, Seq,
    ServerMsg, Value, apply, decide,
};

const CLIENTS: [&str; 4] = ["u1.c1", "u2.c1", "u3.c1", "u1.c2"];
const ROUNDS: usize = 60;
const SEEDS: u64 = 30;
/// Seeds past `SEEDS` that once found a bug: 94 (an undo that skips entries, replayed from a
/// tail) and 113 (a change remade after a refusal, refused `id_taken` when the refused one, pending
/// again after a lossy restart, was taken).
const FOUND: [u64; 2] = [94, 113];

/// The seeds to run: `1..=SEEDS` and `FOUND`, or `1..=N` with `OSWX_CONVERGENCE_SEEDS=N` (for a
/// longer search).
fn seeds() -> Vec<u64> {
    match std::env::var("OSWX_CONVERGENCE_SEEDS") {
        Ok(n) => (1..=n.parse().expect("a number of seeds")).collect(),
        Err(_) => (1..=SEEDS).chain(FOUND).collect(),
    }
}
/// A client whose `last_seq` is at most this far behind gets the changes since in its welcome; one
/// further behind gets the whole document (the server's `catchup_limit`, made small).
const CATCHUP: Seq = 20;
/// The history the index keeps to judge changes against; a base older than that is `too_old` (the
/// room's `index_keep`, made small).
const INDEX_KEEP: Seq = 40;

/// An accepted change as the server keeps it: its seq and inverse.
type Stored = (Seq, Vec<Op>);

/// The server's side: the head, which changes each client had accepted (with their seqs and
/// inverses) and refused, which changes were undone, what it accepted, and the connections.
struct Server {
    head: Head,
    accepted: HashMap<ClientId, HashMap<Arc<str>, Stored>>,
    refused: HashMap<ClientId, HashSet<Arc<str>>>,
    /// The seqs of changes taken back by an undo.
    undone: HashSet<Seq>,
    log: Vec<ChangeEvent>,
    /// Messages on their way to each client, in the order they were sent.
    outbox: Vec<VecDeque<ServerMsg>>,
    online: Vec<bool>,
    content_welcomes: usize,
    catchup_welcomes: usize,
    /// The document's format version, and each client's (its hello's).
    format: Option<i64>,
    formats: Vec<Option<i64>>,
    /// Each connection's welcome said `upgradable`.
    upgradable: Vec<bool>,
    /// The seq of the upgrade, once one is accepted.
    upgraded_at: Option<Seq>,
    /// Connections an upgrade closed (4403), for the world to take down.
    closed: Vec<usize>,
}

impl Server {
    fn new(doc: Value) -> Server {
        Server {
            head: Head {
                seq: 0,
                doc,
                index: Index::default(),
            },
            accepted: HashMap::new(),
            refused: HashMap::new(),
            undone: HashSet::new(),
            log: Vec::new(),
            outbox: vec![VecDeque::new(); CLIENTS.len()],
            online: vec![true; CLIENTS.len()],
            content_welcomes: 0,
            catchup_welcomes: 0,
            format: None,
            formats: vec![None; CLIENTS.len()],
            upgradable: vec![false; CLIENTS.len()],
            upgraded_at: None,
            closed: Vec::new(),
        }
    }

    /// What client `to`'s welcome says of the formats (as the room works it out).
    fn format_for(&self, to: usize) -> Format {
        let mine = self.formats[to];
        Format {
            version: self.format,
            read_only: self.format.is_some() && mine != self.format,
            upgradable: matches!((self.format, mine), (Some(doc), Some(mine)) if mine > doc),
        }
    }

    /// A client connects again: its welcome, with the changes since `last_seq` when they are few
    /// enough, else the whole document.
    fn connect(&mut self, to: usize, last_seq: Option<Seq>) -> ServerMsg {
        assert!(!self.online[to]);
        self.online[to] = true;
        let format = self.format_for(to);
        self.upgradable[to] = format.upgradable;
        match last_seq {
            Some(last) if self.head.seq - last <= CATCHUP => {
                self.catchup_welcomes += 1;
                let changes = self.log[last as usize..].to_vec();
                welcome_at(CLIENTS[to], self.head.seq, None, Some(changes), format)
            }
            _ => {
                self.content_welcomes += 1;
                welcome_at(
                    CLIENTS[to],
                    self.head.seq,
                    Some(self.head.doc.clone()),
                    None,
                    format,
                )
            }
        }
    }

    /// A client's connection drops: what was on its way to it is lost.
    fn disconnect(&mut self, to: usize) {
        self.online[to] = false;
        self.outbox[to].clear();
    }

    fn reject(&mut self, from: usize, change_id: Arc<str>, refusal: Refusal) {
        let client: ClientId = Arc::from(CLIENTS[from]);
        self.refused
            .entry(client)
            .or_default()
            .insert(change_id.clone());
        self.outbox[from].push_back(rejected(change_id, refusal));
    }

    fn receive(&mut self, from: usize, change: Change) {
        assert!(self.online[from]);
        let client: ClientId = Arc::from(CLIENTS[from]);
        let accepted = self.accepted.entry(client.clone()).or_default();
        // Resending is safe: a change already stored is answered with its seq.
        if let Some((seq, _)) = accepted.get(&change.change_id) {
            self.outbox[from].push_back(ServerMsg::Accepted {
                change_id: change.change_id.clone(),
                seq: *seq,
            });
            return;
        }
        // As the room: an upgrade only from a connection offered it, to its own format, on the
        // head; any other change from a client at another format than the document's is
        // read-only, and only an upgrade writes `version`.
        if let Some(version) = change.format_version {
            if !self.upgradable[from] || Some(version) != self.formats[from] {
                let why = "this connection may not upgrade the document".to_owned();
                return self.reject(from, change.change_id, Refusal::Invalid(why));
            }
            if change.base < self.head.seq {
                return self.reject(from, change.change_id, Refusal::Stale(Vec::new()));
            }
        } else if self.format.is_some() && self.formats[from] != self.format {
            self.refused
                .entry(client.clone())
                .or_default()
                .insert(change.change_id.clone());
            self.outbox[from].push_back(ServerMsg::Rejected {
                change_id: change.change_id,
                code: RejectCode::ReadOnly,
                message: "this file uses another format".to_owned(),
                conflicts: Vec::new(),
                list: None,
            });
            return;
        } else if change.ops.iter().any(|op| match op {
            Op::Set { path, .. } | Op::Unset { path } => {
                path.first().is_none_or(|k| &**k == "version")
            }
            _ => false,
        }) {
            let why = "only an upgrade may change version".to_owned();
            return self.reject(from, change.change_id, Refusal::Invalid(why));
        }
        let accepted = self.accepted.entry(client.clone()).or_default();
        // An undo names an accepted change of the sender's not undone yet; it is judged with the
        // inverse kept here, from the older of its base and the undone change's seq.
        let mut judged = change.clone();
        let mut undo = None;
        if let Some(of) = &change.undo_of {
            let Some((seq, inverse)) = accepted.get(of).cloned() else {
                let why = "there is no change of yours with that id to undo".to_owned();
                return self.reject(from, change.change_id, Refusal::Invalid(why));
            };
            if self.undone.contains(&seq) {
                let why = "that change was already undone".to_owned();
                return self.reject(from, change.change_id, Refusal::Invalid(why));
            }
            judged.base = judged.base.min(seq);
            undo = Some((seq, inverse));
        }
        let refused = self.refused.entry(client.clone()).or_default();
        // An id never seen is Unknown, and refused like a refused one.
        let known = |id: &str| {
            if accepted.contains_key(id) {
                Known::Accepted
            } else if refused.contains(id) {
                Known::Refused
            } else {
                Known::Unknown
            }
        };
        let decided = decide(
            &self.head,
            &client,
            &judged,
            &known,
            undo.as_ref().map(|(_, inverse)| inverse.as_slice()),
            &Rules::openswx(),
        );
        let ok = match decided {
            Ok(ok) => ok,
            // As the room: an undo of a change below the index's floor can never work, so it is
            // `invalid`, not `too_old` (which says: reload and try again); an undo of a later
            // change judged from an old base is `too_old`.
            Err(Refusal::TooOld)
                if undo
                    .as_ref()
                    .is_some_and(|(seq, _)| *seq < self.head.index.floor()) =>
            {
                let why = "that change is too old to take back".to_owned();
                return self.reject(from, change.change_id, Refusal::Invalid(why));
            }
            Err(refusal) => return self.reject(from, change.change_id, refusal),
        };
        if let Some(version) = change.format_version
            && ok.doc.at(&["version"]) != Some(&Value::Int(version))
        {
            let why = "an upgrade must leave its version in the document".to_owned();
            return self.reject(from, change.change_id, Refusal::Invalid(why));
        }
        let seq = ok.seq;
        accepted.insert(change.change_id.clone(), (seq, ok.inverse));
        refused.remove(&change.change_id);
        let reverts = undo.map(|(undone, _)| {
            self.undone.insert(undone);
            undone
        });
        self.head = Head {
            seq,
            doc: ok.doc,
            index: ok.index.prune(seq.saturating_sub(INDEX_KEEP)),
        };
        let event = ChangeEvent {
            seq,
            client_id: client.clone(),
            author: client.split('.').next().unwrap().to_owned(),
            author_name: String::new(),
            change_id: change.change_id.clone(),
            ops: change.ops.clone(),
            command: change.command.clone(),
            undo_of: change.undo_of.clone(),
            reverts,
        };
        self.log.push(event.clone());
        for to in 0..CLIENTS.len() {
            if !self.online[to] {
                continue;
            }
            self.outbox[to].push_back(if to == from {
                ServerMsg::Accepted {
                    change_id: change.change_id.clone(),
                    seq,
                }
            } else {
                ServerMsg::Change(event.clone())
            });
        }
        if let Some(version) = change.format_version {
            // Everyone else hears of it, then is closed: they join again at the new format.
            self.format = Some(version);
            self.upgraded_at = Some(seq);
            self.upgradable[from] = false;
            self.closed
                .extend((0..CLIENTS.len()).filter(|&to| to != from && self.online[to]));
        }
    }
}

/// The `change.rejected` frame the server sends for `refusal` (a name as the server words it).
fn rejected(change_id: Arc<str>, refusal: Refusal) -> ServerMsg {
    let code = refusal.code();
    let (message, conflicts, list) = match refusal {
        Refusal::Stale(conflicts) => ("someone else changed this".to_owned(), conflicts, None),
        Refusal::NameTaken { list, name } => {
            (format!("the name {name} is taken"), Vec::new(), Some(list))
        }
        other => (format!("{other:?}"), Vec::new(), None),
    };
    ServerMsg::Rejected {
        change_id,
        code,
        message,
        conflicts,
        list,
    }
}

/// How one run went.
#[derive(Debug, Default)]
struct Stats {
    submitted: usize,
    accepted: usize,
    stale: usize,
    dependency: usize,
    name_taken: usize,
    too_old: usize,
    /// `id_taken` or `invalid` for tainted pending changes, with a cause in the log.
    judged_again: usize,
    /// `id_taken` or `invalid` for changes rolled back already, with a cause in the log.
    late_odd: usize,
    /// Undos refused `invalid` for a change older than the history the server keeps.
    undo_too_old: usize,
    renames: usize,
    undos: usize,
    redos: usize,
    undos_accepted: usize,
    offline_stretches: usize,
    restarts: usize,
    lossy_restarts: usize,
    content_welcomes: usize,
    catchup_welcomes: usize,
    /// Accepted changes their client last heard of as rolled back (dropped with a `too_old` one,
    /// then taken, and come back in a welcome's whole document).
    accepted_unheard: usize,
    /// Upgrades made, and those refused `stale`.
    upgrades: usize,
    stale_upgrades: usize,
    /// Changes held on a document made read-only by the upgrade, given up.
    discarded: usize,
    /// Drags made, and those refused `stale`.
    drags: usize,
    stale_drags: usize,
    /// Accepted re-pins (those keeping each pin's document too), re-pins refused `stale`, and
    /// accepted component patterns.
    repins: usize,
    same_document_repins: usize,
    /// Pins made of two re-pins, sent by a change made while `live` showed one (a known engine gap).
    mixed_pins: usize,
    stale_repins: usize,
    patterns: usize,
    /// Names taken and renamed, by list.
    component_renames: usize,
    mate_renames: usize,
}

/// The world of one run: the server, the clients, and the frames on their way to the server.
struct World {
    rng: Rng,
    server: Server,
    clients: Vec<SimClient>,
    /// Frames sent on each client's current connection that the server has not read yet.
    in_flight: Vec<VecDeque<Change>>,
    /// Rounds each offline client stays offline.
    offline_for: Vec<usize>,
}

impl World {
    fn online(&self, i: usize) -> bool {
        self.server.online[i]
    }

    /// Hands client `i` the first `n` messages on their way to it.
    fn deliver(&mut self, i: usize, n: usize) {
        for _ in 0..n {
            let Some(msg) = self.server.outbox[i].pop_front() else {
                return;
            };
            let send = self.clients[i].receive(msg);
            self.in_flight[i].extend(send);
            let c = &self.clients[i];
            assert_eq!(
                c.live(),
                &c.expected_live(),
                "live is confirmed plus pending"
            );
        }
    }

    /// Hands `n` frames in flight to the server, taking clients in a random order but each
    /// client's frames in the order it sent them.
    fn submit(&mut self, n: usize) {
        for _ in 0..n {
            let waiting: Vec<usize> = (0..CLIENTS.len())
                .filter(|&i| !self.in_flight[i].is_empty())
                .collect();
            if waiting.is_empty() {
                return;
            }
            let from = waiting[self.rng.below(waiting.len())];
            let change = self.in_flight[from].pop_front().unwrap();
            self.receive(from, change);
        }
    }

    /// The server reads a change of client `from`; the connections an upgrade closed hear what was
    /// queued for them, then drop (what they still had on its way to the server is lost), and
    /// join again in the next round.
    fn receive(&mut self, from: usize, change: Change) {
        self.server.receive(from, change);
        for to in std::mem::take(&mut self.server.closed) {
            self.deliver(to, usize::MAX);
            self.in_flight[to].clear();
            self.server.disconnect(to);
            self.clients[to].disconnected();
            self.offline_for[to] = 0;
        }
    }

    /// Client `i`'s connection drops: some of what it sent still reaches the server, some of
    /// what the server sent still reaches it, the rest is lost.
    fn go_offline(&mut self, i: usize, rounds: usize) {
        let sent = self.rng.below(self.in_flight[i].len() + 1);
        for change in self.in_flight[i].drain(..sent).collect::<Vec<_>>() {
            self.receive(i, change);
        }
        self.in_flight[i].clear();
        let read = self.rng.below(self.server.outbox[i].len() + 1);
        self.deliver(i, read);
        // (What reading sent goes nowhere: the connection is gone.)
        self.in_flight[i].clear();
        self.server.disconnect(i);
        self.clients[i].disconnected();
        self.offline_for[i] = rounds;
    }

    /// Client `i` connects again: `hello` with its `last_seq`, the welcome, then its resends.
    fn reconnect(&mut self, i: usize) {
        let msg = self.server.connect(i, self.clients[i].last_seq());
        let send = self.clients[i].receive(msg);
        self.in_flight[i].extend(send);
    }
}

/// The client that speaks the newer format, in a run with an upgrade.
const NEW: usize = 0;

/// What a run edits.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// A part.
    Part,
    /// A part, upgraded to a newer format mid-run by one client.
    Upgrade,
    /// An assembly whose components are pinned to the states of [`catalogue`].
    Assembly,
}

/// The pins an assembly's components may choose: parts `p1` (states 0 to 3) and `p2` (10 to 12), and
/// subassemblies `s1` (20 to 22) and `s2` (30). No two documents share a seq, so a pin made of two
/// re-pins (one's document, the other's seq) is never in the catalogue. The simulated server checks
/// no references.
fn catalogue() -> Catalogue {
    let states = |doc: &'static str, seqs: std::ops::RangeInclusive<u64>| {
        seqs.map(move |s| (Arc::from(doc), s))
    };
    states("p1", 0..=3)
        .chain(states("p2", 10..=12))
        .chain(states("s1", 20..=22))
        .chain(states("s2", 30..=30))
        .collect()
}

fn run(seed: u64, mode: Mode) -> Stats {
    let upgrade = mode == Mode::Upgrade;
    let catalogue = if mode == Mode::Assembly {
        catalogue()
    } else {
        Catalogue::new()
    };
    let mut start = if mode == Mode::Assembly {
        initial_assembly(&catalogue)
    } else {
        initial()
    };
    if upgrade {
        let version = Op::Set {
            path: vec![Arc::from("version")],
            value: Value::Int(2),
        };
        start = apply(&start, &[version], &Rules::default(), None)
            .unwrap()
            .doc;
    }
    let mut w = World {
        rng: Rng::new(seed),
        server: Server::new(start.clone()),
        clients: CLIENTS
            .iter()
            .map(|id| {
                let mut c = SimClient::new(id, start.clone(), 0);
                c.catalogue = catalogue.clone();
                c
            })
            .collect(),
        in_flight: vec![VecDeque::new(); CLIENTS.len()],
        offline_for: vec![0; CLIENTS.len()],
    };
    let mut stats = Stats::default();
    if upgrade {
        // The document is at format 2; one client speaks 3, the others 2. Each joins again so
        // that its welcome says so.
        w.server.format = Some(2);
        w.server.formats = (0..CLIENTS.len())
            .map(|i| Some(if i == NEW { 3 } else { 2 }))
            .collect();
        for i in 0..CLIENTS.len() {
            w.server.disconnect(i);
            w.clients[i].disconnected();
            w.reconnect(i);
        }
        assert!(w.clients[NEW].engine.read_only() && w.clients[NEW].engine.can_upgrade());
    }
    // Until its upgrade is durable, the new client only looks: it makes no change of its own but
    // the upgrade, which it tries now and then from a quarter of the way in.
    let upgraded = |w: &World| w.server.upgraded_at.is_some();

    for round in 0..ROUNDS {
        for i in 0..CLIENTS.len() {
            if w.online(i) {
                if w.rng.chance(0.06) {
                    let rounds = 1 + w.rng.below(10);
                    w.go_offline(i, rounds);
                    stats.offline_stretches += 1;
                }
            } else if w.offline_for[i] == 0 {
                w.reconnect(i);
            } else {
                w.offline_for[i] -= 1;
            }
            if w.rng.chance(0.04) {
                // A restart: the connection goes with the app; back online soon after.
                if w.online(i) {
                    let rounds = w.rng.below(3);
                    w.go_offline(i, rounds);
                }
                random_restart(&mut w.rng, &mut w.clients[i]);
            }
            let offline = !w.online(i);
            if upgrade && i == NEW && !upgraded(&w) {
                if !offline && round >= ROUNDS / 4 && w.rng.chance(0.3) {
                    let send = w.clients[NEW].upgrade(3).unwrap_or_default();
                    w.in_flight[NEW].extend(send);
                }
                continue;
            }
            let send = random_turn(&mut w.rng, &mut w.clients[i], offline);
            if !offline {
                w.in_flight[i].extend(send);
            }
        }
        let waiting: usize = w.in_flight.iter().map(VecDeque::len).sum();
        let n = w.rng.below(waiting + 1);
        w.submit(n);
        for i in 0..CLIENTS.len() {
            if w.online(i) && w.rng.chance(0.7) {
                w.deliver(i, usize::MAX);
            }
        }
    }
    // Quiet: everyone comes back online and stops editing; everything in flight arrives, and what
    // the answers make (renames) too.
    for _ in 0..100 {
        for i in 0..CLIENTS.len() {
            if !w.online(i) {
                w.reconnect(i);
            }
        }
        if upgrade && !upgraded(&w) && w.in_flight.iter().all(VecDeque::is_empty) {
            // Once everything else has settled, the upgrade (if it has not landed yet) goes in.
            if let Some(send) = w.clients[NEW].upgrade(3) {
                w.in_flight[NEW].extend(send);
            }
        }
        if upgrade && upgraded(&w) {
            // Changes held on a document a client may only look at are given up.
            for i in (0..CLIENTS.len()).filter(|&i| i != NEW) {
                if w.online(i) && w.clients[i].engine.read_only() {
                    w.clients[i].discard();
                }
            }
        }
        w.submit(usize::MAX);
        for i in 0..CLIENTS.len() {
            w.deliver(i, usize::MAX);
        }
        let settled = !upgrade
            || (upgraded(&w)
                && (0..CLIENTS.len()).all(|i| w.online(i))
                && w.clients.iter().all(|c| !c.has_pending()));
        if settled && w.in_flight.iter().all(VecDeque::is_empty) {
            break;
        }
    }
    assert!(
        w.in_flight.iter().all(VecDeque::is_empty),
        "seed {seed}: it went quiet"
    );

    let head = &w.server.head;
    for c in &w.clients {
        assert!(
            !c.has_pending(),
            "seed {seed}: {} has unanswered changes",
            c.id()
        );
        assert_eq!(
            c.seq(),
            head.seq,
            "seed {seed}: {} heard every change",
            c.id()
        );
        assert_eq!(
            c.confirmed(),
            &head.doc,
            "seed {seed}: {} has the server's document",
            c.id()
        );
        assert_eq!(
            c.live(),
            &head.doc,
            "seed {seed}: {} shows the server's document",
            c.id()
        );
    }

    // Replaying the accepted changes gives the head again. (Without the id prefix check: an undo,
    // or a change remade after a refusal, may put back someone else's removed item.)
    let mut doc = start;
    for (n, ev) in w.server.log.iter().enumerate() {
        assert_eq!(ev.seq, n as Seq + 1);
        doc = apply(&doc, &ev.ops, &Rules::openswx(), None)
            .unwrap_or_else(|e| panic!("seed {seed}: replaying seq {} failed: {e}", ev.seq))
            .doc;
    }
    assert_eq!(doc, head.doc, "seed {seed}: replay gives the head");
    if upgrade {
        let at = w.server.upgraded_at.expect("the upgrade landed");
        assert_eq!(
            head.doc.at(&["version"]),
            Some(&Value::Int(3)),
            "seed {seed}"
        );
        for ev in &w.server.log[at as usize..] {
            assert_eq!(
                &*ev.client_id, CLIENTS[NEW],
                "seed {seed}: a client at the old format made change {} after the upgrade",
                ev.seq
            );
        }
        for (i, c) in w.clients.iter().enumerate() {
            assert_eq!(c.engine.read_only(), i != NEW, "seed {seed}: {}", c.id());
        }
        let new = &w.clients[NEW];
        stats.upgrades = new.upgrades.len();
        stats.stale_upgrades = new
            .upgrades
            .iter()
            .filter(|id| new.refusals.get(*id) == Some(&RejectCode::Stale))
            .count();
        stats.discarded = w.clients.iter().map(|c| c.discarded).sum();
    }

    check_unique_names(&head.doc, &format!("seed {seed}"));
    // Every pin is one a client chose (but for the known engine gap `check_pins` describes).
    let showing_mixed: HashSet<Arc<str>> = w
        .clients
        .iter()
        .flat_map(|c| c.made_showing_mixed.iter().cloned())
        .collect();
    stats.mixed_pins = check_pins(
        &head.doc,
        &catalogue,
        &w.server.log,
        &showing_mixed,
        &format!("seed {seed}"),
    );
    // No change is lost: each was heard accepted or rolled back; what a client heard accepted the
    // server took, and what the server took its client heard of.
    let ctx = format!("seed {seed}");
    for (i, c) in w.clients.iter().enumerate() {
        c.check_settled(&ctx);
        c.check_rename_positions(&ctx);
        let (judged_again, late_odd, undo_too_old) =
            c.check_refusals(&ctx, &w.server.log, INDEX_KEEP);
        stats.judged_again += judged_again;
        stats.late_odd += late_odd;
        stats.undo_too_old += undo_too_old;
        let taken = w
            .server
            .accepted
            .get(CLIENTS[i])
            .cloned()
            .unwrap_or_default();
        for id in &c.accepted {
            assert!(
                taken.contains_key(id),
                "{ctx}: {id} was heard accepted but never taken"
            );
        }
        for id in taken.keys() {
            assert!(
                c.accepted.contains(id) || c.rolled_back.contains(id),
                "{ctx}: {id} was taken but its client never heard of it"
            );
            if !c.accepted.contains(id) {
                assert!(
                    c.too_old_rolled_back.contains(id) || c.tainted.contains(id),
                    "{ctx}: {id} was taken, but its client last heard it rolled back"
                );
                stats.accepted_unheard += 1;
            }
        }
        for (_, code) in &c.late_refusals {
            if *code == RejectCode::Dependency {
                stats.dependency += 1;
            }
        }
        for code in c.refusals.values() {
            match code {
                RejectCode::Stale => stats.stale += 1,
                RejectCode::Dependency => stats.dependency += 1,
                RejectCode::NameTaken => stats.name_taken += 1,
                RejectCode::TooOld => stats.too_old += 1,
                _ => {}
            }
        }
        stats.submitted += c.made.len();
        stats.drags += c.drags;
        stats.stale_drags += c.stale_drags;
        stats.stale_repins += c.stale_repins;
        let renamed = |list: &str| c.renames_by_list.get(list).copied().unwrap_or(0);
        stats.component_renames += renamed("components");
        stats.mate_renames += renamed("mates");
        stats.renames += c.renames;
        stats.undos += c.undos;
        stats.redos += c.redos;
        stats.restarts += c.restarts;
        stats.lossy_restarts += c.lossy_restarts;
    }
    stats.accepted = w.server.log.len();
    let accepted = |command: &str| {
        w.server
            .log
            .iter()
            .filter(|e| &*e.command == command)
            .count()
    };
    stats.repins = accepted("repin");
    stats.same_document_repins = w
        .server
        .log
        .iter()
        .filter(|e| &*e.command == "repin" && same_document_repin(&e.ops))
        .count();
    stats.patterns = accepted("pattern");
    stats.undos_accepted = w.server.log.iter().filter(|e| e.undo_of.is_some()).count();
    stats.content_welcomes = w.server.content_welcomes;
    stats.catchup_welcomes = w.server.catchup_welcomes;
    stats
}

#[test]
fn random_concurrent_editing_converges() {
    let runs: Vec<(u64, Stats)> = seeds()
        .into_iter()
        .map(|seed| (seed, run(seed, Mode::Part)))
        .collect();
    let total = |f: fn(&Stats) -> usize| runs.iter().map(|(_, st)| f(st)).sum::<usize>();
    for (seed, st) in &runs {
        assert!(
            st.accepted * 3 >= st.submitted,
            "seed {seed}: only {} of {} changes accepted: {st:?}",
            st.accepted,
            st.submitted
        );
    }
    eprintln!(
        "{} runs: submitted {}, accepted {}, stale {}, dependency {}, name_taken {}, too_old {}, \
         id_taken/invalid {} pending + {} late, undos too old {}, renames {}, undos {} ({} accepted), redos {}, \
         offline stretches {}, restarts {} ({} lossy), welcomes {} whole / {} catch-up, \
         accepted unheard {}",
        runs.len(),
        total(|s| s.submitted),
        total(|s| s.accepted),
        total(|s| s.stale),
        total(|s| s.dependency),
        total(|s| s.name_taken),
        total(|s| s.too_old),
        total(|s| s.judged_again),
        total(|s| s.late_odd),
        total(|s| s.undo_too_old),
        total(|s| s.renames),
        total(|s| s.undos),
        total(|s| s.undos_accepted),
        total(|s| s.redos),
        total(|s| s.offline_stretches),
        total(|s| s.restarts),
        total(|s| s.lossy_restarts),
        total(|s| s.content_welcomes),
        total(|s| s.catchup_welcomes),
        total(|s| s.accepted_unheard),
    );
    // The runs really did all of it.
    let did = [
        ("a change was stale", total(|s| s.stale)),
        (
            "a change was refused for a dependency",
            total(|s| s.dependency),
        ),
        ("a name was taken", total(|s| s.name_taken)),
        ("a feature was renamed", total(|s| s.renames)),
        ("a change was too old", total(|s| s.too_old)),
        ("an undo was accepted", total(|s| s.undos_accepted)),
        ("a redo was made", total(|s| s.redos)),
        ("a client went offline", total(|s| s.offline_stretches)),
        (
            "a tainted change was refused id_taken or invalid",
            total(|s| s.judged_again),
        ),
        (
            "a client restarted with nothing lost",
            total(|s| s.restarts - s.lossy_restarts),
        ),
        (
            "a client restarted from an older snapshot",
            total(|s| s.lossy_restarts),
        ),
        (
            "a welcome carried the document",
            total(|s| s.content_welcomes),
        ),
        (
            "a welcome carried a catch-up",
            total(|s| s.catchup_welcomes),
        ),
    ];
    for (what, n) in did {
        assert!(n > 0, "no run where {what}");
    }
    let clean = total(|s| s.restarts - s.lossy_restarts);
    assert!(
        clean * 2 >= total(|s| s.restarts),
        "at least half the restarts lose nothing: {clean} of {}",
        total(|s| s.restarts)
    );
}

#[test]
fn an_upgrade_mid_run_converges() {
    let runs: Vec<(u64, Stats)> = seeds()
        .into_iter()
        .map(|seed| (seed, run(seed, Mode::Upgrade)))
        .collect();
    let total = |f: fn(&Stats) -> usize| runs.iter().map(|(_, st)| f(st)).sum::<usize>();
    eprintln!(
        "{} runs with an upgrade: submitted {}, accepted {}, upgrades {} ({} stale), discarded {}, \
         restarts {} ({} lossy), welcomes {} whole / {} catch-up",
        runs.len(),
        total(|s| s.submitted),
        total(|s| s.accepted),
        total(|s| s.upgrades),
        total(|s| s.stale_upgrades),
        total(|s| s.discarded),
        total(|s| s.restarts),
        total(|s| s.lossy_restarts),
        total(|s| s.content_welcomes),
        total(|s| s.catchup_welcomes),
    );
    let did = [
        ("an upgrade was stale", total(|s| s.stale_upgrades)),
        ("held changes were given up", total(|s| s.discarded)),
        ("a client restarted", total(|s| s.restarts)),
        (
            "a client restarted from an older snapshot",
            total(|s| s.lossy_restarts),
        ),
    ];
    for (what, n) in did {
        assert!(n > 0, "no run where {what}");
    }
}

#[test]
fn an_assembly_with_nested_pins_converges() {
    let runs: Vec<(u64, Stats)> = seeds()
        .into_iter()
        .map(|seed| (seed, run(seed, Mode::Assembly)))
        .collect();
    let total = |f: fn(&Stats) -> usize| runs.iter().map(|(_, st)| f(st)).sum::<usize>();
    for (seed, st) in &runs {
        assert!(
            st.accepted * 3 >= st.submitted,
            "seed {seed}: only {} of {} changes accepted: {st:?}",
            st.accepted,
            st.submitted
        );
    }
    eprintln!(
        "{} assembly runs: submitted {}, accepted {}, stale {}, name_taken {}, drags {} ({} stale), \
         re-pins accepted {} ({} same document, {} stale refused), patterns accepted {}, mixed pins (engine gap) {}, renames {} ({} components, {} mates), \
         undos {}, restarts {} ({} lossy)",
        runs.len(),
        total(|s| s.submitted),
        total(|s| s.accepted),
        total(|s| s.stale),
        total(|s| s.name_taken),
        total(|s| s.drags),
        total(|s| s.stale_drags),
        total(|s| s.repins),
        total(|s| s.same_document_repins),
        total(|s| s.stale_repins),
        total(|s| s.patterns),
        total(|s| s.mixed_pins),
        total(|s| s.renames),
        total(|s| s.component_renames),
        total(|s| s.mate_renames),
        total(|s| s.undos),
        total(|s| s.restarts),
        total(|s| s.lossy_restarts),
    );
    let did = [
        ("a drag was stale", total(|s| s.stale_drags)),
        ("a component was re-pinned", total(|s| s.repins)),
        (
            "a re-pin to another state of the same document was accepted",
            total(|s| s.same_document_repins),
        ),
        ("a re-pin was refused stale", total(|s| s.stale_repins)),
        (
            "a component name was taken and renamed",
            total(|s| s.component_renames),
        ),
        (
            "a mate name was taken and renamed",
            total(|s| s.mate_renames),
        ),
        ("a pattern was made", total(|s| s.patterns)),
    ];
    for (what, n) in did {
        assert!(n > 0, "no run where {what}");
    }
}
