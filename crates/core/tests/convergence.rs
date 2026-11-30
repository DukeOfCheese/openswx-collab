//! Several clients edit one document at random without waiting for each other: they go offline for
//! stretches and keep editing, restart from saved state, undo and redo, and rename a feature when
//! the server says its name is taken. Whatever the server accepts or refuses, once everyone is back
//! online and quiet everyone must have the server's document, no change may be lost or left
//! unanswered, and replaying the accepted changes from the start must give the document again. (A
//! port of `tests/test_convergence.py`, extended.)

mod common;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use common::sim::{Rng, SimClient, features, initial, random_restart, random_turn, welcome};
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
        }
    }

    /// A client connects again: its welcome, with the changes since `last_seq` when they are few
    /// enough, else the whole document.
    fn connect(&mut self, to: usize, last_seq: Option<Seq>) -> ServerMsg {
        assert!(!self.online[to]);
        self.online[to] = true;
        match last_seq {
            Some(last) if self.head.seq - last <= CATCHUP => {
                self.catchup_welcomes += 1;
                let changes = self.log[last as usize..].to_vec();
                welcome(CLIENTS[to], self.head.seq, None, Some(changes))
            }
            _ => {
                self.content_welcomes += 1;
                welcome(
                    CLIENTS[to],
                    self.head.seq,
                    Some(self.head.doc.clone()),
                    None,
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
    }
}

/// The `change.rejected` frame the server sends for `refusal` (a name as the server words it).
fn rejected(change_id: Arc<str>, refusal: Refusal) -> ServerMsg {
    let code = refusal.code();
    let (message, conflicts) = match refusal {
        Refusal::Stale(conflicts) => ("someone else changed this".to_owned(), conflicts),
        Refusal::NameTaken(name) => (format!("the name {name} is taken"), Vec::new()),
        other => (format!("{other:?}"), Vec::new()),
    };
    ServerMsg::Rejected {
        change_id,
        code,
        message,
        conflicts,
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
            self.server.receive(from, change);
        }
    }

    /// Client `i`'s connection drops: some of what it sent still reaches the server, some of
    /// what the server sent still reaches it, the rest is lost.
    fn go_offline(&mut self, i: usize, rounds: usize) {
        let sent = self.rng.below(self.in_flight[i].len() + 1);
        for change in self.in_flight[i].drain(..sent).collect::<Vec<_>>() {
            self.server.receive(i, change);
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

fn run(seed: u64) -> Stats {
    let start = initial();
    let mut w = World {
        rng: Rng::new(seed),
        server: Server::new(start.clone()),
        clients: CLIENTS
            .iter()
            .map(|id| SimClient::new(id, start.clone(), 0))
            .collect(),
        in_flight: vec![VecDeque::new(); CLIENTS.len()],
        offline_for: vec![0; CLIENTS.len()],
    };
    let mut stats = Stats::default();

    for _ in 0..ROUNDS {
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
    for i in 0..CLIENTS.len() {
        if !w.online(i) {
            w.reconnect(i);
        }
    }
    for _ in 0..100 {
        w.submit(usize::MAX);
        for i in 0..CLIENTS.len() {
            w.deliver(i, usize::MAX);
        }
        if w.in_flight.iter().all(VecDeque::is_empty) {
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

    let names: Vec<Arc<str>> = features(&head.doc).into_iter().map(|(_, _, n)| n).collect();
    let distinct: HashSet<&Arc<str>> = names.iter().collect();
    assert_eq!(
        distinct.len(),
        names.len(),
        "seed {seed}: feature names are unique: {names:?}"
    );

    // No change is lost: each was heard accepted or rolled back; what a client heard accepted the
    // server took, and what the server took its client heard of.
    let ctx = format!("seed {seed}");
    for (i, c) in w.clients.iter().enumerate() {
        c.check_settled(&ctx);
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
        stats.renames += c.renames;
        stats.undos += c.undos;
        stats.redos += c.redos;
        stats.restarts += c.restarts;
        stats.lossy_restarts += c.lossy_restarts;
    }
    stats.accepted = w.server.log.len();
    stats.undos_accepted = w.server.log.iter().filter(|e| e.undo_of.is_some()).count();
    stats.content_welcomes = w.server.content_welcomes;
    stats.catchup_welcomes = w.server.catchup_welcomes;
    stats
}

#[test]
fn random_concurrent_editing_converges() {
    let runs: Vec<(u64, Stats)> = seeds().into_iter().map(|seed| (seed, run(seed))).collect();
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
