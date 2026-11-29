//! Several clients edit one document at random over real WebSockets, without waiting for each other:
//! they go offline for stretches and keep editing, reconnect with `last_seq`, restart from saved
//! state, undo and redo, and rename a feature when the server says its name is taken. Whatever the
//! server accepts or refuses, once everyone is back online and quiet every client must have the
//! server's document and no change may be lost or left unanswered; a client that connects
//! afterwards gets the document too, and a restart serves the same document at the same seq. (A
//! port of `tests/test_convergence.py`, each client an `oswx_core::client::Engine`.)

mod common;

#[allow(dead_code)]
#[path = "../../core/tests/common/sim.rs"]
mod sim;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use oswx_core::{Change, ChangeEvent, RejectCode, Seq, ServerMsg};
use oswx_server::room::Hooks;
use sim::{Rng, SimClient, random_restart, random_turn};

const ROUNDS: usize = 40;
/// The server's `catchup_limit`, made small so that a long stretch offline ends with the whole
/// document in the welcome.
const CATCHUP: usize = 15;
/// The room's `index_keep` and `snapshot_every`, made small so that a change made long ago is
/// `too_old`.
const INDEX_KEEP: Seq = 30;
const SNAPSHOT_EVERY: u32 = 10;

#[derive(Debug, Default)]
struct Stats {
    submitted: usize,
    accepted: usize,
    stale: usize,
    dependency: usize,
    name_taken: usize,
    too_old: usize,
    judged_again: usize,
    late_odd: usize,
    /// Undos refused `invalid` for a change older than the history the server keeps.
    undo_too_old: usize,
    renames: usize,
    undos: usize,
    redos: usize,
    offline_stretches: usize,
    restarts: usize,
    lossy_restarts: usize,
    content_welcomes: usize,
    catchup_welcomes: usize,
}

/// One client: its engine, its connection (none while offline), and what it sent on that
/// connection that has not gone out yet.
struct Client {
    sim: SimClient,
    live: Option<Live>,
    hello: String,
    token: String,
    in_flight: VecDeque<Change>,
    offline_for: usize,
}

impl Client {
    /// Hands every message that has arrived to the engine; what that makes goes out at once.
    async fn deliver(&mut self) {
        let Some(live) = self.live.as_mut() else {
            return;
        };
        while let Some(msg) = live.try_recv(Duration::from_millis(2)).await {
            self.in_flight.extend(self.sim.receive(msg));
            assert_eq!(
                self.sim.live(),
                &self.sim.expected_live(),
                "live is confirmed plus pending"
            );
        }
        assert!(live.closed.is_none(), "the server closed {}", self.sim.id());
    }

    /// Sends the first `n` frames waiting.
    async fn send(&mut self, n: usize) {
        let live = self.live.as_mut().expect("online");
        for change in self.in_flight.drain(..n.min(self.in_flight.len())) {
            live.send_change(&change).await;
        }
    }

    /// Reads (sending what that makes) until `done` holds.
    async fn deliver_until(&mut self, done: impl Fn(&SimClient) -> bool) {
        while !done(&self.sim) {
            let live = self.live.as_mut().expect("online");
            let msg = live.recv().await;
            self.in_flight.extend(self.sim.receive(msg));
            let n = self.in_flight.len();
            self.send(n).await;
        }
    }

    /// The connection drops: some of what waited still goes out first; the answers are lost.
    async fn go_offline(&mut self, rng: &mut Rng, rounds: usize) {
        let n = rng.below(self.in_flight.len() + 1);
        self.send(n).await;
        self.in_flight.clear();
        self.live.take().expect("online").close().await;
        self.sim.disconnected();
        self.offline_for = rounds;
    }

    /// Connects again: `hello` with the same client id and `last_seq`, the welcome, the resends.
    async fn reconnect(&mut self, server: &TestServer, doc: &str, stats: &mut Stats) {
        let mut hello = Hello::client(&self.hello);
        if let Some(seq) = self.sim.last_seq() {
            hello = hello.last_seq(seq);
        }
        let live = Live::connect_with(server, doc, &self.token, hello).await;
        let w = live.welcome.clone();
        if w.content.is_some() {
            stats.content_welcomes += 1;
        } else {
            stats.catchup_welcomes += 1;
        }
        let msg = ServerMsg::Welcome {
            seq: w.seq,
            project_id: w.project_id,
            role: w.role,
            read_only: w.read_only,
            read_only_reason: w.read_only_reason,
            you: w.you,
            peers: w.peers,
            locks: w.locks,
            broken: w.broken,
            content: w.content,
            changes: w.changes,
        };
        self.live = Some(live);
        self.in_flight = self.sim.receive(msg).into();
    }
}

async fn run(server: &TestServer, world: &World, tokens: &[String; 4], seed: u64) -> Stats {
    let name = format!("Sim{seed}");
    let doc = world
        .document(server, Some(sim::initial_json()), Some(&name), None)
        .await;
    let mut clients = Vec::new();
    for (i, token) in tokens.iter().enumerate() {
        let hello = format!("sim-client-{i}");
        let live = Live::connect_with(server, &doc, token, Hello::client(&hello)).await;
        let content = live.welcome.content.clone().expect("the document");
        clients.push(Client {
            sim: SimClient::new(&live.client_id, content, live.welcome.seq),
            live: Some(live),
            hello,
            token: token.clone(),
            in_flight: VecDeque::new(),
            offline_for: 0,
        });
    }
    let mut rng = Rng::new(seed);
    let mut stats = Stats::default();
    for _ in 0..ROUNDS {
        for c in clients.iter_mut() {
            if c.live.is_some() {
                if rng.chance(0.06) {
                    let rounds = 1 + rng.below(8);
                    c.go_offline(&mut rng, rounds).await;
                    stats.offline_stretches += 1;
                }
            } else if c.offline_for == 0 {
                c.reconnect(server, &doc, &mut stats).await;
            } else {
                c.offline_for -= 1;
            }
            if rng.chance(0.04) {
                // A restart: the connection goes with the app; back online soon after.
                if c.live.is_some() {
                    let rounds = rng.below(3);
                    c.go_offline(&mut rng, rounds).await;
                }
                random_restart(&mut rng, &mut c.sim);
            }
            let offline = c.live.is_none();
            let send = random_turn(&mut rng, &mut c.sim, offline);
            if !offline {
                c.in_flight.extend(send);
            }
        }
        // Some of what is waiting goes out, clients in a random order, each in its own order.
        let waiting: usize = clients.iter().map(|c| c.in_flight.len()).sum();
        for _ in 0..rng.below(waiting + 1) {
            let ready: Vec<usize> = (0..clients.len())
                .filter(|&i| !clients[i].in_flight.is_empty())
                .collect();
            let from = ready[rng.below(ready.len())];
            clients[from].send(1).await;
        }
        for c in clients.iter_mut() {
            if rng.chance(0.7) {
                c.deliver().await;
            }
        }
    }
    // Quiet: everyone comes back online and stops editing; everything in flight arrives and is
    // answered, and what the answers make (renames) too.
    for c in clients.iter_mut() {
        if c.live.is_none() {
            c.reconnect(server, &doc, &mut stats).await;
        }
        let n = c.in_flight.len();
        c.send(n).await;
    }
    for c in clients.iter_mut() {
        c.deliver_until(|s| !s.has_pending()).await;
    }
    let head = server.room(&doc).durable_head().await.unwrap();
    for c in clients.iter_mut() {
        c.deliver_until(|s| s.seq() >= head.seq).await;
        let s = &c.sim;
        assert!(c.in_flight.is_empty() && !s.has_pending());
        assert_eq!(
            s.seq(),
            head.seq,
            "seed {seed}: {} heard every change",
            s.id()
        );
        assert_eq!(
            s.confirmed(),
            &head.doc,
            "seed {seed}: {} has the document",
            s.id()
        );
        assert_eq!(
            s.live(),
            &head.doc,
            "seed {seed}: {} shows the document",
            s.id()
        );
    }
    // A client that connects now gets the same document.
    let fresh = Live::connect(server, &doc, &tokens[0]).await;
    assert_eq!(fresh.welcome.seq, head.seq);
    assert_eq!(
        fresh.welcome.content.as_ref(),
        Some(&head.doc),
        "seed {seed}"
    );

    // No change is lost: each was heard accepted or rolled back; what a client heard accepted is
    // in the journal, and what the journal has its client heard of.
    let rows = server
        .state
        .store
        .change_events_between(&doc, 0, i64::MAX, 100_000)
        .await
        .unwrap();
    assert_eq!(rows.len() as u64, head.seq, "seed {seed}");
    let mut taken: HashMap<String, HashSet<Arc<str>>> = HashMap::new();
    let mut log = Vec::new();
    for row in rows {
        let (Some(client), Some(id)) = (row.client_id, row.change_id) else {
            panic!("seed {seed}: a change nobody sent");
        };
        taken
            .entry(client.clone())
            .or_default()
            .insert(Arc::from(id.as_str()));
        log.push(ChangeEvent {
            seq: row.seq as Seq,
            client_id: Arc::from(client),
            author: row.author_id,
            author_name: String::new(),
            change_id: Arc::from(id),
            ops: oswx_server::record::decode_ops(&row.ops).unwrap(),
            command: Arc::from(row.command),
            undo_of: row.undo_of.map(Arc::from),
            reverts: row.reverts.map(|r| r as Seq),
        });
    }
    let ctx = format!("seed {seed}");
    for c in &clients {
        let s = &c.sim;
        s.check_settled(&ctx);
        let (judged_again, late_odd, undo_too_old) = s.check_refusals(&ctx, &log, INDEX_KEEP);
        stats.judged_again += judged_again;
        stats.late_odd += late_odd;
        stats.undo_too_old += undo_too_old;
        let theirs = taken.remove(s.id()).unwrap_or_default();
        for id in &s.accepted {
            assert!(theirs.contains(id), "{ctx}: {id} heard accepted, not taken");
        }
        for id in &theirs {
            assert!(
                s.accepted.contains(id)
                    || (s.rolled_back.contains(id)
                        && (s.too_old_rolled_back.contains(id) || s.tainted.contains(id))),
                "{ctx}: {id} was taken but its client never heard so"
            );
        }
        stats.accepted += theirs.len();
        for (_, code) in &s.late_refusals {
            if *code == RejectCode::Dependency {
                stats.dependency += 1;
            }
        }
        for code in s.refusals.values() {
            match code {
                RejectCode::Stale => stats.stale += 1,
                RejectCode::Dependency => stats.dependency += 1,
                RejectCode::NameTaken => stats.name_taken += 1,
                RejectCode::TooOld => stats.too_old += 1,
                _ => {}
            }
        }
        stats.submitted += s.made.len();
        stats.renames += s.renames;
        stats.undos += s.undos;
        stats.redos += s.redos;
        stats.restarts += s.restarts;
        stats.lossy_restarts += s.lossy_restarts;
    }
    assert!(taken.is_empty(), "{ctx}: changes of unknown clients");
    assert_eq!(stats.accepted as u64, head.seq, "{ctx}");
    for c in clients {
        if let Some(live) = c.live {
            live.close().await;
        }
    }
    fresh.close().await;
    stats
}

#[tokio::test]
async fn random_concurrent_editing_over_sockets_converges() {
    let hooks = Hooks {
        index_keep: INDEX_KEEP,
        ..Hooks::default()
    };
    let server = TestServer::start_custom(
        |s| {
            s.catchup_limit = CATCHUP;
            s.snapshot_every = SNAPSHOT_EVERY;
        },
        |s| s.room_hooks = Arc::new(hooks),
    )
    .await;
    let world = World::new(&server).await.expect("the world is made");
    let (bob, _) = world.editor(&server, "bob@example.com").await;
    let (cy, _) = world.editor(&server, "cy@example.com").await;
    // Three users; Ada has two clients.
    let tokens = [world.admin.clone(), bob, cy, world.admin.clone()];
    let mut runs = Vec::new();
    for seed in 1..=5 {
        runs.push((seed, run(&server, &world, &tokens, seed).await));
    }
    eprintln!("{runs:#?}");
    for (seed, st) in &runs {
        assert!(st.accepted > 0, "seed {seed}: {st:?}");
    }
    let total = |f: fn(&Stats) -> usize| runs.iter().map(|(_, st)| f(st)).sum::<usize>();
    let did = [
        ("a change was stale", total(|s| s.stale)),
        ("a feature was renamed", total(|s| s.renames)),
        ("an undo was made", total(|s| s.undos)),
        ("a client went offline", total(|s| s.offline_stretches)),
        ("a client restarted", total(|s| s.restarts)),
        (
            "a welcome carried a catch-up",
            total(|s| s.catchup_welcomes),
        ),
    ];
    for (what, n) in did {
        assert!(n > 0, "no run where {what}: {runs:?}");
    }
    // A restart serves every document at the same seq.
    let mut heads = Vec::new();
    for doc in server
        .state
        .store
        .documents_in_project(&world.project)
        .await
        .unwrap()
    {
        let head = server.room(&doc.id).durable_head().await.unwrap();
        heads.push((doc.id, head));
    }
    let server = server.restart().await;
    for (doc, head) in heads {
        let (loaded, _) = oswx_server::snapshot::load_head(
            server.state.store.as_ref(),
            server.state.blobs.as_ref(),
            &doc,
        )
        .await
        .unwrap();
        assert_eq!((loaded.seq, &loaded.doc), (head.seq, &head.doc));
        let live = Live::connect(&server, &doc, &world.admin).await;
        assert_eq!(live.welcome.seq, head.seq);
        assert_eq!(live.welcome.content, Some(head.doc));
    }
}
