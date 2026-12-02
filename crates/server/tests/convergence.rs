//! Several clients edit one document at random over real WebSockets, without waiting for each other:
//! they go offline for stretches and keep editing, reconnect with `last_seq`, restart from saved
//! state, undo and redo, and rename a feature when the server says its name is taken. Whatever the
//! server accepts or refuses, once everyone is back online and quiet every client must have the
//! server's document and no change may be lost or left unanswered; a client that connects
//! afterwards gets the document too, and a restart serves the same document at the same seq. (A
//! port of `tests/test_convergence.py`, each client an `oswx_core::client::Engine`.) In a second
//! test one client speaks a newer format than the document and upgrades it mid-run: the others are
//! closed (4403), join again read-only and give up what they hold; none of their changes lands
//! after the upgrade. In a third the document is an assembly pinned to real states of parts and of
//! nested subassemblies: clients drag, re-pin, insert and remove components and mates and make
//! component patterns, the room checking every pin they choose; the assembly's reference history
//! still matches its references at the end, and a restart serves it at the same seq.

mod common;

#[allow(dead_code)]
#[path = "../../core/tests/common/sim.rs"]
mod sim;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use oswx_core::{Change, ChangeEvent, Op, RejectCode, Seq, ServerMsg};
use oswx_server::room::Hooks;
use serde_json::json;
use sim::{Catalogue, LISTS, Rng, SimClient, items, random_edit, random_restart, random_turn};

/// The client that speaks the newer format, in a run with an upgrade.
const NEW: usize = 0;
/// In a run with an upgrade, the client at the old format that holds an offline edit through it.
const HOLD: usize = 1;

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
    /// Upgrades made, and those refused `stale`.
    upgrades: usize,
    stale_upgrades: usize,
    /// Changes of clients at the old format refused `read_only` (on their way across the upgrade).
    read_only: usize,
    /// Changes held on a document made read-only by the upgrade, given up.
    discarded: usize,
    /// Drags made, and those refused `stale`.
    drags: usize,
    stale_drags: usize,
    /// Accepted re-pins and component patterns.
    repins: usize,
    patterns: usize,
    /// Names taken in `components` or `mates` and renamed.
    component_renames: usize,
    mate_renames: usize,
}

/// What a run edits.
enum Mode {
    /// A part.
    Part,
    /// A part, upgraded to a newer format mid-run by one client.
    Upgrade,
    /// An assembly whose components are pinned to the states of the catalogue.
    Assembly(Catalogue),
}

/// One client: its engine, its connection (none while offline), and what it sent on that
/// connection that has not gone out yet.
struct Client {
    sim: SimClient,
    live: Option<Live>,
    hello: String,
    /// The format version its hello gives.
    format: i64,
    /// The document's format version as its last welcome said it.
    welcomed_at: Option<i64>,
    token: String,
    in_flight: VecDeque<Change>,
    offline_for: usize,
    /// Someone may upgrade the document during the run (and close its connection, 4403).
    upgrades: bool,
}

impl Client {
    /// Hands every message that has arrived to the engine; what that makes goes out at once. A
    /// connection closed because someone upgraded the document (4403, only when `upgraded` may
    /// happen) drops: the client joins again in the next round.
    async fn deliver(&mut self, upgrades: bool) {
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
        match &live.closed {
            None => {}
            Some((4403, _)) if upgrades => {
                self.live = None;
                self.in_flight.clear();
                self.sim.disconnected();
                self.offline_for = 0;
            }
            Some(close) => panic!("the server closed {}: {close:?}", self.sim.id()),
        }
    }

    /// Sends the first `n` frames waiting. (A connection the server has just closed takes
    /// nothing: the next `deliver` sees the close.)
    async fn send(&mut self, n: usize) {
        let live = self.live.as_mut().expect("online");
        for change in self.in_flight.drain(..n.min(self.in_flight.len())) {
            live.send_raw_lossy(
                oswx_core::wire::encode_client(&oswx_core::ClientMsg::Change(change)).to_vec(),
            )
            .await;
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
    /// An upgrade that lands while it joins closes it before its welcome (4403): it connects again,
    /// as an app does.
    async fn reconnect(&mut self, server: &TestServer, doc: &str, stats: &mut Stats) {
        let mut hello = Hello::client(&self.hello).format_version(Some(self.format));
        if let Some(seq) = self.sim.last_seq() {
            hello = hello.last_seq(seq);
        }
        let mut tries = 0;
        let live = loop {
            match Live::try_connect(server, doc, &self.token, hello.clone()).await {
                Ok(live) => break live,
                Err(refused) if self.upgrades && refused.close == Some(4403) && tries < 5 => {
                    tries += 1;
                }
                Err(refused) => panic!("the connection was refused: {refused:?}"),
            }
        };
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
            format_version: w.format_version,
            upgradable: w.upgradable,
            you: w.you,
            peers: w.peers,
            locks: w.locks,
            broken: w.broken,
            content: w.content,
            changes: w.changes,
        };
        self.welcomed_at = w.format_version;
        self.live = Some(live);
        self.in_flight = self.sim.receive(msg).into();
    }
}

/// The end of a run with an upgrade: everyone comes back, the upgrade lands if it has not yet
/// (once everything else has settled), and the clients at the old format, closed by it, join
/// again read-only and give up what they hold. Returns once every client is online, welcomed at
/// the new format (but the upgrader, which was not closed) and holds nothing.
async fn settle_upgrade(
    server: &TestServer,
    doc: &str,
    clients: &mut [Client],
    stats: &mut Stats,
    rng: &mut Rng,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        assert!(std::time::Instant::now() < deadline, "the run settles");
        let upgraded = format_of(server, doc).await == Some(3);
        if !upgraded && !clients[HOLD].sim.has_pending() {
            // (Its edit went with a change it depended on: it makes another.)
            hold(&mut clients[HOLD], rng).await;
        }
        for (i, c) in clients.iter_mut().enumerate() {
            // The held client stays away until the upgrade is durable.
            if c.live.is_none() && (upgraded || i != HOLD) {
                c.reconnect(server, doc, stats).await;
            }
            if upgraded && i != NEW && c.sim.engine.read_only() {
                c.sim.discard();
            }
        }
        let others_settled = clients.iter().enumerate().all(|(i, c)| {
            i == NEW || i == HOLD || (!c.sim.has_pending() && c.in_flight.is_empty())
        });
        if !upgraded
            && others_settled
            && let Some(send) = clients[NEW].sim.upgrade(3)
        {
            clients[NEW].in_flight.extend(send);
        }
        for c in clients.iter_mut().filter(|c| c.live.is_some()) {
            let n = c.in_flight.len();
            c.send(n).await;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        for c in clients.iter_mut() {
            c.deliver(true).await;
        }
        let done = upgraded
            && clients.iter().enumerate().all(|(i, c)| {
                c.live.is_some()
                    && (i == NEW || c.welcomed_at == Some(3))
                    && !c.sim.has_pending()
                    && c.in_flight.is_empty()
            });
        if done {
            return;
        }
    }
}

/// Takes the client offline for the rest of the rounds (if it is not already), with an edit made
/// offline.
async fn hold(c: &mut Client, rng: &mut Rng) {
    if c.live.is_some() {
        c.go_offline(rng, ROUNDS).await;
    } else {
        c.offline_for = ROUNDS;
    }
    while !c.sim.has_pending() {
        let (ops, reads, command) = random_edit(rng, &mut c.sim);
        c.sim.edit(ops, reads, command, true);
    }
}

async fn format_of(server: &TestServer, doc: &str) -> Option<i64> {
    let doc = server.state.store.document_by_id(doc).await.unwrap();
    doc.unwrap().format_version
}

async fn run(
    server: &TestServer,
    world: &World,
    tokens: &[String; 4],
    seed: u64,
    mode: &Mode,
) -> Stats {
    let upgrade = matches!(mode, Mode::Upgrade);
    let doc = match mode {
        Mode::Part | Mode::Upgrade => {
            let name = format!("Sim{seed}{}", if upgrade { "-upgrade" } else { "" });
            let mut content = sim::initial_json();
            if upgrade {
                // The document is at format 2; one client speaks 3, the others 2.
                content["version"] = serde_json::json!(2);
            }
            world
                .document(server, Some(content), Some(&name), None)
                .await
        }
        Mode::Assembly(catalogue) => {
            let content = sim::initial_assembly_json(catalogue);
            create(server, world, content, &format!("SimAsm{seed}"), "assembly").await
        }
    };
    let mut clients = Vec::new();
    let mut stats = Stats::default();
    for (i, token) in tokens.iter().enumerate() {
        let format = if upgrade && i != NEW { 2 } else { 3 };
        let mut c = Client {
            sim: SimClient::new("u.placeholder", sim::initial(), 0),
            live: None,
            hello: format!("sim-client-{i}"),
            format,
            welcomed_at: None,
            token: token.clone(),
            in_flight: VecDeque::new(),
            offline_for: 0,
            upgrades: upgrade,
        };
        let hello = Hello::client(&c.hello).format_version(Some(format));
        let live = Live::connect_with(server, &doc, token, hello).await;
        let content = live.welcome.content.clone().expect("the document");
        c.sim = SimClient::new(&live.client_id, content, live.welcome.seq);
        c.sim.may_be_read_only = upgrade && i != NEW;
        if let Mode::Assembly(catalogue) = mode {
            c.sim.catalogue = catalogue.clone();
        }
        if upgrade {
            // Its own welcome, to say what it may do.
            live.close().await;
            c.sim.disconnected();
            c.reconnect(server, &doc, &mut stats).await;
        } else {
            c.live = Some(live);
        }
        clients.push(c);
    }
    if upgrade {
        assert!(clients[NEW].sim.engine.can_upgrade());
        assert!(clients.iter().skip(1).all(|c| !c.sim.engine.read_only()));
    }
    let mut rng = Rng::new(seed);
    for round in 0..ROUNDS {
        // Until its upgrade is durable, the new client only looks: it makes no change of its own
        // but the upgrade, which it tries now and then from a quarter of the way in.
        let upgraded = upgrade && format_of(server, &doc).await == Some(3);
        if upgrade && round == ROUNDS / 4 {
            // Just before the upgrade may come, one client at the old format goes offline with an
            // edit and stays away until the upgrade is durable: it comes back read-only and must
            // give that edit up.
            hold(&mut clients[HOLD], &mut rng).await;
        }
        for (i, c) in clients.iter_mut().enumerate() {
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
            if rng.chance(0.04) && !(upgrade && i == HOLD && round >= ROUNDS / 4) {
                // A restart: the connection goes with the app; back online soon after. (Not the
                // held client: a restart that loses records could take its held edit.)
                if c.live.is_some() {
                    let rounds = rng.below(3);
                    c.go_offline(&mut rng, rounds).await;
                }
                random_restart(&mut rng, &mut c.sim);
            }
            let offline = c.live.is_none();
            if upgrade && i == NEW && !upgraded {
                if !offline && round >= ROUNDS / 4 && rng.chance(0.3) {
                    c.in_flight.extend(c.sim.upgrade(3).unwrap_or_default());
                }
                continue;
            }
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
            if clients[from].live.is_none() {
                // (Closed by an upgrade since: what it had waiting is lost.)
                clients[from].in_flight.clear();
                continue;
            }
            clients[from].send(1).await;
        }
        for c in clients.iter_mut() {
            if rng.chance(0.7) {
                c.deliver(upgrade).await;
            }
        }
    }
    if upgrade {
        settle_upgrade(server, &doc, &mut clients, &mut stats, &mut rng).await;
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
    for list in LISTS {
        let names: Vec<Arc<str>> = items(&head.doc, list)
            .into_iter()
            .map(|(_, _, n)| n)
            .collect();
        let distinct: HashSet<&Arc<str>> = names.iter().collect();
        assert_eq!(
            distinct.len(),
            names.len(),
            "{ctx}: names in {list} are unique: {names:?}"
        );
    }
    // A client writes positions only when it drags, never in reply to others' changes.
    for e in log.iter().filter(|e| &*e.command == "rename") {
        assert!(
            !e.ops.iter().any(writes_position),
            "{ctx}: rename at seq {} writes a position: {:?}",
            e.seq,
            e.ops
        );
    }
    if let Mode::Assembly(_) = mode {
        history_matches(server, &doc).await;
        let accepted = |command: &str| log.iter().filter(|e| &*e.command == command).count();
        stats.repins = accepted("repin");
        stats.patterns = accepted("pattern");
        for c in &clients {
            let s = &c.sim;
            stats.drags += s.drags;
            stats.stale_drags += s.stale_drags;
            let renamed = |list: &str| s.renames_by_list.get(list).copied().unwrap_or(0);
            stats.component_renames += renamed("components");
            stats.mate_renames += renamed("mates");
        }
    }
    if upgrade {
        // The upgrade landed once; after it, only the client at the new format changed anything.
        let writes_version = |e: &ChangeEvent| {
            e.ops.iter().any(
                |op| matches!(op, oswx_core::Op::Set { path, .. } if path.len() == 1 && &*path[0] == "version"),
            )
        };
        let at = log
            .iter()
            .position(writes_version)
            .expect("the upgrade landed");
        assert_eq!(log.iter().filter(|e| writes_version(e)).count(), 1, "{ctx}");
        let new = clients[NEW].sim.id().to_owned();
        for e in &log[at..] {
            assert_eq!(
                *e.client_id, *new,
                "{ctx}: an old client's change {} after the upgrade",
                e.seq
            );
        }
        assert_eq!(
            head.doc.at(&["version"]),
            Some(&oswx_core::Value::Int(3)),
            "{ctx}"
        );
        assert_eq!(format_of(server, &doc).await, Some(3), "{ctx}");
        for (i, c) in clients.iter().enumerate() {
            assert_eq!(c.sim.engine.read_only(), i != NEW, "{ctx}: {}", c.sim.id());
        }
        let n = &clients[NEW].sim;
        stats.upgrades = n.upgrades.len();
        stats.stale_upgrades = n
            .upgrades
            .iter()
            .filter(|id| n.refusals.get(*id) == Some(&RejectCode::Stale))
            .count();
        for c in &clients {
            let s = &c.sim;
            stats.discarded += s.discarded;
            stats.read_only += s
                .refusals
                .values()
                .chain(s.late_refusals.iter().map(|(_, code)| code))
                .filter(|code| **code == RejectCode::ReadOnly)
                .count();
        }
    }
    for c in clients {
        if let Some(live) = c.live {
            live.close().await;
        }
    }
    fresh.close().await;
    stats
}

/// Whether `op` writes a component's position (`components/<id>/x`, or the whole component).
fn writes_position(op: &Op) -> bool {
    match op {
        Op::Set { path, .. } | Op::Unset { path } => {
            path.first().is_some_and(|k| &**k == "components")
                && (path.len() == 2 || path.get(2).is_some_and(|k| &**k == "x"))
        }
        _ => false,
    }
}

/// Creates a document of `kind` with `content`, named `name`, in the world's project, by the admin.
async fn create(
    server: &TestServer,
    world: &World,
    content: serde_json::Value,
    name: &str,
    kind: &str,
) -> String {
    let (status, body) = server
        .post(
            &format!("/api/projects/{}/documents", world.project),
            Some(&world.admin),
            json!({"name": name, "kind": kind, "content": content}),
        )
        .await;
    assert_eq!(status.as_u16(), 201, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

/// Restarts the server and checks that it serves every document of the world's project at the seq
/// and with the content it had.
async fn restart_serves_the_same(server: TestServer, world: &World) -> TestServer {
    let mut heads = Vec::new();
    for doc in server
        .state
        .store
        .documents_in_project(&world.project)
        .await
        .unwrap()
    {
        // A document whose room has closed (the parts and subassemblies made before the runs)
        // has its head in the store.
        let head = match server.state.hub.loaded(&doc.id) {
            Some(room) => room.durable_head().await.unwrap(),
            None => {
                oswx_server::snapshot::load_head(
                    server.state.store.as_ref(),
                    server.state.blobs.as_ref(),
                    &doc.id,
                )
                .await
                .unwrap()
                .0
            }
        };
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
        live.close().await;
    }
    server
}

/// The server the socket runs use: a small catch-up limit, index and snapshot interval.
async fn sim_server() -> TestServer {
    let hooks = Hooks {
        index_keep: INDEX_KEEP,
        ..Hooks::default()
    };
    TestServer::start_custom(
        |s| {
            s.catchup_limit = CATCHUP;
            s.snapshot_every = SNAPSHOT_EVERY;
        },
        |s| s.room_hooks = Arc::new(hooks),
    )
    .await
}

#[tokio::test]
async fn random_concurrent_editing_over_sockets_converges() {
    let server = sim_server().await;
    let world = World::new(&server).await.expect("the world is made");
    let (bob, _) = world.editor(&server, "bob@example.com").await;
    let (cy, _) = world.editor(&server, "cy@example.com").await;
    // Three users; Ada has two clients.
    let tokens = [world.admin.clone(), bob, cy, world.admin.clone()];
    let mut runs = Vec::new();
    for seed in 1..=5 {
        runs.push((seed, run(&server, &world, &tokens, seed, &Mode::Part).await));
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
    restart_serves_the_same(server, &world).await;
}

#[tokio::test]
async fn an_upgrade_mid_run_over_sockets_converges() {
    let server = sim_server().await;
    let world = World::new(&server).await.expect("the world is made");
    let (bob, _) = world.editor(&server, "bob@example.com").await;
    let (cy, _) = world.editor(&server, "cy@example.com").await;
    // Ada's first client speaks the newer format; her second, Bob's and Cy's the old one.
    let tokens = [world.admin.clone(), bob, cy, world.admin.clone()];
    let mut runs = Vec::new();
    for seed in 1..=4 {
        runs.push((
            seed,
            run(&server, &world, &tokens, seed, &Mode::Upgrade).await,
        ));
    }
    eprintln!("{runs:#?}");
    let total = |f: fn(&Stats) -> usize| runs.iter().map(|(_, st)| f(st)).sum::<usize>();
    for (seed, st) in &runs {
        assert!(st.upgrades > 0, "seed {seed}: {st:?}");
    }
    let did = [
        ("held changes were given up", total(|s| s.discarded)),
        ("a client restarted", total(|s| s.restarts)),
    ];
    for (what, n) in did {
        assert!(n > 0, "no run where {what}: {runs:?}");
    }
    // A restart loads every upgraded document at its new format, at the same seq.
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
        assert_eq!(format_of(&server, &doc).await, Some(3));
        let at_new = Hello::default().format_version(Some(3));
        let live = Live::connect_with(&server, &doc, &world.admin, at_new).await;
        assert!(!live.welcome.read_only);
        assert_eq!(live.welcome.seq, head.seq);
        assert_eq!(live.welcome.content, Some(head.doc));
        let at_old = Hello::default().format_version(Some(2));
        let old = Live::connect_with(&server, &doc, &world.admin, at_old).await;
        assert!(old.welcome.read_only);
    }
}

/// A part edited to state `head`, through a live client: its id.
async fn part_at(server: &TestServer, world: &World, name: &str, head: Seq) -> String {
    let doc = world.document(server, None, Some(name), None).await;
    let mut live = Live::connect(server, &doc, &world.admin).await;
    for n in 1..=head {
        let (op, _) = live.add_feature(&format!("Fillet-{n}"));
        assert_eq!(live.change(vec![op], vec![], vec![]).await.seq(), n);
    }
    live.close().await;
    doc
}

#[tokio::test]
async fn an_assembly_over_sockets_converges() {
    let server = sim_server().await;
    let world = World::new(&server).await.expect("the world is made");
    let (bob, _) = world.editor(&server, "bob@example.com").await;
    let (cy, _) = world.editor(&server, "cy@example.com").await;
    let tokens = [world.admin.clone(), bob, cy, world.admin.clone()];
    // Two parts at heads 2 and 3; a subassembly S1 on the first, re-pinned once (states 0 and 1);
    // and S2 on S1 at 1, so that pins nest two deep.
    let p1 = part_at(&server, &world, "P1", 2).await;
    let p2 = part_at(&server, &world, "P2", 3).await;
    let s1 = create(
        &server,
        &world,
        assembly(vec![component("c1", &p1, 0, None)], vec![]),
        "S1",
        "assembly",
    )
    .await;
    let mut live = Live::connect(&server, &s1, &world.admin).await;
    let outcome = live.change(vec![repin("c1", &p1, 1)], vec![], vec![]).await;
    assert_eq!(outcome.seq(), 1);
    live.close().await;
    let s2 = create(
        &server,
        &world,
        assembly(vec![component("c1", &s1, 1, None)], vec![]),
        "S2",
        "assembly",
    )
    .await;
    let states = |doc: &str, last: Seq| {
        let doc: Arc<str> = Arc::from(doc);
        (0..=last).map(move |s| (doc.clone(), s))
    };
    let catalogue: Catalogue = states(&p1, 2)
        .chain(states(&p2, 3))
        .chain(states(&s1, 1))
        .chain(states(&s2, 0))
        .collect();
    let mode = Mode::Assembly(catalogue);
    let mut runs = Vec::new();
    for seed in 1..=5 {
        runs.push((seed, run(&server, &world, &tokens, seed, &mode).await));
    }
    eprintln!("{runs:#?}");
    for (seed, st) in &runs {
        assert!(st.accepted > 0, "seed {seed}: {st:?}");
    }
    let total = |f: fn(&Stats) -> usize| runs.iter().map(|(_, st)| f(st)).sum::<usize>();
    let did = [
        ("a drag was stale", total(|s| s.stale_drags)),
        ("a re-pin was accepted", total(|s| s.repins)),
        (
            "a name was taken in components or mates",
            total(|s| s.component_renames + s.mate_renames),
        ),
    ];
    for (what, n) in did {
        assert!(n > 0, "no run where {what}: {runs:?}");
    }
    // A restart serves the assembly (and the documents it uses) at the same seq.
    let server = restart_serves_the_same(server, &world).await;
    for doc in server
        .state
        .store
        .documents_in_project(&world.project)
        .await
        .unwrap()
        .into_iter()
        .filter(|d| d.kind == "assembly")
    {
        history_matches(&server, &doc.id).await;
    }
}
