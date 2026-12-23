//! The open documents (rooms) and the document connections.
//!
//! The hub maps a document id to its room's [`RoomHandle`]. [`Hub::open`] loads a room at most once
//! per document however many connections ask at the same moment (a gate per document); a load that
//! fails is reported to the caller and not remembered. A room takes itself out of the hub when it
//! ends. A room unloading because it is idle stays in the hub until its final snapshot is written,
//! and [`Hub::open`] waits for it to end rather than load the document beside it; it never hands
//! out a room that has begun to unload.
//!
//! [`crate::online::online`] reads what each open room publishes (never loading a room or waiting
//! for one).
//!
//! # Connections and drops
//!
//! Every document connection is registered here from the moment its session is known
//! ([`Hub::register`]) until it ends (the [`Registration`] is dropped), with its account, its
//! document, the hash of its session's token and, once settled, its project and role. This is what
//! the drops act on, straight through the connection's [`Outbox`] (closing it at once: whatever is
//! queued is dropped, the close frame goes out, its reader stops reading, and its room processes no
//! more of its frames), so a drop takes effect whatever the room is busy with:
//!
//! | call | which connections | close |
//! |---|---|---|
//! | [`Hub::drop_account`] | every connection of the account | 4401 `sign in again` |
//! | [`Hub::drop_session`] | every connection made with that session | 4401 `sign in again` |
//! | [`Hub::drop_user`] | its connections to the organisation's documents whose role went or differs | 4403 `your access changed` |
//! | [`Hub::close_document`] | every connection to the document (its room unloads) | 4404 with the reason |
//!
//! A connection whose handshake is still working out its role when a drop concerns it is told to
//! work it out again ([`Registration::settle`] answers false), so a role read before a change is
//! never kept. A session that expires while connected is closed by its room's tick (4401).
//!
//! The registry also counts each account's connections: [`Hub::register`] refuses one more than
//! `max_connections_per_user`. And the hub counts the server's document sockets, from the upgrade
//! on ([`Hub::take_socket`]), against a ceiling below `max_connections`
//! ([`crate::Settings::max_document_connections`]): document connections are never closed to make
//! room for others, so without it they could take every connection and leave none for REST.
//!
//! # Sweeper
//!
//! Once a room is open, a sweeper runs every `sweep_interval` seconds and asks each room, without
//! waiting for it, to sweep and to unload itself if it is idle ([`RoomHandle::sweep`]). A room that
//! does not answer is asked again next time; no room can hold up the others.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use serde::Serialize;

use crate::access::role_in_project;
use crate::lease;
use crate::metrics::{self, DropCause};
use crate::room::{self, ConnId, Outbox, RoomHandle, RoomInit, close};
use crate::security::ProjectRole;
use crate::sessions::Sessions;
use crate::snapshot::{LoadError, load_head};
use crate::state::AppState;
use crate::store::{AccountStore, Id, Store};

/// How many times a load that a fence made stale is made again.
const STALE_LOADS: usize = 3;

/// How long shutdown waits for the rooms to close.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(60);

/// After this many session reads in a row that went unanswered, a split server's recheck round
/// asks about no more sessions: its directory is down.
const RECHECK_GIVE_UP: usize = 3;

/// How many reads an access recheck ([`Hub::recheck_access`]) has in flight at once.
pub const RECHECK_AT_ONCE: usize = 8;

/// A document whose journal answered `Unknown` may open again this long after the first such
/// answer; each further one doubles it ([`Hub::note_unknown`]).
pub const BACKOFF_FIRST: Duration = Duration::from_millis(100);

/// The longest a document waits before it may open again.
pub const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// A back-off not renewed for this long is forgotten.
pub const BACKOFF_FORGET: Duration = Duration::from_secs(60);

/// How many documents the back-off table holds; past it the oldest entry goes.
pub const BACKOFF_DOCS: usize = 10_000;

/// A document's back-off: how long it waits now and since when.
#[derive(Debug, Clone, Copy)]
struct Backoff {
    delay: Duration,
    /// It may open again from here.
    until: tokio::time::Instant,
    /// When it was last renewed.
    renewed: tokio::time::Instant,
}

/// Someone connected to a document, as the document list shows them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Online {
    pub name: String,
    pub colour: String,
}

/// What clients are told when a draining server hands a document over (4410).
pub const DRAIN_REASON: &str = "this server is stopping; reconnect";

/// Why a room could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// There is no such document, or it was deleted.
    #[error("there is no such document")]
    NoDocument,
    /// The server is shutting down and opens no rooms.
    #[error("the server is shutting down")]
    ShuttingDown,
    /// A live node of the cluster holds the document.
    #[error("the document is open on another server")]
    HeldElsewhere { node_id: String, address: String },
    /// The server lost its place (fenced) each time the document loaded: try again.
    #[error("the server lost its place while the document loaded; try again")]
    LostPlace,
    /// The server is stopping and hands its documents over: it opens no room it does not hold.
    #[error("the server is stopping")]
    Draining,
    #[error(transparent)]
    Failed(#[from] anyhow::Error),
}

/// Why a connection could not be registered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RegisterError {
    /// The account has `max_connections_per_user` connections open already.
    #[error("too many connections")]
    TooMany,
    /// The server is shutting down.
    #[error("the server is shutting down")]
    ShuttingDown,
}

/// A connection asking to register ([`Hub::register`]).
pub struct Connecting<'a> {
    pub conn: ConnId,
    pub user: &'a Id,
    pub doc: &'a Id,
    /// `<user id>.<client id of the hello>`.
    pub client: &'a Arc<str>,
    /// The hash of its session's token (never the token).
    pub token_hash: &'a str,
    pub outbox: Arc<Outbox>,
}

/// What the hub holds now (for `/metrics`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Gauges {
    /// Rooms open (unloading ones included).
    pub rooms: usize,
    /// Document connections registered (handshakes past the session check included).
    pub connections: usize,
}

/// A registered connection.
struct Entry {
    user: Id,
    doc: Id,
    /// `<user id>.<client id of the hello>`.
    client: Arc<str>,
    token_hash: String,
    outbox: Arc<Outbox>,
    /// The project and role it joined with, once its handshake settled them.
    settled: Option<(Id, ProjectRole)>,
    /// A drop concerned it before it settled: its handshake works its role out again.
    recheck: bool,
    /// The room that took it, once one did.
    room: Option<RoomHandle>,
    /// How a drop closed it, if one did, and whether account-wide (told to its room when the room
    /// takes it later).
    revoked: Option<(u16, String, bool)>,
    /// A newer connection of the same client to the same document was let past the connection
    /// limit to take this one over: no other may use it for that.
    superseded: bool,
    /// It was let past the limit to take over this connection, and has not joined yet (until it
    /// does, no other connection of its client may take over: the limit is passed by one at
    /// most).
    taking_over: Option<ConnId>,
}

/// Everything but the token hash, which is never printed.
impl std::fmt::Debug for Entry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Entry")
            .field("user", &self.user)
            .field("doc", &self.doc)
            .field("client", &self.client)
            .field("settled", &self.settled)
            .field("recheck", &self.recheck)
            .field("room", &self.room.as_ref().map(RoomHandle::id))
            .field("revoked", &self.revoked)
            .field("superseded", &self.superseded)
            .field("taking_over", &self.taking_over)
            .finish_non_exhaustive()
    }
}

impl Entry {
    /// Closes the connection for a drop: its outbox at once, and its room (if it has one) is told
    /// to remove it and release its locks.
    /// `user_wide`: the account's access ended (its detached locks in the room go too).
    fn revoke(
        &mut self,
        conn: ConnId,
        code: u16,
        reason: &str,
        user_wide: bool,
    ) -> Option<Revoked> {
        self.outbox.close_now(code, reason);
        self.revoked = Some((code, reason.to_owned(), user_wide));
        self.room
            .clone()
            .map(|room| (room, conn, self.user.clone()))
    }
}

/// A revoked connection's room, the connection and its account.
type Revoked = (RoomHandle, ConnId, Id);

/// Whether a session still works: it exists, has not expired and belongs to an account that may
/// sign in (read from the database, never from the cache). `Some` of its account and when it
/// expires if it does, `Some(None)` if it does not, `None` if it could not be read.
async fn session_works(store: &dyn AccountStore, token_hash: &str, now: f64) -> SessionRead {
    let session = match store.session_by_hash(token_hash).await {
        Ok(s) => s,
        Err(e) => {
            tracing::debug!("a session could not be read again: {e:#}");
            return None;
        }
    };
    let Some(session) = session.filter(|s| s.expires_at >= now) else {
        return Some(None);
    };
    match store.user_by_id(&session.user_id).await {
        Ok(user) => Some(
            user.filter(|u| u.active())
                .map(|u| (u.id, session.expires_at)),
        ),
        Err(e) => {
            tracing::debug!("an account could not be read again: {e:#}");
            None
        }
    }
}

/// What [`session_works`] read.
type SessionRead = Option<Option<(Id, f64)>>;

/// The role of `user` in `project` now: `Some(None)` when there is none (or the project is gone);
/// `None` when it could not be read.
async fn role_now(store: &dyn Store, user: &Id, project: &Id) -> Option<Option<ProjectRole>> {
    match store.project_by_id(project).await {
        Ok(Some(p)) => match role_in_project(store, user, &p).await {
            Ok(role) => Some(role),
            Err(e) => {
                tracing::debug!("a role could not be read again: {e:?}");
                None
            }
        },
        Ok(None) => Some(None),
        Err(e) => {
            tracing::debug!("a project could not be read again: {e:#}");
            None
        }
    }
}

/// Tells the rooms of revoked connections (never under the registry lock).
fn tell_rooms(revoked: Vec<Revoked>, code: u16, reason: &str, user_wide: bool) {
    for (room, conn, user) in revoked {
        room.revoke(Some(conn), &user, code, reason, user_wide);
    }
}

#[derive(Debug, Default)]
struct Registry {
    entries: HashMap<ConnId, Entry>,
    /// The connections of each account (their number is what the limit counts).
    by_user: HashMap<Id, std::collections::HashSet<ConnId>>,
}

impl Registry {
    /// The connections of `user`.
    fn of(&self, user: &str) -> impl Iterator<Item = ConnId> + '_ {
        self.by_user.get(user).into_iter().flatten().copied()
    }
}

/// What the access rechecks have done so far.
#[derive(Debug, Default)]
struct RecheckRounds {
    /// Every call numbered up to this one had its round begun.
    covered: u64,
    /// The first session (by token hash) the last round that gave up did not ask about, where
    /// the next one starts: an erratic directory skips each session no more than its turn.
    from: String,
}

#[derive(Debug, Default)]
struct Inner {
    rooms: Mutex<HashMap<Id, RoomHandle>>,
    /// One per document being opened, so that it is loaded once.
    gates: Mutex<HashMap<Id, Arc<tokio::sync::Mutex<()>>>>,
    closing: AtomicBool,
    /// Documents whose journal answered `Unknown`, and when each may open again.
    backoffs: Mutex<HashMap<Id, Backoff>>,
    /// How many times the hub was fenced ([`Hub::fence`]): a room that began to load before a
    /// fence and is ready after it is stale.
    fences: AtomicU64,
    registry: Mutex<Registry>,
    /// This node lost its place in the cluster (its row lapsed): it opens no room until it is
    /// back ([`Hub::set_out_of_place`]).
    out_of_place: AtomicBool,
    /// The server is stopping and hands its documents over ([`Hub::begin_drain`]): it opens no
    /// room that is not open already.
    draining: AtomicBool,
    /// The access rechecks: the round running holds it ([`Hub::recheck_access`]).
    recheck: tokio::sync::Mutex<RecheckRounds>,
    /// How many access rechecks were asked for.
    rechecks_asked: AtomicU64,
    /// Tests shut it to hold a recheck round after its reads and before its closes.
    recheck_gate: room::Gate,
    /// The document sockets open ([`Hub::take_socket`]).
    sockets: AtomicUsize,
    sweeper: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The drop and close calls made so far (for tests).
    calls: Mutex<Vec<String>>,
    /// The session cache, told what an access recheck reads ([`Hub::tell`]).
    sessions: OnceLock<Sessions>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(task) = lock(&self.sweeper).take() {
            task.abort();
        }
    }
}

/// The open rooms and the connections. Cloning is cheap: clones share them.
#[derive(Debug, Clone, Default)]
pub struct Hub {
    inner: Arc<Inner>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A document socket's place under the server's ceiling ([`Hub::take_socket`]), given back when
/// this is dropped.
#[derive(Debug)]
pub struct SocketPlace(Hub);

impl Drop for SocketPlace {
    fn drop(&mut self) {
        self.0.inner.sockets.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A connection's place in the hub's registry; dropping it unregisters the connection (and frees
/// its account's slot).
#[derive(Debug)]
pub struct Registration {
    hub: Hub,
    conn: ConnId,
}

impl Registration {
    /// Records the project and role the connection joins with. Answers false (and forgets the
    /// request) when a drop concerned the connection since it registered or since the last call:
    /// the caller reads the session and the role again and calls again.
    pub fn settle(&self, project: &Id, role: ProjectRole) -> bool {
        let mut registry = lock(&self.hub.inner.registry);
        let Some(entry) = registry.entries.get_mut(&self.conn) else {
            return false;
        };
        if std::mem::take(&mut entry.recheck) {
            return false;
        }
        entry.settled = Some((project.clone(), role));
        true
    }

    /// Records that the connection is relayed to the node that holds its document, and that the
    /// holder has welcomed it: the counterpart of [`Registration::joined`] for a connection that
    /// has no room here. Its take-over (if it replaced one at the connection limit) is done, so the
    /// next one of its client may come.
    pub fn relayed(&self) {
        let mut registry = lock(&self.hub.inner.registry);
        if let Some(entry) = registry.entries.get_mut(&self.conn) {
            entry.taking_over = None;
        }
    }

    /// Records the room that took the connection. If a drop closed the connection before, the
    /// room is told now (so that it removes it and releases its locks at once).
    pub fn joined(&self, room: &RoomHandle) {
        let revoked = {
            let mut registry = lock(&self.hub.inner.registry);
            let Some(entry) = registry.entries.get_mut(&self.conn) else {
                return;
            };
            entry.room = Some(room.clone());
            // Its take-over is done: the next one of its client may come.
            entry.taking_over = None;
            entry.revoked.clone().map(|r| (r, entry.user.clone()))
        };
        if let Some(((code, reason, user_wide), user)) = revoked {
            room.revoke(Some(self.conn), &user, code, &reason, user_wide);
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut registry = lock(&self.hub.inner.registry);
        let Some(entry) = registry.entries.remove(&self.conn) else {
            return;
        };
        // A take-over that never joined gives the connection it was to replace back.
        if let Some(old) = entry.taking_over
            && let Some(e) = registry.entries.get_mut(&old)
        {
            e.superseded = false;
        }
        if let Some(conns) = registry.by_user.get_mut(&entry.user) {
            conns.remove(&self.conn);
            if conns.is_empty() {
                registry.by_user.remove(&entry.user);
            }
        }
    }
}

impl Hub {
    /// A hub with no rooms.
    pub fn new() -> Self {
        Self::default()
    }

    /// From now on an access recheck tells `sessions` what it reads of each session.
    pub(crate) fn tell(&self, sessions: Sessions) {
        let _ = self.inner.sessions.set(sessions);
    }

    fn record(&self, call: String) {
        let mut calls = lock(&self.inner.calls);
        if calls.len() >= 1000 {
            calls.remove(0); // (a running server keeps only the latest)
        }
        calls.push(call);
    }

    /// The drop and close calls made so far, as `drop_account <user>`, `drop_session`,
    /// `drop_user <user> <org>` and `close_document <doc>` (for tests).
    #[doc(hidden)]
    pub fn recorded(&self) -> Vec<String> {
        lock(&self.inner.calls).clone()
    }

    /// Every room that is open and not unloading, with its document.
    pub fn open_rooms(&self) -> Vec<(String, RoomHandle)> {
        lock(&self.inner.rooms)
            .iter()
            .filter(|(_, r)| !r.is_closed() && !r.is_unloading())
            .map(|(doc, r)| (doc.clone(), r.clone()))
            .collect()
    }

    /// The room of `doc` if it is open (and not unloading).
    pub fn loaded(&self, doc: &str) -> Option<RoomHandle> {
        lock(&self.inner.rooms)
            .get(doc)
            .filter(|r| !r.is_closed() && !r.is_unloading())
            .cloned()
    }

    /// The room of `doc` if it is open, after waiting for one that is unloading to end.
    async fn current(&self, doc: &str) -> Option<RoomHandle> {
        loop {
            let room = lock(&self.inner.rooms).get(doc).cloned()?;
            if room.is_closed() {
                return None;
            }
            if !room.is_unloading() {
                return Some(room);
            }
            room.ended().await;
        }
    }

    /// The room of `doc`, loading it if it is not open: the document (which must exist and not be
    /// deleted) is leased to this process, then its head is loaded from the store.
    pub async fn open(&self, state: &AppState, doc: &str) -> Result<RoomHandle, OpenError> {
        // (Before any read: a node out of place leases nothing.)
        if self.is_out_of_place() && self.loaded(doc).is_none() {
            return Err(OpenError::LostPlace);
        }
        if self.is_draining() && self.loaded(doc).is_none() {
            return Err(OpenError::Draining);
        }
        if self.inner.closing.load(Ordering::SeqCst) {
            return Err(OpenError::ShuttingDown);
        }
        if let Some(room) = self.current(doc).await {
            return Ok(room);
        }
        let gate = lock(&self.inner.gates)
            .entry(doc.to_owned())
            .or_default()
            .clone();
        let opened = {
            let _held = gate.lock().await;
            match self.current(doc).await {
                Some(room) => Ok(room),
                None if self.is_out_of_place() => Err(OpenError::LostPlace),
                None if self.is_draining() => Err(OpenError::Draining),
                None if self.inner.closing.load(Ordering::SeqCst) => Err(OpenError::ShuttingDown),
                None => {
                    // (Under the gate, so the clients reconnecting at once wait together.)
                    if let Some(until) = self.backoff_until(doc) {
                        tokio::time::sleep_until(until).await;
                    }
                    if self.is_out_of_place() {
                        Err(OpenError::LostPlace)
                    } else if self.is_draining() {
                        Err(OpenError::Draining)
                    } else if self.inner.closing.load(Ordering::SeqCst) {
                        Err(OpenError::ShuttingDown)
                    } else {
                        self.load_and_insert(state, doc).await
                    }
                }
            }
        };
        let mut gates = lock(&self.inner.gates);
        if gates
            .get(doc)
            .is_some_and(|g| Arc::ptr_eq(g, &gate) && Arc::strong_count(g) == 2)
        {
            gates.remove(doc);
        }
        opened
    }

    /// The document's journal answered `Unknown`: it may open again after a delay of
    /// [`BACKOFF_FIRST`], or twice the last (at most [`BACKOFF_MAX`]). An entry not renewed for
    /// [`BACKOFF_FORGET`] is forgotten; past [`BACKOFF_DOCS`] entries the oldest goes.
    pub fn note_unknown(&self, doc: &str) {
        let now = tokio::time::Instant::now();
        let mut table = lock(&self.inner.backoffs);
        table.retain(|_, b| now.saturating_duration_since(b.renewed) < BACKOFF_FORGET);
        let delay = table
            .get(doc)
            .map_or(BACKOFF_FIRST, |b| (b.delay * 2).min(BACKOFF_MAX));
        if !table.contains_key(doc)
            && table.len() >= BACKOFF_DOCS
            && let Some(oldest) = table
                .iter()
                .min_by_key(|(_, b)| b.renewed)
                .map(|(k, _)| k.clone())
        {
            table.remove(&oldest);
        }
        table.insert(
            doc.to_owned(),
            Backoff {
                delay,
                until: now + delay,
                renewed: now,
            },
        );
    }

    /// The document's journal wrote: its back-off is forgotten.
    pub fn note_durable(&self, doc: &str) {
        lock(&self.inner.backoffs).remove(doc);
    }

    /// The document's current back-off delay, if it has one (for tests).
    #[doc(hidden)]
    pub fn backoff_of(&self, doc: &str) -> Option<Duration> {
        let now = tokio::time::Instant::now();
        lock(&self.inner.backoffs)
            .get(doc)
            .filter(|b| now.saturating_duration_since(b.renewed) < BACKOFF_FORGET)
            .map(|b| b.delay)
    }

    /// When the document may open again, if that is still ahead.
    fn backoff_until(&self, doc: &str) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        lock(&self.inner.backoffs)
            .get(doc)
            .filter(|b| b.until > now && now.saturating_duration_since(b.renewed) < BACKOFF_FORGET)
            .map(|b| b.until)
    }

    /// Takes the room `id` of `doc` out of the hub (a room ending); a newer room of the same
    /// document is left alone.
    pub(crate) fn forget(&self, doc: &str, id: u64) {
        let mut rooms = lock(&self.inner.rooms);
        if rooms.get(doc).is_some_and(|r| r.id() == id) {
            rooms.remove(doc);
        }
    }

    // ------------------------------------------------------------------ connections

    /// A place for one more document socket, from its upgrade until it closes; `None` when
    /// `ceiling` are open already.
    pub fn take_socket(&self, ceiling: usize) -> Option<SocketPlace> {
        let sockets = &self.inner.sockets;
        let mut n = sockets.load(Ordering::SeqCst);
        while n < ceiling {
            match sockets.compare_exchange_weak(n, n + 1, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return Some(SocketPlace(self.clone())),
                Err(now) => n = now,
            }
        }
        None
    }

    /// How many document sockets are open ([`Hub::take_socket`]).
    pub fn sockets(&self) -> usize {
        self.inner.sockets.load(Ordering::SeqCst)
    }

    /// Registers a document connection whose session is known (see the module documentation);
    /// `client` is `<user id>.<client id of the hello>`. Refused when the account has `max`
    /// connections already, unless this one takes over a connection of the same client to the same
    /// document (which its room then replaces: no more connections than before); and refused when
    /// the server is shutting down.
    pub fn register(
        &self,
        connecting: Connecting<'_>,
        max: usize,
    ) -> Result<Registration, RegisterError> {
        let Connecting {
            conn,
            user,
            doc,
            client,
            token_hash,
            outbox,
        } = connecting;
        if self.inner.closing.load(Ordering::SeqCst) {
            return Err(RegisterError::ShuttingDown);
        }
        // The limit and the take-over exemption are decided under one lock: of handshakes racing
        // with the same client id, only one may take over a given connection.
        let mut guard = lock(&self.inner.registry);
        let registry = &mut *guard;
        let n = registry.by_user.get(user).map_or(0, |c| c.len());
        let mut taking_over = None;
        if n >= max {
            let same = |e: &Entry| e.doc == *doc && e.client == *client;
            let mut replaced = None;
            for c in registry.of(user) {
                let Some(e) = registry.entries.get(&c) else {
                    continue;
                };
                if same(e) && e.taking_over.is_some() {
                    // Another connection of this client is taking over already.
                    return Err(RegisterError::TooMany);
                }
                if same(e) && !e.superseded {
                    replaced = Some(c);
                }
            }
            let Some(replaced) = replaced else {
                return Err(RegisterError::TooMany);
            };
            if let Some(e) = registry.entries.get_mut(&replaced) {
                e.superseded = true;
            }
            taking_over = Some(replaced);
        }
        registry
            .by_user
            .entry(user.clone())
            .or_default()
            .insert(conn);
        registry.entries.insert(
            conn,
            Entry {
                user: user.clone(),
                doc: doc.clone(),
                client: client.clone(),
                token_hash: token_hash.to_owned(),
                outbox,
                settled: None,
                recheck: false,
                room: None,
                revoked: None,
                superseded: false,
                taking_over,
            },
        );
        Ok(Registration {
            hub: self.clone(),
            conn,
        })
    }

    /// How many document connections the account has registered.
    pub fn connections_of(&self, user: &str) -> usize {
        lock(&self.inner.registry)
            .by_user
            .get(user)
            .map_or(0, |c| c.len())
    }

    /// Open rooms and registered connections.
    pub fn gauges(&self) -> Gauges {
        Gauges {
            rooms: lock(&self.inner.rooms).len(),
            connections: lock(&self.inner.registry).entries.len(),
        }
    }

    /// Closes the settled connections `pick` chooses with `code` and `reason` (and tells their
    /// rooms), and marks the unsettled ones it chooses for a recheck. Answers how many were closed.
    /// `user_wide`: the access of the accounts it closes ended (their detached locks go too).
    fn close_where(
        &self,
        code: u16,
        reason: &str,
        user_wide: bool,
        pick: impl Fn(&Entry) -> bool,
    ) -> usize {
        let (closed, revoked) = {
            let mut registry = lock(&self.inner.registry);
            let mut revoked = Vec::new();
            let mut closed = 0;
            for (conn, entry) in registry.entries.iter_mut().filter(|(_, e)| pick(e)) {
                if entry.settled.is_some() {
                    revoked.extend(entry.revoke(*conn, code, reason, user_wide));
                    closed += 1;
                } else {
                    entry.recheck = true;
                }
            }
            (closed, revoked)
        };
        tell_rooms(revoked, code, reason, user_wide);
        closed
    }

    /// Tells every open room `pick` chooses that the access of `user` there ended: their locks
    /// that wait detached (a client that went away a moment before) are released.
    fn release_detached(
        &self,
        user: &Id,
        code: u16,
        reason: &str,
        pick: impl Fn(&RoomHandle) -> bool,
    ) {
        let rooms: Vec<RoomHandle> = lock(&self.inner.rooms)
            .values()
            .filter(|r| pick(r))
            .cloned()
            .collect();
        for room in rooms {
            room.revoke(None, user, code, reason, true);
        }
    }

    /// Closes (4401) every connection of an account that no longer exists or may no longer sign
    /// in, or whose sessions all ended (password changed or reset, signed out everywhere).
    pub async fn drop_account(&self, user: &Id) {
        self.drop_account_with(user, close::SIGN_IN, "sign in again")
            .await;
    }

    /// [`Hub::drop_account`] with another close code and reason (4410 `reconnect` when it is not
    /// certain the sessions ended: see [`crate::state::Committed`]).
    pub async fn drop_account_with(&self, user: &Id, code: u16, reason: &str) {
        self.record(format!("drop_account {user}"));
        let n = self.close_where(code, reason, true, |e| e.user == *user);
        self.release_detached(user, code, reason, |_| true);
        metrics::dropped(DropCause::Account, n);
    }

    /// Closes (4401) every connection made with the session of this token hash (it was ended).
    pub async fn drop_session(&self, token_hash: &str) {
        self.drop_session_with(token_hash, close::SIGN_IN, "sign in again")
            .await;
    }

    /// [`Hub::drop_session`] with another close code and reason.
    pub async fn drop_session_with(&self, token_hash: &str, code: u16, reason: &str) {
        self.record("drop_session".to_owned());
        // (One session: the other clients of the account keep their detached locks.)
        let n = self.close_where(code, reason, false, |e| e.token_hash == token_hash);
        metrics::dropped(DropCause::Session, n);
    }

    /// After a user's role in an organisation or one of its projects changed: reads the role of
    /// each of their connections to the organisation's documents again, and closes (4403) those
    /// whose role went or is not the one they joined with. Connections whose role did not change
    /// stay. If the role cannot be read, the connection is closed.
    pub async fn drop_user(&self, store: &dyn Store, user: &Id, org: &Id) {
        self.record(format!("drop_user {user} {org}"));
        let settled: Vec<(ConnId, Id, ProjectRole)> = {
            let mut guard = lock(&self.inner.registry);
            let registry = &mut *guard;
            let mut out = Vec::new();
            let theirs: Vec<ConnId> = registry.of(user).collect();
            for conn in theirs {
                let Some(entry) = registry.entries.get_mut(&conn) else {
                    continue;
                };
                match &entry.settled {
                    Some((project, role)) => out.push((conn, project.clone(), *role)),
                    None => entry.recheck = true,
                }
            }
            out
        };
        // The role now, per project (read without holding the registry).
        let mut now: HashMap<Id, Option<Option<ProjectRole>>> = HashMap::new();
        for (_, project, _) in &settled {
            if now.contains_key(project) {
                continue;
            }
            let role = match store.project_by_id(project).await {
                // Another organisation's project: not this change's concern.
                Ok(Some(p)) if p.org_id != *org => None,
                Ok(Some(p)) => Some(role_in_project(store, user, &p).await.unwrap_or_else(|e| {
                    tracing::error!("could not read a role again, closing the connection: {e:?}");
                    None
                })),
                Ok(None) => Some(None),
                Err(e) => {
                    tracing::error!("could not read a role again, closing the connection: {e:#}");
                    Some(None)
                }
            };
            now.insert(project.clone(), role);
        }
        let changed: Vec<ConnId> = settled
            .into_iter()
            .filter(|(_, project, role)| {
                now.get(project)
                    .is_some_and(|r| r.is_some_and(|r| r != Some(*role)))
            })
            .map(|(conn, _, _)| conn)
            .collect();
        let reason = "your access changed";
        let (n, revoked) = {
            let mut registry = lock(&self.inner.registry);
            let mut revoked = Vec::new();
            let mut n = 0;
            for conn in &changed {
                if let Some(entry) = registry.entries.get_mut(conn) {
                    revoked.extend(entry.revoke(*conn, close::ACCESS_CHANGED, reason, false));
                    n += 1;
                }
            }
            (n, revoked)
        };
        tell_rooms(revoked, close::ACCESS_CHANGED, reason, false);
        metrics::dropped(DropCause::Access, n);
        // In the open documents of the organisation where the user may no longer edit, their
        // locks that wait detached go (whether or not they are connected there).
        let rooms: Vec<RoomHandle> = lock(&self.inner.rooms)
            .values()
            .filter(|r| r.org() == org)
            .cloned()
            .collect();
        let mut cannot_edit: HashMap<Id, bool> = HashMap::new();
        for room in rooms {
            let project = room.project().clone();
            if !cannot_edit.contains_key(&project) {
                // A role that cannot be read releases nothing (connections were closed above, which
                // fails closed; detached locks simply expire with the grace period).
                let lost = match store.project_by_id(&project).await {
                    Ok(Some(p)) => match role_in_project(store, user, &p).await {
                        Ok(role) => role.is_none_or(|r| r == ProjectRole::Viewer),
                        Err(_) => false,
                    },
                    Ok(None) => true,
                    Err(_) => false,
                };
                cannot_edit.insert(project.clone(), lost);
            }
            if cannot_edit.get(&project).copied().unwrap_or(false) {
                room.revoke(None, user, close::ACCESS_CHANGED, reason, true);
            }
        }
    }

    /// Marks the node as out of place (`true`: it lost its place in the cluster) or back in it.
    /// While out of place, a document whose room is not loaded is not opened: [`Hub::open`]
    /// answers [`OpenError::LostPlace`] before any read.
    pub fn set_out_of_place(&self, out: bool) {
        self.inner.out_of_place.store(out, Ordering::SeqCst);
    }

    /// A gate that holds an access recheck after it read and before it closes (for tests).
    #[doc(hidden)]
    pub fn recheck_gate(&self) -> &room::Gate {
        &self.inner.recheck_gate
    }

    /// The server is stopping: from now on `open` answers [`OpenError::Draining`] for a document
    /// whose room is not loaded (a loaded room is still answered), and [`Hub::shutdown`] hands
    /// the rooms over (closing them with 4410) instead of saying goodbye.
    pub fn begin_drain(&self) {
        self.inner.draining.store(true, Ordering::SeqCst);
    }

    /// Whether the server drains ([`Hub::begin_drain`]).
    pub fn is_draining(&self) -> bool {
        self.inner.draining.load(Ordering::SeqCst)
    }

    /// Whether the node is out of place ([`Hub::set_out_of_place`]).
    pub fn is_out_of_place(&self) -> bool {
        self.inner.out_of_place.load(Ordering::SeqCst)
    }

    /// Reads again, from the database, the session and the role of every settled connection, and
    /// closes those whose session ended or expired or whose account may not sign in (4401 `sign in
    /// again`), and those whose role went or differs from the one they joined with (4403 `your
    /// access changed`). The session cache is told of each session read (a split server's grace
    /// counts from it). A session that cannot be read keeps its connections, whose roles are
    /// judged all the same. It is the backstop for a revocation that never arrived (a lost bus
    /// message, a node that was away). Unsettled connections are skipped: their handshake reads
    /// afresh. A read that fails leaves its connections open (this round; the next one reads
    /// again). At most [`RECHECK_AT_ONCE`] reads run at once, and none holds the registry.
    ///
    /// One round runs at a time. A call made while one runs waits for it and then runs a round of
    /// its own (the one running may have read before the change the caller knows of); calls that
    /// meanwhile arrive too are covered by that one round, and answer 0. Answers how many
    /// connections this call's round closed. A round that is cancelled covers nobody.
    ///
    /// Locks that wait detached are not released here (as [`Hub::drop_user`] does): this is the
    /// backstop for a missed revocation, and those locks expire with their grace period.
    pub async fn recheck_access(
        &self,
        accounts: &dyn AccountStore,
        store: &dyn Store,
        now: f64,
    ) -> usize {
        let ticket = self.inner.rechecks_asked.fetch_add(1, Ordering::SeqCst) + 1;
        let mut rounds = self.inner.recheck.lock().await;
        if rounds.covered >= ticket {
            return 0;
        }
        // Every call asked for before the round begins is covered by it, once it has run (a round
        // that is cancelled covers nobody).
        let upto = self.inner.rechecks_asked.load(Ordering::SeqCst);
        let closed = self
            .recheck_round(accounts, store, now, &mut rounds.from)
            .await;
        rounds.covered = upto;
        closed
    }

    async fn recheck_round(
        &self,
        accounts: &dyn AccountStore,
        store: &dyn Store,
        now: f64,
        from: &mut String,
    ) -> usize {
        use futures_util::StreamExt;

        /// A settled connection: its account, session, project and role.
        struct Seen {
            conn: ConnId,
            user: Id,
            token_hash: String,
            project: Id,
            role: ProjectRole,
        }
        let seen: Vec<Seen> = {
            let registry = lock(&self.inner.registry);
            registry
                .entries
                .iter()
                .filter(|(_, e)| e.revoked.is_none())
                .filter_map(|(conn, e)| {
                    e.settled.as_ref().map(|(project, role)| Seen {
                        conn: *conn,
                        user: e.user.clone(),
                        token_hash: e.token_hash.clone(),
                        project: project.clone(),
                        role: *role,
                    })
                })
                .collect()
        };
        if seen.is_empty() {
            return 0;
        }
        let mut failed = false;

        // The sessions, one read each (see `session_works`).
        let cache = self.inner.sessions.get();
        let generation = cache.map_or(0, Sessions::generation);
        let wait = cache.and_then(Sessions::recheck_wait);
        let mut tokens: Vec<String> = seen.iter().map(|s| s.token_hash.clone()).collect();
        tokens.sort_unstable();
        tokens.dedup();
        let at = tokens.partition_point(|t| t < from);
        tokens.rotate_left(at);
        let unanswered = &AtomicUsize::new(0);
        let skipped = &AtomicUsize::new(usize::MAX);
        let sessions: HashMap<String, SessionRead> =
            futures_util::stream::iter(tokens.iter().cloned().enumerate())
                .map(|(n, token): (usize, String)| async move {
                    let works = match wait {
                        None => session_works(accounts, &token, now).await,
                        // (A split server. Those not asked count as not read.)
                        Some(_) if unanswered.load(Ordering::Relaxed) >= RECHECK_GIVE_UP => {
                            skipped.fetch_min(n, Ordering::Relaxed);
                            None
                        }
                        Some(wait) => {
                            let read = session_works(accounts, &token, now);
                            let works = tokio::time::timeout(wait, read).await.ok().flatten();
                            if works.is_some() {
                                unanswered.store(0, Ordering::Relaxed);
                            } else {
                                unanswered.fetch_add(1, Ordering::Relaxed);
                            }
                            works
                        }
                    };
                    (token, works)
                })
                .buffer_unordered(RECHECK_AT_ONCE)
                .collect()
                .await;
        if let Some(token) = tokens.get(skipped.load(Ordering::Relaxed)) {
            from.clone_from(token);
        }
        if let Some(cache) = cache {
            // (The confirmations first: a forget would make them count for nothing.)
            for (token, works) in &sessions {
                if let Some(Some((user, expires_at))) = works {
                    cache.confirmed(token, user, *expires_at, generation, now);
                }
            }
            for (token, works) in &sessions {
                if *works == Some(None) {
                    cache.forget_token(token);
                }
            }
        }
        let mut ended: Vec<ConnId> = Vec::new();
        let mut alive: Vec<&Seen> = Vec::new();
        for s in &seen {
            match sessions.get(&s.token_hash).and_then(Option::as_ref) {
                Some(None) => ended.push(s.conn),
                Some(Some(_)) => alive.push(s),
                None => {
                    failed = true;
                    alive.push(s);
                }
            }
        }

        // The roles, one read per account and project.
        let mut pairs: Vec<(Id, Id)> = alive
            .iter()
            .map(|s| (s.user.clone(), s.project.clone()))
            .collect();
        pairs.sort_unstable();
        pairs.dedup();
        let roles: HashMap<(Id, Id), Option<Option<ProjectRole>>> =
            futures_util::stream::iter(pairs)
                .map(|pair: (Id, Id)| async move {
                    let role = role_now(store, &pair.0, &pair.1).await;
                    (pair, role)
                })
                .buffer_unordered(RECHECK_AT_ONCE)
                .collect()
                .await;
        let mut changed: Vec<(ConnId, &Id, ProjectRole)> = Vec::new();
        for s in &alive {
            match roles
                .get(&(s.user.clone(), s.project.clone()))
                .copied()
                .flatten()
            {
                Some(now) if now != Some(s.role) => changed.push((s.conn, &s.project, s.role)),
                Some(_) => {}
                None => failed = true,
            }
        }
        if failed {
            tracing::warn!("an access recheck could not read everything; those connections stay");
        }
        self.inner.recheck_gate.pass().await;

        // Closes what is still as it was seen (a connection that settled again was judged by its
        // own handshake).
        let close = |conns: Vec<(ConnId, Option<(&Id, ProjectRole)>)>, code: u16, reason: &str| {
            let revoked = {
                let mut registry = lock(&self.inner.registry);
                let mut revoked = Vec::new();
                let mut n = 0;
                for (conn, was) in conns {
                    let Some(entry) = registry.entries.get_mut(&conn) else {
                        continue;
                    };
                    let same = match (&entry.settled, was) {
                        (Some((p, r)), Some((wp, wr))) => p == wp && *r == wr,
                        (Some(_), None) => true,
                        (None, _) => false,
                    };
                    if entry.revoked.is_none() && same {
                        revoked.extend(entry.revoke(conn, code, reason, false));
                        n += 1;
                    }
                }
                (n, revoked)
            };
            tell_rooms(revoked.1, code, reason, false);
            revoked.0
        };
        let n_sessions = close(
            ended.into_iter().map(|c| (c, None)).collect(),
            close::SIGN_IN,
            "sign in again",
        );
        let n_roles = close(
            changed
                .into_iter()
                .map(|(c, p, r)| (c, Some((p, r))))
                .collect(),
            close::ACCESS_CHANGED,
            "your access changed",
        );
        metrics::dropped(DropCause::Session, n_sessions);
        metrics::dropped(DropCause::Access, n_roles);
        n_sessions + n_roles
    }

    /// Closes every connection to a document (4404, telling the clients why) and unloads its room
    /// without waiting for it and without a snapshot (the document was deleted: a later join is
    /// refused because the document is gone).
    pub async fn close_document(&self, doc: &Id, reason: &str) {
        self.record(format!("close_document {doc}"));
        let n = self.close_where(close::GONE, reason, false, |e| e.doc == *doc);
        metrics::dropped(DropCause::Document, n);
        let room = lock(&self.inner.rooms).remove(doc);
        if let Some(room) = room {
            let reason = reason.to_owned();
            tokio::spawn(async move { room.close(close::GONE, &reason, false).await });
        }
    }

    /// Loads the room of `doc` and puts it in the hub (the document's gate is held). A room whose
    /// load began before a fence is stale (its lease may be one another node took meanwhile): it
    /// is closed with 4410 and the load is made again (a few times, then answered as a failure).
    async fn load_and_insert(&self, state: &AppState, doc: &str) -> Result<RoomHandle, OpenError> {
        for _ in 0..STALE_LOADS {
            let generation = self.inner.fences.load(Ordering::SeqCst);
            let init = load(state, doc).await?;
            let room = room::spawn(state.clone(), init);
            enum Placed {
                Kept,
                Closing,
                Stale,
            }
            let placed = {
                let mut rooms = lock(&self.inner.rooms);
                if self.inner.closing.load(Ordering::SeqCst) {
                    Placed::Closing
                } else if self.inner.fences.load(Ordering::SeqCst) != generation {
                    Placed::Stale
                } else {
                    rooms.insert(doc.to_owned(), room.clone());
                    Placed::Kept
                }
            };
            match placed {
                Placed::Kept => {
                    self.ensure_sweeper(state.settings.sweep_interval);
                    return Ok(room);
                }
                Placed::Closing => {
                    // Shutdown began while it loaded: it closes at once, unseen.
                    room.close(close::GOING_AWAY, "the server is shutting down", false)
                        .await;
                    return Err(OpenError::ShuttingDown);
                }
                Placed::Stale => {
                    room.close(close::MOVED, "reconnect", false).await;
                }
            }
        }
        Err(OpenError::LostPlace)
    }

    /// Sends a message to everyone who has a document open; nobody when its room is not open
    /// (never opens one).
    pub async fn notify(&self, doc: &str, msg: oswx_core::wire::ServerMsg) {
        if let Some(room) = self.loaded(doc) {
            room.notify(msg).await;
        }
    }

    /// [`Hub::notify`] with the message already encoded (what another node sent): nobody when the
    /// room is not open.
    pub async fn notify_frame(&self, doc: &str, frame: bytes::Bytes) {
        if let Some(room) = self.loaded(doc) {
            room.notify_frame(frame).await;
        }
    }

    // ------------------------------------------------------------------ sweeper

    /// Starts the sweeper unless it runs already. It holds the hub weakly: it stops when the hub
    /// is gone or shutting down.
    fn ensure_sweeper(&self, every: f64) {
        let mut sweeper = lock(&self.inner.sweeper);
        if sweeper.is_some() {
            return;
        }
        let hub: Weak<Inner> = Arc::downgrade(&self.inner);
        let every = Duration::from_secs_f64(every.max(0.001));
        *sweeper = Some(tokio::spawn(async move {
            let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                let Some(inner) = hub.upgrade() else {
                    return;
                };
                if inner.closing.load(Ordering::SeqCst) {
                    return;
                }
                Hub { inner }.sweep();
            }
        }));
    }

    /// One round of the sweeper: asks every open room to sweep and unload itself if it may,
    /// without waiting for any. Answers how many rooms were asked (a room that could not be asked,
    /// its queue full or its last sweep not yet taken, is skipped this round).
    pub fn sweep(&self) -> usize {
        let rooms: Vec<RoomHandle> = lock(&self.inner.rooms).values().cloned().collect();
        rooms.iter().filter(|r| r.sweep()).count()
    }

    // ------------------------------------------------------------------ shutdown

    /// Whether the hub is shutting down (no new rooms, no new connections).
    pub fn is_closing(&self) -> bool {
        self.inner.closing.load(Ordering::SeqCst)
    }

    /// Takes every room out of the hub and closes each with 4410 (`MOVED`) and `reason`, without a
    /// snapshot and without waiting. The connections that have settled are closed through their
    /// outboxes at once; one still in its handshake is told to look again and joins a room opened
    /// after the fence; a room that began to load before the fence is closed when it is ready
    /// instead of being kept. Unlike [`Hub::shutdown`] it leaves the hub open: new rooms may open
    /// afterwards. Answers how many rooms it closed.
    pub fn fence(&self, reason: &str) -> usize {
        let rooms: Vec<RoomHandle> = {
            let mut rooms = lock(&self.inner.rooms);
            // (Under the lock: a room placed after this sees another generation, or is drained.)
            self.inner.fences.fetch_add(1, Ordering::SeqCst);
            rooms.drain().map(|(_, r)| r).collect()
        };
        self.close_where(close::MOVED, reason, false, |_| true);
        let n = rooms.len();
        for room in rooms {
            let reason = reason.to_owned();
            tokio::spawn(async move { room.close(close::MOVED, &reason, false).await });
        }
        n
    }

    /// For tests of a crash: [`Hub::fence`] with no word to anybody. The rooms leave the hub, as
    /// after a fence, but are neither closed nor told anything. Their handles are leaked
    /// (`mem::forget`) on purpose: the clients' registrations hold handles too, and were the hub's
    /// the last to go, dropping it would close the room in an orderly way (a snapshot, the lease
    /// released), which could run before the test closes the pools and which a dead process does
    /// not do. What a leaked room can still write is refused by the lease epoch (or a closed
    /// pool). A room still loading at the crash is closed 4410 when it is ready (the fence
    /// generation moved). Answers how many rooms it took out.
    #[doc(hidden)]
    pub fn fence_silently(&self) -> usize {
        let rooms: Vec<RoomHandle> = {
            let mut rooms = lock(&self.inner.rooms);
            self.inner.fences.fetch_add(1, Ordering::SeqCst);
            rooms.drain().map(|(_, r)| r).collect()
        };
        let n = rooms.len();
        std::mem::forget(rooms);
        n
    }

    /// Closes every room: each stops taking frames, waits briefly for the journal's answers to
    /// changes in flight, closes its connections with `GOING_AWAY` and writes a final snapshot if
    /// it has new changes. When the hub drains ([`Hub::begin_drain`]) each room is handed over
    /// instead: it settles the answers, writes its snapshot, releases its lease and only then
    /// closes its connections with `MOVED` ([`DRAIN_REASON`]). No room opens and no connection
    /// registers afterwards. Calling it again does nothing more.
    pub async fn shutdown(&self) {
        self.inner.closing.store(true, Ordering::SeqCst);
        if let Some(task) = lock(&self.inner.sweeper).take() {
            task.abort();
        }
        let rooms: Vec<RoomHandle> = lock(&self.inner.rooms).drain().map(|(_, r)| r).collect();
        let draining = self.is_draining();
        let closing = rooms.iter().map(|r| async move {
            if draining {
                // (Snapshot written and lease released first, then the clients go elsewhere.)
                r.drain(DRAIN_REASON).await;
            } else {
                r.close(close::GOING_AWAY, "the server is shutting down", true)
                    .await;
            }
        });
        if tokio::time::timeout(SHUTDOWN_WAIT, futures_util::future::join_all(closing))
            .await
            .is_err()
        {
            tracing::warn!("some rooms did not close in time");
        }
    }
}

/// What a room of `doc` starts from: the document and project rows, the lease (acquired before the
/// head is read, so that no write of an older holder can land after the read), and the head.
/// Acquiring the lease runs on the journal's pool under its 2 s lock timeout
/// ([`lease::acquire`]): while a REST transaction holds the document's row, an open can fail,
/// and the client is answered `server_error` "try again".
async fn load(state: &AppState, doc: &str) -> Result<RoomInit, OpenError> {
    let document = state
        .store
        .document_by_id(doc)
        .await?
        .filter(|d| d.deleted_at.is_none())
        .ok_or(OpenError::NoDocument)?;
    let project = state
        .store
        .project_by_id(&document.project_id)
        .await?
        .ok_or(OpenError::NoDocument)?;
    let epoch = lease::acquire(
        state.store.as_ref(),
        doc,
        &state.node_id,
        state.cluster.timing().clock.now(),
        state.cluster.timing().dead_after,
    )
    .await
    // (Deleted between the read above and the lease: as if it had been found deleted.)
    .map_err(|e| match e.downcast::<lease::NoDocument>() {
        Ok(_) => OpenError::NoDocument,
        Err(other) => match other.downcast::<lease::HeldElsewhere>() {
            Ok(held) => {
                // (Read from the database just now: alive, whatever the board's last refresh of
                // the live set said of a node that has come back since.)
                state.online_board.seen_alive(&held.node_id);
                OpenError::HeldElsewhere {
                    node_id: held.node_id,
                    address: held.address,
                }
            }
            Err(other) => OpenError::Failed(other),
        },
    })?;
    let (head, _) = load_head(state.store.as_ref(), state.blobs.as_ref(), doc)
        .await
        .map_err(|e| match e {
            LoadError::NoDocument => OpenError::NoDocument,
            other => OpenError::Failed(other.into()),
        })?;
    let snapshot_seq = state
        .store
        .snapshot_at_or_before(doc, i64::try_from(head.seq).unwrap_or(i64::MAX))
        .await?
        .map_or(0, |s| u64::try_from(s.seq).unwrap_or(0));
    Ok(RoomInit {
        doc: doc.to_owned(),
        project: project.id,
        org: project.org_id,
        format_version: document.format_version,
        assembly: document.kind == "assembly",
        head,
        epoch,
        snapshot_seq,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_backoff_doubles_to_its_cap_and_is_forgotten() {
        let hub = Hub::new();
        let mut seen = Vec::new();
        for _ in 0..8 {
            hub.note_unknown("d");
            seen.push(hub.backoff_of("d").unwrap().as_millis());
        }
        assert_eq!(seen, [100, 200, 400, 800, 1600, 3200, 5000, 5000]);
        hub.note_durable("d");
        assert_eq!(hub.backoff_of("d"), None);

        hub.note_unknown("d");
        assert!(hub.backoff_of("d").is_some());
        tokio::time::advance(Duration::from_secs(61)).await;
        assert_eq!(hub.backoff_of("d"), None);

        for i in 0..=BACKOFF_DOCS {
            hub.note_unknown(&format!("doc{i}"));
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        assert_eq!(hub.backoff_of("doc0"), None);
        assert!(hub.backoff_of(&format!("doc{BACKOFF_DOCS}")).is_some());
        assert!(hub.backoff_of("doc1").is_some());
    }

    #[test]
    fn a_registry_entry_never_prints_its_token_hash() {
        let entry = Entry {
            user: "u".into(),
            doc: "d".into(),
            client: Arc::from("u.c"),
            token_hash: "5ecre7hash".into(),
            outbox: Outbox::new(1024),
            settled: None,
            recheck: false,
            room: None,
            revoked: None,
            superseded: false,
            taking_over: None,
        };
        let printed = format!("{entry:?}");
        assert!(printed.contains("u.c"), "{printed}");
        assert!(!printed.contains("5ecre7hash"), "{printed}");
    }

    fn connecting<'a>(
        conn: ConnId,
        user: &'a Id,
        doc: &'a Id,
        client: &'a Arc<str>,
    ) -> Connecting<'a> {
        Connecting {
            conn,
            user,
            doc,
            client,
            token_hash: "h",
            outbox: Outbox::new(1024),
        }
    }

    #[tokio::test]
    async fn fencing_closes_every_room_and_lets_new_ones_open() {
        let hub = Hub::new();
        let (user, doc) = ("u".to_owned(), "d".to_owned());
        let client: Arc<str> = Arc::from("u.desk");
        let outbox = Outbox::new(1024);
        let place = hub
            .register(
                Connecting {
                    conn: 1,
                    user: &user,
                    doc: &doc,
                    client: &client,
                    token_hash: "h",
                    outbox: outbox.clone(),
                },
                2,
            )
            .unwrap();
        assert!(place.settle(&"p".to_owned(), ProjectRole::Editor));
        assert_eq!(hub.fence("reconnect"), 0, "no room was open");
        assert_eq!(outbox.close_code(), Some(close::MOVED));
        assert!(!hub.is_closing());
        drop(place);
        let other: Arc<str> = Arc::from("u.laptop");
        assert!(
            hub.register(connecting(2, &user, &doc, &other), 2).is_ok(),
            "a connection may register after a fence"
        );
    }

    #[test]
    fn at_the_limit_one_take_over_at_a_time_passes() {
        let hub = Hub::new();
        let (user, doc) = ("u".to_owned(), "d".to_owned());
        let (desk, laptop): (Arc<str>, Arc<str>) = (Arc::from("u.desk"), Arc::from("u.laptop"));
        let _a = hub.register(connecting(1, &user, &doc, &desk), 2).unwrap();
        let _b = hub
            .register(connecting(2, &user, &doc, &laptop), 2)
            .unwrap();
        // A new client: refused.
        let other: Arc<str> = Arc::from("u.phone");
        assert!(matches!(
            hub.register(connecting(3, &user, &doc, &other), 2),
            Err(RegisterError::TooMany)
        ));
        // The desk again takes over its connection; a second at the same time does not.
        let first = hub.register(connecting(4, &user, &doc, &desk), 2).unwrap();
        assert!(matches!(
            hub.register(connecting(5, &user, &doc, &desk), 2),
            Err(RegisterError::TooMany)
        ));
        assert_eq!(
            hub.connections_of(&user),
            3,
            "the limit passed by one at most"
        );
        // The take-over never joined: the desk may try again.
        drop(first);
        assert_eq!(hub.connections_of(&user), 2);
        let _again = hub.register(connecting(6, &user, &doc, &desk), 2).unwrap();
        // Another document is not a take-over.
        let elsewhere = "e".to_owned();
        assert!(matches!(
            hub.register(connecting(7, &user, &elsewhere, &laptop), 2),
            Err(RegisterError::TooMany)
        ));
    }

    #[test]
    fn a_relayed_connection_that_is_welcomed_ends_its_take_over() {
        let hub = Hub::new();
        let (user, doc) = ("u".to_owned(), "d".to_owned());
        let (desk, laptop): (Arc<str>, Arc<str>) = (Arc::from("u.desk"), Arc::from("u.laptop"));
        let _a = hub.register(connecting(1, &user, &doc, &desk), 2).unwrap();
        let _b = hub
            .register(connecting(2, &user, &doc, &laptop), 2)
            .unwrap();
        let first = hub.register(connecting(3, &user, &doc, &desk), 2).unwrap();
        assert!(matches!(
            hub.register(connecting(4, &user, &doc, &desk), 2),
            Err(RegisterError::TooMany)
        ));
        // It was relayed and welcomed (it never joins a room here): the next one may come.
        first.relayed();
        assert!(hub.register(connecting(5, &user, &doc, &desk), 2).is_ok());
    }
}
