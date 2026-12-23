//! What must happen on every node, not only this one: closing connections, forgetting cached
//! sessions, telling a room's clients something. [`Everywhere`] does each effect here and
//! publishes it on the bus ([`crate::bus`]); [`listener`] applies on this node what the other
//! nodes publish.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Semaphore;
use tokio::sync::broadcast::error::RecvError;

use crate::bus::{BusMsg, BusRefused, Envelope};
use crate::clock::Clock;
use crate::ext::{self, Extensions};
use crate::hub::Hub;
use crate::online::OnlineBoard;
use crate::sessions::Sessions;
use crate::state::AppState;
use crate::store::{AccountStore, Id, Store};

/// The longest a publish holds up its caller; a bus that takes longer is warned of and given up on
/// (what this node did stands, and the other nodes' own rechecks backstop the message).
pub const PUBLISH_WAIT: Duration = Duration::from_secs(2);

/// How many `DropUser` messages are applied at once (each reads the database).
pub const DROP_USER_AT_ONCE: usize = 8;

/// Effects on this node and on the others: each does what it does here, then publishes it on the
/// bus ([`AppState::everywhere`]). A publish that fails is logged and goes unheeded: what this node
/// did stands.
pub struct Everywhere<'a> {
    state: &'a AppState,
}

impl AppState {
    /// What must happen on every node (closing connections, forgetting sessions, telling a room's
    /// clients) goes through this, never straight to the hub or the session cache.
    pub fn everywhere(&self) -> Everywhere<'_> {
        Everywhere { state: self }
    }
}

impl Everywhere<'_> {
    async fn publish(&self, msg: BusMsg) {
        let envelope = Envelope {
            from: self.state.node_id.clone(),
            msg,
        };
        let bus = self.state.cluster.bus();
        match tokio::time::timeout(PUBLISH_WAIT, bus.publish(envelope)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!("the other nodes could not be told: {e:#}"),
            Err(_) => tracing::warn!(
                "the bus did not take a message in {} s; the other nodes were not told",
                PUBLISH_WAIT.as_secs()
            ),
        }
    }

    /// [`Hub::drop_account_with`] here and on the other nodes.
    pub async fn drop_account_with(&self, user: &Id, code: u16, reason: &str) {
        self.state.hub.drop_account_with(user, code, reason).await;
        self.publish(BusMsg::DropAccount {
            user: user.clone(),
            code,
            reason: reason.to_owned(),
        })
        .await;
    }

    /// [`Hub::drop_session_with`] here and on the other nodes.
    pub async fn drop_session_with(&self, token_hash: &str, code: u16, reason: &str) {
        self.state
            .hub
            .drop_session_with(token_hash, code, reason)
            .await;
        self.publish(BusMsg::DropSession {
            token_hash: token_hash.to_owned(),
            code,
            reason: reason.to_owned(),
        })
        .await;
    }

    /// [`Hub::drop_user`] here and on the other nodes.
    pub async fn drop_user(&self, user: &Id, org: &Id) {
        self.state
            .hub
            .drop_user(self.state.store.as_ref(), user, org)
            .await;
        self.publish(BusMsg::DropUser {
            user: user.clone(),
            org: org.clone(),
        })
        .await;
    }

    /// [`Hub::close_document`] here and on the other nodes.
    pub async fn close_document(&self, doc: &Id, reason: &str) {
        self.state.hub.close_document(doc, reason).await;
        self.publish(BusMsg::CloseDocument {
            doc: doc.clone(),
            reason: reason.to_owned(),
        })
        .await;
    }

    /// [`Hub::notify`] here and on the other nodes (which are handed the encoded message).
    pub async fn notify(&self, doc: &str, msg: oswx_core::wire::ServerMsg) {
        let frame = oswx_core::wire::encode_server(&msg);
        self.state.hub.notify(doc, msg).await;
        self.publish(BusMsg::Notify {
            doc: doc.to_owned(),
            frame,
        })
        .await;
    }

    /// [`Sessions::forget_token`] here and on the other nodes.
    pub async fn forget_token(&self, token_hash: &str) {
        self.state.sessions.forget_token(token_hash);
        self.publish(BusMsg::ForgetToken {
            token_hash: token_hash.to_owned(),
        })
        .await;
    }

    /// [`Sessions::forget_user`] here and on the other nodes.
    pub async fn forget_user(&self, user: &str) {
        self.state.sessions.forget_user(user);
        self.publish(BusMsg::ForgetUser {
            user: user.to_owned(),
        })
        .await;
    }

    /// Tells the extension on this node and on every other node ([`Extensions::on_bus`]). A topic
    /// or payload out of bounds ([`crate::bus::check_ext`]) is refused before anything happens;
    /// otherwise this node's extension is told in a task of its own (not awaited), then the
    /// message is published.
    pub async fn ext(&self, topic: &str, payload: serde_json::Value) -> Result<(), BusRefused> {
        crate::bus::check_ext(topic, &payload)?;
        let (extension, t, p) = (self.state.ext.clone(), topic.to_owned(), payload.clone());
        tokio::spawn(async move { ext::deliver_bus(&extension, t, p).await });
        self.publish(BusMsg::Ext {
            topic: topic.to_owned(),
            payload,
        })
        .await;
        Ok(())
    }

    /// Tells the other nodes who is online in a document this node holds (an empty list: nobody
    /// any more). There is no effect here: this node reads its own rooms.
    pub async fn online(&self, doc: &Id, people: Vec<crate::hub::Online>, count: u32) {
        self.publish(BusMsg::Online {
            doc: doc.clone(),
            people,
            count,
        })
        .await;
    }
}

/// How many extension messages are handed to the extension at once on one node; the rest are
/// dropped with a warning and the extension is told of a gap ([`Extensions::on_bus_gap`]).
pub const EXT_AT_ONCE: usize = 64;

/// What a node knows to apply what another sent: the effects' targets, and the clock that dates
/// the lists.
struct Listener {
    node_id: String,
    hub: Hub,
    sessions: Sessions,
    store: Arc<dyn Store>,
    online: Arc<OnlineBoard>,
    clock: Clock,
    /// Bounds the `DropUser`s applied at once.
    drop_users: Arc<Semaphore>,
    ext: Arc<dyn Extensions>,
    /// Bounds the extension messages handed over at once.
    ext_slots: Arc<Semaphore>,
    /// Whether a gap told to the extension for a dropped message is still on its way.
    ext_gap_pending: Arc<AtomicBool>,
}

/// What [`recover`] needs, and nothing else: the listener holds this rather than the whole state.
#[derive(Clone)]
struct Recovery {
    hub: Hub,
    sessions: Sessions,
    accounts: Arc<dyn AccountStore>,
    store: Arc<dyn Store>,
    clock: Clock,
    ext: Arc<dyn Extensions>,
}

impl Recovery {
    fn of(state: &AppState) -> Self {
        Recovery {
            hub: state.hub.clone(),
            sessions: state.sessions.clone(),
            accounts: state.accounts.clone(),
            store: state.store.clone(),
            clock: state.clock.clone(),
            ext: state.ext.clone(),
        }
    }

    async fn run(&self) {
        self.sessions.forget_all();
        // (In a task of its own: a slow extension does not hold up the recovery.)
        let ext = self.ext.clone();
        tokio::spawn(async move { ext::deliver_bus_gap(&ext).await });
        // (A recheck already running does not stand in for this one: the hub gives a call made
        // meanwhile a round of its own.)
        let closed = self
            .hub
            .recheck_access(
                self.accounts.as_ref(),
                self.store.as_ref(),
                self.clock.now(),
            )
            .await;
        for (doc, _) in self.hub.open_rooms() {
            match self.store.document_by_id(&doc).await {
                Ok(Some(d)) if d.deleted_at.is_none() => {
                    // (A project that is gone, or deleted with its organisation: the queries
                    // leave deleted projects out.)
                    match self.store.project_by_id(&d.project_id).await {
                        Ok(Some(_)) => {}
                        Ok(None) => {
                            self.hub
                                .close_document(&doc, "the project was deleted")
                                .await;
                        }
                        Err(e) => {
                            tracing::warn!("a project could not be read while recovering: {e:#}");
                        }
                    }
                }
                Ok(_) => {
                    self.hub
                        .close_document(&doc, "the document was deleted")
                        .await;
                }
                // (Not read: left open; the next recovery reads again.)
                Err(e) => tracing::warn!("a document could not be read while recovering: {e:#}"),
            }
        }
        tracing::info!("recovered from the bus: {closed} connections closed");
    }
}

/// Runs [`Recovery`] in a task, at most one at a time; a trigger that comes while one runs makes it
/// run once more (what the trigger concerns may have happened after the running one read).
#[derive(Clone)]
struct Recoverer {
    recovery: Recovery,
    /// `(running, again)`.
    flags: Arc<Mutex<(bool, bool)>>,
}

impl Recoverer {
    fn trigger(&self) {
        {
            let mut f = self.flags.lock().unwrap_or_else(PoisonError::into_inner);
            if f.0 {
                f.1 = true;
                return;
            }
            f.0 = true;
        }
        let me = self.clone();
        tokio::spawn(async move {
            // If the recovery panics, a later trigger may start one again. A normal end clears
            // `running` under the same lock that found no `again`, so a trigger in between is
            // never lost; the guard is disarmed then, so it cannot clear a newer task's flags.
            struct Reset(Option<Arc<Mutex<(bool, bool)>>>);
            impl Drop for Reset {
                fn drop(&mut self) {
                    if let Some(flags) = self.0.take() {
                        *flags.lock().unwrap_or_else(PoisonError::into_inner) = (false, false);
                    }
                }
            }
            let mut reset = Reset(Some(me.flags.clone()));
            loop {
                me.recovery.run().await;
                let mut f = me.flags.lock().unwrap_or_else(PoisonError::into_inner);
                if f.1 {
                    f.1 = false;
                } else {
                    f.0 = false;
                    reset.0 = None;
                    return;
                }
            }
        });
    }
}

/// What this node does for a message `from` another node sent: the local effect, nothing more.
/// A `DropUser` reads the database, so it is applied in a task of its own (the caller waits for a
/// place among [`DROP_USER_AT_ONCE`], not for the work).
async fn apply(l: &Listener, from: &str, msg: BusMsg) {
    let (hub, sessions) = (&l.hub, &l.sessions);
    match msg {
        BusMsg::DropAccount { user, code, reason } => {
            hub.drop_account_with(&user, code, &reason).await;
        }
        BusMsg::DropSession {
            token_hash,
            code,
            reason,
        } => hub.drop_session_with(&token_hash, code, &reason).await,
        BusMsg::DropUser { user, org } => {
            let Ok(permit) = Arc::clone(&l.drop_users).acquire_owned().await else {
                return;
            };
            let (hub, store) = (l.hub.clone(), l.store.clone());
            tokio::spawn(async move {
                hub.drop_user(store.as_ref(), &user, &org).await;
                drop(permit);
            });
        }
        BusMsg::CloseDocument { doc, reason } => hub.close_document(&doc, &reason).await,
        BusMsg::Notify { doc, frame } => hub.notify_frame(&doc, Bytes::clone(&frame)).await,
        BusMsg::ForgetToken { token_hash } => sessions.forget_token(&token_hash),
        BusMsg::ForgetUser { user } => sessions.forget_user(&user),
        BusMsg::Online { doc, people, count } => {
            l.online
                .put(from, &doc, people, count as usize, l.clock.now());
        }
        // (In a task of its own: the loop never waits for an extension.)
        BusMsg::Ext { topic, payload } => {
            let Ok(permit) = Arc::clone(&l.ext_slots).try_acquire_owned() else {
                tracing::warn!("the extension is too slow: a bus message was dropped");
                // (Told as a gap, at most one at a time: a flood does not spawn one per message.)
                if !l.ext_gap_pending.swap(true, Ordering::SeqCst) {
                    let (extension, pending) = (l.ext.clone(), l.ext_gap_pending.clone());
                    tokio::spawn(async move {
                        pending.store(false, Ordering::SeqCst);
                        ext::deliver_bus_gap(&extension).await;
                    });
                }
                return;
            };
            let extension = l.ext.clone();
            tokio::spawn(async move {
                ext::deliver_bus(&extension, topic, payload).await;
                drop(permit);
            });
        }
    }
}

/// Applies what the other nodes publish, until the bus ends. It subscribes when called (so that
/// nothing published after the call is missed) and returns the future that does the work.
///
/// Two loops run side by side, so that a flood of soft messages never waits behind a revocation
/// nor the other way round. The must-arrive loop applies in order and recovers ([`recover`]) from a
/// lag or a gap; the soft loop only puts lists on the board, and on a lag or a gap clears it (the
/// next refresh fills it). The listener holds what it applies to, not the whole [`AppState`]; it
/// ends when the bus does, and shutdown and a crash abort it with the node task.
pub(crate) fn listener(state: &AppState) -> impl Future<Output = ()> + Send + 'static {
    let sub = state.cluster.bus().subscribe();
    let l = Listener {
        node_id: state.node_id.clone(),
        hub: state.hub.clone(),
        sessions: state.sessions.clone(),
        store: state.store.clone(),
        online: state.online_board.clone(),
        clock: state.cluster.timing().clock.clone(),
        drop_users: Arc::new(Semaphore::new(DROP_USER_AT_ONCE)),
        ext: state.ext.clone(),
        ext_slots: Arc::new(Semaphore::new(EXT_AT_ONCE)),
        ext_gap_pending: Arc::default(),
    };
    let recoverer = Recoverer {
        recovery: Recovery::of(state),
        flags: Arc::default(),
    };
    listen(sub, l, recoverer)
}

async fn listen(sub: crate::bus::Subscription, l: Listener, recoverer: Recoverer) {
    let crate::bus::Subscription { must, soft, gaps } = sub;
    tokio::join!(
        listen_must(must, gaps.clone(), &l, &recoverer),
        listen_soft(soft, gaps, &l),
    );
}

async fn listen_must(
    mut must: tokio::sync::broadcast::Receiver<Envelope>,
    mut gaps: tokio::sync::watch::Receiver<u64>,
    l: &Listener,
    recoverer: &Recoverer,
) {
    loop {
        tokio::select! {
            changed = gaps.changed() => {
                if changed.is_err() {
                    return;
                }
                tracing::warn!("the bus may have lost messages");
                recoverer.trigger();
            }
            received = must.recv() => match received {
                Ok(envelope) if envelope.from == l.node_id => {}
                Ok(envelope) => apply(l, &envelope.from, envelope.msg).await,
                Err(RecvError::Lagged(missed)) => {
                    tracing::warn!("this node missed {missed} messages of the other nodes");
                    recoverer.trigger();
                }
                Err(RecvError::Closed) => return,
            },
        }
    }
}

async fn listen_soft(
    mut soft: tokio::sync::broadcast::Receiver<Envelope>,
    mut gaps: tokio::sync::watch::Receiver<u64>,
    l: &Listener,
) {
    loop {
        tokio::select! {
            changed = gaps.changed() => {
                if changed.is_err() {
                    return;
                }
                l.online.clear();
            }
            received = soft.recv() => match received {
                Ok(envelope) if envelope.from == l.node_id => {}
                Ok(envelope) => apply(l, &envelope.from, envelope.msg).await,
                Err(RecvError::Lagged(missed)) => {
                    // (Lists that the next refresh replaces: the board is cleared rather than
                    // left with what is now out of date.)
                    tracing::warn!("this node missed {missed} online lists of the other nodes");
                    l.online.clear();
                }
                Err(RecvError::Closed) => return,
            },
        }
    }
}

/// What a node does after the bus may have lost messages or a listener restarted: forgets every
/// cached session, reads every connection's access again, and closes the rooms of documents that
/// were deleted (a close that never arrived).
pub(crate) async fn recover(state: &AppState) {
    Recovery::of(state).run().await;
}
