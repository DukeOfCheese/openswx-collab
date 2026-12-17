//! What must happen on every node, not only this one: closing connections, forgetting cached
//! sessions, telling a room's clients something. [`Everywhere`] does each effect here and
//! publishes it on the bus ([`crate::bus`]); [`listener`] applies on this node what the other
//! nodes publish.

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::broadcast::error::RecvError;

use crate::bus::{BusMsg, Envelope};
use crate::clock::Clock;
use crate::hub::Hub;
use crate::online::OnlineBoard;
use crate::sessions::Sessions;
use crate::state::AppState;
use crate::store::{Id, Store};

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
        if let Err(e) = self.state.cluster.bus().publish(envelope).await {
            tracing::warn!("the other nodes could not be told: {e:#}");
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

/// What a node knows to apply what another sent: the effects' targets, and the clock that dates
/// the lists.
struct Listener {
    node_id: String,
    hub: Hub,
    sessions: Sessions,
    store: Arc<dyn Store>,
    online: Arc<OnlineBoard>,
    clock: Clock,
}

/// What this node does for a message `from` another node sent: the local effect, nothing more.
async fn apply(l: &Listener, from: &str, msg: BusMsg) {
    let (hub, sessions, store) = (&l.hub, &l.sessions, l.store.as_ref());
    match msg {
        BusMsg::DropAccount { user, code, reason } => {
            hub.drop_account_with(&user, code, &reason).await;
        }
        BusMsg::DropSession {
            token_hash,
            code,
            reason,
        } => hub.drop_session_with(&token_hash, code, &reason).await,
        BusMsg::DropUser { user, org } => hub.drop_user(store, &user, &org).await,
        BusMsg::CloseDocument { doc, reason } => hub.close_document(&doc, &reason).await,
        BusMsg::Notify { doc, frame } => hub.notify_frame(&doc, Bytes::clone(&frame)).await,
        BusMsg::ForgetToken { token_hash } => sessions.forget_token(&token_hash),
        BusMsg::ForgetUser { user } => sessions.forget_user(&user),
        BusMsg::Online { doc, people, count } => {
            l.online
                .put(from, &doc, people, count as usize, l.clock.now());
        }
    }
}

/// Applies what the other nodes publish, until the bus ends. It subscribes when called (so that
/// nothing published after the call is missed) and returns the future that does the work.
pub(crate) fn listener(state: &AppState) -> impl Future<Output = ()> + Send + 'static {
    let sub = state.cluster.bus().subscribe();
    let l = Listener {
        node_id: state.node_id.clone(),
        hub: state.hub.clone(),
        sessions: state.sessions.clone(),
        store: state.store.clone(),
        online: state.online_board.clone(),
        clock: state.cluster.timing().clock.clone(),
    };
    let state = state.clone();
    listen(sub, l, state)
}

async fn listen(mut sub: crate::bus::Subscription, l: Listener, state: AppState) {
    loop {
        let (received, soft) = tokio::select! {
            r = sub.must.recv() => (r, false),
            r = sub.soft.recv() => (r, true),
            changed = sub.gaps.changed() => {
                if changed.is_err() {
                    return;
                }
                tracing::warn!("the bus may have lost messages");
                recover(&state).await;
                continue;
            }
        };
        match received {
            Ok(envelope) if envelope.from == l.node_id => {}
            Ok(envelope) => apply(&l, &envelope.from, envelope.msg).await,
            Err(RecvError::Lagged(missed)) if soft => {
                // (Only lists that the next refresh replaces: not a reason to recover.)
                tracing::warn!("this node missed {missed} online lists of the other nodes");
            }
            Err(RecvError::Lagged(missed)) => {
                tracing::warn!("this node missed {missed} messages of the other nodes");
                recover(&state).await;
            }
            Err(RecvError::Closed) => return,
        }
    }
}

/// What a node does after the bus may have lost messages or a listener restarted. (For now it only
/// says so; forgetting the cached sessions and checking every connection's access again follow.)
pub(crate) async fn recover(_state: &AppState) {
    tracing::debug!("recovering from a gap in the bus");
}
