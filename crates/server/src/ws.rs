//! `GET /api/documents/{document}/ws`: the live document WebSocket (protocol v2).
//!
//! Frames are binary MessagePack ([`oswx_core::wire`]); the largest frame taken is
//! `max_change_bytes + 65536` bytes ([`frame_limit`]). The WebSocket layer reads one byte more
//! ([`conn::read_limit`]): a frame just over the limit is read whole and refused with close 1009;
//! a longer one is refused by the layer without being read, and closed 1002 (which a client still
//! sending the rest of that frame usually loses to the reset, seeing the connection drop). A frame
//! within the limit that is not a `change` and is over 512 KiB is answered with an `error`
//! (`too_large`) in its turn and the connection kept. On joining, once the room is open (and so holds
//! the document's lease), the client's 1,000 most recent change ids in the document are read from the
//! journal and handed to that room (another room refuses them), so that its resends are recognised
//! whatever base they carry; this is repeated if the join has to be tried again.
//!
//! The handshake (inventory §5 "Handshake", in v2): the first frame must come within
//! [`HELLO_TIMEOUT`] and be a `hello`; then, each refusal being an `error` frame and a close:
//!
//! | what | `error` code | close |
//! |---|---|---|
//! | the first frame is late, text, not a hello, or malformed | `bad_hello` | 4400 |
//! | `protocol` is not [`PROTOCOL_VERSION`] | `protocol` | 4426 |
//! | the token is not a live session | `unauthorized` | 4401 |
//! | on a split server, the directory did not answer and the session has no grace left ([`crate::sessions`]) | `busy` | 4408 |
//! | the server holds as many document connections as it may ([`crate::Settings::max_document_connections`]; checked at once, before the hello) | `server_full` | 4429 |
//! | the account has `max_connections_per_user` document connections open already | `too_many_connections` | 4429 |
//! | the document is missing or deleted, or the account has no role in its project | `not_found` | 4404 |
//! | the document is open on another server that this server may not relay to (the request came from a server already, or the cluster has no secret) | `moved` | 4410 |
//! | the server is stopping | `shutting_down` | 1001 |
//! | the server failed | `server_error` | 1011 |
//!
//! A refused document is refused the same way whether it does not exist or is not yours. The
//! connection's client id is `<user id>.<client id of the hello>`; a second connection with the same
//! one replaces the first (4409). After the welcome, a text frame or a malformed one is answered with
//! `error` (`bad_message`) and the connection kept; a second hello is ignored.
//!
//! A document held by another node of a cluster is not refused: this node relays the socket to the
//! holder ([`crate::relay`]), after its own checks (session, role). Only when it may not relay does
//! the client get `moved`.
//!
//! From the session check on, the connection is registered with the hub ([`crate::hub`]), which
//! closes it when its access ends; if that happens while its role is being read, the session and
//! the role are read again.

use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use axum::routing::get;
use bytes::Bytes;
use futures_util::StreamExt;
use oswx_core::wire::{self, ClientMsg, PROTOCOL_VERSION};
use std::sync::Arc;

use crate::access::project_role;
use crate::client_addr::{ClientAddr, Vouched};
use crate::error::ApiPath;
use crate::hub::{Connecting, OpenError, RegisterError};
use crate::room::conn::{self, Outbox, error_frame};
use crate::room::{JoinError, JoinRequest, close};
use crate::security::{ProjectRole, token_hash};
use crate::sessions::DirectoryDown;
use crate::state::AppState;

/// How long a client has to send its hello.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(15);
/// How many times a join is tried when the room unloads under it.
const JOIN_TRIES: usize = 3;
/// How many of a client's latest change ids a join loads into the room's memory.
const RECENT_IDS: i64 = 1000;
/// How many times the session and role are read when drops keep coming during the handshake.
const SETTLE_TRIES: usize = 3;
/// The longest close reason sent.
const MAX_REASON: usize = 120;
/// How much a connection reads from its socket at once, and what its read buffer holds when no
/// frame larger than that is coming in. The WebSocket layer's default, 128 KiB, is allocated and
/// filled with zeros for every connection at its first read: with it an idle connection cost the
/// server about 170 KB, with this about 25 KB (`bench/results/README.md`). Messages here are
/// mostly far smaller; a larger frame grows the buffer while it is read.
pub(crate) const READ_BUFFER: usize = 8 * 1024;

/// The largest frame a client may send: `max_change_bytes` plus room for the envelope.
pub fn frame_limit(settings: &crate::Settings) -> usize {
    settings.max_change_bytes.saturating_add(65536)
}

pub(crate) fn router() -> Router<AppState> {
    Router::new().route("/api/documents/{document_id}/ws", get(document_ws))
}

async fn document_ws(
    State(state): State<AppState>,
    ApiPath(document_id): ApiPath<String>,
    Vouched(vouched): Vouched,
    ClientAddr(client_addr): ClientAddr,
    upgrade: WebSocketUpgrade,
) -> Response {
    let max = frame_limit(&state.settings);
    upgrade
        .max_message_size(conn::read_limit(max))
        .max_frame_size(conn::read_limit(max))
        .read_buffer_size(READ_BUFFER)
        .on_upgrade(move |socket| serve(state, document_id, vouched, client_addr, socket))
}

/// Sends an `error` and closes.
async fn refuse(mut socket: WebSocket, code: &str, message: &str, close_code: u16) {
    let _ = socket
        .send(Message::Binary(error_frame(code, message)))
        .await;
    let reason: String = message.chars().take(MAX_REASON).collect();
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code: close_code,
            reason: reason.into(),
        })))
        .await;
    // Let the close frame arrive before the socket goes (read until the client answers it).
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = socket.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    })
    .await;
}

/// Closes a connection whose session could not be looked up: never 4401, which would sign the
/// client out.
async fn unchecked(socket: WebSocket, error: anyhow::Error) {
    if error.is::<DirectoryDown>() {
        // (Said by the sessions, once in a while rather than per connection.)
        return refuse(socket, "busy", "try again", close::TOO_SLOW).await;
    }
    tracing::error!("a document connection failed: {error:#}");
    refuse(socket, "server_error", "try again", close::SERVER_ERROR).await
}

/// The first frame's bytes and message; `None` if it was not a usable hello (or the client went
/// away). The bytes hold the token: they are only ever relayed, never logged.
async fn first_frame(socket: &mut WebSocket, max: usize) -> Option<(Bytes, Result<ClientMsg, ()>)> {
    loop {
        match socket.next().await? {
            Ok(Message::Binary(frame)) => {
                let decoded = wire::decode_client(&frame, max).map_err(|_| ());
                return Some((frame, decoded));
            }
            Ok(Message::Text(_)) => return Some((Bytes::new(), Err(()))),
            Ok(Message::Ping(_) | Message::Pong(_)) => continue,
            Ok(Message::Close(_)) | Err(_) => return None,
        }
    }
}

/// What a document connection over the server's ceiling is told.
const SERVER_FULL: &str =
    "the server holds as many document connections as it can; try again later";

/// What a client is told when its document is open on another server (that it is not relayed to).
pub(crate) const HELD_ELSEWHERE: &str = "the document is open on another server; reconnect";

async fn serve(
    state: AppState,
    document_id: String,
    vouched: bool,
    client_addr: String,
    mut socket: WebSocket,
) {
    // Counted from the upgrade, before the hello: a socket that never says hello holds a place.
    // Held until the socket closes: by the reader and, once the socket is split, by the writer
    // too, which may still be flushing to the socket after the reader has ended.
    let Some(place) = state
        .hub
        .take_socket(state.settings.max_document_connections())
    else {
        return refuse(socket, "server_full", SERVER_FULL, close::TOO_MANY).await;
    };
    let max = frame_limit(&state.settings);
    let bad_hello = "the first message must be a valid hello";
    let hello = match tokio::time::timeout(HELLO_TIMEOUT, first_frame(&mut socket, max)).await {
        Ok(Some((frame, Ok(hello @ ClientMsg::Hello { .. })))) => (frame, hello),
        Ok(None) => return,
        Ok(Some(_)) | Err(_) => {
            return refuse(socket, "bad_hello", bad_hello, close::BAD_HELLO).await;
        }
    };
    let (hello_bytes, hello) = hello;
    // Kept only for a relay: it holds the token.
    let mut hello_bytes = Some(hello_bytes);
    let ClientMsg::Hello {
        protocol,
        token,
        client_id,
        format_version,
        last_seq,
        ..
    } = hello
    else {
        return;
    };
    if client_id.contains('\0') {
        // (No database text holds the zero character; the client id is part of journal rows.)
        return refuse(socket, "bad_hello", bad_hello, close::BAD_HELLO).await;
    }
    if protocol != PROTOCOL_VERSION {
        let message = format!("this server speaks protocol {PROTOCOL_VERSION}; update openswx");
        return refuse(socket, "protocol", &message, close::PROTOCOL).await;
    }
    let server_error = |e: anyhow::Error| {
        tracing::error!("a document connection failed: {e:#}");
    };
    let hash = token_hash(&token);
    drop(token);
    let session = match state
        .sessions
        .session(state.accounts.as_ref(), &hash, state.clock.now())
        .await
    {
        Ok(Some(session)) => session,
        Ok(None) => return refuse(socket, "unauthorized", "sign in again", close::SIGN_IN).await,
        Err(e) => return unchecked(socket, e).await,
    };
    let user_id = session.user_id.clone();
    let mut session_expires = session.expires_at;
    let outbox = Outbox::with_slowest_reader(
        4 * state.settings.max_change_bytes,
        state.room_hooks.slowest_reader,
    );
    let conn = conn::next_id();
    let client: Arc<str> = Arc::from(format!("{user_id}.{client_id}"));
    let connecting = Connecting {
        conn,
        user: &user_id,
        doc: &document_id,
        client: &client,
        token_hash: &hash,
        outbox: outbox.clone(),
    };
    let registration = match state
        .hub
        .register(connecting, state.settings.max_connections_per_user)
    {
        Ok(registration) => registration,
        Err(RegisterError::TooMany) => {
            crate::metrics::connection_refused();
            let message = "too many connections";
            return refuse(socket, "too_many_connections", message, close::TOO_MANY).await;
        }
        Err(RegisterError::ShuttingDown) if state.hub.is_draining() => {
            return refuse(socket, "moved", crate::hub::DRAIN_REASON, close::MOVED).await;
        }
        Err(RegisterError::ShuttingDown) => {
            let message = "the server is shutting down";
            return refuse(socket, "shutting_down", message, close::GOING_AWAY).await;
        }
    };
    let not_found = "no such document";
    let found = || async {
        let Some(doc) = state
            .store
            .document_by_id(&document_id)
            .await?
            .filter(|d| d.deleted_at.is_none())
        else {
            return anyhow::Ok(None);
        };
        let role = project_role(state.store.as_ref(), &user_id, &doc.project_id)
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        let name = state
            .store
            .person_by_id(&user_id)
            .await?
            .map(|u| u.name)
            .unwrap_or_default();
        Ok(role.map(|role| (role, name, doc.project_id)))
    };
    let mut settled = None;
    for attempt in 0..SETTLE_TRIES {
        if attempt > 0 {
            // A drop concerned this connection while its role was read: is the session still
            // live?
            match state
                .sessions
                .session(state.accounts.as_ref(), &hash, state.clock.now())
                .await
            {
                Ok(Some(s)) if s.user_id == user_id => session_expires = s.expires_at,
                Ok(_) => {
                    drop(registration);
                    return refuse(socket, "unauthorized", "sign in again", close::SIGN_IN).await;
                }
                Err(e) => {
                    drop(registration);
                    return unchecked(socket, e).await;
                }
            }
        }
        match found().await {
            Ok(Some((role, name, project))) => {
                if registration.settle(&project, role) {
                    settled = Some((role, name));
                    break;
                }
            }
            Ok(None) => {
                drop(registration);
                return refuse(socket, "not_found", not_found, close::GONE).await;
            }
            Err(e) => {
                server_error(e);
                drop(registration);
                return refuse(socket, "server_error", "try again", close::SERVER_ERROR).await;
            }
        }
    }
    let Some((role, name)) = settled else {
        drop(registration);
        return refuse(socket, "busy", "try again", close::TOO_SLOW).await;
    };

    let (sink, stream) = socket.split();
    let place = Arc::new(place);
    let (writer_place, writer_outbox) = (Arc::clone(&place), outbox.clone());
    tokio::spawn(async move {
        conn::write(sink, writer_outbox).await;
        drop(writer_place);
    });
    // The writer ends only when the outbox is closed: whichever way this function ends from here
    // on (a panic included), the outbox is closed, so that the socket and its place go.
    let _closes = CloseOutbox(outbox.clone());
    let heard = conn::Heard::new(state.clock.clone());
    let mut request = JoinRequest {
        conn,
        outbox: outbox.clone(),
        heard: heard.clone(),
        user: user_id.clone(),
        name,
        role,
        client,
        format_version,
        last_seq,
        recent_ids: Vec::new(),
        ids_complete: false,
        room: 0,
        session_expires,
    };
    let mut joined = None;
    for _ in 0..JOIN_TRIES {
        let room = match state.hub.open(&state, &document_id).await {
            Ok(room) => room,
            Err(OpenError::NoDocument) => {
                send_refusal(&outbox, "not_found", not_found, close::GONE);
                drop(registration);
                return drain(stream).await;
            }
            Err(OpenError::Draining) => {
                send_refusal(&outbox, "moved", crate::hub::DRAIN_REASON, close::MOVED);
                drop(registration);
                return drain(stream).await;
            }
            Err(OpenError::ShuttingDown) if state.hub.is_draining() => {
                send_refusal(&outbox, "moved", crate::hub::DRAIN_REASON, close::MOVED);
                drop(registration);
                return drain(stream).await;
            }
            Err(OpenError::ShuttingDown) => {
                let message = "the server is shutting down";
                send_refusal(&outbox, "shutting_down", message, close::GOING_AWAY);
                drop(registration);
                return drain(stream).await;
            }
            Err(OpenError::HeldElsewhere { node_id, address }) => {
                // One hop only, and none without a cluster secret (the holder could not tell
                // this node's relay from a client's).
                if vouched || state.settings.cluster_secret.is_empty() {
                    send_refusal(&outbox, "moved", HELD_ELSEWHERE, close::MOVED);
                    drop(registration);
                    return drain(stream).await;
                }
                crate::relay::relay(
                    &state,
                    (&node_id, &address),
                    &document_id,
                    (hello_bytes.take().unwrap_or_default(), &client_addr),
                    outbox,
                    stream,
                    &registration,
                )
                .await;
                drop(registration);
                return;
            }
            Err(OpenError::LostPlace) => {
                send_refusal(
                    &outbox,
                    "moved",
                    "this server lost its place; reconnect",
                    close::MOVED,
                );
                drop(registration);
                return drain(stream).await;
            }
            Err(e @ OpenError::Failed(_)) => {
                server_error(e.into());
                send_refusal(&outbox, "server_error", "try again", close::SERVER_ERROR);
                drop(registration);
                return drain(stream).await;
            }
        };
        // What this client already sent to the document, read only now that this room holds the
        // lease (no earlier room can commit any more), so that the room recognises its resends. A
        // viewer cannot send changes: nothing to load, and the room never looks its ids up.
        if role != ProjectRole::Viewer {
            match state
                .store
                .recent_change_ids(&document_id, &request.client, RECENT_IDS)
                .await
            {
                Ok(ids) => {
                    // Fewer than asked for: these are all of them.
                    request.ids_complete = (ids.len() as i64) < RECENT_IDS;
                    request.recent_ids = ids
                        .into_iter()
                        .filter_map(|(id, seq)| Some((id, u64::try_from(seq).ok()?)))
                        .collect();
                }
                Err(e) => {
                    server_error(e);
                    send_refusal(&outbox, "server_error", "try again", close::SERVER_ERROR);
                    drop(registration);
                    return drain(stream).await;
                }
            }
        }
        request.room = room.id();
        // Bounded: a room that does not take the join (stuck) cannot hold the handshake forever.
        // (If it takes the join later, the connection is closed by then and never registers.)
        match tokio::time::timeout(state.room_hooks.join_wait, room.join(request)).await {
            Ok(Ok(())) => {
                registration.joined(&room);
                joined = Some(room);
                break;
            }
            // The room was ending at that moment: open it again.
            Ok(Err(JoinError::Gone(back))) => request = *back,
            Ok(Err(JoinError::Lost)) => {
                outbox.close(close::MOVED, "reconnect");
                drop(registration);
                return drain(stream).await;
            }
            Err(_) => {
                state.room_hooks.after_join_timeout.pass().await;
                outbox.close(close::MOVED, "reconnect");
                // The room may have taken the join just as the wait ran out: no reader will ever
                // tell it the connection went, so it is told now (nothing, if it never joined).
                let gone = room.clone();
                tokio::spawn(async move { gone.leave(conn).await });
                drop(registration);
                return drain(stream).await;
            }
        }
    }
    let Some(room) = joined else {
        send_refusal(&outbox, "busy", "try again", close::TOO_SLOW);
        drop(registration);
        return drain(stream).await;
    };
    // (It holds the token, and shares the read buffer: not for the connection's life.)
    drop(hello_bytes);
    conn::read(stream, conn, outbox, heard, room, max).await;
    drop(registration);
}

/// Closes a connection's queue when dropped, if nothing closed it before (a close that is already
/// there is kept): 1011 after a panic, a normal close otherwise.
pub(crate) struct CloseOutbox(pub(crate) Arc<Outbox>);

impl Drop for CloseOutbox {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.close(close::SERVER_ERROR, "try again");
        } else {
            self.0.close(close::NORMAL, "");
        }
    }
}

/// An `error` and a close, through a connection's queue (whose writer is already running).
pub(crate) fn send_refusal(outbox: &Outbox, code: &str, message: &str, close_code: u16) {
    outbox.release(error_frame(code, message));
    let reason: String = message.chars().take(MAX_REASON).collect();
    outbox.close(close_code, &reason);
}

/// Reads (and drops) what a refused client still sends until it answers the close.
pub(crate) async fn drain(mut stream: futures_util::stream::SplitStream<WebSocket>) {
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = stream.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_closes_the_outbox_server_error() {
        let outbox = Outbox::new(1 << 20);
        let guarded = outbox.clone();
        let result = std::panic::catch_unwind(move || {
            let _closes = CloseOutbox(guarded);
            panic!("the relay failed");
        });
        assert!(result.is_err());
        assert!(outbox.is_closed());
        assert_eq!(outbox.close_code(), Some(close::SERVER_ERROR));
    }

    #[test]
    fn an_ordinary_exit_closes_the_outbox_but_keeps_an_earlier_close() {
        let outbox = Outbox::new(1 << 20);
        drop(CloseOutbox(outbox.clone()));
        assert_eq!(outbox.close_code(), Some(close::NORMAL));
        let moved = Outbox::new(1 << 20);
        moved.close(close::MOVED, "elsewhere");
        drop(CloseOutbox(moved.clone()));
        assert_eq!(moved.close_code(), Some(close::MOVED));
    }
}
