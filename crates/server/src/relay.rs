//! A document open on another node: the WebSocket of a client on this node, carried to the node that
//! holds the document (a byte-for-byte relay of the hello, the frames and the closes).
//!
//! The client's node has already checked the session and the role (a stranger never reaches the
//! holder) and keeps its own registration for the connection, so the per-account limits and the
//! hub's drops (a session that ends, a role that changes, a stop) reach a relayed client here too.
//! The holder checks everything again. The relay opens a WebSocket to the holder with the cluster's
//! secret and the client's address in two headers ([`crate::client_addr`]), sends the client's hello
//! as the bytes it came in (they hold the token: never decoded here, never logged), and then copies
//! frames both ways.
//!
//! - The holder's first frame (the welcome) is [`Outbox::release`]d to the client, the rest are
//!   queued as they come, but only once the client's queue has room ([`Outbox::room_for`]): a client
//!   that reads slowly slows the relay, which stops reading the holder, whose own slow-reader rules
//!   (soft frames dropped, then a close `TOO_SLOW`) apply as to any client of the holder.
//! - A close from the holder goes to the client with its code and reason; one from the client goes to
//!   the holder likewise. A close this node makes (the client's session ended, a stop) goes to the
//!   holder with the same code.
//! - A holder that cannot be reached, does not answer within [`RELAY_CONNECT_WAIT`], or drops the
//!   connection without a close, closes the client `moved` (4410): it reconnects, and lands on
//!   whichever node holds the document by then. Every write to the holder is bounded by
//!   `write_timeout`.
//!
//! A holder that never sends the welcome is given up on after [`RELAY_WELCOME_WAIT`]. Once it has,
//! the relay pings it when nothing was read from it for [`RELAY_PING_EVERY`] and gives up after
//! [`RELAY_SILENT_AFTER`] without a single frame or pong (the client's own node answers the client's pings, so nothing else
//! would notice), except while it waits for the client's queue (then `write_timeout` governs).
//! A holder whose room queue for this document is full stops reading its sockets, and so stops
//! answering pings: a relayed client is then closed 4410 after [`RELAY_SILENT_AFTER`] (8 s) where a
//! client connected to the holder itself would wait. It reconnects (to the holder, or to whichever
//! node holds the document by then). A holder that stays alive but stops serving a document for
//! longer is for the cluster's crash takeover.
//!
//! A holder that leaves the live set ([`crate::online::OnlineBoard::has_left`]: alive at one refresh
//! of the set, not at a later one, so its heartbeat lapsed after `dead_after`) ends the relay at
//! once, the client closed 4410 like any other loss of the holder: a node that died without a reset
//! is noticed when its row lapses, not [`RELAY_SILENT_AFTER`] after its last frame, and the
//! client's reconnect finds the document free. A holder never seen alive (one that has only just
//! started, before the set was refreshed) is not given up on this way.
//!
//! A holder nothing was read from for [`RELAY_PING_EVERY`] is pinged; one that is sending is known to
//! be alive. The relay's TLS settings (for an `https://` node address) are
//! [`crate::tls::client_config`]'s; if they cannot be made, or the connection fails, the client is
//! closed 4410 like any other failure to connect.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message as ClientMessage, WebSocket};
use bytes::Bytes;
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

use crate::client_addr::{CLIENT_ADDRESS_HEADER, CLUSTER_HEADER};
use crate::hub::Registration;
use crate::room::close;
use crate::room::conn::{Outbox, Pushed};
use crate::state::AppState;
use crate::ws::{HELD_ELSEWHERE, READ_BUFFER, drain, frame_limit, send_refusal};

/// How long the connection to the holder (TCP, and the upgrade) may take.
pub const RELAY_CONNECT_WAIT: Duration = Duration::from_secs(5);
/// How often the relay looks whether this node closed the client's connection.
pub const RELAY_CLOSED_CHECK: Duration = Duration::from_secs(1);
/// How long a holder has to send the welcome after the hello (a document may be loading).
pub const RELAY_WELCOME_WAIT: Duration = crate::ws::HELLO_TIMEOUT;
/// How long a holder may send nothing before the relay pings it (and how often it pings after).
pub const RELAY_PING_EVERY: Duration = Duration::from_secs(2);
/// How long a holder that has welcomed the client may send nothing at all (pongs included) before the
/// relay gives up on it. Not counted while the relay waits for the client's queue. A holder that is
/// dead (out of the live set) is given up on sooner, when its row lapses.
pub const RELAY_SILENT_AFTER: Duration = Duration::from_secs(8);
/// How long the other side is given to answer a close.
const CLOSE_WAIT: Duration = Duration::from_secs(2);
/// What the holder is told when this node closed the client.
const CLOSED_HERE: &str = "closed by the relaying server";

type Upstream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// How the relay ended.
enum End {
    /// The holder sent a close frame.
    Holder(u16, String),
    /// The holder's connection ended without one (a reset, a protocol error, end of stream).
    HolderLost,
    /// A frame to the holder could not be written in time.
    HolderStuck,
    /// The client's queue refused a frame: it is closed already.
    ClientClosed,
    /// The client sent a close (with its code and reason, or none), or went away (`None`).
    Client(Option<Option<(u16, String)>>),
    /// The client's frame could not be read (too large, malformed): it is closed 1002.
    ClientBad,
    /// This node closed the client (its access ended, a stop).
    Here,
}

/// Relays a client's WebSocket to the node that holds `doc`, until either side ends. `(node_id,
/// address)` is the holder's node id and address. `hello` is the client's first frame, as it came;
/// `client` is the client's address. `registration` is the client's own on this node: it is told
/// ([`Registration::relayed`]) when the holder's welcome goes to the client.
pub async fn relay(
    state: &AppState,
    (node_id, address): (&str, &str),
    doc: &str,
    (hello, client): (Bytes, &str),
    outbox: Arc<Outbox>,
    mut stream: SplitStream<WebSocket>,
    registration: &Registration,
) {
    let moved = |outbox: &Outbox| send_refusal(outbox, "moved", HELD_ELSEWHERE, close::MOVED);
    let Some(url) = crate::forward::holder_url(address, &["api", "documents", doc, "ws"], true)
    else {
        moved(&outbox);
        return drain(stream).await;
    };
    let write_wait = Duration::from_secs_f64(state.settings.write_timeout);
    let connected = tokio::time::timeout(
        RELAY_CONNECT_WAIT,
        connect(state, url, client, write_wait, hello),
    )
    .await;
    let upstream = match connected {
        Ok(Ok(upstream)) => upstream,
        failed => {
            let kind = match failed {
                Ok(Err(e)) => e.to_string(),
                _ => "timeout".to_owned(),
            };
            tracing::warn!(
                node = node_id,
                "a relay to the holder failed to start: {kind}"
            );
            moved(&outbox);
            return drain(stream).await;
        }
    };
    let (sink, mut holder) = upstream.split();
    let sink = tokio::sync::Mutex::new(sink);

    let started = Instant::now();
    let welcomed = AtomicBool::new(false);
    // When the holder last sent anything, as milliseconds after `started`.
    let last_read = AtomicU64::new(0);
    // Whether `down` waits for the client's queue (then it reads nothing, and write_timeout rules).
    let parked = AtomicBool::new(false);
    let touch = || last_read.store(millis(started), Ordering::Relaxed);
    let mut client_done = false;
    let down = async {
        loop {
            let next = holder.next().await;
            touch();
            match next {
                Some(Ok(Message::Binary(frame))) => {
                    if !welcomed.swap(true, Ordering::Relaxed) {
                        // (Before the release: once the client has its welcome, a take-over of
                        // it by the same client may follow at once.)
                        registration.relayed();
                        outbox.release(frame);
                        continue;
                    }
                    parked.store(true, Ordering::Relaxed);
                    outbox.room_for(frame.len()).await;
                    parked.store(false, Ordering::Relaxed);
                    touch();
                    match outbox.push(frame) {
                        Pushed::Queued => {}
                        Pushed::Closed | Pushed::TooSlow => return End::ClientClosed,
                    }
                }
                Some(Ok(Message::Close(frame))) => {
                    return match frame {
                        Some(f) => End::Holder(f.code.into(), f.reason.to_string()),
                        None => End::HolderLost,
                    };
                }
                // Ping and pong are answered by the socket layer; a text frame is not protocol 2.
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return End::HolderLost,
            }
        }
    };
    let up = async {
        loop {
            let next = stream.next().await;
            // (A test's bug: the flag is taken, so that it panics once.)
            if matches!(next, Some(Ok(_)))
                && state.room_hooks.panic_in_relay.load(Ordering::Relaxed)
                && state
                    .room_hooks
                    .panic_in_relay
                    .swap(false, Ordering::SeqCst)
            {
                panic!("the relay failed (a test)");
            }
            let message = match next {
                Some(Ok(ClientMessage::Binary(frame))) => Message::Binary(frame),
                Some(Ok(ClientMessage::Text(text))) => {
                    Message::Text(Utf8Bytes::from(text.as_str()))
                }
                Some(Ok(ClientMessage::Ping(_) | ClientMessage::Pong(_))) => continue,
                Some(Ok(ClientMessage::Close(frame))) => {
                    return End::Client(Some(frame.map(|f| (f.code, f.reason.to_string()))));
                }
                // (An I/O error and a bad or oversize frame both arrive as axum's opaque error, of
                // another tungstenite version than ours: not told apart, so both are 1002.)
                Some(Err(_)) => return End::ClientBad,
                None => return End::Client(None),
            };
            if !send_locked(&sink, message, write_wait).await {
                return End::HolderStuck;
            }
        }
    };
    let watch = async {
        let mut pinged = Instant::now();
        loop {
            tokio::time::sleep(RELAY_CLOSED_CHECK).await;
            if state.hub.is_closing() {
                if state.hub.is_draining() {
                    // (Handed over: the client reconnects, to wherever the document is held.)
                    outbox.close(close::MOVED, crate::hub::DRAIN_REASON);
                } else {
                    outbox.close(close::GOING_AWAY, "the server is shutting down");
                }
            }
            if outbox.is_closed() {
                return End::Here;
            }
            // A holder that left the live set (its row lapsed: it crashed, or was cut off) will
            // not answer; waiting out the silence would only delay the client's takeover.
            if state.online_board.has_left(node_id) {
                return End::HolderLost;
            }
            // A holder that stopped answering (the client's own node answers the client's pings,
            // so only this notices it).
            if parked.load(Ordering::Relaxed) {
                continue;
            }
            let welcomed = welcomed.load(Ordering::Relaxed);
            let silent = Duration::from_millis(
                millis(started).saturating_sub(last_read.load(Ordering::Relaxed)),
            );
            let limit = if welcomed {
                RELAY_SILENT_AFTER
            } else {
                RELAY_WELCOME_WAIT
            };
            if silent > limit {
                return End::HolderLost;
            }
            if welcomed && silent >= RELAY_PING_EVERY && pinged.elapsed() >= RELAY_PING_EVERY {
                pinged = Instant::now();
                send_locked(
                    &sink,
                    Message::Ping(Bytes::new()),
                    write_wait.min(CLOSE_WAIT),
                )
                .await;
            }
        }
    };
    let end = tokio::select! {
        end = down => end,
        end = up => end,
        end = watch => end,
    };

    // What the holder is told: a close like the one that ended this.
    let closing = |code: u16, reason: &str| {
        Some(Message::Close(Some(CloseFrame {
            code: CloseCode::from(code),
            reason: cut(reason, MAX_REASON).into(),
        })))
    };
    let to_holder = match &end {
        End::Holder(..) => Some(Message::Close(None)),
        End::HolderLost | End::HolderStuck => None,
        End::ClientBad => closing(close::PROTOCOL_ERROR, "unreadable frame"),
        End::ClientClosed | End::Here => {
            closing(outbox.close_code().unwrap_or(close::NORMAL), CLOSED_HERE)
        }
        // (A close this node made reaches the client's answer here as well: keep its code.)
        End::Client(Some(Some((code, reason)))) => {
            closing(outbox.close_code().unwrap_or(*code), reason)
        }
        End::Client(Some(None)) => Some(Message::Close(None)),
        End::Client(None) => closing(close::GOING_AWAY, "the client went away"),
    };
    match &end {
        End::Holder(code, reason) => {
            if *code == close::TOO_SLOW {
                outbox.close_now(*code, reason);
            } else {
                outbox.close(*code, reason);
            }
        }
        End::ClientBad => outbox.close(close::PROTOCOL_ERROR, "unreadable frame"),
        End::HolderLost | End::HolderStuck => {
            if welcomed.load(Ordering::Relaxed) {
                outbox.close(close::MOVED, HELD_ELSEWHERE);
            } else {
                moved(&outbox);
            }
        }
        End::Client(_) => {
            client_done = true;
            outbox.close(close::NORMAL, "");
        }
        End::ClientClosed | End::Here => {}
    }
    if let Some(message) = to_holder {
        // (For a close from the holder: answer it.)
        let answering = matches!(end, End::Holder(..));
        let mut sink = sink.lock().await;
        if answering {
            let _ = tokio::time::timeout(CLOSE_WAIT, sink.close()).await;
        } else {
            let _ = tokio::time::timeout(write_wait.min(CLOSE_WAIT), sink.send(message)).await;
        }
        drop(sink);
        // Let the holder answer, so that it sees a close and not a reset.
        let _ = tokio::time::timeout(CLOSE_WAIT, async {
            while let Some(Ok(message)) = holder.next().await {
                if matches!(message, Message::Close(_)) {
                    break;
                }
            }
        })
        .await;
    }
    if !client_done {
        drain(stream).await;
    }
}

/// Opens the WebSocket to the holder and sends the hello.
async fn connect(
    state: &AppState,
    url: url::Url,
    client: &str,
    write_wait: Duration,
    hello: Bytes,
) -> anyhow::Result<Upstream> {
    let mut request = url.as_str().into_client_request()?;
    let headers = request.headers_mut();
    headers.insert(CLUSTER_HEADER, state.settings.cluster_secret.parse()?);
    headers.insert(CLIENT_ADDRESS_HEADER, client.parse()?);
    let mut config = WebSocketConfig::default();
    // (As a client's socket here: not the 128 KiB the layer fills and allocates by default.)
    config.read_buffer_size = READ_BUFFER;
    config.write_buffer_size = READ_BUFFER;
    config.max_write_buffer_size = (2 * frame_limit(&state.settings)).max(2 * READ_BUFFER);
    config.max_message_size = None;
    config.max_frame_size = None;
    // (Named: the short way builds its TLS settings with the process's default crypto provider,
    // which this program does not install.)
    // (Only for `wss`, and built once: it reads the machine's trust store.)
    let connector = if url.scheme() == "wss" {
        Some(Connector::Rustls(crate::tls::client_config()?))
    } else {
        None
    };
    let (mut upstream, _) =
        tokio_tungstenite::connect_async_tls_with_config(request, Some(config), true, connector)
            .await?;
    if !send(&mut upstream, Message::Binary(hello), write_wait).await {
        anyhow::bail!("the hello could not be sent");
    }
    Ok(upstream)
}

/// Sends a message to the holder, within `wait`. False if it could not be.
async fn send<S>(sink: &mut S, message: Message, wait: Duration) -> bool
where
    S: futures_util::Sink<Message> + Unpin,
{
    matches!(
        tokio::time::timeout(wait, sink.send(message)).await,
        Ok(Ok(()))
    )
}

/// Locks the sink and sends one message to the holder, within `wait`.
async fn send_locked<S>(sink: &tokio::sync::Mutex<S>, message: Message, wait: Duration) -> bool
where
    S: futures_util::Sink<Message> + Unpin,
{
    let Ok(mut sink) = tokio::time::timeout(wait, sink.lock()).await else {
        return false;
    };
    send(&mut *sink, message, wait).await
}

fn millis(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// The longest close reason that fits a close frame (125 bytes less the two of the code).
const MAX_REASON: usize = 123;

/// `text` cut to at most `max` bytes, on a character boundary.
fn cut(text: &str, max: usize) -> String {
    let mut end = max.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}
