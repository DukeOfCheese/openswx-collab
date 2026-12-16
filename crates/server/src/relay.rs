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
//! A holder that vanishes while both sides are silent is noticed when a write fails or the TCP
//! connection is reset, not before (crash takeover is a later part of the cluster work).

use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message as ClientMessage, WebSocket};
use bytes::Bytes;
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

use crate::client_addr::{CLIENT_ADDRESS_HEADER, CLUSTER_HEADER};
use crate::room::close;
use crate::room::conn::{Outbox, Pushed};
use crate::state::AppState;
use crate::ws::{HELD_ELSEWHERE, drain, frame_limit, send_refusal};

/// How long the connection to the holder (TCP, and the upgrade) may take.
pub const RELAY_CONNECT_WAIT: Duration = Duration::from_secs(5);
/// How often the relay looks whether this node closed the client's connection.
pub const RELAY_CLOSED_CHECK: Duration = Duration::from_secs(1);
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
    /// This node closed the client (its access ended, a stop).
    Here,
}

/// Relays a client's WebSocket to the node that holds `doc` at `address`, until either side ends.
/// `hello` is the client's first frame, as it came; `client` is the client's address.
pub async fn relay(
    state: &AppState,
    address: &str,
    doc: &str,
    hello: Bytes,
    client: &str,
    outbox: Arc<Outbox>,
    mut stream: SplitStream<WebSocket>,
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
    let Ok(Ok(upstream)) = connected else {
        tracing::warn!("a relay to the node holding a document failed to start");
        moved(&outbox);
        return drain(stream).await;
    };
    let (mut sink, mut holder) = upstream.split();

    let mut welcomed = false;
    let mut client_done = false;
    let down = async {
        loop {
            match holder.next().await {
                Some(Ok(Message::Binary(frame))) => {
                    if !welcomed {
                        welcomed = true;
                        outbox.release(frame);
                        continue;
                    }
                    outbox.room_for(frame.len()).await;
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
            let message = match stream.next().await {
                Some(Ok(ClientMessage::Binary(frame))) => Message::Binary(frame),
                Some(Ok(ClientMessage::Text(text))) => {
                    Message::Text(Utf8Bytes::from(text.as_str()))
                }
                Some(Ok(ClientMessage::Ping(_) | ClientMessage::Pong(_))) => continue,
                Some(Ok(ClientMessage::Close(frame))) => {
                    return End::Client(Some(frame.map(|f| (f.code, f.reason.to_string()))));
                }
                Some(Err(_)) | None => return End::Client(None),
            };
            if !send(&mut sink, message, write_wait).await {
                return End::HolderStuck;
            }
        }
    };
    let watch = async {
        loop {
            tokio::time::sleep(RELAY_CLOSED_CHECK).await;
            if state.hub.is_closing() {
                outbox.close(close::GOING_AWAY, "the server is shutting down");
            }
            if outbox.is_closed() {
                return End::Here;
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
            reason: reason.chars().take(100).collect::<String>().into(),
        })))
    };
    let to_holder = match &end {
        End::Holder(..) | End::HolderLost | End::HolderStuck => None,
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
        End::HolderLost | End::HolderStuck => {
            if welcomed {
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
        let _ = tokio::time::timeout(write_wait.min(CLOSE_WAIT), sink.send(message)).await;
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
    config.max_write_buffer_size = 2 * frame_limit(&state.settings);
    config.max_message_size = None;
    config.max_frame_size = None;
    let (mut upstream, _) =
        tokio_tungstenite::connect_async_with_config(request, Some(config), true).await?;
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
