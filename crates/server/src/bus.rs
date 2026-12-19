//! The bus: how a node tells the other nodes of its cluster what they must do on their side
//! (close connections, forget cached sessions, tell a room's clients something).
//!
//! The effects are those of [`crate::hub::Hub`] and [`crate::sessions::Sessions`], which are
//! memory of one process; [`crate::everywhere::Everywhere`] does an effect on this node and then
//! publishes it here. [`LocalBus`] connects the nodes of one process (tests, and a single server
//! that has no one to tell); [`crate::pgbus::PgBus`] carries them between machines over
//! PostgreSQL's `LISTEN`/`NOTIFY`.
//!
//! Messages come in two classes. Only [`BusMsg::Online`] is soft (a list that the next refresh
//! replaces anyway); every other message is must-arrive. Each class has its own channel in a
//! [`Subscription`], so a flood of soft messages never pushes out a revocation.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use std::time::Duration;

use tokio::sync::{broadcast, watch};

use crate::store::Id;

/// What a bus holds, per subscriber, of the must-arrive messages while the subscriber is slow.
pub const MUST_CAPACITY: usize = 4_096;
/// What a bus holds, per subscriber, of the soft messages while the subscriber is slow.
pub const SOFT_CAPACITY: usize = 1_024;
/// The longest the topic of an extension message is, in bytes (`[a-z0-9_.-]`, at least one).
pub const EXT_TOPIC_MAX: usize = 64;
/// The longest the payload of an extension message is, in bytes of its JSON text.
pub const EXT_PAYLOAD_MAX: usize = 4_096;

/// Why an extension message was not sent. The text names what is wrong, never the content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BusRefused {
    #[error("the topic must be 1 to {EXT_TOPIC_MAX} bytes of a-z, 0-9, `_`, `.` and `-`")]
    Topic,
    #[error("the payload must be at most {EXT_PAYLOAD_MAX} bytes of JSON text")]
    PayloadSize,
    #[error("the payload must not hold the zero character in a string or a key")]
    PayloadZero,
}

/// Whether an extension message is within the bounds of the bus (the sender checks it before it
/// does anything, and a receiver checks what came over the wire).
pub fn check_ext(topic: &str, payload: &serde_json::Value) -> Result<(), BusRefused> {
    if topic.is_empty()
        || topic.len() > EXT_TOPIC_MAX
        || !topic
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-'))
    {
        return Err(BusRefused::Topic);
    }
    if payload.to_string().len() > EXT_PAYLOAD_MAX {
        return Err(BusRefused::PayloadSize);
    }
    if has_zero(payload) {
        return Err(BusRefused::PayloadZero);
    }
    Ok(())
}

fn has_zero(v: &serde_json::Value) -> bool {
    use serde_json::Value;
    match v {
        Value::String(s) => s.contains('\0'),
        Value::Array(a) => a.iter().any(has_zero),
        Value::Object(o) => o.iter().any(|(k, v)| k.contains('\0') || has_zero(v)),
        _ => false,
    }
}

/// An effect for the other nodes to apply.
#[derive(Clone)]
pub enum BusMsg {
    /// Close every connection of an account.
    DropAccount { user: Id, code: u16, reason: String },
    /// Close every connection made with a session.
    DropSession {
        token_hash: String,
        code: u16,
        reason: String,
    },
    /// Read a user's role in an organisation again, for every connection they have.
    DropUser { user: Id, org: Id },
    /// Close every connection to a document and unload its room.
    CloseDocument { doc: Id, reason: String },
    /// Send an encoded server message to everyone who has a document open.
    Notify { doc: Id, frame: Bytes },
    /// Forget a cached session.
    ForgetToken { token_hash: String },
    /// Forget every cached session of an account.
    ForgetUser { user: Id },
    /// Who is online in a document the sender holds (at most [`crate::room::MAX_ONLINE`] people,
    /// names cut to [`crate::online::ONLINE_NAME_MAX`] characters) and how many people in all. An
    /// empty list takes the document off the receivers' boards.
    Online {
        doc: Id,
        people: Vec<crate::hub::Online>,
        count: u32,
    },
    /// A message for the extension on every other node ([`crate::ext::Extensions::on_bus`]).
    /// Bounded by [`check_ext`].
    Ext {
        topic: String,
        payload: serde_json::Value,
    },
}

impl BusMsg {
    /// Whether the message is soft: losing it does no harm (only [`BusMsg::Online`]). Every other
    /// message must arrive.
    pub fn is_soft(&self) -> bool {
        matches!(self, Self::Online { .. })
    }
}

// (By hand: a token hash is a secret, and a frame is document content; neither is printed.)
impl fmt::Debug for BusMsg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DropAccount { user, code, reason } => f
                .debug_struct("DropAccount")
                .field("user", user)
                .field("code", code)
                .field("reason", reason)
                .finish(),
            Self::DropSession { code, reason, .. } => f
                .debug_struct("DropSession")
                .field("token_hash", &"<redacted>")
                .field("code", code)
                .field("reason", reason)
                .finish(),
            Self::DropUser { user, org } => f
                .debug_struct("DropUser")
                .field("user", user)
                .field("org", org)
                .finish(),
            Self::CloseDocument { doc, reason } => f
                .debug_struct("CloseDocument")
                .field("doc", doc)
                .field("reason", reason)
                .finish(),
            Self::Notify { doc, frame } => f
                .debug_struct("Notify")
                .field("doc", doc)
                .field("frame_len", &frame.len())
                .finish(),
            Self::ForgetToken { .. } => f
                .debug_struct("ForgetToken")
                .field("token_hash", &"<redacted>")
                .finish(),
            Self::ForgetUser { user } => f.debug_struct("ForgetUser").field("user", user).finish(),
            // (Names are people's: only how many.)
            Self::Online { doc, count, .. } => f
                .debug_struct("Online")
                .field("doc", doc)
                .field("count", count)
                .finish(),
            // (The payload is the extension's: only how long.)
            Self::Ext { topic, payload } => f
                .debug_struct("Ext")
                .field("topic", topic)
                .field("payload_len", &payload.to_string().len())
                .finish(),
        }
    }
}

/// A message and the node that sent it (a node does not apply what it sent: it did it first).
#[derive(Clone, Debug)]
pub struct Envelope {
    pub from: String,
    pub msg: BusMsg,
}

/// What a subscriber reads: the two classes of message, and a count of the times the bus may have
/// lost messages.
pub struct Subscription {
    /// The must-arrive messages. `Lagged` here means some were lost.
    pub must: broadcast::Receiver<Envelope>,
    /// The soft messages ([`BusMsg::is_soft`]).
    pub soft: broadcast::Receiver<Envelope>,
    /// Counts the times the bus may have lost messages (a bus between machines that lost its
    /// connection and made it again); it changes after the bus listens once more.
    pub gaps: watch::Receiver<u64>,
}

/// Carries [`Envelope`]s from a node to every node that listens, itself included.
#[async_trait]
pub trait Bus: Send + Sync + 'static {
    /// Hands the envelope to every subscriber. Having no subscriber is not an error.
    async fn publish(&self, envelope: Envelope) -> anyhow::Result<()>;

    /// Everything published from now on.
    fn subscribe(&self) -> Subscription;

    /// Waits until what was published has left this node, or `wait` has passed. A bus that hands
    /// messages over at once has nothing to wait for.
    async fn flush(&self, _wait: Duration) {}

    /// Ends the bus's own tasks at once (a test that kills a node). A [`LocalBus`] has none, so
    /// for it this does nothing.
    #[doc(hidden)]
    fn stop(&self) {}
}

/// A bus inside one process.
pub struct LocalBus {
    must: broadcast::Sender<Envelope>,
    soft: broadcast::Sender<Envelope>,
    gaps: watch::Sender<u64>,
}

impl LocalBus {
    /// A bus with no subscriber yet.
    pub fn new() -> Arc<LocalBus> {
        Self::with_capacity(MUST_CAPACITY, SOFT_CAPACITY)
    }

    /// A bus holding `must` and `soft` messages per slow subscriber (a test of a flood).
    pub fn with_capacity(must: usize, soft: usize) -> Arc<LocalBus> {
        Arc::new(LocalBus {
            must: broadcast::channel(must).0,
            soft: broadcast::channel(soft).0,
            gaps: watch::channel(0).0,
        })
    }

    /// Says to the subscribers that messages may have been lost, as a bus between machines does
    /// when it reconnects (a test of the recovery).
    #[doc(hidden)]
    pub fn report_gap(&self) {
        self.gaps.send_modify(|n| *n += 1);
    }
}

#[async_trait]
impl Bus for LocalBus {
    async fn publish(&self, envelope: Envelope) -> anyhow::Result<()> {
        // (No receiver: nobody to tell.)
        let _ = if envelope.msg.is_soft() {
            self.soft.send(envelope)
        } else {
            self.must.send(envelope)
        };
        Ok(())
    }

    fn subscribe(&self) -> Subscription {
        Subscription {
            must: self.must.subscribe(),
            soft: self.soft.subscribe(),
            gaps: self.gaps.subscribe(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_local_bus_delivers_to_every_subscriber() {
        let bus = LocalBus::new();
        // (Nobody listens yet: not an error.)
        bus.publish(Envelope {
            from: "n0".into(),
            msg: BusMsg::ForgetUser { user: "u0".into() },
        })
        .await
        .unwrap();
        let mut one = bus.subscribe().must;
        let mut two = bus.subscribe().must;
        bus.publish(Envelope {
            from: "n1".into(),
            msg: BusMsg::ForgetUser { user: "u1".into() },
        })
        .await
        .unwrap();
        for rx in [&mut one, &mut two] {
            let got = rx.recv().await.unwrap();
            assert_eq!(got.from, "n1");
            assert!(matches!(got.msg, BusMsg::ForgetUser { ref user } if user == "u1"));
        }
    }

    #[tokio::test]
    async fn a_flood_of_soft_messages_does_not_push_out_a_must() {
        let bus = LocalBus::with_capacity(4, 4);
        let mut sub = bus.subscribe();
        for n in 0..100 {
            bus.publish(Envelope {
                from: "n".into(),
                msg: BusMsg::Online {
                    doc: format!("d{n}"),
                    people: Vec::new(),
                    count: 0,
                },
            })
            .await
            .unwrap();
        }
        bus.publish(Envelope {
            from: "n".into(),
            msg: BusMsg::DropAccount {
                user: "u".into(),
                code: 4401,
                reason: "gone".into(),
            },
        })
        .await
        .unwrap();
        assert!(matches!(
            sub.soft.recv().await,
            Err(broadcast::error::RecvError::Lagged(_))
        ));
        let got = sub.must.recv().await.unwrap();
        assert!(matches!(got.msg, BusMsg::DropAccount { .. }));
    }

    #[tokio::test]
    async fn a_reported_gap_reaches_the_subscribers() {
        let bus = LocalBus::new();
        let mut sub = bus.subscribe();
        assert_eq!(*sub.gaps.borrow_and_update(), 0);
        bus.report_gap();
        sub.gaps.changed().await.unwrap();
        assert_eq!(*sub.gaps.borrow_and_update(), 1);
    }

    #[test]
    fn an_ext_message_is_checked_and_must_arrive() {
        use serde_json::json;
        assert!(check_ext("licence", &json!({"v": 1})).is_ok());
        assert_eq!(check_ext("Licence", &json!(1)), Err(BusRefused::Topic));
        assert_eq!(check_ext("", &json!(1)), Err(BusRefused::Topic));
        assert_eq!(
            check_ext(&"a".repeat(65), &json!(1)),
            Err(BusRefused::Topic)
        );
        assert_eq!(
            check_ext("a", &json!("x".repeat(4_095))),
            Err(BusRefused::PayloadSize)
        );
        assert!(check_ext("a", &json!("x".repeat(4_094))).is_ok());
        assert_eq!(
            check_ext("a", &json!({"k": ["a\0"]})),
            Err(BusRefused::PayloadZero)
        );
        let msg = BusMsg::Ext {
            topic: "licence".into(),
            payload: json!({"s": "SECRETPAYLOAD"}),
        };
        assert!(!msg.is_soft());
        let printed = format!("{msg:?}");
        assert!(printed.contains("licence") && !printed.contains("SECRETPAYLOAD"));
    }

    #[test]
    fn only_online_is_soft() {
        let online = BusMsg::Online {
            doc: "d".into(),
            people: Vec::new(),
            count: 0,
        };
        assert!(online.is_soft());
        assert!(!BusMsg::ForgetUser { user: "u".into() }.is_soft());
        assert!(
            !BusMsg::Notify {
                doc: "d".into(),
                frame: Bytes::from_static(b"x")
            }
            .is_soft()
        );
    }

    #[test]
    fn bus_messages_never_print_token_hashes() {
        let session = format!(
            "{:?}",
            BusMsg::DropSession {
                token_hash: "5ecre7".into(),
                code: 4401,
                reason: "sign in again".into(),
            }
        );
        let forget = format!(
            "{:?}",
            BusMsg::ForgetToken {
                token_hash: "5ecre7".into()
            }
        );
        let envelope = format!(
            "{:?}",
            Envelope {
                from: "n".into(),
                msg: BusMsg::ForgetToken {
                    token_hash: "5ecre7".into()
                },
            }
        );
        for printed in [session, forget, envelope] {
            assert!(!printed.contains("5ecre7"), "{printed}");
            assert!(printed.contains("<redacted>"), "{printed}");
        }
    }

    #[test]
    fn online_messages_never_print_names() {
        let printed = format!(
            "{:?}",
            BusMsg::Online {
                doc: "d".into(),
                people: vec![crate::hub::Online {
                    name: "Ada Lovelace".into(),
                    colour: "#abcdef".into(),
                }],
                count: 1,
            }
        );
        assert!(!printed.contains("Ada"), "{printed}");
        assert!(printed.contains("count"), "{printed}");
    }

    #[test]
    fn a_notify_prints_its_length_and_not_its_frame() {
        let printed = format!(
            "{:?}",
            BusMsg::Notify {
                doc: "d".into(),
                frame: Bytes::from_static(b"document-content"),
            }
        );
        assert!(!printed.contains("document-content"), "{printed}");
        assert!(printed.contains("16"), "{printed}");
    }
}
