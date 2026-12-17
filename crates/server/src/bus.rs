//! The bus: how a node tells the other nodes of its cluster what they must do on their side
//! (close connections, forget cached sessions, tell a room's clients something).
//!
//! The effects are those of [`crate::hub::Hub`] and [`crate::sessions::Sessions`], which are
//! memory of one process; [`crate::cluster::Everywhere`] does an effect on this node and then
//! publishes it here. [`LocalBus`] connects the nodes of one process (tests, and a single server
//! that has no one to tell); a bus between machines is for 3b.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::broadcast;

use crate::store::Id;

/// What [`LocalBus`] holds for a subscriber that is slow.
const CAPACITY: usize = 4_096;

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
        }
    }
}

/// A message and the node that sent it (a node does not apply what it sent: it did it first).
#[derive(Clone, Debug)]
pub struct Envelope {
    pub from: String,
    pub msg: BusMsg,
}

/// Carries [`Envelope`]s from a node to every node that listens, itself included.
#[async_trait]
pub trait Bus: Send + Sync + 'static {
    /// Hands the envelope to every subscriber. Having no subscriber is not an error.
    async fn publish(&self, envelope: Envelope) -> anyhow::Result<()>;

    /// Everything published from now on.
    fn subscribe(&self) -> broadcast::Receiver<Envelope>;
}

/// A bus inside one process.
pub struct LocalBus {
    tx: broadcast::Sender<Envelope>,
}

impl LocalBus {
    /// A bus with no subscriber yet.
    pub fn new() -> Arc<LocalBus> {
        Arc::new(LocalBus {
            tx: broadcast::channel(CAPACITY).0,
        })
    }
}

#[async_trait]
impl Bus for LocalBus {
    async fn publish(&self, envelope: Envelope) -> anyhow::Result<()> {
        // (No receiver: nobody to tell.)
        let _ = self.tx.send(envelope);
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<Envelope> {
        self.tx.subscribe()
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
        let mut one = bus.subscribe();
        let mut two = bus.subscribe();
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
