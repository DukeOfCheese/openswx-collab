//! A room's connections: joining, leaving, and the frames the room queues for them (answers in the
//! order of the messages they answer, broadcasts, removal of connections that do not keep up).

use std::collections::{HashSet, VecDeque};

use bytes::Bytes;
use futures_util::FutureExt;
use oswx_core::Seq;
use oswx_core::wire::{MAX_FORMAT_VERSION, Peer, ServerMsg};
use std::panic::AssertUnwindSafe;

use super::change::Ticket;
use super::presence::Bucket;
use super::welcome::Welcome;
use super::{Conn, ConnId, Internal, JoinRequest, Reply, Room, close, conn};
use crate::security::{ProjectRole, colour_for};

impl Room {
    // ------------------------------------------------------------------ sending

    /// Queues a frame for one connection; one that breaks its limits is dropped afterwards.
    pub(super) fn send_to(&mut self, conn: ConnId, frame: Bytes) {
        if let Some(c) = self.conns.get(&conn)
            && c.outbox.push(frame) == conn::Pushed::TooSlow
        {
            self.slow.push(conn);
        }
    }

    /// One frame to every connection but `except`.
    ///
    /// A connection waiting for the seq of one of its changes that the journal refused as a
    /// duplicate may hold answers already settled behind that one (the changes it sent after it,
    /// durable meanwhile): it gets the frame behind them, so that it hears every seq in order.
    pub(super) fn broadcast(&mut self, frame: &Bytes, except: &[ConnId]) {
        let mut recipients = 0;
        for (id, c) in &mut self.conns {
            if except.contains(id) {
                continue;
            }
            recipients += 1;
            if let Some(at) = held_at(&c.replies, &self.looked_up) {
                if c.replies.len() >= super::MAX_REPLIES {
                    c.outbox.close_now(close::TOO_SLOW, "too slow");
                    self.slow.push(*id);
                } else {
                    c.replies.insert(at, Reply::Ready(frame.clone()));
                }
                continue;
            }
            if c.outbox.push(frame.clone()) == conn::Pushed::TooSlow {
                self.slow.push(*id);
            }
        }
        crate::metrics::broadcast(recipients);
    }

    /// An answer to one of the connection's messages: sent at once unless an earlier answer is
    /// still waiting.
    pub(super) fn reply(&mut self, conn: ConnId, frame: Bytes) {
        let Some(c) = self.conns.get_mut(&conn) else {
            return;
        };
        if c.replies.is_empty() {
            self.send_to(conn, frame);
        } else if !self.replies_full(conn)
            && let Some(c) = self.conns.get_mut(&conn)
        {
            c.replies.push_back(Reply::Ready(frame));
        }
    }

    /// Whether the connection's waiting answers are at [`super::MAX_REPLIES`]; if so it is closed as
    /// too slow (a client resending one change over and over while it is being written, say).
    pub(super) fn replies_full(&mut self, conn: ConnId) -> bool {
        let Some(c) = self.conns.get(&conn) else {
            return true;
        };
        if c.replies.len() < super::MAX_REPLIES {
            return false;
        }
        c.outbox.close_now(close::TOO_SLOW, "too slow");
        self.slow.push(conn);
        true
    }

    /// Settles the connection's answer that waits for `ticket`, and sends what is now first in line.
    pub(super) fn resolve(&mut self, conn: ConnId, ticket: Ticket, frame: Bytes) {
        let Some(c) = self.conns.get_mut(&conn) else {
            return;
        };
        if let Some(slot) = c
            .replies
            .iter_mut()
            .find(|r| matches!(r, Reply::Waiting(t) if *t == ticket))
        {
            *slot = Reply::Ready(frame);
        }
        let mut out = Vec::new();
        while let Some(Reply::Ready(_)) = c.replies.front() {
            if let Some(Reply::Ready(f)) = c.replies.pop_front() {
                out.push(f);
            }
        }
        for f in out {
            self.send_to(conn, f);
        }
    }

    /// Removes the connections that broke their limits (each removal is announced, which may break
    /// another's).
    pub(super) fn reap(&mut self) {
        while let Some(conn) = self.slow.pop() {
            if self.conns.contains_key(&conn) {
                crate::metrics::slow_consumer();
                self.remove_conn(conn, None, true);
            }
        }
    }

    // ------------------------------------------------------------------ people

    pub(super) fn join(&mut self, req: JoinRequest) {
        if let Some(c) = &self.closing {
            req.outbox.close(c.code, &c.reason);
            return;
        }
        if req.room != self.id {
            // Its preload was read for another room: it reconnects and reads again.
            req.outbox.close(close::MOVED, "reconnect");
            return;
        }
        if req.outbox.is_closed() {
            // Closed on its way here (its access ended): it never joins.
            return;
        }
        // Dead locks go before anyone's are taken up again (or handed to a replacement).
        self.expire_locks();
        let viewer = req.role == ProjectRole::Viewer;
        let read_only = if viewer {
            Some("you have view access to this project".to_owned())
        } else {
            other_format(self.format_version, req.format_version)
        };
        // An editor whose app speaks a newer format than the document's may move it there (to a
        // format an upgrade can name: at most `MAX_FORMAT_VERSION`).
        let upgradable = !viewer
            && matches!(
                (self.format_version, req.format_version),
                (Some(doc), Some(mine)) if mine > doc && mine <= MAX_FORMAT_VERSION
            );
        // A connection of the same client is replaced (4409); the newcomer inherits nothing of
        // it. What the old connection had not yet handed to the journal is dropped where it comes
        // back (`Room::live_conn`); what it had handed over completes. The client resends what it
        // has no answer for, and each resend is answered once: by the change still being
        // written, from memory if it is durable, or judged afresh under the newcomer's access.
        if let Some(old) = self.by_client.get(&req.client).copied() {
            // Popped first: its leaving is not announced.
            self.remove_conn(
                old,
                Some((close::REPLACED, "connected again from the same client")),
                false,
            );
        }
        let same_user = self.conns.values().find(|c| c.user == req.user);
        let colour = match same_user {
            Some(c) => c.colour.clone(),
            None => {
                let taken: Vec<String> = self.conns.values().map(|c| c.colour.clone()).collect();
                colour_for(&req.user, &taken)
            }
        };
        // Locks this client kept through a disconnect are its again (or released, if it may
        // now only look); a replaced connection's locks simply stay.
        let (back, released) = self.locks_at_join(&req.client, read_only.is_some());
        let conn = Conn {
            client: req.client.clone(),
            user: req.user,
            name: req.name,
            colour,
            read_only,
            format_version: req.format_version,
            viewer,
            upgradable,
            outbox: req.outbox,
            replies: VecDeque::new(),
            parked: VecDeque::new(),
            parked_bytes: 0,
            busy: false,
            heard: req.heard,
            presence: None,
            draft: None,
            presence_news: None,
            draft_news: None,
            draft_frame: None,
            owed: None,
            live_rate: Bucket::default(),
            lock_rate: Bucket::default(),
            joined: self.next_join,
            expires: req.session_expires,
        };
        self.next_expiry = self.next_expiry.min(req.session_expires);
        self.idle_since = None;
        self.next_join += 1;
        let you = conn.peer();
        let mut others: Vec<&Conn> = self.conns.values().collect();
        others.sort_by_key(|c| c.joined);
        let peers: Vec<Peer> = others.into_iter().map(Conn::peer).collect();
        let joined = self.encode(&ServerMsg::PeerJoined(you.clone()));
        self.broadcast_soft(&joined);
        self.announce_join_locks(back, released);
        let welcome = Welcome {
            store: self.state.store.clone(),
            doc: self.doc.clone(),
            head: self.durable.clone(),
            last_seq: req.last_seq,
            catchup_limit: self.state.settings.catchup_limit as Seq,
            page_bytes: self.state.room_hooks.page_bytes,
            project: self.project.clone(),
            role: req.role,
            read_only: conn.read_only.clone(),
            format_version: self.format_version,
            upgradable,
            you,
            peers,
            locks: self.all_locks(),
            broken: self.rebuilds.broken.clone(),
            encodes: self.encodes.clone(),
        };
        // What this client already sent here is answered from memory if it comes again.
        for (change_id, seq) in req.recent_ids {
            self.recent.remember(&req.client, &change_id, seq);
        }
        self.recent.set_complete(&req.client, req.ids_complete);
        self.recent.trim();
        self.by_client.insert(req.client, req.conn);
        self.conns.insert(req.conn, conn);
        self.publish_online();
        let internal = self.internal.clone();
        let conn_id = req.conn;
        tokio::spawn(async move {
            // A panic while building it is reported like any failure: the connection is closed.
            let result = match AssertUnwindSafe(welcome.build()).catch_unwind().await {
                Ok(result) => result,
                Err(_) => Err(anyhow::anyhow!("building the welcome panicked")),
            };
            let _ = internal.send(Internal::Welcome {
                conn: conn_id,
                result,
            });
        });
    }

    pub(super) fn on_welcome(&mut self, conn: ConnId, result: anyhow::Result<Bytes>) {
        let Some(c) = self.conns.get(&conn) else {
            return;
        };
        match result {
            Ok(frame) => c.outbox.release(frame),
            Err(e) => {
                tracing::error!("could not make the welcome of document {}: {e:#}", self.doc);
                self.remove_conn(conn, Some((close::SERVER_ERROR, "try again")), true);
            }
        }
    }

    /// Takes a connection out of the room, closing it (with `close`, or a normal close), and tells
    /// the others it left when `announce`; its locks then wait for it (detached). Only a connection
    /// replaced by a new one of the same client is removed without `announce`: its locks pass to the
    /// new one. A connection the hub closed because its access ended (4401, 4403, 4404) has its
    /// locks released at once instead, whatever removes it (its `Leave` or the hub's `Revoked`,
    /// in either order): a user whose access ended must not go on blocking others.
    pub(super) fn remove_conn(&mut self, conn: ConnId, close: Option<(u16, &str)>, announce: bool) {
        let Some(c) = self.conns.remove(&conn) else {
            return;
        };
        let revoked = c.outbox.close_code().is_some_and(close::ends_access);
        self.behind.remove(&conn);
        self.owing.remove(&conn);
        if self.conns.is_empty() {
            self.idle_since = Some(self.state.clock.now());
        }
        let registered = self.by_client.get(&c.client) == Some(&conn);
        if registered {
            self.by_client.remove(&c.client);
            // Worked out again at its next join (client ids can be made up at will).
            self.recent.set_complete(&c.client, false);
        }
        if announce {
            // (A replaced connection's successor joins at once: no flicker in the online list.)
            self.publish_online();
        }
        // Releases it made that still wait to be announced go now.
        self.flush_lock_news(conn);
        // The refused ids of its client are forgotten when the connection goes (a client that
        // reconnects resends only what it has no answer for).
        self.refused.remove(&c.client);
        let (code, reason) = close.unwrap_or((close::NORMAL, ""));
        c.outbox.close(code, reason);
        if announce {
            let left = self.encode(&ServerMsg::PeerLeft {
                client_id: c.client.clone(),
            });
            self.broadcast_soft(&left);
        }
        if registered && revoked {
            self.locks_at_revoke(&c.client);
        } else if registered && announce {
            self.locks_at_leave(&c.client);
        }
    }
}

/// Why a client whose hello said `mine` may only look at a document of format `theirs` (`None`: it
/// may edit, the formats being the same or the document having none).
pub(super) fn other_format(theirs: Option<i64>, mine: Option<i64>) -> Option<String> {
    let theirs = theirs.filter(|fv| mine != Some(*fv))?;
    Some(match mine {
        // A newer app: it may move the document to its format first (`upgradable`).
        Some(mine) if mine > theirs && mine <= MAX_FORMAT_VERSION => format!(
            "this file uses openswx file format {theirs} and this app uses {mine}; it is moved to \
             format {mine} before this app edits it"
        ),
        _ => {
            let mine = mine.map_or_else(|| "none".to_owned(), |v| v.to_string());
            format!(
                "this file uses openswx file format {theirs} and this app uses {mine}; update \
                 openswx to edit it"
            )
        }
    })
}

/// Where in a connection's waiting answers a broadcast goes, if it waits at all: behind a
/// duplicate's answer whose seq is being looked up (`looked_up`), and ahead of the first answer
/// that waits for a change still being written (whose seq is newer than anything broadcast now).
fn held_at(replies: &VecDeque<Reply>, looked_up: &HashSet<Ticket>) -> Option<usize> {
    if looked_up.is_empty() {
        return None;
    }
    let mut held = false;
    for (i, reply) in replies.iter().enumerate() {
        match reply {
            Reply::Waiting(t) if looked_up.contains(t) => held = true,
            Reply::Waiting(_) => return held.then_some(i),
            Reply::Ready(_) => {}
        }
    }
    held.then_some(replies.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_broadcast_waits_behind_a_looked_up_duplicate_and_ahead_of_a_change_being_written() {
        let frame = Bytes::from_static(b"x");
        let looked_up: HashSet<Ticket> = HashSet::from([1]);
        // Nothing looked up: sent at once.
        let replies = VecDeque::from([Reply::Waiting(2)]);
        assert_eq!(held_at(&replies, &HashSet::new()), None);
        // No duplicate of this connection looked up: sent at once.
        assert_eq!(held_at(&replies, &looked_up), None);
        // Behind the duplicate and what is settled after it, ahead of a later change still being
        // written (whose seq is newer than anything broadcast now).
        let replies = VecDeque::from([
            Reply::Waiting(1),
            Reply::Ready(frame.clone()),
            Reply::Waiting(2),
            Reply::Ready(frame.clone()),
        ]);
        assert_eq!(held_at(&replies, &looked_up), Some(2));
        // A change being written ahead of the duplicate: sent at once (its seq comes later).
        let replies = VecDeque::from([Reply::Waiting(2), Reply::Waiting(1)]);
        assert_eq!(held_at(&replies, &looked_up), None);
        // Only the duplicate and what follows it: at the end.
        let replies = VecDeque::from([Reply::Waiting(1), Reply::Ready(frame)]);
        assert_eq!(held_at(&replies, &looked_up), Some(2));
    }

    #[test]
    fn an_app_past_the_wire_limit_is_not_told_it_may_upgrade() {
        let reason = other_format(Some(2), Some(MAX_FORMAT_VERSION)).unwrap();
        assert!(reason.contains("moved to format"), "{reason}");
        let reason = other_format(Some(2), Some(MAX_FORMAT_VERSION + 1)).unwrap();
        assert!(reason.contains("update openswx"), "{reason}");
    }
}
