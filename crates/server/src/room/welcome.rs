//! The welcome a joining connection gets: built and encoded off the room's task, from what the room
//! had at the moment of the join.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use oswx_core::wire::{self, Broken, ChangeEvent, Lock, Peer, ServerMsg};
use oswx_core::{Head, Seq};

use crate::record::decode_ops;
use crate::security::ProjectRole;
use crate::snapshot::SERVER_CLIENT;
use crate::store::{Id, Store};

/// Everything a welcome needs, taken from the room at the moment of the join.
pub(super) struct Welcome {
    pub store: Arc<dyn Store>,
    pub doc: Id,
    /// The durable head at the join: the welcome's seq.
    pub head: Head,
    pub last_seq: Option<Seq>,
    pub catchup_limit: Seq,
    /// The most stored operation bytes the catch-up may carry ([`super::PAGE_BYTES`]).
    pub page_bytes: u64,
    pub project: Id,
    pub role: ProjectRole,
    pub read_only: Option<String>,
    /// The document's format version at the join.
    pub format_version: Option<i64>,
    /// The connection may upgrade the document to its newer format.
    pub upgradable: bool,
    pub you: Peer,
    /// The other connections, in the order they joined (with their last presence and draft).
    pub peers: Vec<Peer>,
    /// Every lock.
    pub locks: Vec<Lock>,
    /// What does not rebuild.
    pub broken: BTreeMap<String, Broken>,
    pub encodes: Arc<AtomicU64>,
}

impl Welcome {
    /// The encoded welcome: the change events since `last_seq` when the client gave one within the
    /// catch-up window (`0 <= last_seq <= head`, at most `catchup_limit` behind), otherwise the
    /// document. If the journal cannot give the events, the document is sent instead.
    pub async fn build(self) -> anyhow::Result<Bytes> {
        let head_seq = self.head.seq;
        let changes = match self.last_seq {
            Some(last) if last <= head_seq && head_seq - last <= self.catchup_limit => {
                let events = change_events(
                    self.store.as_ref(),
                    &self.doc,
                    last,
                    head_seq,
                    self.page_bytes,
                );
                match events.await {
                    Ok(events) => events,
                    Err(e) => {
                        tracing::warn!(
                            "catching a client of document {} up failed; it gets the document: \
                             {e:#}",
                            self.doc
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        let content = changes.is_none().then_some(self.head.doc);
        let msg = ServerMsg::Welcome {
            seq: head_seq,
            project_id: self.project,
            role: self.role.as_str().to_owned(),
            read_only: self.read_only.is_some(),
            read_only_reason: self.read_only,
            format_version: self.format_version,
            upgradable: self.upgradable,
            you: self.you,
            peers: self.peers,
            locks: self.locks,
            broken: self.broken,
            content,
            changes,
        };
        self.encodes.fetch_add(1, Ordering::Relaxed);
        Ok(tokio::task::spawn_blocking(move || wire::encode_server(&msg)).await?)
    }
}

/// The change events `after < seq <= upto`, read from the journal: the same events the live
/// broadcast carried. `None` when their stored operations come to more than `budget` bytes (the
/// sizes are read first, without the operations): the client gets the document instead.
async fn change_events(
    store: &dyn Store,
    doc: &str,
    after: Seq,
    upto: Seq,
    budget: u64,
) -> anyhow::Result<Option<Vec<ChangeEvent>>> {
    let (after_i, upto_i) = (i64::try_from(after)?, i64::try_from(upto)?);
    let sizes = store
        .change_sizes(doc, upto_i + 1, after_i, upto_i - after_i)
        .await?;
    let total = sizes.iter().fold(0u64, |t, s| {
        t.saturating_add(u64::try_from(s.size).unwrap_or(u64::MAX))
    });
    if total > budget {
        return Ok(None);
    }
    let rows = store
        .change_events_between(doc, after_i, upto_i, upto_i - after_i)
        .await?;
    anyhow::ensure!(
        rows.len() as Seq == upto - after,
        "the journal of document {doc} is missing changes between {after} and {upto}"
    );
    tokio::task::spawn_blocking(move || {
        rows.into_iter()
            .map(|row| {
                Ok(ChangeEvent {
                    seq: Seq::try_from(row.seq)?,
                    client_id: Arc::from(row.client_id.as_deref().unwrap_or(SERVER_CLIENT)),
                    author: row.author_id,
                    author_name: row.author_name.unwrap_or_default(),
                    change_id: Arc::from(row.change_id.as_deref().unwrap_or("")),
                    ops: decode_ops(&row.ops)?,
                    command: Arc::from(row.command.as_str()),
                    undo_of: row.undo_of.as_deref().map(Arc::from),
                    reverts: row.reverts.map(Seq::try_from).transpose()?,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()
            .map(Some)
    })
    .await?
}
