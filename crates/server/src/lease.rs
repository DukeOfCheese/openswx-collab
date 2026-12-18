//! Room leases: which node holds a document's room, under which epoch.
//!
//! A room takes the lease with [`acquire`] before it loads the document, and puts the epoch it got
//! in every [`crate::record::Record`]. The journal writer compares that epoch with the lease row
//! inside its transaction, so a room whose lease has moved on can no longer write.
//!
//! Every acquisition bumps the epoch, even by the node that holds it: a room loaded twice in one
//! process (an unload racing a reload) cannot have two writers sharing an epoch, and the older one
//! is refused from its next write. A lease held by another node that is alive (its row in `nodes`
//! is not `stopped` and was seen within `dead_after`) is not taken: [`acquire`] answers
//! [`HeldElsewhere`]. A holder with no node row, a stopped one or one that stopped beating is
//! dead, and its leases are taken. A room that ends calls [`release`], which frees its lease
//! unless a newer epoch has replaced it.

use anyhow::Context;

/// [`acquire`] was asked for a document that does not exist or is deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("there is no such document (or it is deleted)")]
pub struct NoDocument;

/// [`acquire`] found the document's lease held by another node that is alive.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the document is open on another server")]
pub struct HeldElsewhere {
    pub node_id: String,
    pub address: String,
}

use crate::store::{NodeRow, RoomLease, Store};

/// Whether a lease's holder still counts as alive: it has a row in `nodes`, is not `stopped` and
/// was seen within `dead_after` seconds of `now`. A lease whose holder is not alive may be taken
/// ([`acquire`], and a job's lease in [`crate::jobs::claim`]).
pub(crate) fn holder_is_alive(node: Option<&NodeRow>, now: f64, dead_after: f64) -> bool {
    node.is_some_and(|n| n.state != crate::cluster::STOPPED && n.seen_at >= now - dead_after)
}

/// Takes the room lease of `doc` for `node_id` until `now + dead_after`, in one transaction, and
/// answers the new epoch: 1 for a document that never had a lease (a new document's snapshot was
/// written under epoch 0), the previous epoch plus one otherwise. Fails with [`HeldElsewhere`]
/// when another node that is alive holds it: the lease row is locked before its holder is read,
/// so of two nodes opening a free document at once, one holds it and the other is refused.
///
/// The transaction is the journal's ([`Store::begin_journal`]), with its pool and its short lock
/// timeout (`DATABASE_JOURNAL_LOCK_TIMEOUT`, 2 s on PostgreSQL): while a REST transaction holds the
/// document's row for longer (a deletion marking it, say), the lease is not taken and this fails;
/// the room does not open, and the client is told to try again.
pub async fn acquire(
    store: &dyn Store,
    doc: &str,
    node_id: &str,
    now: f64,
    dead_after: f64,
) -> anyhow::Result<u64> {
    let expires_at = now + dead_after;
    let mut tx = store.begin_journal().await?;
    // The document's row first (the lock order of `crate::store`): nobody takes the lease of a
    // document that is deleted, so no room opens on one that slipped in around its deletion.
    if !tx.lock_live_document(doc).await? {
        return Err(NoDocument.into());
    }
    if let Some(row) = tx.lock_room_lease_row(doc).await?
        && !row.node_id.is_empty()
        && row.node_id != node_id
        && let Some(holder) = tx.node(&row.node_id).await?
        && holder_is_alive(Some(&holder), now, dead_after)
    {
        tx.rollback().await?;
        return Err(HeldElsewhere {
            node_id: holder.node_id,
            address: holder.address,
        }
        .into());
    }
    let epoch = match tx.take_room_lease(doc, node_id, expires_at).await? {
        Some(epoch) => epoch,
        None => {
            let first = RoomLease {
                document_id: doc.to_owned(),
                node_id: node_id.to_owned(),
                epoch: 1,
                expires_at,
            };
            if tx.insert_room_lease(&first).await? {
                1
            } else {
                // Another transaction gave the document its lease row while this one looked (two
                // rooms opening it at once, on PostgreSQL): that row is there now, and is taken
                // like any other, under the next epoch.
                tx.take_room_lease(doc, node_id, expires_at)
                    .await?
                    .context("the document's lease row went while it was being taken")?
            }
        }
    };
    tx.commit().await.context("taking a room lease")?;
    Ok(u64::try_from(epoch)?)
}

/// Frees the lease of `doc` held by `node_id` under `epoch` (a room ending); `true` when it did.
/// A lease that moved on to a newer epoch, or to another node, is left alone.
pub async fn release(
    store: &dyn Store,
    doc: &str,
    node_id: &str,
    epoch: u64,
) -> anyhow::Result<bool> {
    store
        .release_room_lease(doc, node_id, i64::try_from(epoch)?)
        .await
}
