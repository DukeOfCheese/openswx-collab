//! Who is online in a document held by another node: each node publishes its rooms' lists on the bus
//! and keeps the others' (bounded, dropped when their node is not alive), so that a document list
//! shows everyone.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::hub::Online;
use crate::room::MAX_ONLINE;
use crate::state::AppState;
use crate::store::Id;

/// How often the publisher looks at its rooms (and at which nodes are alive).
pub const ONLINE_EVERY: Duration = Duration::from_secs(1);

/// How often every open room's list is published again whether or not it changed, so that a node
/// that started later, or missed a message, learns it.
pub const ONLINE_REFRESH: Duration = Duration::from_secs(30);

/// How many characters of a name go on the bus (8 people stay well under a PostgreSQL `NOTIFY`).
pub const ONLINE_NAME_MAX: usize = 64;

/// How many documents of other nodes the board keeps; past it a new document is ignored.
pub const MAX_REMOTE_ONLINE: usize = 100_000;

/// Who is online in the documents the other nodes hold.
#[derive(Debug, Default)]
pub struct OnlineBoard {
    inner: Mutex<Inner>,
    /// Set once the publisher runs (a state's clone shares it).
    started: AtomicBool,
}

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<Id, Entry>,
    live: HashSet<String>,
}

#[derive(Debug)]
struct Entry {
    from: String,
    people: Vec<Online>,
    count: usize,
    at: f64,
}

impl OnlineBoard {
    /// Keeps the list that node `from` published for `doc`, at time `now` (the cluster clock). An
    /// empty list removes what `from` published; a document of another node is left as it is. Past
    /// [`MAX_REMOTE_ONLINE`] documents a new one is ignored. At most [`MAX_ONLINE`] people are kept,
    /// their names cut to [`ONLINE_NAME_MAX`] characters.
    pub fn put(&self, from: &str, doc: &str, people: Vec<Online>, count: usize, now: f64) {
        let mut inner = self.lock();
        if people.is_empty() && count == 0 {
            if inner.entries.get(doc).is_some_and(|e| e.from == from) {
                inner.entries.remove(doc);
            }
            return;
        }
        if !inner.entries.contains_key(doc) && inner.entries.len() >= MAX_REMOTE_ONLINE {
            return;
        }
        let people = people
            .into_iter()
            .take(MAX_ONLINE)
            .map(|p| Online {
                name: cut(&p.name),
                colour: p.colour,
            })
            .collect();
        inner.entries.insert(
            doc.to_owned(),
            Entry {
                from: from.to_owned(),
                people,
                count,
                at: now,
            },
        );
    }

    /// The list of `doc` from another node, if that node is alive ([`OnlineBoard::set_live`]).
    pub fn get(&self, doc: &str) -> Option<(Vec<Online>, usize)> {
        let inner = self.lock();
        let entry = inner.entries.get(doc)?;
        inner
            .live
            .contains(&entry.from)
            .then(|| (entry.people.clone(), entry.count))
    }

    /// Says which nodes are alive, at time `now`: the lists of the others are dropped, and so are
    /// those not published again for twice [`ONLINE_REFRESH`] (their node lost the room's close, or
    /// the message that said it).
    pub fn set_live(&self, nodes: HashSet<String>, now: f64) {
        let stale = 2.0 * ONLINE_REFRESH.as_secs_f64();
        let mut inner = self.lock();
        inner
            .entries
            .retain(|_, e| nodes.contains(&e.from) && now - e.at <= stale);
        inner.live = nodes;
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A name of at most [`ONLINE_NAME_MAX`] characters.
fn cut(name: &str) -> String {
    name.chars().take(ONLINE_NAME_MAX).collect()
}

/// Who is online in `doc`: from this node's room when it is open here, else from the board (the
/// node that holds it publishes it), else nobody.
pub async fn online(state: &AppState, doc: &Id) -> (Vec<Online>, usize) {
    if let Some(room) = state.hub.loaded(doc) {
        return room.online();
    }
    state.online_board.get(doc).unwrap_or_default()
}

/// Starts the task that publishes the lists of this node's rooms on the bus, and keeps the board's
/// idea of which nodes are alive. At most once per state; nothing without a cluster secret (one
/// server has no one to tell). It stops when the hub closes.
///
/// Every [`ONLINE_EVERY`] it publishes each open room whose list differs from what it published
/// last, and an empty list for each document it published and no longer has open (or empty). Every
/// [`ONLINE_REFRESH`] it publishes every non-empty list again, so that a node that started later, or
/// that missed a message, learns them.
pub fn start_publisher(state: &AppState) {
    if state.settings.cluster_secret.is_empty() {
        return;
    }
    if state.online_board.started.swap(true, Ordering::SeqCst) {
        return;
    }
    let state = state.clone();
    tokio::spawn(async move {
        let timing = state.cluster.timing().clone();
        let mut published: HashMap<Id, (Vec<Online>, usize)> = HashMap::new();
        let mut refreshed = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(ONLINE_EVERY).await;
            if state.hub.is_closing() {
                return;
            }
            let now = timing.clock.now();
            match state.store.live_nodes(now - timing.dead_after).await {
                Ok(rows) => state
                    .online_board
                    .set_live(rows.into_iter().map(|n| n.node_id).collect(), now),
                Err(e) => tracing::warn!("the live nodes could not be read: {e:#}"),
            }
            let refresh = refreshed.elapsed() >= ONLINE_REFRESH;
            if refresh {
                refreshed = tokio::time::Instant::now();
            }
            let mut open = HashSet::new();
            for (doc, room) in state.hub.open_rooms() {
                let (people, count) = room.online();
                open.insert(doc.clone());
                let people: Vec<Online> = people
                    .into_iter()
                    .map(|p| Online {
                        name: cut(&p.name),
                        colour: p.colour,
                    })
                    .collect();
                if count == 0 {
                    // (Nobody: what was published is taken back below.)
                    open.remove(&doc);
                    continue;
                }
                let current = (people, count);
                if refresh || published.get(&doc) != Some(&current) {
                    let n = u32::try_from(count).unwrap_or(u32::MAX);
                    state.everywhere().online(&doc, current.0.clone(), n).await;
                    published.insert(doc, current);
                }
            }
            let gone: Vec<Id> = published
                .keys()
                .filter(|doc| !open.contains(*doc))
                .cloned()
                .collect();
            for doc in gone {
                state.everywhere().online(&doc, Vec::new(), 0).await;
                published.remove(&doc);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ada() -> Online {
        Online {
            name: "Ada".into(),
            colour: "#aabbcc".into(),
        }
    }

    fn live(nodes: &[&str]) -> HashSet<String> {
        nodes.iter().map(|n| (*n).to_owned()).collect()
    }

    #[test]
    fn the_board_keeps_live_nodes_lists() {
        let board = OnlineBoard::default();
        board.put("n1", "d", vec![ada()], 1, 100.0);
        assert_eq!(board.get("d"), None, "n1 is not known to be alive");
        board.set_live(live(&["n1"]), 100.0);
        assert_eq!(board.get("d"), Some((vec![ada()], 1)));

        // An empty list from another node leaves n1's entry.
        board.put("n2", "d", vec![], 0, 101.0);
        assert_eq!(board.get("d"), Some((vec![ada()], 1)));
        // n1's own empty list removes it.
        board.put("n1", "d", vec![], 0, 101.0);
        assert_eq!(board.get("d"), None);

        // A node that is not alive any more takes its lists with it.
        board.put("n1", "d", vec![ada()], 1, 102.0);
        board.put("n1", "e", vec![ada()], 1, 102.0);
        assert!(board.get("e").is_some());
        board.set_live(live(&[]), 102.0);
        board.set_live(live(&["n1"]), 102.0);
        assert_eq!((board.get("d"), board.get("e")), (None, None));
    }

    #[test]
    fn a_list_not_refreshed_for_two_refreshes_is_dropped() {
        let board = OnlineBoard::default();
        let every = ONLINE_REFRESH.as_secs_f64();
        board.put("n1", "d", vec![ada()], 1, 100.0);
        board.put("n1", "e", vec![ada()], 1, 100.0);
        board.set_live(live(&["n1"]), 100.0 + 2.0 * every - 1.0);
        assert!(board.get("d").is_some());
        // "e" is refreshed, "d" is not.
        board.put("n1", "e", vec![ada()], 1, 100.0 + 2.0 * every - 1.0);
        board.set_live(live(&["n1"]), 100.0 + 2.0 * every + 1.0);
        assert_eq!(board.get("d"), None);
        assert!(board.get("e").is_some());
    }

    #[test]
    fn a_full_board_ignores_new_documents() {
        let board = OnlineBoard::default();
        board.set_live(live(&["n1"]), 0.0);
        for i in 0..MAX_REMOTE_ONLINE {
            board.put("n1", &format!("d{i}"), vec![ada()], 1, 0.0);
        }
        board.put("n1", "new", vec![ada()], 1, 0.0);
        assert_eq!(board.get("new"), None);
        // A document it has already changes still, and a removal makes room.
        board.put("n1", "d0", vec![ada(), ada()], 2, 0.0);
        assert_eq!(board.get("d0").unwrap().1, 2);
        board.put("n1", "d1", vec![], 0, 0.0);
        board.put("n1", "new", vec![ada()], 1, 0.0);
        assert!(board.get("new").is_some());
    }

    #[test]
    fn a_list_is_bounded_when_it_is_put() {
        let board = OnlineBoard::default();
        board.set_live(live(&["n1"]), 0.0);
        let long = Online {
            name: "é".repeat(500),
            colour: "#aabbcc".into(),
        };
        board.put("n1", "d", vec![long; 20], 20, 0.0);
        let (people, count) = board.get("d").unwrap();
        assert_eq!(count, 20);
        assert_eq!(people.len(), crate::room::MAX_ONLINE);
        assert!(
            people
                .iter()
                .all(|p| p.name.chars().count() == ONLINE_NAME_MAX)
        );
    }
}
