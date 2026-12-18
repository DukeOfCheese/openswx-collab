//! Who is online in a document held by another node: each node publishes its rooms' lists on the bus
//! and keeps the others' (bounded, dropped when their node is not alive), so that a document list
//! shows everyone.
//!
//! The bus carries soft traffic (these lists) beside traffic that must arrive (revocations,
//! closes): a subscriber that falls behind skips messages, whatever they are. So online lists never
//! burst: the publisher sends at most [`ONLINE_PER_TICK`] a tick, changes first, and a refresh
//! sends only the lists last published [`ONLINE_REFRESH`] ago, spread by when they were first sent.

use std::collections::{HashMap, HashSet, VecDeque};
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

/// The most online messages the publisher sends in one tick; the rest wait for the next.
pub const ONLINE_PER_TICK: usize = 256;

/// How long the board keeps the lists of a node that is not in the live set before it drops them
/// (a node that misses one read of the heartbeats keeps its lists).
pub const ONLINE_GRACE: f64 = 10.0;

/// The longest document id or colour the board takes from the bus (bytes).
const FIELD_MAX: usize = 64;

/// What the publisher last told the others of one document.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Sent {
    pub people: Vec<Online>,
    pub count: usize,
    pub at: f64,
}

/// One message for the publisher to send.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Step {
    Put {
        doc: Id,
        people: Vec<Online>,
        count: usize,
    },
    Retract {
        doc: Id,
    },
}

/// What to publish this tick: first the retractions (an empty list for a document no longer in
/// `rooms`, by id: a stale list stays visible until it is taken back), then the new or different
/// lists, then the lists last published [`ONLINE_REFRESH`] ago or more, the oldest first; at most
/// `cap` in all. What is left over is decided again next tick. `rooms` holds
/// the rooms with someone in them.
pub(crate) fn plan(
    published: &HashMap<Id, Sent>,
    rooms: &HashMap<Id, (Vec<Online>, usize)>,
    now: f64,
    cap: usize,
) -> Vec<Step> {
    let refresh = ONLINE_REFRESH.as_secs_f64();
    let mut retractions: Vec<&Id> = published
        .keys()
        .filter(|doc| !rooms.contains_key(*doc))
        .collect();
    // (By id, so that a tick is the same whatever the map's order, and a cut one comes next.)
    retractions.sort();
    let mut changes = Vec::new();
    let mut due = Vec::new();
    for (doc, (people, count)) in rooms {
        match published.get(doc) {
            Some(sent) if sent.people == *people && sent.count == *count => {
                if now - sent.at >= refresh {
                    due.push((sent.at, doc));
                }
            }
            _ => changes.push(doc),
        }
    }
    changes.sort();
    // (The oldest first; ties by id.)
    due.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));
    let put = |doc: &Id| {
        let (people, count) = rooms[doc].clone();
        Step::Put {
            doc: doc.clone(),
            people,
            count,
        }
    };
    retractions
        .into_iter()
        .map(|doc| Step::Retract { doc: doc.clone() })
        .chain(changes.into_iter().map(put))
        .chain(due.into_iter().map(|(_, doc)| put(doc)))
        .take(cap)
        .collect()
}

/// Who is online in the documents the other nodes hold.
#[derive(Debug, Default)]
pub struct OnlineBoard {
    inner: Mutex<Inner>,
    /// Set once the publisher runs (a state's clone shares it).
    started: AtomicBool,
    /// Set once the publisher has sent its last retraction (the hub closed).
    retracted: AtomicBool,
}

/// How many nodes [`OnlineBoard::has_left`] remembers (a backstop: see [`LEFT_KEEP`]).
const LEFT_MAX: usize = 1_024;

/// How long (seconds) a node that left the live set is remembered as having left: twice
/// [`ONLINE_REFRESH`], as long as the lists it published could still be shown. Every relay to it
/// looks once a second ([`crate::relay::RELAY_CLOSED_CHECK`]) and is gone within moments, and a
/// document it held is taken over by whoever opens it once its row has lapsed, so nothing
/// relays to it again; a node that stays away longer than this is not in the way of anything.
/// (The nodes table cannot say which nodes the cluster has forgotten: it is cleaned only when a node
/// starts, and a row that lapsed or stopped is still there.)
const LEFT_KEEP: f64 = 2.0 * ONLINE_REFRESH.as_secs_f64();

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<Id, Entry>,
    live: HashSet<String>,
    /// The nodes that were in the live set at one refresh and are not at a later one (a node that
    /// is back in it is taken out again), with the time it was first missed, which is how long it
    /// stays here ([`LEFT_KEEP`]). A node never seen alive is not here: a holder that only just
    /// started may not be in the set yet. At most [`LEFT_MAX`], the oldest dropped first (a
    /// cluster that keeps replacing its nodes would otherwise grow this for ever).
    left: VecDeque<(String, f64)>,
    /// Since when each node that has lists is not in the live set.
    missing: HashMap<String, f64>,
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
        // (A message from the bus is bounded as any input: no long ids, no long colours.)
        if doc.len() > FIELD_MAX || people.iter().any(|p| p.colour.len() > FIELD_MAX) {
            return;
        }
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

    /// Says which nodes are alive, at time `now`. A node's lists are shown only while it is alive
    /// ([`OnlineBoard::get`]) but kept for [`ONLINE_GRACE`] seconds after it is last missed (one
    /// read of the heartbeats that fails to see it costs nothing). Lists not published again for
    /// twice [`ONLINE_REFRESH`] are dropped (their node lost the room's close, or the message that
    /// said it).
    pub fn set_live(&self, nodes: HashSet<String>, now: f64) {
        let stale = 2.0 * ONLINE_REFRESH.as_secs_f64();
        let mut inner = self.lock();
        inner.entries.retain(|_, e| now - e.at <= stale);
        let mut missing = HashMap::new();
        for e in inner.entries.values() {
            if !nodes.contains(&e.from) && !missing.contains_key(&e.from) {
                let since = inner.missing.get(&e.from).copied().unwrap_or(now);
                missing.insert(e.from.clone(), since);
            }
        }
        inner.entries.retain(|_, e| {
            missing
                .get(&e.from)
                .is_none_or(|since| now - since < ONLINE_GRACE)
        });
        inner.missing = missing;
        let gone: Vec<String> = inner.live.difference(&nodes).cloned().collect();
        inner
            .left
            .retain(|(n, since)| !nodes.contains(n) && now - since < LEFT_KEEP);
        for n in gone {
            if !inner.left.iter().any(|(l, _)| *l == n) {
                inner.left.push_back((n, now));
            }
        }
        while inner.left.len() > LEFT_MAX {
            inner.left.pop_front();
        }
        inner.live = nodes;
    }

    /// Whether `node` was alive at one refresh of the live set ([`OnlineBoard::set_live`]) and is
    /// not at the latest: its row lapsed (or it stopped). A node never seen alive is not said to
    /// have left, and neither is any before the first refresh; and one that left more than
    /// [`LEFT_KEEP`] seconds before the latest refresh is forgotten.
    pub fn has_left(&self, node: &str) -> bool {
        self.lock().left.iter().any(|(n, _)| n == node)
    }

    /// Says that `node` was just found alive in the database (a lease read found it holding a
    /// document), without waiting for the next refresh of the live set: it is not one that has
    /// left, so that a relay to it that starts now is not given up on.
    pub fn seen_alive(&self, node: &str) {
        self.lock().left.retain(|(n, _)| n != node);
    }

    /// Waits (at most `wait`) until the publisher has taken back every list it published, which
    /// it does once the hub is closing. True at once when the publisher never ran (a server on its
    /// own tells nobody), and true when it has finished by the end of the wait.
    pub async fn wait_retracted(&self, wait: Duration) -> bool {
        if !self.started.load(Ordering::SeqCst) {
            return true;
        }
        let done = async {
            while !self.retracted.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(wait, done).await.is_ok()
    }

    /// Forgets every list (the bus may have lost some: the nodes publish theirs again within
    /// [`ONLINE_REFRESH`]). Which nodes are alive stays as it is.
    pub fn clear(&self) {
        let mut inner = self.lock();
        inner.entries.clear();
        inner.missing.clear();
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
/// Every [`ONLINE_EVERY`] it publishes, as [`plan`] says, each open room whose list differs from what
/// it published last, and an empty list for each document it published and no longer has open (or
/// empty); then lists last published [`ONLINE_REFRESH`] ago, so that a node that started later, or
/// that missed a message, learns them. When the hub closes it takes every list back.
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
        let mut published: HashMap<Id, Sent> = HashMap::new();
        loop {
            // (In short steps, so that a stop is seen at once.)
            let until = tokio::time::Instant::now() + ONLINE_EVERY;
            while tokio::time::Instant::now() < until && !state.hub.is_closing() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if state.hub.is_closing() {
                // (Stopping: what this node told is taken back, in the same measure as ever.)
                let docs: Vec<Id> = published.keys().cloned().collect();
                for batch in docs.chunks(ONLINE_PER_TICK) {
                    for doc in batch {
                        state.everywhere().online(doc, Vec::new(), 0).await;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                state.online_board.retracted.store(true, Ordering::SeqCst);
                return;
            }
            let now = timing.clock.now();
            match state.store.live_nodes(now - timing.dead_after).await {
                Ok(rows) => state
                    .online_board
                    .set_live(rows.into_iter().map(|n| n.node_id).collect(), now),
                Err(e) => tracing::warn!("the live nodes could not be read: {e:#}"),
            }
            let rooms: HashMap<Id, (Vec<Online>, usize)> = state
                .hub
                .open_rooms()
                .into_iter()
                .filter_map(|(doc, room)| {
                    let (people, count) = room.online();
                    (count > 0).then(|| {
                        let people = people
                            .into_iter()
                            .map(|p| Online {
                                name: cut(&p.name),
                                colour: p.colour,
                            })
                            .collect();
                        (doc, (people, count))
                    })
                })
                .collect();
            for step in plan(&published, &rooms, now, ONLINE_PER_TICK) {
                match step {
                    Step::Put { doc, people, count } => {
                        let n = u32::try_from(count).unwrap_or(u32::MAX);
                        state.everywhere().online(&doc, people.clone(), n).await;
                        published.insert(
                            doc,
                            Sent {
                                people,
                                count,
                                at: now,
                            },
                        );
                    }
                    Step::Retract { doc } => {
                        state.everywhere().online(&doc, Vec::new(), 0).await;
                        published.remove(&doc);
                    }
                }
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

    #[tokio::test]
    async fn a_retraction_is_waited_for_only_once_the_publisher_runs() {
        let board = OnlineBoard::default();
        // (Never ran: nothing to wait for.)
        assert!(board.wait_retracted(Duration::from_secs(60)).await);
        board.started.store(true, Ordering::SeqCst);
        assert!(!board.wait_retracted(Duration::from_millis(30)).await);
        board.retracted.store(true, Ordering::SeqCst);
        assert!(board.wait_retracted(Duration::from_secs(60)).await);
    }

    fn live(nodes: &[&str]) -> HashSet<String> {
        nodes.iter().map(|n| (*n).to_owned()).collect()
    }

    #[test]
    fn a_node_has_left_only_after_it_was_seen_alive_and_is_not() {
        let board = OnlineBoard::default();
        assert!(!board.has_left("n1"), "nothing is known before a refresh");
        board.set_live(live(&["n2"]), 100.0);
        assert!(!board.has_left("n1"), "never seen alive: not left");
        board.set_live(live(&["n1", "n2"]), 101.0);
        assert!(!board.has_left("n1"));
        board.set_live(live(&["n2"]), 102.0);
        assert!(board.has_left("n1"));
        assert!(board.has_left("n1"), "and it stays so");
        assert!(!board.has_left("n2"));
        board.set_live(live(&["n1", "n2"]), 103.0);
        assert!(!board.has_left("n1"), "back");
    }

    #[test]
    fn a_node_that_is_found_alive_has_not_left() {
        let board = OnlineBoard::default();
        board.set_live(live(&["n1", "n2"]), 100.0);
        board.set_live(live(&["n2"]), 101.0);
        assert!(board.has_left("n1"));
        board.seen_alive("n1");
        assert!(!board.has_left("n1"), "no waiting for the next refresh");
        board.seen_alive("n3");
        assert!(
            !board.has_left("n3"),
            "a node never seen alive is no different"
        );
        assert!(!board.has_left("n2"));
    }

    #[test]
    fn a_node_that_left_is_remembered_for_a_while_and_then_forgotten() {
        let board = OnlineBoard::default();
        board.set_live(live(&["n1", "n2"]), 100.0);
        board.set_live(live(&["n2"]), 101.0);
        board.set_live(live(&["n2"]), 101.0 + LEFT_KEEP - 0.5);
        assert!(board.has_left("n1"), "still known just inside the bound");
        board.set_live(live(&["n2"]), 101.0 + LEFT_KEEP + 0.5);
        assert!(!board.has_left("n1"), "forgotten just after it");
    }

    #[test]
    fn a_node_that_left_long_ago_is_forgotten() {
        let board = OnlineBoard::default();
        board.set_live(live(&["n1", "n2"]), 100.0);
        board.set_live(live(&["n2"]), 101.0);
        assert!(board.has_left("n1"));
        // (Long after: the cluster has forgotten n1 too, and nothing relays to it any more.)
        board.set_live(live(&["n2"]), 101.0 + 3_600.0);
        assert!(!board.has_left("n1"), "forgotten an hour later");
        assert_eq!(board.lock().left.len(), 0, "and not kept");
        // (A node that left a moment ago is still known to have.)
        board.set_live(live(&[]), 101.0 + 3_601.0);
        assert!(board.has_left("n2"));
    }

    #[test]
    fn the_nodes_remembered_as_left_are_capped_and_the_oldest_go_first() {
        let board = OnlineBoard::default();
        // (All within one instant, so that only the cap forgets.)
        for n in 0..LEFT_MAX + 10 {
            board.set_live(live(&[&format!("n{n}")]), 0.0);
        }
        // (The last node is still alive; the ones before it left, the first nine are forgotten.)
        assert_eq!(board.lock().left.len(), LEFT_MAX);
        assert!(!board.has_left("n0"));
        assert!(!board.has_left("n8"));
        assert!(board.has_left("n9"));
        assert!(board.has_left(&format!("n{}", LEFT_MAX + 8)));
        assert!(!board.has_left(&format!("n{}", LEFT_MAX + 9)));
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
        // Not alive: not shown, but kept for a moment (a missed read of the heartbeats).
        board.set_live(live(&[]), 102.0);
        assert_eq!(board.get("d"), None);
        board.set_live(live(&["n1"]), 103.0);
        assert!(board.get("d").is_some(), "back after one missed read");
        // Gone for good.
        board.set_live(live(&[]), 104.0);
        board.set_live(live(&[]), 104.0 + ONLINE_GRACE + 1.0);
        board.set_live(live(&["n1"]), 104.0 + ONLINE_GRACE + 2.0);
        assert_eq!((board.get("d"), board.get("e")), (None, None));
    }

    #[test]
    fn a_message_with_a_long_id_or_colour_is_ignored() {
        let board = OnlineBoard::default();
        board.set_live(live(&["n1"]), 0.0);
        board.put("n1", &"d".repeat(65), vec![ada()], 1, 0.0);
        assert_eq!(board.get(&"d".repeat(65)), None);
        let long_colour = Online {
            name: "Ada".into(),
            colour: "c".repeat(65),
        };
        board.put("n1", "d", vec![long_colour], 1, 0.0);
        assert_eq!(board.get("d"), None);
        board.put("n1", &"d".repeat(64), vec![ada()], 1, 0.0);
        assert!(board.get(&"d".repeat(64)).is_some());
    }

    fn rooms(n: usize, count: usize) -> HashMap<Id, (Vec<Online>, usize)> {
        (0..n)
            .map(|i| (format!("d{i}"), (vec![ada()], count)))
            .collect()
    }

    /// Applies what `plan` says to `published`, as the publisher does.
    fn apply(published: &mut HashMap<Id, Sent>, steps: &[Step], now: f64) {
        for step in steps {
            match step {
                Step::Put { doc, people, count } => {
                    published.insert(
                        doc.clone(),
                        Sent {
                            people: people.clone(),
                            count: *count,
                            at: now,
                        },
                    );
                }
                Step::Retract { doc } => {
                    published.remove(doc);
                }
            }
        }
    }

    #[test]
    fn a_plan_sends_new_rooms_once_and_at_most_the_cap_a_tick() {
        let mut published = HashMap::new();
        let rooms = rooms(1_000, 1);
        let mut total = 0;
        for tick in 0..4 {
            let steps = plan(&published, &rooms, f64::from(tick), 256);
            assert!(steps.len() <= 256);
            total += steps.len();
            apply(&mut published, &steps, f64::from(tick));
        }
        assert_eq!(total, 1_000, "each room once, nothing twice");
        assert_eq!(published.len(), 1_000);
        // Nothing changed: nothing to say.
        assert!(plan(&published, &rooms, 5.0, 256).is_empty());
    }

    /// Ids of the steps of one kind.
    fn ids(steps: &[Step], retract: bool) -> Vec<Id> {
        steps
            .iter()
            .filter_map(|s| match s {
                Step::Retract { doc } if retract => Some(doc.clone()),
                Step::Put { doc, .. } if !retract => Some(doc.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_plan_sends_retractions_before_changes() {
        // 300 documents published and no longer open; 300 new rooms.
        let mut published = HashMap::new();
        let old = rooms(300, 1);
        let first = plan(&published, &old, 0.0, 1_000);
        apply(&mut published, &first, 0.0);
        let open: HashMap<Id, (Vec<Online>, usize)> = (0..300)
            .map(|i| (format!("n{i}"), (vec![ada()], 1)))
            .collect();
        let steps = plan(&published, &open, 1.0, 256);
        assert_eq!(ids(&steps, true).len(), 256, "tick 1: retractions only");
        assert!(ids(&steps, false).is_empty(), "tick 1: no put");
        apply(&mut published, &steps, 1.0);
        let steps = plan(&published, &open, 2.0, 256);
        assert_eq!(
            ids(&steps, true).len(),
            44,
            "tick 2: the rest of the retractions"
        );
        assert_eq!(ids(&steps, false).len(), 212, "tick 2: then the puts");
        assert!(
            steps[..44]
                .iter()
                .all(|s| matches!(s, Step::Retract { .. })),
            "the retractions come first"
        );
    }

    #[test]
    fn a_retraction_cut_by_the_cap_is_sent_next_tick() {
        let mut published = HashMap::new();
        let all = rooms(257, 1);
        let first = plan(&published, &all, 0.0, 1_000);
        apply(&mut published, &first, 0.0);
        let none = HashMap::new();
        let steps = plan(&published, &none, 1.0, 256);
        let sent = ids(&steps, true);
        assert_eq!(sent.len(), 256);
        let mut sorted = sent.clone();
        sorted.sort();
        assert_eq!(sent, sorted, "by id");
        apply(&mut published, &steps, 1.0);
        let steps = plan(&published, &none, 2.0, 256);
        assert_eq!(steps.len(), 1, "the last one, by id");
        let last = ids(&steps, true).remove(0);
        assert!(!sent.contains(&last));
        assert!(sent.iter().all(|id| *id < last));
        apply(&mut published, &steps, 2.0);
        assert!(plan(&published, &none, 3.0, 256).is_empty());
    }

    #[test]
    fn a_plan_sends_changes_before_refreshes() {
        let mut published = HashMap::new();
        let mut rooms = rooms(10, 1);
        let first = plan(&published, &rooms, 0.0, 256);
        apply(&mut published, &first, 0.0);
        let every = ONLINE_REFRESH.as_secs_f64();
        // All ten are due for a refresh; one changed, one closed.
        rooms.get_mut("d3").unwrap().1 = 2;
        rooms.remove("d4");
        let steps = plan(&published, &rooms, every + 1.0, 2);
        assert_eq!(steps.len(), 2);
        assert!(steps.contains(&Step::Put {
            doc: "d3".into(),
            people: vec![ada()],
            count: 2
        }));
        assert!(steps.contains(&Step::Retract { doc: "d4".into() }));
    }

    #[test]
    fn a_plan_refreshes_only_what_is_old_and_spreads_it() {
        let every = ONLINE_REFRESH.as_secs_f64();
        let mut published = HashMap::new();
        let rooms = rooms(600, 1);
        // Published in three batches, ten seconds apart.
        for (doc, (people, count)) in &rooms {
            let batch = doc[1..].parse::<usize>().unwrap() / 200;
            published.insert(
                doc.clone(),
                Sent {
                    people: people.clone(),
                    count: *count,
                    at: batch as f64 * 10.0,
                },
            );
        }
        assert_eq!(published.len(), 600);
        // Before 30 s: nobody is due.
        assert!(plan(&published, &rooms, every - 1.0, 256).is_empty());
        // At 30 s only the first batch is due.
        let steps = plan(&published, &rooms, every, 256);
        assert_eq!(steps.len(), 200);
        apply(&mut published, &steps, every);
        // At 40 s the second batch, not the first again.
        let steps = plan(&published, &rooms, every + 10.0, 256);
        assert_eq!(steps.len(), 200);
        // Capped, the oldest go first and the rest wait.
        let steps = plan(&published, &rooms, every + 25.0, 100);
        assert_eq!(steps.len(), 100);
        assert!(steps.iter().all(|s| matches!(s, Step::Put { doc, .. }
            if published[doc].at <= 10.0)));
    }

    #[test]
    fn a_plan_takes_back_closed_and_emptied_rooms() {
        let mut published = HashMap::new();
        let mut open = rooms(3, 1);
        let first = plan(&published, &open, 0.0, 256);
        apply(&mut published, &first, 0.0);
        open.remove("d0");
        open.remove("d1");
        let steps = plan(&published, &open, 1.0, 256);
        assert_eq!(steps.len(), 2);
        assert!(steps.iter().all(|s| matches!(s, Step::Retract { .. })));
        apply(&mut published, &steps, 1.0);
        assert_eq!(published.len(), 1);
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
