//! Saving the engine's state and loading it again, so a client can survive a restart or a crash.
//!
//! The app keeps one snapshot (`Engine::save`) and an append-only file of records, one per local
//! change (`LocalChange::record`, made by `save_change`), each fsynced before the change is sent.
//! After a restart it calls `Engine::load_with_tail(snapshot, records)`; it rewrites the snapshot
//! now and then and starts the file of records anew. Bytes in, bytes out: nothing here does I/O.
//!
//! Both are MessagePack maps with `v: 1`. A reader refuses a `v` it does not know
//! (`StateError::Version`) and anything else it cannot read (`StateError::Malformed`); it never
//! panics on bytes it did not write. Documents and operations use their wire forms
//! (`Value::to_wire`, `Op::to_wire`), a change the wire form of the `change` message, held as
//! binary, so that it comes back with the very `change_id`, `base`, `depends` and `command` it had.
//!
//! A snapshot:
//!
//! | field | meaning |
//! |---|---|
//! | `v` | 1 |
//! | `client_id`, `seq`, `welcomed` | as in the engine |
//! | `last_made` | the `change_id` of the newest local change the snapshot covers, accepted or
//! refused since or not (absent before any) |
//! | `confirmed` | the confirmed document |
//! | `pending` | the pending changes, oldest first: `{change, offline, at_ms}` |
//! | `dropped` | changes rolled back whose answers are still to come: `{id, ops}` |
//! | `undo`, `redo` | history entries, newest last: `{id, inverse}` |
//! | `taken` | the entries taken by undos and redos not answered yet: `{made, side, id, inverse}` |
//!
//! A record, one local change: `{v, kind, change, offline, at_ms, inverse}`, where `kind` is
//! `edit`, `undo`, `redo` or `upgrade` and `inverse` the operations that take the change back out.
//! (An upgrade's change carries its `format_version`, as the `change` message does.)
//!
//! What is not saved is worked out again on load: `live` (`confirmed` with the pending changes
//! applied), each pending change's inverse, and which changes went out (after a load nothing
//! counts as sent until the next welcome, which also says again whether the document is
//! read-only). `welcomed` is false after a desync, so a state saved then asks for the whole
//! document at the next `hello`.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use crate::wire::{MAX_NESTING, decode_client, encode_client};
use crate::{Change, ClientMsg, Op, Plain, Seq, Value};

use super::{Engine, Entry, Pending, Side, cap, written_paths};

/// The version of the format written and the only one read.
const VERSION: u64 = 1;

/// How deep MessagePack may nest in saved state: a document in its wire form, and the maps around
/// it.
const MAX_DEPTH_READ: usize = 2 * MAX_NESTING + 8;

/// Why saved state could not be loaded.
#[derive(Debug, thiserror::Error)]
pub enum StateError {
    /// Written by a newer version of the engine.
    #[error("the saved state is version {0}, which this version cannot read")]
    Version(u64),
    /// Not state this engine wrote (truncated, damaged or the wrong shape).
    #[error("the saved state is malformed: {0}")]
    Malformed(String),
}

fn bad<T>(why: impl Into<String>) -> Result<T, StateError> {
    Err(StateError::Malformed(why.into()))
}

/// How a local change came about, which decides what it does to the undo history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordKind {
    /// An ordinary edit: undoable, and it ends the redo side.
    Edit,
    /// An undo of `undo_of`.
    Undo,
    /// A redo: an undo of an undo.
    Redo,
    /// An upgrade to a newer format (`Engine::upgrade`): not undoable, and it clears the history.
    Upgrade,
}

impl RecordKind {
    fn name(self) -> &'static str {
        match self {
            RecordKind::Edit => "edit",
            RecordKind::Undo => "undo",
            RecordKind::Redo => "redo",
            RecordKind::Upgrade => "upgrade",
        }
    }
}

/// One local change made after a snapshot: what `load_with_tail` needs to make it again.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingRecord {
    pub kind: RecordKind,
    pub change: Change,
    /// Whether it was made without a connection.
    pub offline: bool,
    /// When it was made, in milliseconds, by the caller's clock.
    pub at_ms: i64,
    /// The operations that take it back out of the document, as of when it was made.
    pub inverse: Vec<Op>,
}

impl PendingRecord {
    pub(super) fn new(
        kind: RecordKind,
        change: &Change,
        offline: bool,
        at_ms: i64,
        inverse: Vec<Op>,
    ) -> PendingRecord {
        PendingRecord {
            kind,
            change: change.clone(),
            offline,
            at_ms,
            inverse,
        }
    }
}

/// `record` as bytes to append to the file of records.
pub fn save_change(record: &PendingRecord) -> Vec<u8> {
    let map = Plain::Map(vec![
        entry("v", Plain::from(VERSION)),
        entry("kind", Plain::from(record.kind.name())),
        entry("change", change_to_bytes(&record.change)),
        entry("offline", Plain::from(record.offline)),
        entry("at_ms", Plain::from(record.at_ms)),
        entry("inverse", ops_to_wire(&record.inverse)),
    ]);
    write(&map)
}

impl Engine {
    /// The state as bytes, for a snapshot.
    pub fn save(&self) -> Vec<u8> {
        let pending = self
            .pending
            .iter()
            .map(|p| {
                Plain::Map(vec![
                    entry("change", change_to_bytes(&p.change)),
                    entry("offline", Plain::from(p.offline)),
                    entry("at_ms", Plain::from(p.at_ms)),
                ])
            })
            .collect();
        // In a fixed order, so that equal states give equal bytes.
        let mut dropped: Vec<_> = self.dropped.iter().collect();
        dropped.sort_by(|a, b| a.0.cmp(b.0));
        let dropped = dropped
            .into_iter()
            .map(|(id, ops)| {
                Plain::Map(vec![
                    entry("id", Plain::from(&**id)),
                    entry("ops", ops_to_wire(ops)),
                ])
            })
            .collect();
        let taken = self
            .taken
            .iter()
            .map(|(made, side, e)| {
                Plain::Map(vec![
                    entry("made", Plain::from(&**made)),
                    entry("side", Plain::from(side_name(*side))),
                    entry("id", Plain::from(&*e.change_id)),
                    entry("inverse", ops_to_wire(&e.inverse)),
                ])
            })
            .collect();
        let mut fields = vec![
            entry("v", Plain::from(VERSION)),
            entry("client_id", Plain::from(&*self.id)),
            entry("seq", Plain::from(self.seq)),
            entry("welcomed", Plain::from(self.welcomed)),
            entry("confirmed", self.confirmed.to_wire()),
            entry("pending", Plain::Array(pending)),
            entry("dropped", Plain::Array(dropped)),
            entry("undo", entries_to_wire(&self.undo)),
            entry("redo", entries_to_wire(&self.redo)),
            entry("taken", Plain::Array(taken)),
        ];
        if let Some(id) = &self.last_made {
            fields.push(entry("last_made", Plain::from(&**id)));
        }
        write(&Plain::Map(fields))
    }

    /// The engine a snapshot was saved from.
    pub fn load(bytes: &[u8]) -> Result<Engine, StateError> {
        Engine::load_with_tail(bytes, &[])
    }

    /// The engine a snapshot was saved from, with the local changes made since: each of `tail`
    /// (a `LocalChange::record`, oldest first) is queued as it was, with its `change_id`, `base`
    /// and `depends`, and goes into the undo history as it did. A record whose `change_id` is
    /// already pending in the snapshot is skipped, so a snapshot and a file of records that
    /// overlap are fine: the records up to and including the snapshot's `last_made` are skipped
    /// whatever became of those changes (accepted, refused or dropped since), the rest are applied;
    /// if `last_made` is not among them, all are newer. A record already pending is skipped too.
    pub fn load_with_tail(snapshot: &[u8], tail: &[&[u8]]) -> Result<Engine, StateError> {
        let mut e = read_snapshot(snapshot)?;
        let records = tail
            .iter()
            .map(|r| read_record(r))
            .collect::<Result<Vec<_>, _>>()?;
        let covered = e.last_made.as_ref().and_then(|id| {
            records
                .iter()
                .rposition(|r| r.change.change_id == *id)
                .map(|at| at + 1)
        });
        for record in records.into_iter().skip(covered.unwrap_or(0)) {
            e.replay(record)?;
        }
        e.rebuild();
        Ok(e)
    }

    /// Queues the change of `record` and updates the history as making it did.
    fn replay(&mut self, record: PendingRecord) -> Result<(), StateError> {
        let PendingRecord {
            kind,
            change,
            offline,
            at_ms,
            inverse,
        } = record;
        if self
            .pending
            .iter()
            .any(|p| p.change.change_id == change.change_id)
        {
            return Ok(());
        }
        if (kind == RecordKind::Upgrade) != change.format_version.is_some() {
            return bad("an upgrade record without format_version, or another with one");
        }
        let undone = match (kind, &change.undo_of) {
            (RecordKind::Edit | RecordKind::Upgrade, _) => None,
            (_, Some(of)) => Some(of.clone()),
            (_, None) => return bad("an undo or redo record without undo_of"),
        };
        let now = Entry {
            change_id: change.change_id.clone(),
            inverse,
        };
        self.last_made = Some(change.change_id.clone());
        let id = change.change_id.clone();
        let ops = change.ops.clone();
        self.pending.push_back(Pending {
            wrote: written_paths(&change.ops),
            offline,
            at_ms,
            inverse: None,
            sent: false,
            change,
        });
        if kind == RecordKind::Upgrade {
            self.undo.clear();
            self.redo.clear();
            return Ok(());
        }
        let Some(of) = undone else {
            self.undo.push(now);
            cap(&mut self.undo);
            self.redo.clear();
            return Ok(());
        };
        let (from, to, side) = match kind {
            RecordKind::Redo => (&mut self.redo, &mut self.undo, Side::Redo),
            _ => (&mut self.undo, &mut self.redo, Side::Undo),
        };
        // An undo's operations are the inverse of the entry it took. The entries after it, but
        // for those of dropped changes, were skipped when it was made (their inverses no longer
        // applied) and left the history.
        let dropped = &self.dropped;
        let taken = match from.iter().rposition(|e| e.change_id == of) {
            Some(at) => {
                let mut at_or_after = from.split_off(at);
                let taken = at_or_after.remove(0);
                from.extend(
                    at_or_after
                        .into_iter()
                        .filter(|e| dropped.contains_key(&e.change_id)),
                );
                taken
            }
            None => Entry {
                change_id: of,
                inverse: ops,
            },
        };
        self.taken.push((id, side, taken));
        to.push(now);
        cap(to);
        Ok(())
    }
}

fn side_name(side: Side) -> &'static str {
    match side {
        Side::Undo => "undo",
        Side::Redo => "redo",
    }
}

// ------------------------------------------------------------------------------------ writing

fn entry(key: &str, v: Plain) -> (Plain, Plain) {
    (Plain::from(key), v)
}

fn write(p: &Plain) -> Vec<u8> {
    let mut buf = Vec::new();
    // Writing to a Vec cannot fail.
    let _ = rmpv::encode::write_value(&mut buf, p);
    buf
}

fn ops_to_wire(ops: &[Op]) -> Plain {
    Plain::Array(ops.iter().map(Op::to_wire).collect())
}

fn entries_to_wire(entries: &[Entry]) -> Plain {
    Plain::Array(
        entries
            .iter()
            .map(|e| {
                Plain::Map(vec![
                    entry("id", Plain::from(&*e.change_id)),
                    entry("inverse", ops_to_wire(&e.inverse)),
                ])
            })
            .collect(),
    )
}

/// A change in the wire form of the `change` message, as binary.
fn change_to_bytes(change: &Change) -> Plain {
    Plain::Binary(encode_client(&ClientMsg::Change(change.clone())).to_vec())
}

// ------------------------------------------------------------------------------------ reading

/// A map read by key.
struct Fields<'a> {
    pairs: &'a [(Plain, Plain)],
    what: &'static str,
}

impl<'a> Fields<'a> {
    fn new(p: &'a Plain, what: &'static str) -> Result<Fields<'a>, StateError> {
        match p {
            Plain::Map(pairs) => Ok(Fields { pairs, what }),
            _ => bad(format!("{what} is not a map")),
        }
    }

    fn get(&self, key: &str) -> Result<&'a Plain, StateError> {
        match self.pairs.iter().find(|(k, _)| k.as_str() == Some(key)) {
            Some((_, v)) => Ok(v),
            None => bad(format!("{} has no {key}", self.what)),
        }
    }

    fn uint(&self, key: &str) -> Result<u64, StateError> {
        match self.get(key)?.as_u64() {
            Some(n) => Ok(n),
            None => bad(format!("{} {key} is not a count", self.what)),
        }
    }

    fn int(&self, key: &str) -> Result<i64, StateError> {
        match self.get(key)?.as_i64() {
            Some(n) => Ok(n),
            None => bad(format!("{} {key} is not a number", self.what)),
        }
    }

    fn flag(&self, key: &str) -> Result<bool, StateError> {
        match self.get(key)?.as_bool() {
            Some(b) => Ok(b),
            None => bad(format!("{} {key} is not a flag", self.what)),
        }
    }

    fn opt_text(&self, key: &str) -> Result<Option<&'a str>, StateError> {
        match self.pairs.iter().find(|(k, _)| k.as_str() == Some(key)) {
            Some((_, v)) => match v.as_str() {
                Some(s) => Ok(Some(s)),
                None => bad(format!("{} {key} is not text", self.what)),
            },
            None => Ok(None),
        }
    }

    fn text(&self, key: &str) -> Result<&'a str, StateError> {
        match self.get(key)?.as_str() {
            Some(s) => Ok(s),
            None => bad(format!("{} {key} is not text", self.what)),
        }
    }

    fn list(&self, key: &str) -> Result<&'a [Plain], StateError> {
        match self.get(key)? {
            Plain::Array(items) => Ok(items),
            _ => bad(format!("{} {key} is not a list", self.what)),
        }
    }

    fn ops(&self, key: &str) -> Result<Vec<Op>, StateError> {
        self.list(key)?
            .iter()
            .map(|o| Op::from_wire(o).or_else(|e| bad(format!("{} {key}: {e}", self.what))))
            .collect()
    }

    fn change(&self, key: &str) -> Result<Change, StateError> {
        let Plain::Binary(bytes) = self.get(key)? else {
            return bad(format!("{} {key} is not binary", self.what));
        };
        match decode_client(bytes, usize::MAX) {
            Ok(ClientMsg::Change(change)) => Ok(change),
            Ok(_) => bad(format!("{} {key} is not a change", self.what)),
            Err(e) => bad(format!("{} {key}: {e}", self.what)),
        }
    }
}

/// Reads the one MessagePack value that fills `bytes`, and checks the version of the map it is.
fn parse(bytes: &[u8], what: &'static str) -> Result<Plain, StateError> {
    let mut rest = bytes;
    let root = match rmpv::decode::read_value_with_max_depth(&mut rest, MAX_DEPTH_READ) {
        Ok(v) => v,
        Err(_) => return bad(format!("{what} is not MessagePack, or is cut short")),
    };
    if !rest.is_empty() {
        return bad(format!("{what} has bytes after its end"));
    }
    match Fields::new(&root, what)?.get("v")?.as_u64() {
        Some(VERSION) => Ok(root),
        Some(other) => Err(StateError::Version(other)),
        None => bad(format!("{what} has no version")),
    }
}

fn read_record(bytes: &[u8]) -> Result<PendingRecord, StateError> {
    let root = parse(bytes, "a record")?;
    let f = Fields::new(&root, "a record")?;
    let kind = match f.text("kind")? {
        "edit" => RecordKind::Edit,
        "undo" => RecordKind::Undo,
        "redo" => RecordKind::Redo,
        "upgrade" => RecordKind::Upgrade,
        _ => return bad("a record of an unknown kind"),
    };
    Ok(PendingRecord {
        kind,
        change: f.change("change")?,
        offline: f.flag("offline")?,
        at_ms: f.int("at_ms")?,
        inverse: f.ops("inverse")?,
    })
}

fn read_entries(f: &Fields, key: &str) -> Result<Vec<Entry>, StateError> {
    f.list(key)?
        .iter()
        .map(|p| {
            let e = Fields::new(p, "a history entry")?;
            Ok(Entry {
                change_id: Arc::from(e.text("id")?),
                inverse: e.ops("inverse")?,
            })
        })
        .collect()
}

fn read_snapshot(bytes: &[u8]) -> Result<Engine, StateError> {
    let root = parse(bytes, "a snapshot")?;
    let f = Fields::new(&root, "a snapshot")?;
    let confirmed = match Value::from_wire(f.get("confirmed")?) {
        Ok(v) => v,
        Err(e) => return bad(format!("a snapshot's confirmed document: {e}")),
    };

    let mut pending = VecDeque::new();
    let mut seen = BTreeSet::new();
    for p in f.list("pending")? {
        let p = Fields::new(p, "a pending change")?;
        let change = p.change("change")?;
        if !seen.insert(change.change_id.clone()) {
            return bad("a change is pending twice");
        }
        pending.push_back(Pending {
            wrote: written_paths(&change.ops),
            offline: p.flag("offline")?,
            at_ms: p.int("at_ms")?,
            inverse: None,
            sent: false,
            change,
        });
    }

    let mut dropped = HashMap::new();
    for d in f.list("dropped")? {
        let d = Fields::new(d, "a dropped change")?;
        dropped.insert(Arc::from(d.text("id")?), d.ops("ops")?);
    }

    let mut taken = Vec::new();
    for t in f.list("taken")? {
        let t = Fields::new(t, "a taken entry")?;
        let side = match t.text("side")? {
            "undo" => Side::Undo,
            "redo" => Side::Redo,
            _ => return bad("a taken entry from an unknown side"),
        };
        taken.push((
            Arc::from(t.text("made")?),
            side,
            Entry {
                change_id: Arc::from(t.text("id")?),
                inverse: t.ops("inverse")?,
            },
        ));
    }

    let mut undo = read_entries(&f, "undo")?;
    let mut redo = read_entries(&f, "redo")?;
    cap(&mut undo);
    cap(&mut redo);
    let seq: Seq = f.uint("seq")?;
    Ok(Engine {
        id: Arc::from(f.text("client_id")?),
        live: confirmed.clone(),
        confirmed,
        seq,
        pending,
        dropped,
        welcomed: f.flag("welcomed")?,
        online: false,
        read_only: false,
        upgradable: false,
        desynced: false,
        undo,
        redo,
        taken,
        last_made: f.opt_text("last_made")?.map(Arc::from),
    })
}
