//! Operations: what a client sends to change a document, rebuilt from known fields only.

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::path::{self, Path};
use crate::pos::Pos;
use crate::value::{Id, LIST_KEY, Plain, Value};

pub use crate::limits::{MAX_DEPTH, MAX_NAME};
/// Top-level keys the server owns or that belong to one person's copy; clients never write them.
pub const PROTECTED: [&str; 10] = [
    "rollback",
    "active_config",
    "display_state",
    "journal",
    "name",
    "next_id",
    "counters",
    "large_assembly_mode",
    "mate_counter",
    "active_alternate_position",
];

/// Nested paths, from the document root, that are protected like the keys in [`PROTECTED`].
pub const PROTECTED_PATHS: [&[&str]; 1] = [&["explode", "active"]];

/// Whether `path` (from the document root) is protected: its first segment is in [`PROTECTED`], or
/// it starts with an entry of [`PROTECTED_PATHS`].
pub fn is_protected(path: &[Arc<str>]) -> bool {
    let Some(first) = path.first() else {
        return false;
    };
    PROTECTED.contains(&&**first)
        || PROTECTED_PATHS
            .iter()
            .any(|e| path.len() >= e.len() && path.iter().zip(e.iter()).all(|(a, b)| &**a == *b))
}

/// The entries of [`PROTECTED_PATHS`] that `at` is a strict prefix of, with the rest of each.
fn below<'a>(at: &'a [Arc<str>]) -> impl Iterator<Item = &'static [&'static str]> + 'a {
    PROTECTED_PATHS
        .iter()
        .filter(move |e| at.len() < e.len() && at.iter().zip(e.iter()).all(|(a, b)| &**a == *b))
        .map(move |e| &e[at.len()..])
}

fn holds(value: &Value, rest: &[&str]) -> bool {
    match (value, rest.split_first()) {
        (Value::Map(m), Some((k, tail))) => match m.get(*k) {
            Some(v) => tail.is_empty() || holds(v, tail),
            None => false,
        },
        _ => false,
    }
}

fn strip(value: &Value, rest: &[&str]) -> Value {
    let (Value::Map(m), Some((k, tail))) = (value, rest.split_first()) else {
        return value.clone();
    };
    let mut m = m.clone();
    if tail.is_empty() {
        m.remove(*k);
    } else if let Some(v) = m.get(*k) {
        let v = strip(v, tail);
        m.insert(Arc::from(*k), v);
    }
    Value::Map(m)
}

/// `value`, found at path `at`, with every [`PROTECTED_PATHS`] entry under `at` removed. A
/// persistent update: what it does not touch is shared.
pub fn without_protected_paths(at: &[Arc<str>], value: Value) -> Value {
    below(at).fold(value, |v, rest| strip(&v, rest))
}

/// Refuses a write of `value` at `at` that is protected, or that holds a protected path.
fn check_write(at: &[Arc<str>], value: Option<&Value>) -> Result<(), OpError> {
    let refuse = |p: String| Err(OpError::Invalid(format!("{p} cannot be changed")));
    if is_protected(at) {
        return refuse(at.join("."));
    }
    if let Some(v) = value {
        for rest in below(at) {
            if holds(v, rest) {
                let mut full: Vec<&str> = at.iter().map(|s| &**s).collect();
                full.extend(rest);
                return refuse(full.join("."));
            }
        }
    }
    Ok(())
}

#[derive(thiserror::Error, Clone, Debug, PartialEq)]
pub enum OpError {
    #[error("invalid operation: {0}")]
    Invalid(String),
    #[error("nothing at {0:?}")]
    Missing(Path),
    /// A name the rules want unique in `list` (its path joined by `/`) is already there.
    #[error("name {name} is taken")]
    NameTaken { list: Arc<str>, name: Arc<str> },
    #[error("id {0} is taken")]
    IdTaken(Id),
    #[error("id {0} was not made by this client")]
    ForeignId(Id),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Op {
    Set {
        path: Path,
        value: Value,
    },
    Unset {
        path: Path,
    },
    /// `item` is a map with a string `id`.
    Insert {
        list: Path,
        item: Value,
        pos: Pos,
    },
    Remove {
        list: Path,
        id: Id,
    },
    Move {
        list: Path,
        id: Id,
        pos: Pos,
    },
}

/// What an operation writes, for conflict detection.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Write {
    At(Path),
    /// An item's place in its list.
    Position(Path, Id),
}

fn invalid(reason: &str) -> OpError {
    OpError::Invalid(reason.to_string())
}

/// The value of a known field; a field given twice is refused.
fn field<'a>(pairs: &'a [(Plain, Plain)], key: &str) -> Result<&'a Plain, OpError> {
    let mut found = pairs.iter().filter(|(k, _)| k.as_str() == Some(key));
    let first = found
        .next()
        .ok_or_else(|| OpError::Invalid(format!("missing field {key}")))?;
    if found.next().is_some() {
        return Err(OpError::Invalid(format!("repeated field {key}")));
    }
    Ok(&first.1)
}

fn parse_pos(p: &Plain) -> Result<Pos, OpError> {
    p.as_str()
        .and_then(Pos::parse)
        .ok_or_else(|| invalid("pos is not a position"))
}

fn parse_value(p: &Plain) -> Result<Value, OpError> {
    Value::from_wire(p).map_err(|e| OpError::Invalid(format!("bad value: {e}")))
}

/// The id of an inserted item, if it is a map with a string `id` that is a name (`check_name`).
fn item_id(item: &Value) -> Option<&Id> {
    match item {
        Value::Map(m) => match m.get("id") {
            Some(Value::Str(id)) if path::check_name(id, "an item id").is_ok() => Some(id),
            _ => None,
        },
        _ => None,
    }
}

impl Op {
    pub fn from_wire(p: &Plain) -> Result<Op, OpError> {
        let Plain::Map(pairs) = p else {
            return Err(invalid("an operation must be a map"));
        };
        let kind = field(pairs, "op")?
            .as_str()
            .ok_or_else(|| invalid("op must be a string"))?;
        match kind {
            "set" => {
                let path = path::from_wire(field(pairs, "path")?, "path")?;
                let value = parse_value(field(pairs, "value")?)?;
                check_write(&path, Some(&value))?;
                Ok(Op::Set { path, value })
            }
            "unset" => {
                let path = path::from_wire(field(pairs, "path")?, "path")?;
                check_write(&path, None)?;
                Ok(Op::Unset { path })
            }
            "insert" => {
                let list = path::from_wire(field(pairs, "list")?, "list")?;
                check_write(&list, None)?;
                let item = parse_value(field(pairs, "item")?)?;
                if !matches!(item, Value::Map(_)) {
                    return Err(invalid("item must be a map"));
                }
                match item_id(&item) {
                    None => return Err(invalid("item needs a string id")),
                    Some(id) if &**id == LIST_KEY => {
                        return Err(invalid("an item id cannot be $list"));
                    }
                    Some(id) => check_write(&child(&list, id), Some(&item))?,
                }
                let pos = parse_pos(field(pairs, "pos")?)?;
                Ok(Op::Insert { list, item, pos })
            }
            "remove" => {
                let list = path::from_wire(field(pairs, "list")?, "list")?;
                let id = path::name(field(pairs, "id")?, "id")?;
                check_write(&child(&list, &id), None)?;
                Ok(Op::Remove { list, id })
            }
            "move" => {
                let list = path::from_wire(field(pairs, "list")?, "list")?;
                let id = path::name(field(pairs, "id")?, "id")?;
                check_write(&child(&list, &id), None)?;
                let pos = parse_pos(field(pairs, "pos")?)?;
                Ok(Op::Move { list, id, pos })
            }
            _ => Err(invalid("unknown op")),
        }
    }

    pub fn to_wire(&self) -> Plain {
        fn entry(key: &str, v: Plain) -> (Plain, Plain) {
            (Plain::from(key), v)
        }
        let s = Plain::from;
        let pairs = match self {
            Op::Set { path, value } => vec![
                entry("op", s("set")),
                entry("path", path::to_wire(path)),
                entry("value", value.to_wire()),
            ],
            Op::Unset { path } => vec![entry("op", s("unset")), entry("path", path::to_wire(path))],
            Op::Insert { list, item, pos } => vec![
                entry("op", s("insert")),
                entry("list", path::to_wire(list)),
                entry("item", item.to_wire()),
                entry("pos", s(pos.as_str())),
            ],
            Op::Remove { list, id } => vec![
                entry("op", s("remove")),
                entry("list", path::to_wire(list)),
                entry("id", s(id)),
            ],
            Op::Move { list, id, pos } => vec![
                entry("op", s("move")),
                entry("list", path::to_wire(list)),
                entry("id", s(id)),
                entry("pos", s(pos.as_str())),
            ],
        };
        Plain::Map(pairs)
    }
}

fn child(list: &Path, id: &Id) -> Path {
    let mut p = list.clone();
    p.push(id.clone());
    p
}

pub fn writes(ops: &[Op]) -> BTreeSet<Write> {
    let mut out = BTreeSet::new();
    for op in ops {
        match op {
            Op::Set { path, .. } | Op::Unset { path } => {
                out.insert(Write::At(path.clone()));
            }
            Op::Insert { list, item, .. } => {
                if let Some(id) = item_id(item) {
                    out.insert(Write::At(child(list, id)));
                }
            }
            Op::Remove { list, id } => {
                out.insert(Write::At(child(list, id)));
            }
            Op::Move { list, id, .. } => {
                out.insert(Write::Position(list.clone(), id.clone()));
            }
        }
    }
    out
}

/// Paths of the items the operations remove.
pub fn removed(ops: &[Op]) -> BTreeSet<Path> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Remove { list, id } => Some(child(list, id)),
            _ => None,
        })
        .collect()
}
