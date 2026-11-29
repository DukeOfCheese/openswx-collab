//! Every conversion between Python objects and the core's types, in one place.
//!
//! Python to the core: a document or a message is rebuilt from `None`, `bool`, `int`, `float`, `str`,
//! `list`, `tuple` and `dict` alone. It refuses what the server refuses, before anything reaches the
//! engine: NaN and infinity, `bytes` and `bytearray`, the zero character in a string or key, a key
//! that is not a string, an integer outside the 64-bit signed range, a string that is not valid
//! Unicode, and nesting deeper than its limit (which also ends a list that contains itself). A
//! document is also refused when a list of maps with string `id`s repeats an id: the core would read
//! such a list as a plain list, replaced whole, and a feature list replaced whole wipes out
//! everyone else's edits to it.
//!
//! The core to Python: documents in their plain form (a keyed list is a list of its items in order),
//! operations and events as dicts, frames as `bytes`, and a server message as the dict MessagePack
//! gives for it, with its `t`.

use std::collections::{BTreeSet, HashSet};

use oswx_core::client::{Event, Outcome, RolledBack};
use oswx_core::limits::MAX_DEPTH;
use oswx_core::{
    ClientMsg, Conflict, ConflictKind, Op, Path, Plain, Rules, ServerMsg, Value, ValueError, apply,
    encode_client, encode_server,
};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple,
};

/// A `ValueError` with `e`'s message.
pub fn value_error(e: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(e.to_string())
}

// ------------------------------------------------------------------------------- from Python

/// A document from Python: a map nested at most `MAX_DEPTH` containers deep, whose lists of maps
/// with string `id`s never repeat an id. The core checks the rest when it reads the result.
pub fn document(obj: &Bound<'_, PyAny>) -> PyResult<Plain> {
    let plain = to_plain(obj, MAX_DEPTH)?;
    refuse_repeated_ids(&plain).map_err(value_error)?;
    Ok(plain)
}

/// Any value from Python, nested at most `max_depth` containers deep.
pub fn to_plain(obj: &Bound<'_, PyAny>, max_depth: usize) -> PyResult<Plain> {
    plain_at(obj, 0, max_depth)
}

fn plain_at(obj: &Bound<'_, PyAny>, depth: usize, max_depth: usize) -> PyResult<Plain> {
    if obj.is_none() {
        return Ok(Plain::Nil);
    }
    // Before `int`: a `bool` is an `int` in Python.
    if let Ok(b) = obj.cast::<PyBool>() {
        return Ok(Plain::Boolean(b.is_true()));
    }
    if obj.is_instance_of::<PyInt>() {
        let n: i64 = obj
            .extract()
            .map_err(|_| value_error("an integer is outside the 64-bit signed range"))?;
        return Ok(Plain::from(n));
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        let f = f.value();
        if !f.is_finite() {
            return Err(value_error(ValueError::NotFinite));
        }
        return Ok(Plain::F64(f));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(Plain::from(text(s)?));
    }
    if obj.is_instance_of::<PyBytes>() || obj.is_instance_of::<PyByteArray>() {
        return Err(value_error("binary data is not allowed"));
    }
    let depth = depth + 1;
    let is_container = obj.is_instance_of::<PyDict>()
        || obj.is_instance_of::<PyList>()
        || obj.is_instance_of::<PyTuple>();
    if is_container && depth > max_depth {
        return Err(value_error(format!(
            "nesting is deeper than {max_depth} levels"
        )));
    }
    if let Ok(d) = obj.cast::<PyDict>() {
        let mut pairs = Vec::with_capacity(d.len());
        for (k, v) in d.iter() {
            let Ok(k) = k.cast::<PyString>() else {
                return Err(value_error("a key is not a string"));
            };
            pairs.push((Plain::from(text(k)?), plain_at(&v, depth, max_depth)?));
        }
        return Ok(Plain::Map(pairs));
    }
    if let Ok(l) = obj.cast::<PyList>() {
        return l
            .iter()
            .map(|i| plain_at(&i, depth, max_depth))
            .collect::<PyResult<_>>()
            .map(Plain::Array);
    }
    if let Ok(t) = obj.cast::<PyTuple>() {
        return t
            .iter()
            .map(|i| plain_at(&i, depth, max_depth))
            .collect::<PyResult<_>>()
            .map(Plain::Array);
    }
    let kind = obj
        .get_type()
        .name()
        .map_or_else(|_| "?".to_owned(), |n| n.to_string());
    Err(value_error(format!(
        "a value of type {kind} is not allowed"
    )))
}

/// A Python string as Rust text: valid Unicode, without the zero character.
pub fn text(s: &Bound<'_, PyString>) -> PyResult<String> {
    let s = s
        .to_str()
        .map_err(|_| value_error("a string is not valid Unicode"))?;
    no_zero(s)?;
    Ok(s.to_owned())
}

/// Refuses the zero character, which the server refuses in every string.
pub fn no_zero(s: &str) -> PyResult<()> {
    if s.contains('\0') {
        return Err(value_error("a string holds the zero character"));
    }
    Ok(())
}

/// The `id` of a map item, as the core reads it to tell a keyed list.
fn item_id(p: &Plain) -> Option<&str> {
    let Plain::Map(pairs) = p else { return None };
    pairs
        .iter()
        .find(|(k, _)| k.as_str() == Some("id"))
        .and_then(|(_, v)| v.as_str())
}

/// Refuses a list whose items are all maps with string `id`s when two share an id.
fn refuse_repeated_ids(p: &Plain) -> Result<(), ValueError> {
    match p {
        Plain::Array(items) => {
            let ids: Option<Vec<&str>> = items.iter().map(item_id).collect();
            if let Some(ids) = ids {
                let mut seen = HashSet::with_capacity(ids.len());
                if let Some(id) = ids.into_iter().find(|id| !seen.insert(*id)) {
                    return Err(ValueError::DuplicateId(id.into()));
                }
            }
            items.iter().try_for_each(refuse_repeated_ids)
        }
        Plain::Map(pairs) => pairs.iter().try_for_each(|(_, v)| refuse_repeated_ids(v)),
        _ => Ok(()),
    }
}

// --------------------------------------------------------------------------------- to Python

type Obj<'py> = Bound<'py, PyAny>;

fn any<'py>(py: Python<'py>, v: impl IntoPyObjectExt<'py>) -> PyResult<Obj<'py>> {
    v.into_bound_py_any(py)
}

/// A document value in its plain form.
pub fn value<'py>(py: Python<'py>, v: &Value) -> PyResult<Obj<'py>> {
    match v {
        Value::Null => Ok(py.None().into_bound(py)),
        Value::Bool(b) => any(py, *b),
        Value::Int(i) => any(py, *i),
        Value::Float(f) => any(py, *f),
        Value::Str(s) => any(py, &**s),
        Value::List(items) => {
            let out = PyList::empty(py);
            for i in items.iter() {
                out.append(value(py, i)?)?;
            }
            Ok(out.into_any())
        }
        Value::Map(m) => {
            let out = PyDict::new(py);
            for (k, v) in m.iter() {
                out.set_item(&**k, value(py, v)?)?;
            }
            Ok(out.into_any())
        }
        Value::Keyed(k) => {
            let out = PyList::empty(py);
            for (_, _, v) in k.iter() {
                out.append(value(py, v)?)?;
            }
            Ok(out.into_any())
        }
    }
}

/// MessagePack data as Python data.
pub fn plain<'py>(py: Python<'py>, p: &Plain) -> PyResult<Obj<'py>> {
    match p {
        Plain::Nil => Ok(py.None().into_bound(py)),
        Plain::Boolean(b) => any(py, *b),
        Plain::Integer(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => any(py, i),
            (None, Some(u)) => any(py, u),
            (None, None) => Err(value_error("an integer is out of range")),
        },
        Plain::F32(f) => any(py, f64::from(*f)),
        Plain::F64(f) => any(py, *f),
        Plain::String(s) => match s.as_str() {
            Some(s) => any(py, s),
            None => Ok(PyBytes::new(py, s.as_bytes()).into_any()),
        },
        Plain::Binary(b) => Ok(PyBytes::new(py, b).into_any()),
        Plain::Ext(_, b) => Ok(PyBytes::new(py, b).into_any()),
        Plain::Array(items) => {
            let out = PyList::empty(py);
            for i in items {
                out.append(plain(py, i)?)?;
            }
            Ok(out.into_any())
        }
        Plain::Map(pairs) => {
            let out = PyDict::new(py);
            for (k, v) in pairs {
                out.set_item(plain(py, k)?, plain(py, v)?)?;
            }
            Ok(out.into_any())
        }
    }
}

fn path<'py>(py: Python<'py>, p: &Path) -> PyResult<Obj<'py>> {
    Ok(PyList::new(py, p.iter().map(|s| &**s))?.into_any())
}

/// An operation as a dict: `{"op": "set", "path": [...], "value": ...}`, `{"op": "unset", "path"}`,
/// `{"op": "insert", "list", "item", "pos", "index"}`, `{"op": "remove", "list", "id"}`,
/// `{"op": "move", "list", "id", "pos", "index"}`. Values are in plain form; `index` is where the
/// item is in the list's plain form once the operation is applied (`None` if unknown).
fn op<'py>(py: Python<'py>, o: &Op, index: Option<usize>) -> PyResult<Obj<'py>> {
    let d = PyDict::new(py);
    match o {
        Op::Set { path: p, value: v } => {
            d.set_item("op", "set")?;
            d.set_item("path", path(py, p)?)?;
            d.set_item("value", value(py, v)?)?;
        }
        Op::Unset { path: p } => {
            d.set_item("op", "unset")?;
            d.set_item("path", path(py, p)?)?;
        }
        Op::Insert { list, item, pos } => {
            d.set_item("op", "insert")?;
            d.set_item("list", path(py, list)?)?;
            d.set_item("item", value(py, item)?)?;
            d.set_item("pos", pos.as_str())?;
            d.set_item("index", index)?;
        }
        Op::Remove { list, id } => {
            d.set_item("op", "remove")?;
            d.set_item("list", path(py, list)?)?;
            d.set_item("id", &**id)?;
        }
        Op::Move { list, id, pos } => {
            d.set_item("op", "move")?;
            d.set_item("list", path(py, list)?)?;
            d.set_item("id", &**id)?;
            d.set_item("pos", pos.as_str())?;
            d.set_item("index", index)?;
        }
    }
    Ok(d.into_any())
}

/// `ops` as dicts, applied in order to `before` (the document they apply to) to work out where each
/// inserted or moved item lands: an app holding plain lists has no positions to place it by.
pub fn ops<'py>(py: Python<'py>, before: &Value, ops: &[Op]) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    let mut doc = before.clone();
    for o in ops {
        let index = match apply(&doc, std::slice::from_ref(o), &Rules::default(), None) {
            Ok(applied) => {
                doc = applied.doc;
                landed(&doc, o)
            }
            Err(_) => None,
        };
        out.append(op(py, o, index)?)?;
    }
    Ok(out)
}

/// Where the item an insert or move placed is, in its list's order.
fn landed(doc: &Value, o: &Op) -> Option<usize> {
    let (list, id) = match o {
        Op::Insert {
            list,
            item: Value::Map(m),
            ..
        } => match m.get("id") {
            Some(Value::Str(id)) => (list, id),
            _ => return None,
        },
        Op::Move { list, id, .. } => (list, id),
        _ => return None,
    };
    let at: Vec<&str> = list.iter().map(|s| &**s).collect();
    match doc.at(&at)? {
        Value::Keyed(k) => k.iter().position(|(i, _, _)| i == id),
        _ => None,
    }
}

/// A frame to send.
pub fn frame<'py>(py: Python<'py>, msg: &ClientMsg) -> Bound<'py, PyBytes> {
    PyBytes::new(py, &encode_client(msg))
}

/// A server message as the dict its MessagePack form reads as.
pub fn server_msg<'py>(py: Python<'py>, msg: &ServerMsg) -> PyResult<Obj<'py>> {
    let bytes = encode_server(msg);
    let p = rmpv::decode::read_value(&mut &bytes[..]).map_err(value_error)?;
    plain(py, &p)
}

fn conflict<'py>(py: Python<'py>, c: &Conflict) -> PyResult<Obj<'py>> {
    let d = PyDict::new(py);
    d.set_item("path", path(py, &c.path)?)?;
    d.set_item("seq", c.seq)?;
    d.set_item("by", &*c.by)?;
    let kind = match c.kind {
        ConflictKind::Written => "written",
        ConflictKind::Removed => "removed",
        ConflictKind::Read => "read",
        ConflictKind::Locked => "locked",
    };
    d.set_item("kind", kind)?;
    Ok(d.into_any())
}

fn rolled_back<'py>(py: Python<'py>, list: &[RolledBack]) -> PyResult<Obj<'py>> {
    let out = PyList::empty(py);
    for r in list {
        let d = PyDict::new(py);
        d.set_item("change_id", &*r.change_id)?;
        d.set_item("command", &*r.command)?;
        d.set_item("offline", r.offline)?;
        d.set_item("at_ms", r.at_ms)?;
        out.append(d)?;
    }
    Ok(out.into_any())
}

/// An event as a dict with its `kind` and the fields of `Event`.
fn event<'py>(py: Python<'py>, e: &Event) -> PyResult<Obj<'py>> {
    let d = PyDict::new(py);
    match e {
        Event::Welcome {
            replaced,
            read_only,
        } => {
            d.set_item("kind", "welcome")?;
            d.set_item("replaced", replaced)?;
            d.set_item("read_only", read_only)?;
        }
        Event::Accepted { change_id, seq } => {
            d.set_item("kind", "accepted")?;
            d.set_item("change_id", &**change_id)?;
            d.set_item("seq", seq)?;
        }
        Event::Refused {
            change_id,
            code,
            message,
            conflicts,
            rolled_back: back,
            before,
        } => {
            d.set_item("kind", "refused")?;
            d.set_item("change_id", &**change_id)?;
            d.set_item("code", code.as_str())?;
            d.set_item("message", message)?;
            let list = PyList::empty(py);
            for c in conflicts {
                list.append(conflict(py, c)?)?;
            }
            d.set_item("conflicts", list)?;
            d.set_item("rolled_back", rolled_back(py, back)?)?;
            d.set_item("before", value(py, before)?)?;
        }
        Event::NameTaken {
            name,
            rolled_back: back,
            before,
        } => {
            d.set_item("kind", "name_taken")?;
            d.set_item("name", &**name)?;
            d.set_item("rolled_back", rolled_back(py, back)?)?;
            d.set_item("before", value(py, before)?)?;
        }
        Event::TooOld {
            rolled_back: back,
            before,
        } => {
            d.set_item("kind", "too_old")?;
            d.set_item("rolled_back", rolled_back(py, back)?)?;
            d.set_item("before", value(py, before)?)?;
        }
        Event::Remote {
            seq,
            client_id,
            change_id,
            author_name,
            command,
            undo_of,
            reverts,
        } => {
            d.set_item("kind", "remote")?;
            d.set_item("seq", seq)?;
            d.set_item("client_id", &**client_id)?;
            d.set_item("change_id", &**change_id)?;
            d.set_item("author_name", author_name)?;
            d.set_item("command", &**command)?;
            d.set_item("undo_of", undo_of.as_deref())?;
            d.set_item("reverts", reverts)?;
        }
        Event::Reverted {
            request_id,
            ok,
            code,
            message,
        } => {
            d.set_item("kind", "reverted")?;
            d.set_item("request_id", request_id)?;
            d.set_item("ok", ok)?;
            d.set_item("code", code)?;
            d.set_item("message", message)?;
        }
    }
    Ok(d.into_any())
}

/// What one frame did: `{"apply", "send", "events", "other"}`. `before` is `live` as it was before
/// the frame, which the operations in `apply` start from.
pub fn outcome<'py>(py: Python<'py>, before: &Value, out: &Outcome) -> PyResult<Obj<'py>> {
    let d = PyDict::new(py);
    d.set_item("apply", ops(py, before, &out.apply)?)?;
    let send = PyList::empty(py);
    for msg in &out.send {
        send.append(frame(py, msg))?;
    }
    d.set_item("send", send)?;
    let events = PyList::empty(py);
    for e in &out.events {
        events.append(event(py, e)?)?;
    }
    d.set_item("events", events)?;
    match &out.other {
        Some(msg) => d.set_item("other", server_msg(py, msg)?)?,
        None => d.set_item("other", py.None())?,
    }
    Ok(d.into_any())
}

/// Read paths from Python, each checked as the server checks a path: 1 to `MAX_DEPTH` segments,
/// each 1 to `MAX_NAME` characters, never `$list` or the zero character; at most `max` distinct.
pub fn read_paths(reads: Vec<Vec<String>>, max: usize) -> PyResult<BTreeSet<Path>> {
    use oswx_core::limits::MAX_NAME;
    let mut out = BTreeSet::new();
    for p in reads {
        if p.is_empty() || p.len() > MAX_DEPTH {
            return Err(value_error(format!(
                "a read path must have 1 to {MAX_DEPTH} segments"
            )));
        }
        for s in &p {
            let n = s.chars().count();
            if n == 0 || n > MAX_NAME || s == "$list" {
                return Err(value_error(format!(
                    "a path segment must be 1 to {MAX_NAME} characters, and not $list"
                )));
            }
            no_zero(s)?;
        }
        out.insert(p.into_iter().map(Into::into).collect());
    }
    if out.len() > max {
        return Err(value_error(format!("at most {max} read paths")));
    }
    Ok(out)
}
