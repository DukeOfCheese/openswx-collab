//! The Python bindings: `oswx_core::client::Engine` as `openswx_collab_core.Engine`, with the wire
//! helpers openswx needs for the messages the engine does not own.
//!
//! Every value from Python goes through `convert`, which refuses what the server would, so a bad
//! value is a `ValueError` and never a change the server cannot read. Nothing panics across the
//! boundary: each entry point catches a panic and raises an exception whose message carries no
//! detail. (Rust's default panic hook still prints the panic's message and location to stderr
//! before it is caught; an app that must not show document content there, should a panic message
//! hold some, captures or silences stderr.) An engine that panicked mid-change may be
//! inconsistent, so it raises `EngineStopped` then and on every later call; the app loads it again
//! from its saved state. Saved state written by a newer version raises `StateVersionError`, which
//! the app must not answer by deleting that state.
//!
//! Threads: an `Engine` may be used from several threads (openswx calls it from its network thread
//! and its command thread), but the caller must serialise the calls, for example with one lock held
//! around each. A call that overlaps another raises plain `RuntimeError` (PyO3's borrow check)
//! rather than corrupting the engine. The calls hold the interpreter while they run; each is quick.

use std::panic::{AssertUnwindSafe, catch_unwind};

use oswx_core::client::{LocalChange, StateError};
use oswx_core::limits::MAX_CHANGE_ID;
use oswx_core::wire::{
    MAX_APP, MAX_CLIENT_ID, MAX_COMMAND, MAX_FORMAT_VERSION, MAX_READS, MAX_TOKEN, MAX_USER_ID,
    MIN_CLIENT_ID, SMALL_FRAME,
};
use oswx_core::{
    ClientMsg, Engine, Op, PROTECTED, PROTECTED_PATHS, PROTOCOL_VERSION, Value, decode_client,
    decode_server,
};
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use pyo3::types::{PyBool, PyBytes, PyInt, PyList, PyString};

mod convert;

create_exception!(
    openswx_collab_core,
    EngineStopped,
    PyRuntimeError,
    "The engine stopped after an internal error: load it again from saved state."
);
create_exception!(
    openswx_collab_core,
    StateVersionError,
    PyRuntimeError,
    "The saved state was written by a newer version of openswx-collab-core: keep it (do not \
     delete it), and update."
);

use convert::{no_zero, value_error};

/// What a panic is reported as.
const PANICKED: &str = "internal error in openswx_collab_core";
/// What a call that panicked on an engine, and every later call on it, raises (`EngineStopped`).
const UNUSABLE: &str =
    "this engine stopped after an internal error: load it again from saved state";

/// Runs `f`, turning a panic into `RuntimeError`.
fn guarded<T>(f: impl FnOnce() -> PyResult<T>) -> PyResult<T> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| Err(PyRuntimeError::new_err(PANICKED)))
}

/// One client's view of one document: `oswx_core::client::Engine`, for Python.
#[pyclass(module = "openswx_collab_core", name = "Engine")]
struct PyEngine {
    engine: Engine,
    /// A call panicked: the engine may be half way through a change.
    stopped: bool,
}

impl PyEngine {
    /// Runs `f` on the engine; a panic stops the engine for good.
    fn with<T>(&mut self, f: impl FnOnce(&mut Engine) -> PyResult<T>) -> PyResult<T> {
        if self.stopped {
            return Err(EngineStopped::new_err(UNUSABLE));
        }
        let engine = &mut self.engine;
        match catch_unwind(AssertUnwindSafe(|| f(engine))) {
            Ok(out) => out,
            Err(_) => {
                self.stopped = true;
                Err(EngineStopped::new_err(UNUSABLE))
            }
        }
    }

    /// Runs `f` on the engine without changing it.
    fn read<T>(&self, f: impl FnOnce(&Engine) -> PyResult<T>) -> PyResult<T> {
        if self.stopped {
            return Err(EngineStopped::new_err(UNUSABLE));
        }
        guarded(|| f(&self.engine))
    }
}

/// `s` is `min..=max` characters without the zero character, else a `ValueError` naming `what`
/// (never the value).
fn length(s: &str, what: &str, min: usize, max: usize) -> PyResult<()> {
    let n = s.chars().count();
    if n < min || n > max {
        return Err(value_error(format!(
            "{what} must be {min} to {max} characters"
        )));
    }
    no_zero(s)
}

/// A `format_version` argument: an `int` (not a `bool`) from 1 to `MAX_FORMAT_VERSION`, else
/// `ValueError` (never `OverflowError` or `TypeError`).
fn format_version_arg(obj: &Bound<'_, PyAny>) -> PyResult<i64> {
    let refused = || {
        value_error(format!(
            "format_version must be an integer from 1 to {MAX_FORMAT_VERSION}"
        ))
    };
    if obj.is_instance_of::<PyBool>() || !obj.is_instance_of::<PyInt>() {
        return Err(refused());
    }
    let n: i64 = obj.extract().map_err(|_| refused())?;
    if !(1..=MAX_FORMAT_VERSION).contains(&n) {
        return Err(refused());
    }
    Ok(n)
}

/// A change id the server reads: 1 to `MAX_CHANGE_ID` characters.
fn check_change_id(id: &str) -> PyResult<()> {
    length(id, "a change id", 1, MAX_CHANGE_ID)
}

/// `<user id>.<client id>`: a user id without a dot and a hello's `client_id` (letters, digits, `_`
/// and `-`).
fn check_client_id(id: &str) -> PyResult<()> {
    let Some((user, client)) = id.split_once('.') else {
        return Err(value_error("a client id is <user id>.<client id>"));
    };
    length(user, "a user id", 1, MAX_USER_ID)?;
    length(client, "a client id", MIN_CLIENT_ID, MAX_CLIENT_ID)?;
    if !client
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(value_error(
            "a client id may only hold letters, digits, _ and -",
        ));
    }
    Ok(())
}

/// What `local_change` returns: `(frame, record)`.
type Made<'py> = (Option<Bound<'py, PyBytes>>, Bound<'py, PyBytes>);

/// A local change as `(frame, record)`; `frame` is `None` while it waits to go out.
fn local<'py>(py: Python<'py>, change: &LocalChange) -> Made<'py> {
    (
        change.frame.as_ref().map(|f| convert::frame(py, f)),
        PyBytes::new(py, &change.record),
    )
}

/// What `undo` and `redo` return: `(ops, frame, record)`.
type TakenBack<'py> = (
    Bound<'py, PyList>,
    Option<Bound<'py, PyBytes>>,
    Bound<'py, PyBytes>,
);

fn taken_back<'py>(
    py: Python<'py>,
    before: &Value,
    made: Option<(Vec<Op>, LocalChange)>,
) -> PyResult<Option<TakenBack<'py>>> {
    let Some((ops, change)) = made else {
        return Ok(None);
    };
    let ops = convert::ops(py, before, &ops)?;
    let (frame, record) = local(py, &change);
    Ok(Some((ops, frame, record)))
}

#[pymethods]
impl PyEngine {
    /// An engine on `doc` (a dict) as of `seq`. `client_id` is `<user id>.<client id>`, as the
    /// welcome's `you.client_id`.
    #[new]
    fn new(client_id: &str, doc: &Bound<'_, PyAny>, seq: u64) -> PyResult<PyEngine> {
        guarded(|| {
            check_client_id(client_id)?;
            let doc = Value::from_plain(&convert::document(doc)?).map_err(value_error)?;
            if !matches!(doc, Value::Map(_)) {
                return Err(value_error("a document must be a map"));
            }
            Ok(PyEngine {
                engine: Engine::new(client_id, doc, seq),
                stopped: false,
            })
        })
    }

    /// The engine a snapshot (`save`) was saved from, with the records of the local changes made
    /// since (each `local_change`, `undo` and `redo` record, oldest first). `StateVersionError`
    /// when they were written by a newer version, `RuntimeError` when they cannot be read
    /// otherwise (a client id the constructor would refuse among it).
    #[staticmethod]
    #[pyo3(signature = (snapshot, tail))]
    fn load(py: Python<'_>, snapshot: &[u8], tail: Vec<Bound<'_, PyBytes>>) -> PyResult<PyEngine> {
        guarded(|| {
            let tail: Vec<&[u8]> = tail.iter().map(|b| b.as_bytes()).collect();
            let engine = Engine::load_with_tail(snapshot, &tail).map_err(|e| match e {
                StateError::Version(_) => StateVersionError::new_err(e.to_string()),
                StateError::Malformed(_) => PyRuntimeError::new_err(e.to_string()),
            })?;
            check_client_id(engine.client_id()).map_err(|e| {
                PyRuntimeError::new_err(format!("the saved state is malformed: {}", e.value(py)))
            })?;
            Ok(PyEngine {
                engine,
                stopped: false,
            })
        })
    }

    /// This client's id, `<user id>.<client id>`.
    #[getter]
    fn client_id(&self) -> PyResult<String> {
        self.read(|e| Ok(e.client_id().to_owned()))
    }

    /// The seq of the last server message processed.
    #[getter]
    fn seq(&self) -> PyResult<u64> {
        self.read(|e| Ok(e.seq()))
    }

    /// How many of this client's changes wait for the server's answer.
    #[getter]
    fn pending_count(&self) -> PyResult<usize> {
        self.read(|e| Ok(e.pending_count()))
    }

    /// Whether any change of this client still waits for its answer (pending, or rolled back with
    /// a refused one while its own answer is still to come).
    #[getter]
    fn has_pending(&self) -> PyResult<bool> {
        self.read(|e| Ok(e.has_pending()))
    }

    /// What the user sees: the confirmed document with the pending changes applied, as a dict.
    fn live<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.read(|e| convert::value(py, e.live()))
    }

    /// The document as of the last server message processed, as a dict.
    fn confirmed<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.read(|e| convert::value(py, e.confirmed()))
    }

    /// Makes the change that turns `live()` into `after`: `None` when nothing differs, else
    /// `(frame, record)`. Write `record` durably before sending `frame`; `frame` is `None` when the
    /// change has to wait (it goes out later in `receive`'s `send`). `ValueError` when the change
    /// would be too large to send (over 8 MiB, or more values than a frame may hold).
    #[allow(clippy::too_many_arguments)]
    fn local_change<'py>(
        &mut self,
        py: Python<'py>,
        after: &Bound<'py, PyAny>,
        reads: Vec<Vec<String>>,
        change_id: &str,
        command: &str,
        offline: bool,
        at_ms: i64,
    ) -> PyResult<Option<Made<'py>>> {
        self.with(|e| {
            check_change_id(change_id)?;
            length(command, "a command", 0, MAX_COMMAND)?;
            let reads = convert::read_paths(reads, MAX_READS)?;
            let after = convert::document(after)?;
            let made = e
                .local_change(&after, reads, change_id, command, offline, at_ms)
                .map_err(value_error)?;
            Ok(made.map(|c| local(py, &c)))
        })
    }

    /// Moves the document to a newer format: `doc` is `live()` as the app migrated it, whose
    /// top-level `version` is `format_version` (the one the app's `hello` gave). Allowed only while
    /// `can_upgrade` (the last welcome said `upgradable` and nothing is pending), else
    /// `ValueError`. Returns `(frame, record)` as `local_change` does; `frame` goes out although
    /// the document is read-only, and its acceptance ends read-only. It clears the undo history.
    fn upgrade<'py>(
        &mut self,
        py: Python<'py>,
        doc: &Bound<'py, PyAny>,
        format_version: &Bound<'py, PyAny>,
        change_id: &str,
        command: &str,
    ) -> PyResult<Made<'py>> {
        let format_version = format_version_arg(format_version)?;
        self.with(|e| {
            check_change_id(change_id)?;
            length(command, "a command", 0, MAX_COMMAND)?;
            let doc = Value::from_plain(&convert::document(doc)?).map_err(value_error)?;
            let made = e
                .upgrade(doc, format_version, change_id, command)
                .map_err(value_error)?;
            Ok(local(py, &made))
        })
    }

    /// Whether `upgrade()` may be called now: the last welcome said `upgradable` and nothing of
    /// this client waits for an answer.
    #[getter]
    fn can_upgrade(&self) -> PyResult<bool> {
        self.read(|e| Ok(e.can_upgrade()))
    }

    /// Whether the last welcome said the client may only look (until its own upgrade, if any, is
    /// accepted).
    #[getter]
    fn read_only(&self) -> PyResult<bool> {
        self.read(|e| Ok(e.read_only()))
    }

    /// Undoes the newest change nobody has undone: `None` when there is none, else
    /// `(ops, frame, record)`, `ops` to apply to the open document.
    fn undo<'py>(
        &mut self,
        py: Python<'py>,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> PyResult<Option<TakenBack<'py>>> {
        self.with(|e| {
            check_change_id(change_id)?;
            let before = e.live().clone();
            let made = e.undo(change_id, offline, at_ms).map_err(value_error)?;
            taken_back(py, &before, made)
        })
    }

    /// Takes back the newest undo; the same shape as `undo`.
    fn redo<'py>(
        &mut self,
        py: Python<'py>,
        change_id: &str,
        offline: bool,
        at_ms: i64,
    ) -> PyResult<Option<TakenBack<'py>>> {
        self.with(|e| {
            check_change_id(change_id)?;
            let before = e.live().clone();
            let made = e.redo(change_id, offline, at_ms).map_err(value_error)?;
            taken_back(py, &before, made)
        })
    }

    /// Whether `undo()` would make a change now.
    #[getter]
    fn can_undo(&self) -> PyResult<bool> {
        self.read(|e| Ok(e.can_undo()))
    }

    /// Whether `redo()` would make a change now.
    #[getter]
    fn can_redo(&self) -> PyResult<bool> {
        self.read(|e| Ok(e.can_redo()))
    }

    /// The connection dropped: a change made from now on comes back with `frame` `None` and goes
    /// out with the next welcome's `send`. The next `hello` still catches up from the seq reached.
    fn disconnected(&mut self) -> PyResult<()> {
        self.with(|e| {
            e.disconnected();
            Ok(())
        })
    }

    /// Gives up every pending change at once, newest first: `None` when nothing is pending, else
    /// `(before, rolled_back)`, `before` being `live()` as it was (keep a copy of it if the user
    /// may want the work back) and `rolled_back` the changes taken out, oldest first. Write a
    /// snapshot (`save`) durably before telling the user. Read `live()` for the document now.
    fn discard_pending<'py>(
        &mut self,
        py: Python<'py>,
    ) -> PyResult<Option<(Bound<'py, PyAny>, Bound<'py, PyAny>)>> {
        self.with(|e| match e.discard_pending() {
            None => Ok(None),
            Some((before, rolled_back)) => Ok(Some((
                convert::value(py, &before)?,
                convert::rolled_back(py, &rolled_back)?,
            ))),
        })
    }

    /// Handles one frame from the server: `{"apply": [op], "send": [bytes], "events": [event],
    /// "other": dict | None}`. `ValueError` when the frame is not a server message.
    fn receive<'py>(&mut self, py: Python<'py>, frame: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        self.with(|e| {
            let msg = decode_server(frame).map_err(value_error)?;
            let before = e.live().clone();
            let out = e.receive(msg);
            convert::outcome(py, &before, &out)
        })
    }

    /// The `hello` frame that opens a connection: `last_seq` is the seq reached once a welcome was
    /// processed. The token is never part of an error message.
    fn hello<'py>(
        &self,
        py: Python<'py>,
        token: &Bound<'py, PyString>,
        format_version: Option<i64>,
        app: &str,
    ) -> PyResult<Bound<'py, PyBytes>> {
        self.read(|e| {
            let Ok(token) = token.to_str() else {
                return Err(value_error("the token is not valid Unicode"));
            };
            let n = token.chars().count();
            if n == 0 || n > MAX_TOKEN || token.contains('\0') {
                return Err(value_error(format!(
                    "the token must be 1 to {MAX_TOKEN} characters, without the zero character"
                )));
            }
            length(app, "app", 0, MAX_APP)?;
            let client = e
                .client_id()
                .split_once('.')
                .map_or(e.client_id(), |(_, client)| client);
            let msg = ClientMsg::Hello {
                protocol: PROTOCOL_VERSION,
                token: token.to_owned(),
                client_id: client.to_owned(),
                format_version,
                last_seq: e.hello_last_seq(),
                app: Some(app.to_owned()),
            };
            Ok(convert::frame(py, &msg))
        })
    }

    /// Every pending change as it was first sent (same `change_id`, `base_seq`, `depends`), oldest
    /// first, at most 1,000. The `send` of a welcome's `receive` already holds them.
    fn resends<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyBytes>>> {
        self.read(|e| Ok(e.resends().iter().map(|m| convert::frame(py, m)).collect()))
    }

    /// The state as bytes, for a snapshot (`load`).
    fn save<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        self.read(|e| Ok(PyBytes::new(py, &e.save())))
    }

    fn __repr__(&self) -> String {
        format!(
            "Engine(client_id={:?}, seq={}, pending_count={})",
            self.engine.client_id(),
            self.engine.seq(),
            self.engine.pending_count()
        )
    }
}

/// A client message (presence, draft, locks, revert, rebuild report, ping) as a frame, checked as
/// the server reads it: `ValueError` for anything it would refuse. `hello` and `change` are the
/// engine's to make.
#[pyfunction]
fn encode_client<'py>(py: Python<'py>, msg: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
    guarded(|| {
        // One level for the frame's own map around a message's data.
        let p = convert::to_plain(msg, oswx_core::limits::MAX_DEPTH + 1)?;
        let mut bytes = Vec::new();
        rmpv::encode::write_value(&mut bytes, &p).map_err(value_error)?;
        let msg = decode_client(&bytes, SMALL_FRAME).map_err(value_error)?;
        if matches!(msg, ClientMsg::Hello { .. } | ClientMsg::Change(_)) {
            return Err(PyValueError::new_err(
                "hello and change frames come from Engine.hello, local_change, undo and redo",
            ));
        }
        Ok(convert::frame(py, &msg))
    })
}

/// The operations that take the document `old` to `new`, in the form `Engine.receive` returns for
/// remote operations (so an app applies them as it applies those). `ValueError` for a value the
/// server would refuse, in either document.
#[pyfunction]
fn diff<'py>(
    py: Python<'py>,
    old: &Bound<'py, PyAny>,
    new: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyList>> {
    guarded(|| {
        let before = Value::from_plain(&convert::document(old)?).map_err(value_error)?;
        let after = convert::document(new)?;
        let ops = oswx_core::diff(&before, &after).map_err(value_error)?;
        convert::ops(py, &before, &ops)
    })
}

/// A server frame as a dict with its `t`; `ValueError` when it is not a server message. (Document
/// values in it are in their wire form.)
#[pyfunction]
#[pyo3(name = "decode_server")]
fn decode_server_frame<'py>(py: Python<'py>, frame: &[u8]) -> PyResult<Bound<'py, PyAny>> {
    guarded(|| {
        let msg = decode_server(frame).map_err(value_error)?;
        convert::server_msg(py, &msg)
    })
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("PROTOCOL_VERSION", PROTOCOL_VERSION)?;
    // Each protected key as a one-segment path, then the nested paths.
    let paths = PROTECTED
        .iter()
        .map(|k| vec![*k])
        .chain(PROTECTED_PATHS.iter().map(|p| p.to_vec()))
        .map(|p| PyTuple::new(m.py(), p))
        .collect::<PyResult<Vec<_>>>()?;
    m.add("PROTECTED", PyTuple::new(m.py(), paths)?)?;
    m.add("EngineStopped", m.py().get_type::<EngineStopped>())?;
    m.add("StateVersionError", m.py().get_type::<StateVersionError>())?;
    m.add_class::<PyEngine>()?;
    m.add_function(wrap_pyfunction!(encode_client, m)?)?;
    m.add_function(wrap_pyfunction!(decode_server_frame, m)?)?;
    m.add_function(wrap_pyfunction!(diff, m)?)?;
    Ok(())
}
