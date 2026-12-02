# openswx-collab-core

The client side of the [openswx](https://github.com/DukeOfCheese/openswx) collaboration protocol
(version 2), for Python 3.11 and later: the sync engine of the Rust crate `oswx-core`, compiled. The
openswx-collab server judges every change by the same rules, so a client using this package and the
server agree on what each answer means.

The engine is sans-I/O. It never opens a socket, reads a clock or makes an id: the app passes in the
document after each command, frames from the server, change ids and times, and gets back frames to
send, operations to apply to its open document, and events to show.

```python
from openswx_collab_core import Engine, encode_client

engine = Engine("user-1.install-abc123", doc, 0)
ws.send(engine.hello(token, format_version=3, app="openswx 1.0"))

# After a command changed the document:
with lock:
    made = engine.local_change(doc_after, reads=[], change_id=new_id(), command="Extrude",
                               offline=False, at_ms=now_ms())
    if made:
        frame, record = made
        journal.append_and_fsync(record)   # before the frame goes out
        if frame is not None:              # None: do not send; it goes out in a later "send"
            ws.send(frame)

# For each frame from the server:
with lock:
    out = engine.receive(frame)
    apply_to_open_document(out["apply"])
    for f in out["send"]:
        ws.send(f)
    for event in out["events"]:
        ...    # welcome, accepted, refused, name_taken, too_old, remote, reverted, desync
    if out["other"]:
        ...    # presence, drafts, peers, locks, the welcome's peers and role

# When the connection drops:
with lock:
    engine.disconnected()
```

`engine.save()` is a snapshot; `Engine.load(snapshot, records)` brings the engine back with the local
changes made since (each `local_change`, `undo` and `redo` record), which go out again after the next
welcome with their original ids.

## Documents and operations

Documents are plain data (dict, list, str, int, float, bool, None). A list of dicts that all carry a
string `id` is a keyed list: the engine matches its items by id, and paths go through it by id. (When two
items share an id it is a plain list, replaced whole.) An
operation is a dict: `set` (`path`, `value`), `unset` (`path`), `insert` (`list`, `item`, `pos`,
`index`), `remove` (`list`, `id`), `move` (`list`, `id`, `pos`, `index`). `index` is where the item is
in the list once the operation is applied; operations apply in order.

What the server would refuse raises `ValueError` before anything changes: NaN or infinity, bytes, the
zero character, keys that are not strings, integers outside 64 bits, nesting deeper than 64, ids and
commands longer than the protocol allows, and a change (or an undo or redo) whose frame would be over
8 MiB or hold more than 1,000,000 values.

## Contract for the app

The engine keeps the sync rules; the app keeps its side of them, or changes are lost, or resent after the
user was told they were undone.

1. **A rollback is saved before it is shown.** After any event that rolls changes back (`refused`,
   `name_taken`, `too_old`) and after `discard_pending()`, write the snapshot (`engine.save()`) durably
   *before* telling the user or keeping a copy of `before`. A restart from an older snapshot brings those
   changes back as pending and resends them, and the server may then take a change the user was told is
   undone. A `name_taken` event carries the `list` (`features`, `components` or `mates`) and the `name`
   that clashed in it: rename in that list. A `refused` event is not always the server's answer: one
   with the code `stale` can come with no answer yet, right after a `remote` event in the same outcome
   (or after a `welcome` event carrying the whole document), when another client's change made the
   refusal certain (it wrote a value this change also writes, as one value: a component's `ref`). Its
   `before` is then `live` before that remote change, and the server's own answer, later, adds nothing.
2. **Durable writes, in order.** Append each record (from `local_change`, `undo`, `redo`) to the records
   file and fsync it before the command returns to the user and before its frame is sent. Write a
   snapshot durably (write a temporary file, fsync it, rename it over the old one) before truncating the
   records file.
3. **`after` is what the user sees.** The document passed to `local_change` must be `live()` with this
   command's edit applied, read and diffed under the same lock as `receive` and applying its `apply`
   operations. If a remote change is applied between reading the document and calling `local_change`,
   the new change silently reverts it. The same trap waits in a refused change's `before`: when the
   refusal came early (rule 1), `before` predates the remote change that doomed it, so a change remade
   wholesale from `before` (`live()` replaced by it, or by its diff) reverts that remote change. Re-apply
   the user's intent to `live()` as it now is instead.
4. **Connection drops and held frames.** Call `disconnected()` when the connection drops. A `frame` of
   `None` (from `local_change`, `undo` or `redo`) means *do not send*: the change comes out of a later
   `receive` outcome's `send` (the next welcome's, or when answers free room).
5. **`desync`.** The engine could not follow the server (operations that do not apply, or a seq that
   skips one). It keeps the pending changes and ignores the server's changes and answers until the next
   welcome. Reconnect: the next `hello` carries no `last_seq`, so the server sends the whole document and
   the pending changes are rebased on it.
6. **Read-only.** A `welcome` event with `read_only: true` means nothing is sent: pending changes (the
   event's `pending` says how many) and new ones are held. Show that. To give them up, call
   `discard_pending()`, which returns `live()` as it was and what was rolled back, so the app can keep a
   copy (after saving the snapshot, rule 1). It also serves for a change that never gets an answer.
7. **Errors.** `ValueError`: a value the server would refuse, or a change too large; nothing changed.
   `StateVersionError` (a `RuntimeError`): the saved state was written by a newer version; keep it, never
   delete it in answer, and update. Other unreadable saved state: `RuntimeError`. `EngineStopped` (a
   `RuntimeError`): an internal error stopped the engine; every later call raises it too; load it again
   from saved state. A call that overlaps another raises plain `RuntimeError` (see Threads). The messages
   of these exceptions carry no document content, but Rust's default panic hook prints a panic's message
   and location to stderr when one happens.

8. **Re-applying an edit, and the undo buttons.** `diff(old, new)` returns the operations that take one
   document to another, in the same plain form `receive` returns in `apply`, so the app applies them with
   the code that applies those (for example to bring a refused edit back onto the open document, but
   not for an early `stale`, whose `before` predates a remote change: rules 1 and 3). It
   needs no engine and raises `ValueError` for what `local_change` refuses. It, like `local_change`,
   leaves the per-user paths of `PROTECTED` alone on both sides (`rollback`, `mate_counter`,
   `explode.active`, ...): the app keeps them locally, and the server refuses a change that writes one. `engine.can_undo` and
   `engine.can_redo` say whether `undo()` or `redo()` would make a change now; read them under the same
   lock to enable or disable the commands.
9. **Upgrading a cloud document's format.** A `welcome` event with `upgradable: true` (it comes with
   `read_only: true`) means the app speaks a newer format than the document. When `engine.can_upgrade`
   (nothing pending), migrate `live()` to the new format and call
   `upgrade(doc, format_version, change_id, command)`, `format_version` being the one the `hello` gave
   and `doc`'s top-level `version`; it returns `(frame, record)` as `local_change` does, and the frame goes
   out although the document is read-only. Its `accepted` event ends read-only. A refusal (`stale`, when
   someone changed the document meanwhile) rolls it back like any change; make it again on the document
   as it now is. Other clients are closed by the server (4403) when an upgrade lands: reconnect, and a
   client whose format is now older is welcomed read-only. The upgrade clears the undo history.

## Threads

An `Engine` can be called from several threads, but never from two at once: hold one lock around each
call (the same lock as in rule 3). An overlapping call raises `RuntimeError` instead of corrupting the
engine.

## Building

```bash
cd crates/core-py
python -m venv .venv
.venv/bin/pip install maturin pytest msgpack     # .venv/Scripts/ on Windows
.venv/bin/maturin develop
.venv/bin/pytest tests
```

The wheel is abi3: one build serves CPython 3.11 and every later version.
