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
made = engine.local_change(doc_after, reads=[], change_id=new_id(), command="Extrude",
                           offline=False, at_ms=now_ms())
if made:
    frame, record = made
    journal.append(record)      # durably, before the frame goes out
    if frame is not None:       # None: it waits behind other changes and goes out later
        ws.send(frame)

# For each frame from the server:
out = engine.receive(frame)
apply_to_open_document(out["apply"])
for f in out["send"]:
    ws.send(f)
for event in out["events"]:
    ...                         # welcome, accepted, refused, name_taken, too_old, remote, reverted
if out["other"]:
    ...                         # presence, drafts, peers, locks, the welcome's peers and role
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
zero character, keys that are not strings, integers outside 64 bits, nesting deeper than 64, ids and commands longer than the protocol allows. Saved state that cannot
be read raises `RuntimeError`.

## Threads

An `Engine` can be called from several threads, but never from two at once: hold one lock around each
call. An overlapping call raises `RuntimeError` instead of corrupting the engine.

## Building

```bash
cd crates/core-py
python -m venv .venv
.venv/bin/pip install maturin pytest msgpack     # .venv/Scripts/ on Windows
.venv/bin/maturin develop
.venv/bin/pytest tests
```

The wheel is abi3: one build serves CPython 3.11 and every later version.
