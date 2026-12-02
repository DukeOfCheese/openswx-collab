"""The engine from Python: what openswx relies on, and what it must refuse.

Server frames are made with `msgpack` (the wire is MessagePack); the engine's own frames are read back
the same way.
"""

import copy
import threading

import msgpack
import pytest

import openswx_collab_core as core
from openswx_collab_core import Engine

CID = "u1.abcdefgh01"
OTHER = "u2.zyxwvuts99"
TOKEN = "s3cret-t0ken-never-shown"


def frame(**fields):
    return msgpack.packb(fields)


def unpack(data):
    return msgpack.unpackb(data)


def peer(client_id, name="Ann"):
    user, _ = client_id.split(".", 1)
    return {"client_id": client_id, "user_id": user, "name": name, "colour": "#ff0000"}


def welcome(seq, content=None, changes=None, read_only=False, format_version=None, upgradable=False):
    msg = {
        "t": "welcome",
        "seq": seq,
        "project_id": "p1",
        "role": "editor",
        "read_only": read_only or upgradable,
        "you": peer(CID),
        "peers": [peer(OTHER, "Bob")],
        "locks": [],
        "broken": {},
    }
    if content is not None:
        msg["content"] = content
    if changes is not None:
        msg["changes"] = changes
    if format_version is not None:
        msg["format_version"] = format_version
    if upgradable:
        msg["upgradable"] = True
    return msgpack.packb(msg)


def accepted(change_id, seq):
    return frame(t="change.accepted", change_id=change_id, seq=seq)


def rejected(change_id, code, message="no"):
    return frame(t="change.rejected", change_id=change_id, code=code, message=message, conflicts=[])


DOC = {"features": [], "properties": {"units": "mm"}}
SKETCH = {"id": CID + ".1", "name": "Sketch1", "type": "sketch"}


def after_sketch():
    doc = copy.deepcopy(DOC)
    doc["features"].append(dict(SKETCH))
    return doc


def welcomed():
    """An engine on DOC that has been welcomed at seq 0 (the welcome carries the document)."""
    e = Engine(CID, DOC, 0)
    e.receive(welcome(0, content=DOC))
    return e


# ------------------------------------------------------------------------------------- basics


def test_protocol_version_is_two():
    assert core.PROTOCOL_VERSION == 2


def test_a_new_engine_shows_its_document():
    e = Engine(CID, DOC, 5)
    assert e.seq == 5
    assert e.pending_count == 0
    assert e.client_id == CID
    assert e.live() == DOC
    assert e.confirmed() == DOC


def test_a_client_id_must_be_user_dot_client():
    for bad in ["nodot", "u1.short", "u1.has space!", ".abcdefgh01", "u1.abcdefgh01\x00"]:
        with pytest.raises(ValueError):
            Engine(bad, DOC, 0)


def test_a_document_must_be_a_map():
    with pytest.raises(ValueError):
        Engine(CID, [1, 2], 0)


# ---------------------------------------------------------------------------- local changes


def test_a_local_change_round_trip():
    e = welcomed()
    out = e.local_change(after_sketch(), [], "c1", "New sketch", False, 1000)
    assert out is not None
    sent, record = out
    assert isinstance(sent, bytes) and isinstance(record, bytes)
    msg = unpack(sent)
    assert msg["t"] == "change"
    assert msg["change_id"] == "c1"
    assert msg["base_seq"] == 0
    assert msg["command"] == "New sketch"
    assert [op["op"] for op in msg["ops"]] == ["insert"]
    assert msg["ops"][0]["list"] == ["features"]
    assert msg["ops"][0]["item"] == SKETCH
    assert e.pending_count == 1
    assert e.live() == after_sketch()
    assert e.confirmed() == DOC


def test_nothing_changed_is_none():
    e = welcomed()
    assert e.local_change(copy.deepcopy(DOC), [], "c1", "Nothing", False, 0) is None
    assert e.pending_count == 0


def test_a_change_before_the_welcome_waits_and_goes_out_with_it():
    e = Engine(CID, DOC, 0)
    sent, record = e.local_change(after_sketch(), [], "c1", "New sketch", True, 7)
    assert sent is None
    assert record
    out = e.receive(welcome(0, content=DOC))
    assert [unpack(f)["change_id"] for f in out["send"]] == ["c1"]


def test_reads_are_sent():
    e = welcomed()
    sent, _ = e.local_change(after_sketch(), [["properties", "units"]], "c1", "New sketch", False, 0)
    assert unpack(sent)["reads"] == [["properties", "units"]]


def test_an_accepted_answer_settles_the_change():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 1000)
    out = e.receive(accepted("c1", 1))
    assert out["events"] == [{"kind": "accepted", "change_id": "c1", "seq": 1}]
    assert out["apply"] == []
    assert out["send"] == []
    assert out["other"] is None
    assert e.pending_count == 0
    assert e.seq == 1
    assert e.confirmed() == after_sketch()


def test_a_refusal_rolls_the_change_back():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 1000)
    out = e.receive(rejected("c1", "stale", "someone got there first"))
    [ev] = out["events"]
    assert ev["kind"] == "refused"
    assert ev["change_id"] == "c1"
    assert ev["code"] == "stale"
    assert ev["message"] == "someone got there first"
    assert ev["conflicts"] == []
    assert ev["before"] == after_sketch()
    assert ev["rolled_back"] == [
        {"change_id": "c1", "command": "New sketch", "offline": False, "at_ms": 1000}
    ]
    assert out["apply"] == [{"op": "remove", "list": ["features"], "id": SKETCH["id"]}]
    assert e.pending_count == 0
    assert e.live() == DOC


def test_a_refusal_lists_its_conflicts():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    conflict = {"path": ["features"], "seq": 3, "by": OTHER, "kind": "written"}
    out = e.receive(
        frame(t="change.rejected", change_id="c1", code="stale", message="", conflicts=[conflict])
    )
    assert out["events"][0]["conflicts"] == [conflict]


def test_a_name_taken_refusal():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    out = e.receive(rejected("c1", "name_taken", "Sketch1"))
    [ev] = out["events"]
    assert ev["kind"] == "name_taken"
    assert ev["list"] == "features"
    assert ev["name"] == "Sketch1"
    assert ev["before"] == after_sketch()
    assert [r["change_id"] for r in ev["rolled_back"]] == ["c1"]


def test_name_taken_carries_the_frames_list():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    data = frame(
        t="change.rejected",
        change_id="c1",
        code="name_taken",
        message="the name Part1 is taken",
        conflicts=[],
        list="components",
    )
    assert core.decode_server(data)["list"] == "components"
    out = e.receive(data)
    [ev] = out["events"]
    assert ev["kind"] == "name_taken"
    assert ev["list"] == "components"
    assert ev["name"] == "Part1"


def test_too_old():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    out = e.receive(rejected("c1", "too_old"))
    [ev] = out["events"]
    assert ev["kind"] == "too_old"
    assert ev["before"] == after_sketch()
    assert [r["change_id"] for r in ev["rolled_back"]] == ["c1"]


# ----------------------------------------------------------------------- others and the welcome


def test_the_welcome_comes_back_without_its_content():
    e = Engine(CID, {}, 0)
    out = e.receive(welcome(4, content=DOC))
    assert out["events"] == [
        {"kind": "welcome", "replaced": True, "read_only": False, "upgradable": False, "pending": 0}
    ]
    other = out["other"]
    assert other["t"] == "welcome"
    assert other["role"] == "editor"
    assert other["you"]["client_id"] == CID
    assert [p["client_id"] for p in other["peers"]] == [OTHER]
    assert "content" not in other and "changes" not in other
    assert e.seq == 4
    assert e.live() == DOC


def test_someone_elses_change():
    e = welcomed()
    op = {"op": "set", "path": ["properties", "units"], "value": "in"}
    out = e.receive(
        frame(
            t="change",
            seq=1,
            client_id=OTHER,
            author="u2",
            author_name="Bob",
            change_id="x1",
            ops=[op],
            command="Units",
        )
    )
    assert out["apply"] == [op]
    assert out["events"] == [
        {
            "kind": "remote",
            "seq": 1,
            "client_id": OTHER,
            "change_id": "x1",
            "author_name": "Bob",
            "command": "Units",
            "undo_of": None,
            "reverts": None,
        }
    ]
    assert e.live()["properties"]["units"] == "in"
    assert e.seq == 1


def pinned(name, document, seq):
    """An assembly with one component, k2, named `name` and pinned to `document` at `seq`."""
    ref = {"document": document, "seq": seq}
    return {"components": [{"id": "k2", "name": name, "ref": ref}]}


def test_a_re_pin_doomed_by_someone_elses_is_refused_before_the_server_answers():
    start = pinned("Bracket1", "p1", 2)
    e = Engine(CID, start, 0)
    e.receive(welcome(0))
    # Mine: another state of the same part (only ref/seq). Theirs, first at the server: the
    # same seq of another part (only ref/document). The server will refuse mine `stale`.
    mine = pinned("Bracket1", "p1", 3)
    e.local_change(mine, [], "c1", "Re-pin", False, 1000)
    theirs = pinned("Bracket1", "p2", 2)
    ops = core.diff(start, theirs)
    assert ops == [{"op": "set", "path": ["components", "k2", "ref", "document"], "value": "p2"}]
    out = e.receive(remote(1, ops))

    # `remote`, then `refused` with no server answer; `before` is `live` before their change.
    assert [ev["kind"] for ev in out["events"]] == ["remote", "refused"]
    assert out["events"][0]["change_id"] == "x1"
    ev = out["events"][1]
    assert ev["change_id"] == "c1"
    assert ev["code"] == "stale"
    assert ev["conflicts"] == [
        {"path": ["components", "k2", "ref"], "seq": 1, "by": OTHER, "kind": "written"}
    ]
    assert [r["change_id"] for r in ev["rolled_back"]] == ["c1"]
    assert ev["before"] == mine
    # `live` shows their pin, never p2 at 3, which nobody chose.
    assert e.live() == theirs
    assert e.pending_count == 0
    # Remade wholesale from `before`, the change would revert theirs (rule 3): re-apply the
    # intent to the document as it is instead.
    assert core.diff(e.live(), ev["before"]) == [
        {"op": "set", "path": ["components", "k2", "ref", "document"], "value": "p1"},
        {"op": "set", "path": ["components", "k2", "ref", "seq"], "value": 3},
    ]

    # The server's own `stale` comes later and adds nothing.
    later = e.receive(rejected("c1", "stale"))
    assert later["events"] == [] and later["apply"] == []
    assert e.live() == theirs


def test_presence_is_handed_back():
    e = welcomed()
    out = e.receive(frame(t="presence", client_id=OTHER, data={"sel": ["f1"]}))
    assert out["other"] == {"t": "presence", "client_id": OTHER, "data": {"sel": ["f1"]}}
    assert out["events"] == [] and out["apply"] == []


def test_a_revert_result():
    e = welcomed()
    out = e.receive(
        frame(t="change.revert.result", request_id="r1", ok=False, ops=[], code="stale", message="x")
    )
    assert out["events"] == [
        {"kind": "reverted", "request_id": "r1", "ok": False, "code": "stale", "message": "x"}
    ]


def test_a_frame_that_is_not_a_message_is_refused_and_the_engine_carries_on():
    e = welcomed()
    for bad in [b"", b"\xc1", frame(t="nonsense"), frame(t="change.accepted", change_id="c1")]:
        with pytest.raises(ValueError):
            e.receive(bad)
    assert e.local_change(after_sketch(), [], "c1", "New sketch", False, 0) is not None


# ------------------------------------------------------------------------------- undo, redo


def test_undo_and_redo():
    origin = {"id": "o", "name": "Origin"}
    start = {**DOC, "features": [origin]}
    e = welcomed()
    e.local_change(start, [], "c0", "Origin", False, 0)
    e.receive(accepted("c0", 1))
    e.local_change({**DOC, "features": [origin, SKETCH]}, [], "c1", "New sketch", False, 0)
    ops, sent, record = e.undo("u1", False, 5)
    assert ops == [{"op": "remove", "list": ["features"], "id": SKETCH["id"]}]
    msg = unpack(sent)
    assert msg["change_id"] == "u1" and msg["undo_of"] == "c1"
    assert record
    assert e.live() == start
    ops, sent, _ = e.redo("r1", False, 6)
    [op] = ops
    assert op["op"] == "insert"
    assert op["list"] == ["features"]
    assert op["item"] == SKETCH
    assert op["index"] == 1
    assert isinstance(op["pos"], str)
    assert unpack(sent)["undo_of"] == "u1"
    assert e.live() == {**DOC, "features": [origin, SKETCH]}


def test_undoing_the_first_item_of_a_list_empties_it():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    ops, _, _ = e.undo("u1", False, 5)
    assert ops == [{"op": "set", "path": ["features"], "value": []}]
    assert e.live() == DOC


def test_nothing_to_undo_is_none():
    e = welcomed()
    assert e.undo("u1", False, 0) is None
    assert e.redo("r1", False, 0) is None


def test_ops_carry_the_index_an_item_lands_at():
    e = welcomed()
    a = {"id": CID + ".a", "name": "A"}
    b = {"id": CID + ".b", "name": "B"}
    c = {"id": CID + ".c", "name": "C"}
    e.local_change({**DOC, "features": [a, b, c]}, [], "c1", "Three", False, 0)
    e.local_change({**DOC, "features": [c, a, b]}, [], "c2", "Move C", False, 0)
    ops, _, _ = e.undo("u1", False, 0)
    [move] = ops
    assert move["op"] == "move" and move["id"] == c["id"] and move["index"] == 2
    assert e.live()["features"] == [a, b, c]


# --------------------------------------------------------------------------- saving, loading


def test_save_and_load_keep_the_pending_change():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 1000)
    loaded = Engine.load(e.save(), [])
    assert loaded.pending_count == 1
    assert loaded.live() == after_sketch()
    assert loaded.confirmed() == DOC
    assert [unpack(f)["change_id"] for f in loaded.resends()] == ["c1"]
    out = loaded.receive(accepted("c1", 1))
    assert out["events"][0]["kind"] == "accepted"
    assert loaded.pending_count == 0


def test_a_tail_of_records_is_replayed_on_a_snapshot():
    e = welcomed()
    snapshot = e.save()
    _, record = e.local_change(after_sketch(), [], "c1", "New sketch", False, 1000)
    loaded = Engine.load(snapshot, [record])
    assert loaded.pending_count == 1
    assert loaded.live() == after_sketch()
    assert unpack(loaded.resends()[0]) == unpack(e.resends()[0])


def test_state_that_cannot_load_is_a_runtime_error():
    for bad in [b"", b"garbage", msgpack.packb({"v": 99})]:
        with pytest.raises(RuntimeError):
            Engine.load(bad, [])
    good = welcomed().save()
    with pytest.raises(RuntimeError):
        Engine.load(good, [b"not a record"])


# -------------------------------------------------------------------------------- the hello


def test_hello():
    e = Engine(CID, DOC, 0)
    msg = unpack(e.hello(TOKEN, 3, "openswx 1.0"))
    assert msg["t"] == "hello"
    assert msg["protocol"] == 2
    assert msg["token"] == TOKEN
    assert msg["client_id"] == "abcdefgh01"
    assert msg["format_version"] == 3
    assert msg["app"] == "openswx 1.0"
    assert msg.get("last_seq") is None
    e.receive(welcome(9, content=DOC))
    msg = unpack(e.hello(TOKEN, None, "openswx 1.0"))
    assert msg["last_seq"] == 9
    assert msg.get("format_version") is None


def test_the_token_is_never_shown():
    e = Engine(CID, DOC, 0)
    e.hello(TOKEN, 3, "openswx")
    assert TOKEN not in repr(e)
    assert TOKEN.encode() not in e.save()
    for token, app in [(TOKEN * 30, "openswx"), (TOKEN + "\x00", "openswx"), (TOKEN, "a" * 101)]:
        with pytest.raises(ValueError) as info:
            e.hello(token, None, app)
        assert TOKEN not in str(info.value)
        assert TOKEN not in repr(info.value)
    with pytest.raises(ValueError):
        e.hello("", None, "openswx")


# ------------------------------------------------------------------------- module functions


def test_encode_client():
    for msg in [
        {"t": "presence", "data": {"selection": ["f1"], "camera": [0.5, 1.0]}},
        {"t": "draft", "data": None},
        {"t": "lock.acquire", "request_id": "q1", "paths": [["features", "f1"]]},
        {"t": "lock.release", "paths": [["features", "f1"]]},
        {"t": "change.revert", "request_id": "q2", "seq": 4},
        {"t": "rebuild.report", "seq": 4, "errors": {"f1": "bad sketch"}},
        {"t": "ping"},
    ]:
        assert unpack(core.encode_client(msg))["t"] == msg["t"]
    assert unpack(core.encode_client({"t": "presence", "data": {"a": 1}})) == {
        "t": "presence",
        "data": {"a": 1},
    }


def test_encode_client_refuses_what_the_server_would():
    for bad in [
        {"t": "presence", "data": {"x": float("nan")}},
        {"t": "presence", "data": {"x": b"raw"}},
        {"t": "presence", "data": [1]},
        {"t": "nonsense"},
        {"t": "lock.acquire", "request_id": "q", "paths": [[]]},
        {"t": "hello", "protocol": 2, "token": "x", "client_id": "abcdefgh01"},
        {
            "t": "change",
            "change_id": "c1",
            "base_seq": 0,
            "ops": [{"op": "unset", "path": ["x"]}],
        },
        {1: "t"},
        [1, 2],
    ]:
        with pytest.raises(ValueError):
            core.encode_client(bad)


def test_decode_server():
    assert core.decode_server(accepted("c1", 3)) == {"t": "change.accepted", "change_id": "c1", "seq": 3}
    with pytest.raises(ValueError):
        core.decode_server(b"\x00")


# ------------------------------------------------------------- hostile values (Review Focus 5)


def deep(n):
    """A map nested `n` maps deep, counting the outermost."""
    doc = {}
    inner = doc
    for _ in range(n - 1):
        inner["a"] = {}
        inner = inner["a"]
    return doc


def cyclic():
    x = []
    x.append(x)
    return {"x": x}


HOSTILE = [
    ("nan", {"x": float("nan")}),
    ("infinity", {"x": float("inf")}),
    ("bytes", {"x": b"\x00"}),
    ("bytearray", {"x": bytearray(b"ab")}),
    ("65 deep", deep(65)),
    ("cycle", cyclic()),
    ("zero character", {"x": "a\x00b"}),
    ("zero character in a key", {"a\x00": 1}),
    ("integer key", {1: "x"}),
    ("integer too large", {"x": 2**63}),
    ("integer too small", {"x": -(2**63) - 1}),
    ("lone surrogate", {"x": "\ud800"}),
    ("set", {"x": {1, 2}}),
    ("object", {"x": object()}),
    ("not a map", [1, 2]),
    ("key too long", {"k" * 201: 1}),
    ("the keyed-list key", {"$list": 1}),
]


@pytest.mark.parametrize("name,doc", HOSTILE, ids=[h[0] for h in HOSTILE])
def test_a_refused_value_raises_value_error_and_the_engine_carries_on(name, doc):
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    with pytest.raises(ValueError):
        e.local_change(doc, [], "c2", "Bad", False, 0)
    assert e.pending_count == 1
    assert e.live() == after_sketch()
    more = after_sketch()
    more["properties"]["units"] = "in"
    assert e.local_change(more, [], "c3", "Units", False, 0) is not None
    assert e.pending_count == 2


def test_a_list_that_repeats_an_id_is_a_plain_list():
    twice = [{"id": "a", "n": 1}, {"id": "a", "n": 2}]
    e = Engine(CID, {"features": twice}, 0)
    e.receive(welcome(0, content={"features": twice}))
    assert e.live() == {"features": twice}
    changed = [{"id": "a", "n": 1}, {"id": "a", "n": 3}]
    sent, _ = e.local_change({"features": changed}, [], "c1", "Edit", False, 0)
    assert unpack(sent)["ops"] == [{"op": "set", "path": ["features"], "value": changed}]
    assert e.live() == {"features": changed}


def test_a_change_over_ten_thousand_ops_replaces_the_keys_it_touches_whole():
    def doc(v):
        return {"features": [{"id": f"f{i}", "v": v} for i in range(10_001)], "a": v, "b": 0}

    e = Engine(CID, doc(0), 0)
    out = e.local_change(doc(1), [], "c1", "Big", False, 0)
    assert out is not None
    _, record = out
    loaded = Engine.load(Engine(CID, doc(0), 0).save(), [record])
    [change] = [unpack(f) for f in loaded.resends()]
    assert sorted(op["path"][0] for op in change["ops"]) == ["a", "features"]
    assert all(op["op"] == "set" for op in change["ops"])
    assert e.live() == doc(1)


def test_a_change_too_large_even_whole_is_refused():
    e = Engine(CID, {f"k{i}": 0 for i in range(10_001)}, 0)
    with pytest.raises(ValueError, match="more than 10000 operations"):
        e.local_change({f"k{i}": 1 for i in range(10_001)}, [], "c1", "Big", False, 0)
    assert e.pending_count == 0


def test_too_deep_says_so():
    e = welcomed()
    with pytest.raises(ValueError, match="deeper than 64"):
        e.local_change(deep(65), [], "c1", "Bad", False, 0)


def test_64_deep_is_fine():
    e = welcomed()
    assert e.local_change(deep(64), [], "c1", "Deep", False, 0) is not None


def test_floats_and_large_integers_that_fit_are_kept():
    e = welcomed()
    doc = {**DOC, "x": 2**63 - 1, "y": -(2**63), "z": 0.1, "w": True, "n": None}
    e.local_change(doc, [], "c1", "Values", False, 0)
    assert e.live() == doc
    assert type(e.live()["w"]) is bool


@pytest.mark.parametrize(
    "change_id,command,reads",
    [
        ("", "ok", []),
        ("c" * 65, "ok", []),
        ("c\x00", "ok", []),
        ("c1", "x" * 201, []),
        ("c1", "ok\x00", []),
        ("c1", "ok", [[]]),
        ("c1", "ok", [["a"] * 65]),
        ("c1", "ok", [["$list"]]),
        ("c1", "ok", [[""]]),
        ("c1", "ok", [[f"a{i}"] for i in range(1001)]),
        ("c1", "ok", "features"),
    ],
)
def test_a_change_the_server_would_refuse_to_read_is_refused_first(change_id, command, reads):
    e = welcomed()
    with pytest.raises((ValueError, TypeError)):
        e.local_change(after_sketch(), reads, change_id, command, False, 0)
    assert e.pending_count == 0
    assert e.live() == DOC


def test_undo_ids_are_checked_too():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    with pytest.raises(ValueError):
        e.undo("u" * 65, False, 0)
    assert e.live() == after_sketch()


# ---------------------------------------------------------------------------------- threads


def test_calls_from_another_thread_under_a_lock():
    e = welcomed()
    lock = threading.Lock()
    errors = []

    def network():
        try:
            for seq in range(1, 51):
                op = {"op": "set", "path": ["properties", "n"], "value": seq}
                f = frame(
                    t="change",
                    seq=seq,
                    client_id=OTHER,
                    author="u2",
                    author_name="Bob",
                    change_id=f"x{seq}",
                    ops=[op],
                    command="n",
                )
                with lock:
                    e.receive(f)
        except Exception as exc:  # pragma: no cover - reported below
            errors.append(exc)

    t = threading.Thread(target=network)
    t.start()
    for i in range(50):
        with lock:
            doc = e.live()
            doc.setdefault("mine", {})[str(i)] = i
            e.local_change(doc, [], f"c{i}", "mine", False, i)
    t.join()
    assert errors == []
    assert e.seq == 50
    assert e.live()["properties"]["n"] == 50
    assert len(e.live()["mine"]) == 50


# ------------------------------------------------------------------------------ desync


def remote(seq, ops, change_id=None):
    return frame(
        t="change",
        seq=seq,
        client_id=OTHER,
        author="u2",
        author_name="Bob",
        change_id=change_id or f"x{seq}",
        ops=ops,
        command="edit",
    )


NOT_APPLYING = [{"op": "remove", "list": ["nowhere"], "id": "x"}]
UNITS_IN = [{"op": "set", "path": ["properties", "units"], "value": "in"}]


def desynced(e, out, live):
    """After a desync: the event, the pending changes kept, no last_seq, nothing sent, and the
    server's frames ignored until the next welcome; the engine still takes local changes."""
    assert [ev["kind"] for ev in out["events"]].count("desync") == 1
    [ev] = [ev for ev in out["events"] if ev["kind"] == "desync"]
    assert isinstance(ev["reason"], str) and ev["reason"]
    assert out["apply"] == [] and out["send"] == []
    assert e.live() == live
    assert unpack(e.hello(TOKEN, None, "openswx")).get("last_seq") is None
    ignored = e.receive(remote(e.seq + 1, UNITS_IN))
    assert ignored["events"] == [] and ignored["apply"] == []
    more = copy.deepcopy(live)
    more["properties"]["late"] = 1
    sent, record = e.local_change(more, [], "late", "Late", False, 0)
    assert sent is None and record


def recovers(e, seq, content):
    pending = [unpack(f)["change_id"] for f in e.resends()]
    out = e.receive(welcome(seq, content=content))
    assert out["events"][0]["kind"] == "welcome"
    assert out["events"][0]["replaced"] is True
    assert [unpack(f)["change_id"] for f in out["send"]] == pending
    assert e.confirmed() == content
    assert e.seq == seq
    assert unpack(e.hello(TOKEN, None, "openswx"))["last_seq"] == seq
    out = e.receive(remote(seq + 1, UNITS_IN))
    assert out["events"][0]["kind"] == "remote"
    assert e.confirmed()["properties"]["units"] == "in"


def test_a_remote_change_that_does_not_apply_is_a_desync():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    out = e.receive(remote(1, NOT_APPLYING))
    desynced(e, out, after_sketch())
    assert e.seq == 0
    assert e.pending_count == 2
    recovers(e, 3, DOC)
    assert e.live()["features"] == [SKETCH]
    assert e.live()["properties"]["late"] == 1


def test_an_accepted_that_skips_a_seq_is_a_desync():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    out = e.receive(accepted("c1", 5))
    assert all(ev["kind"] != "accepted" for ev in out["events"])
    desynced(e, out, after_sketch())
    assert e.receive(accepted("c1", 1))["events"] == []
    # (A welcome's content is in the wire form, so this one holds no keyed list.)
    recovers(e, 5, {"features": [], "properties": {"units": "cm"}})
    # The resend is answered with its old seq (the server had it): it only leaves the queue.
    out = e.receive(accepted("c1", 5))
    assert out["events"] == [{"kind": "accepted", "change_id": "c1", "seq": 5}]
    assert e.pending_count == 1  # the change made while desynced


def test_a_revert_result_with_bad_ops_is_a_desync():
    e = welcomed()
    out = e.receive(frame(t="change.revert.result", request_id="r1", ok=True, seq=1, ops=NOT_APPLYING))
    assert [ev["kind"] for ev in out["events"]] == ["desync", "reverted"]
    desynced(e, out, DOC)
    recovers(e, 1, DOC)


def test_a_desynced_engine_saved_and_loaded_asks_for_the_whole_document():
    e = welcomed()
    e.receive(remote(2, UNITS_IN))
    loaded = Engine.load(e.save(), [])
    assert unpack(loaded.hello(TOKEN, None, "openswx")).get("last_seq") is None


# ----------------------------------------------------------------------------- size limits


def test_a_change_over_eight_mib_is_refused():
    e = welcomed()
    big = copy.deepcopy(DOC)
    big["blob"] = "x" * (8 * 1024 * 1024)
    with pytest.raises(ValueError, match="too large"):
        e.local_change(big, [], "c1", "Big", False, 0)
    assert e.pending_count == 0
    assert e.live() == DOC
    assert e.undo("u1", False, 0) is None


def test_a_change_of_more_than_a_million_values_is_refused():
    e = welcomed()
    many = copy.deepcopy(DOC)
    many["values"] = list(range(1_000_000))
    with pytest.raises(ValueError, match="too large"):
        e.local_change(many, [], "c1", "Many", False, 0)
    assert e.pending_count == 0


def test_an_undo_too_large_to_send_is_refused():
    start = {**DOC, "blob": "x" * (8 * 1024 * 1024)}
    e = Engine(CID, start, 0)
    e.receive(welcome(0, content=start))
    e.local_change({**DOC, "blob": ""}, [], "c1", "Clear", False, 0)
    with pytest.raises(ValueError, match="too large"):
        e.undo("u1", False, 0)
    assert e.pending_count == 1
    assert e.live()["blob"] == ""


# ------------------------------------------------------------------- read-only, discarding


def test_a_read_only_welcome_holds_the_changes():
    e = Engine(CID, DOC, 0)
    e.local_change(after_sketch(), [], "c1", "New sketch", True, 1)
    out = e.receive(welcome(0, content=DOC, read_only=True))
    assert out["send"] == []
    assert out["events"] == [
        {"kind": "welcome", "replaced": True, "read_only": True, "upgradable": False, "pending": 1}
    ]
    more = after_sketch()
    more["properties"]["units"] = "in"
    sent, _ = e.local_change(more, [], "c2", "Units", False, 2)
    assert sent is None
    out = e.receive(welcome(0, content=DOC))
    assert [unpack(f)["change_id"] for f in out["send"]] == ["c1", "c2"]


def test_discard_pending_gives_up_every_pending_change():
    e = Engine(CID, DOC, 0)
    assert e.discard_pending() is None
    e.local_change(after_sketch(), [], "c1", "New sketch", True, 1)
    more = after_sketch()
    more["properties"]["units"] = "in"
    e.local_change(more, [], "c2", "Units", True, 2)
    e.receive(welcome(0, content=DOC, read_only=True))
    before, rolled_back = e.discard_pending()
    assert before == more
    assert rolled_back == [
        {"change_id": "c1", "command": "New sketch", "offline": True, "at_ms": 1},
        {"change_id": "c2", "command": "Units", "offline": True, "at_ms": 2},
    ]
    assert e.live() == DOC
    assert e.pending_count == 0 and not e.has_pending
    assert e.undo("u1", False, 0) is None
    assert e.discard_pending() is None
    assert Engine.load(e.save(), []).pending_count == 0


def test_a_discarded_change_that_went_out_is_settled_by_its_answer():
    e = welcomed()
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    e.discard_pending()
    assert e.live() == DOC
    assert e.has_pending
    out = e.receive(accepted("c1", 1))
    assert out["events"] == [{"kind": "accepted", "change_id": "c1", "seq": 1}]
    assert e.live() == after_sketch()
    assert not e.has_pending


# ---------------------------------------------------------------------------- disconnected


def test_after_disconnected_frames_wait_for_the_welcome():
    e = welcomed()
    e.receive(remote(1, UNITS_IN))
    e.disconnected()
    doc = e.live()
    doc["features"].append(dict(SKETCH))
    sent, record = e.local_change(doc, [], "c1", "New sketch", True, 0)
    assert sent is None and record
    assert unpack(e.hello(TOKEN, None, "openswx"))["last_seq"] == 1
    out = e.receive(welcome(1, changes=[]))
    assert [unpack(f)["change_id"] for f in out["send"]] == ["c1"]


def test_a_loaded_engine_sends_nothing_before_its_welcome():
    e = welcomed()
    loaded = Engine.load(e.save(), [])
    sent, _ = loaded.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    assert sent is None
    out = loaded.receive(welcome(0, changes=[]))
    assert [unpack(f)["change_id"] for f in out["send"]] == ["c1"]


# ---------------------------------------------------------------------------------- errors


def test_the_error_types():
    assert issubclass(core.EngineStopped, RuntimeError)
    assert issubclass(core.StateVersionError, RuntimeError)
    assert core.EngineStopped is not core.StateVersionError


def test_state_from_a_newer_version_is_a_state_version_error():
    with pytest.raises(core.StateVersionError):
        Engine.load(msgpack.packb({"v": 99}), [])
    good = welcomed().save()
    with pytest.raises(core.StateVersionError):
        Engine.load(good, [msgpack.packb({"v": 2, "kind": "edit"})])
    # Damaged state is not that error: an app may treat the two differently.
    with pytest.raises(RuntimeError) as info:
        Engine.load(b"garbage", [])
    assert not isinstance(info.value, core.StateVersionError)


@pytest.mark.parametrize("bad", ["nodot", "u1.short", "u1.has space!", ".abcdefgh01"])
def test_a_snapshot_with_a_bad_client_id_is_refused(bad):
    state = msgpack.unpackb(welcomed().save())
    state["client_id"] = bad
    with pytest.raises(RuntimeError, match="malformed"):
        Engine.load(msgpack.packb(state), [])


# ---------------------------------------------------------------- diff, can_undo, can_redo


def apply_ops(doc, ops):
    """What an app does with `receive`'s `apply` (and so with `diff`): plain lists, `index` places."""
    doc = copy.deepcopy(doc)

    def walk(path):
        node = doc
        for seg in path:
            if isinstance(node, list):
                node = next(i for i in node if i["id"] == seg)
            else:
                node = node[seg]
        return node

    for op in ops:
        kind = op["op"]
        if kind == "set":
            *parent, key = op["path"]
            container = walk(parent)
            if isinstance(container, list):
                member = next(i for i in container if i["id"] == key)
                member.clear()
                member.update(op["value"])
            else:
                container[key] = op["value"]
        elif kind == "unset":
            *parent, key = op["path"]
            del walk(parent)[key]
        elif kind == "insert":
            walk(op["list"]).insert(op["index"], copy.deepcopy(op["item"]))
        elif kind == "remove":
            items = walk(op["list"])
            items[:] = [i for i in items if i["id"] != op["id"]]
        elif kind == "move":
            items = walk(op["list"])
            member = next(i for i in items if i["id"] == op["id"])
            items.remove(member)
            items.insert(op["index"], member)
        else:
            raise AssertionError(kind)
    return doc


def item(name, **extra):
    return {"id": name, "name": name, **extra}


def test_diff_takes_one_document_to_the_other():
    old = {
        "features": [item("a"), item("b"), item("c", params={"x": 1})],
        "properties": {"units": "mm", "nested": {"deep": {"k": 1}}},
    }
    new = {
        "features": [item("c", params={"x": 2}), item("a"), item("d")],
        "properties": {"units": "in", "nested": {"deep": {"k": 2, "j": 3}}},
    }
    ops = core.diff(old, new)
    assert {"insert", "remove"} <= {op["op"] for op in ops}
    assert apply_ops(old, ops) == new


def test_diff_moves_a_keyed_item():
    old = {"features": [item("a"), item("b"), item("c")]}
    new = {"features": [item("c"), item("a"), item("b")]}
    ops = core.diff(old, new)
    assert [op["op"] for op in ops] == ["move"]
    assert ops[0]["id"] == "c" and ops[0]["index"] == 0
    assert apply_ops(old, ops) == new


def test_diff_of_equal_documents_is_empty():
    assert core.diff(DOC, copy.deepcopy(DOC)) == []
    assert core.diff(after_sketch(), after_sketch()) == []


def test_diff_leaves_its_arguments_alone():
    old, new = copy.deepcopy(DOC), after_sketch()
    core.diff(old, new)
    assert old == DOC and new == after_sketch()


@pytest.mark.parametrize("name,bad", HOSTILE, ids=[h[0] for h in HOSTILE])
def test_diff_refuses_what_local_change_refuses(name, bad):
    with pytest.raises(ValueError):
        core.diff(DOC, bad)
    with pytest.raises(ValueError):
        core.diff(bad, DOC)


def test_protected_lists_the_per_user_paths():
    assert ("mate_counter",) in core.PROTECTED
    assert ("large_assembly_mode",) in core.PROTECTED
    assert ("active_alternate_position",) in core.PROTECTED
    assert ("rollback",) in core.PROTECTED
    assert ("explode", "active") in core.PROTECTED


def test_diff_leaves_per_user_paths_alone():
    old = {"explode": {"steps": [], "active": False}, "mate_counter": 1}
    new = {"explode": {"steps": [], "active": True}, "mate_counter": 9}
    assert core.diff(old, new) == []


def test_a_change_of_only_per_user_keys_makes_no_change():
    e = welcomed()
    after = {**e.live(), "large_assembly_mode": True, "mate_counter": 3}
    assert e.local_change(after, [], "c1", "edit", False, 1) is None
    assert e.pending_count == 0


def test_can_undo_and_can_redo_follow_the_history():
    e = welcomed()
    assert (e.can_undo, e.can_redo) == (False, False)
    e.local_change(after_sketch(), [], "c1", "New sketch", False, 0)
    assert (e.can_undo, e.can_redo) == (True, False)
    e.undo("u1", False, 1)
    assert (e.can_undo, e.can_redo) == (False, True)
    e.redo("r1", False, 2)
    assert (e.can_undo, e.can_redo) == (True, False)


def test_can_undo_is_false_once_what_the_change_touched_is_gone():
    e = welcomed()
    e.local_change({**DOC, "properties": {"units": "in"}}, [], "c1", "Units", False, 0)
    e.receive(accepted("c1", 1))
    assert e.can_undo
    e.receive(
        frame(
            t="change",
            seq=2,
            client_id=OTHER,
            author="u2",
            author_name="Bob",
            change_id="x1",
            ops=[{"op": "unset", "path": ["properties"]}],
            command="Clear",
        )
    )
    assert e.live() == {"features": []}
    assert not e.can_undo
    assert e.undo("u2", False, 3) is None


# ----------------------------------------------------------------------------------- upgrade

V2 = {"version": 2, "features": [], "properties": {"units": "mm"}}
V3 = {"version": 3, "features": [], "properties": {"units": "mm"}, "migrated": True}


def offered():
    """An engine welcomed read-only on V2 at seq 4, offered the upgrade."""
    e = Engine(CID, V2, 4)
    out = e.receive(welcome(4, content=V2, format_version=2, upgradable=True))
    assert out["events"] == [
        {"kind": "welcome", "replaced": True, "read_only": True, "upgradable": True, "pending": 0}
    ]
    assert out["other"]["format_version"] == 2 and out["other"]["upgradable"] is True
    return e


def test_an_upgrade_goes_out_and_its_acceptance_ends_read_only():
    e = offered()
    assert e.read_only and e.can_upgrade
    sent, record = e.upgrade(V3, 3, "up1", "Upgrade")
    msg = unpack(sent)
    assert msg["t"] == "change" and msg["format_version"] == 3 and msg["base_seq"] == 4
    assert isinstance(record, bytes) and record
    assert e.live() == V3
    assert not e.can_upgrade
    out = e.receive(accepted("up1", 5))
    assert out["events"] == [{"kind": "accepted", "change_id": "up1", "seq": 5}]
    assert not e.read_only
    assert e.confirmed() == V3
    sent, _ = e.local_change({**V3, "properties": {"units": "in"}}, [], "c1", "Units", False, 0)
    assert sent is not None


def test_an_upgrade_is_refused_unless_offered_and_with_nothing_pending():
    e = Engine(CID, V2, 4)
    e.receive(welcome(4, content=V2))
    assert not e.can_upgrade
    with pytest.raises(ValueError, match="did not offer"):
        e.upgrade(V3, 3, "up1", "Upgrade")
    e = Engine(CID, V2, 4)
    e.local_change({**V2, "properties": {"units": "in"}}, [], "c1", "Units", True, 0)
    e.receive(welcome(4, content=V2, format_version=2, upgradable=True))
    with pytest.raises(ValueError, match="wait for the server"):
        e.upgrade(V3, 3, "up1", "Upgrade")
    assert e.pending_count == 1


def test_an_upgraded_document_must_carry_its_version():
    e = offered()
    for doc, version in [(V3, 4), ({**V3, "version": "3"}, 3), ({**V3, "version": 2}, 2), (V3, 0)]:
        with pytest.raises(ValueError, match="version"):
            e.upgrade(doc, version, "up1", "Upgrade")
    with pytest.raises(ValueError):
        e.upgrade(V3, 3, "", "Upgrade")
    assert e.can_upgrade and e.live() == V2


def test_an_upgrades_format_version_must_be_a_plain_int_in_range():
    e = offered()
    # A bool is an int in Python (True == 1); too big for 64 bits, or for the wire; not an int.
    for version in [True, False, 2**63, -(2**63) - 1, 2**31, 3.0, "3", None]:
        with pytest.raises(ValueError, match="format_version"):
            e.upgrade({**V3, "version": 1}, version, "up1", "Upgrade")
    assert e.can_upgrade and e.live() == V2
    sent, _ = e.upgrade(V3, 3, "up1", "Upgrade")
    assert sent is not None


def test_a_stale_upgrade_is_rolled_back_and_may_be_made_again():
    e = offered()
    e.upgrade(V3, 3, "up1", "Upgrade")
    out = e.receive(rejected("up1", "stale"))
    assert out["events"][0]["kind"] == "refused" and out["events"][0]["code"] == "stale"
    assert e.read_only and e.live() == V2
    e.receive(welcome(4, changes=[], format_version=2, upgradable=True))
    sent, _ = e.upgrade(V3, 3, "up2", "Upgrade")
    assert unpack(sent)["change_id"] == "up2"


def test_an_upgrade_survives_a_restart():
    e = offered()
    snapshot = e.save()
    sent, record = e.upgrade(V3, 3, "up1", "Upgrade")
    back = Engine.load(snapshot, [record])
    assert back.pending_count == 1 and back.live() == V3
    out = back.receive(welcome(4, changes=[], format_version=2, upgradable=True))
    assert out["send"] == [sent]
    back.receive(accepted("up1", 5))
    assert not back.read_only
