"""The openswx collaboration client engine (protocol 2), compiled from the Rust crate oswx-core.

Documents are plain data: dicts, lists, str, int (64-bit signed), float (finite), bool and None. A
list of dicts that all carry a string ``id`` is a keyed list: its items are matched by id, and
paths go through it by id, never by index. Operations and events are dicts; frames are bytes.

A value the server would refuse raises ``ValueError`` and leaves the engine as it was. Saved state
that cannot be read raises ``RuntimeError``, and so does an internal error, after which the engine
refuses every call (load it again from saved state).

An ``Engine`` may be used from several threads, but calls must not overlap: hold one lock around
each call. An overlapping call raises ``RuntimeError``.
"""

from typing import Any, Literal, TypedDict

PROTOCOL_VERSION: int
"""The protocol the engine speaks (2)."""

Document = dict[str, Any]
Path = list[str]

class SetOp(TypedDict):
    op: Literal["set"]
    path: Path
    value: Any

class UnsetOp(TypedDict):
    op: Literal["unset"]
    path: Path

class InsertOp(TypedDict):
    op: Literal["insert"]
    list: Path
    item: dict[str, Any]
    pos: str
    index: int | None
    """Where the item is in the list once this operation is applied (operations apply in order)."""

class RemoveOp(TypedDict):
    op: Literal["remove"]
    list: Path
    id: str

class MoveOp(TypedDict):
    op: Literal["move"]
    list: Path
    id: str
    pos: str
    index: int | None
    """Where the item is in the list once this operation is applied (operations apply in order)."""

Op = SetOp | UnsetOp | InsertOp | RemoveOp | MoveOp

class RolledBack(TypedDict):
    change_id: str
    command: str
    offline: bool
    at_ms: int

class Conflict(TypedDict):
    path: Path
    seq: int
    by: str
    kind: Literal["written", "removed", "read", "locked"]

class WelcomeEvent(TypedDict):
    kind: Literal["welcome"]
    replaced: bool
    read_only: bool

class AcceptedEvent(TypedDict):
    kind: Literal["accepted"]
    change_id: str
    seq: int

class RefusedEvent(TypedDict):
    kind: Literal["refused"]
    change_id: str
    code: str
    message: str
    conflicts: list[Conflict]
    rolled_back: list[RolledBack]
    before: Document

class NameTakenEvent(TypedDict):
    kind: Literal["name_taken"]
    name: str
    rolled_back: list[RolledBack]
    before: Document

class TooOldEvent(TypedDict):
    kind: Literal["too_old"]
    rolled_back: list[RolledBack]
    before: Document

class RemoteEvent(TypedDict):
    kind: Literal["remote"]
    seq: int
    client_id: str
    change_id: str
    author_name: str
    command: str
    undo_of: str | None
    reverts: int | None

class RevertedEvent(TypedDict):
    kind: Literal["reverted"]
    request_id: str
    ok: bool
    code: str | None
    message: str | None

Event = (
    WelcomeEvent
    | AcceptedEvent
    | RefusedEvent
    | NameTakenEvent
    | TooOldEvent
    | RemoteEvent
    | RevertedEvent
)

class Outcome(TypedDict):
    apply: list[Op]
    """Turns what the open document showed before the frame into the new ``live()``, in order."""
    send: list[bytes]
    """Frames to send, in order."""
    events: list[Event]
    other: dict[str, Any] | None
    """A message the engine does not own (presence, drafts, peers, locks, errors, ...), as a dict
    with its ``t``; and the welcome, without its ``content`` and ``changes``."""

class Engine:
    """One client's view of one document."""

    def __init__(self, client_id: str, doc: Document, seq: int) -> None:
        """An engine on ``doc`` as of ``seq``. ``client_id`` is ``<user id>.<client id>``."""

    @staticmethod
    def load(snapshot: bytes, tail: list[bytes]) -> Engine:
        """The engine ``snapshot`` (from ``save``) was saved from, with the records of the local
        changes made since, oldest first. Records the snapshot already covers are skipped."""

    @property
    def client_id(self) -> str: ...
    @property
    def seq(self) -> int:
        """The seq of the last server message processed."""
    @property
    def pending_count(self) -> int:
        """How many of this client's changes wait for the server's answer."""
    @property
    def has_pending(self) -> bool:
        """Whether any change of this client still waits for its answer."""

    def live(self) -> Document:
        """What the user sees: the confirmed document with the pending changes applied."""

    def confirmed(self) -> Document:
        """The document as of the last server message processed."""

    def local_change(
        self,
        after: Document,
        reads: list[list[str]],
        change_id: str,
        command: str,
        offline: bool,
        at_ms: int,
    ) -> tuple[bytes | None, bytes] | None:
        """The change that turns ``live()`` into ``after``, as ``(frame, record)``; ``None`` when
        nothing differs. Write ``record`` durably before sending ``frame``. ``frame`` is ``None``
        when the change waits behind others; it goes out later in an ``Outcome``'s ``send``. A
        change that would need more than 10,000 operations sets the top-level keys it touches
        whole; ``ValueError`` if even that is too many."""

    def undo(
        self, change_id: str, offline: bool, at_ms: int
    ) -> tuple[list[Op], bytes | None, bytes] | None:
        """Undoes the newest change nobody has undone: ``(ops, frame, record)``, ``ops`` to apply
        to the open document; ``None`` when there is nothing to undo."""

    def redo(
        self, change_id: str, offline: bool, at_ms: int
    ) -> tuple[list[Op], bytes | None, bytes] | None:
        """Takes back the newest undo; the same shape as ``undo``."""

    def receive(self, frame: bytes) -> Outcome:
        """Handles one frame from the server. ``ValueError`` when it is not a server message."""

    def hello(self, token: str, format_version: int | None, app: str) -> bytes:
        """The ``hello`` frame that opens a connection. Errors never include the token."""

    def resends(self) -> list[bytes]:
        """Every pending change as first sent, oldest first, at most 1,000."""

    def save(self) -> bytes:
        """The state, for a snapshot."""

def encode_client(msg: dict[str, Any]) -> bytes:
    """A presence, draft, lock, revert, rebuild report or ping message as a frame, checked as the
    server reads it (``ValueError`` otherwise). ``hello`` and ``change`` come from the engine."""

def decode_server(frame: bytes) -> dict[str, Any]:
    """A server frame as a dict with its ``t`` (document values in their wire form)."""
