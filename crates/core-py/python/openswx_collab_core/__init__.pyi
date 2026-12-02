"""The openswx collaboration client engine (protocol 2), compiled from the Rust crate oswx-core.

Documents are plain data: dicts, lists, str, int (64-bit signed), float (finite), bool and None. A
list of dicts that all carry a string ``id`` is a keyed list: its items are matched by id, and
paths go through it by id, never by index. Operations and events are dicts; frames are bytes.

A value the server would refuse, or a change too large to send, raises ``ValueError`` and leaves
the engine as it was. Saved state written by a newer version raises ``StateVersionError`` (keep that
state: do not delete it); other saved state that cannot be read raises ``RuntimeError``. An internal
error raises ``EngineStopped``, then and on every later call (load the engine again from saved
state). ``StateVersionError`` and ``EngineStopped`` are subclasses of ``RuntimeError``.

An ``Engine`` may be used from several threads, but calls must not overlap: hold one lock around
each call (the same lock that guards reading the document and applying operations to it). An
overlapping call raises plain ``RuntimeError``.

The app's side of the contract (what it must do so that no change is lost or resent after the user
was told it was undone) is in the package README, "Contract for the app", and in the docstrings of
``Engine`` below.
"""

from typing import Any, Literal, TypedDict

PROTOCOL_VERSION: int
"""The protocol the engine speaks (2)."""

PROTECTED: tuple[tuple[str, ...], ...]
"""The paths a client never writes: each protected top-level key as a one-segment path, then the
nested ones (`("explode", "active")`). The per-user keys and `explode.active` are kept locally and never
come from the server; `next_id` and `counters` are kept by the server. `diff` and `local_change` leave
them alone, and the server refuses an operation that writes one."""

class EngineStopped(RuntimeError):
    """The engine stopped after an internal error and refuses every call: load it again from saved
    state (``Engine.load``)."""

class StateVersionError(RuntimeError):
    """The saved state was written by a newer version of this package. Keep it (never delete it in
    answer to this error) and update the package."""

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
    """The welcome carried the whole document."""
    read_only: bool
    """The client may only look. Nothing is sent until a welcome says otherwise: the pending
    changes are held. Show that; ``Engine.discard_pending`` gives them up."""
    upgradable: bool
    """The client may move the document to its newer format (``Engine.upgrade``), once nothing
    is pending. Only with ``read_only``."""
    pending: int
    """How many of this client's changes are pending once the welcome is handled."""

class AcceptedEvent(TypedDict):
    kind: Literal["accepted"]
    change_id: str
    seq: int

class RefusedEvent(TypedDict):
    """A change of this client was refused; it and what depended on it are rolled back.

    Usually the server's answer. It can also come with no answer yet, ``code`` ``stale``, right
    after a ``remote`` event in the same outcome (or after a ``welcome`` event carrying the whole
    document): another client's change made the refusal certain (it wrote a value this change
    also writes, as one value: a component's ``ref``). ``before`` is then ``live`` before that
    other change was applied, so it does not hold it: never remake the change wholesale from
    ``before`` (diffing the current document against it would revert the other change; see the
    README's rule 3). Re-apply the user's intent to ``live()`` as it now is. The server's own
    answer, when it comes, adds nothing."""

    kind: Literal["refused"]
    change_id: str
    code: str
    message: str
    conflicts: list[Conflict]
    rolled_back: list[RolledBack]
    before: Document
    """``live`` just before the rollback (before the other client's change, for an early
    ``stale``)."""

class NameTakenEvent(TypedDict):
    kind: Literal["name_taken"]
    list: str  # "features", "components" or "mates"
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

class DesyncEvent(TypedDict):
    kind: Literal["desync"]
    reason: str
    """What went wrong (operations that do not apply here, or a seq that skips one), without
    document content."""

Event = (
    WelcomeEvent
    | AcceptedEvent
    | RefusedEvent
    | NameTakenEvent
    | TooOldEvent
    | RemoteEvent
    | RevertedEvent
    | DesyncEvent
)
"""After an event that rolls changes back (``refused``, ``name_taken``, ``too_old``), write the
snapshot (``Engine.save``) durably before telling the user or keeping a copy of ``before``. After
``desync``, reconnect: the next ``hello`` asks for the whole document, and the engine ignores the
server's changes and answers until that welcome."""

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
    """One client's view of one document.

    Durability: append each record (``local_change``, ``undo``, ``redo``) to the records file and
    fsync it before the call that made it returns to the user, and before its frame is sent. Write a
    snapshot (``save``) durably (to a temporary file, fsync, rename) before truncating the records
    file, and after every event that rolls changes back (``refused``, ``name_taken``, ``too_old``,
    and ``discard_pending``) before telling the user, so that a restart never resends a change the
    user was told is undone.
    """

    def __init__(self, client_id: str, doc: Document, seq: int) -> None:
        """An engine on ``doc`` as of ``seq``. ``client_id`` is ``<user id>.<client id>``."""

    @staticmethod
    def load(snapshot: bytes, tail: list[bytes]) -> Engine:
        """The engine ``snapshot`` (from ``save``) was saved from, with the records of the local
        changes made since, oldest first. Records the snapshot already covers are skipped.
        ``StateVersionError`` when they were written by a newer version (keep them);
        ``RuntimeError`` when they cannot be read otherwise. Nothing counts as sent until the next
        welcome."""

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

    @property
    def read_only(self) -> bool:
        """Whether the last welcome said the client may only look (until its own upgrade, if it
        makes one, is accepted)."""
    @property
    def can_upgrade(self) -> bool:
        """Whether ``upgrade`` may be called now: the last welcome said ``upgradable`` and nothing
        of this client waits for an answer."""

    @property
    def can_undo(self) -> bool:
        """Whether ``undo`` would make a change now (an entry whose inverse still applies)."""
    @property
    def can_redo(self) -> bool:
        """Whether ``redo`` would make a change now."""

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
        nothing differs.

        ``after`` must be the document as the user sees it: ``live()`` with this command's edit
        applied, read and diffed under the same lock as ``receive`` and applying its operations.
        Otherwise a remote change applied in between is silently reverted by this change.

        Append ``record`` to the records file and fsync it before sending ``frame`` and before
        returning to the user. ``frame`` is ``None`` when it must not be sent now (no welcome on
        this connection, the connection dropped, the document is read-only, or it waits behind
        others): do not send anything; it comes out of a later ``receive``'s ``send``.

        A change that would need more than 10,000 operations sets the top-level keys it touches
        whole; ``ValueError`` if even that is too many, or if the change would be over 8 MiB or
        hold more than 1,000,000 values. Nothing is recorded then."""

    def undo(
        self, change_id: str, offline: bool, at_ms: int
    ) -> tuple[list[Op], bytes | None, bytes] | None:
        """Undoes the newest change nobody has undone: ``(ops, frame, record)``, ``ops`` to apply
        to the open document; ``None`` when there is nothing to undo. ``record`` and ``frame`` as
        for ``local_change``; ``ValueError`` (nothing changes) when the undo would be too large to
        send."""

    def redo(
        self, change_id: str, offline: bool, at_ms: int
    ) -> tuple[list[Op], bytes | None, bytes] | None:
        """Takes back the newest undo; the same shape as ``undo``."""

    def upgrade(
        self, doc: Document, format_version: int, change_id: str, command: str
    ) -> tuple[bytes | None, bytes]:
        """Moves the document to a newer format: ``doc`` is ``live()`` as the app migrated it,
        whose top-level ``version`` is ``format_version`` (the one the app's ``hello`` gave).
        Allowed only while ``can_upgrade``, else ``ValueError``; ``ValueError`` too when
        ``format_version`` is not an ``int`` (a ``bool`` is not) from 1 to 2**31 - 1, or ``doc``'s
        version is not ``format_version`` or not newer than ``live()``'s. ``(frame, record)`` as
        for ``local_change``: the frame goes out although the document is read-only, and its
        acceptance ends read-only. A refusal rolls it back (an event as for any change) and the
        document stays read-only; it may be made again on the document as it now is while the
        offer stands. It cannot be undone, and it clears the undo history."""

    def receive(self, frame: bytes) -> Outcome:
        """Handles one frame from the server. ``ValueError`` when it is not a server message.
        Apply the outcome's ``apply`` under the same lock."""

    def disconnected(self) -> None:
        """Call when the connection drops. Changes made from then on come back with ``frame``
        ``None`` and go out with the next welcome's ``send``; the next ``hello`` still catches up
        from the seq reached."""

    def discard_pending(self) -> tuple[Document, list[RolledBack]] | None:
        """Gives up every pending change at once (for a read-only document, or a change that never
        gets an answer): ``(before, rolled_back)``, ``before`` being ``live()`` as it was and
        ``rolled_back`` the changes taken out, oldest first; ``None`` when nothing is pending. The
        changes leave the undo history. Write the snapshot (``save``) durably first, then keep a
        copy of ``before`` if the user may want the work back, then tell the user; read ``live()``
        for the document now. A change already sent is still settled by its answer if one comes
        (an ``accepted`` event brings it back in)."""

    def hello(self, token: str, format_version: int | None, app: str) -> bytes:
        """The ``hello`` frame that opens a connection. Errors never include the token. It carries
        no ``last_seq`` before the first welcome and after a ``desync``, so the server sends the
        whole document."""

    def resends(self) -> list[bytes]:
        """Every pending change as first sent, oldest first, at most 1,000."""

    def save(self) -> bytes:
        """The state, for a snapshot. Write it durably: a temporary file, fsync, rename."""

def encode_client(msg: dict[str, Any]) -> bytes:
    """A presence, draft, lock, revert, rebuild report or ping message as a frame, checked as the
    server reads it (``ValueError`` otherwise). ``hello`` and ``change`` come from the engine."""

def decode_server(frame: bytes) -> dict[str, Any]:
    """A server frame as a dict with its ``t`` (document values in their wire form)."""

def diff(old: Document, new: Document) -> list[Op]:
    """The operations that take ``old`` to ``new``, in the form ``Engine.receive`` returns for remote
    operations (apply them in order, as for ``Outcome["apply"]``). ``ValueError`` for a value the
    server would refuse (NaN, bytes, ...) in either document."""
