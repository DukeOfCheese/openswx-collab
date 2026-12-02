"""The openswx collaboration client engine (protocol 2), compiled from the Rust crate oswx-core."""

from ._core import (
    PROTECTED,
    PROTOCOL_VERSION,
    Engine,
    EngineStopped,
    StateVersionError,
    decode_server,
    diff,
    encode_client,
)

__all__ = [
    "PROTECTED",
    "PROTOCOL_VERSION",
    "Engine",
    "EngineStopped",
    "StateVersionError",
    "decode_server",
    "diff",
    "encode_client",
]
