"""The openswx collaboration client engine (protocol 2), compiled from the Rust crate oswx-core."""

from ._core import PROTOCOL_VERSION, Engine, decode_server, encode_client

__all__ = ["PROTOCOL_VERSION", "Engine", "decode_server", "encode_client"]
