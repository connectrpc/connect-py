from __future__ import annotations

from typing import TYPE_CHECKING, TypeVar

from .code import Code
from .errors import ConnectError

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, Iterable

    from ._codec import Codec
    from .compression import Compression

_T = TypeVar("_T")


def message_too_large_error(read_max_bytes: int) -> ConnectError:
    msg = f"message is larger than configured max {read_max_bytes}"
    return ConnectError(Code.RESOURCE_EXHAUSTED, msg)


def read_capped(
    chunks: Iterable[bytes | bytearray | memoryview], read_max_bytes: int | None
) -> bytearray:
    """Read a whole body, failing as soon as it passes read_max_bytes."""
    body = bytearray()
    for chunk in chunks:
        body.extend(chunk)
        if read_max_bytes is not None and len(body) > read_max_bytes:
            raise message_too_large_error(read_max_bytes)
    return body


async def read_capped_async(
    chunks: AsyncIterable[bytes | bytearray | memoryview], read_max_bytes: int | None
) -> bytearray:
    """Read a whole body, failing as soon as it passes read_max_bytes."""
    body = bytearray()
    async for chunk in chunks:
        body.extend(chunk)
        if read_max_bytes is not None and len(body) > read_max_bytes:
            raise message_too_large_error(read_max_bytes)
    return body


def decompress(
    compression: Compression,
    data: bytes | bytearray | memoryview,
    read_max_bytes: int | None,
    *,
    code: Code = Code.INVALID_ARGUMENT,
) -> bytes:
    """Decompress data from the peer, reporting malformed data with code.

    Servers keep the default, since a malformed request is the client's fault;
    clients pass internal.
    """
    try:
        return compression.decompress(data, read_max_bytes)
    except ConnectError:
        raise
    except Exception as e:
        raise ConnectError(code, f"decompress: {e}") from e


class DecodeError(ConnectError):
    """A message from the peer that the codec failed to decode."""


def decode_message(
    codec: Codec,
    data: bytes | bytearray,
    message_class: type[_T],
    *,
    code: Code = Code.INVALID_ARGUMENT,
) -> _T:
    """Decode a message from the peer, reporting malformed data with code.

    Servers keep the default, since a malformed request is the client's fault;
    clients pass internal.
    """
    try:
        return codec.decode(data, message_class)
    except ConnectError:
        raise
    except Exception as e:
        raise DecodeError(code, f"unmarshal message: {e}") from e
