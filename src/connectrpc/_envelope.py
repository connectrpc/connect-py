from __future__ import annotations

import struct
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from ._compression import Compression, IdentityCompression
from ._shared import decode_message, decompress, message_too_large_error
from .code import Code
from .errors import ConnectError

if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import TracebackType
    from typing import Self

    from pyqwest import Response, SyncResponse

    from ._codec import Codec
    from ._protocol import ConnectWireError
    from .request import Headers

_RES = TypeVar("_RES")
_T = TypeVar("_T")


class EnvelopeReader(Generic[_RES]):
    _next_message_length: int | None
    _flags_mask = 0b01

    # Invalid flags and malformed messages are bad requests on the server and
    # internal errors on the client.
    _protocol_error_code = Code.INVALID_ARGUMENT

    def __init__(
        self,
        message_class: type[_RES],
        codec: Codec,
        compression: Compression,
        read_max_bytes: int | None,
    ) -> None:
        self._buffer = bytearray()
        self._message_class = message_class
        self._codec = codec
        self._compression = compression
        self._read_max_bytes = read_max_bytes

        self._next_message_length = None
        self._ended = False

    @property
    def ended(self) -> bool:
        """Whether the end of the stream has been read."""
        return self._ended

    def feed(self, data: bytes | memoryview | bytearray) -> Iterator[_RES]:
        self._buffer.extend(data)
        return self._read_messages()

    def _read_messages(self) -> Iterator[_RES]:
        while self._buffer and not self._ended:
            if self._next_message_length is not None:
                if len(self._buffer) < self._next_message_length + 5:
                    return

                prefix_byte = self._buffer[0]
                compressed = prefix_byte & 0b01 != 0

                message_data = self._buffer[5 : 5 + self._next_message_length]
                del self._buffer[: 5 + self._next_message_length]
                self._next_message_length = None
                if compressed:
                    if isinstance(self._compression, IdentityCompression):
                        raise ConnectError(
                            Code.INTERNAL,
                            "protocol error: sent compressed message without compression support",
                        )

                    if message_data:  # Don't decompress empty message
                        message_data = decompress(
                            self._compression,
                            message_data,
                            self._read_max_bytes,
                            code=self._protocol_error_code,
                        )

                if self.handle_end_message(prefix_byte, message_data):
                    self._ended = True
                    return

                res = decode_message(
                    self._codec,
                    message_data,
                    self._message_class,
                    code=self._protocol_error_code,
                )
                yield res

            if len(self._buffer) < 5:
                return

            if self._buffer[0] & ~self._flags_mask:
                raise ConnectError(
                    self._protocol_error_code, "protocol error: invalid envelope flags"
                )
            self._next_message_length = int.from_bytes(self._buffer[1:5], "big")
            if (
                self._read_max_bytes is not None
                and self._next_message_length > self._read_max_bytes
            ):
                raise message_too_large_error(self._read_max_bytes)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _tb: TracebackType | None,
    ) -> None:
        """Raise if the body ended partway through a message or continued after the end message.

        Skipped when the block exits with an exception.
        """
        if exc_type is None:
            self._check_ended()

    def _check_ended(self) -> None:
        if self._ended:
            if self._buffer:
                raise ConnectError(
                    Code.INTERNAL,
                    f"corrupt response: {len(self._buffer)} extra bytes after end of stream",
                )
            return
        if self._next_message_length is not None:
            raise ConnectError(
                Code.INTERNAL,
                f"protocol error: promised {self._next_message_length} bytes in enveloped message, got {len(self._buffer) - 5} bytes",
            )
        if self._buffer:
            raise ConnectError(
                Code.INTERNAL, "protocol error: incomplete envelope: unexpected EOF"
            )

    response_trailers: Headers | None = None
    """The client RPC context's trailers, which trailers read from the stream are
    added to. None on the server."""

    def handle_end_message(
        self, _prefix_byte: int, _message_data: bytes | bytearray, /
    ) -> bool:
        """Handle the end message for client protocols that have one.

        Connect and gRPC-Web are such protocols. Returns True if the end
        message was handled, False otherwise.
        """
        return False

    def handle_response_complete(
        self, response: Response | SyncResponse, /, error: ConnectError | None = None
    ) -> None:
        """Handle any client finalization needed when the response is complete.

        This is typically used to process trailers for gRPC.
        """


class EnvelopeWriter(ABC, Generic[_T]):
    def __init__(
        self,
        codec: Codec[_T, Any],
        compression: Compression | None,
        compress_min_bytes: int = 1024,
    ) -> None:
        self._codec = codec
        self._compression = (
            None
            if compression is None or isinstance(compression, IdentityCompression)
            else compression
        )
        self._compress_min_bytes = compress_min_bytes

    def write(self, message: _T) -> bytes:
        flags, data = self._compress(self._codec.encode(message))
        # This copies data into the final envelope, but it is still better than issuing
        # I/O multiple times for small prefix / length elements.
        return struct.pack(">BI", flags, len(data)) + data

    def _compress(self, data: bytes) -> tuple[int, bytes]:
        """Compress data if it is large enough, returning it with its envelope flags."""
        if self._compression is None or len(data) < self._compress_min_bytes:
            return 0, data
        return 1, self._compression.compress(data)

    @abstractmethod
    def end(
        self, user_trailers: Headers, error: ConnectWireError | None
    ) -> bytes | Headers: ...
