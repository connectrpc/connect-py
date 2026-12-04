"""Server support for WebSocket streaming, a mode of the Connect protocol."""

from __future__ import annotations

import json
import struct
from dataclasses import dataclass, field
from http import HTTPStatus
from re import compile as re_compile
from typing import TYPE_CHECKING, cast
from urllib.parse import parse_qs

from ._codec import CODEC_NAME_JSON
from ._loop import current_loop
from ._protocol import ConnectWireError
from ._protocol_connect import CONNECT_STREAMING_CONTENT_TYPE_PREFIX
from ._server_shared import EndpointBidiStream, EndpointClientStream
from .code import Code
from .errors import ConnectError

if TYPE_CHECKING:
    from collections.abc import Container, Iterable, Mapping

    from asgiref.typing import (
        ASGIReceiveCallable,
        ASGIReceiveEvent,
        ASGISendCallable,
        ASGISendEvent,
        HTTPScope,
        WebSocketScope,
    )

    from ._headers import Headers
    from ._server_shared import Endpoint

_MARKER_BODY = "B"
_MARKER_METADATA = "M"
_MARKER_SERVER_END = "S"
_MARKER_CLIENT_END = "C"

_CLOSE_NORMAL = 1000
_CLOSE_PROTOCOL_ERROR = 1002
_CLOSE_MESSAGE_TOO_BIG = 1009

_MAX_TIMEOUT_MS = 9_999_999_999

_ENVELOPE_PREFIX_LENGTH = 5
_END_STREAM_FLAG = 0b10

_SUBPROTOCOL_CODECS = {
    "connectrpc.1+proto": "proto",
    "connectrpc.1+json": CODEC_NAME_JSON,
}

# A client must not send these keys in its Leading-Metadata message, even
# when they are on the server's allow list. They are the Fetch standard's
# forbidden request headers and the names this protocol controls.
_RESERVED_METADATA_KEYS = frozenset(
    {
        "accept-charset",
        "accept-encoding",
        "access-control-request-headers",
        "access-control-request-method",
        "connection",
        "content-length",
        "cookie",
        "cookie2",
        "date",
        "dnt",
        "expect",
        "host",
        "keep-alive",
        "origin",
        "referer",
        "set-cookie",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "via",
        "x-http-method",
        "x-http-method-override",
        "x-method-override",
        "content-type",
        "content-encoding",
    }
)
_RESERVED_METADATA_PREFIXES = ("connect-", "proxy-", "sec-")

# An error names at most this many keys that are not on the allow list.
_MAX_REFUSED_KEYS = 10

# The handshake's own headers never become effective headers.
_STRIPPED_REQUEST_HEADERS = ("connection", "upgrade")
_STRIPPED_REQUEST_HEADER_PREFIXES = ("sec-websocket-", "connect-")

_FIELD_NAME_RE = re_compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
# A field value holds visible ASCII characters, spaces, and tabs.
_INVALID_FIELD_VALUE_RE = re_compile(r"[^\t\x20-\x7e]")


@dataclass
class _StreamState:
    """State the receive and send adapters share for one connection."""

    close_code: int = _CLOSE_NORMAL
    # Set once the connection has ended. The client can no longer receive
    # anything, so the send adapter drops the rest of the response.
    disconnected: bool = False
    # Set once the S message has been sent. Client messages that were
    # already in flight are discarded rather than protocol errors.
    server_done: bool = False
    # Set for an error in what the client sent. It ends the stream, so the
    # send adapter drops later B messages and reports this error.
    error_override: ConnectError | None = None
    # The S message carries these headers, taken from an error response's
    # trailer-prefixed headers, as its metadata.
    error_trailers: dict[str, list[str]] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class WebSocketStream:
    """An accepted WebSocket stream, adapted to a Connect streaming request.

    receive and send translate between marked WebSocket messages and
    enveloped HTTP body chunks.
    """

    scope: HTTPScope
    receive: ASGIReceiveCallable
    send: ASGISendCallable
    _state: _StreamState

    def fail_with_protocol_error(self, error: ConnectError) -> None:
        """End the stream with the protocol error."""
        self._state.close_code = _CLOSE_PROTOCOL_ERROR
        self._state.error_override = error


def remove_reserved_response_metadata(metadata: Headers) -> ConnectError | None:
    """Remove the keys a server must not send in its M or S message."""
    reserved = [key for key in metadata if key.startswith("connect-")]
    if not reserved:
        return None
    for key in reserved:
        del metadata[key]
    return ConnectError(
        Code.INTERNAL, f"response metadata key '{reserved[0]}' is reserved"
    )


async def upgrade_websocket(
    scope: WebSocketScope,
    receive: ASGIReceiveCallable,
    send: ASGISendCallable,
    *,
    endpoints: Mapping[str, Endpoint],
    codecs: Iterable[str],
    read_max_bytes: int | None,
    allowed_origins: Container[str] = frozenset(),
    allowed_headers: Container[str] = frozenset(),
    server_timeout: float | None = None,
) -> WebSocketStream | None:
    """Establish a WebSocket stream and adapt it to a Connect streaming request.

    Negotiates the subprotocol, validates the handshake, and consumes the
    client's Leading-Metadata message. Returns None when the RPC must not be
    dispatched, in which case the connection has been rejected or closed.
    """
    message = await receive()
    if message["type"] != "websocket.connect":
        return None

    subprotocol = next(
        (
            offered
            for offered in scope.get("subprotocols", ())
            if _SUBPROTOCOL_CODECS.get(offered) in codecs
        ),
        None,
    )
    if subprotocol is None:
        # The client is not asking for a Connect stream, or offered no token
        # whose codec this server supports.
        await _reject_handshake(scope, send, HTTPStatus.BAD_REQUEST)
        return None

    if scope.get("http_version", "1.1") != "1.1":
        await _reject_handshake(scope, send, HTTPStatus.BAD_REQUEST)
        return None

    headers: dict[str, list[str]] = {}
    for name_bytes, value_bytes in scope.get("headers", ()):
        headers.setdefault(name_bytes.decode().lower(), []).append(value_bytes.decode())

    origin = headers.get("origin", (None,))[0]
    if (
        origin is not None
        and not _origin_allowed(origin, allowed_origins)
        and not _same_origin(origin, headers.get("host", (None,))[0])
    ):
        # A cross-origin handshake must be rejected before the upgrade so no
        # page from another origin can read the error.
        await _reject_handshake(scope, send, HTTPStatus.FORBIDDEN)
        return None

    await send({"type": "websocket.accept", "subprotocol": subprotocol, "headers": []})
    # The deadline bounds the whole RPC from here, including the wait for
    # the client's Leading-Metadata message.
    loop = current_loop()
    accepted_at = loop.time()

    codec_name = _SUBPROTOCOL_CODECS[subprotocol]

    path = scope["path"]
    endpoint = endpoints.get(path)
    if endpoint is None and scope["root_path"]:
        # The application was mounted at some root so try stripping the prefix.
        path = path.removeprefix(scope["root_path"])
        endpoint = endpoints.get(path)
    if endpoint is None:
        await _fail_rpc(
            send,
            ConnectError(Code.UNIMPLEMENTED, f"no procedure at path {scope['path']}"),
            _CLOSE_NORMAL,
        )
        return None
    if not isinstance(endpoint, (EndpointClientStream, EndpointBidiStream)):
        # Only RPCs that stream from the client are carried over a WebSocket.
        # The others are served over HTTP.
        await _fail_rpc(
            send,
            ConnectError(
                Code.UNIMPLEMENTED,
                f"procedure at path {scope['path']} is not client streaming "
                "or bidirectional streaming, so it is not served over a WebSocket",
            ),
            _CLOSE_NORMAL,
        )
        return None

    query_params = parse_qs(
        scope.get("query_string", b"").decode(), keep_blank_values=True
    )
    timeouts = query_params.get("connect-timeout-ms", ())
    timeout = timeouts[0] if timeouts else None
    if timeout is not None and (
        len(timeouts) > 1
        # Check isascii explicitly since int() can accept non-ASCII digits.
        or not (timeout.isascii() and timeout.isdigit())
        or len(timeout) > 10
    ):
        await _fail_rpc(
            send,
            ConnectError(
                Code.INVALID_ARGUMENT, f"invalid connect-timeout-ms value '{timeout}'"
            ),
            _CLOSE_NORMAL,
        )
        return None
    if timeout is not None and int(timeout) == 0:
        await _fail_rpc(
            send,
            ConnectError(Code.DEADLINE_EXCEEDED, "the deadline has already passed"),
            _CLOSE_NORMAL,
        )
        return None

    # The effective deadline is the earlier of the client's and the server's.
    deadline = None if timeout is None else accepted_at + int(timeout) / 1000
    if server_timeout is not None:
        server_deadline = accepted_at + server_timeout
        deadline = (
            server_deadline if deadline is None else min(deadline, server_deadline)
        )

    # The first message in each direction is the Leading-Metadata message.
    try:
        async with loop.timeout_at(deadline):
            message = await receive()
    except TimeoutError:
        await _fail_rpc(
            send,
            ConnectError(Code.DEADLINE_EXCEEDED, "Request timed out"),
            _CLOSE_NORMAL,
        )
        return None
    if message["type"] != "websocket.receive":
        return None
    metadata_text = message.get("text")
    if metadata_text is None:
        await _fail_rpc(
            send,
            ConnectError(
                Code.INTERNAL,
                "the Leading-Metadata message must be sent in a text frame",
            ),
            _CLOSE_PROTOCOL_ERROR,
        )
        return None
    if not metadata_text.startswith(_MARKER_METADATA):
        await _fail_rpc(
            send,
            ConnectError(
                Code.INTERNAL, "the stream must open with a Leading-Metadata message"
            ),
            _CLOSE_PROTOCOL_ERROR,
        )
        return None
    metadata_payload = metadata_text[1:]
    if read_max_bytes is not None and len(metadata_payload.encode()) > read_max_bytes:
        await _fail_rpc(
            send,
            ConnectError(
                Code.RESOURCE_EXHAUSTED,
                f"message exceeds the {read_max_bytes} byte limit",
            ),
            _CLOSE_MESSAGE_TOO_BIG,
        )
        return None
    try:
        metadata = _parse_leading_metadata(metadata_payload, allowed_headers)
    except (TypeError, ValueError) as e:
        await _fail_rpc(
            send, ConnectError(Code.INTERNAL, str(e)), _CLOSE_PROTOCOL_ERROR
        )
        return None

    for name in _STRIPPED_REQUEST_HEADERS:
        headers.pop(name, None)
    for name in [
        name for name in headers if name.startswith(_STRIPPED_REQUEST_HEADER_PREFIXES)
    ]:
        del headers[name]
    headers.update(metadata)
    headers["content-type"] = [f"{CONNECT_STREAMING_CONTENT_TYPE_PREFIX}{codec_name}"]
    if deadline is not None:
        # The shared control flow reads the deadline from this header, as
        # the time left of a deadline that started at the handshake. The
        # header is removed from the effective headers after the request
        # context is created.
        remaining_ms = max(0, int((deadline - loop.time()) * 1000))
        # The header holds at most ten digits.
        remaining_ms = min(remaining_ms, _MAX_TIMEOUT_MS)
        headers["connect-timeout-ms"] = [str(remaining_ms)]

    http_scope = dict(scope)
    http_scope["type"] = "http"
    http_scope["method"] = "POST"
    http_scope["path"] = path
    http_scope["scheme"] = "https" if scope.get("scheme") == "wss" else "http"
    http_scope["headers"] = [
        (name.encode(), value.encode())
        for name, values in headers.items()
        for value in values
    ]

    state = _StreamState()
    binary_bodies = codec_name != CODEC_NAME_JSON
    return WebSocketStream(
        cast("HTTPScope", http_scope),
        _wrap_receive(
            receive,
            state,
            codec_name=codec_name,
            binary_bodies=binary_bodies,
            read_max_bytes=read_max_bytes,
        ),
        _WebSocketSendAdapter(send, state, binary_bodies=binary_bodies),
        state,
    )


def _origin_allowed(origin: str, allowed_origins: Container[str]) -> bool:
    """Compare the Origin header exactly with the allowed origins, as CORS does."""
    return "*" in allowed_origins or origin in allowed_origins


def _same_origin(origin: str, host: str | None) -> bool:
    """Compare the Origin's host and port with the Host header."""
    _, sep, origin_host = origin.partition("://")
    if not sep or host is None:
        # An opaque origin ("null") or a malformed value never matches.
        return False
    return origin_host.lower() == host.lower()


async def reject_websocket(
    scope: WebSocketScope, receive: ASGIReceiveCallable, send: ASGISendCallable
) -> None:
    """Reject the handshake of an endpoint that does not serve WebSockets."""
    message = await receive()
    if message["type"] != "websocket.connect":
        return
    await _reject_handshake(scope, send, HTTPStatus.BAD_REQUEST)


async def _reject_handshake(
    scope: WebSocketScope, send: ASGISendCallable, status: HTTPStatus
) -> None:
    """Reject the handshake with an HTTP status, before completing the upgrade."""
    if "websocket.http.response" in (scope.get("extensions") or {}):
        await send(
            cast(
                "ASGISendEvent",
                {
                    "type": "websocket.http.response.start",
                    "status": status.value,
                    "headers": [],
                },
            )
        )
        await send(
            cast("ASGISendEvent", {"type": "websocket.http.response.body", "body": b""})
        )
    else:
        # Without the extension, a close before accept makes the server
        # reject the handshake, though with its own status code.
        await send(
            {"type": "websocket.close", "code": _CLOSE_PROTOCOL_ERROR, "reason": None}
        )


async def _fail_rpc(
    send: ASGISendCallable, error: ConnectError, close_code: int
) -> None:
    """Report an RPC failure in-band: M, then S with the error, then close."""
    await _send_text(send, _MARKER_METADATA + "[]")
    end_stream = {"error": ConnectWireError.from_exception(error).to_dict()}
    await _send_text(send, _MARKER_SERVER_END + json.dumps(end_stream))
    await send({"type": "websocket.close", "code": close_code, "reason": None})


def _parse_leading_metadata(
    payload: str, allowed_headers: Container[str]
) -> dict[str, list[str]]:
    """Validate a Leading-Metadata payload, returning its headers.

    A reserved key is refused even when it is on the allow list, and is
    reported before any key that is only missing from the allow list.
    """
    try:
        parsed = json.loads(payload)
    except RecursionError:
        msg = "Leading-Metadata payload is nested too deeply"
        raise ValueError(msg) from None
    if not isinstance(parsed, list):
        msg = "Leading-Metadata payload is not a JSON array"
        raise TypeError(msg)
    metadata: dict[str, list[str]] = {}
    for entry in parsed:
        if (
            not isinstance(entry, list)
            or len(entry) < 2
            or not all(isinstance(element, str) for element in entry)
        ):
            msg = (
                "each Leading-Metadata entry is an array of a key string "
                "and at least one value string"
            )
            raise ValueError(msg)
        key, *values = entry
        if not _FIELD_NAME_RE.match(key):
            msg = f"metadata key '{key}' is not a valid HTTP field name"
            raise ValueError(msg)
        if key != key.lower():
            msg = f"metadata key '{key}' is not lower-case"
            raise ValueError(msg)
        if key in metadata:
            msg = f"metadata key '{key}' appears in more than one entry"
            raise ValueError(msg)
        if key in _RESERVED_METADATA_KEYS or key.startswith(
            _RESERVED_METADATA_PREFIXES
        ):
            msg = f"metadata key '{key}' is reserved"
            raise ValueError(msg)
        if key.endswith("-bin"):
            # Invalid base64 is reported when the application decodes the
            # value, but a value that can't be encoded, such as a lone
            # surrogate, can't be carried in a header at all.
            for value in values:
                try:
                    value.encode()
                except UnicodeEncodeError:
                    msg = f"metadata key '{key}' has a value that is not valid Unicode"
                    raise ValueError(msg) from None
        else:
            for value in values:
                if _INVALID_FIELD_VALUE_RE.search(value):
                    msg = f"metadata key '{key}' has a value that is not a valid HTTP field value"
                    raise ValueError(msg)
        metadata[key] = [value.strip(" \t") for value in values]
    refused = [key for key in metadata if key not in allowed_headers]
    if refused:
        raise ValueError(_refused_keys_message(refused))
    return metadata


def _refused_keys_message(refused: list[str]) -> str:
    if len(refused) == 1:
        return f"metadata key '{refused[0]}' is not on the server's allow list"
    more = ""
    if (rest := len(refused) - _MAX_REFUSED_KEYS) > 0:
        refused = refused[:_MAX_REFUSED_KEYS]
        more = f" and {rest} more"
    names = ", ".join(f"'{key}'" for key in refused)
    return f"metadata keys {names}{more} are not on the server's allow list"


def resolve_allowed_origins(origins: Iterable[str]) -> frozenset[str]:
    """Validate the origins permitted to open cross-origin streams."""
    if isinstance(origins, str):
        msg = "websocket_allowed_origins must be an iterable of strings, not a string"
        raise TypeError(msg)
    return frozenset(origins)


def resolve_allowed_headers(names: Iterable[str]) -> frozenset[str]:
    """Validate and lower-case the allow list for Leading-Metadata key."""
    if isinstance(names, str):
        msg = "websocket_allowed_headers must be an iterable of strings, not a string"
        raise TypeError(msg)
    resolved: set[str] = set()
    for name in names:
        if not _FIELD_NAME_RE.match(name):
            msg = f"websocket_allowed_headers name '{name}' is not a valid HTTP field name"
            raise ValueError(msg)
        folded = name.lower()
        if folded in _RESERVED_METADATA_KEYS or folded.startswith(
            _RESERVED_METADATA_PREFIXES
        ):
            msg = f"websocket_allowed_headers name '{name}' is reserved and is never accepted"
            raise ValueError(msg)
        resolved.add(folded)
    return frozenset(resolved)


def _wrap_receive(
    receive: ASGIReceiveCallable,
    state: _StreamState,
    *,
    codec_name: str,
    binary_bodies: bool,
    read_max_bytes: int | None,
) -> ASGIReceiveCallable:
    """Translate marked WebSocket messages into enveloped HTTP body chunks."""
    client_done = False

    async def wrapped() -> ASGIReceiveEvent:
        nonlocal client_done
        while True:
            message = await receive()
            match message["type"]:
                case "websocket.disconnect":
                    state.disconnected = True
                    return {"type": "http.disconnect"}
                case "websocket.receive":
                    pass
                case _:
                    continue

            text = message.get("text")
            if text is not None:
                is_text = True
                raw = text.encode()
            else:
                is_text = False
                raw = bytes(message.get("bytes") or b"")

            if client_done and state.server_done:
                continue

            # The size limit stops the message from being read at all, so it
            # is checked before the stream state.
            oversized = read_max_bytes is not None and len(raw) - 1 > read_max_bytes
            if client_done:
                # After C the client may send nothing else. This can only be
                # read by the disconnect watch, which swallows exceptions, so
                # it surfaces as a synthetic disconnect whose end-stream
                # payload the send adapter replaces.
                if oversized:
                    state.close_code = _CLOSE_MESSAGE_TOO_BIG
                    state.error_override = ConnectError(
                        Code.RESOURCE_EXHAUSTED,
                        f"message exceeds the {read_max_bytes} byte limit",
                    )
                else:
                    state.close_code = _CLOSE_PROTOCOL_ERROR
                    state.error_override = ConnectError(
                        Code.INTERNAL,
                        "received a message after the end of the client stream",
                    )
                return {"type": "http.disconnect"}
            if oversized:
                raise _stream_error(
                    state,
                    _CLOSE_MESSAGE_TOO_BIG,
                    Code.RESOURCE_EXHAUSTED,
                    f"message exceeds the {read_max_bytes} byte limit",
                )

            if not raw:
                raise _stream_error(
                    state,
                    _CLOSE_PROTOCOL_ERROR,
                    Code.INTERNAL,
                    "received an empty message with no marker",
                )
            marker_char = chr(raw[0])
            payload = raw[1:]

            if marker_char in (_MARKER_BODY, _MARKER_METADATA, _MARKER_CLIENT_END):
                expect_binary = marker_char == _MARKER_BODY and binary_bodies
                if is_text == expect_binary:
                    raise _stream_error(
                        state,
                        _CLOSE_PROTOCOL_ERROR,
                        Code.INTERNAL,
                        f"a {marker_char} message under the {codec_name} codec must be sent in a {'binary' if expect_binary else 'text'} frame",
                    )

            match marker_char:
                case "B":
                    return {
                        "type": "http.request",
                        "body": _envelope(payload),
                        "more_body": True,
                    }
                case "C":
                    if payload:
                        raise _stream_error(
                            state,
                            _CLOSE_PROTOCOL_ERROR,
                            Code.INTERNAL,
                            "a Client-End-Stream message has no payload",
                        )
                    client_done = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                case "M":
                    raise _stream_error(
                        state,
                        _CLOSE_PROTOCOL_ERROR,
                        Code.INTERNAL,
                        "received a second Leading-Metadata message",
                    )
                case "S":
                    raise _stream_error(
                        state,
                        _CLOSE_PROTOCOL_ERROR,
                        Code.INTERNAL,
                        "received a Server-End-Stream message from the client",
                    )
                case _:
                    raise _stream_error(
                        state,
                        _CLOSE_PROTOCOL_ERROR,
                        Code.INTERNAL,
                        f"unknown message marker 0x{raw[0]:02x}",
                    )

    return wrapped


def _stream_error(
    state: _StreamState, close_code: int, code: Code, message: str
) -> ConnectError:
    error = ConnectError(code, message)
    state.close_code = close_code
    state.error_override = error
    return error


def _envelope(payload: bytes) -> bytes:
    return struct.pack(">BI", 0, len(payload)) + payload


class _WebSocketSendAdapter:
    """Translate HTTP response events into marked WebSocket messages.

    http.response.start becomes the server's Leading-Metadata message. Body
    chunks are parsed as envelopes: each data envelope is sent as a B
    message and the end-stream envelope as the S message, followed by the
    close frame. A non-200 response (an error before the stream started)
    instead wraps its wire-error body in the S message.
    """

    def __init__(
        self, send: ASGISendCallable, state: _StreamState, *, binary_bodies: bool
    ) -> None:
        self._send = send
        self._state = state
        self._binary_bodies = binary_bodies
        self._buffer = bytearray()
        self._error_status: int | None = None

    async def __call__(self, message: ASGISendEvent) -> None:
        if self._state.disconnected:
            # The client can no longer receive a response, so the server
            # must not attempt to send one.
            return
        match message["type"]:
            case "http.response.start":
                if message["status"] != HTTPStatus.OK:
                    self._error_status = message["status"]
                metadata = self._split_headers(message.get("headers", ()))
                await _send_text(self._send, _MARKER_METADATA + json.dumps(metadata))
            case "http.response.body":
                self._buffer.extend(message.get("body", b""))
                if self._error_status is None:
                    await self._send_messages()
                if not message.get("more_body", False):
                    if self._error_status is not None:
                        await self._send_error_end()
                    await self._send(
                        {
                            "type": "websocket.close",
                            "code": self._state.close_code,
                            "reason": None,
                        }
                    )

    def _split_headers(self, headers: Iterable[tuple[bytes, bytes]]) -> list[list[str]]:
        """Split response headers into M entries, stashing error trailers.

        The content type is carried by the subprotocol and compression by the
        WebSocket layer, so the headers the server sets for them do not reach
        the wire.
        """
        fields: dict[str, list[str]] = {}
        for name_bytes, value_bytes in headers:
            name = name_bytes.decode().lower()
            value = value_bytes.decode()
            if name == "content-type" or name.startswith("connect-"):
                continue
            if self._error_status is not None and name.startswith("trailer-"):
                self._state.error_trailers.setdefault(
                    name.removeprefix("trailer-"), []
                ).append(value)
                continue
            fields.setdefault(name, []).append(value)
        return [[name, *values] for name, values in fields.items()]

    async def _send_messages(self) -> None:
        while len(self._buffer) >= _ENVELOPE_PREFIX_LENGTH:
            length = int.from_bytes(self._buffer[1:_ENVELOPE_PREFIX_LENGTH], "big")
            if len(self._buffer) < _ENVELOPE_PREFIX_LENGTH + length:
                return
            flags = self._buffer[0]
            payload = bytes(
                self._buffer[_ENVELOPE_PREFIX_LENGTH : _ENVELOPE_PREFIX_LENGTH + length]
            )
            del self._buffer[: _ENVELOPE_PREFIX_LENGTH + length]
            if flags & _END_STREAM_FLAG:
                if (error := self._state.error_override) is not None:
                    end_stream = json.loads(payload or b"{}")
                    end_stream["error"] = ConnectWireError.from_exception(
                        error
                    ).to_dict()
                    payload = json.dumps(end_stream).encode()
                await _send_text(self._send, _MARKER_SERVER_END + payload.decode())
                self._state.server_done = True
            elif self._state.error_override is not None:
                # The stream has ended, so nothing more of it is delivered.
                continue
            elif self._binary_bodies:
                await self._send(
                    {
                        "type": "websocket.send",
                        "bytes": _MARKER_BODY.encode() + payload,
                        "text": None,
                    }
                )
            else:
                await _send_text(self._send, _MARKER_BODY + payload.decode())

    async def _send_error_end(self) -> None:
        """Wrap a non-200 response's wire-error body in the S message."""
        end_stream: dict[str, object] = {}
        if self._buffer:
            end_stream["error"] = json.loads(bytes(self._buffer))
        else:
            end_stream["error"] = {
                "code": "unknown",
                "message": f"HTTP {self._error_status}",
            }
        if self._state.error_trailers:
            end_stream["metadata"] = self._state.error_trailers
        await _send_text(self._send, _MARKER_SERVER_END + json.dumps(end_stream))
        self._state.server_done = True


async def _send_text(send: ASGISendCallable, text: str) -> None:
    await send({"type": "websocket.send", "bytes": None, "text": text})
