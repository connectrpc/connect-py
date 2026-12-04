from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from connectrpc.errors import ConnectError
from connectrpc.protocol import ProtocolType

from .connectrpc.example.haberdasher_connect import (
    Haberdasher,
    HaberdasherASGIApplication,
)
from .connectrpc.example.haberdasher_pb import Hat, Size

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from asgiref.typing import ASGIReceiveCallable, ASGISendCallable, WebSocketScope

    from connectrpc.request import RequestContext


# WebSocket streaming is only served when asked for.
_PROTOCOLS = (ProtocolType.WEBSOCKET,)


_UNARY_PATH = "/connectrpc.example.Haberdasher/MakeHat"
_CLIENT_STREAM_PATH = "/connectrpc.example.Haberdasher/MakeFlexibleHat"
_SERVER_STREAM_PATH = "/connectrpc.example.Haberdasher/MakeSimilarHats"
_BIDI_STREAM_PATH = "/connectrpc.example.Haberdasher/MakeVariousHats"


async def _last_size(request: AsyncIterator[Size]) -> Size:
    """Read the client's whole stream, returning its last message."""
    last = Size()
    async for size in request:
        last = size
    return last


class _FixedHaberdasher(Haberdasher):
    """Makes a blue hat of the last size the client asked for."""

    def __init__(self) -> None:
        # The protocol of each RPC whose request stream was read to its end.
        self.protocols: list[ProtocolType] = []
        # The RPCs dispatched to a handler, by method name.
        self.dispatched: list[str] = []

    async def make_hat(self, request: Size, _ctx: RequestContext[Size, Hat], /) -> Hat:
        self.dispatched.append("MakeHat")
        return Hat(size=request.inches, color="blue")

    async def make_flexible_hat(
        self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
    ) -> Hat:
        self.dispatched.append("MakeFlexibleHat")
        size = await _last_size(request)
        self.protocols.append(ctx.protocol)
        return Hat(size=size.inches, color="blue")

    async def make_similar_hats(
        self, request: Size, _ctx: RequestContext[Size, Hat], /
    ) -> AsyncIterator[Hat]:
        self.dispatched.append("MakeSimilarHats")
        yield Hat(size=request.inches, color="blue")


class _Connection:
    """Scripted ASGI websocket events and a recorder for sent events."""

    def __init__(self, messages: list[dict[str, Any]], *, hang: bool = False) -> None:
        self._messages = messages
        # Once the messages run out, the client goes silent rather than
        # disconnecting.
        self._hang = hang

        self.sent: list[dict[str, Any]] = []

    async def receive(self) -> dict[str, Any]:
        if self._messages:
            return self._messages.pop(0)
        if self._hang:
            await anyio.sleep_forever()
        return {"type": "websocket.disconnect", "code": 1005}

    async def send(self, message: dict[str, Any]) -> None:
        self.sent.append(message)


def _scope(
    origin: str | None = None,
    host: str = "example.com",
    *,
    path: str = _CLIENT_STREAM_PATH,
    query_string: bytes = b"",
    http_version: str = "1.1",
) -> dict[str, Any]:
    headers = [(b"host", host.encode())]
    if origin is not None:
        headers.append((b"origin", origin.encode()))
    return {
        "type": "websocket",
        "asgi": {"version": "3.0"},
        "http_version": http_version,
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": query_string,
        "scheme": "ws",
        "headers": headers,
        "subprotocols": ["connectrpc.1+json"],
        "extensions": {"websocket.http.response": {}},
    }


def _rpc_messages() -> list[dict[str, Any]]:
    return [
        {"type": "websocket.connect"},
        {"type": "websocket.receive", "text": "M[]"},
        {"type": "websocket.receive", "text": 'B{"inches": 10}'},
        {"type": "websocket.receive", "text": "C"},
    ]


@pytest.mark.parametrize(
    ("origin", "allowed_origins", "accepted"),
    [
        # A handshake without an Origin header is not from a browser.
        (None, (), True),
        # The same-origin check compares hosts and ignores the scheme.
        ("https://example.com", (), True),
        ("http://example.com", (), True),
        ("https://evil.example.org", (), False),
        # An allowed origin is compared exactly with the Origin header, as in
        # CORS, including the scheme, the port, and case.
        ("https://app.example.org", ("https://app.example.org",), True),
        ("http://app.example.org", ("https://app.example.org",), False),
        ("https://app.example.org:8443", ("https://app.example.org",), False),
        ("https://app.example.org:8443", ("https://app.example.org:8443",), True),
        ("https://App.example.org", ("https://app.example.org",), False),
        ("https://app.example.org", ("app.example.org",), False),
        ("https://app.example.org", ("https://other.example.org",), False),
        # Only "*" is special, and it allows any origin.
        ("https://sub.example.org", ("https://*.example.org",), False),
        ("https://anything.example.net", ("*",), True),
        ("null", ("*",), True),
        ("null", ("https://example.org",), False),
    ],
)
@pytest.mark.anyio
async def test_websocket_origin_check(
    origin: str | None, allowed_origins: tuple[str, ...], accepted: bool
) -> None:
    service = _FixedHaberdasher()
    app = HaberdasherASGIApplication(
        service, protocols=_PROTOCOLS, websocket_allowed_origins=allowed_origins
    )
    connection = _Connection(_rpc_messages(), hang=True)

    await app(
        cast("WebSocketScope", _scope(origin)),
        cast("ASGIReceiveCallable", connection.receive),
        cast("ASGISendCallable", connection.send),
    )

    if accepted:
        assert {
            "type": "websocket.accept",
            "subprotocol": "connectrpc.1+json",
            "headers": [],
        } in connection.sent
        closes = [m for m in connection.sent if m["type"] == "websocket.close"]
        assert len(closes) == 1
        assert closes[0]["code"] == 1000
        bodies = [
            m["text"]
            for m in connection.sent
            if m["type"] == "websocket.send" and (m.get("text") or "").startswith("B")
        ]
        assert bodies == ['B{"size":10,"color":"blue"}']
        assert service.protocols == [ProtocolType.WEBSOCKET]
    else:
        assert connection.sent == [
            {"type": "websocket.http.response.start", "status": 403, "headers": []},
            {"type": "websocket.http.response.body", "body": b""},
        ]


async def _run(
    scope: dict[str, Any],
    connection: _Connection,
    service: _FixedHaberdasher | None = None,
    *,
    allowed_headers: tuple[str, ...] = ("x-custom",),
) -> tuple[_FixedHaberdasher, list[Any]]:
    """Run one connection, returning the service and what the server sent."""
    if service is None:
        service = _FixedHaberdasher()
    app = HaberdasherASGIApplication(
        service, protocols=_PROTOCOLS, websocket_allowed_headers=allowed_headers
    )
    with anyio.fail_after(5):
        await app(
            cast("WebSocketScope", scope),
            cast("ASGIReceiveCallable", connection.receive),
            cast("ASGISendCallable", connection.send),
        )
    sent: list[Any] = []
    for message in connection.sent:
        match message["type"]:
            case "websocket.send":
                sent.append(message["text"])
            case "websocket.close":
                sent.append(message["code"])
    return service, sent


@pytest.mark.anyio
async def test_websocket_deadline_bounds_leading_metadata() -> None:
    # The deadline starts at the handshake, so it ends the wait for a client
    # that upgrades and then never sends its Leading-Metadata message.
    connection = _Connection([{"type": "websocket.connect"}], hang=True)

    service, sent = await _run(
        _scope(query_string=b"connect-timeout-ms=50"), connection
    )

    assert sent == [
        "M[]",
        'S{"error": {"code": "deadline_exceeded", "message": "Request timed out"}}',
        1000,
    ]
    assert service.protocols == []


@pytest.mark.anyio
async def test_websocket_rejects_http2_handshake() -> None:
    connection = _Connection(_rpc_messages())

    service, _ = await _run(_scope(http_version="2"), connection)

    assert connection.sent == [
        {"type": "websocket.http.response.start", "status": 400, "headers": []},
        {"type": "websocket.http.response.body", "body": b""},
    ]
    assert service.protocols == []


@pytest.mark.anyio
async def test_websocket_sends_nothing_after_disconnect() -> None:
    # The client disconnects before ending its stream, so it can no longer
    # receive a response.
    connection = _Connection(
        [{"type": "websocket.connect"}, {"type": "websocket.receive", "text": "M[]"}]
    )

    service, _ = await _run(_scope(), connection)

    assert connection.sent == [
        {"type": "websocket.accept", "subprotocol": "connectrpc.1+json", "headers": []}
    ]
    assert service.protocols == []


@pytest.mark.parametrize("value", ["a\\u0001b", "a\\u007fb", "a\\nb", "a\\u0000b"])
@pytest.mark.anyio
async def test_websocket_rejects_control_characters_in_metadata(value: str) -> None:
    messages = _rpc_messages()
    messages[1] = {"type": "websocket.receive", "text": f'M[["x-custom", "{value}"]]'}

    service, sent = await _run(_scope(), _Connection(messages, hang=True))

    assert sent == [
        "M[]",
        (
            'S{"error": {"code": "internal", "message": "metadata key '
            "'x-custom' has a value that is not a valid HTTP field value\"}}"
        ),
        1002,
    ]
    assert service.protocols == []


@pytest.mark.anyio
async def test_websocket_accepts_tab_in_metadata() -> None:
    messages = _rpc_messages()
    messages[1] = {"type": "websocket.receive", "text": 'M[["x-custom", "a\\tb c"]]'}

    service, sent = await _run(_scope(), _Connection(messages, hang=True))

    assert sent == ["M[]", 'B{"size":10,"color":"blue"}', "S{}", 1000]
    assert service.protocols == [ProtocolType.WEBSOCKET]


@pytest.mark.anyio
async def test_allowed_origins_accepts_generator() -> None:
    # A one-shot iterable is read once, when the application is created.
    service = _FixedHaberdasher()
    app = HaberdasherASGIApplication(
        service,
        protocols=_PROTOCOLS,
        websocket_allowed_origins=(p for p in ["https://app.example.org"]),
    )
    connection = _Connection(_rpc_messages(), hang=True)

    with anyio.fail_after(5):
        await app(
            cast("WebSocketScope", _scope("https://app.example.org")),
            cast("ASGIReceiveCallable", connection.receive),
            cast("ASGISendCallable", connection.send),
        )

    assert service.protocols == [ProtocolType.WEBSOCKET]


@pytest.mark.anyio
async def test_trailer_headers_kept_on_success() -> None:
    # Only an error response's trailer- headers move into the S message.
    class TrailerHaberdasher(_FixedHaberdasher):
        async def make_flexible_hat(
            self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
        ) -> Hat:
            ctx.response_headers["trailer-x-id"] = "1"
            return await super().make_flexible_hat(request, ctx)

    app = HaberdasherASGIApplication(TrailerHaberdasher(), protocols=_PROTOCOLS)
    connection = _Connection(_rpc_messages(), hang=True)

    with anyio.fail_after(5):
        await app(
            cast("WebSocketScope", _scope()),
            cast("ASGIReceiveCallable", connection.receive),
            cast("ASGISendCallable", connection.send),
        )

    metadata = [
        m["text"]
        for m in connection.sent
        if m["type"] == "websocket.send" and (m.get("text") or "").startswith("M")
    ]
    assert metadata == ['M[["trailer-x-id", "1"]]']


@pytest.mark.anyio
async def test_handler_stopped_on_disconnect_after_client_end() -> None:
    # The server keeps reading after the client's C message, so a client that
    # goes away stops a handler that is still responding. No S message is
    # sent, since the client can no longer receive it.
    class EndlessHaberdasher(_FixedHaberdasher):
        def __init__(self) -> None:
            super().__init__()
            self.stopped = False

        async def make_various_hats(
            self, request: AsyncIterator[Size], _ctx: RequestContext[Size, Hat], /
        ) -> AsyncIterator[Hat]:
            await _last_size(request)
            try:
                while True:
                    yield Hat(size=1, color="blue")
                    await anyio.sleep(0.01)
            finally:
                self.stopped = True

    service = EndlessHaberdasher()
    connection = _Connection(
        [*_rpc_messages(), {"type": "websocket.disconnect", "code": 1001}]
    )

    _, sent = await _run(_scope(path=_BIDI_STREAM_PATH), connection, service)

    assert service.stopped
    assert all(isinstance(m, str) and m[0] in "MB" for m in sent)


@pytest.mark.parametrize(
    "path",
    [
        pytest.param(_UNARY_PATH, id="unary"),
        pytest.param(_SERVER_STREAM_PATH, id="server-stream"),
    ],
)
@pytest.mark.anyio
async def test_websocket_rejects_rpc_that_does_not_stream_from_client(
    path: str,
) -> None:
    # The RPC is refused in-band once the handshake is accepted, without
    # waiting for the client's Leading-Metadata message, which never comes.
    connection = _Connection([{"type": "websocket.connect"}], hang=True)

    service, sent = await _run(_scope(path=path), connection)

    assert connection.sent[0] == {
        "type": "websocket.accept",
        "subprotocol": "connectrpc.1+json",
        "headers": [],
    }
    assert sent == [
        "M[]",
        json_end_stream_error(
            "unimplemented",
            f"procedure at path {path} is not client streaming or bidirectional "
            "streaming, so it is not served over a WebSocket",
        ),
        1000,
    ]
    assert service.dispatched == []


@pytest.mark.anyio
async def test_websocket_origin_checked_before_rpc_is_refused() -> None:
    # A page from another origin must not be able to read the in-band error,
    # so the origin check rejects the handshake before the upgrade.
    connection = _Connection([{"type": "websocket.connect"}], hang=True)

    service, _ = await _run(
        _scope("https://evil.example.org", path=_UNARY_PATH), connection
    )

    assert connection.sent == [
        {"type": "websocket.http.response.start", "status": 403, "headers": []},
        {"type": "websocket.http.response.body", "body": b""},
    ]
    assert service.dispatched == []


@pytest.mark.anyio
async def test_websocket_rejects_unknown_procedure() -> None:
    path = "/connectrpc.example.Haberdasher/MakeNothing"
    connection = _Connection([{"type": "websocket.connect"}], hang=True)

    service, sent = await _run(_scope(path=path), connection)

    assert sent == [
        "M[]",
        json_end_stream_error("unimplemented", f"no procedure at path {path}"),
        1000,
    ]
    assert service.dispatched == []


@pytest.mark.anyio
async def test_websocket_serves_bidi_stream() -> None:
    class EchoingHaberdasher(_FixedHaberdasher):
        async def make_various_hats(
            self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
        ) -> AsyncIterator[Hat]:
            self.protocols.append(ctx.protocol)
            async for size in request:
                yield Hat(size=size.inches, color="blue")

    messages = _rpc_messages()
    messages.insert(3, {"type": "websocket.receive", "text": 'B{"inches": 12}'})

    service, sent = await _run(
        _scope(path=_BIDI_STREAM_PATH),
        _Connection(messages, hang=True),
        EchoingHaberdasher(),
    )

    assert sent == [
        "M[]",
        'B{"size":10,"color":"blue"}',
        'B{"size":12,"color":"blue"}',
        "S{}",
        1000,
    ]
    assert service.protocols == [ProtocolType.WEBSOCKET]


@pytest.mark.anyio
async def test_oversized_message_ends_stream_when_handler_catches_error() -> None:
    # An oversized message ends the stream, whatever the handler does with
    # the error it is given.
    class CatchingHaberdasher(_FixedHaberdasher):
        async def make_flexible_hat(
            self, request: AsyncIterator[Size], _ctx: RequestContext[Size, Hat], /
        ) -> Hat:
            try:
                async for _ in request:
                    pass
            except ConnectError:
                pass
            return Hat(size=1, color="blue")

    app = HaberdasherASGIApplication(
        CatchingHaberdasher(), protocols=_PROTOCOLS, read_max_bytes=8
    )
    scope = _scope()
    connection = _Connection(
        [
            {"type": "websocket.connect"},
            {"type": "websocket.receive", "text": "M[]"},
            {"type": "websocket.receive", "text": 'B{"inches": 10}'},
        ],
        hang=True,
    )

    with anyio.fail_after(5):
        await app(
            cast("WebSocketScope", scope),
            cast("ASGIReceiveCallable", connection.receive),
            cast("ASGISendCallable", connection.send),
        )

    sent = [
        m.get("text") if m["type"] == "websocket.send" else m["code"]
        for m in connection.sent
        if m["type"] in ("websocket.send", "websocket.close")
    ]
    assert sent == [
        "M[]",
        (
            'S{"error": {"code": "resource_exhausted", "message": "message '
            'exceeds the 8 byte limit"}}'
        ),
        1009,
    ]


@pytest.mark.parametrize(
    ("metadata", "message"),
    [
        ('M{"x-custom": ["a"]}', "Leading-Metadata payload is not a JSON array"),
        ('M[["x-custom"]]', "at least one value string"),
        ('M[["X-Custom", "a"]]', "metadata key 'X-Custom' is not lower-case"),
        (
            'M[["x-custom", "a"], ["x-custom", "b"]]',
            "metadata key 'x-custom' appears in more than one entry",
        ),
        ('M[["connect-custom", "a"]]', "metadata key 'connect-custom' is reserved"),
    ],
)
@pytest.mark.anyio
async def test_websocket_rejects_invalid_metadata(metadata: str, message: str) -> None:
    messages = _rpc_messages()
    messages[1] = {"type": "websocket.receive", "text": metadata}

    service, sent = await _run(_scope(), _Connection(messages))

    assert len(sent) == 3
    assert sent[0] == "M[]"
    assert '"code": "internal"' in sent[1]
    assert message in sent[1]
    assert sent[2] == 1002
    assert service.protocols == []


@pytest.mark.anyio
async def test_websocket_trims_metadata_whitespace() -> None:
    # Leading and trailing space and tab are not part of a value, and an
    # empty value is valid.
    class EchoingHaberdasher(_FixedHaberdasher):
        async def make_flexible_hat(
            self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
        ) -> Hat:
            size = await _last_size(request)
            return Hat(size=size.inches, color=ctx.request_headers["x-custom"])

    app = HaberdasherASGIApplication(
        EchoingHaberdasher(),
        protocols=_PROTOCOLS,
        websocket_allowed_headers=("x-custom",),
    )
    messages = _rpc_messages()
    messages[1] = {
        "type": "websocket.receive",
        "text": 'M[["x-custom", "\\t a b \\t"]]',
    }
    connection = _Connection(messages, hang=True)

    with anyio.fail_after(5):
        await app(
            cast("WebSocketScope", _scope()),
            cast("ASGIReceiveCallable", connection.receive),
            cast("ASGISendCallable", connection.send),
        )

    bodies = [
        m["text"]
        for m in connection.sent
        if m["type"] == "websocket.send" and (m.get("text") or "").startswith("B")
    ]
    assert bodies == ['B{"size":10,"color":"a b"}']


@pytest.mark.anyio
async def test_websocket_rejects_client_end_payload() -> None:
    messages = _rpc_messages()
    messages[3] = {"type": "websocket.receive", "text": 'C{"inches": 10}'}

    service, sent = await _run(_scope(), _Connection(messages))

    assert len(sent) == 3
    assert sent[0] == "M[]"
    assert '"code": "internal"' in sent[1]
    assert "a Client-End-Stream message has no payload" in sent[1]
    assert sent[2] == 1002
    assert service.protocols == []


@pytest.mark.parametrize(
    ("index", "frame", "message"),
    [
        (1, b"M[]", "the Leading-Metadata message must be sent in a text frame"),
        (
            2,
            b'B{"inches": 10}',
            "a B message under the json codec must be sent in a text frame",
        ),
    ],
)
@pytest.mark.anyio
async def test_websocket_wrong_frame_type_is_protocol_error(
    index: int, frame: bytes, message: str
) -> None:
    messages = _rpc_messages()
    messages[index] = {"type": "websocket.receive", "bytes": frame}

    service, sent = await _run(_scope(), _Connection(messages))

    assert len(sent) == 3
    assert sent[0] == "M[]"
    assert '"code": "internal"' in sent[1]
    assert message in sent[1]
    assert sent[2] == 1002
    assert service.protocols == []


@pytest.mark.parametrize("body", ["B", "B{"])
@pytest.mark.anyio
async def test_websocket_undecodable_body_is_protocol_error(body: str) -> None:
    # The error keeps the code it has over HTTP, but the stream still ends
    # as it does for any other protocol error.
    messages = _rpc_messages()
    messages[2] = {"type": "websocket.receive", "text": body}

    service, sent = await _run(_scope(), _Connection(messages))

    assert len(sent) == 3
    assert sent[0] == "M[]"
    assert '"code": "invalid_argument"' in sent[1]
    assert "unmarshal message" in sent[1]
    assert sent[2] == 1002
    assert service.protocols == []


@pytest.mark.anyio
async def test_websocket_reserved_response_header_fails_rpc() -> None:
    class ReservedHeaderHaberdasher(_FixedHaberdasher):
        async def make_flexible_hat(
            self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
        ) -> Hat:
            ctx.response_headers["connect-custom"] = "1"
            ctx.response_headers["x-custom"] = "1"
            return await super().make_flexible_hat(request, ctx)

    _, sent = await _run(
        _scope(), _Connection(_rpc_messages(), hang=True), ReservedHeaderHaberdasher()
    )

    assert sent == [
        'M[["x-custom", "1"]]',
        (
            'S{"error": {"code": "internal", "message": "response metadata key '
            "'connect-custom' is reserved\"}}"
        ),
        1000,
    ]


@pytest.mark.anyio
async def test_websocket_reserved_response_trailer_fails_rpc() -> None:
    class ReservedTrailerHaberdasher(_FixedHaberdasher):
        async def make_flexible_hat(
            self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
        ) -> Hat:
            ctx.response_trailers["connect-custom"] = "1"
            ctx.response_trailers["x-custom"] = "1"
            return await super().make_flexible_hat(request, ctx)

    _, sent = await _run(
        _scope(), _Connection(_rpc_messages(), hang=True), ReservedTrailerHaberdasher()
    )

    assert sent == [
        "M[]",
        'B{"size":10,"color":"blue"}',
        (
            'S{"metadata": {"x-custom": ["1"]}, "error": {"code": "internal", '
            '"message": "response metadata key \'connect-custom\' is reserved"}}'
        ),
        1000,
    ]


class _HeaderEchoingHaberdasher(_FixedHaberdasher):
    """Responds with the color taken from a request header."""

    def __init__(self, header: str) -> None:
        super().__init__()
        self._header = header

    async def make_flexible_hat(
        self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
    ) -> Hat:
        size = await _last_size(request)
        self.protocols.append(ctx.protocol)
        values = ctx.request_headers.getall(self._header)
        return Hat(size=size.inches, color=",".join(values))


@pytest.mark.anyio
async def test_websocket_metadata_replaces_handshake_header() -> None:
    # Handshake header names are case-insensitive, so every spelling of the
    # name is replaced.
    scope = _scope()
    scope["headers"].append((b"X-Custom", b"from-handshake"))
    messages = _rpc_messages()
    messages[1] = {
        "type": "websocket.receive",
        "text": 'M[["x-custom", "from-metadata"]]',
    }

    service, sent = await _run(
        scope, _Connection(messages, hang=True), _HeaderEchoingHaberdasher("x-custom")
    )

    assert sent == ["M[]", 'B{"size":10,"color":"from-metadata"}', "S{}", 1000]
    assert service.protocols == [ProtocolType.WEBSOCKET]


@pytest.mark.anyio
async def test_websocket_allow_list_does_not_restrict_handshake() -> None:
    scope = _scope()
    scope["headers"].append((b"x-from-handshake", b"value"))

    service, sent = await _run(
        scope,
        _Connection(_rpc_messages(), hang=True),
        _HeaderEchoingHaberdasher("x-from-handshake"),
        allowed_headers=(),
    )

    assert sent == ["M[]", 'B{"size":10,"color":"value"}', "S{}", 1000]
    assert service.protocols == [ProtocolType.WEBSOCKET]


@pytest.mark.parametrize(
    ("metadata", "allowed_headers", "message"),
    [
        # The allow list is empty by default.
        (
            'M[["x-custom", "a"]]',
            (),
            "metadata key 'x-custom' is not on the server's allow list",
        ),
        # Proxy headers are no longer reserved, so they are refused only for
        # being missing from the allow list.
        (
            'M[["x-forwarded-for", "a"], ["forwarded", "b"], ["x-real-ip", "c"]]',
            (),
            (
                "metadata keys 'x-forwarded-for', 'forwarded', 'x-real-ip' are not "
                "on the server's allow list"
            ),
        ),
        # Refused keys are named in the order of the message.
        (
            'M[["x-c", "1"], ["x-test", "1"], ["x-a", "1"], ["x-b", "1"]]',
            ("x-test",),
            "metadata keys 'x-c', 'x-a', 'x-b' are not on the server's allow list",
        ),
        # A reserved key is reported before a key that is only unlisted.
        ('M[["x-a", "1"], ["cookie", "a"]]', (), "metadata key 'cookie' is reserved"),
    ],
)
@pytest.mark.anyio
async def test_websocket_refuses_metadata_not_on_allow_list(
    metadata: str, allowed_headers: tuple[str, ...], message: str
) -> None:
    messages = _rpc_messages()
    messages[1] = {"type": "websocket.receive", "text": metadata}

    service, sent = await _run(
        _scope(), _Connection(messages), allowed_headers=allowed_headers
    )

    assert sent == ["M[]", json_end_stream_error("internal", message), 1002]
    assert service.protocols == []


@pytest.mark.anyio
async def test_websocket_refused_keys_message_is_bounded() -> None:
    keys = [f"x-{letter}" for letter in "kjihgfedcba"]
    messages = _rpc_messages()
    messages[1] = {
        "type": "websocket.receive",
        "text": "M" + json.dumps([[key, "1"] for key in keys]),
    }

    _, sent = await _run(_scope(), _Connection(messages), allowed_headers=())

    first_ten = ", ".join(f"'{key}'" for key in keys[:10])
    assert sent[1] == json_end_stream_error(
        "internal",
        f"metadata keys {first_ten} and 1 more are not on the server's allow list",
    )


@pytest.mark.parametrize(
    ("allowed_headers", "accepted"),
    [
        # Allowed names are case-insensitive.
        (("X-Custom",), True),
        (("x-forwarded-for", "x-custom"), True),
        (("x-other",), False),
    ],
)
@pytest.mark.anyio
async def test_websocket_allow_list_matching(
    allowed_headers: tuple[str, ...], accepted: bool
) -> None:
    messages = _rpc_messages()
    messages[1] = {"type": "websocket.receive", "text": 'M[["x-custom", "a"]]'}

    service, sent = await _run(
        _scope(), _Connection(messages, hang=True), allowed_headers=allowed_headers
    )

    if accepted:
        assert sent == ["M[]", 'B{"size":10,"color":"blue"}', "S{}", 1000]
        assert service.protocols == [ProtocolType.WEBSOCKET]
    else:
        assert sent[2] == 1002
        assert service.protocols == []


@pytest.mark.parametrize(
    ("name", "message"),
    [
        ("x custom", "is not a valid HTTP field name"),
        ("", "is not a valid HTTP field name"),
        # A reserved name could never be accepted.
        ("Cookie", "is reserved and is never accepted"),
        ("connect-custom", "is reserved and is never accepted"),
        ("sec-custom", "is reserved and is never accepted"),
    ],
)
def test_invalid_allowed_header_name(name: str, message: str) -> None:
    with pytest.raises(ValueError, match=f"websocket_allowed_headers name .*{message}"):
        HaberdasherASGIApplication(
            _FixedHaberdasher(), websocket_allowed_headers=(name,)
        )


def test_allow_list_rejects_bare_string() -> None:
    # A string is an iterable of its characters, so it would be accepted and
    # then never match anything.
    with pytest.raises(
        TypeError,
        match="websocket_allowed_origins must be an iterable of strings, not a string",
    ):
        HaberdasherASGIApplication(
            _FixedHaberdasher(), websocket_allowed_origins="https://app.example.org"
        )
    with pytest.raises(
        TypeError,
        match="websocket_allowed_headers must be an iterable of strings, not a string",
    ):
        HaberdasherASGIApplication(
            _FixedHaberdasher(), websocket_allowed_headers="x-custom"
        )


@pytest.mark.anyio
async def test_websocket_rejects_unencodable_binary_metadata() -> None:
    # A -bin value is not checked as a field value, since invalid base64 is
    # only reported when it is decoded, but a lone surrogate can't be carried
    # in a header at all.
    messages = _rpc_messages()
    messages[1] = {
        "type": "websocket.receive",
        "text": 'M[["x-custom-bin", "\\ud800"]]',
    }

    service, sent = await _run(
        _scope(), _Connection(messages), allowed_headers=("x-custom-bin",)
    )

    assert sent == [
        "M[]",
        json_end_stream_error(
            "internal",
            "metadata key 'x-custom-bin' has a value that is not valid Unicode",
        ),
        1002,
    ]
    assert service.dispatched == []


@pytest.mark.anyio
async def test_websocket_accepts_invalid_base64_in_binary_metadata() -> None:
    # Invalid base64 is not a protocol error while the message is parsed.
    messages = _rpc_messages()
    messages[1] = {
        "type": "websocket.receive",
        "text": 'M[["x-custom-bin", "?\u00e9"]]',
    }

    service, sent = await _run(
        _scope(),
        _Connection(messages, hang=True),
        _HeaderEchoingHaberdasher("x-custom-bin"),
        allowed_headers=("x-custom-bin",),
    )

    assert sent == ["M[]", 'B{"size":10,"color":"?\u00e9"}', "S{}", 1000]
    assert service.protocols == [ProtocolType.WEBSOCKET]


def json_end_stream_error(code: str, message: str) -> str:
    return "S" + json.dumps({"error": {"code": code, "message": message}})


class _CatchingHaberdasher(_FixedHaberdasher):
    """Catches the request stream's error and responds as if it succeeded."""

    async def make_flexible_hat(
        self, request: AsyncIterator[Size], _ctx: RequestContext[Size, Hat], /
    ) -> Hat:
        try:
            async for _ in request:
                pass
        except ConnectError:
            pass
        return Hat(size=1, color="blue")


@pytest.mark.parametrize(
    ("message", "code", "error"),
    [
        pytest.param("X?", "internal", "unknown message marker 0x58", id="marker"),
        pytest.param("B{", "invalid_argument", "unmarshal message", id="decode"),
    ],
)
@pytest.mark.anyio
async def test_protocol_error_ends_stream_when_handler_catches_error(
    message: str, code: str, error: str
) -> None:
    # A protocol error ends the stream. The handler must not be able to
    # skip the offending message and complete the RPC.
    scope = _scope()
    connection = _Connection(
        [
            {"type": "websocket.connect"},
            {"type": "websocket.receive", "text": "M[]"},
            {"type": "websocket.receive", "text": 'B{"inches": 10}'},
            {"type": "websocket.receive", "text": message},
        ],
        hang=True,
    )

    _, sent = await _run(scope, connection, _CatchingHaberdasher())

    assert len(sent) == 3
    assert sent[0] == "M[]"
    assert f'"code": "{code}"' in sent[1]
    assert error in sent[1]
    assert sent[2] == 1002


@pytest.mark.anyio
async def test_websocket_server_timeout_bounds_leading_metadata() -> None:
    # The server's timeout protects it from a client that upgrades, sends no
    # deadline, and never sends its Leading-Metadata message.
    service = _FixedHaberdasher()
    app = HaberdasherASGIApplication(service, protocols=_PROTOCOLS, timeout=0.05)
    connection = _Connection([{"type": "websocket.connect"}], hang=True)

    with anyio.fail_after(5):
        await app(
            cast("WebSocketScope", _scope()),
            cast("ASGIReceiveCallable", connection.receive),
            cast("ASGISendCallable", connection.send),
        )

    sent = [
        m.get("text") if m["type"] == "websocket.send" else m["code"]
        for m in connection.sent
        if m["type"] in ("websocket.send", "websocket.close")
    ]
    assert sent == [
        "M[]",
        'S{"error": {"code": "deadline_exceeded", "message": "Request timed out"}}',
        1000,
    ]
    assert service.protocols == []


@pytest.mark.anyio
async def test_websocket_server_timeout_starts_at_handshake() -> None:
    # The client takes most of the server's timeout to send its
    # Leading-Metadata message, which leaves the handler the rest of it.
    class SlowConnection(_Connection):
        async def receive(self) -> dict[str, Any]:
            message = await super().receive()
            if message.get("text") == "M[]":
                await anyio.sleep(0.2)
            return message

    class SlowHaberdasher(_FixedHaberdasher):
        async def make_flexible_hat(
            self, request: AsyncIterator[Size], ctx: RequestContext[Size, Hat], /
        ) -> Hat:
            await anyio.sleep(0.2)
            return await super().make_flexible_hat(request, ctx)

    app = HaberdasherASGIApplication(
        SlowHaberdasher(), protocols=_PROTOCOLS, timeout=0.3
    )
    connection = SlowConnection(_rpc_messages(), hang=True)

    with anyio.fail_after(5):
        await app(
            cast("WebSocketScope", _scope()),
            cast("ASGIReceiveCallable", connection.receive),
            cast("ASGISendCallable", connection.send),
        )

    sent = [
        m.get("text") if m["type"] == "websocket.send" else m["code"]
        for m in connection.sent
        if m["type"] in ("websocket.send", "websocket.close")
    ]
    assert sent == [
        "M[]",
        'S{"error": {"code": "deadline_exceeded", "message": "Request timed out"}}',
        1000,
    ]


@pytest.mark.anyio
async def test_websocket_rejects_deeply_nested_metadata() -> None:
    messages = _rpc_messages()
    messages[1] = {
        "type": "websocket.receive",
        "text": "M" + "[" * 200_000 + "]" * 200_000,
    }

    service, sent = await _run(_scope(), _Connection(messages))

    assert sent == [
        "M[]",
        (
            'S{"error": {"code": "internal", "message": "Leading-Metadata '
            'payload is nested too deeply"}}'
        ),
        1002,
    ]
    assert service.protocols == []
