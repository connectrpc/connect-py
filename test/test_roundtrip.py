from __future__ import annotations

import asyncio
import base64
import json
import random
import struct
import sys
from io import BytesIO
from typing import TYPE_CHECKING, Any, cast
from wsgiref.util import setup_testing_defaults

import anyio
import anyio.lowlevel
import pytest
from pyqwest import Client, SyncClient
from pyqwest.testing import ASGITransport, WSGITransport

from connectrpc.code import Code
from connectrpc.codec import proto_binary_codec, proto_json_codec
from connectrpc.errors import ConnectError
from connectrpc.server import DEFAULT_READ_MAX_BYTES

from ._util import call, cancel_when, resolve_compression
from .connectrpc.example.haberdasher_connect import (
    Haberdasher,
    HaberdasherASGIApplication,
    HaberdasherClient,
    HaberdasherClientSync,
    HaberdasherSync,
    HaberdasherWSGIApplication,
)
from .connectrpc.example.haberdasher_pb import Hat, Size

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from asgiref.typing import HTTPDisconnectEvent, HTTPRequestEvent, HTTPScope

    from connectrpc.request import RequestContext


@pytest.mark.anyio
@pytest.mark.parametrize(
    "mode", ["async", pytest.param("sync", marks=pytest.mark.asyncio_only)]
)
@pytest.mark.parametrize("proto_json", [False, True])
@pytest.mark.parametrize("compression_name", ["gzip", "br", "zstd", "identity"])
async def test_roundtrip(mode: str, proto_json: bool, compression_name: str) -> None:
    compression = resolve_compression(compression_name)
    codec = proto_json_codec() if proto_json else None
    if mode == "async":

        class RoundtripHaberdasher(Haberdasher):
            async def make_hat(self, request, _ctx):
                return Hat(size=request.inches, color="green")

        app = HaberdasherASGIApplication(
            RoundtripHaberdasher(), compressions=[compression]
        )
        client = HaberdasherClient(
            "http://localhost",
            http_client=Client(ASGITransport(app)),
            codec=codec,
            send_compression=compression,
            accept_compression=[compression],
        )
    else:

        class RoundtripHaberdasherSync(HaberdasherSync):
            def make_hat(self, request, _ctx):
                return Hat(size=request.inches, color="green")

        app = HaberdasherWSGIApplication(
            RoundtripHaberdasherSync(), compressions=[compression]
        )
        client = HaberdasherClientSync(
            "http://localhost",
            http_client=SyncClient(WSGITransport(app)),
            codec=codec,
            send_compression=compression,
            accept_compression=[compression],
        )
    response = await call(client.make_hat, Size(inches=10))
    assert response == Hat(size=10, color="green")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "mode", ["async", pytest.param("sync", marks=pytest.mark.asyncio_only)]
)
@pytest.mark.parametrize(
    ("server_timeout", "client_timeout_ms", "expected_ms"),
    [
        pytest.param(None, None, None, id="unset"),
        pytest.param(1.0, None, 1000, id="server"),
        pytest.param(None, 1000, 1000, id="client"),
        pytest.param(1.0, 2000, 1000, id="server_shorter"),
        pytest.param(2.0, 1000, 1000, id="client_shorter"),
    ],
)
async def test_server_timeout_is_minimum(
    mode: str,
    server_timeout: float | None,
    client_timeout_ms: int | None,
    expected_ms: int | None,
) -> None:
    handler_timeout_ms: list[float | None] = []
    if mode == "async":

        class TimeoutHaberdasher(Haberdasher):
            async def make_hat(self, request, ctx):
                handler_timeout_ms.append(ctx.timeout_ms)
                return Hat(size=request.inches)

        app = HaberdasherASGIApplication(TimeoutHaberdasher(), timeout=server_timeout)
        client = HaberdasherClient(
            "http://localhost",
            http_client=Client(ASGITransport(app)),
            timeout_ms=client_timeout_ms,
        )
    else:

        class TimeoutHaberdasherSync(HaberdasherSync):
            def make_hat(self, request, ctx):
                handler_timeout_ms.append(ctx.timeout_ms)
                return Hat(size=request.inches)

        app = HaberdasherWSGIApplication(
            TimeoutHaberdasherSync(), timeout=server_timeout
        )
        client = HaberdasherClientSync(
            "http://localhost",
            http_client=SyncClient(WSGITransport(app)),
            timeout_ms=client_timeout_ms,
        )
    await call(client.make_hat, Size(inches=10))

    [timeout_ms] = handler_timeout_ms
    if expected_ms is None:
        assert timeout_ms is None
    else:
        assert timeout_ms is not None
        assert timeout_ms > expected_ms - 500
        if sys.platform == "win32" and sys.version_info < (3, 13):
            # Work around low timer resolution on old Python.
            return
        # Less than the longer of the two, so the shorter one is in effect.
        assert timeout_ms <= expected_ms


# A request and a response containing a field the receiver's schema doesn't have,
# as would happen when the peer is built against a newer version of the schema.
_UNKNOWN_FIELD_REQUEST = b'{"inches": 10, "notAField": true}'
_UNKNOWN_FIELD_RESPONSE = b'{"size": 10, "color": "green", "notAField": true}'


@pytest.mark.parametrize("ignore_unknown_fields", [True, False])
def test_roundtrip_sync_unknown_request_field(ignore_unknown_fields: bool) -> None:
    requests: list[Size] = []

    class RoundtripHaberdasherSync(HaberdasherSync):
        def make_hat(self, request, _ctx):
            requests.append(request)
            return Hat(size=request.inches, color="green")

    app = HaberdasherWSGIApplication(
        RoundtripHaberdasherSync(),
        codecs=[
            proto_binary_codec(),
            proto_json_codec(ignore_unknown_fields=ignore_unknown_fields),
        ],
    )
    response = SyncClient(transport=WSGITransport(app=app)).post(
        "http://localhost/connectrpc.example.Haberdasher/MakeHat",
        content=_UNKNOWN_FIELD_REQUEST,
        headers={"content-type": "application/json"},
    )
    if ignore_unknown_fields:
        assert response.status == 200
        assert response.json() == {"size": 10, "color": "green"}
        assert requests == [Size(inches=10)]
    else:
        # The WSGI and ASGI servers report a decode failure with different
        # codes, so only assert that the request was rejected.
        assert response.status >= 400
        error = response.json()
        assert isinstance(error, dict)
        assert isinstance(error["message"], str)
        assert "notAField" in error["message"]
        assert requests == []


@pytest.mark.parametrize("ignore_unknown_fields", [True, False])
@pytest.mark.anyio
async def test_roundtrip_async_unknown_request_field(
    ignore_unknown_fields: bool,
) -> None:
    requests: list[Size] = []

    class RoundtripHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx):
            requests.append(request)
            return Hat(size=request.inches, color="green")

    app = HaberdasherASGIApplication(
        RoundtripHaberdasher(),
        codecs=[
            proto_binary_codec(),
            proto_json_codec(ignore_unknown_fields=ignore_unknown_fields),
        ],
    )
    response = await Client(ASGITransport(app)).post(
        "http://localhost/connectrpc.example.Haberdasher/MakeHat",
        content=_UNKNOWN_FIELD_REQUEST,
        headers={"content-type": "application/json"},
    )
    if ignore_unknown_fields:
        assert response.status == 200
        assert response.json() == {"size": 10, "color": "green"}
        assert requests == [Size(inches=10)]
    else:
        assert response.status >= 400
        error = response.json()
        assert isinstance(error, dict)
        assert isinstance(error["message"], str)
        assert "notAField" in error["message"]
        assert requests == []


@pytest.mark.parametrize("ignore_unknown_fields", [True, False])
def test_roundtrip_sync_unknown_response_field(ignore_unknown_fields: bool) -> None:
    def app(_environ, start_response):
        start_response(
            "200 OK",
            [
                ("content-type", "application/json"),
                ("content-length", str(len(_UNKNOWN_FIELD_RESPONSE))),
            ],
        )
        return [_UNKNOWN_FIELD_RESPONSE]

    with HaberdasherClientSync(
        "http://localhost",
        http_client=SyncClient(WSGITransport(app=app)),
        codec=proto_json_codec(ignore_unknown_fields=ignore_unknown_fields),
    ) as client:
        if ignore_unknown_fields:
            assert client.make_hat(request=Size(inches=10)) == Hat(
                size=10, color="green"
            )
        else:
            with pytest.raises(ConnectError, match="notAField"):
                client.make_hat(request=Size(inches=10))


@pytest.mark.parametrize("ignore_unknown_fields", [True, False])
@pytest.mark.anyio
async def test_roundtrip_async_unknown_response_field(
    ignore_unknown_fields: bool,
) -> None:
    async def app(_scope, _receive, send):
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(_UNKNOWN_FIELD_RESPONSE)).encode()),
                ],
            }
        )
        await send({"type": "http.response.body", "body": _UNKNOWN_FIELD_RESPONSE})

    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(ASGITransport(app)),
        codec=proto_json_codec(ignore_unknown_fields=ignore_unknown_fields),
    ) as client:
        if ignore_unknown_fields:
            assert await client.make_hat(request=Size(inches=10)) == Hat(
                size=10, color="green"
            )
        else:
            with pytest.raises(ConnectError, match="notAField"):
                await client.make_hat(request=Size(inches=10))


@pytest.mark.anyio
@pytest.mark.parametrize(
    "mode", ["async", pytest.param("sync", marks=pytest.mark.asyncio_only)]
)
async def test_roundtrip_connect_get_empty_request(mode: str) -> None:
    compression = resolve_compression("identity")
    if mode == "async":

        class RoundtripHaberdasher(Haberdasher):
            async def make_hat(self, request, _ctx):
                return Hat(size=request.inches, color="green")

        app = HaberdasherASGIApplication(
            RoundtripHaberdasher(), compressions=[compression]
        )
        client = HaberdasherClient(
            "http://localhost",
            http_client=Client(ASGITransport(app)),
            send_compression=compression,
            accept_compression=[compression],
        )
        response = await client.make_hat(Size(), use_get=True)
    else:

        class RoundtripHaberdasherSync(HaberdasherSync):
            def make_hat(self, request, _ctx):
                return Hat(size=request.inches, color="green")

        app = HaberdasherWSGIApplication(
            RoundtripHaberdasherSync(), compressions=[compression]
        )
        client = HaberdasherClientSync(
            "http://localhost",
            http_client=SyncClient(WSGITransport(app)),
            send_compression=compression,
            accept_compression=[compression],
        )
        response = client.make_hat(Size(), use_get=True)
    assert response == Hat(size=0, color="green")


@pytest.mark.parametrize("proto_json", [False, True])
@pytest.mark.parametrize("compression_name", ["gzip", "br", "zstd", "identity"])
@pytest.mark.anyio
async def test_roundtrip_response_stream_async(
    proto_json: bool, compression_name: str
) -> None:
    class StreamingHaberdasher(Haberdasher):
        async def make_similar_hats(self, request, _ctx):
            yield Hat(size=request.inches, color="green")
            yield Hat(size=request.inches, color="red")
            yield Hat(size=request.inches, color="blue")
            raise ConnectError(Code.RESOURCE_EXHAUSTED, "No more hats available")

    compression = resolve_compression(compression_name)
    app = HaberdasherASGIApplication(StreamingHaberdasher(), compressions=[compression])
    transport = ASGITransport(app)

    hats: list[Hat] = []
    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(transport=transport),
        codec=proto_json_codec() if proto_json else None,
        send_compression=compression,
        accept_compression=[compression],
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            async for h in client.make_similar_hats(request=Size(inches=10)):
                hats.append(h)
    assert hats[0].size == 10
    assert hats[0].color == "green"
    assert hats[1].size == 10
    assert hats[1].color == "red"
    assert hats[2].size == 10
    assert hats[2].color == "blue"

    assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
    assert exc_info.value.message == "No more hats available"


@pytest.mark.anyio
async def test_response_stream_deadline_during_consumer_work_async(
    anyio_backend: str,
) -> None:
    """A deadline that passes while the caller handles a message fails the stream, not the caller's task."""

    class StreamingHaberdasher(Haberdasher):
        async def make_similar_hats(self, request, _ctx):
            for color in ("green", "red", "blue"):
                yield Hat(size=request.inches, color=color)

    app = HaberdasherASGIApplication(StreamingHaberdasher())
    hats: list[Hat] = []
    async with HaberdasherClient(
        "http://localhost", http_client=Client(transport=ASGITransport(app))
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            async for h in client.make_similar_hats(
                request=Size(inches=10), timeout_ms=50
            ):
                hats.append(h)
                await anyio.sleep(0.1)

    assert [h.color for h in hats] == ["green"]
    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    if anyio_backend == "asyncio":
        task = asyncio.current_task()
        assert task is not None
        assert task.cancelling() == 0


def _payload(compressible: bool) -> str:
    if compressible:
        return "X" * 1000
    rng = random.Random(42)  # noqa: S311 # deterministic incompressible data
    return "".join(chr(rng.randint(0x20, 0x7E)) for _ in range(1000))


@pytest.mark.parametrize("compressible", [False, True])
@pytest.mark.parametrize("client_bad", [False, True])
@pytest.mark.parametrize("compression_name", ["gzip", "br", "zstd", "identity"])
def test_message_limit_sync(
    client_bad: bool, compression_name: str, compressible: bool
) -> None:
    requests: list[Size] = []
    responses: list[Hat] = []

    good_size = Size(description="good")
    bad_size = Size(description=_payload(compressible))
    good_hat = Hat(color="good")
    bad_hat = Hat(color=_payload(compressible))

    class LargeHaberdasher(HaberdasherSync):
        def make_hat(self, request, _ctx):
            requests.append(request)
            return good_hat if client_bad else bad_hat

        def make_various_hats(self, request: Iterator[Size], _ctx) -> Iterator[Hat]:
            for size in request:
                requests.append(size)
            yield Hat(color="good")
            yield good_hat if client_bad else bad_hat

    compression = resolve_compression(compression_name)
    app = HaberdasherWSGIApplication(
        LargeHaberdasher(), read_max_bytes=100, compressions=[compression]
    )
    transport = WSGITransport(app)
    with HaberdasherClientSync(
        "http://localhost",
        http_client=SyncClient(transport),
        send_compression=compression,
        accept_compression=[compression],
        read_max_bytes=100,
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            client.make_hat(request=bad_size if client_bad else good_size)
        assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
        assert exc_info.value.message == "message is larger than configured max 100"
        if client_bad:
            assert len(requests) == 0
        else:
            assert len(requests) == 1
        assert len(responses) == 0

        requests = []
        responses = []

        with pytest.raises(ConnectError) as exc_info:

            def request_stream():
                yield good_size
                yield bad_size if client_bad else good_size

            for h in client.make_various_hats(request=request_stream()):
                responses.append(h)
        assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
        assert exc_info.value.message == "message is larger than configured max 100"
        if client_bad:
            assert len(requests) == 1
            assert len(responses) == 0
        else:
            assert len(requests) == 2
            assert len(responses) == 1


@pytest.mark.parametrize("compressible", [False, True])
@pytest.mark.parametrize("client_bad", [False, True])
@pytest.mark.parametrize("compression_name", ["gzip", "br", "zstd", "identity"])
@pytest.mark.anyio
async def test_message_limit_async(
    client_bad: bool, compression_name: str, compressible: bool
) -> None:
    requests: list[Size] = []
    responses: list[Hat] = []

    good_size = Size(description="good")
    bad_size = Size(description=_payload(compressible))
    good_hat = Hat(color="good")
    bad_hat = Hat(color=_payload(compressible))

    class LargeHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx):
            requests.append(request)
            return good_hat if client_bad else bad_hat

        async def make_various_hats(
            self, request: AsyncIterator[Size], _ctx
        ) -> AsyncIterator[Hat]:
            async for size in request:
                requests.append(size)
            yield Hat(color="good")
            yield good_hat if client_bad else bad_hat

    compression = resolve_compression(compression_name)
    app = HaberdasherASGIApplication(
        LargeHaberdasher(), read_max_bytes=100, compressions=[compression]
    )
    transport = ASGITransport(app)
    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(transport=transport),
        send_compression=compression,
        accept_compression=[compression],
        read_max_bytes=100,
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            await client.make_hat(request=bad_size if client_bad else good_size)
        assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
        assert exc_info.value.message == "message is larger than configured max 100"
        if client_bad:
            assert len(requests) == 0
        else:
            assert len(requests) == 1
        assert len(responses) == 0

        requests = []
        responses = []

        with pytest.raises(ConnectError) as exc_info:

            async def request_stream():
                yield good_size
                yield bad_size if client_bad else good_size

            async for h in client.make_various_hats(request=request_stream()):
                responses.append(h)
        assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
        assert exc_info.value.message == "message is larger than configured max 100"
        if client_bad:
            assert len(requests) == 1
            assert len(responses) == 0
        else:
            assert len(requests) == 2
            assert len(responses) == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    "mode", ["async", pytest.param("sync", marks=pytest.mark.asyncio_only)]
)
@pytest.mark.parametrize("large", [False, True])
async def test_message_limit_unary_error(mode: str, large: bool) -> None:
    message = "x" * 100 if large else "small"
    if mode == "async":

        class FailingHaberdasher(Haberdasher):
            async def make_hat(self, _request, _ctx):
                raise ConnectError(Code.FAILED_PRECONDITION, message)

        client = HaberdasherClient(
            "http://localhost",
            http_client=Client(
                ASGITransport(HaberdasherASGIApplication(FailingHaberdasher()))
            ),
            read_max_bytes=100,
        )
    else:

        class FailingHaberdasherSync(HaberdasherSync):
            def make_hat(self, _request, _ctx):
                raise ConnectError(Code.FAILED_PRECONDITION, message)

        client = HaberdasherClientSync(
            "http://localhost",
            http_client=SyncClient(
                WSGITransport(HaberdasherWSGIApplication(FailingHaberdasherSync()))
            ),
            read_max_bytes=100,
        )
    with pytest.raises(ConnectError) as exc_info:
        await call(client.make_hat, Size())
    if large:
        assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
        assert exc_info.value.message == "message is larger than configured max 100"
    else:
        assert exc_info.value.code == Code.FAILED_PRECONDITION
        assert exc_info.value.message == message


# The size of a description that results in exactly 4MB+1 on the wire.
_BIG_DESCRIPTION_LENGTH = DEFAULT_READ_MAX_BYTES + 1 - 5


@pytest.mark.anyio
@pytest.mark.parametrize(
    "mode", ["async", pytest.param("sync", marks=pytest.mark.asyncio_only)]
)
@pytest.mark.parametrize("unlimited", [False, True])
async def test_message_limit_default(mode: str, unlimited: bool) -> None:
    big_size = Size(description="X" * _BIG_DESCRIPTION_LENGTH)
    assert len(big_size.to_binary()) == DEFAULT_READ_MAX_BYTES + 1
    # We specifically want to test not setting vs setting to None
    if mode == "async":

        class EchoSizeHaberdasher(Haberdasher):
            async def make_hat(self, request, _ctx):
                return Hat(size=len(request.description))

        app = (
            HaberdasherASGIApplication(EchoSizeHaberdasher(), read_max_bytes=None)
            if unlimited
            else HaberdasherASGIApplication(EchoSizeHaberdasher())
        )
        client = HaberdasherClient(
            "http://localhost", http_client=Client(ASGITransport(app))
        )
    else:

        class EchoSizeHaberdasherSync(HaberdasherSync):
            def make_hat(self, request, _ctx):
                return Hat(size=len(request.description))

        app = (
            HaberdasherWSGIApplication(EchoSizeHaberdasherSync(), read_max_bytes=None)
            if unlimited
            else HaberdasherWSGIApplication(EchoSizeHaberdasherSync())
        )
        client = HaberdasherClientSync(
            "http://localhost", http_client=SyncClient(WSGITransport(app))
        )
    if unlimited:
        response = await call(client.make_hat, big_size)
        assert response == Hat(size=_BIG_DESCRIPTION_LENGTH)
    else:
        with pytest.raises(ConnectError) as exc_info:
            await call(client.make_hat, big_size)
        assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
        assert (
            exc_info.value.message
            == f"message is larger than configured max {DEFAULT_READ_MAX_BYTES}"
        )


@pytest.mark.anyio
async def test_server_stream_client_disconnect() -> None:
    """Server streaming generator should be closed when the client disconnects.

    Regression test for https://github.com/connectrpc/connect-py/issues/174.
    """
    generator_closed = anyio.Event()

    class InfiniteHaberdasher(Haberdasher):
        async def make_similar_hats(self, request, _ctx):
            try:
                while True:
                    yield Hat(size=request.inches, color="green")
                    await anyio.lowlevel.checkpoint()  # yield control to event loop
            finally:
                generator_closed.set()

    app = HaberdasherASGIApplication(InfiniteHaberdasher())

    # Encode a Connect protocol (application/connect+proto) request for Size(inches=10).
    request_bytes = Size(inches=10).to_binary()
    request_body = struct.pack(">BI", 0, len(request_bytes)) + request_bytes

    # We invoke the ASGI app directly rather than using a real client with a
    # short timeout because a real client could trigger the disconnect before the
    # request body has been fully read, which would be a different code path.
    disconnect_trigger = anyio.Event()
    response_count = 0
    call_count = 0

    async def receive() -> HTTPRequestEvent | HTTPDisconnectEvent:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return {"type": "http.request", "body": request_body, "more_body": False}
        # Block until the test is ready to simulate a disconnect.
        await disconnect_trigger.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        nonlocal response_count
        if message.get("type") == "http.response.body" and message.get(
            "more_body", False
        ):
            response_count += 1
            if response_count >= 3:
                disconnect_trigger.set()

    scope = _make_similar_hats_scope()

    with anyio.fail_after(5):
        await app(scope, receive, send)

    assert generator_closed.is_set(), (
        "generator should be closed after client disconnect"
    )


@pytest.mark.anyio
# trio doesn't cancel stream handlers on disconnect. See test_server_trio.
@pytest.mark.asyncio_only
async def test_server_stream_client_disconnect_while_blocked() -> None:
    """A handler blocked between messages is cancelled when the client disconnects."""
    events: list[str] = []

    class BlockedHaberdasher(Haberdasher):
        async def make_similar_hats(self, request, _ctx):
            try:
                yield Hat(size=request.inches)
                await anyio.Event().wait()
            finally:
                events.append("handler closed")

    class WrappingInterceptor:
        async def intercept_server_stream(self, call_next, request, ctx):
            try:
                async for response in call_next(request, ctx):
                    yield response
            finally:
                events.append("interceptor closed")

    class Recorder:
        async def on_start(self, ctx):
            pass

        async def on_end(self, _token, _ctx, error):
            code = error.code.value if isinstance(error, ConnectError) else error
            events.append(f"on_end {code}")

    app = HaberdasherASGIApplication(
        BlockedHaberdasher(), interceptors=[Recorder(), WrappingInterceptor()]
    )

    request_bytes = Size(inches=10).to_binary()
    request_body = struct.pack(">BI", 0, len(request_bytes)) + request_bytes

    first_message_sent = anyio.Event()
    sent_request = False
    sent: list[bytes] = []

    async def receive() -> HTTPRequestEvent | HTTPDisconnectEvent:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": request_body, "more_body": False}
        await first_message_sent.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.body":
            sent.append(message["body"])
            first_message_sent.set()

    scope = _make_similar_hats_scope()

    with anyio.fail_after(1):
        await app(scope, receive, send)

    assert events == ["handler closed", "interceptor closed", "on_end canceled"]
    assert len(sent) == 2
    end = sent[-1]
    assert end[0] & 0b10, "last body is the end-of-stream message"
    assert json.loads(end[5:]) == {
        "error": {"code": "canceled", "message": "Client disconnected"}
    }


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "http_method", "content_type"),
    [
        pytest.param("MakeHat", "POST", b"application/proto", id="connect_unary"),
        pytest.param("MakeHat", "GET", b"", id="connect_unary_get"),
        # trio doesn't cancel stream handlers on disconnect. See
        # test_server_trio.
        pytest.param(
            "MakeHat",
            "POST",
            b"application/grpc",
            id="grpc_unary",
            marks=pytest.mark.asyncio_only,
        ),
        pytest.param(
            "MakeFlexibleHat",
            "POST",
            b"application/connect+proto",
            id="client_stream",
            marks=pytest.mark.asyncio_only,
        ),
        pytest.param(
            "MakeVariousHats",
            "POST",
            b"application/connect+proto",
            id="bidi_stream",
            marks=pytest.mark.asyncio_only,
        ),
    ],
)
async def test_client_disconnect_cancels_blocked_handler(
    method: str, http_method: str, content_type: bytes
) -> None:
    """A handler blocked after the request has been read is cancelled on disconnect.

    A disconnect is only delivered by receive(), which also delivers the
    request body, so a stream handler that reads the whole request is covered
    the same as a unary one.
    """
    events: list[str] = []
    blocked = anyio.Event()

    class BlockedHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx):
            await self._block()
            return Hat(size=request.inches)

        async def make_flexible_hat(self, request, _ctx):
            async for _ in request:
                pass
            await self._block()
            return Hat()

        async def make_various_hats(self, request, _ctx):
            async for size in request:
                yield Hat(size=size.inches)
            await self._block()

        async def _block(self):
            try:
                blocked.set()
                await anyio.Event().wait()
            finally:
                events.append("handler cleaned up")

    class Recorder:
        async def on_start(self, ctx):
            pass

        async def on_end(self, _token, _ctx, error):
            code = error.code.value if isinstance(error, ConnectError) else error
            events.append(f"on_end {code}")

    app = HaberdasherASGIApplication(BlockedHaberdasher(), interceptors=[Recorder()])

    request_bytes = Size(inches=10).to_binary()
    query_string = b""
    if http_method == "GET":
        request_body = b""
        message = base64.urlsafe_b64encode(request_bytes).rstrip(b"=")
        query_string = b"encoding=proto&base64=1&message=" + message
    elif content_type == b"application/proto":
        request_body = request_bytes
    else:
        request_body = struct.pack(">BI", 0, len(request_bytes)) + request_bytes
    sent_request = False
    sent: list[dict] = []

    async def receive() -> HTTPRequestEvent | HTTPDisconnectEvent:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": request_body, "more_body": False}
        await blocked.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    path = f"/connectrpc.example.Haberdasher/{method}"
    scope: HTTPScope = {
        "type": "http",
        "asgi": {"spec_version": "2.0", "version": "3.0"},
        "http_version": "2",
        "method": http_method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": query_string,
        "root_path": "",
        "headers": [(b"content-type", content_type)] if content_type else [],
        "client": None,
        "server": None,
        "extensions": {"http.response.trailers": {}},
    }

    # Without the watch, the handler blocks until the test's timeout.
    with anyio.fail_after(1):
        await app(scope, receive, send)

    assert events == ["handler cleaned up", "on_end canceled"]
    types = [m["type"].removeprefix("http.response.") for m in sent]
    if content_type == b"application/grpc":
        assert types == ["start", "body", "trailers"]
        trailers = dict(sent[-1]["headers"])
        assert trailers[b"grpc-status"] == b"1"
        assert trailers[b"grpc-message"] == b"Client%20disconnected"
    elif method == "MakeHat":
        assert types == ["start", "body"]
        assert sent[0]["status"] == 499
        assert json.loads(sent[1]["body"]) == {
            "code": "canceled",
            "message": "Client disconnected",
        }
    else:
        # The bidi handler echoes the request message before it blocks.
        assert types == ["start", "body", "body"][: 2 + (method == "MakeVariousHats")]
        end = sent[-1]["body"]
        assert end[0] & 0b10, "last body is the end-of-stream message"
        assert json.loads(end[5:]) == {
            "error": {"code": "canceled", "message": "Client disconnected"}
        }


@pytest.mark.anyio
# Patches the asyncio event loop's clock.
@pytest.mark.asyncio_only
async def test_client_disconnects_as_deadline_fires() -> None:
    """A disconnect noticed while the deadline's cancellation is in flight is harmless.

    The client's own deadline is the same as the server's, so it typically
    disconnects at the same moment the server's deadline fires.
    """
    events: list[str] = []
    cancelled = anyio.Event()

    class BlockedHaberdasher(Haberdasher):
        async def make_similar_hats(self, request, _ctx):
            try:
                yield Hat(size=request.inches)
                await anyio.Event().wait()
            finally:
                events.append("handler cleaned up")
                cancelled.set()
                # Let the watch report the disconnect before the scope exits.
                await anyio.lowlevel.checkpoint()
                await anyio.lowlevel.checkpoint()

    class Recorder:
        async def on_start(self, ctx):
            pass

        async def on_end(self, _token, _ctx, error):
            code = error.code.value if isinstance(error, ConnectError) else error
            events.append(f"on_end {code}")

    app = HaberdasherASGIApplication(BlockedHaberdasher(), interceptors=[Recorder()])
    request_bytes = Size(inches=10).to_binary()
    request_body = struct.pack(">BI", 0, len(request_bytes)) + request_bytes
    sent_request = False
    sent: list[bytes] = []

    async def receive() -> HTTPRequestEvent | HTTPDisconnectEvent:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": request_body, "more_body": False}
        await cancelled.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.body":
            sent.append(message["body"])

    scope = _make_similar_hats_scope()
    scope["headers"] = [*scope["headers"], (b"connect-timeout-ms", b"20")]

    # Give the loop the clock of Windows before Python 3.13, which advances in
    # steps of about 16ms: the deadline then fires while the clock still reads
    # before it, so the outcome can't be decided by reading the clock.
    loop: Any = asyncio.get_running_loop()
    resolution = loop._clock_resolution = 0.0156
    real_time = loop.time
    loop.time = lambda: real_time() // resolution * resolution

    with anyio.fail_after(1):
        await app(scope, receive, send)

    assert events == ["handler cleaned up", "on_end deadline_exceeded"]
    end = sent[-1]
    assert end[0] & 0b10, "last body is the end-of-stream message"
    assert json.loads(end[5:]) == {
        "error": {"code": "deadline_exceeded", "message": "Request timed out"}
    }


@pytest.mark.anyio
@pytest.mark.parametrize("unary", [False, True], ids=["stream", "unary"])
async def test_failed_send_ends_response(unary: bool) -> None:
    """A send the server rejects is raised to it, with nothing sent after it.

    Sending an error response or the end of the stream after that would only
    fail again, replacing the error that explains what happened.
    """
    errors: list[Exception | None] = []

    class SimpleHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx):
            return Hat(size=request.inches)

        async def make_similar_hats(self, request, _ctx):
            yield Hat(size=request.inches)

    class Recorder:
        async def on_start(self, ctx):
            pass

        async def on_end(self, _token, _ctx, error):
            errors.append(error)

    app = HaberdasherASGIApplication(SimpleHaberdasher(), interceptors=[Recorder()])
    request_bytes = Size(inches=10).to_binary()
    if unary:
        method, content_type, request_body = (
            "MakeHat",
            b"application/proto",
            request_bytes,
        )
    else:
        method, content_type = "MakeSimilarHats", b"application/connect+proto"
        request_body = struct.pack(">BI", 0, len(request_bytes)) + request_bytes
    sent_request = False
    sent: list[dict] = []
    connection_lost = OSError("connection lost")

    async def receive() -> HTTPRequestEvent:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": request_body, "more_body": False}
        await anyio.Event().wait()
        raise AssertionError

    async def send(message):
        sent.append(message)
        if message["type"] == "http.response.body":
            raise connection_lost

    path = f"/connectrpc.example.Haberdasher/{method}"
    scope: HTTPScope = {
        "type": "http",
        "asgi": {"spec_version": "2.0", "version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", content_type)],
        "client": None,
        "server": None,
        "extensions": None,
    }

    with pytest.raises(OSError, match="connection lost") as exc_info:
        await app(scope, receive, send)

    assert exc_info.value is connection_lost
    assert [m["type"] for m in sent] == ["http.response.start", "http.response.body"]
    # A unary response is sent after on_end; a stream's failure reaches it.
    assert errors == [None] if unary else [connection_lost]


@pytest.mark.anyio
async def test_server_cancelled_with_failed_send() -> None:
    """The cancellation propagates even if the error response can't be sent."""
    blocked = anyio.Event()

    class BlockedHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx):
            blocked.set()
            await anyio.Event().wait()
            return Hat(size=request.inches)

    app = HaberdasherASGIApplication(BlockedHaberdasher())
    sent_request = False

    async def receive() -> HTTPRequestEvent:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {
                "type": "http.request",
                "body": Size(inches=10).to_binary(),
                "more_body": False,
            }
        await anyio.Event().wait()
        raise AssertionError

    async def send(_message):
        msg = "connection lost"
        raise OSError(msg)

    scope: HTTPScope = {
        "type": "http",
        "asgi": {"spec_version": "2.0", "version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/connectrpc.example.Haberdasher/MakeHat",
        "raw_path": b"/connectrpc.example.Haberdasher/MakeHat",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", b"application/proto")],
        "client": None,
        "server": None,
        "extensions": None,
    }

    raised = await cancel_when(blocked, lambda: app(scope, receive, send))
    assert isinstance(raised, anyio.get_cancelled_exc_class())


def _make_similar_hats_scope() -> HTTPScope:
    return {
        "type": "http",
        "asgi": {"spec_version": "2.0", "version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/connectrpc.example.Haberdasher/MakeSimilarHats",
        "raw_path": b"/connectrpc.example.Haberdasher/MakeSimilarHats",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", b"application/connect+proto")],
        "client": None,
        "server": None,
        "extensions": None,
    }


@pytest.mark.parametrize("unary", [False, True], ids=["stream", "unary"])
@pytest.mark.parametrize(
    "on_end_fails", [False, True], ids=["on_end-ok", "on_end-fails"]
)
@pytest.mark.anyio
async def test_server_cancelled(unary: bool, on_end_fails: bool) -> None:
    """A cancelled request is answered, then the cancellation propagates.

    The answer is CANCELED unless an on_end hook fails.
    """
    events: list[str] = []
    blocked = anyio.Event()
    on_end_error = RuntimeError("on_end failed")

    class BlockedHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx):
            await self._block()
            return Hat(size=request.inches)

        async def make_similar_hats(self, request, _ctx):
            yield Hat(size=request.inches)
            await self._block()

        async def _block(self):
            try:
                blocked.set()
                await anyio.Event().wait()
            finally:
                events.append("handler cleaned up")

    class Recorder:
        async def on_start(self, ctx: RequestContext) -> None:  # noqa: ARG002
            return None

        async def on_end(
            self, _token: None, _ctx: RequestContext, error: Exception | None, /
        ) -> None:
            await anyio.lowlevel.checkpoint()
            code = error.code.value if isinstance(error, ConnectError) else error
            events.append(f"on_end {code}")
            if on_end_fails:
                raise on_end_error

    app = HaberdasherASGIApplication(BlockedHaberdasher(), interceptors=[Recorder()])
    request_bytes = Size(inches=10).to_binary()
    if unary:
        method, content_type, request_body = (
            "MakeHat",
            b"application/proto",
            request_bytes,
        )
    else:
        method, content_type = "MakeSimilarHats", b"application/connect+proto"
        request_body = struct.pack(">BI", 0, len(request_bytes)) + request_bytes
    sent_request = False
    sent: list[dict] = []

    async def receive() -> HTTPRequestEvent:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": request_body, "more_body": False}
        await anyio.Event().wait()
        raise AssertionError

    async def send(message):
        sent.append(message)

    scope: HTTPScope = {
        "type": "http",
        "asgi": {"spec_version": "2.0", "version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": f"/connectrpc.example.Haberdasher/{method}",
        "raw_path": f"/connectrpc.example.Haberdasher/{method}".encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", content_type)],
        "client": None,
        "server": None,
        "extensions": None,
    }

    raised = await cancel_when(blocked, lambda: app(scope, receive, send))
    assert isinstance(raised, anyio.get_cancelled_exc_class())

    assert events == ["handler cleaned up", "on_end canceled"]
    if on_end_fails:
        # The hook's error replaces CANCELED in the response.
        status, error = 500, {"code": "unknown", "message": "on_end failed"}
    else:
        status, error = 499, {"code": "canceled", "message": "Request was cancelled"}
    if unary:
        assert [m["type"] for m in sent] == [
            "http.response.start",
            "http.response.body",
        ]
        assert sent[0]["status"] == status
        assert json.loads(sent[1]["body"]) == error
    else:
        assert [m["type"] for m in sent] == ["http.response.start"] + [
            "http.response.body"
        ] * 2
        end = sent[-1]["body"]
        assert end[0] & 0b10, "last body is the end-of-stream message"
        assert json.loads(end[5:]) == {"error": error}


# The server reads header values and query strings as Latin-1, as WSGI servers
# do (PEP 3333), so any bytes decode the same in both apps. A GET message
# without base64 reaches the codec as the exact bytes the client percent-encoded
# or sent raw, and is rejected unless those bytes are UTF-8.
@pytest.mark.parametrize(
    ("header", "query", "request_message"),
    [
        (b"plain", None, Size(inches=10)),
        (b"caf\xe9", None, Size(inches=10)),
        (b"caf\xc3\xa9", None, Size(inches=10)),
        (
            b"plain",
            b"encoding=json&message=%7B%22description%22%3A%22caf%C3%A9%22%7D",
            Size(description="caf\xe9"),
        ),
        (
            b"plain",
            'encoding=json&message={"description":"caf\xe9"}'.encode(),
            Size(description="caf\xe9"),
        ),
        (b"plain", b"encoding=proto&message=%08%FF%01", None),
        (b"plain", b"encoding=proto&message=\x08\xff\x01", None),
        (b"plain", b"encoding=json&message=%7B%7D&x=\xe9", Size()),
    ],
)
@pytest.mark.anyio
async def test_request_bytes(
    header: bytes, query: bytes | None, request_message: Size | None
) -> None:
    seen: list[tuple[str | None, Size]] = []

    class RecordingHaberdasher(Haberdasher):
        async def make_hat(self, request, ctx):
            seen.append((ctx.request_headers.get("x-test"), request))
            return Hat()

    class RecordingHaberdasherSync(HaberdasherSync):
        def make_hat(self, request, ctx):
            seen.append((ctx.request_headers.get("x-test"), request))
            return Hat()

    path = "/connectrpc.example.Haberdasher/MakeHat"
    http_method = "GET" if query is not None else "POST"
    body = b"" if query is not None else b'{"inches": 10}'
    sent: list[Any] = []

    async def receive() -> HTTPRequestEvent:
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message) -> None:
        sent.append(message)

    scope: HTTPScope = {
        "type": "http",
        "asgi": {"spec_version": "2.0", "version": "3.0"},
        "http_version": "1.1",
        "method": http_method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": query or b"",
        "root_path": "",
        "headers": [(b"content-type", b"application/json"), (b"x-test", header)],
        "client": None,
        "server": None,
        "extensions": None,
    }
    await HaberdasherASGIApplication(RecordingHaberdasher())(scope, receive, send)
    assert sent[0]["status"] == (200 if request_message else 400)

    environ: dict[str, Any] = {}
    setup_testing_defaults(environ)
    environ.update(
        REQUEST_METHOD=http_method,
        PATH_INFO=path,
        QUERY_STRING=(query or b"").decode("latin-1"),
        CONTENT_TYPE="application/json",
        CONTENT_LENGTH=str(len(body)),
        HTTP_X_TEST=header.decode("latin-1"),
    )
    environ["wsgi.input"] = BytesIO(body)
    statuses: list[str] = []
    b"".join(
        HaberdasherWSGIApplication(RecordingHaberdasherSync())(
            environ, cast("Any", lambda status, _headers: statuses.append(status))
        )
    )
    assert statuses == ["200 OK" if request_message else "400 Bad Request"]

    if request_message:
        assert seen == [(header.decode("latin-1"), request_message)] * 2
    else:
        assert seen == []
