from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, cast

import anyio
import anyio.lowlevel
import pytest
import trio
import trio.lowlevel
from pyqwest import (
    Client,
    Headers as HTTPHeaders,
    ReadError,
    RemoteProtocolError,
    Request,
    Response,
    SyncClient,
    SyncRequest,
    SyncResponse,
    SyncTransport,
    Transport,
    WriteError,
)
from pyqwest.testing import ASGITransport, WSGITransport

from connectrpc.client import ResponseMetadata
from connectrpc.code import Code
from connectrpc.errors import ConnectError
from connectrpc.protocol import ProtocolType

from ._util import call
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
    from collections.abc import AsyncGenerator, AsyncIterator, Iterator

    from outcome import Outcome

_default_headers = (
    ("content-type", "application/proto"),
    ("content-encoding", "gzip"),
    ("vary", "Accept-Encoding"),
)
_headers_cases = [
    ([], [], [*_default_headers], []),
    ([("x-animal", "bear")], [], [*_default_headers, ("x-animal", "bear")], []),
    (
        [("x-animal", "bear"), ("X-Animal", "cat")],
        [],
        [*_default_headers, ("x-animal", "bear"), ("x-animal", "cat")],
        [],
    ),
    ([], [("token-cost", "1000")], [*_default_headers], [("token-cost", "1000")]),
    (
        [],
        [("token-cost", "1000"), ("Token-Cost", "500")],
        [*_default_headers],
        [("token-cost", "1000"), ("token-cost", "500")],
    ),
    (
        [("x-animal", "bear"), ("X-Animal", "cat")],
        [("token-cost", "1000"), ("Token-Cost", "500")],
        [*_default_headers, ("x-animal", "bear"), ("x-animal", "cat")],
        [("token-cost", "1000"), ("token-cost", "500")],
    ),
]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "mode", ["async", pytest.param("sync", marks=pytest.mark.asyncio_only)]
)
@pytest.mark.parametrize(
    ("headers", "trailers", "response_headers", "response_trailers"), _headers_cases
)
async def test_headers(
    mode, headers, trailers, response_headers, response_trailers
) -> None:
    if mode == "async":

        class HeadersHaberdasher(Haberdasher):
            async def make_hat(self, _request, ctx):
                for key, value in headers:
                    ctx.response_headers.add(key, value)
                for key, value in trailers:
                    ctx.response_trailers.add(key, value)
                return Hat()

        client = HaberdasherClient(
            "http://localhost",
            http_client=Client(
                ASGITransport(HaberdasherASGIApplication(HeadersHaberdasher()))
            ),
        )
    else:

        class HeadersHaberdasherSync(HaberdasherSync):
            def make_hat(self, _request, ctx):
                for key, value in headers:
                    ctx.response_headers.add(key, value)
                for key, value in trailers:
                    ctx.response_trailers.add(key, value)
                return Hat()

        client = HaberdasherClientSync(
            "http://localhost",
            http_client=SyncClient(
                WSGITransport(HaberdasherWSGIApplication(HeadersHaberdasherSync()))
            ),
        )

    with ResponseMetadata() as resp:
        assert resp.http_status is None
        assert list(resp.headers.allitems()) == []
        assert list(resp.trailers.allitems()) == []
        await call(client.make_hat, Size(inches=10))

    assert resp.http_status == 200
    assert list(resp.headers.allitems()) == response_headers
    assert list(resp.trailers.allitems()) == response_trailers


_protocols = [ProtocolType.CONNECT, ProtocolType.GRPC, ProtocolType.GRPC_WEB]


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
async def test_request_content_async(protocol: ProtocolType) -> None:
    """A request with one message reaches the transport as sized bytes; a stream stays a stream."""

    class SizeHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx):
            return Hat(size=request.inches)

        async def make_flexible_hat(self, request, _ctx):
            return Hat(size=sum([size.inches async for size in request]))

        async def make_similar_hats(self, request, _ctx):
            yield Hat(size=request.inches)

        async def make_various_hats(self, request, _ctx):
            async for size in request:
                yield Hat(size=size.inches)

    contents: dict[str, bytes | AsyncIterator[bytes]] = {}

    class ContentRecorder(Transport):
        def __init__(self, transport: Transport) -> None:
            self._transport = transport

        async def execute(self, request: Request) -> Response:
            contents[request.url.rsplit("/", 1)[-1]] = request.content
            return await self._transport.execute(request)

    async def sizes() -> AsyncIterator[Size]:
        yield Size(inches=10)

    transport = ContentRecorder(
        ASGITransport(HaberdasherASGIApplication(SizeHaberdasher()))
    )
    async with HaberdasherClient(
        "http://localhost", protocol=protocol, http_client=Client(transport=transport)
    ) as client:
        await client.make_hat(Size(inches=10))
        assert [hat async for hat in client.make_similar_hats(Size(inches=10))]
        await client.make_flexible_hat(sizes())
        assert [hat async for hat in client.make_various_hats(sizes())]

    assert isinstance(contents["MakeHat"], bytes)
    assert isinstance(contents["MakeSimilarHats"], bytes)
    assert not isinstance(contents["MakeFlexibleHat"], bytes)
    assert not isinstance(contents["MakeVariousHats"], bytes)


@pytest.mark.parametrize("protocol", _protocols)
def test_request_content_sync(protocol: ProtocolType) -> None:
    """A request with one message reaches the transport as sized bytes; a stream stays a stream."""

    class SizeHaberdasherSync(HaberdasherSync):
        def make_hat(self, request, _ctx):
            return Hat(size=request.inches)

        def make_flexible_hat(self, request, _ctx):
            return Hat(size=sum(size.inches for size in request))

        def make_similar_hats(self, request, _ctx):
            yield Hat(size=request.inches)

        def make_various_hats(self, request, _ctx):
            for size in [*request]:
                yield Hat(size=size.inches)

    contents: dict[str, bytes | Iterator[bytes]] = {}

    class ContentRecorder(SyncTransport):
        def __init__(self, transport: SyncTransport) -> None:
            self._transport = transport

        def execute_sync(self, request: SyncRequest) -> SyncResponse:
            contents[request.url.rsplit("/", 1)[-1]] = request.content
            return self._transport.execute_sync(request)

    transport = ContentRecorder(
        WSGITransport(HaberdasherWSGIApplication(SizeHaberdasherSync()))
    )
    with HaberdasherClientSync(
        "http://localhost", protocol=protocol, http_client=SyncClient(transport)
    ) as client:
        client.make_hat(Size(inches=10))
        assert list(client.make_similar_hats(Size(inches=10)))
        client.make_flexible_hat(iter([Size(inches=10)]))
        assert list(client.make_various_hats(iter([Size(inches=10)])))

    assert isinstance(contents["MakeHat"], bytes)
    assert isinstance(contents["MakeSimilarHats"], bytes)
    assert not isinstance(contents["MakeFlexibleHat"], bytes)
    assert not isinstance(contents["MakeVariousHats"], bytes)


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["unary", "server_stream"])
async def test_cancelled_by_scope(method: str) -> None:
    """Cancelling the caller propagates to whatever cancelled it."""

    class BlockingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx):
            await anyio.Event().wait()
            return Hat()

        async def make_similar_hats(self, _request, _ctx):
            yield Hat()
            await anyio.Event().wait()

    async def call() -> None:
        async with HaberdasherClient(
            "http://localhost",
            http_client=Client(
                ASGITransport(HaberdasherASGIApplication(BlockingHaberdasher()))
            ),
        ) as client:
            match method:
                case "unary":
                    await client.make_hat(Size(inches=10))
                case "server_stream":
                    # Generated stream methods are typed as AsyncIterator but
                    # return async generators.
                    hats = cast(
                        "AsyncGenerator[Hat]", client.make_similar_hats(Size(inches=10))
                    )
                    async with contextlib.aclosing(hats):
                        async for _ in hats:
                            pass

    with anyio.move_on_after(0.1) as scope:
        await call()
    assert scope.cancelled_caught


# Workaround pyqwest testing transports raising the response error instead of request.
# TODO: Cleanup after https://github.com/curioswitch/pyqwest/pull/290


class _FailingTransport(Transport):
    async def execute(self, request: Request) -> Response:
        assert not isinstance(request.content, bytes)
        async for _ in request.content:
            pass
        pytest.fail("request content did not raise")


class _FailingSyncTransport(SyncTransport):
    def execute_sync(self, request: SyncRequest) -> SyncResponse:
        assert not isinstance(request.content, bytes)
        for _ in request.content:
            pass
        pytest.fail("request content did not raise")


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
async def test_request_iterator_error_async(protocol: ProtocolType) -> None:
    """A request iterator that raises fails the call with INTERNAL, chained from it."""
    error = RuntimeError("Test error")

    async def sizes() -> AsyncIterator[Size]:
        yield Size(inches=10)
        raise error

    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(transport=_FailingTransport()),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            await client.make_flexible_hat(sizes())
        assert exc_info.value.code == Code.INTERNAL
        assert exc_info.value.__cause__ is error
        with pytest.raises(ConnectError) as exc_info:
            async for _ in client.make_various_hats(sizes()):
                pass
        assert exc_info.value.code == Code.INTERNAL
        assert exc_info.value.__cause__ is error


@pytest.mark.parametrize("protocol", _protocols)
def test_request_iterator_error_sync(protocol: ProtocolType) -> None:
    """A request iterator that raises fails the call with INTERNAL, chained from it."""
    error = RuntimeError("Test error")

    def sizes() -> Iterator[Size]:
        yield Size(inches=10)
        raise error

    with HaberdasherClientSync(
        "http://localhost",
        protocol=protocol,
        http_client=SyncClient(_FailingSyncTransport()),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            client.make_flexible_hat(sizes())
        assert exc_info.value.code == Code.INTERNAL
        assert exc_info.value.__cause__ is error
        with pytest.raises(ConnectError) as exc_info:
            for _ in client.make_various_hats(sizes()):
                pass
        assert exc_info.value.code == Code.INTERNAL
        assert exc_info.value.__cause__ is error


_transport_errors = [
    (ConnectionError("Test error"), Code.UNAVAILABLE),
    (ReadError("Test error"), Code.UNAVAILABLE),
    (RemoteProtocolError("Test error"), Code.UNAVAILABLE),
    (WriteError("Test error"), Code.UNAVAILABLE),
    (RuntimeError("Test error"), Code.INTERNAL),
]


class _RaisingTransport(Transport):
    def __init__(self, error: Exception) -> None:
        self._error = error

    async def execute(self, request: Request) -> Response:
        del request
        raise self._error


class _RaisingSyncTransport(SyncTransport):
    def __init__(self, error: Exception) -> None:
        self._error = error

    def execute_sync(self, request: SyncRequest) -> SyncResponse:
        del request
        raise self._error


@pytest.mark.anyio
@pytest.mark.parametrize(("error", "code"), _transport_errors)
async def test_transport_error_async(error: Exception, code: Code) -> None:
    """An I/O failure is UNAVAILABLE and any other transport failure is INTERNAL."""
    async with HaberdasherClient(
        "http://localhost", http_client=Client(transport=_RaisingTransport(error))
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            await client.make_hat(Size(inches=10))
        assert exc_info.value.code == code
        assert exc_info.value.__cause__ is error
        with pytest.raises(ConnectError) as exc_info:
            async for _ in client.make_similar_hats(Size(inches=10)):
                pass
        assert exc_info.value.code == code
        assert exc_info.value.__cause__ is error


@pytest.mark.parametrize(("error", "code"), _transport_errors)
def test_transport_error_sync(error: Exception, code: Code) -> None:
    """An I/O failure is UNAVAILABLE and any other transport failure is INTERNAL."""
    with HaberdasherClientSync(
        "http://localhost", http_client=SyncClient(_RaisingSyncTransport(error))
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            client.make_hat(Size(inches=10))
        assert exc_info.value.code == code
        assert exc_info.value.__cause__ is error
        with pytest.raises(ConnectError) as exc_info:
            for _ in client.make_similar_hats(Size(inches=10)):
                pass
        assert exc_info.value.code == code
        assert exc_info.value.__cause__ is error


_oversized_body_cases = [
    ("unary", 200, "application/proto"),
    ("unary", 400, "application/json"),
]
_oversized_body_chunk_size = 1024


class _OversizedBodyTransport(Transport):
    def __init__(self, status: int, content_type: str) -> None:
        self._status = status
        self._content_type = content_type
        self.chunks_read = 0

    async def _content(self) -> AsyncIterator[bytes]:
        for _ in range(100):
            self.chunks_read += 1
            yield b"\0" * _oversized_body_chunk_size

    async def execute(self, request: Request) -> Response:
        del request
        return Response(
            status=self._status,
            headers=HTTPHeaders([("content-type", self._content_type)]),
            content=self._content(),
        )


class _OversizedBodySyncTransport(SyncTransport):
    def __init__(self, status: int, content_type: str) -> None:
        self._status = status
        self._content_type = content_type
        self.chunks_read = 0

    def _content(self) -> Iterator[bytes]:
        for _ in range(100):
            self.chunks_read += 1
            yield b"\0" * _oversized_body_chunk_size

    def execute_sync(self, request: SyncRequest) -> SyncResponse:
        del request
        return SyncResponse(
            status=self._status,
            headers=HTTPHeaders([("content-type", self._content_type)]),
            content=self._content(),
        )


@pytest.mark.anyio
@pytest.mark.parametrize(("method", "status", "content_type"), _oversized_body_cases)
async def test_oversized_body_async(
    method: str, status: int, content_type: str
) -> None:
    """A body over read_max_bytes is RESOURCE_EXHAUSTED once the limit is passed."""
    transport = _OversizedBodyTransport(status, content_type)
    async with HaberdasherClient(
        "http://localhost",
        read_max_bytes=_oversized_body_chunk_size,
        http_client=Client(transport),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            match method:
                case "unary":
                    await client.make_hat(Size(inches=10))
                case "server_stream":
                    async for _ in client.make_similar_hats(Size(inches=10)):
                        pass
    assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
    # The limit is one chunk, so reading stops at the second.
    assert transport.chunks_read == 2


@pytest.mark.parametrize(("method", "status", "content_type"), _oversized_body_cases)
def test_oversized_body_sync(method: str, status: int, content_type: str) -> None:
    """A body over read_max_bytes is RESOURCE_EXHAUSTED once the limit is passed."""
    transport = _OversizedBodySyncTransport(status, content_type)
    with (
        HaberdasherClientSync(
            "http://localhost",
            read_max_bytes=_oversized_body_chunk_size,
            http_client=SyncClient(transport),
        ) as client,
        pytest.raises(ConnectError) as exc_info,
    ):
        match method:
            case "unary":
                client.make_hat(Size(inches=10))
            case "server_stream":
                for _ in client.make_similar_hats(Size(inches=10)):
                    pass
    assert exc_info.value.code == Code.RESOURCE_EXHAUSTED
    # The limit is one chunk, so reading stops at the second.
    assert transport.chunks_read == 2


# A proxy's 503 with a JSON body that names a code. Only a Connect unary
# error is read from a non-200 body; the other protocols use the status.
_non_200_body = b'{"code": "not_found", "message": "from body"}'
_non_200_cases = [
    (protocol, method)
    for protocol in (ProtocolType.CONNECT, ProtocolType.GRPC, ProtocolType.GRPC_WEB)
    for method in ("unary", "server_stream")
]


def _non_200_expected(protocol: ProtocolType, method: str) -> tuple[Code, str]:
    if protocol is ProtocolType.CONNECT and method == "unary":
        return Code.NOT_FOUND, "from body"
    return Code.UNAVAILABLE, "Service Unavailable"


class _Non200Transport(Transport):
    async def execute(self, request: Request) -> Response:
        del request

        async def content() -> AsyncIterator[bytes]:
            yield _non_200_body

        return Response(
            status=503,
            headers=HTTPHeaders([("content-type", "application/json")]),
            content=content(),
        )


class _Non200SyncTransport(SyncTransport):
    def execute_sync(self, request: SyncRequest) -> SyncResponse:
        del request
        return SyncResponse(
            status=503,
            headers=HTTPHeaders([("content-type", "application/json")]),
            content=iter([_non_200_body]),
        )


@pytest.mark.anyio
@pytest.mark.parametrize(("protocol", "method"), _non_200_cases)
async def test_non_200_body_async(protocol: ProtocolType, method: str) -> None:
    async with HaberdasherClient(
        "http://localhost", protocol=protocol, http_client=Client(_Non200Transport())
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            match method:
                case "unary":
                    await client.make_hat(Size(inches=10))
                case "server_stream":
                    async for _ in client.make_similar_hats(Size(inches=10)):
                        pass
    code, message = _non_200_expected(protocol, method)
    assert exc_info.value.code == code
    assert exc_info.value.message == message


@pytest.mark.parametrize(("protocol", "method"), _non_200_cases)
def test_non_200_body_sync(protocol: ProtocolType, method: str) -> None:
    with (
        HaberdasherClientSync(
            "http://localhost",
            protocol=protocol,
            http_client=SyncClient(_Non200SyncTransport()),
        ) as client,
        pytest.raises(ConnectError) as exc_info,
    ):
        match method:
            case "unary":
                client.make_hat(Size(inches=10))
            case "server_stream":
                for _ in client.make_similar_hats(Size(inches=10)):
                    pass
    code, message = _non_200_expected(protocol, method)
    assert exc_info.value.code == code
    assert exc_info.value.message == message


def _end_stream_envelope(flags: int, payload: bytes) -> bytes:
    return bytes([flags]) + len(payload).to_bytes(4, "big") + payload


_hat_envelope = _end_stream_envelope(0, Hat(size=10).to_binary())

# (protocol, content type, body before the read error, expected code or None for
# the Hat)
_read_error_cases = [
    pytest.param(
        ProtocolType.CONNECT,
        "application/connect+proto",
        _hat_envelope + _end_stream_envelope(0b10, b"{}"),
        None,
        id="connect ok",
    ),
    pytest.param(
        ProtocolType.CONNECT,
        "application/connect+proto",
        _end_stream_envelope(
            0b10, b'{"error": {"code": "not_found", "message": "no hat"}}'
        ),
        Code.NOT_FOUND,
        id="connect error",
    ),
    pytest.param(
        ProtocolType.GRPC_WEB,
        "application/grpc-web+proto",
        _hat_envelope + _end_stream_envelope(0x80, b"grpc-status: 0\r\n"),
        None,
        id="grpc-web ok",
    ),
    pytest.param(
        ProtocolType.GRPC_WEB,
        "application/grpc-web+proto",
        _end_stream_envelope(0x80, b"grpc-status: 5\r\ngrpc-message: no hat\r\n"),
        Code.NOT_FOUND,
        id="grpc-web error",
    ),
    pytest.param(
        ProtocolType.CONNECT,
        "application/connect+proto",
        _hat_envelope,
        Code.UNAVAILABLE,
        id="connect before end",
    ),
    pytest.param(
        ProtocolType.GRPC_WEB,
        "application/grpc-web+proto",
        _hat_envelope,
        Code.UNAVAILABLE,
        id="grpc-web before end",
    ),
]


class _ReadErrorTransport(Transport):
    def __init__(self, content_type: str, body: bytes) -> None:
        self._content_type = content_type
        self._body = body

    async def _content(self) -> AsyncIterator[bytes]:
        yield self._body
        msg = "connection reset"
        raise ReadError(msg)

    async def execute(self, request: Request) -> Response:
        del request
        return Response(
            status=200,
            headers=HTTPHeaders([("content-type", self._content_type)]),
            content=self._content(),
        )


class _ReadErrorSyncTransport(SyncTransport):
    def __init__(self, content_type: str, body: bytes) -> None:
        self._content_type = content_type
        self._body = body

    def _content(self) -> Iterator[bytes]:
        yield self._body
        msg = "connection reset"
        raise ReadError(msg)

    def execute_sync(self, request: SyncRequest) -> SyncResponse:
        del request
        return SyncResponse(
            status=200,
            headers=HTTPHeaders([("content-type", self._content_type)]),
            content=self._content(),
        )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("protocol", "content_type", "body", "code"), _read_error_cases
)
async def test_read_error_after_body_async(
    protocol: ProtocolType, content_type: str, body: bytes, code: Code | None
) -> None:
    """A read error after the end of the stream leaves the server's result."""
    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(_ReadErrorTransport(content_type, body)),
    ) as client:
        if code is None:
            assert [hat async for hat in client.make_various_hats(_sizes())] == [
                Hat(size=10)
            ]
            return
        with pytest.raises(ConnectError) as exc_info:
            async for _ in client.make_various_hats(_sizes()):
                pass
        assert exc_info.value.code == code


@pytest.mark.parametrize(
    ("protocol", "content_type", "body", "code"), _read_error_cases
)
def test_read_error_after_body_sync(
    protocol: ProtocolType, content_type: str, body: bytes, code: Code | None
) -> None:
    """A read error after the end of the stream leaves the server's result."""
    with HaberdasherClientSync(
        "http://localhost",
        protocol=protocol,
        http_client=SyncClient(_ReadErrorSyncTransport(content_type, body)),
    ) as client:
        if code is None:
            assert list(client.make_various_hats(iter([Size(inches=10)]))) == [
                Hat(size=10)
            ]
            return
        with pytest.raises(ConnectError) as exc_info:
            for _ in client.make_various_hats(iter([Size(inches=10)])):
                pass
        assert exc_info.value.code == code


async def _sizes() -> AsyncIterator[Size]:
    yield Size(inches=10)


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["client_stream", "bidi_stream"])
async def test_request_stream_closed_when_call_ends(method: str) -> None:
    """The client closes a request stream that the server stops reading."""

    class FirstSizeOnly(Haberdasher):
        async def make_flexible_hat(self, request, _ctx):
            async for size in request:
                return Hat(size=size.inches)
            return Hat()

        async def make_various_hats(self, request, _ctx):
            async for size in request:
                yield Hat(size=size.inches)
                return

    closed = False

    async def endless_sizes() -> AsyncIterator[Size]:
        nonlocal closed
        try:
            while True:
                yield Size(inches=10)
                await anyio.lowlevel.checkpoint()
        finally:
            closed = True

    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(ASGITransport(HaberdasherASGIApplication(FirstSizeOnly()))),
    ) as client:
        match method:
            case "client_stream":
                await client.make_flexible_hat(endless_sizes())
            case "bidi_stream":
                [hat async for hat in client.make_various_hats(endless_sizes())]

    assert closed


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["client_stream", "bidi_stream"])
async def test_request_iterator_left_open_when_call_ends(method: str) -> None:
    """The client does not close a request iterator that is not a generator."""

    class FirstSizeOnly(Haberdasher):
        async def make_flexible_hat(self, request, _ctx):
            async for size in request:
                return Hat(size=size.inches)
            return Hat()

        async def make_various_hats(self, request, _ctx):
            async for size in request:
                yield Hat(size=size.inches)
                return

    send_sizes, receive_sizes = anyio.create_memory_object_stream[Size](1)
    send_sizes.send_nowait(Size(inches=10))
    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(ASGITransport(HaberdasherASGIApplication(FirstSizeOnly()))),
    ) as client:
        match method:
            case "client_stream":
                await client.make_flexible_hat(receive_sizes)
            case "bidi_stream":
                [hat async for hat in client.make_various_hats(receive_sizes)]

    # send_nowait raises BrokenResourceError if the client closed the receive
    # side.
    send_sizes.send_nowait(Size(inches=11))
    send_sizes.close()
    receive_sizes.close()


def test_trio_guest_on_asyncio() -> None:
    """A trio guest run on an asyncio host makes calls on trio."""

    class Echo(Haberdasher):
        async def make_hat(self, request, _ctx):
            return Hat(size=request.inches)

    async def trio_main() -> Hat:
        async with HaberdasherClient(
            "http://localhost",
            http_client=Client(ASGITransport(HaberdasherASGIApplication(Echo()))),
        ) as client:
            return await client.make_hat(Size(inches=3), timeout_ms=10_000)

    async def asyncio_host() -> Hat:
        loop = asyncio.get_running_loop()
        done: asyncio.Future[Outcome[Hat]] = loop.create_future()
        trio.lowlevel.start_guest_run(
            trio_main,
            run_sync_soon_threadsafe=loop.call_soon_threadsafe,  # ty: ignore[invalid-argument-type]
            done_callback=lambda outcome: loop.call_soon_threadsafe(
                done.set_result, outcome
            ),
            # asyncio sets signal.set_wakeup_fd on Windows.
            host_uses_signal_set_wakeup_fd=True,
        )
        return (await done).unwrap()

    assert asyncio.run(asyncio_host()).size == 3
