from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from protobuf.wkt.google.protobuf.descriptor_pb import MethodOptions
from pyqwest import Client, SyncClient
from pyqwest.testing import ASGITransport, WSGITransport

from connectrpc.method import StreamType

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
    from collections.abc import AsyncIterator, Iterator

    from protobuf import DescMethod

    from connectrpc.request import RequestContext


class HaberdasherService(Haberdasher):
    async def make_hat(self, request: Size, _ctx: RequestContext[Size, Hat]) -> Hat:
        return Hat(size=request.inches, color="green")

    async def make_flexible_hat(
        self, request: AsyncIterator[Size], _ctx: RequestContext[Size, Hat]
    ) -> Hat:
        size = 0
        async for s in request:
            size += s.inches
        return Hat(size=size, color="red")

    async def make_similar_hats(
        self, request: Size, _ctx: RequestContext[Size, Hat]
    ) -> AsyncIterator[Hat]:
        yield Hat(size=request.inches, color="orange")
        yield Hat(size=request.inches, color="blue")

    async def make_various_hats(
        self, request: AsyncIterator[Size], _ctx: RequestContext[Size, Hat]
    ) -> AsyncIterator[Hat]:
        async for s in request:
            yield Hat(size=s.inches, color="black")


class HaberdasherServiceSync(HaberdasherSync):
    def make_hat(self, request: Size, _ctx: RequestContext[Size, Hat]) -> Hat:
        return Hat(size=request.inches, color="green")

    def make_flexible_hat(
        self, request: Iterator[Size], _ctx: RequestContext[Size, Hat]
    ) -> Hat:
        return Hat(size=sum(s.inches for s in request), color="red")

    def make_similar_hats(
        self, request: Size, _ctx: RequestContext[Size, Hat]
    ) -> Iterator[Hat]:
        yield Hat(size=request.inches, color="orange")
        yield Hat(size=request.inches, color="blue")

    def make_various_hats(
        self, request: Iterator[Size], _ctx: RequestContext[Size, Hat]
    ) -> Iterator[Hat]:
        for s in request:
            yield Hat(size=s.inches, color="black")


class StreamTypeMetadataInterceptor:
    """A metadata interceptor recording the stream type of each RPC it sees."""

    def __init__(self) -> None:
        self.stream_types: list[StreamType] = []

    async def on_start(self, ctx: RequestContext) -> None:
        self.stream_types.append(ctx.method.stream_type)

    async def on_end(
        self, token: None, ctx: RequestContext, error: Exception | None, /
    ) -> None:
        pass


class StreamTypeMetadataInterceptorSync:
    """A sync metadata interceptor recording the stream type of each RPC it sees."""

    def __init__(self) -> None:
        self.stream_types: list[StreamType] = []

    def on_start_sync(self, ctx: RequestContext, /) -> None:
        self.stream_types.append(ctx.method.stream_type)

    def on_end_sync(
        self, token: None, ctx: RequestContext, error: Exception | None, /
    ) -> None:
        pass


_CASES = [
    pytest.param("make_hat", Size(inches=10), StreamType.UNARY, id="unary"),
    pytest.param(
        "make_flexible_hat",
        [Size(inches=10), Size(inches=20)],
        StreamType.CLIENT_STREAM,
        id="client_stream",
    ),
    pytest.param(
        "make_similar_hats",
        Size(inches=15),
        StreamType.SERVER_STREAM,
        id="server_stream",
    ),
    pytest.param(
        "make_various_hats",
        [Size(inches=25), Size(inches=35)],
        StreamType.BIDI_STREAM,
        id="bidi_stream",
    ),
]


@pytest.mark.anyio
@pytest.mark.parametrize(("method_name", "request_", "expected"), _CASES)
async def test_metadata_interceptor_sees_stream_type(
    method_name: str, request_: Size | list[Size], expected: StreamType
) -> None:
    client_interceptor = StreamTypeMetadataInterceptor()
    server_interceptor = StreamTypeMetadataInterceptor()
    app = HaberdasherASGIApplication(
        HaberdasherService(), interceptors=[server_interceptor]
    )
    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(ASGITransport(app)),
        interceptors=[client_interceptor],
    ) as client:
        await call(getattr(client, method_name), request_)
    assert client_interceptor.stream_types == [expected]
    assert server_interceptor.stream_types == [expected]


@pytest.mark.anyio
@pytest.mark.parametrize(("method_name", "request_", "expected"), _CASES)
async def test_metadata_interceptor_sees_stream_type_sync(
    method_name: str, request_: Size | list[Size], expected: StreamType
) -> None:
    client_interceptor = StreamTypeMetadataInterceptorSync()
    server_interceptor = StreamTypeMetadataInterceptorSync()
    app = HaberdasherWSGIApplication(
        HaberdasherServiceSync(), interceptors=[server_interceptor]
    )
    with HaberdasherClientSync(
        "http://localhost",
        http_client=SyncClient(WSGITransport(app)),
        interceptors=[client_interceptor],
    ) as client:
        await call(getattr(client, method_name), request_)
    assert client_interceptor.stream_types == [expected]
    assert server_interceptor.stream_types == [expected]


class DescMetadataInterceptor:
    """A metadata interceptor recording the method descriptor of each RPC it sees."""

    def __init__(self) -> None:
        self.descs: list[DescMethod | None] = []

    async def on_start(self, ctx: RequestContext) -> None:
        self.descs.append(ctx.method.desc)

    async def on_end(
        self, token: None, ctx: RequestContext, error: Exception | None, /
    ) -> None:
        pass


class DescMetadataInterceptorSync:
    """A sync metadata interceptor recording the method descriptor of each RPC."""

    def __init__(self) -> None:
        self.descs: list[DescMethod | None] = []

    def on_start_sync(self, ctx: RequestContext, /) -> None:
        self.descs.append(ctx.method.desc)

    def on_end_sync(
        self, token: None, ctx: RequestContext, error: Exception | None, /
    ) -> None:
        pass


def _method_desc(method_name: str) -> DescMethod:
    proto_name = "".join(part.title() for part in method_name.split("_"))
    return next(m for m in Haberdasher.desc().methods if m.name == proto_name)


@pytest.mark.anyio
@pytest.mark.parametrize(("method_name", "request_", "_stream_type"), _CASES)
async def test_metadata_interceptor_sees_method_desc(
    method_name: str, request_: Size | list[Size], _stream_type: StreamType
) -> None:
    client_interceptor = DescMetadataInterceptor()
    server_interceptor = DescMetadataInterceptor()
    app = HaberdasherASGIApplication(
        HaberdasherService(), interceptors=[server_interceptor]
    )
    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(ASGITransport(app)),
        interceptors=[client_interceptor],
    ) as client:
        await call(getattr(client, method_name), request_)
    assert client_interceptor.descs == [None]
    assert len(server_interceptor.descs) == 1
    assert server_interceptor.descs[0] is _method_desc(method_name)


@pytest.mark.anyio
@pytest.mark.parametrize(("method_name", "request_", "_stream_type"), _CASES)
async def test_metadata_interceptor_sees_method_desc_sync(
    method_name: str, request_: Size | list[Size], _stream_type: StreamType
) -> None:
    client_interceptor = DescMetadataInterceptorSync()
    server_interceptor = DescMetadataInterceptorSync()
    app = HaberdasherWSGIApplication(
        HaberdasherServiceSync(), interceptors=[server_interceptor]
    )
    with HaberdasherClientSync(
        "http://localhost",
        http_client=SyncClient(WSGITransport(app)),
        interceptors=[client_interceptor],
    ) as client:
        await call(getattr(client, method_name), request_)
    assert client_interceptor.descs == [None]
    assert len(server_interceptor.descs) == 1
    assert server_interceptor.descs[0] is _method_desc(method_name)


@pytest.mark.anyio
async def test_metadata_interceptor_reads_method_options() -> None:
    server_interceptor = DescMetadataInterceptor()
    app = HaberdasherASGIApplication(
        HaberdasherService(), interceptors=[server_interceptor]
    )
    async with HaberdasherClient(
        "http://localhost", http_client=Client(ASGITransport(app))
    ) as client:
        await client.make_hat(Size(inches=10))
    (desc,) = server_interceptor.descs
    assert desc is not None
    assert desc.proto.options is not None
    assert (
        desc.proto.options.idempotency_level
        == MethodOptions.IdempotencyLevel.NO_SIDE_EFFECTS
    )
