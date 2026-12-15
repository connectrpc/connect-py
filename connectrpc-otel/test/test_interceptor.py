from __future__ import annotations

import functools
from typing import TYPE_CHECKING, cast

import anyio
import pytest
from connectrpc.code import Code
from connectrpc.errors import ConnectError
from connectrpc.method import IdempotencyLevel, MethodInfo, StreamType
from connectrpc.request import Headers, RequestContext
from example.gen.connectrpc.eliza.v1.eliza_connect import (
    ElizaService,
    ElizaServiceASGIApplication,
    ElizaServiceClient,
    ElizaServiceClientSync,
    ElizaServiceSync,
    ElizaServiceWSGIApplication,
)
from example.gen.connectrpc.eliza.v1.eliza_pb import (
    IntroduceRequest,
    IntroduceResponse,
    SayRequest,
    SayResponse,
)
from opentelemetry.instrumentation.asgi import (
    OpenTelemetryMiddleware as ASGIOpenTelemetryMiddleware,
)
from opentelemetry.instrumentation.wsgi import (
    OpenTelemetryMiddleware as WSGIOpenTelemetryMiddleware,
)
from opentelemetry.trace import SpanKind, StatusCode, get_current_span
from pyqwest import Client, SyncClient
from pyqwest.testing import ASGITransport, WSGITransport

from connectrpc_otel import OpenTelemetryInterceptor
from connectrpc_otel._interceptor import _split_address

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from asgiref.typing import ASGIApplication
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import Histogram, InMemoryMetricReader, Metric
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )


# Headers and trailers every test interceptor records on spans.
TRACED_METADATA = {
    "capture_request_headers": ["X-Req"],
    "capture_response_headers": ["x-res"],
    "capture_response_trailers": ["x-trl"],
}

TRACED_METADATA_ATTRIBUTES = {
    "rpc.request.header.x-req": ("req",),
    "rpc.response.header.x-res": ("res",),
    "rpc.response.trailer.x-trl": ("trl-1", "trl-2"),
}


def _set_response_metadata(ctx: RequestContext) -> None:
    ctx.response_headers["x-res"] = "res"
    ctx.response_trailers.add("x-trl", "trl-1")
    ctx.response_trailers.add("x-trl", "trl-2")


class ElizaServiceTest(ElizaService):
    def __init__(self, traceparents: list[str | None]) -> None:
        self._traceparents = traceparents

    async def say(self, request: SayRequest, ctx: RequestContext) -> SayResponse:
        self._traceparents.append(ctx.request_headers.get("traceparent"))
        _set_response_metadata(ctx)
        if request.sentence == "connect error":
            raise ConnectError(Code.FAILED_PRECONDITION, "connect error")
        if request.sentence == "unknown error":
            msg = "unknown error"
            raise ValueError(msg)
        return SayResponse(sentence="Hello")

    async def introduce(
        self, request: IntroduceRequest, ctx: RequestContext
    ) -> AsyncIterator[IntroduceResponse]:
        _set_response_metadata(ctx)
        for _ in range(2):
            yield IntroduceResponse(sentence=f"Hello {request.name}")


class ElizaServiceTestSync(ElizaServiceSync):
    def __init__(self, traceparents: list[str | None]) -> None:
        self._traceparents = traceparents

    def say(self, request: SayRequest, ctx: RequestContext) -> SayResponse:
        self._traceparents.append(ctx.request_headers.get("traceparent"))
        _set_response_metadata(ctx)
        if request.sentence == "connect error":
            raise ConnectError(Code.FAILED_PRECONDITION, "connect error")
        if request.sentence == "unknown error":
            msg = "unknown error"
            raise ValueError(msg)
        return SayResponse(sentence="Hello")

    def introduce(
        self, request: IntroduceRequest, ctx: RequestContext
    ) -> Iterator[IntroduceResponse]:
        _set_response_metadata(ctx)
        for _ in range(2):
            yield IntroduceResponse(sentence=f"Hello {request.name}")


@pytest.fixture
def traceparents() -> list[str | None]:
    """The traceparent headers received by the test services."""
    return []


@pytest.fixture
def app_async(
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    traceparents: list[str | None],
) -> ElizaServiceASGIApplication:
    return ElizaServiceASGIApplication(
        ElizaServiceTest(traceparents),
        interceptors=[
            OpenTelemetryInterceptor(
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
                **TRACED_METADATA,
            )
        ],
    )


@pytest.fixture
def client_async(
    app_async: ElizaServiceASGIApplication,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
) -> ElizaServiceClient:
    transport = ASGITransport(app_async, client=("123.456.7.89", 143))
    return ElizaServiceClient(
        "http://localhost",
        http_client=Client(transport=transport),
        interceptors=[
            OpenTelemetryInterceptor(
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
                client=True,
                **TRACED_METADATA,
            )
        ],
    )


@pytest.fixture
def app_sync(
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    traceparents: list[str | None],
) -> ElizaServiceWSGIApplication:
    return ElizaServiceWSGIApplication(
        ElizaServiceTestSync(traceparents),
        interceptors=[
            OpenTelemetryInterceptor(
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
                **TRACED_METADATA,
            )
        ],
    )


@pytest.fixture
def client_sync(
    app_sync: ElizaServiceWSGIApplication,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
) -> ElizaServiceClientSync:
    transport = WSGITransport(app_sync, client=("123.456.7.89", 143))
    return ElizaServiceClientSync(
        "http://localhost",
        http_client=SyncClient(transport=transport),
        interceptors=[
            OpenTelemetryInterceptor(
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
                client=True,
                **TRACED_METADATA,
            )
        ],
    )


@pytest.fixture(params=["async", pytest.param("sync", marks=pytest.mark.asyncio_only)])
def client(
    request: pytest.FixtureRequest,
    client_async: ElizaServiceClient,
    client_sync: ElizaServiceClientSync,
) -> ElizaServiceClient | ElizaServiceClientSync:
    match request.param:
        case "async":
            return client_async
        case "sync":
            return client_sync
        case _:
            msg = f"invalid client type {request.param}"
            raise ValueError(msg)


@pytest.fixture(params=["async", pytest.param("sync", marks=pytest.mark.asyncio_only)])
def app(
    request: pytest.FixtureRequest,
    app_async: ElizaServiceASGIApplication,
    app_sync: ElizaServiceWSGIApplication,
) -> ElizaServiceASGIApplication | ElizaServiceWSGIApplication:
    match request.param:
        case "async":
            return app_async
        case "sync":
            return app_sync
        case _:
            msg = f"invalid app type {request.param}"
            raise ValueError(msg)


def get_metric_data(metric_reader: InMemoryMetricReader) -> list[Metric]:
    metrics: list[Metric] = []
    data = metric_reader.get_metrics_data()
    assert data is not None
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            if scope_metrics.scope.name == "connectrpc-otel":
                metrics.extend(scope_metrics.metrics)
    assert len(metrics) > 0
    metrics.sort(key=lambda m: m.name)
    return metrics


@pytest.mark.anyio
async def test_basic(
    client: ElizaServiceClient | ElizaServiceClientSync,
    span_exporter: InMemorySpanExporter,
    metric_reader: InMemoryMetricReader,
    traceparents: list[str | None],
) -> None:
    if isinstance(client, ElizaServiceClient):
        await client.say(SayRequest(sentence="Hi"), headers={"x-req": "req"})
    else:
        await anyio.to_thread.run_sync(
            lambda: client.say(SayRequest(sentence="Hi"), headers={"x-req": "req"})
        )

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].kind == SpanKind.SERVER
    assert spans[1].kind == SpanKind.CLIENT
    server_trace_context = spans[0].get_span_context()
    assert server_trace_context is not None
    server_parent_context = spans[0].parent
    assert server_parent_context is not None
    client_trace_context = spans[1].get_span_context()
    assert client_trace_context is not None
    assert client_trace_context.trace_id == server_trace_context.trace_id
    assert server_parent_context.span_id == client_trace_context.span_id
    # The request carries the client span, not the span that was current when
    # the client was called.
    client_span_id = f"{client_trace_context.span_id:016x}"
    assert [t and t.split("-")[2] for t in traceparents] == [client_span_id]

    for span in spans:
        assert span.status.is_unset
        attrs = span.attributes
        assert attrs is not None
        assert attrs["rpc.system.name"] == "connectrpc"
        assert attrs["rpc.method"] == "connectrpc.eliza.v1.ElizaService/Say"
        assert attrs["rpc.status_code"] == "OK"
        assert "error.type" not in attrs
        assert attrs["server.address"] == "localhost"
        assert attrs["server.port"] == 80
        for key, value in TRACED_METADATA_ATTRIBUTES.items():
            assert attrs[key] == value

    server_attrs = spans[0].attributes
    assert server_attrs is not None
    assert server_attrs["client.address"] == "123.456.7.89"
    assert server_attrs["client.port"] == 143

    metrics = get_metric_data(metric_reader)
    client_metric = metrics[0]
    assert client_metric.name == "rpc.client.call.duration"
    assert (
        client_metric.description
        == "Measures the duration of an outgoing Remote Procedure Call (RPC)"
    )
    assert client_metric.unit == "s"
    client_histogram = cast("Histogram", client_metric.data)
    assert len(client_histogram.data_points) == 1
    assert client_histogram.data_points[0].count == 1
    assert client_histogram.data_points[0].sum > 0
    assert client_histogram.data_points[0].attributes == {
        "rpc.system.name": "connectrpc",
        "rpc.method": "connectrpc.eliza.v1.ElizaService/Say",
        "server.address": "localhost",
        "server.port": 80,
        "rpc.status_code": "OK",
    }

    server_metric = metrics[1]
    assert server_metric.name == "rpc.server.call.duration"
    assert (
        server_metric.description
        == "Measures the duration of an incoming Remote Procedure Call (RPC)"
    )
    assert server_metric.unit == "s"
    server_histogram = cast("Histogram", server_metric.data)
    assert len(server_histogram.data_points) == 1
    assert server_histogram.data_points[0].count == 1
    assert server_histogram.data_points[0].sum > 0
    assert server_histogram.data_points[0].attributes == {
        "rpc.system.name": "connectrpc",
        "rpc.method": "connectrpc.eliza.v1.ElizaService/Say",
        "server.address": "localhost",
        "server.port": 80,
        "rpc.status_code": "OK",
    }


@pytest.mark.anyio
async def test_server_stream(
    client: ElizaServiceClient | ElizaServiceClientSync,
    span_exporter: InMemorySpanExporter,
) -> None:
    def is_current() -> bool:
        return get_current_span().get_span_context().is_valid

    request = IntroduceRequest(name="Bob")
    headers = {"x-req": "req"}
    if isinstance(client, ElizaServiceClient):
        current = [
            is_current() async for _ in client.introduce(request, headers=headers)
        ]
    else:
        current = await anyio.to_thread.run_sync(
            lambda: [is_current() for _ in client.introduce(request, headers=headers)]
        )

    # The client span isn't current while the caller handles messages.
    assert current == [False, False]
    spans = span_exporter.get_finished_spans()
    assert [s.kind for s in spans] == [SpanKind.SERVER, SpanKind.CLIENT]
    for span in spans:
        attrs = span.attributes
        assert attrs is not None
        for key, value in TRACED_METADATA_ATTRIBUTES.items():
            assert attrs[key] == value
    server_parent_context = spans[0].parent
    assert server_parent_context is not None
    assert server_parent_context.span_id == spans[1].context.span_id


@pytest.mark.parametrize(
    ("client", "stream_type", "current"),
    [
        (True, StreamType.UNARY, True),
        (True, StreamType.CLIENT_STREAM, True),
        (True, StreamType.SERVER_STREAM, False),
        (True, StreamType.BIDI_STREAM, False),
        (False, StreamType.UNARY, True),
        (False, StreamType.CLIENT_STREAM, True),
        (False, StreamType.SERVER_STREAM, True),
        (False, StreamType.BIDI_STREAM, True),
    ],
)
def test_current_span(
    tracer_provider: TracerProvider,
    client: bool,
    stream_type: StreamType,
    current: bool,
) -> None:
    interceptor = OpenTelemetryInterceptor(
        tracer_provider=tracer_provider, client=client
    )
    method = MethodInfo(
        name="Say",
        service_name="connectrpc.eliza.v1.ElizaService",
        input=SayRequest,
        output=SayResponse,
        idempotency_level=IdempotencyLevel.UNKNOWN,
        stream_type=stream_type,
    )
    ctx = RequestContext(method=method, http_method="POST", request_headers=Headers())

    token = interceptor.on_start_sync(ctx)
    try:
        assert (get_current_span() is token[0]) == current
        # Clients carry the span in the request headers either way.
        assert ("traceparent" in ctx.request_headers) == client
    finally:
        interceptor.on_end_sync(token, ctx, None)
    assert not get_current_span().get_span_context().is_valid


@pytest.mark.anyio
async def test_connect_error(
    client: ElizaServiceClient | ElizaServiceClientSync,
    span_exporter: InMemorySpanExporter,
    metric_reader: InMemoryMetricReader,
) -> None:
    with pytest.raises(ConnectError):
        if isinstance(client, ElizaServiceClient):
            await client.say(SayRequest(sentence="connect error"))
        else:
            await anyio.to_thread.run_sync(
                client.say, SayRequest(sentence="connect error")
            )

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].kind == SpanKind.SERVER
    assert spans[1].kind == SpanKind.CLIENT
    server_trace_context = spans[0].get_span_context()
    assert server_trace_context is not None
    server_parent_context = spans[0].parent
    assert server_parent_context is not None
    client_trace_context = spans[1].get_span_context()
    assert client_trace_context is not None
    assert client_trace_context.trace_id == server_trace_context.trace_id
    assert server_parent_context.span_id == client_trace_context.span_id

    # FAILED_PRECONDITION is the client's fault, not the server's.
    assert [s.status.status_code for s in spans] == [StatusCode.UNSET, StatusCode.ERROR]
    for span in spans:
        assert [e.name for e in span.events] == ["exception"]
        attrs = span.attributes
        assert attrs is not None
        assert attrs["rpc.system.name"] == "connectrpc"
        assert attrs["rpc.method"] == "connectrpc.eliza.v1.ElizaService/Say"
        assert attrs["rpc.status_code"] == "FAILED_PRECONDITION"
        assert attrs["error.type"] == "FAILED_PRECONDITION"
        assert attrs["server.address"] == "localhost"
        assert attrs["server.port"] == 80

    server_attrs = spans[0].attributes
    assert server_attrs is not None
    assert server_attrs["client.address"] == "123.456.7.89"
    assert server_attrs["client.port"] == 143

    metrics = get_metric_data(metric_reader)
    client_metric = metrics[0]
    assert client_metric.name == "rpc.client.call.duration"
    assert (
        client_metric.description
        == "Measures the duration of an outgoing Remote Procedure Call (RPC)"
    )
    assert client_metric.unit == "s"
    client_histogram = cast("Histogram", client_metric.data)
    assert len(client_histogram.data_points) == 1
    assert client_histogram.data_points[0].count == 1
    assert client_histogram.data_points[0].sum > 0
    assert client_histogram.data_points[0].attributes == {
        "rpc.system.name": "connectrpc",
        "rpc.method": "connectrpc.eliza.v1.ElizaService/Say",
        "server.address": "localhost",
        "server.port": 80,
        "error.type": "FAILED_PRECONDITION",
        "rpc.status_code": "FAILED_PRECONDITION",
    }

    server_metric = metrics[1]
    assert server_metric.name == "rpc.server.call.duration"
    assert (
        server_metric.description
        == "Measures the duration of an incoming Remote Procedure Call (RPC)"
    )
    assert server_metric.unit == "s"
    server_histogram = cast("Histogram", server_metric.data)
    assert len(server_histogram.data_points) == 1
    assert server_histogram.data_points[0].count == 1
    assert server_histogram.data_points[0].sum > 0
    assert server_histogram.data_points[0].attributes == {
        "rpc.system.name": "connectrpc",
        "rpc.method": "connectrpc.eliza.v1.ElizaService/Say",
        "server.address": "localhost",
        "server.port": 80,
        "error.type": "FAILED_PRECONDITION",
        "rpc.status_code": "FAILED_PRECONDITION",
    }


@pytest.mark.anyio
async def test_unknown_error(
    client: ElizaServiceClient | ElizaServiceClientSync,
    span_exporter: InMemorySpanExporter,
    metric_reader: InMemoryMetricReader,
) -> None:
    with pytest.raises(ConnectError):
        if isinstance(client, ElizaServiceClient):
            await client.say(SayRequest(sentence="unknown error"))
        else:
            await anyio.to_thread.run_sync(
                client.say, SayRequest(sentence="unknown error")
            )

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].kind == SpanKind.SERVER
    assert spans[1].kind == SpanKind.CLIENT
    server_trace_context = spans[0].get_span_context()
    assert server_trace_context is not None
    server_parent_context = spans[0].parent
    assert server_parent_context is not None
    client_trace_context = spans[1].get_span_context()
    assert client_trace_context is not None
    assert client_trace_context.trace_id == server_trace_context.trace_id
    assert server_parent_context.span_id == client_trace_context.span_id

    for span in spans:
        assert span.status.status_code == StatusCode.ERROR
        attrs = span.attributes
        assert attrs is not None
        assert attrs["rpc.system.name"] == "connectrpc"
        assert attrs["rpc.method"] == "connectrpc.eliza.v1.ElizaService/Say"
        assert attrs["rpc.status_code"] == "UNKNOWN"
        assert attrs["error.type"] == "UNKNOWN"
        assert attrs["server.address"] == "localhost"
        assert attrs["server.port"] == 80

    server_attrs = spans[0].attributes
    assert server_attrs is not None
    assert server_attrs["client.address"] == "123.456.7.89"
    assert server_attrs["client.port"] == 143

    metrics = get_metric_data(metric_reader)
    client_metric = metrics[0]
    assert client_metric.name == "rpc.client.call.duration"
    assert (
        client_metric.description
        == "Measures the duration of an outgoing Remote Procedure Call (RPC)"
    )
    assert client_metric.unit == "s"
    client_histogram = cast("Histogram", client_metric.data)
    assert len(client_histogram.data_points) == 1
    assert client_histogram.data_points[0].count == 1
    assert client_histogram.data_points[0].sum > 0
    assert client_histogram.data_points[0].attributes == {
        "rpc.system.name": "connectrpc",
        "rpc.method": "connectrpc.eliza.v1.ElizaService/Say",
        "server.address": "localhost",
        "server.port": 80,
        "error.type": "UNKNOWN",
        "rpc.status_code": "UNKNOWN",
    }

    server_metric = metrics[1]
    assert server_metric.name == "rpc.server.call.duration"
    assert (
        server_metric.description
        == "Measures the duration of an incoming Remote Procedure Call (RPC)"
    )
    assert server_metric.unit == "s"
    server_histogram = cast("Histogram", server_metric.data)
    assert len(server_histogram.data_points) == 1
    assert server_histogram.data_points[0].count == 1
    assert server_histogram.data_points[0].sum > 0
    assert server_histogram.data_points[0].attributes == {
        "rpc.system.name": "connectrpc",
        "rpc.method": "connectrpc.eliza.v1.ElizaService/Say",
        "server.address": "localhost",
        "server.port": 80,
        "rpc.status_code": "UNKNOWN",
        "error.type": "UNKNOWN",
    }


@pytest.mark.anyio
async def test_http_server_parent(
    app: ElizaServiceASGIApplication | ElizaServiceWSGIApplication,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    if isinstance(app, ElizaServiceASGIApplication):
        transport = ASGITransport(
            cast(
                "ASGIApplication",
                ASGIOpenTelemetryMiddleware(app, tracer_provider=tracer_provider),
            ),
            client=("123.456.7.89", 143),
        )
        client = ElizaServiceClient(
            "http://localhost",
            http_client=Client(transport=transport),
            interceptors=[
                OpenTelemetryInterceptor(tracer_provider=tracer_provider, client=True)
            ],
        )
        await client.say(SayRequest(sentence="Hi"))
    else:
        transport = WSGITransport(
            WSGIOpenTelemetryMiddleware(app, tracer_provider=tracer_provider),
            client=("123.456.7.89", 143),
        )
        client = ElizaServiceClientSync(
            "http://localhost",
            http_client=SyncClient(transport=transport),
            interceptors=[
                OpenTelemetryInterceptor(tracer_provider=tracer_provider, client=True)
            ],
        )
        await anyio.to_thread.run_sync(client.say, SayRequest(sentence="Hi"))

    spans = [
        s
        for s in span_exporter.get_finished_spans()
        if s.instrumentation_scope and s.instrumentation_scope.name == "connectrpc-otel"
    ]
    assert len(spans) == 2
    assert spans[0].kind == SpanKind.SERVER
    assert spans[1].kind == SpanKind.CLIENT
    server_trace_context = spans[0].get_span_context()
    assert server_trace_context is not None
    server_parent_context = spans[0].parent
    assert server_parent_context is not None
    client_trace_context = spans[1].get_span_context()
    assert client_trace_context is not None
    assert client_trace_context.trace_id == server_trace_context.trace_id
    # Parent is the server middleware span, not client span.
    assert server_parent_context.span_id != client_trace_context.span_id

    for span in spans:
        assert span.status.is_unset
        attrs = span.attributes
        assert attrs is not None
        assert attrs["rpc.system.name"] == "connectrpc"
        assert attrs["rpc.method"] == "connectrpc.eliza.v1.ElizaService/Say"
        assert attrs["rpc.status_code"] == "OK"
        assert "error.type" not in attrs
        assert attrs["server.address"] == "localhost"
        assert attrs["server.port"] == 80

    server_attrs = spans[0].attributes
    assert server_attrs is not None
    assert server_attrs["client.address"] == "123.456.7.89"
    assert server_attrs["client.port"] == 143


@pytest.mark.anyio
async def test_non_standard_port(
    app: ElizaServiceASGIApplication | ElizaServiceWSGIApplication,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    if isinstance(app, ElizaServiceASGIApplication):
        transport = ASGITransport(app, client=("123.456.7.89", 143))
        client = ElizaServiceClient(
            "http://localhost:9123",
            http_client=Client(transport=transport),
            interceptors=[
                OpenTelemetryInterceptor(tracer_provider=tracer_provider, client=True)
            ],
        )
        await client.say(SayRequest(sentence="Hi"))
    else:
        transport = WSGITransport(app, client=("123.456.7.89", 143))
        client = ElizaServiceClientSync(
            "http://localhost:9123",
            http_client=SyncClient(transport=transport),
            interceptors=[
                OpenTelemetryInterceptor(tracer_provider=tracer_provider, client=True)
            ],
        )
        await anyio.to_thread.run_sync(client.say, SayRequest(sentence="Hi"))

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].kind == SpanKind.SERVER
    assert spans[1].kind == SpanKind.CLIENT
    server_trace_context = spans[0].get_span_context()
    assert server_trace_context is not None
    server_parent_context = spans[0].parent
    assert server_parent_context is not None
    client_trace_context = spans[1].get_span_context()
    assert client_trace_context is not None
    assert client_trace_context.trace_id == server_trace_context.trace_id
    assert server_parent_context.span_id == client_trace_context.span_id

    for span in spans:
        assert span.status.is_unset
        attrs = span.attributes
        assert attrs is not None
        assert attrs["rpc.system.name"] == "connectrpc"
        assert attrs["rpc.method"] == "connectrpc.eliza.v1.ElizaService/Say"
        assert attrs["rpc.status_code"] == "OK"
        assert "error.type" not in attrs
        assert attrs["server.address"] == "localhost"
        assert attrs["server.port"] == 9123

    server_attrs = spans[0].attributes
    assert server_attrs is not None
    assert server_attrs["client.address"] == "123.456.7.89"
    assert server_attrs["client.port"] == 143


@pytest.mark.anyio
async def test_base_url_with_path(
    app: ElizaServiceASGIApplication | ElizaServiceWSGIApplication,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    interceptor = OpenTelemetryInterceptor(tracer_provider=tracer_provider, client=True)
    # The in-memory transports do not strip the path prefix, so the call fails with
    # not_found after the client span records the address.
    with pytest.raises(ConnectError):
        if isinstance(app, ElizaServiceASGIApplication):
            client = ElizaServiceClient(
                "http://localhost:9123/prefix",
                http_client=Client(transport=ASGITransport(app)),
                interceptors=[interceptor],
            )
            await client.say(SayRequest(sentence="Hi"))
        else:
            client = ElizaServiceClientSync(
                "http://localhost:9123/prefix",
                http_client=SyncClient(transport=WSGITransport(app)),
                interceptors=[interceptor],
            )
            await anyio.to_thread.run_sync(client.say, SayRequest(sentence="Hi"))

    (span,) = span_exporter.get_finished_spans()
    assert span.kind == SpanKind.CLIENT
    attrs = span.attributes
    assert attrs is not None
    assert attrs["server.address"] == "localhost"
    assert attrs["server.port"] == 9123


@pytest.mark.anyio
async def test_invalid_host_header(
    app: ElizaServiceASGIApplication | ElizaServiceWSGIApplication,
    span_exporter: InMemorySpanExporter,
) -> None:
    url = "http://localhost/connectrpc.eliza.v1.ElizaService/Say"
    headers = {"content-type": "application/json", "host": "example.com:abc"}
    if isinstance(app, ElizaServiceASGIApplication):
        res = await Client(transport=ASGITransport(app)).post(
            url, headers=headers, content=b"{}"
        )
    else:
        res = await anyio.to_thread.run_sync(
            functools.partial(
                SyncClient(transport=WSGITransport(app)).post,
                url,
                headers=headers,
                content=b"{}",
            )
        )

    assert res.status == 200
    (span,) = span_exporter.get_finished_spans()
    attrs = span.attributes
    assert attrs is not None
    assert attrs["server.address"] == "example.com:abc"
    assert "server.port" not in attrs


@pytest.mark.parametrize(
    ("address", "expected"),
    [
        ("localhost:80", ("localhost", 80)),
        ("[::1]:8080", ("[::1]", 8080)),
        ("[::1]", ("[::1]", None)),
        ("localhost", ("localhost", None)),
        ("example.com:abc", ("example.com:abc", None)),
    ],
)
def test_split_address(address: str, expected: tuple[str, int | None]) -> None:
    assert _split_address(address) == expected
