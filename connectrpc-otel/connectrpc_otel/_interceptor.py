from __future__ import annotations

import time
from typing import TYPE_CHECKING, TypeAlias, TypeVar, cast

from connectrpc.code import Code
from connectrpc.errors import ConnectError
from connectrpc.method import StreamType
from opentelemetry.context import attach, detach
from opentelemetry.metrics import MeterProvider, get_meter_provider
from opentelemetry.propagate import get_global_textmap
from opentelemetry.propagators.textmap import Setter, TextMapPropagator, default_setter
from opentelemetry.trace import (
    Span,
    SpanKind,
    Status,
    StatusCode,
    TracerProvider,
    get_current_span,
    get_tracer_provider,
    set_span_in_context,
)
from opentelemetry.util.types import AttributeValue

from ._semconv import (
    CLIENT_ADDRESS,
    CLIENT_PORT,
    ERROR_TYPE,
    RPC_CLIENT_CALL_DURATION,
    RPC_METHOD,
    RPC_REQUEST_HEADER,
    RPC_RESPONSE_HEADER,
    RPC_RESPONSE_TRAILER,
    RPC_SERVER_CALL_DURATION,
    RPC_STATUS_CODE,
    RPC_SYSTEM_NAME,
    SERVER_ADDRESS,
    SERVER_PORT,
    RpcSystemNameValues,
)
from ._version import __version__

if TYPE_CHECKING:
    import contextvars
    from collections.abc import Iterable, MutableMapping

    from connectrpc.request import Headers, RequestContext
    from opentelemetry.context import Context

REQ = TypeVar("REQ")
RES = TypeVar("RES")

Token: TypeAlias = tuple[
    Span, "contextvars.Token[Context] | None", float, dict[str, AttributeValue]
]

# Codes that mark server spans as errors, from
# https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/rpc/connect-rpc.md#server
_SERVER_ERROR_CODES = frozenset(
    (
        Code.UNKNOWN,
        Code.DEADLINE_EXCEEDED,
        Code.UNIMPLEMENTED,
        Code.INTERNAL,
        Code.UNAVAILABLE,
        Code.DATA_LOSS,
    )
)

# Workaround bad typing
_DEFAULT_TEXTMAP_SETTER = cast("Setter[MutableMapping[str, str]]", default_setter)


class OpenTelemetryInterceptor:
    """Interceptor to generate telemetry for RPC server and client requests."""

    def __init__(
        self,
        *,
        propagator: TextMapPropagator | None = None,
        tracer_provider: TracerProvider | None = None,
        meter_provider: MeterProvider | None = None,
        client: bool = False,
        capture_request_headers: Iterable[str] = (),
        capture_response_headers: Iterable[str] = (),
        capture_response_trailers: Iterable[str] = (),
    ) -> None:
        """Create a new OpenTelemetry interceptor.

        Args:
            propagator: The OpenTelemetry TextMapPropagator to use. If not
                provided, the global default will be used.
            tracer_provider: The OpenTelemetry TracerProvider to use. If not
                provided, the global default will be used.
            meter_provider: The OpenTelemetry MeterProvider to use. If not
                provided, the global default will be used.
            client: Whether this interceptor is for a client or server.
            capture_request_headers: Request headers to record on spans, as
                `rpc.request.header.<key>` attributes.
            capture_response_headers: Response headers to record on spans, as
                `rpc.response.header.<key>` attributes.
            capture_response_trailers: Response trailers to record on spans, as
                `rpc.response.trailer.<key>` attributes.

        """
        self._client = client
        self._request_header_keys = _normalize_keys(capture_request_headers)
        self._response_header_keys = _normalize_keys(capture_response_headers)
        self._response_trailer_keys = _normalize_keys(capture_response_trailers)
        tracer_provider = tracer_provider or get_tracer_provider()
        self._tracer = tracer_provider.get_tracer("connectrpc-otel", __version__)
        self._propagator = propagator or get_global_textmap()

        meter_provider = meter_provider or get_meter_provider()
        meter = meter_provider.get_meter("connectrpc-otel", __version__)

        self._call_duration = meter.create_histogram(
            name=(RPC_CLIENT_CALL_DURATION if client else RPC_SERVER_CALL_DURATION),
            description=f"Measures the duration of an {'outgoing' if client else 'incoming'} Remote Procedure Call (RPC)",
            unit="s",
            explicit_bucket_boundaries_advisory=[
                0.005,
                0.01,
                0.025,
                0.05,
                0.075,
                0.1,
                0.25,
                0.5,
                0.75,
                1,
                2.5,
                5,
                7.5,
                10,
            ],
        )

    async def on_start(self, ctx: RequestContext) -> Token:
        return self.on_start_sync(ctx)

    def on_start_sync(self, ctx: RequestContext) -> Token:
        start_time = time.perf_counter()

        rpc_method = f"{ctx.method.service_name}/{ctx.method.name}"
        shared_attrs: dict[str, AttributeValue] = {
            RPC_SYSTEM_NAME: RpcSystemNameValues.CONNECTRPC.value,
            RPC_METHOD: rpc_method,
        }

        if sa := ctx.server_address:
            addr, port = _split_address(sa)
            shared_attrs[SERVER_ADDRESS] = addr
            if port is not None:
                shared_attrs[SERVER_PORT] = port

        span = self._start_span(ctx, rpc_method, shared_attrs)
        span_ctx = set_span_in_context(span)
        if self._client:
            self._propagator.inject(
                ctx.request_headers, context=span_ctx, setter=_DEFAULT_TEXTMAP_SETTER
            )
        context_token = None
        # The caller handles a streamed response between messages, possibly in
        # another task, so the client span isn't made current for it.
        if not self._client or ctx.method.stream_type in (
            StreamType.UNARY,
            StreamType.CLIENT_STREAM,
        ):
            context_token = attach(span_ctx)
        return span, context_token, start_time, shared_attrs

    async def on_end(
        self, token: Token, ctx: RequestContext, error: Exception | None
    ) -> None:
        self.on_end_sync(token, ctx, error)

    def on_end_sync(
        self, token: Token, ctx: RequestContext, error: Exception | None
    ) -> None:
        span, context_token, start_time, shared_attrs = token
        end_time = time.perf_counter()
        status_attrs = _status_attributes(error)
        span.set_attributes(status_attrs)
        if self._response_header_keys:
            span.set_attributes(
                _header_attributes(
                    RPC_RESPONSE_HEADER,
                    ctx.response_headers,
                    self._response_header_keys,
                )
            )
        if self._response_trailer_keys:
            span.set_attributes(
                _header_attributes(
                    RPC_RESPONSE_TRAILER,
                    ctx.response_trailers,
                    self._response_trailer_keys,
                )
            )
        # Won't use shared_attrs anymore, no need to copy.
        metric_attrs = shared_attrs
        metric_attrs.update(status_attrs)
        self._call_duration.record(end_time - start_time, metric_attrs)
        if error:
            span.record_exception(error)
            if self._client or _error_code(error) in _SERVER_ERROR_CODES:
                span.set_status(
                    Status(StatusCode.ERROR, f"{type(error).__name__}: {error}")
                )
        span.end()
        if context_token is not None:
            detach(context_token)

    def _start_span(
        self,
        ctx: RequestContext,
        span_name: str,
        shared_attrs: dict[str, AttributeValue],
    ) -> Span:
        parent_otel_ctx = None
        if self._client:
            span_kind = SpanKind.CLIENT
        else:
            span_kind = SpanKind.SERVER
            parent_span = get_current_span()
            if not parent_span.get_span_context().is_valid:
                carrier = ctx.request_headers
                parent_otel_ctx = self._propagator.extract(carrier)

        attrs: dict[str, AttributeValue] = shared_attrs.copy()
        if self._request_header_keys:
            attrs.update(
                _header_attributes(
                    RPC_REQUEST_HEADER, ctx.request_headers, self._request_header_keys
                )
            )

        if ca := ctx.client_address:
            addr, port = _split_address(ca)
            attrs[CLIENT_ADDRESS] = addr
            if port is not None:
                attrs[CLIENT_PORT] = port

        return self._tracer.start_span(
            span_name, kind=span_kind, attributes=attrs, context=parent_otel_ctx
        )


def _status_attributes(error: Exception | None) -> dict[str, AttributeValue]:
    """Return the status attributes of an RPC, which succeeded if error is None.

    Codes are upper case, such as DEADLINE_EXCEEDED, matching otelconnect-go.
    """
    if error is None:
        return {RPC_STATUS_CODE: "OK"}
    code = _error_code(error).name
    return {RPC_STATUS_CODE: code, ERROR_TYPE: code}


def _normalize_keys(keys: Iterable[str]) -> tuple[str, ...]:
    """Return header keys lowercased, as they appear in attribute names."""
    return tuple(key.lower() for key in keys)


def _header_attributes(
    prefix: str, headers: Headers, keys: tuple[str, ...]
) -> dict[str, AttributeValue]:
    """Return an attribute for each of the keys present in headers."""
    return {
        f"{prefix}.{key}": list(values)
        for key in keys
        if (values := headers.getall(key))
    }


def _error_code(error: Exception) -> Code:
    """Return the code of an RPC that ended with error.

    An exception other than [ConnectError][connectrpc.errors.ConnectError] is
    sent to clients as UNKNOWN, so it is recorded that way.
    """
    return error.code if isinstance(error, ConnectError) else Code.UNKNOWN


def _split_address(address: str) -> tuple[str, int | None]:
    """Split an "address:port" string, returning no port if it has no valid one."""
    host, _, port = address.rpartition(":")
    if not host or not port.isdigit():
        return address, None
    return host, int(port)
