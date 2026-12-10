from __future__ import annotations

from dataclasses import dataclass
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Generic, TypeVar
from urllib.parse import parse_qs

from protobuf.wkt.google.protobuf.descriptor_pb import MethodOptions

from ._protocol import HTTPError
from .code import Code
from .errors import ConnectError
from .method import IdempotencyLevel, MethodInfo, StreamType

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterator

    from protobuf import DescMethod

    from .request import RequestContext

REQ = TypeVar("REQ")
RES = TypeVar("RES")
T = TypeVar("T")
U = TypeVar("U")

DEFAULT_READ_MAX_BYTES = 1024 * 1024 * 4  # 4 MB
"""The default maximum size of a request message (4MB)."""


@dataclass(kw_only=True, frozen=True, slots=True)
class Endpoint(Generic[REQ, RES]):
    """Represents an endpoint in a service.

    Attributes:
        method: The method to map to the RPC function.

    """

    method: MethodInfo[REQ, RES]

    @staticmethod
    def unary(
        method: MethodInfo[T, U],
        function: Callable[[T, RequestContext[T, U]], Awaitable[U]],
    ) -> EndpointUnary[T, U]:
        return EndpointUnary(method=method, function=function)

    @staticmethod
    def client_stream(
        method: MethodInfo[T, U],
        function: Callable[[AsyncIterator[T], RequestContext[T, U]], Awaitable[U]],
    ) -> EndpointClientStream[T, U]:
        return EndpointClientStream(method=method, function=function)

    @staticmethod
    def server_stream(
        method: MethodInfo[T, U],
        function: Callable[[T, RequestContext[T, U]], AsyncIterator[U]],
    ) -> EndpointServerStream[T, U]:
        return EndpointServerStream(method=method, function=function)

    @staticmethod
    def bidi_stream(
        method: MethodInfo[T, U],
        function: Callable[[AsyncIterator[T], RequestContext[T, U]], AsyncIterator[U]],
    ) -> EndpointBidiStream[T, U]:
        return EndpointBidiStream(method=method, function=function)


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointUnary(Endpoint[REQ, RES]):
    function: Callable[[REQ, RequestContext[REQ, RES]], Awaitable[RES]]


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointClientStream(Endpoint[REQ, RES]):
    function: Callable[[AsyncIterator[REQ], RequestContext[REQ, RES]], Awaitable[RES]]


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointServerStream(Endpoint[REQ, RES]):
    function: Callable[[REQ, RequestContext[REQ, RES]], AsyncIterator[RES]]


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointBidiStream(Endpoint[REQ, RES]):
    function: Callable[
        [AsyncIterator[REQ], RequestContext[REQ, RES]], AsyncIterator[RES]
    ]


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointSync(Generic[REQ, RES]):
    """Represents a sync endpoint in a service.

    Attributes:
        method: The method to map to the RPC function.

    """

    method: MethodInfo[REQ, RES]

    @staticmethod
    def unary(
        *, method: MethodInfo[T, U], function: Callable[[T, RequestContext[T, U]], U]
    ) -> EndpointUnarySync[T, U]:
        return EndpointUnarySync(method=method, function=function)

    @staticmethod
    def client_stream(
        *,
        method: MethodInfo[T, U],
        function: Callable[[Iterator[T], RequestContext[T, U]], U],
    ) -> EndpointClientStreamSync[T, U]:
        return EndpointClientStreamSync(method=method, function=function)

    @staticmethod
    def server_stream(
        *,
        method: MethodInfo[T, U],
        function: Callable[[T, RequestContext[T, U]], Iterator[U]],
    ) -> EndpointServerStreamSync[T, U]:
        return EndpointServerStreamSync(method=method, function=function)

    @staticmethod
    def bidi_stream(
        method: MethodInfo[T, U],
        function: Callable[[Iterator[T], RequestContext[T, U]], Iterator[U]],
    ) -> EndpointBidiStreamSync[T, U]:
        return EndpointBidiStreamSync(method=method, function=function)


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointUnarySync(EndpointSync[REQ, RES]):
    function: Callable[[REQ, RequestContext[REQ, RES]], RES]


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointClientStreamSync(EndpointSync[REQ, RES]):
    function: Callable[[Iterator[REQ], RequestContext[REQ, RES]], RES]


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointServerStreamSync(EndpointSync[REQ, RES]):
    function: Callable[[REQ, RequestContext[REQ, RES]], Iterator[RES]]


@dataclass(kw_only=True, frozen=True, slots=True)
class EndpointBidiStreamSync(EndpointSync[REQ, RES]):
    function: Callable[[Iterator[REQ], RequestContext[REQ, RES]], Iterator[RES]]


def check_deadline(ctx: RequestContext) -> None:
    """Raise deadline_exceeded if the request's deadline has already passed."""
    if (timeout_ms := ctx.timeout_ms) is not None and timeout_ms <= 0:
        raise ConnectError(Code.DEADLINE_EXCEEDED, "Request timed out")


def method_url(method: DescMethod) -> str:
    return f"/{method.parent.type_name}/{method.name}"


def method_info(method: DescMethod) -> MethodInfo[Any, Any]:
    """Return the MethodInfo for a method descriptor."""
    return MethodInfo(
        name=method.name,
        service_name=method.parent.type_name,
        input=method.input.type,
        output=method.output.type,
        idempotency_level=_idempotency_level(method),
        stream_type=_stream_type(method),
    )


def _idempotency_level(method: DescMethod) -> IdempotencyLevel:
    match method.idempotency:
        case MethodOptions.IdempotencyLevel.NO_SIDE_EFFECTS:
            return IdempotencyLevel.NO_SIDE_EFFECTS
        case MethodOptions.IdempotencyLevel.IDEMPOTENT:
            return IdempotencyLevel.IDEMPOTENT
        case _:
            return IdempotencyLevel.UNKNOWN


def _stream_type(method: DescMethod) -> StreamType:
    match method.method_kind:
        case "unary":
            return StreamType.UNARY
        case "client_streaming":
            return StreamType.CLIENT_STREAM
        case "server_streaming":
            return StreamType.SERVER_STREAM
        case "bidi_streaming":
            return StreamType.BIDI_STREAM


def decode_header(value: bytes) -> str:
    """Decode a request header name or value as UTF-8.

    Raises:
        HTTPError: The bytes are not valid UTF-8.

    """
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError as e:
        raise HTTPError(HTTPStatus.BAD_REQUEST, []) from e


def parse_query(query: bytes) -> dict[str, list[str]]:
    """Parse a GET request's query string, whose bytes must be UTF-8.

    The protocol only permits UTF-8 in a message sent without base64.

    Raises:
        ConnectError: The query string, or a percent-encoded value in it, is not
            valid UTF-8.

    """
    try:
        return parse_qs(query.decode("utf-8"), keep_blank_values=True, errors="strict")
    except UnicodeDecodeError as e:
        raise ConnectError(
            Code.INVALID_ARGUMENT,
            "query string is not valid UTF-8; binary messages require base64=1",
        ) from e
