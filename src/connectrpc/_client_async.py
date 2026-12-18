from __future__ import annotations

import contextlib
import functools
import inspect
from asyncio import CancelledError, current_task
from typing import TYPE_CHECKING, Any, Protocol, TypeVar
from urllib.parse import urlencode

from pyqwest import Client as HTTPClient, Headers as HTTPHeaders, Response

from . import _client_shared
from ._codec import proto_binary_codec
from ._compression import IdentityCompression, _gzip, resolve_compressions
from ._interceptor_async import (
    BidiStreamInterceptor,
    ClientStreamInterceptor,
    Interceptor,
    ServerStreamInterceptor,
    UnaryInterceptor,
    resolve_interceptors,
)
from ._loop import current_loop
from ._protocol import ConnectWireError
from ._protocol_connect import ConnectClientProtocol, ConnectEnvelopeWriter
from ._protocol_grpc import GRPCClientProtocol, GRPCWebClientProtocol
from ._response_metadata import handle_response_headers
from ._shared import decode_message, read_capped_async
from .code import Code
from .errors import ConnectError
from .protocol import ProtocolType

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable, Mapping
    from types import TracebackType
    from typing import Self

    from ._envelope import EnvelopeReader
    from .codec import Codec
    from .compression import Compression
    from .method import MethodInfo
    from .request import Headers, RequestContext
else:
    Self = "Self"

REQ = TypeVar("REQ")
RES = TypeVar("RES")


class _ExecuteUnary(Protocol[REQ, RES]):
    async def __call__(self, request: REQ, ctx: RequestContext[REQ, RES], /) -> RES: ...


class _ExecuteClientStream(Protocol[REQ, RES]):
    async def __call__(
        self, request: AsyncIterator[REQ], ctx: RequestContext[REQ, RES], /
    ) -> RES: ...


class _ExecuteServerStream(Protocol[REQ, RES]):
    def __call__(
        self, request: REQ, ctx: RequestContext[REQ, RES], /
    ) -> AsyncIterator[RES]: ...


class _ExecuteBidiStream(Protocol[REQ, RES]):
    def __call__(
        self, request: AsyncIterator[REQ], ctx: RequestContext[REQ, RES], /
    ) -> AsyncIterator[RES]: ...


class ConnectClient:
    """An asynchronous client for the Connect protocol."""

    _execute_unary: _ExecuteUnary
    _execute_client_stream: _ExecuteClientStream
    _execute_server_stream: _ExecuteServerStream
    _execute_bidi_stream: _ExecuteBidiStream

    def __init__(
        self,
        address: str,
        *,
        codec: Codec | None = None,
        protocol: ProtocolType = ProtocolType.CONNECT,
        accept_compression: Iterable[Compression] | None = None,
        send_compression: Compression | None = _gzip,
        compress_min_bytes: int = 1024,
        timeout_ms: int | None = None,
        read_max_bytes: int | None = None,
        interceptors: Iterable[Interceptor] = (),
        http_client: HTTPClient | None = None,
    ) -> None:
        """Create a new asynchronous Connect client.

        When providing an HTTP client, for example to configure TLS settings,
        it is the caller's responsibility to close it.

        Examples:
            ```python
            from pyqwest import Client
            from my_service import MyServiceClient

            async with (
                Client() as http_client,
                MyServiceClient("http://localhost:8000", http_client=http_client) as client,
            ):
                # Use the client!
            ```

        Args:
            address: The address of the server to connect to, including scheme.
            codec: The [Codec][] to use for requests. If unset, defaults to binary protobuf.
                   For JSON encoding, use [proto_json_codec][connectrpc.codec.proto_json_codec].
            protocol: The [ProtocolType][] to use for requests.
            accept_compression: Compression algorithms to accept from the server. If unset,
                                defaults to gzip. If set to empty, disables response compression.
            send_compression: Compression algorithm to use for sending requests. If unset,
                              defaults to gzip. If set to None, disables request compression.
            compress_min_bytes: Request messages smaller than this many bytes are sent
                                uncompressed. If unset, defaults to 1024. If set to 0, every
                                request message is compressed.
            timeout_ms: The timeout for requests in milliseconds.
            read_max_bytes: The maximum number of bytes to read from the response.
            interceptors: A list of interceptors to apply to requests.
            http_client: A pyqwest Client to use for requests.

        """
        self._address = address
        self._codec = codec or proto_binary_codec()
        self._response_compressions = resolve_compressions(accept_compression)
        self._accept_compression_header = ",".join(self._response_compressions.keys())
        self._send_compression = send_compression or IdentityCompression()
        self._compress_min_bytes = compress_min_bytes
        self._timeout_ms = timeout_ms
        self._read_max_bytes = read_max_bytes
        if http_client:
            self._http_client = http_client
        else:
            # Use shared default transport if not specified
            self._http_client = HTTPClient()
        self._closed = False

        match protocol:
            case ProtocolType.CONNECT:
                self._protocol = ConnectClientProtocol()
            case ProtocolType.GRPC:
                self._protocol = GRPCClientProtocol()
            case ProtocolType.GRPC_WEB:
                self._protocol = GRPCWebClientProtocol()

        interceptors = resolve_interceptors(interceptors)
        execute_unary = self._send_request_unary
        for interceptor in (
            i for i in reversed(interceptors) if isinstance(i, UnaryInterceptor)
        ):
            execute_unary = functools.partial(
                interceptor.intercept_unary, execute_unary
            )
        self._execute_unary = execute_unary

        execute_client_stream = self._send_request_client_stream
        for interceptor in (
            i for i in reversed(interceptors) if isinstance(i, ClientStreamInterceptor)
        ):
            execute_client_stream = functools.partial(
                interceptor.intercept_client_stream, execute_client_stream
            )
        self._execute_client_stream = execute_client_stream

        execute_server_stream: _ExecuteServerStream = self._send_request_server_stream
        for interceptor in (
            i for i in reversed(interceptors) if isinstance(i, ServerStreamInterceptor)
        ):
            execute_server_stream = functools.partial(
                interceptor.intercept_server_stream, execute_server_stream
            )
        self._execute_server_stream = execute_server_stream

        execute_bidi_stream = self._send_request_bidi_stream
        for interceptor in (
            i for i in reversed(interceptors) if isinstance(i, BidiStreamInterceptor)
        ):
            execute_bidi_stream = functools.partial(
                interceptor.intercept_bidi_stream, execute_bidi_stream
            )
        self._execute_bidi_stream = execute_bidi_stream

    async def close(self) -> None:
        """Close the client. After closing, the client cannot be used to make requests."""
        if not self._closed:
            self._closed = True

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc_value: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        await self.close()

    async def execute_unary(
        self,
        *,
        request: REQ,
        method: MethodInfo[REQ, RES],
        headers: Headers | Mapping[str, str] | None = None,
        timeout_ms: int | None = None,
        use_get: bool = False,
    ) -> RES:
        ctx = self._protocol.create_request_context(
            method=method,
            url=self._address,
            http_method="GET" if use_get else "POST",
            user_headers=headers,
            timeout_ms=self._timeout_ms if timeout_ms is None else timeout_ms,
            codec=self._codec,
            stream=False,
            accept_compression=self._accept_compression_header,
            send_compression=self._send_compression,
        )
        return await self._execute_unary(request, ctx)

    async def execute_client_stream(
        self,
        *,
        # This should not be changed to accept a list unless reworking logic that would
        # concatenate them into a single payload that may cause backpressure issues.
        request: AsyncIterator[REQ],
        method: MethodInfo[REQ, RES],
        headers: Headers | Mapping[str, str] | None = None,
        timeout_ms: int | None = None,
    ) -> RES:
        ctx = self._protocol.create_request_context(
            method=method,
            url=self._address,
            http_method="POST",
            user_headers=headers,
            timeout_ms=self._timeout_ms if timeout_ms is None else timeout_ms,
            codec=self._codec,
            stream=True,
            accept_compression=self._accept_compression_header,
            send_compression=self._send_compression,
        )
        return await self._execute_client_stream(request, ctx)

    def execute_server_stream(
        self,
        *,
        request: REQ,
        method: MethodInfo[REQ, RES],
        headers: Headers | Mapping[str, str] | None = None,
        timeout_ms: int | None = None,
    ) -> AsyncIterator[RES]:
        ctx = self._protocol.create_request_context(
            method=method,
            url=self._address,
            http_method="POST",
            user_headers=headers,
            timeout_ms=self._timeout_ms if timeout_ms is None else timeout_ms,
            codec=self._codec,
            stream=True,
            accept_compression=self._accept_compression_header,
            send_compression=self._send_compression,
        )
        return self._execute_server_stream(request, ctx)

    def execute_bidi_stream(
        self,
        *,
        # This should not be changed to accept a list unless reworking logic that would
        # concatenate them into a single payload that may cause backpressure issues.
        request: AsyncIterator[REQ],
        method: MethodInfo[REQ, RES],
        headers: Headers | Mapping[str, str] | None = None,
        timeout_ms: int | None = None,
    ) -> AsyncIterator[RES]:
        ctx = self._protocol.create_request_context(
            method=method,
            url=self._address,
            http_method="POST",
            user_headers=headers,
            timeout_ms=self._timeout_ms if timeout_ms is None else timeout_ms,
            codec=self._codec,
            stream=True,
            accept_compression=self._accept_compression_header,
            send_compression=self._send_compression,
        )
        return self._execute_bidi_stream(request, ctx)

    async def _send_request_unary(
        self, request: REQ, ctx: RequestContext[REQ, RES], /
    ) -> RES:
        if isinstance(self._protocol, GRPCClientProtocol):
            return await _consume_single_response(
                self._send_request_bidi_stream([request], ctx)
            )

        request_headers = HTTPHeaders(ctx.request_headers.allitems())
        url = f"{self._address}/{ctx.method.service_name}/{ctx.method.name}"
        loop = current_loop()
        if (timeout_ms := ctx.timeout_ms) is not None:
            if timeout_ms <= 0:
                raise ConnectError(Code.DEADLINE_EXCEEDED, "Request timed out")
            deadline = loop.time() + timeout_ms / 1000.0
        else:
            deadline = None

        try:
            request_data = self._codec.encode(request)
            if len(request_data) >= self._compress_min_bytes:
                request_data = self._send_compression.compress(request_data)
            else:
                request_headers.pop("content-encoding", None)

            content = request_data
            if ctx.http_method == "GET":
                params = _client_shared.prepare_get_params(
                    self._codec, request_data, request_headers
                )
                params_str = urlencode(params)
                url = f"{url}?{params_str}"
                request_headers.pop("content-type", None)
                content = None
            async with (
                loop.timeout_at(deadline),
                self._http_client.stream(
                    ctx.http_method, url, headers=request_headers, content=content
                ) as resp,
            ):
                handle_response_headers(resp.status, resp.headers, ctx)

                self._protocol.validate_response(
                    self._codec.name(),
                    resp.status,
                    resp.headers.get("content-type", ""),
                )
                # Decompression itself is handled by pyqwest, but we validate it
                # by resolving it.
                self._protocol.handle_response_compression(
                    resp.headers, self._response_compressions, stream=False
                )

                body = await read_capped_async(resp.content, self._read_max_bytes)
                if resp.status == 200:
                    return decode_message(
                        self._codec, body, ctx.method.output, code=Code.INTERNAL
                    )
                raise ConnectWireError.from_body(resp.status, body).to_exception()
        except TimeoutError as e:
            raise ConnectError(Code.DEADLINE_EXCEEDED, "Request timed out") from e
        except ConnectError:
            raise
        except CancelledError as e:
            if _caller_cancelled():
                raise
            raise ConnectError(Code.CANCELED, "Request was cancelled") from e
        except Exception as e:
            raise _client_shared.map_error(e) from e

    async def _send_request_client_stream(
        self, request: AsyncIterator[REQ], ctx: RequestContext[REQ, RES], /
    ) -> RES:
        return await _consume_single_response(
            self._send_request_bidi_stream(request, ctx)
        )

    def _send_request_server_stream(
        self, request: REQ, ctx: RequestContext[REQ, RES], /
    ) -> AsyncIterator[RES]:
        return self._send_request_bidi_stream([request], ctx)

    async def _send_request_bidi_stream(
        self, request: AsyncIterator[REQ] | list[REQ], ctx: RequestContext[REQ, RES], /
    ) -> AsyncIterator[RES]:
        request_headers = HTTPHeaders(ctx.request_headers.allitems())
        url = f"{self._address}/{ctx.method.service_name}/{ctx.method.name}"
        loop = current_loop()
        if (timeout_ms := ctx.timeout_ms) is not None:
            if timeout_ms <= 0:
                raise ConnectError(Code.DEADLINE_EXCEEDED, "Request timed out")
            deadline = loop.time() + timeout_ms / 1000.0
        else:
            deadline = None

        reader: EnvelopeReader | None = None
        resp: Response | None = None
        try:
            request_data = _request_content(
                request, self._codec, self._send_compression, self._compress_min_bytes
            )

            # The deadline is applied to each network wait rather than the whole
            # block, so it is never in effect while suspended at a yield, where it
            # would cancel the caller's task instead of the request.
            async with contextlib.AsyncExitStack() as stack:
                async with loop.timeout_at(deadline):
                    resp = await stack.enter_async_context(
                        self._http_client.stream(
                            "POST", url, headers=request_headers, content=request_data
                        )
                    )
                handle_response_headers(resp.status, resp.headers, ctx)
                if resp.status == 200:
                    self._protocol.validate_stream_response(
                        self._codec.name(), resp.headers.get("content-type", "")
                    )
                    compression = self._protocol.handle_response_compression(
                        resp.headers, self._response_compressions, stream=True
                    )
                    with self._protocol.create_envelope_reader(
                        ctx.method.output,
                        self._codec,
                        compression,
                        self._read_max_bytes,
                    ) as reader:
                        reader.response_trailers = ctx.response_trailers
                        it = aiter(resp.content)
                        while True:
                            # A read of buffered data doesn't suspend, so the timeout
                            # alone wouldn't fire once the deadline has passed.
                            if deadline is not None and loop.time() >= deadline:
                                raise TimeoutError
                            async with loop.timeout_at(deadline):
                                try:
                                    chunk = await anext(it)
                                except StopAsyncIteration:
                                    break
                                except Exception:
                                    # Check if the server's result has already completed.
                                    # We treat a request as a success if the server completed,
                                    # even if the connection resets after.
                                    if reader.ended:
                                        break
                                    raise
                            for message in reader.feed(bytes(chunk)):
                                yield message
                                # Check for cancellation each message. While this seems heavyweight,
                                # conformance tests require it.
                                await loop.checkpoint()
                    reader.handle_response_complete(resp)
                else:
                    raise ConnectWireError.from_http_status(resp.status).to_exception()
        except TimeoutError as e:
            raise ConnectError(Code.DEADLINE_EXCEEDED, "Request timed out") from e
        except ConnectError:
            raise
        except CancelledError as e:
            if _caller_cancelled():
                raise
            raise ConnectError(Code.CANCELED, "Request was cancelled") from e
        except Exception as e:
            if rst_err := _client_shared.maybe_map_stream_reset(e, ctx):
                # It is possible for a reset to come with trailers which should
                # be used.
                if reader and resp:
                    reader.handle_response_complete(resp, rst_err)
                raise rst_err from e
            raise _client_shared.map_error(e) from e


def _request_content(
    msgs: AsyncIterator[Any] | list[Any],
    codec: Codec,
    compression: Compression | None,
    compress_min_bytes: int,
) -> bytes | AsyncIterator[bytes]:
    if isinstance(msgs, list):
        writer = ConnectEnvelopeWriter(codec, compression, compress_min_bytes)
        return b"".join(writer.write(msg) for msg in msgs)
    return _streaming_request_content(msgs, codec, compression, compress_min_bytes)


async def _streaming_request_content(
    msgs: AsyncIterator[Any],
    codec: Codec,
    compression: Compression | None,
    compress_min_bytes: int,
) -> AsyncIterator[bytes]:
    writer = ConnectEnvelopeWriter(codec, compression, compress_min_bytes)
    try:
        async for msg in msgs:
            yield writer.write(msg)
    finally:
        # A call can end before the request stream does, for example when the
        # server responds early. Other iterators, such as the receive side of a
        # channel, belong to the caller.
        if inspect.isasyncgen(msgs):
            await msgs.aclose()


def _caller_cancelled() -> bool:
    """Whether the calling task is being cancelled, e.g. by asyncio.timeout."""
    task = current_task()
    return task is not None and task.cancelling() > 0


async def _consume_single_response(stream: AsyncIterator[RES]) -> RES:
    res = None
    async for message in stream:
        if res is not None:
            raise ConnectError(
                Code.UNIMPLEMENTED, "unary response has multiple messages"
            )
        res = message
    if res is None:
        raise ConnectError(Code.UNIMPLEMENTED, "unary response has zero messages")
    return res
