from __future__ import annotations

import asyncio
import functools
import json
import threading
import time
from http import HTTPStatus
from typing import TYPE_CHECKING, NoReturn

import anyio
import anyio.lowlevel
import pytest
from pyqwest import (
    Client,
    FullResponse,
    Headers,
    Request,
    Response,
    SyncClient,
    SyncRequest,
    SyncResponse,
    SyncTransport,
    Transport,
)
from pyqwest.testing import ASGITransport, WSGITransport

from connectrpc._protocol import HTTPError
from connectrpc.client import ResponseMetadata
from connectrpc.code import Code
from connectrpc.compression.brotli import BrotliCompression
from connectrpc.compression.gzip import GzipCompression
from connectrpc.errors import ConnectError
from connectrpc.protocol import ProtocolType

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

    from asgiref.typing import HTTPRequestEvent, HTTPScope

    from connectrpc.request import RequestContext

_errors = [
    (Code.CANCELED, "Operation was cancelled", 499),
    (Code.UNKNOWN, "An unknown error occurred", 500),
    (Code.INVALID_ARGUMENT, "That's not right", 400),
    (Code.DEADLINE_EXCEEDED, "Deadline exceeded", 504),
    (Code.NOT_FOUND, "Resource not found", 404),
    (Code.ALREADY_EXISTS, "Resource already exists", 409),
    (Code.PERMISSION_DENIED, "Permission denied", 403),
    (Code.RESOURCE_EXHAUSTED, "Resource exhausted", 429),
    (Code.FAILED_PRECONDITION, "Failed precondition", 400),
    (Code.ABORTED, "Operation aborted", 409),
    (Code.OUT_OF_RANGE, "Out of range", 400),
    (Code.UNIMPLEMENTED, "Method not implemented", 501),
    (Code.INTERNAL, "Internal server error", 500),
    (Code.UNAVAILABLE, "Service unavailable", 503),
    (Code.DATA_LOSS, "Data loss occurred", 500),
    (Code.UNAUTHENTICATED, "Unauthenticated access", 401),
]


@pytest.mark.parametrize(("code", "message", "http_status"), _errors)
def test_sync_errors(code: Code, message: str, http_status: int) -> None:
    class ErrorHaberdasherSync(HaberdasherSync):
        def __init__(self, exception: ConnectError) -> None:
            self._exception = exception

        def make_hat(self, _request, _ctx) -> NoReturn:
            raise self._exception

    haberdasher = ErrorHaberdasherSync(ConnectError(code, message))
    app = HaberdasherWSGIApplication(haberdasher)
    transport = WSGITransport(app)

    recorded_response: SyncResponse | None = SyncResponse(status=100)

    class ResponseRecorder(SyncTransport):
        def __init__(self, transport: SyncTransport) -> None:
            self._transport = transport

        def execute_sync(self, request: SyncRequest) -> SyncResponse:
            nonlocal recorded_response
            response = self._transport.execute_sync(request)
            recorded_response = response
            return response

    http_client = SyncClient(transport=ResponseRecorder(transport))

    with (
        HaberdasherClientSync("http://localhost", http_client=http_client) as client,
        pytest.raises(ConnectError) as exc_info,
        ResponseMetadata() as resp,
    ):
        client.make_hat(request=Size(inches=10))

    assert exc_info.value.code == code
    assert exc_info.value.message == message
    assert recorded_response is not None
    assert recorded_response.status == http_status
    assert resp.http_status == http_status


@pytest.mark.anyio
@pytest.mark.parametrize(("code", "message", "http_status"), _errors)
async def test_async_errors(code: Code, message: str, http_status: int) -> None:
    class ErrorHaberdasher(Haberdasher):
        def __init__(self, exception: ConnectError) -> None:
            self._exception = exception

        async def make_hat(self, _request, _ctx) -> NoReturn:
            raise self._exception

    haberdasher = ErrorHaberdasher(ConnectError(code, message))
    app = HaberdasherASGIApplication(haberdasher)
    transport = ASGITransport(app)

    recorded_response: Response | None = Response(status=100)

    class ResponseRecorder(Transport):
        def __init__(self, transport: Transport) -> None:
            self._transport = transport

        async def execute(self, request: Request) -> Response:
            nonlocal recorded_response
            response = await self._transport.execute(request)
            recorded_response = response
            return response

    http_client = Client(transport=ResponseRecorder(transport))
    async with HaberdasherClient("http://localhost", http_client=http_client) as client:
        with pytest.raises(ConnectError) as exc_info, ResponseMetadata() as resp:
            await client.make_hat(request=Size(inches=10))

    assert exc_info.value.code == code
    assert exc_info.value.message == message
    assert recorded_response is not None
    assert recorded_response.status == http_status
    assert resp.http_status == http_status


_http_status_errors = [
    pytest.param(400, b"", {}, Code.INTERNAL, "Bad Request", id="400"),
    pytest.param(401, b"", {}, Code.UNAUTHENTICATED, "Unauthorized", id="401"),
    pytest.param(403, b"", {}, Code.PERMISSION_DENIED, "Forbidden", id="403"),
    pytest.param(404, b"", {}, Code.UNIMPLEMENTED, "Not Found", id="404"),
    pytest.param(429, b"", {}, Code.UNAVAILABLE, "Too Many Requests", id="429"),
    pytest.param(499, b"", {}, Code.UNKNOWN, "Client Closed Request", id="499"),
    pytest.param(502, b"", {}, Code.UNAVAILABLE, "Bad Gateway", id="502"),
    pytest.param(503, b"", {}, Code.UNAVAILABLE, "Service Unavailable", id="503"),
    pytest.param(504, b"", {}, Code.UNAVAILABLE, "Gateway Timeout", id="504"),
]

_http_errors = [
    *_http_status_errors,
    pytest.param(
        400,
        b'{"code": "invalid_argument", "message": "Bad parameter"}',
        {"content-type": "application/json"},
        Code.INVALID_ARGUMENT,
        "Bad parameter",
        id="connect error",
    ),
    pytest.param(
        400,
        b'{"message": "Bad parameter"}',
        {"content-type": "application/json"},
        Code.INTERNAL,
        "Bad parameter",
        id="connect error without code",
    ),
    pytest.param(
        404,
        b'{"code": "not_found"}',
        {"content-type": "application/json"},
        Code.NOT_FOUND,
        "",
        id="connect error without message",
    ),
    pytest.param(
        400,
        b'{"code": "bad_thing", "message": "Bad parameter"}',
        {"content-type": "application/json"},
        Code.INTERNAL,
        "Bad parameter",
        id="connect error unrecognized code",
    ),
    pytest.param(
        404,
        b'{"code": 5, "message": "Not found"}',
        {"content-type": "application/json"},
        Code.UNIMPLEMENTED,
        "Not found",
        id="connect error numeric code",
    ),
    pytest.param(
        418,
        b'{"code": "bad_thing", "message": "Teapot"}',
        {"content-type": "application/json"},
        Code.UNKNOWN,
        "Teapot",
        id="connect error unrecognized code unmapped status",
    ),
    pytest.param(
        502, b'"{bad_json', {}, Code.UNAVAILABLE, "Bad Gateway", id="bad json"
    ),
    pytest.param(
        200,
        b"weird encoding",
        {"content-type": "application/proto", "content-encoding": "weird"},
        Code.INTERNAL,
        "unknown encoding 'weird'; accepted encodings are gzip, identity",
        id="bad encoding",
    ),
    pytest.param(
        200,
        b"\xff\xff\xff",
        {"content-type": "application/proto"},
        Code.INTERNAL,
        "unmarshal message: invalid varint",
        id="malformed message",
    ),
]


@pytest.mark.parametrize(
    ("response_status", "content", "response_headers", "code", "message"), _http_errors
)
def test_sync_http_errors(
    response_status, content, response_headers, code, message
) -> None:
    class MockTransport(SyncTransport):
        def execute_sync(self, request: SyncRequest) -> SyncResponse:  # noqa: ARG002
            return SyncResponse(
                status=response_status,
                content=content,
                headers=Headers(response_headers),
            )

    with (
        HaberdasherClientSync(
            "http://localhost", http_client=SyncClient(transport=MockTransport())
        ) as client,
        pytest.raises(ConnectError) as exc_info,
        ResponseMetadata() as resp,
    ):
        client.make_hat(request=Size(inches=10))
    assert exc_info.value.code == code
    assert exc_info.value.message == message
    assert resp.http_status == response_status
    assert resp.headers == response_headers


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("response_status", "content", "response_headers", "code", "message"), _http_errors
)
async def test_async_http_errors(
    response_status, content, response_headers, code, message
) -> None:
    class MockTransport(Transport):
        async def execute(self, request: Request) -> Response:  # noqa: ARG002
            return Response(
                status=response_status,
                content=content,
                headers=Headers(response_headers),
            )

    async with HaberdasherClient(
        "http://localhost", http_client=Client(transport=MockTransport())
    ) as client:
        with pytest.raises(ConnectError) as exc_info, ResponseMetadata() as resp:
            await client.make_hat(request=Size(inches=10))
    assert exc_info.value.code == code
    assert exc_info.value.message == message
    assert resp.http_status == response_status
    assert resp.headers == response_headers


# Only Connect unary reads an error from a non-200 body; gRPC unary is
# streaming on the wire, so every call here maps the status alone.
_streaming_http_errors = [
    *_http_status_errors,
    pytest.param(
        503,
        b'{"code": "not_found", "message": "from body"}',
        {"content-type": "application/json"},
        Code.UNAVAILABLE,
        "Service Unavailable",
        id="connect error body",
    ),
]

_streaming_calls = [
    pytest.param(ProtocolType.CONNECT, "server_stream", id="connect-server_stream"),
    pytest.param(ProtocolType.GRPC, "unary", id="grpc-unary"),
    pytest.param(ProtocolType.GRPC, "server_stream", id="grpc-server_stream"),
    pytest.param(ProtocolType.GRPC_WEB, "unary", id="grpc_web-unary"),
    pytest.param(ProtocolType.GRPC_WEB, "server_stream", id="grpc_web-server_stream"),
]


@pytest.mark.parametrize(("protocol", "method"), _streaming_calls)
@pytest.mark.parametrize(
    ("response_status", "content", "response_headers", "code", "message"),
    _streaming_http_errors,
)
def test_sync_streaming_http_errors(
    protocol, method, response_status, content, response_headers, code, message
) -> None:
    class MockTransport(SyncTransport):
        def execute_sync(self, request: SyncRequest) -> SyncResponse:  # noqa: ARG002
            return SyncResponse(
                status=response_status,
                content=content,
                headers=Headers(response_headers),
            )

    with (
        HaberdasherClientSync(
            "http://localhost",
            protocol=protocol,
            http_client=SyncClient(transport=MockTransport()),
        ) as client,
        pytest.raises(ConnectError) as exc_info,
        ResponseMetadata() as resp,
    ):
        match method:
            case "unary":
                client.make_hat(request=Size(inches=10))
            case "server_stream":
                for _ in client.make_similar_hats(request=Size(inches=10)):
                    pass
    assert exc_info.value.code == code
    assert exc_info.value.message == message
    assert resp.http_status == response_status
    assert resp.headers == response_headers


@pytest.mark.anyio
@pytest.mark.parametrize(("protocol", "method"), _streaming_calls)
@pytest.mark.parametrize(
    ("response_status", "content", "response_headers", "code", "message"),
    _streaming_http_errors,
)
async def test_async_streaming_http_errors(
    protocol, method, response_status, content, response_headers, code, message
) -> None:
    class MockTransport(Transport):
        async def execute(self, request: Request) -> Response:  # noqa: ARG002
            return Response(
                status=response_status,
                content=content,
                headers=Headers(response_headers),
            )

    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(transport=MockTransport()),
    ) as client:
        with pytest.raises(ConnectError) as exc_info, ResponseMetadata() as resp:
            match method:
                case "unary":
                    await client.make_hat(request=Size(inches=10))
                case "server_stream":
                    async for _ in client.make_similar_hats(request=Size(inches=10)):
                        pass
    assert exc_info.value.code == code
    assert exc_info.value.message == message
    assert resp.http_status == response_status
    assert resp.headers == response_headers


_client_errors = [
    pytest.param(
        "PUT",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto"},
        Size(inches=10).to_binary(),
        HTTPStatus.METHOD_NOT_ALLOWED,
        {"Allow": "GET, POST"},
        None,
        id="bad method",
    ),
    pytest.param(
        "POST",
        "/notservicemethod",
        {"Content-Type": "application/proto"},
        Size(inches=10).to_binary(),
        HTTPStatus.NOT_FOUND,
        {},
        None,
        id="not found",
    ),
    pytest.param(
        "POST",
        "/notservice/method",
        {"Content-Type": "application/proto"},
        Size(inches=10).to_binary(),
        HTTPStatus.NOT_FOUND,
        {},
        None,
        id="not present service",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/notmethod",
        {"Content-Type": "application/proto"},
        Size(inches=10).to_binary(),
        HTTPStatus.NOT_FOUND,
        {},
        None,
        id="not present method",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "text/html"},
        Size(inches=10).to_binary(),
        HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
        {"Accept-Post": "application/json, application/proto"},
        None,
        id="bad content type",
    ),
    pytest.param(
        "GET",
        "/connectrpc.example.Haberdasher/MakeHat?encoding=xml&message=",
        {},
        b"",
        HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
        {"Accept-Post": "application/json, application/proto"},
        None,
        id="get unknown encoding",
    ),
    pytest.param(
        "GET",
        "/connectrpc.example.Haberdasher/MakeHat?message=",
        {},
        b"",
        HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
        {"Accept-Post": "application/json, application/proto"},
        None,
        id="get missing encoding",
    ),
    pytest.param(
        "GET",
        "/connectrpc.example.Haberdasher/MakeHat?encoding=proto&base64=1&message=a",
        {},
        b"",
        HTTPStatus.BAD_REQUEST,
        {"content-type": "application/json"},
        b'{"code": "invalid_argument", "message": "Invalid base64 encoding: '
        b"Invalid base64-encoded string: number of data characters (1) cannot be "
        b'1 more than a multiple of 4"}',
        id="get invalid base64",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto", "Content-Encoding": "br"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/proto",
            "content-encoding": "identity",
            "vary": "Accept-Encoding",
        },
        b"",
        id="empty compressed body",
    ),
    pytest.param(
        "GET",
        "/connectrpc.example.Haberdasher/MakeHat?encoding=proto&compression=br&message=",
        {},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/proto",
            "content-encoding": "identity",
            "vary": "Accept-Encoding",
        },
        b"",
        id="get empty compressed message",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeSimilarHats",
        {"Content-Type": "application/connect+xml"},
        b"",
        HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
        {"Accept-Post": "application/connect+json, application/connect+proto"},
        None,
        id="stream unknown codec",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto", "connect-protocol-version": "2"},
        Size(inches=10).to_binary(),
        HTTPStatus.BAD_REQUEST,
        {"content-type": "application/json"},
        None,
        id="bad connect protocol version",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto", "connect-timeout-ms": "10000000000"},
        Size(inches=10).to_binary(),
        HTTPStatus.BAD_REQUEST,
        {"content-type": "application/json"},
        None,
        id="connect timeout header too long",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto", "connect-timeout-ms": "goodbeer"},
        Size(inches=10).to_binary(),
        HTTPStatus.BAD_REQUEST,
        {"content-type": "application/json"},
        None,
        id="connect timeout header invalid",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto", "connect-timeout-ms": "-1"},
        Size(inches=10).to_binary(),
        HTTPStatus.BAD_REQUEST,
        {"content-type": "application/json"},
        None,
        id="connect timeout header negative",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto", "connect-timeout-ms": ""},
        Size(inches=10).to_binary(),
        HTTPStatus.BAD_REQUEST,
        {"content-type": "application/json"},
        b'{"code": "invalid_argument", "message": "Invalid timeout header: \'\'"}',
        id="connect timeout header empty",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/proto", "connect-timeout-ms": "0"},
        Size(inches=10).to_binary(),
        HTTPStatus.GATEWAY_TIMEOUT,
        {"content-type": "application/json"},
        b'{"code": "deadline_exceeded", "message": "Request timed out"}',
        id="connect timeout header zero",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeSimilarHats",
        {"Content-Type": "application/connect+proto", "connect-timeout-ms": "+5"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/connect+proto",
            "connect-content-encoding": "identity",
        },
        b'\x02\x00\x00\x00R{"error": {"code": "invalid_argument", '
        b'"message": "Invalid timeout header: \'+5\'"}}',
        id="stream connect timeout header invalid",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeSimilarHats",
        {"Content-Type": "application/connect+proto", "connect-timeout-ms": "0"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/connect+proto",
            "connect-content-encoding": "identity",
        },
        b'\x02\x00\x00\x00H{"error": {"code": "deadline_exceeded", '
        b'"message": "Request timed out"}}',
        id="stream connect timeout header zero",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/grpc", "grpc-timeout": "-5m"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/grpc",
            "grpc-status": "3",
            "grpc-message": "protocol%20error%3A%20invalid%20timeout%20%27-5m%27",
        },
        None,
        id="grpc timeout header negative",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/grpc-web", "grpc-timeout": "-5m"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/grpc-web",
            "grpc-status": "3",
            "grpc-message": "protocol%20error%3A%20invalid%20timeout%20%27-5m%27",
        },
        None,
        id="grpc-web timeout header negative",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/grpc", "grpc-timeout": "0m"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/grpc",
            "grpc-status": "4",
            "grpc-message": "Request%20timed%20out",
        },
        None,
        id="grpc timeout header zero",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/grpc-web", "grpc-timeout": "0m"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/grpc-web",
            "grpc-status": "4",
            "grpc-message": "Request%20timed%20out",
        },
        None,
        id="grpc-web timeout header zero",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/grpc+json", "grpc-timeout": "-5m"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/grpc+json",
            "grpc-status": "3",
            "grpc-message": "protocol%20error%3A%20invalid%20timeout%20%27-5m%27",
        },
        None,
        id="grpc json timeout header negative",
    ),
    pytest.param(
        "POST",
        "/connectrpc.example.Haberdasher/MakeHat",
        {"Content-Type": "application/grpc-web+json", "grpc-timeout": "-5m"},
        b"",
        HTTPStatus.OK,
        {
            "content-type": "application/grpc-web+json",
            "grpc-status": "3",
            "grpc-message": "protocol%20error%3A%20invalid%20timeout%20%27-5m%27",
        },
        None,
        id="grpc-web json timeout header negative",
    ),
]


_compressions = (GzipCompression(), BrotliCompression())


@pytest.fixture(params=["asgi", "wsgi"])
def transport(request: pytest.FixtureRequest) -> ASGITransport | WSGITransport:
    if request.param == "asgi":

        class ValidHaberdasher(Haberdasher):
            async def make_hat(self, _request, _ctx):
                return Hat()

        return ASGITransport(
            HaberdasherASGIApplication(ValidHaberdasher(), compressions=_compressions)
        )

    class ValidHaberdasherSync(HaberdasherSync):
        def make_hat(self, _request, _ctx):
            return Hat()

    return WSGITransport(
        HaberdasherWSGIApplication(ValidHaberdasherSync(), compressions=_compressions)
    )


async def _execute(
    transport: ASGITransport | WSGITransport,
    method: str,
    path: str,
    headers: dict[str, str],
    body: bytes,
) -> FullResponse:
    url = f"http://localhost{path}"
    if isinstance(transport, WSGITransport):
        return await anyio.to_thread.run_sync(
            functools.partial(
                SyncClient(transport).execute,
                method=method,
                url=url,
                content=body,
                headers=headers,
            )
        )
    return await Client(transport).execute(
        method=method, url=url, content=body, headers=headers
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    (
        "method",
        "path",
        "headers",
        "body",
        "response_status",
        "response_headers",
        "response_body",
    ),
    _client_errors,
)
async def test_client_errors(
    transport,
    method,
    path,
    headers,
    body,
    response_status,
    response_headers,
    response_body,
) -> None:
    response = await _execute(transport, method, path, headers, body)

    assert response.status == response_status
    assert response.headers == response_headers
    if response_body is not None:
        assert response.content == response_body


@pytest.mark.parametrize(
    ("client_timeout_ms", "call_timeout_ms"), [(200, None), (None, 200)]
)
def test_sync_client_timeout(client_timeout_ms, call_timeout_ms) -> None:
    recorded_timeout_header = ""

    class ModifyTimeout(SyncTransport):
        def __init__(self, transport: SyncTransport) -> None:
            self._transport = transport

        def execute_sync(self, request: SyncRequest) -> SyncResponse:
            nonlocal recorded_timeout_header
            recorded_timeout_header = request.headers.get("connect-timeout-ms")
            # Make sure server doesn't timeout since we are verifying client timeout
            request.headers["connect-timeout-ms"] = "10000"
            return self._transport.execute_sync(request)

    timed_out = threading.Event()

    class SleepingHaberdasher(HaberdasherSync):
        def make_hat(self, _request, _ctx) -> NoReturn:
            timed_out.wait()
            msg = "Timedout already"
            raise AssertionError(msg)

    app = HaberdasherWSGIApplication(SleepingHaberdasher())
    http_client = SyncClient(ModifyTimeout(WSGITransport(app)))
    with (
        HaberdasherClientSync(
            "http://localhost", timeout_ms=client_timeout_ms, http_client=http_client
        ) as client,
        pytest.raises(ConnectError) as exc_info,
    ):
        client.make_hat(request=Size(inches=10), timeout_ms=call_timeout_ms)

    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    assert exc_info.value.message == "Request timed out"
    assert recorded_timeout_header == "200"
    timed_out.set()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("client_timeout_ms", "call_timeout_ms"), [(200, None), (None, 200)]
)
async def test_async_client_timeout(client_timeout_ms, call_timeout_ms) -> None:
    recorded_timeout_header = ""

    class ModifyTimeout(Transport):
        def __init__(self, transport: Transport) -> None:
            self._transport = transport

        async def execute(self, request: Request) -> Response:
            nonlocal recorded_timeout_header
            recorded_timeout_header = request.headers.get("connect-timeout-ms")
            # Make sure server doesn't timeout since we are verifying client timeout
            request.headers["connect-timeout-ms"] = "10000"
            return await self._transport.execute(request)

    class SleepingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx) -> NoReturn:
            await anyio.sleep(10)
            msg = "Should be timedout already"
            raise AssertionError(msg)

    app = HaberdasherASGIApplication(SleepingHaberdasher())
    http_client = Client(ModifyTimeout(ASGITransport(app)))

    async with HaberdasherClient(
        "http://localhost", timeout_ms=client_timeout_ms, http_client=http_client
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            await client.make_hat(request=Size(inches=10), timeout_ms=call_timeout_ms)

    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    assert exc_info.value.message == "Request timed out"
    assert recorded_timeout_header == "200"


@pytest.mark.parametrize("client_timeout_ms", [None, 5000])
@pytest.mark.parametrize("call_timeout_ms", [0, -1])
@pytest.mark.parametrize("stream", [False, True])
def test_sync_client_expired_timeout(
    client_timeout_ms, call_timeout_ms, stream
) -> None:
    called = False

    class RecordingHaberdasher(HaberdasherSync):
        def make_hat(self, _request, _ctx) -> Hat:
            nonlocal called
            called = True
            return Hat()

        def make_similar_hats(self, _request, _ctx) -> Iterator[Hat]:
            nonlocal called
            called = True
            yield Hat()

    app = HaberdasherWSGIApplication(RecordingHaberdasher())
    with (
        HaberdasherClientSync(
            "http://localhost",
            timeout_ms=client_timeout_ms,
            http_client=SyncClient(WSGITransport(app)),
        ) as client,
        pytest.raises(ConnectError) as exc_info,
    ):
        if stream:
            list(
                client.make_similar_hats(
                    request=Size(inches=10), timeout_ms=call_timeout_ms
                )
            )
        else:
            client.make_hat(request=Size(inches=10), timeout_ms=call_timeout_ms)

    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    assert exc_info.value.message == "Request timed out"
    assert not called


@pytest.mark.anyio
@pytest.mark.parametrize("client_timeout_ms", [None, 5000])
@pytest.mark.parametrize("call_timeout_ms", [0, -1])
@pytest.mark.parametrize("stream", [False, True])
async def test_async_client_expired_timeout(
    client_timeout_ms, call_timeout_ms, stream
) -> None:
    called = False

    class RecordingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx) -> Hat:
            nonlocal called
            called = True
            return Hat()

        async def make_similar_hats(self, _request, _ctx) -> AsyncIterator[Hat]:
            nonlocal called
            called = True
            yield Hat()

    app = HaberdasherASGIApplication(RecordingHaberdasher())
    async with HaberdasherClient(
        "http://localhost",
        timeout_ms=client_timeout_ms,
        http_client=Client(ASGITransport(app)),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            if stream:
                async for _ in client.make_similar_hats(
                    request=Size(inches=10), timeout_ms=call_timeout_ms
                ):
                    pass
            else:
                await client.make_hat(
                    request=Size(inches=10), timeout_ms=call_timeout_ms
                )

    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    assert exc_info.value.message == "Request timed out"
    assert not called


class _BlockingHaberdasher(Haberdasher):
    """Blocks until cancelled, for unary, server streams, and while reading
    client streams."""

    async def make_hat(self, _request, _ctx) -> NoReturn:
        await anyio.Event().wait()
        msg = "Should be cancelled already"
        raise AssertionError(msg)

    async def make_flexible_hat(self, request, _ctx) -> NoReturn:
        async for _ in request:
            pass
        msg = "Request stream should not end"
        raise AssertionError(msg)

    async def make_similar_hats(self, _request, _ctx) -> AsyncIterator[Hat]:
        await anyio.Event().wait()
        yield Hat()


class _ErrorRecordingInterceptor:
    def __init__(self) -> None:
        self.errors: list[Exception | None] = []

    async def on_start(self, ctx) -> None:  # noqa: ARG002
        return None

    async def on_end(self, _token, _ctx, error: Exception | None) -> None:
        # An on_end still gets to await after the deadline has passed.
        await anyio.lowlevel.checkpoint()
        self.errors.append(error)

    def on_start_sync(self, ctx) -> None:  # noqa: ARG002
        return None

    def on_end_sync(self, _token, _ctx, error: Exception | None) -> None:
        self.errors.append(error)


async def _blocking_sizes() -> AsyncIterator[Size]:
    yield Size(inches=10)
    await anyio.Event().wait()


async def _call_blocking(client: HaberdasherClient, method: str) -> None:
    async def call() -> None:
        match method:
            case "unary":
                await client.make_hat(request=Size(inches=10))
            case "client_stream":
                await client.make_flexible_hat(_blocking_sizes())
            case "server_stream":
                async for _ in client.make_similar_hats(request=Size(inches=10)):
                    pass

    # Fail instead of hanging if the server never responds.
    with anyio.fail_after(5):
        await call()


_protocols = [ProtocolType.CONNECT, ProtocolType.GRPC, ProtocolType.GRPC_WEB]
_blocking_methods = ["unary", "client_stream", "server_stream"]


class _ServerTimeoutTransport(Transport):
    """Gives each request a 50ms timeout, so that only the server enforces one."""

    def __init__(self, transport: Transport, protocol: ProtocolType) -> None:
        self._transport = transport
        self._protocol = protocol

    async def execute(self, request: Request) -> Response:
        if self._protocol == ProtocolType.CONNECT:
            request.headers["connect-timeout-ms"] = "50"
        else:
            request.headers["grpc-timeout"] = "50m"
        return await self._transport.execute(request)


class _QuickHaberdasher(Haberdasher):
    """Responds without awaiting, after blocking the loop for the given seconds."""

    def __init__(self, block: float = 0) -> None:
        self._block = block

    def _block_loop(self) -> None:
        if self._block:
            time.sleep(self._block)

    async def make_hat(self, request, _ctx) -> Hat:
        self._block_loop()
        return Hat(size=request.inches)

    async def make_flexible_hat(self, request, _ctx) -> Hat:
        async for _ in request:
            pass
        self._block_loop()
        return Hat()

    async def make_similar_hats(self, request, _ctx) -> AsyncIterator[Hat]:
        self._block_loop()
        yield Hat(size=request.inches)


class _SlowOnEnd:
    """An on_end that blocks until it is cancelled, recording both.

    Called after the deadline has passed, as can happen on a slow machine, it
    waits only briefly, as a hook that respects the deadline would, since the
    server may not cancel it.
    """

    def __init__(self) -> None:
        self.events: list[str] = []

    async def on_start(self, ctx) -> None:  # noqa: ARG002
        return None

    async def on_end(self, _token, ctx, error: Exception | None) -> None:
        code = error.code.value if isinstance(error, ConnectError) else error
        self.events.append(f"on_end {code}")
        late = ctx.timeout_ms is not None and ctx.timeout_ms <= 0
        try:
            await (anyio.sleep(0.1) if late else anyio.Event().wait())
        except anyio.get_cancelled_exc_class():
            self.events.append("on_end cancelled")
            raise


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
@pytest.mark.parametrize("method", _blocking_methods)
async def test_async_server_timeout(protocol: ProtocolType, method: str) -> None:
    interceptor = _ErrorRecordingInterceptor()
    app = HaberdasherASGIApplication(
        _BlockingHaberdasher(), interceptors=(interceptor,)
    )
    transport = ASGITransport(app)

    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(_ServerTimeoutTransport(transport, protocol)),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            await _call_blocking(client, method)

    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    assert exc_info.value.message == "Request timed out"
    assert len(interceptor.errors) == 1
    assert isinstance(interceptor.errors[0], ConnectError)
    assert interceptor.errors[0].code == Code.DEADLINE_EXCEEDED
    assert transport.app_exception is None


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
@pytest.mark.parametrize("method", _blocking_methods)
async def test_async_server_configured_timeout(
    protocol: ProtocolType, method: str
) -> None:
    interceptor = _ErrorRecordingInterceptor()
    app = HaberdasherASGIApplication(
        _BlockingHaberdasher(), interceptors=(interceptor,), timeout=0.05
    )
    transport = ASGITransport(app)

    async with HaberdasherClient(
        "http://localhost", protocol=protocol, http_client=Client(transport)
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            await _call_blocking(client, method)

    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    assert exc_info.value.message == "Request timed out"
    assert len(interceptor.errors) == 1
    assert isinstance(interceptor.errors[0], ConnectError)
    assert interceptor.errors[0].code == Code.DEADLINE_EXCEEDED
    assert transport.app_exception is None


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
@pytest.mark.parametrize("method", _blocking_methods)
# A slow handler, as on a loaded machine, lets the deadline pass before on_end.
@pytest.mark.parametrize("block", [0, 0.1], ids=["quick_handler", "slow_handler"])
async def test_async_server_timeout_in_on_end(
    protocol: ProtocolType, method: str, block: float
) -> None:
    """A slow on_end is bounded by the request's deadline like the handler is."""
    on_end = _SlowOnEnd()
    app = HaberdasherASGIApplication(_QuickHaberdasher(block), interceptors=(on_end,))
    transport = ASGITransport(app)

    async def call() -> None:
        match method:
            case "unary":
                await client.make_hat(request=Size(inches=10))
            case "client_stream":
                await client.make_flexible_hat(_sizes())
            case "server_stream":
                async for _ in client.make_similar_hats(request=Size(inches=10)):
                    pass

    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(_ServerTimeoutTransport(transport, protocol)),
    ) as client:
        with pytest.raises(ConnectError) as exc_info, anyio.fail_after(5):
            await call()

    assert exc_info.value.code == Code.DEADLINE_EXCEEDED
    assert exc_info.value.message == "Request timed out"
    assert on_end.events in (
        ["on_end None", "on_end cancelled"],
        ["on_end deadline_exceeded"],
    )
    assert transport.app_exception is None


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
async def test_async_server_timeout_in_on_end_keeps_handler_error(
    protocol: ProtocolType,
) -> None:
    """A timeout that cuts on_end short after the handler failed keeps that failure."""

    class FailingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx) -> NoReturn:
            raise ConnectError(Code.NOT_FOUND, "no such hat")

    on_end = _SlowOnEnd()
    transport = ASGITransport(
        HaberdasherASGIApplication(FailingHaberdasher(), interceptors=(on_end,))
    )
    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(_ServerTimeoutTransport(transport, protocol)),
    ) as client:
        with pytest.raises(ConnectError) as exc_info, anyio.fail_after(5):
            await client.make_hat(request=Size(inches=10))

    assert exc_info.value.code == Code.NOT_FOUND
    assert exc_info.value.message == "no such hat"
    assert on_end.events in (
        ["on_end not_found", "on_end cancelled"],
        ["on_end not_found"],
    )
    assert transport.app_exception is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "expected_sends",
    [
        pytest.param(["http.response.start"], id="start"),
        pytest.param(["http.response.start", "http.response.body"], id="body"),
    ],
)
async def test_async_server_timeout_writing_unary_response(
    expected_sends: list[str],
) -> None:
    """A unary response the client doesn't read is abandoned at the deadline.

    Nothing more can be sent, so the timeout is left to the server like any
    error escaping the application.
    """
    errors: list[Exception | None] = []

    class Recorder:
        async def on_start(self, ctx) -> None:  # noqa: ARG002
            return None

        async def on_end(self, _token, _ctx, error: Exception | None) -> None:
            errors.append(error)

    app = HaberdasherASGIApplication(_QuickHaberdasher(), interceptors=(Recorder(),))
    sent: list[str] = []

    async def receive() -> HTTPRequestEvent:
        return {
            "type": "http.request",
            "body": Size(inches=10).to_binary(),
            "more_body": False,
        }

    async def send(message) -> None:
        sent.append(message["type"])
        if sent == expected_sends:
            # The server may have accepted the event before send returns.
            await anyio.Event().wait()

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
        "headers": [
            (b"content-type", b"application/proto"),
            (b"connect-timeout-ms", b"50"),
        ],
        "client": None,
        "server": None,
        "extensions": None,
    }

    with anyio.move_on_after(2) as deadline, pytest.raises(ConnectError) as exc_info:
        await app(scope, receive, send)
    if deadline.cancelled_caught:
        pytest.fail("the response write was not abandoned at the deadline")
    assert exc_info.value.code == Code.DEADLINE_EXCEEDED

    assert sent == expected_sends
    assert errors == [None]


@pytest.mark.anyio
# trio cancels the write once the deadline has passed, even if it wouldn't block.
@pytest.mark.asyncio_only
async def test_async_unary_response_written_after_deadline() -> None:
    """A handler that finishes late without suspending still gets its reply out.

    The deadline is enforced where a write would wait, not by refusing to
    write, as in grpc-go.
    """

    class SlowSyncHaberdasher(Haberdasher):
        async def make_hat(self, request, _ctx) -> Hat:
            time.sleep(0.1)  # noqa: ASYNC251 # sync work that outlasts the deadline
            return Hat(size=request.inches)

    transport = ASGITransport(HaberdasherASGIApplication(SlowSyncHaberdasher()))
    async with HaberdasherClient(
        "http://localhost",
        http_client=Client(_ServerTimeoutTransport(transport, ProtocolType.CONNECT)),
    ) as client:
        assert await client.make_hat(request=Size(inches=10)) == Hat(size=10)
    assert transport.app_exception is None


async def _sizes() -> AsyncIterator[Size]:
    yield Size(inches=10)


# The client only converts asyncio cancellation to CANCELED. trio cancellation
# propagates as is.
@pytest.mark.anyio
@pytest.mark.asyncio_only
@pytest.mark.parametrize("protocol", _protocols)
@pytest.mark.parametrize("method", _blocking_methods)
async def test_async_server_cancelled(protocol: ProtocolType, method: str) -> None:
    interceptor = _ErrorRecordingInterceptor()
    app = HaberdasherASGIApplication(
        _BlockingHaberdasher(), interceptors=(interceptor,)
    )
    outer_exceptions: list[BaseException] = []

    async def cancelling_app(scope, receive, send) -> None:
        # Middleware that cancels the task running the application, like an
        # ASGI server does. Cancel the current task rather than using
        # wait_for, which may run the application in a separate task.
        task = asyncio.current_task()
        assert task is not None
        handle = asyncio.get_running_loop().call_later(0.05, task.cancel)
        try:
            await app(scope, receive, send)
        except BaseException as e:
            outer_exceptions.append(e)
            raise
        finally:
            handle.cancel()

    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(ASGITransport(cancelling_app)),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            await _call_blocking(client, method)

    assert exc_info.value.code == Code.CANCELED
    assert exc_info.value.message == "Request was cancelled"
    assert len(interceptor.errors) == 1
    assert isinstance(interceptor.errors[0], ConnectError)
    assert interceptor.errors[0].code == Code.CANCELED
    # The application propagates the cancellation instead of swallowing it.
    assert len(outer_exceptions) == 1
    assert isinstance(outer_exceptions[0], asyncio.CancelledError)


def _assert_on_end_error(error: Exception | None, app_exception: BaseException) -> None:
    """Assert that on_end received the handler's exception, or an UNKNOWN error
    caused by it if it is not an Exception."""
    if isinstance(app_exception, Exception):
        assert error is app_exception
    else:
        assert isinstance(error, ConnectError)
        assert error.code == Code.UNKNOWN
        assert error.message == "Request was interrupted"
        assert error.__cause__ is app_exception


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("exception", "message"),
    [
        pytest.param(TypeError, "Something went wrong", id="raises"),
        # The response fails to encode after the handler returns.
        pytest.param(None, None, id="returns_none"),
        pytest.param(SystemExit, "Request was interrupted", id="exits"),
    ],
)
async def test_async_unhandled_exception_reraised(
    exception: type[BaseException] | None, message: str | None
) -> None:
    class RaisingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx) -> Hat:
            if exception is None:
                return None  # ty: ignore[invalid-explicit-return]
            msg = "Something went wrong"
            raise exception(msg)

    interceptor = _ErrorRecordingInterceptor()
    app = HaberdasherASGIApplication(RaisingHaberdasher(), interceptors=(interceptor,))
    app_exceptions: list[BaseException] = []
    sent: list[str] = []

    async def recording_app(scope, receive, send) -> None:
        async def recording_send(message) -> None:
            sent.append(message["type"])
            await send(message)

        # Record instead of raising, since a SystemExit would escape ASGITransport.
        try:
            await app(scope, receive, recording_send)
        except BaseException as e:  # noqa: BLE001
            app_exceptions.append(e)

    async with HaberdasherClient(
        "http://localhost",
        timeout_ms=200,
        http_client=Client(ASGITransport(recording_app)),
    ) as client:
        with pytest.raises(ConnectError, match=message) as exc_info:
            await client.make_hat(request=Size(inches=10))

    assert exc_info.value.code == Code.UNKNOWN
    # The application writes the Connect error itself before re-raising.
    assert "http.response.start" in sent
    assert len(app_exceptions) == 1
    assert isinstance(app_exceptions[0], exception or Exception)
    if exception is None:
        # The run ended, successfully, before the response failed to encode.
        assert interceptor.errors == [None]
    else:
        assert len(interceptor.errors) == 1
        _assert_on_end_error(interceptor.errors[0], app_exceptions[0])


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
@pytest.mark.parametrize("method", ["unary", "server_stream"])
async def test_async_handler_timeout_error_reraised(
    protocol: ProtocolType, method: str
) -> None:
    class RaisingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx) -> NoReturn:
            msg = "database query timed out"
            raise TimeoutError(msg)

        async def make_similar_hats(self, _request, _ctx) -> AsyncIterator[Hat]:
            msg = "database query timed out"
            raise TimeoutError(msg)
            yield Hat()

    app = HaberdasherASGIApplication(RaisingHaberdasher())
    app_exceptions: list[BaseException] = []

    async def recording_app(scope, receive, send) -> None:
        # ASGITransport does not record a TimeoutError in app_exception.
        try:
            await app(scope, receive, send)
        except BaseException as e:
            app_exceptions.append(e)
            raise

    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        http_client=Client(ASGITransport(recording_app)),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            if method == "unary":
                await client.make_hat(request=Size(inches=10))
            else:
                async for _ in client.make_similar_hats(request=Size(inches=10)):
                    pass

    assert exc_info.value.code == Code.UNKNOWN
    assert len(app_exceptions) == 1
    assert isinstance(app_exceptions[0], TimeoutError)


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", _protocols)
@pytest.mark.parametrize(
    ("exception", "message"),
    [(TypeError, "Something went wrong"), (SystemExit, "Request was interrupted")],
)
async def test_async_unhandled_exception_reraised_stream(
    protocol: ProtocolType, exception: type[BaseException], message: str
) -> None:
    class RaisingHaberdasher(Haberdasher):
        def make_similar_hats(self, _request: Size, _ctx: RequestContext) -> NoReturn:
            msg = "Something went wrong"
            raise exception(msg)

    interceptor = _ErrorRecordingInterceptor()
    app = HaberdasherASGIApplication(RaisingHaberdasher(), interceptors=(interceptor,))
    app_exceptions: list[BaseException] = []

    async def recording_app(scope, receive, send) -> None:
        # Record instead of raising, since a SystemExit would escape ASGITransport.
        try:
            await app(scope, receive, send)
        except BaseException as e:  # noqa: BLE001
            app_exceptions.append(e)

    async with HaberdasherClient(
        "http://localhost",
        protocol=protocol,
        timeout_ms=200,
        http_client=Client(ASGITransport(recording_app)),
    ) as client:
        with pytest.raises(ConnectError) as exc_info:
            async for _ in client.make_similar_hats(request=Size(inches=10)):
                pass

    assert exc_info.value.code == Code.UNKNOWN
    assert exc_info.value.message == message
    assert len(app_exceptions) == 1
    assert isinstance(app_exceptions[0], exception)
    assert str(app_exceptions[0]) == "Something went wrong"
    assert len(interceptor.errors) == 1
    _assert_on_end_error(interceptor.errors[0], app_exceptions[0])


@pytest.mark.anyio
async def test_async_connect_exception_not_reraised() -> None:
    class RaisingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx) -> NoReturn:
            raise ConnectError(Code.INTERNAL, "We're broken")

    app = HaberdasherASGIApplication(RaisingHaberdasher())
    transport = ASGITransport(app)
    http_client = Client(transport)

    async with HaberdasherClient(
        "http://localhost", timeout_ms=200, http_client=http_client
    ) as client:
        with pytest.raises(ConnectError, match="We're broken"):
            await client.make_hat(request=Size(inches=10))

    assert transport.app_exception is None


@pytest.mark.anyio
async def test_async_connect_exception_not_reraised_stream() -> None:
    class RaisingHaberdasher(Haberdasher):
        def make_similar_hats(self, _request: Size, _ctx: RequestContext) -> NoReturn:
            raise ConnectError(Code.INTERNAL, "We're broken")

    app = HaberdasherASGIApplication(RaisingHaberdasher())
    transport = ASGITransport(app)
    http_client = Client(transport)

    async with HaberdasherClient(
        "http://localhost", timeout_ms=200, http_client=http_client
    ) as client:
        with pytest.raises(ConnectError, match="We're broken"):
            async for _ in client.make_similar_hats(request=Size(inches=10)):
                pass

    assert transport.app_exception is None


@pytest.mark.anyio
async def test_async_http_exception_not_reraised() -> None:
    class RaisingHaberdasher(Haberdasher):
        async def make_hat(self, _request, _ctx) -> NoReturn:
            raise HTTPError(status=HTTPStatus.INTERNAL_SERVER_ERROR, headers=[])

    app = HaberdasherASGIApplication(RaisingHaberdasher())
    transport = ASGITransport(app)
    http_client = Client(transport)

    async with HaberdasherClient(
        "http://localhost", timeout_ms=200, http_client=http_client
    ) as client:
        with pytest.raises(ConnectError, match="Internal Server Error"):
            await client.make_hat(request=Size(inches=10))

    assert transport.app_exception is None


def test_sync_unhandled_exception_logged() -> None:
    class RaisingHaberdasher(HaberdasherSync):
        def make_hat(self, _request, _ctx) -> NoReturn:
            msg = "Something went wrong"
            raise TypeError(msg)

    app = HaberdasherWSGIApplication(RaisingHaberdasher())
    transport = WSGITransport(app)
    http_client = SyncClient(transport)

    with (
        HaberdasherClientSync(
            "http://localhost", timeout_ms=200, http_client=http_client
        ) as client,
        pytest.raises(ConnectError, match="Something went wrong"),
    ):
        client.make_hat(request=Size(inches=10))

    logged_error = transport.error_stream.getvalue()
    assert "Exception in WSGI application" in logged_error
    assert "TypeError: Something went wrong" in logged_error
    assert "Traceback" in logged_error


@pytest.mark.parametrize("method", ["unary", "server_stream", "server_stream_mid"])
def test_sync_base_exception_reraised(method: str) -> None:
    class RaisingHaberdasher(HaberdasherSync):
        def make_hat(self, _request, _ctx) -> NoReturn:
            msg = "Something went wrong"
            raise SystemExit(msg)

        def make_similar_hats(self, _request, _ctx) -> Iterator[Hat]:
            if method == "server_stream_mid":
                yield Hat()
            msg = "Something went wrong"
            raise SystemExit(msg)

    interceptor = _ErrorRecordingInterceptor()
    app = HaberdasherWSGIApplication(RaisingHaberdasher(), interceptors=(interceptor,))
    app_exceptions: list[BaseException] = []

    def recording_app(environ, start_response) -> Iterator[bytes]:
        # Record instead of raising, since a SystemExit would escape WSGITransport.
        try:
            yield from app(environ, start_response)
        except BaseException as e:  # noqa: BLE001
            app_exceptions.append(e)

    with (
        HaberdasherClientSync(
            "http://localhost",
            timeout_ms=200,
            http_client=SyncClient(WSGITransport(recording_app)),
        ) as client,
        pytest.raises(ConnectError),
    ):
        if method == "unary":
            client.make_hat(request=Size(inches=10))
        else:
            for _ in client.make_similar_hats(request=Size(inches=10)):
                pass

    assert len(app_exceptions) == 1
    assert isinstance(app_exceptions[0], SystemExit)
    assert str(app_exceptions[0]) == "Something went wrong"
    assert len(interceptor.errors) == 1
    _assert_on_end_error(interceptor.errors[0], app_exceptions[0])


def test_sync_unhandled_exception_logged_stream() -> None:
    class RaisingHaberdasher(HaberdasherSync):
        def make_similar_hats(self, _request, _ctx) -> NoReturn:
            msg = "Something went wrong"
            raise TypeError(msg)

    app = HaberdasherWSGIApplication(RaisingHaberdasher())
    transport = WSGITransport(app)
    http_client = SyncClient(transport)

    with (
        HaberdasherClientSync(
            "http://localhost", timeout_ms=200, http_client=http_client
        ) as client,
        pytest.raises(ConnectError, match="Something went wrong"),
    ):
        next(client.make_similar_hats(request=Size(inches=10)))

    logged_error = transport.error_stream.getvalue()
    assert "Exception in WSGI application" in logged_error
    assert "TypeError: Something went wrong" in logged_error
    assert "Traceback" in logged_error


def test_unicode_error_body() -> None:
    message = "重量 is out of range"

    class ErrorHaberdasherSync(HaberdasherSync):
        def make_hat(self, _request, _ctx) -> NoReturn:
            raise ConnectError(Code.INVALID_ARGUMENT, message)

    transport = WSGITransport(HaberdasherWSGIApplication(ErrorHaberdasherSync()))
    client = SyncClient(transport=transport)

    res = client.post(
        "http://localhost/connectrpc.example.Haberdasher/MakeHat",
        content=b"{}",
        headers={"content-type": "application/json"},
    )

    assert res.status == 400
    assert message.encode() in res.content


def test_unicode_error_body_utf8_stream() -> None:
    message = "重量 is out of range"

    class ErrorHaberdasherSync(HaberdasherSync):
        def make_similar_hats(self, _request, _ctx) -> NoReturn:
            raise ConnectError(Code.INVALID_ARGUMENT, message)

    transport = WSGITransport(HaberdasherWSGIApplication(ErrorHaberdasherSync()))
    client = SyncClient(transport=transport)

    res = client.post(
        "http://localhost/connectrpc.example.Haberdasher/MakeSimilarHats",
        content=b"\x00" + (2).to_bytes(4, "big") + b"{}",
        headers={"content-type": "application/connect+json"},
    )

    assert res.status == 200
    assert message.encode() in res.content


def _envelope(flags: int, payload: bytes) -> bytes:
    return bytes([flags]) + len(payload).to_bytes(4, "big") + payload


_malformed_requests = [
    pytest.param(
        "POST",
        "MakeSimilarHats",
        {"content-type": "application/connect+proto"},
        _envelope(2, Size(inches=10).to_binary()),
        id="response-only flag in request",
    ),
    pytest.param(
        "POST",
        "MakeSimilarHats",
        {"content-type": "application/connect+proto"},
        _envelope(4, Size(inches=10).to_binary()),
        id="reserved envelope flag",
    ),
    pytest.param(
        "POST",
        "MakeHat",
        {"content-type": "application/proto"},
        b"\xff\xff\xff",
        id="unary message",
    ),
    pytest.param(
        "POST",
        "MakeHat",
        {"content-type": "application/proto", "content-encoding": "gzip"},
        b"not gzip",
        id="unary compression",
    ),
    pytest.param(
        "GET",
        "MakeHat?connect=v1&encoding=json&compression=gzip&message=%7B%7D",
        {},
        b"",
        id="unary get compression",
    ),
    pytest.param(
        "POST",
        "MakeSimilarHats",
        {"content-type": "application/connect+proto"},
        _envelope(0, b"\xff\xff\xff"),
        id="stream message",
    ),
    pytest.param(
        "POST",
        "MakeSimilarHats",
        {
            "content-type": "application/connect+proto",
            "connect-content-encoding": "gzip",
        },
        _envelope(1, b"not gzip"),
        id="stream compression",
    ),
]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("http_method", "method", "headers", "body"), _malformed_requests
)
async def test_malformed_request(transport, http_method, method, headers, body) -> None:
    res = await _execute(
        transport,
        http_method,
        f"/connectrpc.example.Haberdasher/{method}",
        headers,
        body,
    )

    if res.status == 200:
        # A stream that fails before any response message has only the end message.
        error = json.loads(res.content[5:])["error"]
    else:
        error = json.loads(res.content)
    assert error["code"] == "invalid_argument"
    assert transport.app_exception is None
