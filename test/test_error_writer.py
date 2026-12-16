from __future__ import annotations

import struct
from io import BytesIO
from typing import Any, cast

import pytest

from connectrpc.code import Code
from connectrpc.errors import ConnectError
from connectrpc.server import ASGIErrorWriter, WSGIErrorWriter

_ERROR = ConnectError(Code.RESOURCE_EXHAUSTED, "slow down")
_ERROR_JSON = b'{"code": "resource_exhausted", "message": "slow down"}'

# Status, headers and body of a response.
_Response = tuple[int, dict[str, str], bytes]

_UNARY: _Response = (429, {"content-type": "application/json"}, _ERROR_JSON)


def _connect_stream(content_type: str) -> _Response:
    message = b'{"error": ' + _ERROR_JSON + b"}"
    body = struct.pack(">BI", 0b10, len(message)) + message
    return 200, {"content-type": content_type}, body


def _grpc(content_type: str) -> _Response:
    headers = {
        "content-type": content_type,
        "grpc-status": "8",
        "grpc-message": "slow%20down",
    }
    return 200, headers, b""


# The raw response is checked because some clients also accept the JSON error in
# place of the other formats.
_requests = pytest.mark.parametrize(
    ("method", "content_type", "version", "supported", "response"),
    [
        ("POST", "application/proto", "1", True, _UNARY),
        ("POST", "application/json", None, True, _UNARY),
        ("GET", None, None, True, _UNARY),
        *(
            ("POST", content_type, None, True, _connect_stream(content_type))
            for content_type in (
                "application/connect+proto",
                "Application/Connect+JSON",
            )
        ),
        *(
            ("POST", content_type, None, True, _grpc(content_type))
            for content_type in (
                "application/grpc",
                "application/grpc+json",
                "application/grpc-web",
            )
        ),
        ("POST", "text/plain", None, False, _UNARY),
        ("POST", None, None, False, _UNARY),
        # The applications reject headers that are not UTF-8, the writers must not.
        ("POST", "text/\xff", None, False, _UNARY),
        ("PUT", "application/grpc", None, False, _UNARY),
        ("POST", "application/proto", "2", False, _UNARY),
        (
            "POST",
            "application/connect+proto",
            "2",
            False,
            _connect_stream("application/connect+proto"),
        ),
    ],
)


@pytest.mark.anyio
@_requests
async def test_asgi(
    method: str,
    content_type: str | None,
    version: str | None,
    supported: bool,
    response: _Response,
) -> None:
    headers = []
    if content_type is not None:
        headers.append((b"content-type", content_type.encode("latin-1")))
    if version is not None:
        headers.append((b"connect-protocol-version", version.encode()))
    scope = cast("Any", {"type": "http", "method": method, "headers": headers})
    sent: list[Any] = []

    async def receive() -> Any:
        pytest.fail("the request body must not be read")

    async def send(message: Any) -> None:
        sent.append(message)

    writer = ASGIErrorWriter()
    assert writer.is_supported(scope) is supported
    await writer.write(_ERROR, scope, receive, send)

    start, body = sent
    response_headers = {k.decode(): v.decode() for k, v in start["headers"]}
    assert (start["status"], response_headers, body["body"]) == response


@_requests
def test_wsgi(
    method: str,
    content_type: str | None,
    version: str | None,
    supported: bool,
    response: _Response,
) -> None:
    environ: dict[str, Any] = {"REQUEST_METHOD": method, "wsgi.input": BytesIO()}
    if content_type is not None:
        environ["CONTENT_TYPE"] = content_type
    if version is not None:
        environ["HTTP_CONNECT_PROTOCOL_VERSION"] = version
    started: list[tuple[str, list[tuple[str, str]]]] = []

    writer = WSGIErrorWriter()
    assert writer.is_supported(environ) is supported
    body = b"".join(
        writer.write(
            _ERROR, environ, cast("Any", lambda *response: started.append(response))
        )
    )

    [(status, headers)] = started
    assert (int(status.split()[0]), dict(headers), body) == response


@pytest.mark.parametrize(("protocol", "read"), [("HTTP/1.1", 4), ("HTTP/2", 0)])
def test_wsgi_drains_request_body(protocol: str, read: int) -> None:
    request_input = BytesIO(b"bodynext request")
    environ: dict[str, Any] = {
        "REQUEST_METHOD": "POST",
        "SERVER_PROTOCOL": protocol,
        "CONTENT_TYPE": "application/proto",
        "CONTENT_LENGTH": "4",
        "wsgi.input": request_input,
    }
    WSGIErrorWriter().write(_ERROR, environ, cast("Any", lambda *_: None))
    assert request_input.tell() == read
