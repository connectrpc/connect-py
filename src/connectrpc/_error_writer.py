from __future__ import annotations

from http import HTTPStatus
from typing import TYPE_CHECKING

from ._codec import proto_binary_codec
from ._protocol import ConnectWireError, ExtendedHTTPStatus
from ._protocol_connect import (
    CONNECT_STREAMING_CONTENT_TYPE_PREFIX,
    CONNECT_UNARY_CONTENT_TYPE_JSON,
    ConnectEnvelopeWriter,
)
from ._protocol_grpc import GRPCServerProtocol
from ._protocol_server import negotiate_server_protocol
from ._server_sync import _drain_request_body, _RequestBody
from .request import Headers

if TYPE_CHECKING:
    from collections.abc import Iterable
    from wsgiref.types import StartResponse, WSGIEnvironment

    from asgiref.typing import ASGIReceiveCallable, ASGISendCallable, HTTPScope

    from .errors import ConnectError

_OK = ExtendedHTTPStatus.from_http_status(HTTPStatus.OK)


class ASGIErrorWriter:
    """Writes errors from ASGI middleware in the format of the request's protocol.

    Examples:
        ```python
        error_writer = ASGIErrorWriter()


        async def middleware(scope, receive, send):
            if scope["type"] == "http" and not allow_request(scope):
                error = ConnectError(Code.RESOURCE_EXHAUSTED, "rate limit exceeded")
                await error_writer.write(error, scope, receive, send)
                return
            await app(scope, receive, send)
        ```

    """

    async def write(
        self,
        error: ConnectError,
        scope: HTTPScope,
        receive: ASGIReceiveCallable,  # noqa: ARG002
        send: ASGISendCallable,
    ) -> None:
        """Respond with the error, in place of the ASGI application.

        The middleware should not use `send` after calling this function as the
        response is already complete.

        A request of an unknown protocol gets the error as Connect JSON.
        """
        status, headers, body = _error_response(
            error, scope["method"], _asgi_header(scope, "content-type")
        )
        await send(
            {
                "type": "http.response.start",
                "status": status.code,
                "headers": [(k.encode(), v.encode()) for k, v in headers],
                "trailers": False,
            }
        )
        await send({"type": "http.response.body", "body": body, "more_body": False})


class WSGIErrorWriter:
    """Writes errors from WSGI middleware in the format of the request's protocol.

    Examples:
        ```python
        error_writer = WSGIErrorWriter()


        def middleware(environ, start_response):
            if not allow_request(environ):
                error = ConnectError(Code.RESOURCE_EXHAUSTED, "rate limit exceeded")
                return error_writer.write(error, environ, start_response)
            return app(environ, start_response)
        ```

    """

    def write(
        self,
        error: ConnectError,
        environ: WSGIEnvironment,
        start_response: StartResponse,
    ) -> Iterable[bytes]:
        """Respond with the error, in place of the WSGI application.

        A request of an unknown protocol gets the error as Connect JSON.
        """
        status, headers, body = _error_response(
            error, environ["REQUEST_METHOD"], environ.get("CONTENT_TYPE")
        )
        _drain_request_body(environ, _RequestBody.from_environ(environ))
        start_response(f"{status.code} {status.reason}", headers)
        return [body]


def _asgi_header(scope: HTTPScope, name: str) -> str | None:
    # Decode with latin-1 since we know the values for the headers we care about
    # here are always ASCII so it allows matching without handling exceptions.
    for key, value in scope.get("headers", ()):
        if key.decode("latin-1").lower() == name:
            return value.decode("latin-1")
    return None


def _media_type(content_type: str | None) -> str:
    if not content_type:
        return ""
    return content_type.partition(";")[0].strip().lower()


def _error_response(
    error: ConnectError, http_method: str, content_type: str | None
) -> tuple[ExtendedHTTPStatus, list[tuple[str, str]], bytes]:
    # Only a POST has a content type that selects the format.
    media_type = _media_type(content_type) if http_method == "POST" else ""
    protocol = negotiate_server_protocol(media_type)
    if isinstance(protocol, GRPCServerProtocol):
        grpc_headers = protocol.trailers_only_headers(media_type, None, error)
        return _OK, list(grpc_headers.allitems()), b""
    wire_error = ConnectWireError.from_exception(error)
    if media_type.startswith(CONNECT_STREAMING_CONTENT_TYPE_PREFIX):
        writer = ConnectEnvelopeWriter(proto_binary_codec(), None)
        return _OK, [("content-type", media_type)], writer.end(Headers(), wire_error)
    return (
        wire_error.to_http_status(),
        [("content-type", CONNECT_UNARY_CONTENT_TYPE_JSON)],
        wire_error.to_json_bytes(),
    )
