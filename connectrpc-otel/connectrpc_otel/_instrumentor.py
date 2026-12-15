from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING, ParamSpec, TypedDict, TypeVar, Unpack

from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.instrumentation.utils import unwrap
from wrapt import register_post_import_hook, wrap_function_wrapper

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable
    from types import ModuleType

    from connectrpc.interceptor import Interceptor, InterceptorSync
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import TracerProvider

_instruments = ("connectrpc>=0.13.0",)

P = ParamSpec("P")
R = TypeVar("R")


class _InstrumentKwargs(TypedDict, total=False):
    tracer_provider: TracerProvider | None
    meter_provider: MeterProvider | None
    rpc_capture_request_headers: Iterable[str]
    rpc_capture_response_headers: Iterable[str]
    rpc_capture_response_trailers: Iterable[str]


class ConnectInstrumentor(BaseInstrumentor):
    """Instrumentor that adds OpenTelemetry to all Connect clients and servers.

    Once instrumented, every client and ASGI or WSGI application created
    afterwards gets an [OpenTelemetryInterceptor][connectrpc_otel.OpenTelemetryInterceptor]
    as its first interceptor, unless one was passed explicitly. It is registered
    as an `opentelemetry_instrumentor` entry point, so `opentelemetry-instrument`
    enables it automatically.

    `instrument()` accepts optional `tracer_provider`, `meter_provider`,
    `rpc_capture_request_headers`, `rpc_capture_response_headers`, and
    `rpc_capture_response_trailers` keyword arguments, which are passed to each
    interceptor.
    """

    # wrapt can't unregister post-import hooks, so the hooks are registered once and
    # record the module, patching it only while instrumented.
    _enabled = False
    _hooks_registered = False
    _client_module: ModuleType | None = None
    _server_module: ModuleType | None = None

    def instrumentation_dependencies(self) -> Collection[str]:
        return _instruments

    def _instrument(self, **kwargs: Unpack[_InstrumentKwargs]) -> None:
        self._meter_provider = kwargs.get("meter_provider")
        self._tracer_provider = kwargs.get("tracer_provider")
        self._capture_request_headers = kwargs.get("rpc_capture_request_headers", ())
        self._capture_response_headers = kwargs.get("rpc_capture_response_headers", ())
        self._capture_response_trailers = kwargs.get(
            "rpc_capture_response_trailers", ()
        )

        self._enabled = True
        if not self._hooks_registered:
            self._hooks_registered = True
            register_post_import_hook(self._on_client_import, "connectrpc.client")
            register_post_import_hook(self._on_server_import, "connectrpc.server")
            return

        if self._client_module is not None:
            self._patch_client(self._client_module)
        if self._server_module is not None:
            self._patch_server(self._server_module)

    def _uninstrument(self, **_kwargs: object) -> None:
        self._enabled = False
        if self._client_module is not None:
            unwrap(self._client_module.ConnectClient, "__init__")
            unwrap(self._client_module.ConnectClientSync, "__init__")
        if self._server_module is not None:
            unwrap(self._server_module.ConnectASGIApplication, "__init__")
            unwrap(self._server_module.ConnectWSGIApplication, "__init__")

    def _on_client_import(self, module: ModuleType) -> None:
        self._client_module = module
        if self._enabled:
            self._patch_client(module)

    def _on_server_import(self, module: ModuleType) -> None:
        self._server_module = module
        if self._enabled:
            self._patch_server(module)

    def _patch_client(self, module: ModuleType) -> None:
        wrapper = partial(self._init_wrapper, client=True)
        wrap_function_wrapper(module.ConnectClient, "__init__", wrapper)
        wrap_function_wrapper(module.ConnectClientSync, "__init__", wrapper)

    def _patch_server(self, module: ModuleType) -> None:
        wrapper = partial(self._init_wrapper, client=False)
        wrap_function_wrapper(module.ConnectASGIApplication, "__init__", wrapper)
        wrap_function_wrapper(module.ConnectWSGIApplication, "__init__", wrapper)

    def _init_wrapper(
        self,
        wrapped: Callable[P, R],
        _instance: object,
        args: tuple,
        kwargs: dict,
        *,
        client: bool,
    ) -> R:
        # Instrumentation doesn't eager import the library it instruments
        from connectrpc_otel import OpenTelemetryInterceptor  # noqa: PLC0415

        interceptors: list[Interceptor | InterceptorSync] | None = kwargs.get(
            "interceptors"
        )
        interceptors = [] if interceptors is None else [*interceptors]
        if any(isinstance(i, OpenTelemetryInterceptor) for i in interceptors):
            return wrapped(*args, **kwargs)

        kwargs["interceptors"] = interceptors
        # OpenTelemetry interceptor should be first so i.e. logging interceptors
        # have trace IDs.
        interceptors.insert(
            0,
            OpenTelemetryInterceptor(
                tracer_provider=self._tracer_provider,
                meter_provider=self._meter_provider,
                client=client,
                capture_request_headers=self._capture_request_headers,
                capture_response_headers=self._capture_response_headers,
                capture_response_trailers=self._capture_response_trailers,
            ),
        )

        return wrapped(*args, **kwargs)
