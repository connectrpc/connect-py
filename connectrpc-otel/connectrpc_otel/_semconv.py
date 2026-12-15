# Vendored in OpenTelemetry semantic conventions for connectrpc-otel to avoid
# unstable imports. We don't copy docstrings since for us they are implementation
# details and should be obvious enough.

# https://github.com/open-telemetry/opentelemetry-python/blob/main/opentelemetry-semantic-conventions/src/opentelemetry/semconv/_incubating/attributes/rpc_attributes.py
from __future__ import annotations

from enum import Enum
from typing import Final

CLIENT_ADDRESS: Final = "client.address"
CLIENT_PORT: Final = "client.port"
ERROR_TYPE: Final = "error.type"
RPC_CLIENT_CALL_DURATION: Final = "rpc.client.call.duration"
RPC_SERVER_CALL_DURATION: Final = "rpc.server.call.duration"
RPC_METHOD: Final = "rpc.method"
RPC_REQUEST_HEADER: Final = "rpc.request.header"
RPC_RESPONSE_HEADER: Final = "rpc.response.header"
RPC_RESPONSE_TRAILER: Final = "rpc.response.trailer"
RPC_STATUS_CODE: Final = "rpc.status_code"
RPC_SYSTEM_NAME: Final = "rpc.system.name"
SERVER_ADDRESS: Final = "server.address"
SERVER_PORT: Final = "server.port"

# Recommended boundaries for rpc.server.call.duration and rpc.client.call.duration, from
# https://github.com/open-telemetry/semantic-conventions/blob/v1.46.0/docs/rpc/rpc-metrics.md
RPC_CALL_DURATION_BUCKETS: Final = (
    0.0001,
    0.00025,
    0.0005,
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1,
    2.5,
    5,
    10,
    30,
    60,
)


class RpcSystemNameValues(Enum):
    CONNECTRPC = "connectrpc"
