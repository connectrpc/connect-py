"""The Connect protocol types."""

from __future__ import annotations

from enum import Enum
from typing import Literal


class ProtocolType(Enum):
    """A protocol supported by Connect."""

    CONNECT = 1
    """The Connect protocol."""

    GRPC = 2
    """The gRPC protocol."""

    GRPC_WEB = 3
    """The gRPC-Web protocol."""

    WEBSOCKET = 4
    """The WebSocket streaming mode of the Connect protocol.

    It carries client streaming and bidirectional streaming RPCs over a
    WebSocket. Unary and server streaming RPCs are not served over it.
    """


HTTPProtocolType = Literal[
    ProtocolType.CONNECT, ProtocolType.GRPC, ProtocolType.GRPC_WEB
]
"""The protocols carried by HTTP requests and responses.

These are the protocols that clients and WSGI applications support.
"""
