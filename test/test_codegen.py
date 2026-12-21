from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from connectrpc._codegen import method_local_name
from connectrpc.client import ConnectClientSync

from .connectrpc.example import collision_pb
from .connectrpc.example.collision_connect import CollisionClientSync
from .connectrpc.example.haberdasher_connect import Haberdasher
from .google_compat.connectrpc.example import collision_pb2
from .google_compat.connectrpc.example.collision_connect import (
    CollisionClientSync as GoogleCollisionClientSync,
)

if TYPE_CHECKING:
    from types import ModuleType

    from protobuf import DescMethod

    from connectrpc.method import MethodInfo


def _method(name: str) -> DescMethod:
    return cast("DescMethod", SimpleNamespace(name=name))


@pytest.mark.parametrize(
    ("proto_name", "expected"),
    [
        ("MakeHat", "make_hat"),
        ("ListParts", "list_parts"),
        ("HTTPGet", "http_get"),
        ("GetHTTPResponse", "get_http_response"),
        ("V1Lookup", "v1_lookup"),
        ("Snake_Case", "snake_case"),
        ("lower", "lower"),
        # Python keywords are escaped with a trailing underscore.
        ("Import", "import_"),
        ("Class", "class_"),
        # Names reserved by generated service and client classes are escaped too.
        ("Desc", "desc_"),
        ("ExecuteUnary", "execute_unary_"),
        ("ExecuteBidiStream", "execute_bidi_stream_"),
    ],
)
def test_method_local_name(proto_name: str, expected: str) -> None:
    assert method_local_name(_method(proto_name)) == expected


def test_method_local_name_matches_generated_code() -> None:
    for method in Haberdasher.desc().methods:
        name = method_local_name(method)
        assert callable(getattr(Haberdasher, name)), name


@pytest.mark.parametrize(
    ("client_type", "messages", "method", "input_name", "output_name"),
    [
        (
            CollisionClientSync,
            collision_pb,
            "check",
            "CollisionSync",
            "CollisionClient",
        ),
        (
            GoogleCollisionClientSync,
            collision_pb2,
            "check",
            "CollisionSync",
            "CollisionClient",
        ),
        (
            GoogleCollisionClientSync,
            collision_pb2,
            "deprecated",
            "_deprecated",
            "_deprecated",
        ),
        (
            GoogleCollisionClientSync,
            collision_pb2,
            "codecs",
            "_DEFAULT_CODECS",
            "_PROTO_BINARY_CODEC",
        ),
        (
            GoogleCollisionClientSync,
            collision_pb2,
            "compression",
            "_GZIP_COMPRESSION",
            "_GZIP_COMPRESSION",
        ),
    ],
)
def test_message_named_like_generated_name(
    monkeypatch: pytest.MonkeyPatch,
    client_type: type[ConnectClientSync],
    messages: ModuleType,
    method: str,
    input_name: str,
    output_name: str,
) -> None:
    monkeypatch.setattr(
        ConnectClientSync, "execute_unary", lambda _self, **kwargs: kwargs["method"]
    )
    client = client_type.__new__(client_type)
    input_type = vars(messages)[input_name]
    # The patched execute_unary returns the method it was given.
    info = cast("MethodInfo[Any, Any]", getattr(client, method)(input_type()))
    assert info.input is input_type
    assert info.output is vars(messages)[output_name]
