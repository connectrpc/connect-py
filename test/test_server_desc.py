from __future__ import annotations

import math
from typing import TYPE_CHECKING

import pytest

from .connectrpc.example.haberdasher_connect import (
    Haberdasher,
    HaberdasherASGIApplication,
    HaberdasherSync,
    HaberdasherWSGIApplication,
)
from .connectrpc.example.haberdasher_pb import Hat, Size

if TYPE_CHECKING:
    from connectrpc.request import RequestContext


class SimpleHaberdasher(Haberdasher):
    async def make_hat(self, request: Size, _ctx: RequestContext[Size, Hat], /) -> Hat:
        return Hat(size=request.inches, color="blue")


class SimpleHaberdasherSync(HaberdasherSync):
    def make_hat(self, request: Size, _ctx: RequestContext[Size, Hat], /) -> Hat:
        return Hat(size=request.inches, color="blue")


@pytest.mark.parametrize("timeout", [0, -1.0, math.nan, math.inf])
def test_rejects_invalid_timeout(timeout: float) -> None:
    with pytest.raises(ValueError, match="timeout must be a positive, finite number"):
        HaberdasherASGIApplication(SimpleHaberdasher(), timeout=timeout)
    with pytest.raises(ValueError, match="timeout must be a positive, finite number"):
        HaberdasherWSGIApplication(SimpleHaberdasherSync(), timeout=timeout)
