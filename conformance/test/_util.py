from __future__ import annotations

import asyncio
import functools
import hashlib
import io
import os
import platform
import sys
import tarfile
import urllib.request
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from coverage import Coverage

VERSION_CONFORMANCE = "v1.0.7"

_RELEASE_URL = (
    f"https://github.com/connectrpc/conformance/releases/download/{VERSION_CONFORMANCE}"
)
_CACHE_DIR = Path(__file__).parent.parent / ".cache" / "connectconformance"


def _fetch(name: str) -> bytes:
    with urllib.request.urlopen(f"{_RELEASE_URL}/{name}") as resp:  # noqa: S310 - fixed https URL
        return resp.read()


@functools.cache
def conformance_runner() -> str:
    """Return the path to the conformance runner, downloading its release on first use."""
    system = platform.system()
    exe = "connectconformance.exe" if system == "Windows" else "connectconformance"
    path = _CACHE_DIR / VERSION_CONFORMANCE / exe
    if path.exists():
        return str(path)

    arch = {"amd64": "x86_64", "x86_64": "x86_64"}.get(
        platform.machine().lower(), "aarch64" if system == "Linux" else "arm64"
    )
    ext = "zip" if system == "Windows" else "tar.gz"
    asset = f"connectconformance-{VERSION_CONFORMANCE}-{system}-{arch}.{ext}"
    archive = _fetch(asset)
    checksums = (
        f"connectconformance_{VERSION_CONFORMANCE.removeprefix('v')}_checksums.txt"
    )
    expected = {
        name: digest
        for digest, name in (
            line.split() for line in _fetch(checksums).decode().splitlines()
        )
    }[asset]
    actual = hashlib.sha256(archive).hexdigest()
    if actual != expected:
        msg = f"{asset} has sha256 {actual}, want {expected}"
        raise RuntimeError(msg)

    if ext == "zip":
        with zipfile.ZipFile(io.BytesIO(archive)) as zf:
            data = zf.read(exe)
    else:
        with tarfile.open(fileobj=io.BytesIO(archive)) as tf:
            data = tf.extractfile(exe).read()  # ty: ignore[missing-union-attribute] - exe is a regular file
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(data)
    tmp.chmod(0o755)
    tmp.replace(path)
    return str(path)


async def create_standard_streams():
    loop = asyncio.get_event_loop()
    stdin = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(stdin)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin)
    w_transport, w_protocol = await loop.connect_write_pipe(
        asyncio.streams.FlowControlMixin, sys.stdout
    )
    stdout = asyncio.StreamWriter(w_transport, w_protocol, stdin, loop)
    return stdin, stdout


def maybe_patch_args_with_debug(args: list[str]) -> list[str]:
    # Do a best effort to invoke the child with debugging.
    # This invokes internal methods from bundles provided by the IDE
    # and may not always work.
    try:
        from pydevd import _pydev_bundle  # ty: ignore[import-not-found] - provided by IDE  # noqa: PLC0415

        return _pydev_bundle.pydev_monkey.patch_args(args)
    except Exception:
        return args


def coverage_env(cov: Coverage | None) -> dict[str, str] | None:
    if cov is None:
        return None
    env: dict[str, str] = {**os.environ}
    # cov.config.source only contains . but we need .. too.
    # It should be fine to just hard-code this.
    env["COV_CORE_SOURCE"] = os.pathsep.join((".", ".."))
    if cov.config.config_file:
        env["COV_CORE_CONFIG"] = cov.config.config_file
    if cov.config.data_file:
        env["COV_CORE_DATAFILE"] = cov.config.data_file
    if cov.config.branch:
        env["COV_CORE_BRANCH"] = "enabled"
    if cov.config.context:
        env["COV_CORE_CONTEXT"] = cov.config.context

    return env
