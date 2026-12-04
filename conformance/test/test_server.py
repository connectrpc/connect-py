from __future__ import annotations

import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from _util import VERSION_CONFORMANCE, coverage_env, maybe_patch_args_with_debug

if TYPE_CHECKING:
    from coverage import Coverage

_current_dir = Path(__file__).parent
_server_py_path = str(_current_dir / "server.py")
_config_path = str(_current_dir / "config.yaml")

_RUNNER_TIMEOUT_SECONDS = 300


# Servers often run out of file descriptors due to low default ulimit.
# We go ahead and raise it automatically so tests can pass without special
# configuration.
@pytest.fixture(autouse=True, scope="session")
def macos_raise_ulimit():
    if os.name != "posix":
        return

    import resource  # noqa: PLC0415

    resource.setrlimit(resource.RLIMIT_NOFILE, (16384, 16384))


# There is a relatively low time limit for the server to respond with a resource error
# for this test. In resource limited environments such as CI, it doesn't seem to be enough,
# notably it is the first message that will take the longest to process as it also sets up
# the request. We can consider raising this delay in the runner to see if it helps.
#
# https://github.com/connectrpc/conformance/blob/main/internal/app/connectconformance/testsuites/data/server_message_size.yaml#L46
_known_flaky = [
    "--known-flaky",
    "Server Message Size/HTTPVersion:1/**/first-request-exceeds-server-limit",
]

# WSGI servers cannot handle WebSocket upgrades.
_skipped_websocket = [
    "--skip",
    "**/Protocol:PROTOCOL_CONNECT_WEBSOCKET/**",
    "--skip",
    "WebSocket Server Framing/**",
    "--skip",
    "WebSocket Server Handshake/**",
    "--skip",
    "WebSocket Server Metadata/**",
    "--skip",
    "WebSocket Server Message Size/**",
    "--skip",
    "WebSocket Server Proto Framing/**",
]


def run_conformance(
    args: list[str],
    env: dict[str, str] | None,
    timeout: float = _RUNNER_TIMEOUT_SECONDS,
) -> None:
    """Run the conformance runner, failing with its output if it fails or hangs."""
    with subprocess.Popen(
        args,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        start_new_session=True,
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            if hasattr(os, "killpg"):
                os.killpg(process.pid, signal.SIGKILL)
            else:
                process.kill()
            stdout, stderr = process.communicate()
            pytest.fail(
                f"conformance runner did not finish within {timeout}s\n{stdout}\n{stderr}"
            )
    if process.returncode != 0:
        pytest.fail(f"\n{stdout}\n{stderr}")


@pytest.mark.parametrize("server", ["gunicorn", "pyvoy"])
def test_server_sync(server: str, cov: Coverage) -> None:
    args = maybe_patch_args_with_debug(
        [sys.executable, _server_py_path, "--mode", "sync", "--server", server]
    )
    # WSGI applications can't enforce timeouts while a handler is blocked, and
    # the conformance handlers block for longer than the timeout.
    opts = ["--skip", "Timeouts/**", *_skipped_websocket]
    match server:
        case "gunicorn":
            # gunicorn doesn't support HTTP/2 or 3
            opts += ["--skip", "**/HTTPVersion:2/**", "--skip", "**/HTTPVersion:3/**"]

    run_conformance(
        [
            "go",
            "run",
            f"connectrpc.com/conformance/cmd/connectconformance@{VERSION_CONFORMANCE}",
            "--conf",
            _config_path,
            "--mode",
            "server",
            *opts,
            *_known_flaky,
            "--",
            *args,
        ],
        coverage_env(cov),
    )


@pytest.mark.parametrize("server", ["granian", "pyvoy", "pyvoy-trio", "uvicorn"])
def test_server_async(server: str, cov: Coverage) -> None:
    args = maybe_patch_args_with_debug(
        [sys.executable, _server_py_path, "--mode", "async", "--server", server]
    )
    opts = []
    match server:
        case "granian":
            # granian intermittently drops HTTP/1.1 connections around error
            # responses, and doesn't support HTTP/3 or the ASGI trailers
            # extension that the gRPC protocol needs
            opts = [
                "--skip",
                "**/HTTPVersion:1/**",
                "--skip",
                "**/HTTPVersion:3/**",
                "--skip",
                "**/Protocol:PROTOCOL_GRPC/**",
                "--skip",
                "gRPC Proto Sub-Format Requests/**",
                "--skip",
                "gRPC Unexpected Requests/**",
            ]
        case "uvicorn":
            # uvicorn doesn't support HTTP/2 or 3
            opts = ["--skip", "**/HTTPVersion:2/**", "--skip", "**/HTTPVersion:3/**"]
        case "pyvoy" | "pyvoy-trio":
            # pyvoy negotiates permessage-deflate with no_context_takeover in
            # both directions, as the specification requires, but the reference
            # client offers the extension in a header its WebSocket library
            # doesn't know about, so the library rejects any extension in the
            # response. uvicorn passes because its compression is disabled.
            opts = [
                "--known-failing",
                "WebSocket Server Handshake/**/compression/context-takeover-offered",
            ]
    run_conformance(
        [
            "go",
            "run",
            f"connectrpc.com/conformance/cmd/connectconformance@{VERSION_CONFORMANCE}",
            "-v",
            "--conf",
            _config_path,
            "--mode",
            "server",
            *opts,
            *_known_flaky,
            "--known-flaky",
            # There is a race between our server and the conformance runner itself completing a timeout
            # that causes errors.
            # TODO: Remove after https://github.com/connectrpc/conformance/pull/1155
            "Timeouts/**",
            "--",
            *args,
        ],
        coverage_env(cov),
    )
