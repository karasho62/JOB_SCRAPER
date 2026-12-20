"""NAS release barrier shared by the API, process workers and release scripts.

The marker survives container restarts. Shared locks cover admission through
commit/dispatch. The release script must obtain an exclusive lock to set the
marker, then recheck durable queues. Running jobs do not hold this lock.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send


@contextmanager
def dispatch_permit() -> Iterator[bool]:
    root = os.environ.get("NAS_DISPATCH_DIR")
    if not root:
        yield True
        return

    # Only configured on the Linux NAS. Never infer idle from an I/O failure.
    import fcntl

    fd = None
    try:
        try:
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            try:
                (Path(root) / ".release-maintenance").lstat()
                permitted = False
            except FileNotFoundError:
                permitted = True
        except OSError:
            permitted = False
        yield permitted
    finally:
        if fd is not None:
            os.close(fd)


class DispatchGateMiddleware:
    """Keep reads (including smoke checks) available while switching code."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] in {"GET", "HEAD", "OPTIONS"}:
            await self.app(scope, receive, send)
            return
        with dispatch_permit() as permitted:
            if permitted:
                await self.app(scope, receive, send)
            else:
                response = JSONResponse(
                    {"detail": "NAS maintenance in progress. Retry after the release."},
                    status_code=503,
                    headers={"Retry-After": "60"},
                )
                await response(scope, receive, send)
