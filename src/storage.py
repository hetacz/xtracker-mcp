"""One writer or reader at a time for XT's shared history and exports."""

import os
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

LOCK_PATH = Path(__file__).resolve().parents[1] / "historic" / ".xt.lock"
WAIT_SECONDS = 30
POLL_SECONDS = 0.05
_owner = threading.local()


class StorageBusy(TimeoutError):
    """Another data operation is still using this checkout."""


@contextmanager
def data_lock() -> Iterator[None]:
    """Serialize synchronous operations, including nested calls in the same thread.

    Windows and WSL do not share native advisory locks on a mounted checkout.
    Directory creation is exclusive on both. Never steal an existing lock just
    because an upstream fetch has taken a long time.
    """
    pid = os.getpid()
    if getattr(_owner, "pid", None) == pid:
        yield
        return

    path = LOCK_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        try:
            path.mkdir()
            break
        except FileExistsError:
            if time.monotonic() >= deadline:
                raise StorageBusy("XT storage is busy. Retry later.") from None
            time.sleep(POLL_SECONDS)

    try:
        _owner.pid = pid
        yield
    finally:
        _owner.pid = None
        path.rmdir()
