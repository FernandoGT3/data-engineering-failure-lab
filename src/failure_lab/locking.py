"""One writer per run directory.

The lock is an ``flock`` on an open file, which the kernel releases when the last process holding
that open file goes away, however it dies. An attempt that runs in a child process receives the
*same* open file, so the run stays locked while either of them is alive: killing the supervisor does
not let anyone in while its child is still writing.

This coordinates processes on one machine. It is not a distributed lock.
"""

import fcntl
import json
import os
import time
from pathlib import Path

LOCK_NAME = "run.lock"
# Long enough to ignore someone who is only asking whether the run is locked.
GRACE_SECONDS = 0.2


class RunLocked(RuntimeError):
    """Another process is working on this run."""


class RunLock:
    def __init__(self, run_dir: Path) -> None:
        self._path = run_dir / LOCK_NAME
        self.fd: int | None = None

    def __enter__(self) -> "RunLock":
        fd = os.open(self._path, os.O_RDWR | os.O_CREAT, 0o644)
        deadline = time.monotonic() + GRACE_SECONDS
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    owner = os.pread(fd, 200, 0).decode(errors="replace").strip()
                    os.close(fd)
                    raise RunLocked(
                        f"{self._path.parent.name} is in use ({owner or 'unknown owner'})"
                    ) from None
                time.sleep(0.02)
        self.fd = fd
        # Only to explain a refusal. Whether the run is locked is up to the kernel, not this text.
        os.ftruncate(fd, 0)
        os.pwrite(fd, json.dumps({"pid": os.getpid()}).encode(), 0)
        return self

    def __exit__(self, *_) -> None:
        # Close, never LOCK_UN: unlocking would also take the lock away from a child still alive.
        os.close(self.fd)
        self.fd = None


def is_locked(run_dir: Path) -> bool:
    try:
        fd = os.open(run_dir / LOCK_NAME, os.O_RDONLY)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    else:
        return False
    finally:
        os.close(fd)
