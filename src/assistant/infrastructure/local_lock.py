import fcntl
import os
import stat
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from assistant.domain.errors import ConflictError


@contextmanager
def daemon_lock(state_dir: Path) -> Generator[None]:
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(state_dir / "daemon.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)

    try:
        mode = os.fstat(fd)
        if not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.getuid() or mode.st_nlink != 1:
            msg = "invalid_daemon_lock"
            raise ConflictError(msg, "Invalid lock file")

        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            msg = "daemon_running"
            raise ConflictError(msg, "Another daemon owns the local lock") from exc

        yield
    finally:
        os.close(fd)
