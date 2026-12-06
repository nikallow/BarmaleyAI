from pathlib import Path

import pytest

from assistant.domain.errors import ConflictError
from assistant.infrastructure.local_lock import daemon_lock


def test_daemon_lock_is_exclusive(tmp_path: Path) -> None:
    with daemon_lock(tmp_path), pytest.raises(ConflictError), daemon_lock(tmp_path):
        pytest.fail("Second instance acquired lock")

    with daemon_lock(tmp_path):
        assert (tmp_path / "daemon.lock").exists()
