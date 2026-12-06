import os
from pathlib import Path
from uuid import uuid4

import pytest
from deploy.sandbox.fs_helper import HelperError, read_file, replace_file, tree


def test_read_only_complete_lines(tmp_path: Path) -> None:
    path = tmp_path / "sample.txt"
    path.write_bytes(b"abc\r\ndef\n")

    with pytest.raises(HelperError, match="does not fit"):
        read_file({"path": "sample.txt", "max_bytes": 4}, tmp_path)

    result = read_file({"path": "sample.txt", "max_bytes": 5}, tmp_path)

    assert result["content"] == "abc\r\n"
    assert result["end_line"] == 1
    assert result["truncated"] is True


def test_replace_and_version_check(tmp_path: Path) -> None:
    path = tmp_path / "config.txt"
    path.write_text("port=8080\n")
    version = read_file({"path": "config.txt"}, tmp_path)["version"]
    args = {"path": "config.txt", "expected_version": version, "old_text": "8080", "new_text": "9000"}

    result = replace_file(args, tmp_path, ".barmaley_tmp_" + uuid4().hex)

    assert path.read_text() == "port=9000\n"
    assert result["replacements"] == 1

    with pytest.raises(HelperError, match="has changed"):
        replace_file(args, tmp_path, ".barmaley_tmp_" + uuid4().hex)


def test_file_helper_rejects_links(tmp_path: Path) -> None:
    path = tmp_path / "real.txt"
    path.write_text("secret")
    (tmp_path / "link.txt").symlink_to(path)
    os.link(path, tmp_path / "hard.txt")

    with pytest.raises(OSError, match=r"Too many levels of symbolic links|ELOOP"):
        read_file({"path": "link.txt"}, tmp_path)

    with pytest.raises(HelperError):
        read_file({"path": "hard.txt"}, tmp_path)

    assert tree({}, tmp_path)["entries"] == []
