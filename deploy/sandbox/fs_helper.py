import errno
import fcntl
import json
import os
import re
import stat
import sys
from collections.abc import Generator
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from typing import Final

MAX_FILE: Final = 4 * 1024 * 1024
MAX_REQUEST: Final = 8 * 1024 * 1024
MAX_OUTPUT: Final = 256 * 1024
ROOT: Final = Path("/workspace")


class HelperError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            msg = "invalid_request"
            raise HelperError(msg, "Duplicate key")
        result[key] = value

    return result


def _encode(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = "invalid_request"
        raise HelperError(msg, "Expected object")

    result: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            msg = "invalid_request"
            raise HelperError(msg, "Expected string key")
        result[key] = item

    return result


def _string(value: object) -> str:
    if not isinstance(value, str) or "\0" in value:
        msg = "invalid_argument"
        raise HelperError(msg, "Expected valid text")
    value.encode("utf-8")
    return value


def _integer(args: dict[str, object], key: str, default: int, maximum: int) -> int:
    value = args.get(key, default)
    if not isinstance(value, int) or isinstance(value, bool) or not 1 <= value <= maximum:
        msg = "invalid_argument"
        raise HelperError(msg, f"Invalid {key}")
    return value


def _parts(value: object, *, root: bool) -> list[str]:
    path = _string(value)
    if not path or len(path.encode("utf-8")) > 4096 or path.startswith(("/", "~")) or "\\" in path:
        msg = "forbidden_path"
        raise HelperError(msg, "Invalid relative path")
    if re.match(r"^[A-Za-z]:", path):
        msg = "forbidden_path"
        raise HelperError(msg, "Drive prefix forbidden")

    parts = [part for part in path.split("/") if part not in {"", "."}]
    if ".." in parts or (not root and not parts):
        msg = "forbidden_path"
        raise HelperError(msg, "Invalid path components")

    return parts


@contextmanager
def _directory(parts: list[str], workspace: Path) -> Generator[int]:
    fd = os.open(workspace, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child

        yield fd
    finally:
        os.close(fd)


def _read(parent: int, name: str) -> tuple[bytes, int]:
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
            msg = "forbidden_path"
            raise HelperError(msg, "Expected a regular file without hard links")
        if st.st_size > MAX_FILE:
            msg = "file_too_large"
            raise HelperError(msg, "File exceeds byte limit")

        result = bytearray()
        while chunk := os.read(fd, 65536):
            result.extend(chunk)
            if len(result) > MAX_FILE:
                msg = "file_too_large"
                raise HelperError(msg, "File exceeds byte limit")

        return bytes(result), stat.S_IMODE(st.st_mode) & 0o777
    finally:
        os.close(fd)


def _version(data: bytes) -> str:
    return "sha256:" + sha256(data).hexdigest()


def _text(data: bytes) -> str:
    try:
        return _string(data.decode("utf-8"))
    except UnicodeError as exc:
        msg = "invalid_utf8"
        raise HelperError(msg, "File is not valid UTF-8 text") from exc


def read_file(args: dict[str, object], workspace: Path) -> dict[str, object]:
    parts = _parts(args.get("path"), root=False)
    start = _integer(args, "start_line", 1, 10_000_000)
    max_lines = _integer(args, "max_lines", 200, 2000)
    max_bytes = _integer(args, "max_bytes", 65536, MAX_OUTPUT)

    with _directory(parts[:-1], workspace) as parent:
        raw, _ = _read(parent, parts[-1])

    lines = _text(raw).splitlines(keepends=True)
    result: dict[str, object] = {
        "path": "/".join(parts),
        "version": _version(raw),
        "content": "",
        "total_lines": len(lines),
        "start_line": start,
        "end_line": start - 1,
        "truncated": start <= len(lines),
    }
    selected: list[str] = []
    size = 0

    for line in lines[start - 1 : start - 1 + max_lines]:
        line_bytes = len(line.encode("utf-8"))
        if size + line_bytes > max_bytes:
            break

        next_content = "".join((*selected, line))
        candidate = {**result, "content": next_content, "end_line": start + len(selected), "truncated": True}
        if len(_encode(candidate)) + 1 > MAX_OUTPUT:
            break

        selected.append(line)
        size += line_bytes

    if not selected and start <= len(lines):
        msg = "line_too_large"
        raise HelperError(msg, "First requested line does not fit")

    result["content"] = "".join(selected)
    result["end_line"] = start + len(selected) - 1
    result["truncated"] = start + len(selected) - 1 < len(lines)
    return result


def _tree_entry(fd: int, name: str, path: str) -> dict[str, object] | None:
    name.encode("utf-8")
    st = os.stat(name, dir_fd=fd, follow_symlinks=False)

    if stat.S_ISDIR(st.st_mode):
        return {"path": path, "type": "dir"}
    if stat.S_ISREG(st.st_mode) and st.st_nlink == 1:
        return {"path": path, "type": "file", "size": st.st_size}
    return None


def _directory_names(fd: int, remaining: int) -> list[str] | None:
    names: list[str] = []
    with os.scandir(fd) as iterator:
        for entry in iterator:
            if len(names) >= remaining:
                return None
            names.append(entry.name)

    return sorted(names)


def _append_tree_entry(
    entries: list[dict[str, object]], entry: dict[str, object], result: dict[str, object], limit: int
) -> bool:
    if len(entries) >= limit:
        return False

    entries.append(entry)
    if len(_encode(result)) + 1 <= MAX_OUTPUT:
        return True
    entries.pop()
    return False


def tree(args: dict[str, object], workspace: Path) -> dict[str, object]:
    parts = _parts(args.get("path", "."), root=True)
    depth = _integer(args, "max_depth", 4, 20)
    limit = _integer(args, "max_entries", 200, 2000)

    entries: list[dict[str, object]] = []
    truncated = False
    scanned = 0
    result: dict[str, object] = {"root": "/".join(parts) or ".", "entries": entries, "truncated": False}

    def walk(fd: int, prefix: str, level: int) -> None:
        nonlocal truncated, scanned
        names = _directory_names(fd, 10000 - scanned)
        if names is None:
            scanned = 10001
            truncated = True
            return

        scanned += len(names)
        for name in names:
            path = f"{prefix}/{name}" if prefix else name
            try:
                item = _tree_entry(fd, name, path)
            except OSError, UnicodeError:
                truncated = True
                continue

            if item is None:
                continue
            if not _append_tree_entry(entries, item, result, limit):
                truncated = True
                return

            if item["type"] == "dir" and level < depth:
                try:
                    child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                except OSError:
                    truncated = True
                    continue

                try:
                    walk(child, path, level + 1)
                finally:
                    os.close(child)

                if scanned > 10000 or len(entries) >= limit:
                    truncated = True
                    return

    with _directory(parts, workspace) as fd:
        walk(fd, "/".join(parts), 1)

    result["truncated"] = truncated
    return result


def _replace_contents(raw: bytes, old: str, new: str, *, replace_all: bool) -> tuple[bytes, int]:
    text = _text(raw)
    count = text.count(old)

    if count == 0:
        raise HelperError(code="text_not_found", message="Replacement text not found")
    if count > 1 and not replace_all:
        raise HelperError(code="ambiguous_match", message="Multiple matching occurrences")
    if len(raw) + count * (len(new.encode("utf-8")) - len(old.encode("utf-8"))) > MAX_FILE:
        raise HelperError(code="file_too_large", message="Updated file exceeds limit")

    return text.replace(old, new).encode("utf-8"), count


def replace_file(args: dict[str, object], workspace: Path, temp_name: str) -> dict[str, object]:
    if re.fullmatch(r"\.barmaley_tmp_[0-9a-f]{32}", temp_name) is None:
        msg = "invalid_request"
        raise HelperError(msg, "Missing trusted temporary name")

    parts = _parts(args.get("path"), root=False)
    old, new, expected = (_string(args.get(key)) for key in ("old_text", "new_text", "expected_version"))
    replace_all = args.get("replace_all", False)
    if not old or not isinstance(replace_all, bool) or re.fullmatch(r"sha256:[0-9a-f]{64}", expected) is None:
        msg = "invalid_argument"
        raise HelperError(msg, "Invalid replacement arguments")
    if max(len(old.encode("utf-8")), len(new.encode("utf-8"))) > MAX_FILE:
        msg = "file_too_large"
        raise HelperError(msg, "Replacement text exceeds limit")

    with _directory(parts[:-1], workspace) as parent:
        fcntl.flock(parent, fcntl.LOCK_EX)
        raw, mode = _read(parent, parts[-1])

        if _version(raw) != expected:
            msg = "version_mismatch"
            raise HelperError(msg, "File has changed")

        updated, count = _replace_contents(raw, old, new, replace_all=replace_all)

        fd = os.open(temp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode, dir_fd=parent)
        renamed = False
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(updated)
                handle.flush()
                os.fchmod(handle.fileno(), mode)
                os.fsync(handle.fileno())

            current, _ = _read(parent, parts[-1])
            if _version(current) != expected:
                msg = "version_mismatch"
                raise HelperError(msg, "File has changed before rename")

            os.replace(temp_name, parts[-1], src_dir_fd=parent, dst_dir_fd=parent)
            renamed = True

            try:
                os.fsync(parent)
            except OSError as exc:
                msg = "commit_uncertain"
                raise HelperError(msg, "Rename completed but directory sync failed") from exc
        finally:
            if not renamed:
                os.unlink(temp_name, dir_fd=parent)

        return {
            "path": "/".join(parts),
            "previous_version": expected,
            "version": _version(updated),
            "replacements": count,
        }


def _dispatch_request(raw: bytes) -> bytes:
    if len(raw) > MAX_REQUEST:
        msg = "request_too_large"
        raise HelperError(msg, "Request exceeds byte limit")

    decoded: object = json.loads(raw, object_pairs_hook=_pairs)
    request = _object(decoded)
    if request.keys() - {"operation", "payload", "temp_name"}:
        msg = "invalid_request"
        raise HelperError(msg, "Unknown envelope fields")

    operation = request.get("operation")
    args = _object(request.get("payload"))
    if operation == "file_read" and not args.keys() - {"path", "start_line", "max_lines", "max_bytes"}:
        result = read_file(args, ROOT)
    elif operation == "file_tree" and not args.keys() - {"path", "max_depth", "max_entries"}:
        result = tree(args, ROOT)
    elif operation == "file_replace" and not args.keys() - {
        "path",
        "expected_version",
        "old_text",
        "new_text",
        "replace_all",
    }:
        result = replace_file(args, ROOT, _string(request.get("temp_name")))
    else:
        msg = "invalid_request"
        raise HelperError(msg, "Unknown operation or arguments")

    encoded = _encode(result) + b"\n"
    if len(encoded) > MAX_OUTPUT:
        msg = "output_limit"
        raise HelperError(msg, "Response exceeds byte limit")
    return encoded


def main() -> int:
    try:
        raw = sys.stdin.buffer.read(MAX_REQUEST + 1)
        encoded = _dispatch_request(raw)
    except HelperError as exc:
        error = {"code": exc.code, "message": str(exc)}
    except ValueError, UnicodeError, RecursionError:
        error = {"code": "invalid_request", "message": "Invalid request"}
    except OSError as exc:
        # An I/O error can occur after rename. The runtime treats it conservatively.
        code = "not_found" if exc.errno == errno.ENOENT else "io_error"
        error = {"code": code, "message": "Filesystem operation failed"}
    else:
        sys.stdout.buffer.write(encoded)
        return 0

    sys.stderr.buffer.write(_encode(error) + b"\n")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
