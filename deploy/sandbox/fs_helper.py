import errno
import fcntl
import hashlib
import json
import os
import re
import secrets
import stat
import sys
from typing import Any

WORKSPACE_ROOT = "/workspace"
MAX_FILE_BYTES = 4 * 1024 * 1024
MAX_PATH_BYTES = 4096
MAX_REQUEST_BYTES = 8 * 1024 * 1024
MAX_RESPONSE_BYTES = 240 * 1024
MAX_SCAN_ENTRIES = 10_000
DEFAULT_TREE_DEPTH = 4
MAX_TREE_DEPTH = 20
DEFAULT_TREE_ENTRIES = 200
MAX_TREE_ENTRIES = 2000
DEFAULT_READ_LINES = 200
MAX_READ_LINES = 2000
DEFAULT_READ_BYTES = 65_536
MAX_READ_BYTES = 262_144

_DRIVE_PREFIX_RE = re.compile(r"^[A-Za-z]:")
_VERSION_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_TREE_KEYS = frozenset({"path", "max_depth", "max_entries"})
_READ_KEYS = frozenset({"path", "start_line", "max_lines", "max_bytes"})
_REPLACE_KEYS = frozenset({"path", "expected_version", "old_text", "new_text", "replace_all"})
_REQUEST_KEYS = frozenset({"operation", "payload", "temp_name"})


class HelperError(Exception):
    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}


def _reject_unknown_keys(obj: dict[str, Any], allowed: frozenset[str], *, error_code: str = "invalid_argument") -> None:
    unknown = sorted(set(obj) - allowed)
    if unknown:
        raise HelperError(error_code, f"unknown keys are not permitted: {', '.join(unknown)}")


def _reject_json_constant(value: str) -> Any:
    raise HelperError("invalid_json", f"non-standard JSON constant is not permitted: {value}")


def _split_relative_path(raw: Any, *, allow_root: bool) -> list[str]:
    if not isinstance(raw, str):
        raise HelperError("invalid_argument", "path must be a string")
    try:
        encoded = raw.encode("utf-8")
    except UnicodeEncodeError:
        raise HelperError("invalid_argument", "path must be valid UTF-8") from None
    if len(encoded) > MAX_PATH_BYTES:
        raise HelperError("invalid_argument", f"path exceeds maximum length of {MAX_PATH_BYTES} bytes")
    if "\0" in raw:
        raise HelperError("forbidden_path", "path must not contain null bytes")
    if "\\" in raw:
        raise HelperError("forbidden_path", "path must use forward slashes")
    if raw.startswith("/") or raw.startswith("~"):
        raise HelperError("forbidden_path", "absolute and home-relative paths are forbidden")
    if _DRIVE_PREFIX_RE.match(raw):
        raise HelperError("forbidden_path", "drive-prefixed paths are forbidden")

    if raw in ("", "."):
        if allow_root:
            return []
        raise HelperError("invalid_argument", "path must refer to a file inside the workspace")

    parts: list[str] = []
    for part in raw.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            raise HelperError("forbidden_path", "path traversal ('..') is forbidden")
        parts.append(part)

    if not parts and not allow_root:
        raise HelperError("invalid_argument", "path must refer to a file inside the workspace")
    return parts


def _open_dir_chain(parts: list[str]) -> int:
    cur_fd = os.open(WORKSPACE_ROOT, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in parts:
            try:
                next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise HelperError("forbidden_path", "symlinks are not permitted") from None
                if exc.errno == errno.ENOENT:
                    raise HelperError("not_found", f"directory not found: {part}") from None
                if exc.errno == errno.ENOTDIR:
                    try:
                        if stat.S_ISLNK(os.lstat(part, dir_fd=cur_fd).st_mode):
                            raise HelperError("forbidden_path", "symlinks are not permitted") from None
                    except OSError:
                        pass
                    raise HelperError("not_a_directory", f"not a directory: {part}") from None
                raise HelperError("io_error", exc.strerror or str(exc)) from None
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _read_regular_file(parent_fd: int, name: str) -> tuple[bytes, int]:
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise HelperError("forbidden_path", "symlinks are not permitted") from None
        if exc.errno == errno.ENOENT:
            raise HelperError("not_found", f"file not found: {name}") from None
        if exc.errno == errno.EISDIR:
            raise HelperError("not_a_file", f"path is a directory: {name}") from None
        raise HelperError("io_error", exc.strerror or str(exc)) from None

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise HelperError("not_a_file", "path must refer to a regular file")
        if st.st_nlink != 1:
            raise HelperError("forbidden_path", "hardlinked files are not permitted")
        if st.st_size > MAX_FILE_BYTES:
            raise HelperError("file_too_large", f"file exceeds maximum size of {MAX_FILE_BYTES} bytes")

        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 65_536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_FILE_BYTES:
                raise HelperError("file_too_large", f"file exceeds maximum size of {MAX_FILE_BYTES} bytes")
            chunks.append(chunk)
        return b"".join(chunks), stat.S_IMODE(st.st_mode) & 0o777
    finally:
        os.close(fd)


def _version_of(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _json_bytes_len(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))


def _trim_line_to_budget(line: str, max_utf8_bytes: int, max_json_inner_bytes: int) -> str:
    lo = 0
    hi = len(line)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        candidate = line[:mid]
        utf8_len = len(candidate.encode("utf-8"))
        json_inner_len = _json_bytes_len(candidate) - 2
        if utf8_len <= max_utf8_bytes and json_inner_len <= max_json_inner_bytes:
            lo = mid
        else:
            hi = mid - 1
    return line[:lo]


def _parse_int(payload: dict[str, Any], key: str, default: int, *, minimum: int, maximum: int) -> int:
    value = payload.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise HelperError("invalid_argument", f"{key} must be an integer")
    if value < minimum:
        raise HelperError("invalid_argument", f"{key} must be >= {minimum}")
    return min(value, maximum)


def _op_file_tree(payload: dict[str, Any]) -> dict[str, Any]:
    _reject_unknown_keys(payload, _TREE_KEYS)
    parts = _split_relative_path(payload.get("path", "."), allow_root=True)
    max_depth = _parse_int(payload, "max_depth", DEFAULT_TREE_DEPTH, minimum=1, maximum=MAX_TREE_DEPTH)
    max_entries = _parse_int(payload, "max_entries", DEFAULT_TREE_ENTRIES, minimum=1, maximum=MAX_TREE_ENTRIES)

    root_rel = "/".join(parts) if parts else "."
    entries: list[dict[str, Any]] = []
    truncated = False
    stop_walk = False
    scanned = 0
    used_bytes = _json_bytes_len({"root": root_rel, "entries": [], "truncated": False})

    def try_append(entry: dict[str, Any]) -> bool:
        nonlocal truncated, stop_walk, used_bytes
        if len(entries) >= max_entries:
            truncated = True
            stop_walk = True
            return False
        entry_bytes = _json_bytes_len(entry) + (2 if entries else 0)
        if used_bytes + entry_bytes > MAX_RESPONSE_BYTES:
            truncated = True
            stop_walk = True
            return False
        entries.append(entry)
        used_bytes += entry_bytes
        return True

    def walk(dir_fd: int, prefix: str, depth: int) -> None:
        nonlocal truncated, stop_walk, scanned
        raw_items: list[os.DirEntry[str]] = []
        try:
            with os.scandir(dir_fd) as it:
                for item in it:
                    if scanned >= MAX_SCAN_ENTRIES:
                        truncated = True
                        stop_walk = True
                        break
                    scanned += 1
                    raw_items.append(item)
        except OSError as exc:
            if depth == 1:
                raise HelperError("io_error", exc.strerror or str(exc)) from None
            return

        raw_items.sort(key=lambda e: e.name)

        for item in raw_items:
            if stop_walk:
                return
            if item.is_symlink():
                continue

            try:
                item.name.encode("utf-8")
            except UnicodeEncodeError:
                truncated = True
                continue

            try:
                st = item.stat(follow_symlinks=False)
            except OSError:
                continue

            rel_path = f"{prefix}/{item.name}" if prefix else item.name
            if stat.S_ISDIR(st.st_mode):
                if not try_append({"path": rel_path, "type": "dir"}):
                    return
                if depth < max_depth and not stop_walk:
                    try:
                        child_fd = os.open(item.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)
                    except OSError:
                        continue
                    try:
                        walk(child_fd, rel_path, depth + 1)
                    finally:
                        os.close(child_fd)
                    if stop_walk:
                        return
            elif stat.S_ISREG(st.st_mode):
                if st.st_nlink != 1:
                    continue
                if not try_append({"path": rel_path, "type": "file", "size": st.st_size}):
                    return

    root_fd = _open_dir_chain(parts)
    try:
        walk(root_fd, "/".join(parts), 1)
    finally:
        os.close(root_fd)

    return {"root": root_rel, "entries": entries, "truncated": truncated}


def _op_file_read(payload: dict[str, Any]) -> dict[str, Any]:
    _reject_unknown_keys(payload, _READ_KEYS)
    parts = _split_relative_path(payload.get("path"), allow_root=False)
    start_line = _parse_int(payload, "start_line", 1, minimum=1, maximum=10_000_000)
    max_lines = _parse_int(payload, "max_lines", DEFAULT_READ_LINES, minimum=1, maximum=MAX_READ_LINES)
    max_bytes = _parse_int(payload, "max_bytes", DEFAULT_READ_BYTES, minimum=1, maximum=MAX_READ_BYTES)

    parent_fd = _open_dir_chain(parts[:-1])
    try:
        raw, _ = _read_regular_file(parent_fd, parts[-1])
    finally:
        os.close(parent_fd)

    version = _version_of(raw)
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise HelperError("invalid_utf8", "file is not valid UTF-8 text") from None

    rel_path = "/".join(parts)
    lines = text.splitlines(keepends=True)
    total_lines = len(lines)
    start_idx = start_line - 1
    selected = lines[start_idx : start_idx + max_lines]
    truncated = (start_idx + len(selected)) < total_lines

    envelope_overhead = _json_bytes_len(
        {
            "path": rel_path,
            "version": version,
            "content": "",
            "total_lines": total_lines,
            "start_line": start_line,
            "end_line": max(total_lines, start_line),
            "truncated": False,
        }
    )
    json_content_budget = max(0, MAX_RESPONSE_BYTES - envelope_overhead)

    out_parts: list[str] = []
    utf8_count = 0
    json_count = 0
    lines_emitted = 0
    for line in selected:
        line_utf8 = len(line.encode("utf-8"))
        line_json = _json_bytes_len(line) - 2
        if utf8_count + line_utf8 > max_bytes or json_count + line_json > json_content_budget:
            if not out_parts:
                trimmed = _trim_line_to_budget(line, max_bytes, json_content_budget)
                if trimmed:
                    out_parts.append(trimmed)
                    lines_emitted = 1
            truncated = True
            break
        out_parts.append(line)
        utf8_count += line_utf8
        json_count += line_json
        lines_emitted += 1

    end_line = start_line + lines_emitted - 1 if lines_emitted > 0 else start_line - 1
    return {
        "path": rel_path,
        "version": version,
        "content": "".join(out_parts),
        "total_lines": total_lines,
        "start_line": start_line,
        "end_line": end_line,
        "truncated": truncated,
    }


def _resolve_temp_name(raw_temp_name: Any) -> str:
    if raw_temp_name is None:
        return f".barmaley_tmp_{secrets.token_hex(8)}"
    if (
        not isinstance(raw_temp_name, str)
        or not raw_temp_name.startswith(".barmaley_tmp_")
        or "/" in raw_temp_name
        or "\\" in raw_temp_name
        or "\0" in raw_temp_name
        or raw_temp_name in (".", "..")
    ):
        raise HelperError("invalid_request", "invalid temp_name")
    return raw_temp_name


def _op_file_replace(payload: dict[str, Any], *, temp_name: str | None = None) -> dict[str, Any]:
    _reject_unknown_keys(payload, _REPLACE_KEYS)
    parts = _split_relative_path(payload.get("path"), allow_root=False)
    expected_version = payload.get("expected_version")
    old_text = payload.get("old_text")
    new_text = payload.get("new_text")
    replace_all = payload.get("replace_all", False)

    if not isinstance(expected_version, str) or _VERSION_RE.fullmatch(expected_version) is None:
        raise HelperError("invalid_argument", "expected_version must match sha256:<64 lowercase hex>")
    if not isinstance(old_text, str) or old_text == "":
        raise HelperError("invalid_argument", "old_text must be a non-empty string")
    if not isinstance(new_text, str):
        raise HelperError("invalid_argument", "new_text must be a string")
    if not isinstance(replace_all, bool):
        raise HelperError("invalid_argument", "replace_all must be a boolean")

    try:
        old_bytes = old_text.encode("utf-8")
        new_bytes = new_text.encode("utf-8")
    except UnicodeEncodeError:
        raise HelperError("invalid_argument", "old_text and new_text must be valid UTF-8") from None

    if len(old_bytes) > MAX_FILE_BYTES or len(new_bytes) > MAX_FILE_BYTES:
        raise HelperError("file_too_large", f"replacement text exceeds maximum size of {MAX_FILE_BYTES} bytes")

    filename = parts[-1]
    parent_fd = _open_dir_chain(parts[:-1])
    try:
        # Serialize cooperating replacements on the parent directory across containers.
        try:
            fcntl.flock(parent_fd, fcntl.LOCK_EX)
        except OSError as exc:
            raise HelperError("io_error", exc.strerror or str(exc)) from None
        try:
            raw, mode = _read_regular_file(parent_fd, filename)
            actual_version = _version_of(raw)
            if actual_version != expected_version:
                raise HelperError(
                    "version_mismatch",
                    "file version does not match expected_version",
                    {"expected_version": expected_version, "actual_version": actual_version},
                )

            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                raise HelperError("invalid_utf8", "file is not valid UTF-8 text") from None

            occurrences = text.count(old_text)
            if occurrences == 0:
                raise HelperError("text_not_found", "old_text was not found in the file")
            if occurrences > 1 and not replace_all:
                raise HelperError(
                    "ambiguous_match",
                    f"old_text matched {occurrences} times; set replace_all=true or provide more context",
                )

            replacements = occurrences if replace_all else 1
            projected_size = len(raw) + replacements * (len(new_bytes) - len(old_bytes))
            if projected_size > MAX_FILE_BYTES:
                raise HelperError("file_too_large", f"updated file exceeds maximum size of {MAX_FILE_BYTES} bytes")

            updated_text = text.replace(old_text, new_text) if replace_all else text.replace(old_text, new_text, 1)
            updated_bytes = updated_text.encode("utf-8")
            if len(updated_bytes) > MAX_FILE_BYTES:
                raise HelperError("file_too_large", f"updated file exceeds maximum size of {MAX_FILE_BYTES} bytes")

            tmp_name = _resolve_temp_name(temp_name)
            try:
                tmp_fd = os.open(tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode, dir_fd=parent_fd)
            except OSError as exc:
                raise HelperError("io_error", exc.strerror or str(exc)) from None
            replaced = False
            try:
                try:
                    view = memoryview(updated_bytes)
                    written = 0
                    while written < len(view):
                        written += os.write(tmp_fd, view[written:])
                    os.fchmod(tmp_fd, mode)
                    os.fsync(tmp_fd)
                except OSError as exc:
                    raise HelperError("io_error", exc.strerror or str(exc)) from None
                os.close(tmp_fd)
                tmp_fd = -1

                # Recheck target immediately before rename to catch unlocked host edits.
                current_raw, _ = _read_regular_file(parent_fd, filename)
                current_version = _version_of(current_raw)
                if current_version != expected_version:
                    raise HelperError(
                        "version_mismatch",
                        "file changed before replacement could be committed",
                        {"expected_version": expected_version, "actual_version": current_version},
                    )

                try:
                    os.replace(tmp_name, filename, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
                except OSError as exc:
                    raise HelperError("io_error", exc.strerror or str(exc)) from None
                replaced = True
            finally:
                if tmp_fd != -1:
                    os.close(tmp_fd)
                if not replaced:
                    try:
                        os.unlink(tmp_name, dir_fd=parent_fd)
                    except OSError:
                        pass
        finally:
            try:
                fcntl.flock(parent_fd, fcntl.LOCK_UN)
            except OSError:
                pass
    finally:
        os.close(parent_fd)

    return {
        "path": "/".join(parts),
        "previous_version": actual_version,
        "version": _version_of(updated_bytes),
        "replacements": replacements,
    }


def main() -> int:
    try:
        raw_bytes = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
        if len(raw_bytes) > MAX_REQUEST_BYTES:
            raise HelperError("request_too_large", f"request exceeds maximum wire size of {MAX_REQUEST_BYTES} bytes")
        try:
            raw_input = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            raise HelperError("invalid_utf8", "request must be valid UTF-8") from None

        request = json.loads(raw_input, parse_constant=_reject_json_constant)
        if not isinstance(request, dict):
            raise HelperError("invalid_request", "request must be a JSON object")
        _reject_unknown_keys(request, _REQUEST_KEYS, error_code="invalid_request")

        operation = request.get("operation")
        payload = request.get("payload")
        if not isinstance(payload, dict):
            raise HelperError("invalid_request", "payload must be a JSON object")

        if operation == "file_tree":
            result = _op_file_tree(payload)
        elif operation == "file_read":
            result = _op_file_read(payload)
        elif operation == "file_replace":
            result = _op_file_replace(payload, temp_name=request.get("temp_name"))
        else:
            raise HelperError("unsupported_operation", f"unsupported operation: {operation!r}")

        sys.stdout.write(json.dumps(result, ensure_ascii=False))
        sys.stdout.flush()
        return 0
    except HelperError as exc:
        err: dict[str, Any] = {"error": exc.code, "message": exc.message}
        if exc.details:
            err["details"] = exc.details
        sys.stderr.write(json.dumps(err, ensure_ascii=False))
        sys.stderr.flush()
        return 2
    except json.JSONDecodeError as exc:
        sys.stderr.write(json.dumps({"error": "invalid_json", "message": str(exc)}, ensure_ascii=False))
        sys.stderr.flush()
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
