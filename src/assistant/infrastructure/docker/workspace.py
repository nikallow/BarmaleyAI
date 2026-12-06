import asyncio
import json
import logging
import os
import re
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, cast
from uuid import uuid4

from ...domain import Json, Obj, RunResult, RunSpec, Scope

_log = logging.getLogger(__name__)

type ShellProfile = Literal["bash", "pwsh"]
type SandboxOperation = Literal["shell_run", "file_tree", "file_read", "file_replace"]

DEFAULT_IMAGE = "barmaley-sandbox:latest"
DEFAULT_SHELL: ShellProfile = "bash"
CONTAINER_WORKSPACE = "/workspace"
CONTAINER_NAME_PREFIX = "barmaley-sbx-"
SANDBOX_LABEL = "barmaley.sandbox=true"
HELPER_PATH = "/opt/sandbox/fs_helper.py"
SHELL_HELPER_PATH = "/opt/sandbox/pwsh_helper.py"

CPU_LIMIT = "1"
MEMORY_LIMIT = "256m"
PIDS_LIMIT = "64"
SHM_SIZE_LIMIT = "16m"
TMPFS_SPEC = "/tmp:rw,noexec,nosuid,nodev,size=64m"

MAX_REQUEST_BYTES = 8 * 1024 * 1024
MAX_SCRIPT_BYTES = 32 * 1024
MAX_PATH_BYTES = 4096
MAX_FILE_BYTES = 4 * 1024 * 1024
MAX_OUTPUT_BYTES = 256 * 1024
OPERATION_TIMEOUT_SECONDS = 15.0
CLEANUP_BUDGET_SECONDS = 4.0
INSPECT_TIMEOUT_SECONDS = 2.0
REAP_TIMEOUT_SECONDS = 1.0

_DOCKER_DIAG_MAX_BYTES = 64 * 1024
_SANDBOX_OPERATIONS = frozenset({"shell_run", "file_tree", "file_read", "file_replace"})
_DRIVE_PREFIX_RE = re.compile(r"^[A-Za-z]:")
_VERSION_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

PROXY_ENV_VARS = (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "FTP_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "ftp_proxy",
    "all_proxy",
    "no_proxy",
)

_ALLOWED_DOCKER_HOST_ENV = (
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TMPDIR",
    "XDG_RUNTIME_DIR",
    "DOCKER_HOST",
    "DOCKER_CONTEXT",
    "DOCKER_CONFIG",
    "DOCKER_TLS_VERIFY",
    "DOCKER_CERT_PATH",
    "LC_ALL",
    "LANG",
)

_KNOWN_PRE_RENAME_ERRORS = frozenset(
    {
        "invalid_argument",
        "invalid_request",
        "invalid_json",
        "invalid_utf8",
        "forbidden_path",
        "not_found",
        "not_a_directory",
        "not_a_file",
        "version_mismatch",
        "text_not_found",
        "ambiguous_match",
        "file_too_large",
        "request_too_large",
        "unsupported_operation",
    }
)

SANDBOX_TOOL_SCHEMAS: Mapping[SandboxOperation, Obj] = MappingProxyType(
    {
        "file_tree": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "minLength": 0,
                    "maxLength": MAX_PATH_BYTES,
                    "default": ".",
                },
                "max_depth": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 20,
                    "default": 4,
                },
                "max_entries": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 2000,
                    "default": 200,
                },
            },
            "required": [],
            "additionalProperties": False,
        },
        "file_read": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Workspace-relative path; semantic checks and UTF-8 byte limit apply.",
                    "maxLength": MAX_PATH_BYTES,
                },
                "start_line": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 10_000_000,
                    "default": 1,
                },
                "max_lines": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 2000,
                    "default": 200,
                },
                "max_bytes": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 262_144,
                    "default": 65_536,
                },
            },
            "required": ["path"],
            "additionalProperties": False,
        },
        "file_replace": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Workspace-relative path; semantic checks and UTF-8 byte limit apply.",
                    "maxLength": MAX_PATH_BYTES,
                },
                "expected_version": {
                    "type": "string",
                    "minLength": 71,
                    "pattern": "^sha256:[0-9a-f]{64}$",
                    "maxLength": 71,
                },
                "old_text": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": MAX_FILE_BYTES,
                },
                "new_text": {
                    "type": "string",
                    "minLength": 0,
                    "maxLength": MAX_FILE_BYTES,
                },
                "replace_all": {
                    "type": "boolean",
                    "default": False,
                },
            },
            "required": ["path", "expected_version", "old_text", "new_text"],
            "additionalProperties": False,
        },
        "shell_run": {
            "type": "object",
            "properties": {
                "script": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Nonblank script; UTF-8 <=32768 bytes. Interpreter selected by operator.",
                    "maxLength": MAX_SCRIPT_BYTES,
                },
            },
            "required": ["script"],
            "additionalProperties": False,
        },
    }
)


def shell_tool_description(shell: ShellProfile) -> str:
    """Return the model-facing description for the active configured shell profile."""
    if shell == "pwsh":
        return (
            "Run a non-interactive PowerShell 7+ script in an isolated Linux container with a "
            "read-only /workspace mount and temporary /tmp scratch space."
        )
    return (
        "Run a non-interactive Bash script in an isolated Linux container with a "
        "read-only /workspace mount and temporary /tmp scratch space."
    )


class PayloadValidationError(ValueError):
    """Validation failure for a sandbox tool payload."""

    def __init__(self, message: str, *, code: Literal["invalid_args", "input_limit"] = "invalid_args") -> None:
        super().__init__(message)
        self.code: Literal["invalid_args", "input_limit"] = code


class SandboxUnavailableError(RuntimeError):
    """Raised when sandbox startup verification fails."""


@dataclass(frozen=True)
class InterpretedSandboxResult:
    """Normalized tool-level view of a RunResult."""

    status: Literal["ok", "failed", "limit"]
    content: Obj
    truncated: bool = False
    effect_uncertain: bool = False


@dataclass(frozen=True)
class CleanupResult:
    """Confirmed result of bounded container cleanup."""

    confirmed: bool
    reason: str = ""


def _reject_json_constant(value: str) -> Any:
    raise ValueError(f"Non-standard JSON constant is not permitted: {value}")


def _strict_int(value: object, name: str, *, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise PayloadValidationError(f"{name} must be an integer.")
    if value < minimum or value > maximum:
        raise PayloadValidationError(f"{name} must be between {minimum} and {maximum}.")
    return value


def _validate_relative_path(raw: object, *, allow_root: bool) -> str:
    if not isinstance(raw, str):
        raise PayloadValidationError("path must be a string.")
    try:
        encoded = raw.encode("utf-8")
    except UnicodeEncodeError:
        raise PayloadValidationError("path must be valid UTF-8.") from None
    if len(encoded) > MAX_PATH_BYTES or len(raw) > MAX_PATH_BYTES:
        raise PayloadValidationError(f"path exceeds maximum length of {MAX_PATH_BYTES} bytes.", code="input_limit")
    if "\0" in raw or "\\" in raw or raw.startswith("/") or raw.startswith("~") or _DRIVE_PREFIX_RE.match(raw):
        raise PayloadValidationError("path must be a safe workspace-relative path.")

    parts = [part for part in raw.split("/") if part not in ("", ".")]
    if any(part == ".." for part in parts):
        raise PayloadValidationError("path traversal ('..') is not permitted.")
    if not parts:
        if allow_root:
            return "."
        raise PayloadValidationError("path must refer to a file inside the workspace.")
    return "/".join(parts)


def validate_sandbox_payload(operation: SandboxOperation, payload: object) -> Obj:
    """Validate and normalize arguments for a sandbox tool operation."""
    if not isinstance(payload, dict):
        raise PayloadValidationError("Tool arguments must be a JSON object.")

    if operation == "file_tree":
        unknown = set(payload) - {"path", "max_depth", "max_entries"}
        if unknown:
            raise PayloadValidationError(f"Unknown arguments: {', '.join(sorted(unknown))}")
        path = _validate_relative_path(payload.get("path", "."), allow_root=True)
        max_depth = _strict_int(payload.get("max_depth", 4), "max_depth", minimum=1, maximum=20)
        max_entries = _strict_int(payload.get("max_entries", 200), "max_entries", minimum=1, maximum=2000)
        return {"path": path, "max_depth": max_depth, "max_entries": max_entries}

    if operation == "file_read":
        unknown = set(payload) - {"path", "start_line", "max_lines", "max_bytes"}
        if unknown:
            raise PayloadValidationError(f"Unknown arguments: {', '.join(sorted(unknown))}")
        if "path" not in payload:
            raise PayloadValidationError("path is required.")
        path = _validate_relative_path(payload["path"], allow_root=False)
        start_line = _strict_int(payload.get("start_line", 1), "start_line", minimum=1, maximum=10_000_000)
        max_lines = _strict_int(payload.get("max_lines", 200), "max_lines", minimum=1, maximum=2000)
        max_bytes = _strict_int(payload.get("max_bytes", 65_536), "max_bytes", minimum=1, maximum=262_144)
        return {"path": path, "start_line": start_line, "max_lines": max_lines, "max_bytes": max_bytes}

    if operation == "file_replace":
        unknown = set(payload) - {"path", "expected_version", "old_text", "new_text", "replace_all"}
        if unknown:
            raise PayloadValidationError(f"Unknown arguments: {', '.join(sorted(unknown))}")
        for required_key in ("path", "expected_version", "old_text", "new_text"):
            if required_key not in payload:
                raise PayloadValidationError(f"{required_key} is required.")
        path = _validate_relative_path(payload["path"], allow_root=False)
        expected_version = payload["expected_version"]
        if not isinstance(expected_version, str) or _VERSION_RE.fullmatch(expected_version) is None:
            raise PayloadValidationError("expected_version must match sha256:<64 lowercase hex>.")
        old_text = payload["old_text"]
        if not isinstance(old_text, str) or old_text == "":
            raise PayloadValidationError("old_text must be a non-empty string.")
        new_text = payload["new_text"]
        if not isinstance(new_text, str):
            raise PayloadValidationError("new_text must be a string.")
        replace_all = payload.get("replace_all", False)
        if not isinstance(replace_all, bool):
            raise PayloadValidationError("replace_all must be a boolean.")
        try:
            old_bytes = old_text.encode("utf-8")
            new_bytes = new_text.encode("utf-8")
        except UnicodeEncodeError:
            raise PayloadValidationError("old_text and new_text must be valid UTF-8.") from None
        if (
            len(old_text) > MAX_FILE_BYTES
            or len(new_text) > MAX_FILE_BYTES
            or len(old_bytes) > MAX_FILE_BYTES
            or len(new_bytes) > MAX_FILE_BYTES
        ):
            raise PayloadValidationError(
                f"Replacement text exceeds maximum size of {MAX_FILE_BYTES} bytes.", code="input_limit"
            )
        return {
            "path": path,
            "expected_version": expected_version,
            "old_text": old_text,
            "new_text": new_text,
            "replace_all": replace_all,
        }

    if operation == "shell_run":
        unknown = set(payload) - {"script"}
        if unknown:
            raise PayloadValidationError(f"Unknown arguments: {', '.join(sorted(unknown))}")
        script = payload.get("script")
        if not isinstance(script, str) or not script.strip():
            raise PayloadValidationError("script must be a non-blank string.")
        if "\0" in script:
            raise PayloadValidationError("script must not contain NUL bytes.")
        try:
            encoded = script.encode("utf-8")
        except UnicodeEncodeError:
            raise PayloadValidationError("script must be valid UTF-8.") from None
        if len(encoded) > MAX_SCRIPT_BYTES or len(script) > MAX_SCRIPT_BYTES:
            raise PayloadValidationError(
                f"script exceeds maximum length of {MAX_SCRIPT_BYTES} bytes.", code="input_limit"
            )
        return {"script": script}

    raise PayloadValidationError(f"Unsupported sandbox operation: {operation!r}")


def _validate_helper_ok(operation: SandboxOperation, data: object) -> Obj | None:
    if not isinstance(data, dict):
        return None
    if operation == "file_tree":
        if set(data) != {"root", "entries", "truncated"}:
            return None
        root = data["root"]
        entries = data["entries"]
        truncated = data["truncated"]
        if (
            not isinstance(root, str)
            or not root
            or not isinstance(entries, list)
            or len(entries) > 2000
            or not isinstance(truncated, bool)
        ):
            return None
        for entry in entries:
            if not isinstance(entry, dict):
                return None
            entry_type = entry.get("type")
            entry_path = entry.get("path")
            if not isinstance(entry_path, str) or not entry_path:
                return None
            if entry_type == "dir":
                if set(entry) != {"path", "type"}:
                    return None
            elif entry_type == "file":
                size = entry.get("size")
                if set(entry) != {"path", "type", "size"} or isinstance(size, bool) or not isinstance(size, int):
                    return None
                if size < 0:
                    return None
            else:
                return None
        return cast(Obj, data)

    if operation == "file_read":
        expected = {"path", "version", "content", "total_lines", "start_line", "end_line", "truncated"}
        if set(data) != expected:
            return None
        if (
            not isinstance(data["path"], str)
            or not data["path"]
            or not isinstance(data["version"], str)
            or _VERSION_RE.fullmatch(data["version"]) is None
            or not isinstance(data["content"], str)
            or not isinstance(data["truncated"], bool)
        ):
            return None
        for key, minimum in (("total_lines", 0), ("start_line", 1), ("end_line", 0)):
            val = data[key]
            if isinstance(val, bool) or not isinstance(val, int) or val < minimum:
                return None
        return cast(Obj, data)

    if operation == "file_replace":
        if set(data) != {"path", "previous_version", "version", "replacements"}:
            return None
        replacements = data["replacements"]
        if (
            not isinstance(data["path"], str)
            or not data["path"]
            or not isinstance(data["previous_version"], str)
            or _VERSION_RE.fullmatch(data["previous_version"]) is None
            or not isinstance(data["version"], str)
            or _VERSION_RE.fullmatch(data["version"]) is None
            or isinstance(replacements, bool)
            or not isinstance(replacements, int)
            or replacements < 1
        ):
            return None
        return cast(Obj, data)

    return None


def _parse_helper_error(stderr: str) -> tuple[str, str, Obj | None] | None:
    try:
        parsed = json.loads(stderr, parse_constant=_reject_json_constant)
    except ValueError:
        return None
    if not isinstance(parsed, dict) or not set(parsed).issubset({"error", "message", "details"}):
        return None
    code = parsed.get("error")
    message = parsed.get("message")
    details = parsed.get("details")
    if not isinstance(code, str) or not (1 <= len(code) <= 128):
        return None
    if not isinstance(message, str) or not (1 <= len(message) <= 2048):
        return None
    if details is not None and not isinstance(details, dict):
        return None
    return code, message, cast(Obj | None, details)


def interpret_sandbox_result(operation: SandboxOperation, result: RunResult) -> InterpretedSandboxResult:
    """Map a RunResult from DockerSandboxRunner into normalized tool status, content, and uncertainty."""
    if operation == "shell_run":
        base: Obj = {
            "target_os": result.target_os,
            "exit_code": result.exit_code,
            "stdout": result.stdout,
            "stderr": result.stderr,
        }
        if result.outcome == "exited":
            if result.exit_code == 0:
                return InterpretedSandboxResult(status="ok", content=base, truncated=result.truncated)
            return InterpretedSandboxResult(
                status="failed",
                content={
                    **base,
                    "code": "nonzero_exit",
                    "message": f"Command exited with {result.exit_code}.",
                },
                truncated=result.truncated,
            )
        if result.outcome == "limit":
            return InterpretedSandboxResult(
                status="limit",
                content={
                    **base,
                    "code": "output_limit" if result.truncated else "resource_limit",
                    "message": "Command exceeded output limit."
                    if result.truncated
                    else "Command exceeded resource limit.",
                },
                truncated=result.truncated,
            )
        code = "timeout" if result.outcome == "timeout" else result.outcome
        message = (
            "Command timed out." if result.outcome == "timeout" else (result.stderr or f"Sandbox {result.outcome}.")
        )
        return InterpretedSandboxResult(
            status="failed",
            content={**base, "code": code, "message": message[:2048]},
            truncated=result.truncated,
        )

    uncertain_on_write = operation == "file_replace"

    if result.outcome == "unavailable":
        return InterpretedSandboxResult(
            status="failed",
            content={"code": "unavailable", "message": (result.stderr or "Sandbox is unavailable.")[:2048]},
            truncated=False,
            effect_uncertain=False,
        )
    if result.outcome == "timeout":
        return InterpretedSandboxResult(
            status="failed",
            content={"code": "timeout", "message": (result.stderr or "Sandbox operation timed out.")[:2048]},
            truncated=result.truncated,
            effect_uncertain=uncertain_on_write,
        )
    if result.outcome == "limit":
        return InterpretedSandboxResult(
            status="limit",
            content={
                "code": "output_limit" if result.truncated else "resource_limit",
                "message": (result.stderr or "Sandbox operation exceeded a limit.")[:2048],
            },
            truncated=result.truncated,
            effect_uncertain=uncertain_on_write,
        )
    if result.outcome == "runner_error":
        return InterpretedSandboxResult(
            status="failed",
            content={"code": "runner_error", "message": (result.stderr or "Sandbox execution failed.")[:2048]},
            truncated=result.truncated,
            effect_uncertain=uncertain_on_write,
        )

    if result.truncated:
        return InterpretedSandboxResult(
            status="limit",
            content={"code": "output_limit", "message": "Sandbox helper output was truncated."},
            truncated=True,
            effect_uncertain=uncertain_on_write,
        )

    if result.exit_code == 0:
        try:
            parsed = json.loads(result.stdout, parse_constant=_reject_json_constant)
        except ValueError:
            parsed = None
        validated = _validate_helper_ok(operation, parsed)
        if validated is None:
            return InterpretedSandboxResult(
                status="failed",
                content={"code": "invalid_helper_result", "message": "Sandbox helper returned invalid output."},
                truncated=False,
                effect_uncertain=uncertain_on_write,
            )
        return InterpretedSandboxResult(
            status="ok",
            content=validated,
            truncated=bool(validated.get("truncated", False)),
            effect_uncertain=False,
        )

    if result.exit_code == 2:
        helper_error = _parse_helper_error(result.stderr)
        if helper_error is not None:
            err_code, message, details = helper_error
            err_content: Obj = {"code": err_code, "message": message}
            if details is not None:
                err_content["details"] = cast(Json, details)
            known_safe = err_code in _KNOWN_PRE_RENAME_ERRORS
            return InterpretedSandboxResult(
                status="failed",
                content=err_content,
                truncated=False,
                effect_uncertain=uncertain_on_write and not known_safe,
            )

    return InterpretedSandboxResult(
        status="failed",
        content={
            "code": "invalid_helper_result",
            "message": f"Sandbox helper exited unexpectedly with {result.exit_code}.",
        },
        truncated=False,
        effect_uncertain=uncertain_on_write,
    )


def _decode_mountinfo_path(raw: str) -> str:
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), raw)


def has_nested_mounts(workspace_path: Path, *, mountinfo_path: Path = Path("/proc/self/mountinfo")) -> bool:
    """Return True if any filesystem mountpoint exists strictly inside workspace_path."""
    try:
        content = mountinfo_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False

    resolved_workspace = workspace_path.resolve()
    for line in content.splitlines():
        fields = line.split(" ")
        if len(fields) < 5:
            continue
        mountpoint = Path(_decode_mountinfo_path(fields[4]))
        if mountpoint != resolved_workspace and mountpoint.is_relative_to(resolved_workspace):
            return True
    return False


def validate_workspace_path(
    raw_path: str | Path,
    *,
    project_root: Path | None = None,
    check_owner: bool = True,
) -> Path:
    """Validate an operator-configured dedicated workspace directory."""
    raw_text = os.fspath(raw_path)
    if not raw_text.strip() or "\0" in raw_text:
        raise ValueError("ASSISTANT_WORKSPACE_PATH must be a non-empty path without NUL bytes.")

    candidate = Path(raw_text)
    if not candidate.is_absolute():
        raise ValueError("ASSISTANT_WORKSPACE_PATH must be an absolute path.")
    if not candidate.exists():
        raise ValueError(f"Workspace path does not exist: {candidate}")
    if candidate.is_symlink():
        raise ValueError(f"Workspace path must not be a symlink: {candidate}")

    resolved = candidate.resolve()
    if not resolved.is_dir():
        raise ValueError(f"Workspace path must be a directory: {resolved}")
    if resolved == Path("/"):
        raise ValueError("Workspace path must not be the filesystem root.")

    home_env = os.environ.get("HOME", "").strip()
    if home_env:
        home_path = Path(home_env).resolve()
        if resolved == home_path or home_path.is_relative_to(resolved):
            raise ValueError("Workspace path must not be the home root or an ancestor of HOME.")

    if project_root is None:
        inferred = Path(__file__).resolve().parents[2]
        if (inferred / "pyproject.toml").is_file():
            project_root = inferred
    if project_root is not None:
        resolved_project = project_root.resolve()
        if (
            resolved == resolved_project
            or resolved_project.is_relative_to(resolved)
            or resolved.is_relative_to(resolved_project)
        ):
            raise ValueError("Workspace path must be outside the application source checkout.")

    if has_nested_mounts(resolved):
        raise ValueError("Workspace path must not contain nested mount points.")

    if check_owner:
        uid = os.getuid()
        if uid != 0:
            st = resolved.stat()
            if st.st_uid != uid:
                raise ValueError(f"Workspace directory {resolved} must be owned by current user UID {uid}.")

    return resolved


def sanitized_docker_env(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return a minimal host environment for running the Docker CLI without app secrets."""
    source = os.environ if environ is None else environ
    return {key: value for key in _ALLOWED_DOCKER_HOST_ENV if (value := source.get(key)) is not None}


def validate_local_docker_env(environ: Mapping[str, str] | None = None) -> tuple[bool, str | None, str | None]:
    """Validate that Docker CLI env points to a local daemon rather than an unintended remote host/context.

    Returns (ok, error_message, non_default_context).
    """
    source = os.environ if environ is None else environ
    docker_host = source.get("DOCKER_HOST", "").strip()
    if docker_host:
        if "\0" in docker_host or any(ch.isspace() for ch in docker_host):
            return False, "DOCKER_HOST contains invalid whitespace or NUL characters.", None
        if not docker_host.startswith("unix://"):
            return False, f"Only local unix:// Docker daemon is permitted (got DOCKER_HOST={docker_host!r}).", None

    docker_context = source.get("DOCKER_CONTEXT", "").strip()
    if docker_context:
        if "\0" in docker_context or any(ch.isspace() for ch in docker_context):
            return False, "DOCKER_CONTEXT contains invalid whitespace or NUL characters.", None
        return True, None, None if docker_context == "default" else docker_context

    if not docker_host:
        config_dir = source.get("DOCKER_CONFIG", "").strip()
        home_dir = source.get("HOME", "").strip()
        config_path = (
            Path(config_dir) / "config.json"
            if config_dir
            else (Path(home_dir) / ".docker" / "config.json" if home_dir else None)
        )
        if config_path is not None and config_path.is_file():
            try:
                config_data = json.loads(config_path.read_text(encoding="utf-8"))
            except OSError, ValueError:
                return False, "Failed to read Docker client configuration.", None
            if isinstance(config_data, dict):
                current_ctx = config_data.get("currentContext")
                if isinstance(current_ctx, str) and current_ctx.strip() and current_ctx.strip() != "default":
                    return True, None, current_ctx.strip()

    return True, None, None


@dataclass(frozen=True)
class SandboxConfig:
    """Trusted operator configuration for the Docker sandbox."""

    workspace_id: str
    workspace_path: Path
    shell: ShellProfile = DEFAULT_SHELL
    image: str = DEFAULT_IMAGE

    def build_runner(self, *, docker_bin: str = "docker") -> DockerSandboxRunner:
        return DockerSandboxRunner(
            {self.workspace_id: self.workspace_path},
            image=self.image,
            docker_bin=docker_bin,
            shell=self.shell,
        )


def load_sandbox_config(
    environ: Mapping[str, str] | None = None,
    *,
    workspace_id: str,
    project_root: Path | None = None,
) -> SandboxConfig:
    """Load and validate sandbox configuration from operator environment variables."""
    source = os.environ if environ is None else environ
    raw_workspace = source.get("ASSISTANT_WORKSPACE_PATH", "").strip()
    if not raw_workspace:
        raise ValueError("Set ASSISTANT_WORKSPACE_PATH to an existing dedicated workspace directory.")

    workspace_path = validate_workspace_path(raw_workspace, project_root=project_root)

    raw_shell = source.get("ASSISTANT_SHELL", DEFAULT_SHELL).strip().lower()
    if raw_shell not in ("bash", "pwsh"):
        raise ValueError("ASSISTANT_SHELL must be 'bash' or 'pwsh'.")

    image = source.get("ASSISTANT_SANDBOX_IMAGE", DEFAULT_IMAGE).strip()
    if not image or "\0" in image or any(ch.isspace() for ch in image):
        raise ValueError("ASSISTANT_SANDBOX_IMAGE must be a non-empty image reference without whitespace.")

    return SandboxConfig(
        workspace_id=workspace_id,
        workspace_path=workspace_path,
        shell=cast(ShellProfile, raw_shell),
        image=image,
    )


def _csv_quote_mount_field(key: str, value: str) -> str:
    field = f"{key}={value}"
    if "," in field or '"' in field:
        return '"' + field.replace('"', '""') + '"'
    return field


def _unlink_workspace_temp(workspace_path: Path, rel_file_path: object, temp_name: str) -> None:
    """Remove an invocation-specific temp file safely inside workspace_path without following symlinks."""
    if (
        not temp_name.startswith(".barmaley_tmp_")
        or "/" in temp_name
        or "\\" in temp_name
        or "\0" in temp_name
        or temp_name in (".", "..")
    ):
        return
    if not isinstance(rel_file_path, str) or "\0" in rel_file_path or "\\" in rel_file_path:
        return
    if rel_file_path.startswith("/") or rel_file_path.startswith("~") or _DRIVE_PREFIX_RE.match(rel_file_path):
        return

    parts = [part for part in rel_file_path.split("/") if part not in ("", ".")]
    if not parts or any(part == ".." for part in parts):
        return

    try:
        cur_fd = os.open(workspace_path, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return

    try:
        for part in parts[:-1]:
            try:
                next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except OSError:
                return
            os.close(cur_fd)
            cur_fd = next_fd
        with suppress(OSError):
            os.unlink(temp_name, dir_fd=cur_fd)
    finally:
        os.close(cur_fd)


async def _kill_and_reap(proc: asyncio.subprocess.Process, *, timeout: float = REAP_TIMEOUT_SECONDS) -> None:
    if proc.returncode is None:
        with suppress(ProcessLookupError):
            proc.kill()
        if timeout > 0:
            with suppress(TimeoutError, ProcessLookupError):
                async with asyncio.timeout(timeout):
                    await proc.wait()


async def run_bounded_docker_command(
    argv: list[str],
    *,
    deadline: float,
    env: Mapping[str, str],
    max_bytes: int = _DOCKER_DIAG_MAX_BYTES,
) -> tuple[int | None, str, str, bool]:
    """Run a short Docker management command with bounded streams and absolute deadline.

    Returns (returncode, stdout_text, stderr_text, timed_out).
    """
    loop = asyncio.get_running_loop()
    if loop.time() >= deadline:
        return None, "", "Operation deadline already expired.", True

    try:
        async with asyncio.timeout_at(deadline):
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
    except TimeoutError:
        return None, "", "Timed out starting Docker CLI.", True
    except FileNotFoundError:
        return None, "", f"Docker CLI not found: {argv[0]}", False
    except OSError as exc:
        return None, "", f"Failed to execute Docker CLI: {exc}", False

    assert proc.stdout is not None and proc.stderr is not None
    stdout_buf = bytearray()
    stderr_buf = bytearray()

    async def _drain(stream: asyncio.StreamReader, buf: bytearray) -> None:
        while True:
            chunk = await stream.read(4096)
            if not chunk:
                return
            remaining = max_bytes - len(buf)
            if remaining > 0:
                buf.extend(chunk[:remaining])

    async def _wait_all() -> int:
        await asyncio.gather(_drain(proc.stdout, stdout_buf), _drain(proc.stderr, stderr_buf))  # type: ignore[arg-type]
        return await proc.wait()

    timed_out = False
    returncode: int | None = None
    try:
        if loop.time() >= deadline:
            timed_out = True
        else:
            async with asyncio.timeout_at(deadline):
                returncode = await _wait_all()
    except TimeoutError:
        timed_out = True
    finally:
        if proc.returncode is None:
            reap_budget = min(REAP_TIMEOUT_SECONDS, max(0.0, deadline - loop.time()))
            await _kill_and_reap(proc, timeout=reap_budget)

    stdout_text = stdout_buf.decode("utf-8", errors="replace").replace("\r\n", "\n")
    stderr_text = stderr_buf.decode("utf-8", errors="replace").replace("\r\n", "\n")
    return returncode, stdout_text, stderr_text, timed_out


async def _remove_container_once(
    docker_bin: str, container_name: str, cleanup_deadline: float, env: Mapping[str, str]
) -> tuple[bool, str]:
    rc, stdout_text, stderr_text, timed_out = await run_bounded_docker_command(
        [docker_bin, "rm", "--force", "--volumes", container_name],
        deadline=cleanup_deadline,
        env=env,
    )
    if timed_out:
        return False, "Timed out removing container."
    if rc == 0 and bool(stdout_text.strip()):
        return True, ""
    return False, stderr_text.strip() or f"docker rm exited with {rc}"


async def _container_is_absent(
    docker_bin: str, container_name: str, cleanup_deadline: float, env: Mapping[str, str]
) -> bool:
    rc, _, stderr_text, timed_out = await run_bounded_docker_command(
        [docker_bin, "inspect", "--type=container", "--format", "{{.Id}}", container_name],
        deadline=cleanup_deadline,
        env=env,
    )
    message = stderr_text.strip().removeprefix("Error response from daemon: ").removeprefix("Error: ")
    return not timed_out and rc == 1 and message == f"No such container: {container_name}"


async def cleanup_docker_container(
    docker_bin: str,
    container_name: str,
    proc: asyncio.subprocess.Process | None = None,
    *,
    budget: float = CLEANUP_BUDGET_SECONDS,
    env: Mapping[str, str] | None = None,
    interrupted_create: bool = False,
) -> CleanupResult:
    """Kill any active Docker CLI process and confirm container removal or absence within a bounded budget."""
    loop = asyncio.get_running_loop()
    cleanup_deadline = loop.time() + budget
    safe_env = sanitized_docker_env() if env is None else env

    if proc is not None and proc.returncode is None:
        reap_budget = min(REAP_TIMEOUT_SECONDS, max(0.0, cleanup_deadline - loop.time()))
        await _kill_and_reap(proc, timeout=reap_budget)

    rm_reason = "Cleanup deadline expired."
    delays = (0.0, 0.1, 0.25, 0.5)
    attempt = 0

    while True:
        remaining = cleanup_deadline - loop.time()
        if remaining <= 0:
            break
        delay = delays[min(attempt, len(delays) - 1)]
        attempt += 1
        if delay:
            await asyncio.sleep(min(delay, remaining))
            if loop.time() >= cleanup_deadline:
                break

        removed, rm_reason = await _remove_container_once(docker_bin, container_name, cleanup_deadline, safe_env)
        if removed:
            return CleanupResult(confirmed=True)

        # A lost create response leaves the daemon free to register the name after an absence check.
        if not interrupted_create and await _container_is_absent(
            docker_bin, container_name, cleanup_deadline, safe_env
        ):
            return CleanupResult(confirmed=True)

    if interrupted_create:
        rm_reason = f"Docker create did not confirm completion. {rm_reason}"

    return CleanupResult(confirmed=False, reason=rm_reason)


class DockerSandboxRunner:
    """Execute sandboxed file and shell operations in temporary single-use Docker containers."""

    def __init__(
        self,
        workspaces: Mapping[str, str | Path],
        *,
        image: str = DEFAULT_IMAGE,
        docker_bin: str = "docker",
        max_output_bytes: int = MAX_OUTPUT_BYTES,
        shell: ShellProfile = DEFAULT_SHELL,
        operation_timeout: float = OPERATION_TIMEOUT_SECONDS,
        cleanup_budget: float = CLEANUP_BUDGET_SECONDS,
    ) -> None:
        if not image.strip() or "\0" in image or any(ch.isspace() for ch in image):
            raise ValueError("Sandbox image must be a non-empty reference without whitespace.")
        if not docker_bin.strip() or "\0" in docker_bin:
            raise ValueError("Docker binary path must be non-empty.")
        if max_output_bytes <= 0:
            raise ValueError("max_output_bytes must be positive.")
        if shell not in ("bash", "pwsh"):
            raise ValueError("shell must be 'bash' or 'pwsh'.")
        if not isfinite(operation_timeout) or operation_timeout <= 0:
            raise ValueError("operation_timeout must be finite and positive.")
        if not isfinite(cleanup_budget) or cleanup_budget <= 0:
            raise ValueError("cleanup_budget must be finite and positive.")

        resolved: dict[str, Path] = {}
        for workspace_id, raw_path in workspaces.items():
            if not workspace_id.strip() or "\0" in workspace_id:
                raise ValueError("Workspace IDs must be non-empty text.")
            resolved[workspace_id] = Path(raw_path).resolve()

        self._workspaces = resolved
        self._image = image
        self._docker_bin = docker_bin
        self._max_output_bytes = max_output_bytes
        self._shell: ShellProfile = shell
        self._operation_timeout = operation_timeout
        self._cleanup_budget = cleanup_budget
        self._blocked = False
        self._blocked_reason: str | None = None

    @property
    def shell(self) -> ShellProfile:
        return self._shell

    @property
    def image(self) -> str:
        return self._image

    @property
    def is_blocked(self) -> bool:
        return self._blocked

    @property
    def blocked_reason(self) -> str | None:
        return self._blocked_reason

    async def verify_ready(self, *, deadline: float | None = None) -> str:
        """Verify local Docker daemon, local image availability, and absence of leftover sandbox containers."""
        if self._blocked:
            raise SandboxUnavailableError(self._blocked_reason or "Sandbox runtime is blocked.")

        loop = asyncio.get_running_loop()
        effective_deadline = loop.time() + self._operation_timeout if deadline is None else deadline
        docker_env = sanitized_docker_env()

        env_ok, env_err, _ = validate_local_docker_env()
        if not env_ok:
            raise SandboxUnavailableError(env_err or "Docker client environment is invalid.")

        if not docker_env.get("DOCKER_HOST"):
            ctx_rc, ctx_out, ctx_err, ctx_to = await run_bounded_docker_command(
                [self._docker_bin, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
                deadline=effective_deadline,
                env=docker_env,
            )
            if ctx_to or ctx_rc != 0:
                raise SandboxUnavailableError(ctx_err.strip() or "Failed to inspect local Docker context.")
            endpoint = ctx_out.strip()
            if not endpoint.startswith("unix://"):
                raise SandboxUnavailableError(f"Only local unix:// Docker daemon is permitted (got {endpoint!r}).")

        img_rc, img_out, img_err, img_to = await run_bounded_docker_command(
            [self._docker_bin, "image", "inspect", "--format", "{{.Id}}", self._image],
            deadline=effective_deadline,
            env=docker_env,
        )
        if img_to or img_rc != 0 or not img_out.strip():
            raise SandboxUnavailableError(
                img_err.strip() or f"Local sandbox image {self._image!r} is missing or daemon is unavailable."
            )
        image_id = img_out.strip()

        ps_rc, ps_out, ps_err, ps_to = await run_bounded_docker_command(
            [self._docker_bin, "ps", "--all", "--filter", f"label={SANDBOX_LABEL}", "--format", "{{.Names}}"],
            deadline=effective_deadline,
            env=docker_env,
        )
        if ps_to or ps_rc != 0:
            raise SandboxUnavailableError(ps_err.strip() or "Failed to inspect existing sandbox containers.")

        leftovers = [name.strip() for name in ps_out.splitlines() if name.strip().startswith(CONTAINER_NAME_PREFIX)]
        if leftovers:
            reason = f"Refusing to start with leftover sandbox containers: {', '.join(leftovers)}"
            self._blocked = True
            self._blocked_reason = reason
            _log.error("sandbox_leftover_containers", extra={"reason": reason})
            raise SandboxUnavailableError(reason)

        return image_id

    async def execute(self, scope: Scope, request: RunSpec, *, deadline: float) -> RunResult:
        if self._blocked:
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=None,
                stdout="",
                stderr=self._blocked_reason or "Sandbox runtime is blocked pending operator cleanup.",
            )

        if scope.target_os != "linux":
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=None,
                stdout="",
                stderr=f"Linux Docker sandbox does not support target OS {scope.target_os!r}.",
            )

        if request.operation not in _SANDBOX_OPERATIONS:
            return RunResult(
                target_os=scope.target_os,
                outcome="runner_error",
                exit_code=None,
                stdout="",
                stderr=f"Unsupported sandbox operation: {request.operation}.",
            )

        workspace_path = self._workspaces.get(scope.workspace)
        if workspace_path is None or not workspace_path.is_dir():
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=None,
                stdout="",
                stderr=f"Workspace {scope.workspace!r} is not configured or does not exist.",
            )

        if has_nested_mounts(workspace_path):
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=None,
                stdout="",
                stderr="Workspace directory contains nested mount points.",
            )

        docker_env = sanitized_docker_env()
        env_ok, env_err, non_default_ctx = validate_local_docker_env()
        if not env_ok:
            return RunResult(
                target_os=scope.target_os,
                outcome="unavailable",
                exit_code=None,
                stdout="",
                stderr=env_err or "Docker client environment is not local.",
            )

        loop = asyncio.get_running_loop()
        if loop.time() >= deadline:
            return RunResult(
                target_os=scope.target_os,
                outcome="timeout",
                exit_code=None,
                stdout="",
                stderr="Execution deadline already expired.",
            )

        effective_deadline = min(deadline, loop.time() + self._operation_timeout)

        if non_default_ctx is not None:
            ctx_rc, ctx_out, ctx_err, ctx_to = await run_bounded_docker_command(
                [self._docker_bin, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
                deadline=effective_deadline,
                env=docker_env,
            )
            if ctx_to:
                return RunResult(
                    target_os=scope.target_os,
                    outcome="timeout",
                    exit_code=None,
                    stdout="",
                    stderr="Timed out verifying Docker context.",
                )
            endpoint = ctx_out.strip()
            if ctx_rc != 0 or not endpoint.startswith("unix://"):
                return RunResult(
                    target_os=scope.target_os,
                    outcome="unavailable",
                    exit_code=None,
                    stdout="",
                    stderr=ctx_err.strip() or f"Docker context {non_default_ctx!r} is not a local unix:// daemon.",
                )

        container_name = f"{CONTAINER_NAME_PREFIX}{uuid4().hex}"
        writable = request.operation == "file_replace"
        temp_name = f".barmaley_tmp_{container_name}" if writable else None

        stdin_result = self._prepare_stdin(request, temp_name=temp_name)
        if isinstance(stdin_result, RunResult):
            return RunResult(
                target_os=scope.target_os,
                outcome=stdin_result.outcome,
                exit_code=None,
                stdout="",
                stderr=stdin_result.stderr,
                truncated=False,
            )
        stdin_bytes = stdin_result

        if loop.time() >= effective_deadline:
            return RunResult(
                target_os=scope.target_os,
                outcome="timeout",
                exit_code=None,
                stdout="",
                stderr="Execution deadline already expired.",
            )

        return await self._run_container(
            scope=scope,
            request=request,
            container_name=container_name,
            workspace_path=workspace_path,
            writable=writable,
            temp_name=temp_name,
            stdin_bytes=stdin_bytes,
            effective_deadline=effective_deadline,
            docker_env=docker_env,
        )

    def _prepare_stdin(self, request: RunSpec, *, temp_name: str | None) -> bytes | RunResult:
        if request.operation == "shell_run":
            try:
                validated = validate_sandbox_payload("shell_run", request.payload)
            except PayloadValidationError as exc:
                outcome: Literal["limit", "runner_error"] = "limit" if exc.code == "input_limit" else "runner_error"
                return RunResult(
                    target_os="linux",
                    outcome=outcome,
                    exit_code=None,
                    stdout="",
                    stderr=str(exc),
                )
            return cast(str, validated["script"]).encode("utf-8")

        if not isinstance(request.payload, dict):
            return RunResult(
                target_os="linux",
                outcome="runner_error",
                exit_code=None,
                stdout="",
                stderr="Request payload must be a JSON object.",
            )

        envelope: dict[str, object] = {"operation": request.operation, "payload": request.payload}
        if temp_name is not None:
            envelope["temp_name"] = temp_name

        try:
            stdin_bytes = json.dumps(envelope, ensure_ascii=False, allow_nan=False).encode("utf-8")
        except (TypeError, ValueError) as exc:
            return RunResult(
                target_os="linux",
                outcome="runner_error",
                exit_code=None,
                stdout="",
                stderr=f"Failed to serialize request payload: {exc}",
            )

        if len(stdin_bytes) > MAX_REQUEST_BYTES:
            return RunResult(
                target_os="linux",
                outcome="limit",
                exit_code=None,
                stdout="",
                stderr=f"Request payload exceeds maximum wire size of {MAX_REQUEST_BYTES} bytes.",
            )

        return stdin_bytes

    async def _run_container(
        self,
        *,
        scope: Scope,
        request: RunSpec,
        container_name: str,
        workspace_path: Path,
        writable: bool,
        temp_name: str | None,
        stdin_bytes: bytes,
        effective_deadline: float,
        docker_env: dict[str, str],
    ) -> RunResult:
        create_cmd = self._build_create_command(
            container_name, workspace_path, operation=request.operation, writable=writable
        )

        loop = asyncio.get_running_loop()
        active_proc: asyncio.subprocess.Process | None = None
        needs_cleanup = True
        create_interrupted = True
        cleanup_failed = False
        stdout_buf = bytearray()
        stderr_buf = bytearray()
        limit_event = asyncio.Event()
        outcome: Literal["exited", "timeout", "limit", "unavailable", "runner_error"] = "runner_error"
        exit_code: int | None = None
        diagnostic = ""

        try:
            create_rc, _, create_err, create_timed_out = await run_bounded_docker_command(
                create_cmd, deadline=effective_deadline, env=docker_env
            )
            if create_timed_out:
                raise TimeoutError
            if create_rc is None:
                # The CLI could not be spawned.
                needs_cleanup = False
                outcome = "unavailable"
                diagnostic = create_err
            elif create_rc != 0:
                # Only a daemon response establishes that the create request finished.
                create_interrupted = not (
                    create_rc > 0 and create_err.lstrip().startswith("Error response from daemon:")
                )
                outcome = "unavailable"
                diagnostic = create_err.strip() or f"docker create failed with exit code {create_rc}."
            else:
                create_interrupted = False
                if loop.time() >= effective_deadline:
                    raise TimeoutError

                async with asyncio.timeout_at(effective_deadline):
                    active_proc = await asyncio.create_subprocess_exec(
                        self._docker_bin,
                        "start",
                        "--attach",
                        "--interactive",
                        container_name,
                        stdin=asyncio.subprocess.PIPE,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                        env=docker_env,
                    )
                    stdin, stdout, stderr = active_proc.stdin, active_proc.stdout, active_proc.stderr
                    assert stdin is not None and stdout is not None and stderr is not None

                    io_tasks = (
                        asyncio.create_task(self._write_stdin(stdin, stdin_bytes)),
                        asyncio.create_task(self._read_stream(stdout, stdout_buf, stderr_buf, limit_event)),
                        asyncio.create_task(self._read_stream(stderr, stderr_buf, stdout_buf, limit_event)),
                        asyncio.create_task(active_proc.wait()),
                    )
                    io_done = asyncio.gather(*io_tasks)
                    limit_task = asyncio.create_task(limit_event.wait())
                    waiters: tuple[asyncio.Future[Any], ...] = (io_done, limit_task)
                    try:
                        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
                        if not limit_event.is_set():
                            await io_done
                    finally:
                        for task in (*io_tasks, limit_task):
                            task.cancel()
                        await asyncio.gather(io_done, *io_tasks, limit_task, return_exceptions=True)

                if not limit_event.is_set():
                    inspect_deadline = min(effective_deadline, loop.time() + INSPECT_TIMEOUT_SECONDS)
                    inspect_rc, inspect_out, inspect_err, inspect_timed_out = await run_bounded_docker_command(
                        [
                            self._docker_bin,
                            "inspect",
                            "--type=container",
                            "--format",
                            "{{json .State}}",
                            container_name,
                        ],
                        deadline=inspect_deadline,
                        env=docker_env,
                    )
                    if inspect_timed_out and loop.time() >= effective_deadline:
                        raise TimeoutError

                    if inspect_rc != 0 or inspect_timed_out:
                        diagnostic = inspect_err.strip() or "Failed to inspect container state."
                    else:
                        state = self._parse_container_state(inspect_out)
                        if state == "oom":
                            outcome = "limit"
                            diagnostic = "Container exceeded memory limit (OOMKilled)."
                        elif state == "never_started":
                            outcome = "unavailable"
                            diagnostic = "Container failed to start."
                        elif state is None:
                            diagnostic = "Malformed or unconfirmed container state from docker inspect."
                        else:
                            outcome = "exited"
                            exit_code = state
        except TimeoutError:
            outcome = "timeout"
            diagnostic = "Container execution timed out."
        except FileNotFoundError:
            outcome = "unavailable"
            diagnostic = f"Docker CLI not found: {self._docker_bin}"
        except OSError as exc:
            outcome = "runner_error"
            diagnostic = f"Failed to execute container: {exc}"
        finally:
            if needs_cleanup:
                cleanup_task = asyncio.create_task(
                    cleanup_docker_container(
                        self._docker_bin,
                        container_name,
                        active_proc,
                        budget=self._cleanup_budget,
                        env=docker_env,
                        interrupted_create=create_interrupted,
                    )
                )
                cancelled_during_cleanup = False
                while not cleanup_task.done():
                    try:
                        await asyncio.shield(cleanup_task)
                    except asyncio.CancelledError:
                        cancelled_during_cleanup = True

                cleanup_result = cleanup_task.result()
                cleanup_failed = not cleanup_result.confirmed
                if cleanup_failed:
                    reason = f"Cleanup unconfirmed for container {container_name}: {cleanup_result.reason}"
                    self._blocked = True
                    self._blocked_reason = reason
                    _log.error("sandbox_cleanup_unconfirmed", extra={"reason": reason})
                elif temp_name is not None and exit_code != 0:
                    _unlink_workspace_temp(workspace_path, request.payload.get("path"), temp_name)

                if cancelled_during_cleanup:
                    raise asyncio.CancelledError

        if cleanup_failed:
            return RunResult(
                target_os=scope.target_os,
                outcome="runner_error",
                exit_code=None,
                stdout="",
                stderr=self._blocked_reason or "Container cleanup could not be confirmed.",
            )

        truncated = limit_event.is_set()
        return RunResult(
            target_os=scope.target_os,
            outcome="limit" if truncated else outcome,
            exit_code=exit_code,
            stdout=stdout_buf.decode("utf-8", errors="replace").replace("\r\n", "\n"),
            stderr=stderr_buf.decode("utf-8", errors="replace").replace("\r\n", "\n") or diagnostic,
            truncated=truncated,
        )

    @staticmethod
    def _parse_container_state(raw_json: str) -> int | Literal["oom", "never_started"] | None:
        try:
            state = json.loads(raw_json)
        except ValueError:
            return None
        if not isinstance(state, dict):
            return None

        if state.get("OOMKilled") is True:
            return "oom"

        status = state.get("Status")
        started_at = state.get("StartedAt")
        if state.get("Running") is not False or not isinstance(started_at, str) or not started_at:
            return None

        if started_at.startswith("0001-01-01"):
            return "never_started" if status == "created" else None
        if status != "exited":
            return None

        error_text = state.get("Error")
        if isinstance(error_text, str) and error_text.strip():
            return None

        exit_code = state.get("ExitCode")
        if isinstance(exit_code, bool) or not isinstance(exit_code, int):
            return None
        return exit_code

    def _build_create_command(
        self,
        container_name: str,
        workspace_path: Path,
        *,
        operation: SandboxOperation,
        writable: bool,
    ) -> list[str]:
        uid = os.getuid()
        gid = os.getgid()
        user_spec = f"{uid}:{gid}" if uid != 0 and gid != 0 else "1000:1000"

        src_field = _csv_quote_mount_field("src", str(workspace_path))
        mount_spec = f"type=bind,{src_field},dst={CONTAINER_WORKSPACE}"
        if not writable:
            mount_spec += ",readonly,bind-propagation=rprivate,bind-recursive=readonly"

        cmd = [
            self._docker_bin,
            "create",
            "--interactive",
            "--init",
            f"--name={container_name}",
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges:true",
            f"--user={user_spec}",
            f"--cpus={CPU_LIMIT}",
            f"--memory={MEMORY_LIMIT}",
            f"--memory-swap={MEMORY_LIMIT}",
            f"--pids-limit={PIDS_LIMIT}",
            f"--tmpfs={TMPFS_SPEC}",
            f"--shm-size={SHM_SIZE_LIMIT}",
            "--log-driver=none",
            "--pull=never",
            "--no-healthcheck",
            f"--label={SANDBOX_LABEL}",
            f"--mount={mount_spec}",
            "--workdir",
            CONTAINER_WORKSPACE,
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
        ]

        for proxy_var in PROXY_ENV_VARS:
            cmd.extend(["-e", f"{proxy_var}="])

        if operation == "shell_run" and self._shell == "pwsh":
            cmd.extend(["-e", "POWERSHELL_TELEMETRY_OPTOUT=1", "-e", "NO_COLOR=1"])

        cmd.extend(["-e", "PYTHONDONTWRITEBYTECODE=1", self._image, "python3", "-I"])
        if operation == "shell_run":
            cmd.extend([SHELL_HELPER_PATH, self._shell])
        else:
            cmd.append(HELPER_PATH)

        return cmd

    @staticmethod
    async def _write_stdin(stdin: asyncio.StreamWriter, data: bytes) -> None:
        try:
            stdin.write(data)
            await stdin.drain()
        except BrokenPipeError, ConnectionResetError:
            pass
        finally:
            stdin.close()

        with suppress(OSError):
            await stdin.wait_closed()

    async def _read_stream(
        self,
        stream: asyncio.StreamReader,
        buf: bytearray,
        other_buf: bytearray,
        limit_event: asyncio.Event,
    ) -> None:
        while True:
            chunk = await stream.read(8192)
            if not chunk or limit_event.is_set():
                return
            remaining = self._max_output_bytes - (len(buf) + len(other_buf))
            if len(chunk) > remaining:
                if remaining > 0:
                    buf.extend(chunk[:remaining])
                limit_event.set()
                return
            buf.extend(chunk)
