import logging
import re
from dataclasses import dataclass
from typing import override

import yaml
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from assistant.domain.errors import AssistantError, FatalExecutionError, ProtocolError, UnavailableError
from assistant.domain.extensions import ExtensionState, Instruction, Skill
from assistant.domain.identity import Scope
from assistant.domain.json import Json, Object
from assistant.domain.time import Deadline
from assistant.domain.tools import OperationResult, WorkspaceRequest
from assistant.extensions.unavailable import UnavailableExtensions
from assistant.tools.catalog import relative_path
from assistant.tools.ports import WorkspaceBackend

_log = logging.getLogger(__name__)
_VERSION_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_SKILL_NAME_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_MAX_INSTRUCTION_BYTES = 262144
_MAX_SKILL_BYTES = 262144
_MAX_SKILL_DESCRIPTION = 1024
_SKILLS_ROOT = ".agents/skills"


@dataclass(frozen=True, slots=True)
class _ReadPolicy:
    max_bytes: int
    too_large_code: str
    missing_code: str | None = None


class WorkspaceExtensions(UnavailableExtensions):
    def __init__(self, workspace: WorkspaceBackend) -> None:
        self._workspace = workspace

    @property
    @override
    def skills_available(self) -> bool:
        return self._workspace.available

    @override
    async def begin(self, scope: Scope, *, deadline: Deadline) -> ExtensionState:
        state = ExtensionState()
        if not self._workspace.available:
            _log.warning("workspace_extensions_unavailable")
            return state

        await self._load_area(scope, ".", state, deadline=deadline)
        await self._discover_skills(scope, state, deadline=deadline)
        return state

    @override
    async def ensure_instructions(
        self, scope: Scope, path: str, state: ExtensionState, *, is_directory: bool, deadline: Deadline
    ) -> bool:
        if not self._workspace.available:
            return False

        normalized = relative_path(path, allow_root=True)
        parts = [] if normalized == "." else normalized.split("/")
        if not is_directory and parts:
            parts.pop()

        areas = ["."]
        current: list[str] = []
        for part in parts:
            current.append(part)
            areas.append("/".join(current))

        changed = False
        for area in areas:
            changed = await self._load_area(scope, area, state, deadline=deadline) or changed
        return changed

    async def _load_area(self, scope: Scope, area: str, state: ExtensionState, *, deadline: Deadline) -> bool:
        if area in state.explored_areas:
            return False

        path = "AGENTS.md" if area == "." else f"{area}/AGENTS.md"
        document = await self._read_document(
            scope,
            path,
            deadline=deadline,
            policy=_ReadPolicy(_MAX_INSTRUCTION_BYTES, "instructions_too_large"),
        )
        state.explored_areas.add(area)
        if document is None:
            return False

        text, version = document
        state.instructions[path] = Instruction(path, area, text, version)
        return True

    async def _discover_skills(self, scope: Scope, state: ExtensionState, *, deadline: Deadline) -> None:
        result = await self._skill_listing(scope, deadline=deadline)
        if result is None:
            return
        for name, path in _skill_candidates(result):
            await self._publish_skill(scope, name, path, state, deadline=deadline)

    async def _skill_listing(self, scope: Scope, *, deadline: Deadline) -> OperationResult | None:
        try:
            result = await self._workspace.execute(
                scope,
                WorkspaceRequest("file_tree", {"path": _SKILLS_ROOT, "max_depth": 2, "max_entries": 2000}),
                deadline=deadline,
            )
            self._check_cleanup(result)
        except FatalExecutionError:
            raise
        except AssistantError as exc:
            _log.warning("skill_discovery_unavailable", extra={"reason": exc.failure.code})
            return None

        if result.status == "failed" and result.content.get("code") == "not_found":
            return None
        if result.status != "ok":
            _log.warning("skill_discovery_unavailable", extra={"reason": result.content.get("code", "failed")})
            return None
        return result

    async def _publish_skill(
        self, scope: Scope, name: str, path: str, state: ExtensionState, *, deadline: Deadline
    ) -> None:
        try:
            document = await self._read_document(
                scope,
                path,
                deadline=deadline,
                policy=_ReadPolicy(_MAX_SKILL_BYTES, "skill_too_large"),
            )
            if document is None:
                return
            text, version = document
            skill_name, description, _ = _parse_skill(text, name)
        except FatalExecutionError:
            raise
        except (AssistantError, ValueError) as exc:
            reason = exc.failure.code if isinstance(exc, AssistantError) else type(exc).__name__
            _log.warning("skill_not_published", extra={"path": path, "reason": reason})
            return

        state.skills[skill_name] = Skill(skill_name, description, path, version)

    @override
    async def load_skill(self, scope: Scope, name: str, state: ExtensionState, *, deadline: Deadline) -> Object:
        skill = state.skills.get(name)
        if skill is None:
            msg = "skill_unavailable"
            raise UnavailableError(msg, "Skill was not discovered for this turn")
        if name in state.active_skills:
            return {"name": name, "activated": True, "already_active": True}

        document = await self._read_document(
            scope,
            skill.path,
            deadline=deadline,
            policy=_ReadPolicy(_MAX_SKILL_BYTES, "skill_too_large", "skill_unavailable"),
        )
        if document is None:
            msg = "invalid_helper_result"
            raise ProtocolError(msg, "Workspace did not return the required skill document")
        text, version = document
        if version != skill.version:
            msg = "skill_changed"
            raise UnavailableError(msg, "Skill changed after discovery; activate it in a new turn")
        try:
            loaded_name, description, instructions = _parse_skill(text, name)
        except ValueError as exc:
            msg = "skill_invalid"
            raise UnavailableError(msg, "Skill metadata or instructions are invalid") from exc
        if loaded_name != skill.name or description != skill.description:
            msg = "skill_changed"
            raise UnavailableError(msg, "Skill metadata changed after discovery")

        state.active_skills[name] = Instruction(skill.path, "this Turn", instructions, version)
        return {"name": name, "activated": True}

    async def _read_document(
        self,
        scope: Scope,
        path: str,
        *,
        deadline: Deadline,
        policy: _ReadPolicy,
    ) -> tuple[str, str] | None:
        result = await self._workspace.execute(
            scope,
            WorkspaceRequest(
                "file_read",
                {"path": path, "start_line": 1, "max_lines": 2000, "max_bytes": policy.max_bytes},
            ),
            deadline=deadline,
        )
        self._check_cleanup(result)

        code = result.content.get("code")
        if result.status == "failed" and code == "not_found":
            if policy.missing_code is None:
                return None
            raise UnavailableError(policy.missing_code, "Skill disappeared after discovery")
        if result.status != "ok":
            message = result.content.get("message")
            error_code = code if isinstance(code, str) else "extension_read_failed"
            error_message = message if isinstance(message, str) else "Could not read workspace extension"
            raise AssistantError(error_code, error_message)

        content = result.content
        text, version = content.get("content"), content.get("version")
        if (
            content.get("path") != path
            or not isinstance(text, str)
            or not isinstance(version, str)
            or _VERSION_RE.fullmatch(version) is None
            or not isinstance(content.get("truncated"), bool)
        ):
            msg = "invalid_helper_result"
            raise ProtocolError(msg, "Workspace returned an invalid extension document")
        is_truncated = content.get("truncated")
        if result.truncated or is_truncated is True or len(text.encode("utf-8")) > policy.max_bytes:
            message = "Workspace extension exceeds the supported read limit"
            raise AssistantError(policy.too_large_code, message)

        return text, version

    @staticmethod
    def _check_cleanup(result: OperationResult) -> None:
        if result.cleanup == "unconfirmed":
            msg = "cleanup_unconfirmed"
            raise FatalExecutionError(msg, "Workspace cleanup was not confirmed")
        if result.status == "unavailable":
            message = result.content.get("message")
            msg = "workspace_unavailable"
            raise UnavailableError(msg, message if isinstance(message, str) else "Workspace is unavailable")


def _parse_skill(text: str, directory_name: str) -> tuple[str, str, str]:
    if len(text.encode("utf-8")) > _MAX_SKILL_BYTES:
        msg = "Skill exceeds the supported size"
        raise ValueError(msg)

    lines = text.splitlines(keepends=True)
    if not _has_frontmatter(lines):
        msg = "SKILL.md must start with YAML frontmatter"
        raise ValueError(msg)
    end = _frontmatter_end(lines)
    if end is None:
        msg = "SKILL.md YAML frontmatter is not closed"
        raise ValueError(msg)

    try:
        metadata = _load_skill_frontmatter("".join(lines[1:end]))
    except TypeError as exc:
        msg = "SKILL.md frontmatter must be a mapping with string keys"
        raise ValueError(msg) from exc
    name, description = _validate_skill_metadata(metadata, directory_name)
    instructions = "".join(lines[end + 1 :]).lstrip("\r\n")
    if not instructions.strip():
        msg = "SKILL.md instructions must not be empty"
        raise ValueError(msg)
    return name, description, instructions


def _has_frontmatter(lines: list[str]) -> bool:
    return bool(lines) and lines[0].strip() == "---"


def _frontmatter_end(lines: list[str]) -> int | None:
    return next((index for index, line in enumerate(lines[1:], start=1) if line.strip() == "---"), None)


def _load_skill_frontmatter(frontmatter: str) -> dict[str, object]:
    try:
        node = yaml.compose(frontmatter, Loader=yaml.SafeLoader)
        metadata_value: object = yaml.safe_load(frontmatter)
    except yaml.YAMLError as exc:
        msg = "SKILL.md contains invalid YAML frontmatter"
        raise ValueError(msg) from exc
    if not isinstance(node, MappingNode) or not isinstance(metadata_value, dict):
        msg = "SKILL.md frontmatter must be a mapping"
        raise TypeError(msg)

    _validate_yaml_node(node, set())
    parsed: dict[str, object] = {}
    for key, value in metadata_value.items():
        if not isinstance(key, str):
            msg = "SKILL.md frontmatter keys must be strings"
            raise TypeError(msg)
        parsed[key] = value
    return parsed


def _validate_skill_metadata(metadata_value: dict[str, object], directory_name: str) -> tuple[str, str]:
    allowed_fields = {"name", "description", "license", "compatibility", "metadata", "allowed-tools"}
    if metadata_value.keys() - allowed_fields:
        msg = "SKILL.md contains unsupported frontmatter fields"
        raise ValueError(msg)

    name = metadata_value.get("name")
    description = metadata_value.get("description")
    if not isinstance(name, str) or len(name) > 64 or _SKILL_NAME_RE.fullmatch(name) is None or name != directory_name:
        msg = "Skill name must be valid and match its directory"
        raise ValueError(msg)
    if not isinstance(description, str) or not description.strip() or len(description) > _MAX_SKILL_DESCRIPTION:
        msg = "Skill description must be nonempty and at most 1024 characters"
        raise ValueError(msg)

    _validate_optional_skill_metadata(metadata_value)
    return name, description


def _validate_optional_skill_metadata(metadata_value: dict[str, object]) -> None:
    for field in ("license", "compatibility", "allowed-tools"):
        value = metadata_value.get(field)
        if field in metadata_value and (not isinstance(value, str) or len(value) > 1024):
            msg = f"Skill {field} must be a string of at most 1024 characters"
            raise ValueError(msg)
    metadata = metadata_value.get("metadata")
    if "metadata" in metadata_value and (
        not isinstance(metadata, dict)
        or any(not isinstance(key, str) or not isinstance(value, str) for key, value in metadata.items())
    ):
        msg = "Skill metadata must be a mapping of strings"
        raise ValueError(msg)


def _skill_candidates(result: OperationResult) -> tuple[tuple[str, str], ...]:
    content = result.content
    entries = content.get("entries")
    if content.get("root") != _SKILLS_ROOT or not isinstance(entries, list):
        _log.warning("skill_discovery_invalid_tree")
        return ()
    if result.truncated or content.get("truncated") is not False:
        _log.warning("skill_discovery_truncated")
        return ()

    directories: set[str] = set()
    skill_files: set[str] = set()
    for entry in entries:
        candidate = _skill_tree_entry(entry)
        if candidate is None:
            continue
        name, is_skill_file = candidate
        if is_skill_file:
            skill_files.add(name)
        else:
            directories.add(name)

    candidates: list[tuple[str, str]] = []
    for name in sorted(directories & skill_files):
        if _SKILL_NAME_RE.fullmatch(name) is None or len(name) > 64:
            _log.warning("skill_not_published", extra={"path": f"{_SKILLS_ROOT}/{name}", "reason": "invalid_name"})
            continue
        candidates.append((name, f"{_SKILLS_ROOT}/{name}/SKILL.md"))
    return tuple(candidates)


def _skill_tree_entry(entry: Json) -> tuple[str, bool] | None:
    if not isinstance(entry, dict):
        return None
    path, kind = entry.get("path"), entry.get("type")
    if not isinstance(path, str) or not isinstance(kind, str):
        return None
    try:
        parts = relative_path(path, allow_root=False).split("/")
    except ValueError:
        return None
    if len(parts) == 3 and parts[:2] == [".agents", "skills"] and kind == "dir":
        return parts[2], False
    if len(parts) == 4 and parts[:2] == [".agents", "skills"] and parts[3] == "SKILL.md" and kind == "file":
        return parts[2], True
    return None


def _validate_yaml_node(node: Node, visited: set[int]) -> None:
    if id(node) in visited:
        return
    visited.add(id(node))

    if isinstance(node, MappingNode):
        keys: set[str] = set()
        for key_node, value_node in node.value:
            if not isinstance(key_node, ScalarNode) or key_node.tag != "tag:yaml.org,2002:str":
                msg = "Skill frontmatter mapping keys must be strings"
                raise ValueError(msg)
            if key_node.value in keys:
                msg = "Skill frontmatter contains a duplicate key"
                raise ValueError(msg)
            keys.add(key_node.value)
            _validate_yaml_node(value_node, visited)
    elif isinstance(node, SequenceNode):
        for child in node.value:
            _validate_yaml_node(child, visited)
