import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from assistant.domain.identity import Grant
from assistant.domain.json import Json, Object, encode_json, object_value, parse_json, text_value

type Kind = Literal["string", "integer", "boolean"]
type Normalizer = Callable[[Object], Object]
type ArgumentValidator = Callable[[str], Object]


@dataclass(frozen=True, slots=True)
class Parameter:
    name: str
    kind: Kind
    required: bool = True
    default: Json = None
    minimum: int | None = None
    maximum: int | None = None
    min_length: int | None = None
    max_bytes: int | None = None
    pattern: str | None = None

    def schema(self) -> Object:
        result: Object = {"type": self.kind}
        if not self.required:
            result["default"] = self.default
        if self.minimum is not None:
            result["minimum"] = self.minimum
        if self.maximum is not None:
            result["maximum"] = self.maximum
        if self.min_length is not None:
            result["minLength"] = self.min_length
        if self.max_bytes is not None:
            result["maxLength"] = self.max_bytes
            result["description"] = f"UTF-8 byte limit: {self.max_bytes}"
        if self.pattern is not None:
            result["pattern"] = self.pattern

        return result

    def validate(self, value: Json) -> Json:
        if self.kind == "integer":
            if isinstance(value, bool) or not isinstance(value, int):
                msg = f"{self.name} must be an integer"
                raise ValueError(msg)
            if (self.minimum is not None and value < self.minimum) or (
                self.maximum is not None and value > self.maximum
            ):
                msg = f"{self.name} is outside the allowed range"
                raise ValueError(msg)
        elif self.kind == "boolean":
            if not isinstance(value, bool):
                msg = f"{self.name} must be boolean"
                raise ValueError(msg)
        elif not isinstance(value, str):
            msg = f"{self.name} must be a string"
            raise ValueError(msg)
        else:
            text_value(value)
            if self.min_length is not None and len(value) < self.min_length:
                msg = f"{self.name} is too short"
                raise ValueError(msg)
            if self.max_bytes is not None and len(value.encode("utf-8")) > self.max_bytes:
                msg = f"{self.name} exceeds byte limit"
                raise ValueError(msg)
            if self.pattern is not None and re.fullmatch(self.pattern, value) is None:
                msg = f"{self.name} does not match the required format"
                raise ValueError(msg)

        return value


def relative_path(value: str, *, allow_root: bool) -> str:
    text_value(value)
    if len(value.encode("utf-8")) > 4096 or not value or value.startswith(("/", "~")) or "\\" in value:
        msg = "Invalid workspace-relative path"
        raise ValueError(msg)
    if re.match(r"^[A-Za-z]:", value):
        msg = "Drive-prefixed path is forbidden"
        raise ValueError(msg)

    parts = [part for part in value.split("/") if part not in {"", "."}]
    if ".." in parts or (not parts and not allow_root):
        msg = "Forbidden workspace path"
        raise ValueError(msg)

    return "/".join(parts) or "."


def string_arg(args: Object, key: str) -> str:
    value = args[key]
    if not isinstance(value, str):
        msg = f"{key} must be a string"
        raise TypeError(msg)

    return value


def _normalize_path(args: Object) -> Object:
    return {**args, "path": relative_path(string_arg(args, "path"), allow_root=False)}


def _normalize_tree(args: Object) -> Object:
    return {**args, "path": relative_path(string_arg(args, "path"), allow_root=True)}


def _normalize_shell(args: Object) -> Object:
    if not string_arg(args, "script").strip():
        msg = "Script must not be blank"
        raise ValueError(msg)

    return args


@dataclass(frozen=True, slots=True)
class ToolDefinition:
    name: str
    description: str
    parameters: tuple[Parameter, ...]
    grant: Grant | None = None
    approval: bool = False
    normalize: Normalizer | None = None
    max_argument_bytes: int = 65536
    argument_schema: Object | None = None
    argument_validator: ArgumentValidator | None = None

    def __post_init__(self) -> None:
        if (self.argument_schema is None) != (self.argument_validator is None):
            msg = "Custom argument schemas require a matching validator"
            raise ValueError(msg)
        if self.argument_schema is not None and self.parameters:
            msg = "Custom argument schemas cannot be combined with catalog parameters"
            raise ValueError(msg)

    def schema(self) -> Object:
        if self.argument_schema is not None:
            parameters = self.argument_schema
        else:
            properties: Object = {parameter.name: parameter.schema() for parameter in self.parameters}
            required: list[Json] = [parameter.name for parameter in self.parameters if parameter.required]
            parameters = {
                "type": "object",
                "properties": properties,
                "required": required,
                "additionalProperties": False,
            }

        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": parameters,
            },
        }

    def validate(self, raw: str) -> Object:
        if self.argument_validator is not None:
            if len(raw.encode("utf-8")) > self.max_argument_bytes:
                msg = "Tool arguments exceed byte limit"
                raise ValueError(msg)
            normalized = self.argument_validator(raw)
            if len(encode_json(normalized).encode("utf-8")) > self.max_argument_bytes:
                msg = "Normalized arguments exceed byte limit"
                raise ValueError(msg)
            return normalized

        args = object_value(parse_json(raw, max_bytes=self.max_argument_bytes))
        if args.keys() - {p.name for p in self.parameters}:
            msg = "Unknown tool arguments"
            raise ValueError(msg)

        normalized: Object = {}
        for parameter in self.parameters:
            if parameter.name not in args and parameter.required:
                msg = f"Missing required argument: {parameter.name}"
                raise ValueError(msg)
            normalized[parameter.name] = parameter.validate(args.get(parameter.name, parameter.default))

        if self.normalize is not None:
            normalized = self.normalize(normalized)
        if len(encode_json(normalized).encode("utf-8")) > self.max_argument_bytes:
            msg = "Normalized arguments exceed byte limit"
            raise ValueError(msg)

        return normalized


PATH = Parameter("path", "string", min_length=1, max_bytes=4096)
BUILTINS = (
    ToolDefinition(
        "file_tree",
        "List a workspace directory tree",
        (
            Parameter("path", "string", required=False, default=".", min_length=1, max_bytes=4096),
            Parameter("max_depth", "integer", required=False, default=4, minimum=1, maximum=20),
            Parameter("max_entries", "integer", required=False, default=200, minimum=1, maximum=2000),
        ),
        normalize=_normalize_tree,
    ),
    ToolDefinition(
        "file_read",
        "Read complete UTF-8 lines and file version",
        (
            PATH,
            Parameter("start_line", "integer", required=False, default=1, minimum=1, maximum=10_000_000),
            Parameter("max_lines", "integer", required=False, default=200, minimum=1, maximum=2000),
            Parameter("max_bytes", "integer", required=False, default=65536, minimum=1, maximum=262144),
        ),
        normalize=_normalize_path,
    ),
    ToolDefinition(
        "file_replace",
        "Propose an exact version-checked text replacement",
        (
            PATH,
            Parameter("expected_version", "string", pattern=r"^sha256:[0-9a-f]{64}$", max_bytes=71),
            Parameter("old_text", "string", min_length=1, max_bytes=4 * 1024 * 1024),
            Parameter("new_text", "string", max_bytes=4 * 1024 * 1024),
            Parameter("replace_all", "boolean", required=False, default=False),
        ),
        grant="file.write",
        approval=True,
        normalize=_normalize_path,
        max_argument_bytes=8 * 1024 * 1024,
    ),
    ToolDefinition(
        "shell_run",
        "Run a script in an isolated Linux container with read-only workspace",
        (Parameter("script", "string", min_length=1, max_bytes=32768),),
        grant="shell.execute",
        normalize=_normalize_shell,
    ),
    ToolDefinition(
        "load_skill",
        "Activate a discovered skill for this turn",
        (Parameter("name", "string", min_length=1, max_bytes=64, pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$"),),
    ),
    ToolDefinition("list_reminders", "List upcoming and recent reminders", ()),
    ToolDefinition(
        "create_reminder",
        "Propose a one-time Telegram reminder",
        (
            Parameter("message", "string", min_length=1, max_bytes=12000),
            Parameter("when", "string", min_length=1, max_bytes=80),
            Parameter("timezone", "string", min_length=1, max_bytes=128),
        ),
        grant="reminder.write",
        approval=True,
    ),
    ToolDefinition(
        "cancel_reminder",
        "Propose cancellation of a pending reminder",
        (Parameter("id", "string", pattern=r"^[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$"),),
        grant="reminder.write",
        approval=True,
    ),
)
