from collections.abc import Mapping
from dataclasses import dataclass, field
from math import isfinite
from pathlib import Path
from re import fullmatch
from typing import Literal
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from assistant.agent.context import ContextLimits
from assistant.domain.identity import Authorization, Grant


@dataclass(frozen=True, slots=True)
class GatewaySettings:
    base_url: str
    api_key: str = field(repr=False)
    context: ContextLimits
    embedding_model: str | None = None
    embedding_space: str | None = None


@dataclass(frozen=True, slots=True)
class DockerSettings:
    workspace: Path
    shell: Literal["bash", "pwsh"]
    sandbox_image: str
    mcp_image: str
    cpus: float = 1
    memory_mib: int = 256
    pids: int = 64
    tmp_mib: int = 64
    shm_mib: int = 16
    output_bytes: int = 262144
    timeout: float = 15
    cleanup_timeout: float = 4


@dataclass(frozen=True, slots=True)
class TelegramSettings:
    token: str = field(repr=False)
    user_id: int
    chat_id: int


@dataclass(frozen=True, slots=True)
class Settings:
    owner_id: str
    authorization: Authorization
    timezone: str
    database_url: str = field(repr=False)
    state_dir: Path
    gateway: GatewaySettings
    docker: DockerSettings
    telegram: TelegramSettings | None
    execution_seconds: float
    log_level: str
    otlp_endpoint: str | None
    telegram_configuration_invalid: bool = False
    otlp_configuration_invalid: bool = False


def _required(env: Mapping[str, str], key: str) -> str:
    value = env.get(key, "")
    if not value.strip() or "\0" in value:
        msg = f"Missing or invalid {key}"
        raise ValueError(msg)

    return value


def _positive(env: Mapping[str, str], key: str, default: str) -> float:
    value = float(env.get(key, default))
    if not isfinite(value) or value <= 0:
        msg = f"{key} must be finite and positive"
        raise ValueError(msg)

    return value


def _integer(env: Mapping[str, str], key: str, default: str) -> int:
    value = int(env.get(key, default))
    if value <= 0:
        msg = f"{key} must be a positive integer"
        raise ValueError(msg)

    return value


def _grants(raw: str) -> frozenset[Grant]:
    result: set[Grant] = set()
    for token in raw.split(","):
        grant = token.strip()
        if grant == "file.write":
            result.add("file.write")
        elif grant == "shell.execute":
            result.add("shell.execute")
        elif grant == "reminder.write":
            result.add("reminder.write")
        elif grant:
            msg = "Unknown ASSISTANT_ALLOWED_GRANTS entry"
            raise ValueError(msg)

    return frozenset(result)


class TelegramConfigurationError(ValueError):
    pass


class TracingConfigurationError(ValueError):
    pass


def otlp_traces_endpoint(base_endpoint: str) -> str:
    """Append the OTLP/HTTP traces signal path to a validated base endpoint.

    Returns:
        Full OTLP/HTTP traces endpoint URL.
    """
    cleaned = base_endpoint.rstrip("/")
    return f"{cleaned}/v1/traces"


_UNSUPPORTED_OTLP_ENV_VARS = (
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_EXPORTER_OTLP_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE",
)


def _otlp_endpoint(env: Mapping[str, str]) -> str | None:
    raw = env.get("OTEL_EXPORTER_OTLP_ENDPOINT", "")
    if not raw:
        return None
    if raw != raw.strip() or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        msg = "OTEL_EXPORTER_OTLP_ENDPOINT must not contain whitespace or control characters"
        raise TracingConfigurationError(msg)
    if any(env.get(name) for name in _UNSUPPORTED_OTLP_ENV_VARS):
        msg = "Unsupported ambient OTLP exporter environment variables are configured"
        raise TracingConfigurationError(msg)

    try:
        parsed = urlsplit(raw)
        hostname = parsed.hostname
        username = parsed.username
        password = parsed.password
        port = parsed.port
    except ValueError as exc:
        msg = "OTEL_EXPORTER_OTLP_ENDPOINT must be a valid http(s) URL without credentials"
        raise TracingConfigurationError(msg) from exc

    has_credentials = username is not None or password is not None
    if parsed.scheme not in {"http", "https"} or hostname in {None, ""} or has_credentials:
        msg = "OTEL_EXPORTER_OTLP_ENDPOINT must be a valid http(s) URL without credentials"
        raise TracingConfigurationError(msg)

    if port is not None and not (1 <= port <= 65535):
        msg = "OTEL_EXPORTER_OTLP_ENDPOINT port must be between 1 and 65535"
        raise TracingConfigurationError(msg)

    if parsed.query or parsed.fragment or "?" in raw or "#" in raw:
        msg = "OTEL_EXPORTER_OTLP_ENDPOINT must not contain query or fragment"
        raise TracingConfigurationError(msg)

    normalized_path = parsed.path.rstrip("/")
    if "//" in parsed.path or ".." in parsed.path.split("/") or normalized_path.endswith("/v1/traces"):
        msg = "OTEL_EXPORTER_OTLP_ENDPOINT must be a base OTLP URL without /v1/traces"
        raise TracingConfigurationError(msg)

    return raw.rstrip("/")


def _optional_otlp_endpoint(env: Mapping[str, str], *, tolerate_invalid: bool) -> tuple[str | None, bool]:
    try:
        return _otlp_endpoint(env), False
    except TracingConfigurationError:
        if not tolerate_invalid:
            raise

        return None, True


def _optional_telegram_settings(
    env: Mapping[str, str], *, tolerate_invalid: bool
) -> tuple[TelegramSettings | None, bool]:
    try:
        return _telegram_settings(env), False
    except TelegramConfigurationError:
        if not tolerate_invalid:
            raise

        return None, True


def _telegram_settings(env: Mapping[str, str]) -> TelegramSettings | None:
    token, user, chat = (env.get(name, "") for name in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_USER_ID", "TELEGRAM_CHAT_ID"))
    if not (token or user or chat):
        return None
    if (
        fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token) is None
        or fullmatch(r"[0-9]{1,19}", user) is None
        or fullmatch(r"[0-9]{1,19}", chat) is None
        or not 0 < int(user) < 2**63
        or int(chat) != int(user)
    ):
        msg = "Telegram requires a bot token and one matching positive private chat/user ID"
        raise TelegramConfigurationError(msg)

    return TelegramSettings(token, int(user), int(chat))


def _gateway_settings(env: Mapping[str, str]) -> GatewaySettings:
    base_url = _required(env, "LITELLM_BASE_URL")
    parsed = urlsplit(base_url)
    has_credentials = parsed.username not in {None, ""} or parsed.password not in {None, ""}
    if parsed.scheme not in {"http", "https"} or parsed.hostname in {None, ""} or has_credentials:
        msg = "Invalid LiteLLM endpoint"
        raise ValueError(msg)
    if parsed.query or parsed.fragment or parsed.path.rstrip("/") not in {"", "/v1"}:
        msg = "LiteLLM URL must point to the proxy root or /v1"
        raise ValueError(msg)

    embed_model = env.get("ASSISTANT_EMBEDDING_MODEL") or None
    embed_space = env.get("ASSISTANT_EMBEDDING_SPACE") or None
    if (embed_model is None) != (embed_space is None):
        msg = "Embedding route and space must be configured together"
        raise ValueError(msg)

    context = ContextLimits(
        int(_required(env, "ASSISTANT_CONTEXT_WINDOW")),
        _integer(env, "ASSISTANT_MAX_OUTPUT", "1200"),
        _integer(env, "ASSISTANT_CONTEXT_RESERVE", "512"),
        _integer(env, "ASSISTANT_SUMMARY_OUTPUT", "1024"),
    )
    return GatewaySettings(base_url, _required(env, "LITELLM_API_KEY"), context, embed_model, embed_space)


def load_settings(
    env: Mapping[str, str],
    *,
    tolerate_invalid_telegram: bool = False,
    tolerate_invalid_otlp: bool = False,
) -> Settings:
    timezone = _required(env, "ASSISTANT_TIMEZONE")
    ZoneInfo(timezone)

    raw_shell = env.get("ASSISTANT_SHELL", "bash")
    if raw_shell not in {"bash", "pwsh"}:
        msg = "Invalid shell profile"
        raise ValueError(msg)
    shell: Literal["bash", "pwsh"] = "bash" if raw_shell == "bash" else "pwsh"

    workspace = Path(_required(env, "ASSISTANT_WORKSPACE_PATH"))
    if not workspace.is_absolute() or workspace == Path("/") or workspace.is_symlink():
        msg = "Workspace must be a dedicated absolute path"
        raise ValueError(msg)

    telegram, telegram_configuration_invalid = _optional_telegram_settings(
        env, tolerate_invalid=tolerate_invalid_telegram
    )

    log_level = env.get("ASSISTANT_LOG_LEVEL", "INFO")
    if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        msg = "Invalid log level"
        raise ValueError(msg)

    otlp_endpoint, otlp_configuration_invalid = _optional_otlp_endpoint(env, tolerate_invalid=tolerate_invalid_otlp)

    return Settings(
        _required(env, "ASSISTANT_OWNER_ID"),
        Authorization(
            _required(env, "ASSISTANT_WORKSPACE_ID"),
            _grants(env.get("ASSISTANT_ALLOWED_GRANTS", "")),
            _required(env, "ASSISTANT_POLICY_VERSION"),
            _required(env, "ASSISTANT_WORKSPACE_VERSION"),
        ),
        timezone,
        _required(env, "ASSISTANT_DATABASE_URL"),
        Path(env.get("ASSISTANT_STATE_DIR", str(Path.home() / ".local/state/barmaley-ai"))),
        _gateway_settings(env),
        DockerSettings(
            workspace,
            shell,
            env.get("ASSISTANT_SANDBOX_IMAGE", "barmaley-sandbox:latest"),
            env.get("ASSISTANT_MCP_IMAGE", "mcp/everything:latest"),
            _positive(env, "ASSISTANT_CONTAINER_CPUS", "1"),
            _integer(env, "ASSISTANT_CONTAINER_MEMORY_MIB", "256"),
            _integer(env, "ASSISTANT_CONTAINER_PIDS", "64"),
            _integer(env, "ASSISTANT_CONTAINER_TMP_MIB", "64"),
            _integer(env, "ASSISTANT_CONTAINER_SHM_MIB", "16"),
            _integer(env, "ASSISTANT_CONTAINER_OUTPUT_BYTES", "262144"),
        ),
        telegram,
        _positive(env, "ASSISTANT_EXECUTION_SECONDS", "300"),
        log_level,
        otlp_endpoint,
        telegram_configuration_invalid,
        otlp_configuration_invalid,
    )
