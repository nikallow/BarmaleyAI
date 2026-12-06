import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "src" / "assistant"
ALLOWED = {
    "domain": {"domain"},
    "application": {"application", "domain", "agent"},
    "agent": {"agent", "domain"},
    "tools": {"tools", "domain"},
    "extensions": {"extensions", "domain", "tools"},
    "channels": {"channels", "application", "domain"},
    "infrastructure": {"infrastructure", "domain", "application", "agent", "tools", "extensions"},
}
EXTERNAL = {"httpx", "psycopg", "psycopg_pool", "pgvector", "mcp", "requests", "subprocess"}
TELEGRAM_CONTRACT = {"assistant.channels.telegram.models", "assistant.channels.telegram.ports"}
LOG_CONTEXT_MODULE = "assistant.log_context"
TRACING_MODULE = "assistant.tracing"
OTEL_API_PREFIXES = ("opentelemetry", "opentelemetry.trace")
OTEL_SDK_EXPORTER_PREFIXES = ("opentelemetry.sdk", "opentelemetry.exporter")


def _matches_prefix(name: str, prefixes: tuple[str, ...]) -> bool:
    return any(name == prefix or name.startswith(f"{prefix}.") for prefix in prefixes)


def _imported_names(path: Path) -> list[tuple[int, str]]:
    items: list[tuple[int, str]] = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            items.extend((node.lineno, name.name) for name in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                items.append((node.lineno, "__relative__"))
            if node.module is not None:
                items.append((node.lineno, node.module))

    return items


def _is_otel_api(name: str) -> bool:
    return name in {"opentelemetry", "opentelemetry.trace"} or name.startswith("opentelemetry.trace.")


def _check_regular_import(path: Path, parts: tuple[str, ...], lineno: int, name: str) -> str | None:
    package = parts[0]
    root_name = name.split(".", maxsplit=1)[0]
    allowed_telegram_contract = parts[:2] == ("infrastructure", "telegram") and name in TELEGRAM_CONTRACT
    allowed_cross_cutting = package != "domain" and name in {LOG_CONTEXT_MODULE, TRACING_MODULE}
    violation: str | None = None

    if (
        name.startswith("assistant.")
        and name.split(".")[1] not in ALLOWED[package]
        and not allowed_telegram_contract
        and not allowed_cross_cutting
    ):
        violation = f"{path}:{lineno}: {name}"
    elif root_name in EXTERNAL and package != "infrastructure":
        violation = f"{path}:{lineno}: direct infrastructure dependency {name}"
    elif root_name == "opentelemetry":
        if package == "domain":
            violation = f"{path}:{lineno}: OpenTelemetry is forbidden in domain ({name})"
        elif _matches_prefix(name, OTEL_SDK_EXPORTER_PREFIXES):
            if parts[:2] != ("infrastructure", "telemetry"):
                violation = f"{path}:{lineno}: OpenTelemetry SDK/exporter forbidden outside telemetry ({name})"
        elif not _is_otel_api(name):
            violation = f"{path}:{lineno}: unsupported OpenTelemetry import {name}"

    return violation


def _file_violations(path: Path) -> list[str]:
    rel = path.relative_to(ROOT)
    parts = rel.parts
    is_log_context = rel == Path("log_context.py")
    is_tracing = rel == Path("tracing.py")
    if not is_log_context and not is_tracing and (len(parts) < 2 or parts[0] not in ALLOWED):
        return []

    violations: list[str] = []
    for lineno, name in _imported_names(path):
        if name == "__relative__":
            violations.append(f"{path}:{lineno}: use explicit absolute imports")
            continue
        if is_log_context:
            if name.startswith("assistant.") or name.split(".")[0] in EXTERNAL or name.split(".")[0] == "opentelemetry":
                violations.append(f"{path}:{lineno}: {name}")
            continue
        if is_tracing:
            if (
                name.startswith("assistant.")
                or name.split(".")[0] in EXTERNAL
                or (name.split(".")[0] == "opentelemetry" and not _is_otel_api(name))
            ):
                violations.append(f"{path}:{lineno}: {name}")
            continue

        violation = _check_regular_import(path, parts, lineno, name)
        if violation is not None:
            violations.append(violation)

    return violations


def test_import_boundaries() -> None:
    violations: list[str] = []
    for path in ROOT.rglob("*.py"):
        violations.extend(_file_violations(path))

    assert not violations, "\n".join(violations)


def test_no_dynamic_execution_in_application() -> None:
    for path in ROOT.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))

        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id not in {"eval", "exec", "__import__"}, f"{path}:{node.lineno}"
