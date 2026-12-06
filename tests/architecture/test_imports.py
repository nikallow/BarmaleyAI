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
EXTERNAL = {"httpx", "psycopg", "psycopg_pool", "pgvector", "mcp", "subprocess"}
TELEGRAM_CONTRACT = {"assistant.channels.telegram.models", "assistant.channels.telegram.ports"}
LOG_CONTEXT_MODULE = "assistant.log_context"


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


def _file_violations(path: Path) -> list[str]:
    rel = path.relative_to(ROOT)
    parts = rel.parts
    is_log_context = rel == Path("log_context.py")
    if not is_log_context and (len(parts) < 2 or parts[0] not in ALLOWED):
        return []

    package = "log_context" if is_log_context else parts[0]
    violations: list[str] = []
    for lineno, name in _imported_names(path):
        if name == "__relative__":
            violations.append(f"{path}:{lineno}: use explicit absolute imports")
            continue
        if is_log_context:
            if name.startswith("assistant.") or name.split(".")[0] in EXTERNAL:
                violations.append(f"{path}:{lineno}: {name}")
            continue

        allowed_telegram_contract = parts[:2] == ("infrastructure", "telegram") and name in TELEGRAM_CONTRACT
        allowed_log_context = package != "domain" and name == LOG_CONTEXT_MODULE
        if (
            name.startswith("assistant.")
            and name.split(".")[1] not in ALLOWED[package]
            and not allowed_telegram_contract
            and not allowed_log_context
        ):
            violations.append(f"{path}:{lineno}: {name}")
        if name.split(".")[0] in EXTERNAL and package != "infrastructure":
            violations.append(f"{path}:{lineno}: direct infrastructure dependency {name}")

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
