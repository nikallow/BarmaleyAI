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


def test_import_boundaries() -> None:
    violations: list[str] = []

    for path in ROOT.rglob("*.py"):
        parts = path.relative_to(ROOT).parts
        if len(parts) < 2 or parts[0] not in ALLOWED:
            continue

        package = parts[0]
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names = [name.name for name in node.names]
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    violations.append(f"{path}:{node.lineno}: use explicit absolute imports")
                names = [node.module] if node.module is not None else []
            else:
                continue

            for name in names:
                allowed_telegram_contract = parts[:2] == ("infrastructure", "telegram") and name in TELEGRAM_CONTRACT
                if (
                    name.startswith("assistant.")
                    and name.split(".")[1] not in ALLOWED[package]
                    and not allowed_telegram_contract
                ):
                    violations.append(f"{path}:{node.lineno}: {name}")
                if name.split(".")[0] in EXTERNAL and package != "infrastructure":
                    violations.append(f"{path}:{node.lineno}: direct infrastructure dependency {name}")

    assert not violations, "\n".join(violations)


def test_no_dynamic_execution_in_application() -> None:
    for path in ROOT.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))

        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id not in {"eval", "exec", "__import__"}, f"{path}:{node.lineno}"
