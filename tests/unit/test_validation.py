import pytest

from assistant.tools.validation import normalize_object_schema


@pytest.mark.parametrize(
    "dialect",
    [
        "https://json-schema.org/draft/2020-12/schema",
        "http://json-schema.org/draft-07/schema#",
    ],
)
def test_normalize_object_schema_accepts_supported_dollar_schema(dialect: str) -> None:
    schema = {
        "$schema": dialect,
        "type": "object",
        "properties": {
            "path": {"type": "string", "description": "File path"},
        },
        "required": ["path"],
        "additionalProperties": False,
    }

    normalized = normalize_object_schema(schema)

    assert "$schema" not in normalized
    assert normalized["type"] == "object"
    assert normalized["properties"] == {
        "path": {"type": "string", "description": "File path"},
    }
    assert normalized["required"] == ["path"]
    assert normalized["additionalProperties"] is False


def test_normalize_object_schema_rejects_unsupported_dialect() -> None:
    schema = {
        "$schema": "https://example.com/unknown-schema",
        "type": "object",
        "properties": {},
    }

    with pytest.raises(ValueError, match="MCP schema uses an unsupported dialect"):
        normalize_object_schema(schema)
