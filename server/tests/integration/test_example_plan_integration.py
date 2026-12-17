"""Integration tests that validate the skill's example plans against Cloud.

The examples are in `skills/agentic-workflows/references/examples/`. Each one
must pass `validate_plan` against the live schema. On a workspace whose newest
schema is 0.5, validate the examples without decisions using that version.
The only error a test accepts is an unknown MCP connection whose ID is the
examples' placeholder. The mocked suite checks that the examples exist and
are linked from the skill.
"""

import json
from pathlib import Path
from typing import Any

import pytest
from example_validation import EXAMPLES_DIR, PLACEHOLDER_ID, validate_example
from fastmcp import Client

EXAMPLES = sorted(EXAMPLES_DIR.glob("*.plan.json"))


def value_at(document: Any, path: list[str | int]) -> Any:
    """Return the value at `path` in a JSON document."""
    for step in path:
        document = document[step]
    return document


def is_placeholder_connection_error(
    plan: dict[str, Any], error: dict[str, Any]
) -> bool:
    """Return whether `error` rejects an MCP connection that is a placeholder.

    No workspace has a connection with the placeholder ID, so validation reports
    each placeholder connection as unknown. Every other error is a real one.
    """
    return (
        error["code"] == "unknown_mcp_connection"
        and value_at(plan, error["path"]) == PLACEHOLDER_ID
    )


@pytest.mark.parametrize("path", EXAMPLES, ids=[path.name for path in EXAMPLES])
async def test_example_plan_passes_validate_plan(mcp_client: Client[Any], path: Path):
    plan = json.loads(path.read_text())
    schema = await mcp_client.call_tool("get_schema", {})
    assert schema.structured_content is not None
    versions = schema.structured_content["supported_schema_versions"]
    if plan["schema_version"] == "0.6" and "0.6" not in versions:
        assert "0.5" in versions
        if any(node["kind"] == "DecisionNode" for node in plan["nodes"].values()):
            pytest.skip("This example needs DecisionNode in schema version 0.6")
        plan["schema_version"] = "0.5"

    body = await validate_example(mcp_client, plan)
    errors = [
        error
        for error in body["errors"]
        if not is_placeholder_connection_error(plan, error)
    ]
    assert errors == []
    if errors == body["errors"]:
        assert body["valid"] is True
