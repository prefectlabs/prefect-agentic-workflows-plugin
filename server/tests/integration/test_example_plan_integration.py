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
from fastmcp import Client

EXAMPLES_DIR = (
    Path(__file__).resolve().parents[3]
    / "skills"
    / "agentic-workflows"
    / "references"
    / "examples"
)
EXAMPLES = sorted(EXAMPLES_DIR.glob("*.plan.json"))
# The examples use this ID for the model's provider connection and for each
# MCP connection, and the skill tells the agent to replace it before publishing.
PLACEHOLDER_ID = "00000000-0000-0000-0000-000000000000"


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


async def prefect_connection_id(client: Client[Any]) -> str:
    """Return the ID of the workspace's `prefect` provider connection."""
    result = await client.call_tool("list_provider_connections", {})
    assert result.structured_content is not None
    connections = result.structured_content["provider_connections"]
    return next(each["id"] for each in connections if each["name"] == "prefect")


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

    # Validation rejects a model connection that the workspace doesn't have,
    # so each node's placeholder model connection becomes a real one.
    connection_id = await prefect_connection_id(mcp_client)
    for node in plan["nodes"].values():
        model = node.get("model")
        if model is not None and model["connection_id"] == PLACEHOLDER_ID:
            model["connection_id"] = connection_id

    result = await mcp_client.call_tool("validate_plan", {"plan": plan})

    body = result.structured_content
    assert body is not None
    errors = [
        error
        for error in body["errors"]
        if not is_placeholder_connection_error(plan, error)
    ]
    assert errors == []
    if errors == body["errors"]:
        assert body["valid"] is True
