"""Validate packaged examples with workspace model connections."""

from pathlib import Path
from typing import Any

from fastmcp import Client

EXAMPLES_DIR = (
    Path(__file__).resolve().parents[2]
    / "skills"
    / "agentic-workflows"
    / "references"
    / "examples"
)

# The examples use this ID for the model's provider connection and for each
# MCP connection, and the skill tells the agent to replace it before publishing.
PLACEHOLDER_ID = "00000000-0000-0000-0000-000000000000"


async def prefect_connection_id(client: Client[Any]) -> str:
    """Return the ID of the workspace's `prefect` provider connection."""
    result = await client.call_tool("list_provider_connections", {})
    assert result.structured_content is not None
    connections = result.structured_content["provider_connections"]
    return next(each["id"] for each in connections if each["name"] == "prefect")


async def validate_example(client: Client[Any], plan: dict[str, Any]) -> dict[str, Any]:
    """Replace placeholder model connections in the example and validate it."""
    placeholders = [
        model
        for node in plan["nodes"].values()
        if (model := node.get("model")) is not None
        and model["connection_id"] == PLACEHOLDER_ID
    ]
    if placeholders:
        connection_id = await prefect_connection_id(client)
        for model in placeholders:
            model["connection_id"] = connection_id

    result = await client.call_tool("validate_plan", {"plan": plan})
    assert result.structured_content is not None
    return result.structured_content
