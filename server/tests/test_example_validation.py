"""Check how the integration suite validates the packaged examples."""

import json
from typing import Any

import pytest
import respx
from example_validation import EXAMPLES_DIR, validate_example
from fastmcp import Client
from support import request_body

CONNECTION_ID = "dddddddd-0000-0000-0000-000000000001"


@pytest.mark.parametrize(
    ("filename", "lookups", "model_count"),
    [
        ("ticket-routing.plan.json", 0, 0),
        ("customer-feedback-reply.plan.json", 1, 2),
    ],
)
async def test_example_only_looks_up_a_connection_for_placeholder_models(
    mcp_client: Client[Any],
    cloud_api: respx.MockRouter,
    filename: str,
    lookups: int,
    model_count: int,
):
    plan = json.loads((EXAMPLES_DIR / filename).read_text())
    connections = cloud_api.get("/agentic/provider-connections").respond(
        200,
        json=[
            {"name": "prefect", "id": CONNECTION_ID, "provider": {"type": "prefect"}}
        ],
    )
    validation = cloud_api.post("/execution-plans/validate").respond(
        200, json={"valid": True, "errors": []}
    )

    await validate_example(mcp_client, plan)

    assert connections.call_count == lookups
    nodes = request_body(validation.calls.last.request)["plan"]["nodes"]
    assert [
        node["model"]["connection_id"] for node in nodes.values() if "model" in node
    ] == [CONNECTION_ID] * model_count
