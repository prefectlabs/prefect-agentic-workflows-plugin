"""Tests for `list_flows` and the flow group tools.

The group tools that send one request and return a fixed result are covered in
`test_tool_requests.py`.
"""

from typing import Any

import pytest
import respx
from fastmcp import Client
from support import (
    FLOW_ID,
    GROUP_ID,
    GROUP_PATH,
    error_text,
    flow_response,
    group_response,
    request_body,
)

OTHER_FLOW_ID = "cccccccc-0000-0000-0000-000000000001"
AGENTIC_AND_LIVE = {"execution_plan": {"is_null_": False}, "archived": {"eq_": False}}


async def test_list_flows_returns_each_workflow_with_its_group(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    flows = cloud_api.post("/flows/filter").respond(
        200,
        json=[
            flow_response(archived=False),
            flow_response("invoices", id=OTHER_FLOW_ID, archived=False),
        ],
    )
    groups = cloud_api.post("/flow_groups/filter").respond(200, json=[group_response()])

    result = await mcp_client.call_tool("list_flows", {})

    assert result.structured_content == {
        "flows": [
            {
                "id": FLOW_ID,
                "name": "daily-summary",
                "archived": False,
                "group": {"id": GROUP_ID, "name": "Finance"},
            },
            {
                "id": OTHER_FLOW_ID,
                "name": "invoices",
                "archived": False,
                "group": None,
            },
        ],
        "has_more": False,
    }
    assert request_body(flows.calls.last.request) == {
        "flows": AGENTIC_AND_LIVE,
        "sort": "NAME_ASC",
        "offset": 0,
        "limit": 101,
    }
    assert request_body(groups.calls.last.request) == {"limit": 200}


@pytest.mark.parametrize(
    ("arguments", "filters"),
    [
        ({"name": "Invoice"}, {**AGENTIC_AND_LIVE, "name": {"like_": "Invoice"}}),
        (
            {"group_id": GROUP_ID},
            {**AGENTIC_AND_LIVE, "flow_group": {"id": {"any_": [GROUP_ID]}}},
        ),
        ({"agentic_only": False}, {"archived": {"eq_": False}}),
        ({"include_archived": True}, {"execution_plan": {"is_null_": False}}),
        ({"agentic_only": False, "include_archived": True}, {}),
    ],
)
async def test_list_flows_filters_the_flows(
    mcp_client: Client[Any],
    cloud_api: respx.MockRouter,
    arguments: dict[str, Any],
    filters: dict[str, Any],
):
    flows = cloud_api.post("/flows/filter").respond(200, json=[])
    groups = cloud_api.post("/flow_groups/filter").respond(200, json=[])

    result = await mcp_client.call_tool("list_flows", arguments)

    assert request_body(flows.calls.last.request)["flows"] == filters
    assert result.structured_content == {"flows": [], "has_more": False}
    # With no flows there is nothing to look a group up for.
    assert not groups.called


async def test_list_flows_returns_100_and_says_there_are_more(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    flows = cloud_api.post("/flows/filter").respond(
        200,
        json=[
            flow_response(f"f-{i:03d}", id=f"eeeeeeee-0000-0000-0000-{i:012d}")
            for i in range(101)
        ],
    )
    cloud_api.post("/flow_groups/filter").respond(200, json=[])

    result = await mcp_client.call_tool("list_flows", {"offset": 100})

    assert result.structured_content is not None
    assert len(result.structured_content["flows"]) == 100
    assert result.structured_content["flows"][-1]["name"] == "f-099"
    assert result.structured_content["has_more"] is True
    assert request_body(flows.calls.last.request)["offset"] == 100


async def test_list_flow_groups_returns_counts_without_flow_ids(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    cloud_api.post("/flow_groups/filter").respond(
        200,
        json=[
            group_response(flow_ids=[FLOW_ID, OTHER_FLOW_ID]),
            group_response("Old", flow_ids=[], id=OTHER_FLOW_ID, created_by=None),
        ],
    )

    result = await mcp_client.call_tool("list_flow_groups", {})

    assert result.structured_content == {
        "groups": [
            {
                "id": GROUP_ID,
                "name": "Finance",
                "flow_count": 2,
                "created_by": "marvin",
            },
            {"id": OTHER_FLOW_ID, "name": "Old", "flow_count": 0, "created_by": None},
        ]
    }


async def test_create_flow_group_sends_the_flows_and_returns_the_group(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    create = cloud_api.post("/flow_groups/").respond(201, json=group_response())

    result = await mcp_client.call_tool(
        "create_flow_group", {"name": "Finance", "flow_ids": [FLOW_ID]}
    )

    assert request_body(create.calls.last.request) == {
        "name": "Finance",
        "flow_ids": [FLOW_ID],
    }
    assert result.structured_content == {
        "id": GROUP_ID,
        "name": "Finance",
        "flow_count": 1,
        "created_by": "marvin",
    }


async def test_create_flow_group_reports_a_taken_name(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    detail = "A flow group named 'Finance' already exists."
    cloud_api.post("/flow_groups/").respond(409, json={"detail": detail})

    result = await mcp_client.call_tool(
        "create_flow_group",
        {"name": "Finance", "flow_ids": [FLOW_ID]},
        raise_on_error=False,
    )

    assert detail in error_text(result)


async def test_add_flows_to_group_names_the_ids_that_are_not_flows(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    cloud_api.post(f"{GROUP_PATH}/flows").respond(
        422,
        json={
            "detail": {
                "message": "Some flow ids are not flows in this workspace.",
                "flow_ids": [OTHER_FLOW_ID],
            }
        },
    )

    result = await mcp_client.call_tool(
        "add_flows_to_group",
        {"group_id": GROUP_ID, "flow_ids": [FLOW_ID, OTHER_FLOW_ID]},
        raise_on_error=False,
    )

    message = error_text(result)
    assert "not flows in this workspace" in message
    assert OTHER_FLOW_ID in message
