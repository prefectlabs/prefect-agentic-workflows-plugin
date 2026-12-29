"""Integration tests for the flow group tools against a real Cloud workspace."""

from typing import Any
from uuid import uuid4

from fastmcp import Client

FLOW_NAME = "prefect-agentic-workflows-integration-group"


async def test_a_group_can_be_created_renamed_emptied_and_deleted(
    mcp_client: Client[Any],
):
    async def call(tool: str, **arguments: Any) -> dict[str, Any]:
        result = await mcp_client.call_tool(tool, arguments)
        assert result.structured_content is not None
        return result.structured_content

    async def group_of_flow() -> dict[str, Any] | None:
        # The flow has no execution plan, so list classic flows too.
        listed = await call("list_flows", name=FLOW_NAME, agentic_only=False)
        [flow] = [item for item in listed["flows"] if item["id"] == flow_id]
        return flow["group"]

    flow_id = (await call("get_or_create_flow", name=FLOW_NAME))["flow"]["id"]
    name = f"integration-{uuid4()}"
    group_id = (await call("create_flow_group", name=name, flow_ids=[flow_id]))["id"]
    try:
        assert await group_of_flow() == {"id": group_id, "name": name}

        await call("rename_flow_group", group_id=group_id, name=f"{name}-new")
        assert await group_of_flow() == {"id": group_id, "name": f"{name}-new"}

        await call("remove_flows_from_group", group_id=group_id, flow_ids=[flow_id])
        assert await group_of_flow() is None

        await call("add_flows_to_group", group_id=group_id, flow_ids=[flow_id])
        assert await group_of_flow() == {"id": group_id, "name": f"{name}-new"}
    finally:
        await call("delete_flow_group", group_id=group_id)

    assert await group_of_flow() is None
    groups = (await call("list_flow_groups"))["groups"]
    assert group_id not in {group["id"] for group in groups}
