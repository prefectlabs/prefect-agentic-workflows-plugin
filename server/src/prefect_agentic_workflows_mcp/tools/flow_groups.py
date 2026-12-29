"""Tools that organize flows into named groups.

Everyone in a workspace sees the same groups. A flow is in at most one group,
so adding it to a group takes it out of the group it was in.
"""

from typing import Annotated, Any
from uuid import UUID

from fastmcp import FastMCP
from pydantic import BaseModel, Field

from prefect_agentic_workflows_mcp.parameters import WorkspaceId
from prefect_agentic_workflows_mcp.tools import tool
from prefect_agentic_workflows_mcp.workspace_api import WorkspaceApi

FLOW_GROUPS_PATH = "/flow_groups"
# Cloud allows at most 200 groups in a workspace, so one page has all of them.
MAX_GROUPS = 200
# Cloud's cap on the flows in one group, and on the IDs in one request.
MAX_GROUP_FLOWS = 200

GroupId = Annotated[
    UUID, Field(description="ID of the group, from `list_flow_groups`.")
]
GroupName = Annotated[
    str,
    Field(
        min_length=1,
        max_length=100,
        description=(
            "Name of the group. Names are unique in the workspace, ignoring case."
        ),
    ),
]
GroupFlowIds = Annotated[
    list[UUID],
    Field(
        min_length=1,
        max_length=MAX_GROUP_FLOWS,
        description="IDs of the flows, from `list_flows`. At most 200.",
    ),
]


class FlowGroupSummary(BaseModel):
    id: str
    name: str
    flow_count: int
    created_by: str | None


class FlowGroupList(BaseModel):
    groups: list[FlowGroupSummary]


def summarize_group(group: dict[str, Any]) -> FlowGroupSummary:
    """Return a group from Cloud without its flow IDs."""
    return FlowGroupSummary(
        id=str(group["id"]),
        name=str(group["name"]),
        flow_count=group["flow_count"],
        created_by=(group.get("created_by") or {}).get("display_value"),
    )


async def read_flow_groups(
    api: WorkspaceApi, workspace_id: UUID | None = None
) -> list[dict[str, Any]]:
    """Return every group in the workspace, sorted by name, with its flow IDs."""
    return await api.call(
        "POST",
        f"{FLOW_GROUPS_PATH}/filter",
        json={"limit": MAX_GROUPS},
        workspace_id=workspace_id,
    )


def register(mcp: FastMCP[Any], api: WorkspaceApi) -> None:
    """Add the flow group tools to `mcp`."""

    @tool(mcp, read_only=True)
    async def list_flow_groups(workspace_id: WorkspaceId = None) -> FlowGroupList:
        """List the workspace's flow groups, sorted by name.

        Groups organize the list of agentic workflows in Prefect Cloud.
        Everyone in the workspace sees the same groups, and a flow is in at
        most one. Returns each group's `id`, `name`, `flow_count`, and who
        created it in `created_by`. To see which flows are in a group, call
        `list_flows` with its `group_id`.

        `flow_count` includes archived flows and flows with no execution plan.
        Prefect Cloud hides a group that has no unarchived agentic workflow,
        but the group still exists and keeps its name.
        """
        groups = await read_flow_groups(api, workspace_id)
        return FlowGroupList(groups=[summarize_group(group) for group in groups])

    @tool(mcp, read_only=False, destructive=True)
    async def create_flow_group(
        name: GroupName, flow_ids: GroupFlowIds, workspace_id: WorkspaceId = None
    ) -> FlowGroupSummary:
        """Create a flow group and put flows in it.

        A flow that is in another group moves to the new one. A group needs at
        least one flow, because Prefect Cloud hides an empty group. A workspace
        can have at most 200 groups, and a group at most 200 flows. When the
        name is taken, add the flows to that group with `add_flows_to_group`
        or choose another name. If any ID isn't a flow in the workspace, no
        group is created and the error lists those IDs.

        Everyone in the workspace sees the change. Unless the user said which
        flows go in the group, show them the grouping and ask them to confirm
        before you call this tool.
        """
        group = await api.call(
            "POST",
            f"{FLOW_GROUPS_PATH}/",
            json={"name": name, "flow_ids": [str(flow_id) for flow_id in flow_ids]},
            workspace_id=workspace_id,
        )
        return summarize_group(group)

    @tool(mcp, read_only=False, destructive=True)
    async def add_flows_to_group(
        group_id: GroupId, flow_ids: GroupFlowIds, workspace_id: WorkspaceId = None
    ) -> dict[str, Any]:
        """Add flows to a flow group, or move them from another group.

        A flow that is in another group leaves it. A flow that is already in
        this group stays. The group can have at most 200 flows. If any ID
        isn't a flow in the workspace, nothing changes and the error lists
        those IDs.

        Moving the last flow out of a group leaves that group empty. Prefect
        Cloud hides it, so offer to delete it with `delete_flow_group`.

        Everyone in the workspace sees the change. Unless the user said which
        flows go in the group, show them the grouping and ask them to confirm
        before you call this tool.
        """
        await api.call(
            "POST",
            f"{FLOW_GROUPS_PATH}/{group_id}/flows",
            json={"flow_ids": [str(flow_id) for flow_id in flow_ids]},
            workspace_id=workspace_id,
        )
        return {
            "added": True,
            "group_id": str(group_id),
            "flow_ids": [str(flow_id) for flow_id in flow_ids],
        }

    @tool(mcp, read_only=False, destructive=True)
    async def remove_flows_from_group(
        group_id: GroupId, flow_ids: GroupFlowIds, workspace_id: WorkspaceId = None
    ) -> dict[str, Any]:
        """Take flows out of a flow group, which leaves them in no group.

        The flows themselves aren't changed. An ID that isn't in the group is
        ignored. To move flows to another group, call `add_flows_to_group` on
        that group instead.

        Removing the last flow leaves the group empty. Prefect Cloud hides it,
        so offer to delete it with `delete_flow_group`. Everyone in the
        workspace sees the change. Unless the user said which flows to remove,
        ask them to confirm before you call this tool.
        """
        await api.call(
            "POST",
            f"{FLOW_GROUPS_PATH}/{group_id}/flows/remove",
            json={"flow_ids": [str(flow_id) for flow_id in flow_ids]},
            workspace_id=workspace_id,
        )
        return {
            "removed": True,
            "group_id": str(group_id),
            "flow_ids": [str(flow_id) for flow_id in flow_ids],
        }

    @tool(mcp, read_only=False, destructive=True)
    async def rename_flow_group(
        group_id: GroupId, name: GroupName, workspace_id: WorkspaceId = None
    ) -> dict[str, Any]:
        """Rename a flow group.

        Everyone in the workspace sees the new name. Unless the user gave the
        new name, ask them to confirm it before you call this tool.
        """
        await api.call(
            "PATCH",
            f"{FLOW_GROUPS_PATH}/{group_id}",
            json={"name": name},
            workspace_id=workspace_id,
        )
        return {"renamed": True, "group_id": str(group_id), "name": name}

    @tool(mcp, read_only=False, destructive=True)
    async def delete_flow_group(
        group_id: GroupId, workspace_id: WorkspaceId = None
    ) -> dict[str, Any]:
        """Delete a flow group.

        The group's flows aren't deleted. They are left in no group. Everyone
        in the workspace loses the group, and it can't be restored. Unless the
        user asked to delete this group, ask them to confirm before you call
        this tool.
        """
        await api.call(
            "DELETE", f"{FLOW_GROUPS_PATH}/{group_id}", workspace_id=workspace_id
        )
        return {"deleted": True, "group_id": str(group_id)}
