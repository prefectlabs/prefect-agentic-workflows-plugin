"""Tools that find, list, or create the flows that execution plans belong to."""

from typing import Annotated, Any
from urllib.parse import quote
from uuid import UUID

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

from prefect_agentic_workflows_mcp.parameters import WorkspaceId
from prefect_agentic_workflows_mcp.tools import tool
from prefect_agentic_workflows_mcp.tools.flow_groups import read_flow_groups
from prefect_agentic_workflows_mcp.workspace_api import WorkspaceApi, read_json

FlowName = Annotated[
    str,
    Field(
        min_length=1,
        description="Flow name. Flow names are unique in a workspace.",
    ),
]
# Names that a URL path would read as "this directory" or "the parent".
DOT_SEGMENTS = frozenset({".", ".."})
# `list_flows` returns at most this many flows in one call, so a workspace with
# hundreds of them doesn't overflow the agent's context.
LIST_LIMIT = 100
FlowTags = Annotated[
    list[str] | None,
    Field(
        description=(
            "Tags for the flow. They are only set when the tool creates the "
            "flow. An existing flow keeps its tags."
        ),
    ),
]


class FlowGroupReference(BaseModel):
    id: str
    name: str


class FlowSummary(BaseModel):
    id: str
    name: str
    archived: bool
    group: FlowGroupReference | None


class FlowList(BaseModel):
    flows: list[FlowSummary]
    has_more: bool


def register(mcp: FastMCP[Any], api: WorkspaceApi) -> None:
    """Add the flow tools to `mcp`."""

    async def find_flow(
        name: str, workspace_id: WorkspaceId = None
    ) -> dict[str, Any] | None:
        if name in DOT_SEGMENTS:
            raise ToolError(f"{name!r} isn't a valid flow name.")
        lookup_path = f"/flows/name/{quote(name, safe='')}"
        response = await api.request("GET", lookup_path, workspace_id=workspace_id)
        if response.status_code == 404:
            return None
        return read_json(response, "GET", lookup_path)

    @tool(mcp, read_only=True)
    async def get_flow(
        name: FlowName, workspace_id: WorkspaceId = None
    ) -> dict[str, Any]:
        """Return the existing flow with this name, without creating one.

        Use this to find a published workflow to run, roll back, or schedule.
        Returns `found` and, when it is true, the `flow`.
        """
        flow = await find_flow(name, workspace_id=workspace_id)
        return {"found": flow is not None, "flow": flow}

    @tool(mcp, read_only=True)
    async def list_flows(
        name: Annotated[
            str | None,
            Field(description="Part of a flow name to find. The match ignores case."),
        ] = None,
        group_id: Annotated[
            UUID | None,
            Field(
                description=(
                    "Only list the flows in this group, from `list_flow_groups`."
                )
            ),
        ] = None,
        agentic_only: Annotated[
            bool,
            Field(
                description=(
                    "Only list agentic workflows, which are flows with an "
                    "execution plan. Set it to false to list every flow."
                )
            ),
        ] = True,
        include_archived: Annotated[
            bool, Field(description="Also list archived flows.")
        ] = False,
        offset: Annotated[
            int, Field(ge=0, description="How many flows to skip, to read more.")
        ] = 0,
        workspace_id: WorkspaceId = None,
    ) -> FlowList:
        """List up to 100 of the workspace's agentic workflows, sorted by name.

        Use this to find a workflow when you don't know its exact name, or to
        see how workflows are grouped. Returns each flow's `id`, `name`,
        whether it is `archived`, and its `group`, which is null when it is in
        no group. When `has_more` is true, call again with `offset` 100
        higher, or pass `name` to find one flow.
        """
        filters: dict[str, Any] = {}
        if name:
            filters["name"] = {"like_": name}
        if group_id is not None:
            filters["flow_group"] = {"id": {"any_": [str(group_id)]}}
        if agentic_only:
            filters["execution_plan"] = {"is_null_": False}
        if not include_archived:
            filters["archived"] = {"eq_": False}
        page: list[dict[str, Any]] = await api.call(
            "POST",
            "/flows/filter",
            json={
                "flows": filters,
                "sort": "NAME_ASC",
                "offset": offset,
                "limit": LIST_LIMIT + 1,
            },
            workspace_id=workspace_id,
        )
        # A flow doesn't say which group it is in, but each group lists its flows.
        groups: dict[str, FlowGroupReference] = {}
        if page:
            for group in await read_flow_groups(api, workspace_id):
                reference = FlowGroupReference(id=group["id"], name=group["name"])
                groups.update(dict.fromkeys(group["flow_ids"], reference))
        return FlowList(
            flows=[
                FlowSummary(
                    id=flow["id"],
                    name=flow["name"],
                    archived=flow.get("archived", False),
                    group=groups.get(flow["id"]),
                )
                for flow in page[:LIST_LIMIT]
            ],
            has_more=len(page) > LIST_LIMIT,
        )

    @tool(mcp, read_only=False)
    async def get_or_create_flow(
        name: FlowName, tags: FlowTags = None, workspace_id: WorkspaceId = None
    ) -> dict[str, Any]:
        """Return the flow with this name, and create it if it doesn't exist.

        An execution plan is attached to a flow. Call this before
        `publish_plan` and pass the returned `flow.id` to it. Publishing to a
        flow that already has a plan adds a new version to that flow, so
        reusing a name never creates a duplicate flow.

        Returns `created`, which is true when this call created the flow, and
        `flow`, the flow as Prefect Cloud returns it.
        """
        flow = await find_flow(name, workspace_id=workspace_id)
        if flow is not None:
            return {"created": False, "flow": flow}

        response = await api.request(
            "POST",
            "/flows/",
            json={"name": name, "tags": tags or []},
            workspace_id=workspace_id,
        )
        flow = read_json(response, "POST", "/flows/")
        # Cloud answers 200 instead of 201 when another caller created the flow
        # between the lookup and this request.
        return {"created": response.status_code == 201, "flow": flow}
