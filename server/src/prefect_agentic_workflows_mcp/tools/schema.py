"""Tools that read the execution-plan schema and validate plan drafts."""

from typing import Annotated, Any

from fastmcp import FastMCP
from pydantic import Field

from prefect_agentic_workflows_mcp.parameters import (
    PlanDocument,
    PlanPath,
    WorkspaceId,
    load_plan,
)
from prefect_agentic_workflows_mcp.tools import tool
from prefect_agentic_workflows_mcp.workspace_api import WorkspaceApi

SchemaVersion = Annotated[
    str | None,
    Field(
        description=(
            "Schema version to read, for example '0.1'. Omit it to read the "
            "current version."
        ),
    ),
]


def register(mcp: FastMCP[Any], api: WorkspaceApi) -> None:
    """Add the schema tools to `mcp`."""

    @tool(mcp, read_only=True)
    async def get_schema(
        version: SchemaVersion = None, workspace_id: WorkspaceId = None
    ) -> dict[str, Any]:
        """Read the JSON Schema for execution-plan documents from Prefect Cloud.

        Call this before drafting a plan. Omitting `version` returns the
        platform's current version, which can be older than the newest one in
        `supported_schema_versions`. The schema covers document shape only.
        Call `validate_plan` to check a draft against the graph rules too.

        When you edit a plan on schema version 0.5 or older, don't move it to
        0.6 unless the user agrees. Schema 0.6 changes what the plan's outputs
        return. If the user doesn't agree, pass 0.5 or the plan's own version
        as `version`, and write against that.
        """
        params = {"version": version} if version is not None else None
        return await api.call(
            "GET", "/execution-plans/schema", params=params, workspace_id=workspace_id
        )

    @tool(mcp, read_only=True)
    async def validate_plan(
        plan: PlanDocument = None,
        plan_path: PlanPath = None,
        workspace_id: WorkspaceId = None,
    ) -> dict[str, Any]:
        """Check an execution-plan draft without saving it.

        Returns `valid` and a list of `errors`. Each error has a `code`, a
        `phase` (`document_shape` or `semantic`), a `path` into the plan, and
        a `message`. Fix every error and validate again before publishing.
        The result can also have `warnings`, each with a `code`. A warning
        leaves the plan valid but names a part that won't work as written.
        A warning whose `category` is `modeling` instead says how the plan
        could be modeled better. Its `message` is written for the user, and
        its `node_id` and `output` name the node and the output it is about.
        `output` is null when it is about a whole node, and both are null when
        it is about the whole plan. `publish_plan` doesn't return these.
        A plan that passes can still fail on publish. Publishing also checks
        that you can see every referenced Secret block, and it checks MCP
        server hostnames again, so a DNS change between the two calls can fail.
        """
        document = load_plan(plan, plan_path)
        return await api.call(
            "POST",
            "/execution-plans/validate",
            json={"plan": document},
            workspace_id=workspace_id,
        )
