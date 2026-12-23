"""A tool that reports which Prefect Cloud workspace the server uses."""

from typing import Any

from fastmcp import FastMCP
from pydantic import BaseModel

from prefect_agentic_workflows_mcp.parameters import WorkspaceId
from prefect_agentic_workflows_mcp.tools import tool
from prefect_agentic_workflows_mcp.workspace_api import WorkspaceApi


class Workspace(BaseModel):
    name: str | None
    api_url: str
    app_url: str


def register(mcp: FastMCP[Any], api: WorkspaceApi) -> None:
    """Add the workspace tool to `mcp`."""

    @tool(mcp, read_only=True)
    async def get_workspace(workspace_id: WorkspaceId = None) -> Workspace:
        """Return the Prefect Cloud workspace this server sends requests to.

        Returns `name`, the workspace's readable name in the form
        `<account handle>/<workspace handle>` (None when Cloud doesn't report
        it), `api_url`, and `app_url`, the workspace's page in the Prefect
        Cloud UI. Show the user `name` to confirm the workspace.

        Build links by adding a path to `app_url`. For agentic workflows,
        which are flows with an execution plan:

        - List of workflows: `/agentic-workflows`
        - One workflow: `/agentic-workflows/<flow_id>`
        - One run: `/agentic-workflows/<flow_id>/runs/<flow_run_id>`

        Only for a flow with no execution plan, use `/flows/flow/<flow_id>`,
        and `/runs/flow-run/<flow_run_id>` for its runs. A run's `flow_id` is
        the one you passed to `start_run` or `list_runs`. Never guess it: when
        you have only the run's ID, use `/runs/flow-run/<flow_run_id>`.
        """
        api_url, app_url, name = await api.current_workspace(workspace_id=workspace_id)
        return Workspace(name=name, api_url=api_url, app_url=app_url)
