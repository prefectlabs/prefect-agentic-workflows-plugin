"""Builds the `prefect-agentic-workflows` MCP server."""

import importlib
import pkgutil
from typing import Any

from fastmcp import FastMCP, Skill
from fastmcp.skills.provider import SkillCatalogProvider

from prefect_agentic_workflows_mcp import __version__, tools
from prefect_agentic_workflows_mcp.authentication_error import (
    AuthenticationErrorMiddleware,
)
from prefect_agentic_workflows_mcp.cloud_oauth import (
    CloudOAuthSettings,
    build_auth_provider,
)
from prefect_agentic_workflows_mcp.workspace_api import WorkspaceApi

SERVER_NAME = "prefect-agentic-workflows"
SKILL_NAME = "agentic-workflows"
# The plan schema version that the packaged skill and its examples are written
# for. The skill names it, so an agent can tell when its copy is out of date.
SKILL_SCHEMA_VERSION = "0.5"

INSTRUCTIONS = f"""\
Tools for authoring, publishing, and running Prefect Cloud execution plans.
This server is alpha, so tool names, arguments, and results can change in any
release.

With OAuth, the tools use a workspace in the user's consent grant. Call
get_workspace first. If several workspaces are available, ask which to use
and pass its workspace_id to each tool. With OAuth disabled, the tools use
paired HTTP credentials or the user's active Prefect profile.
Execution plans are only available in Prefect Cloud, and the account needs
agentic workflows turned on. When a tool returns instructions for fixing
authorization or the workspace, relay them to the user.

Set `model` on every agent node. Every workspace has a `prefect` provider
connection, which runs Prefect's models with no API key. When the user hasn't
picked a model, ask which to use; Prefect's models are the easiest start.

This server provides the `agentic-workflows` skill, which explains how to
design, publish, and debug execution plans with these tools. The current skill
says it is written for plan schema version {SKILL_SCHEMA_VERSION}. A copy of
the skill that names an older version, or names none, is out of date. Tell the
user to update it, with `npx skills update` when they installed it with the
`skills` CLI. Until then, follow get_schema and validate_plan where they
disagree with it.

When you edit a plan on schema version 0.5 or older, don't move it to 0.6
unless the user agrees. This applies even when get_schema returns 0.6 or the
skill says to write against the newest version. Schema 0.6 changes what the
plan's outputs return, so tell the user this when you ask:

- An output that a run doesn't reach has the status `not_reached` and no value.
  In older versions it fails, or returns `{{}}` when all its fields are optional.
- A failed or cancelled run still returns the outputs it reached. In older
  versions it returns none.

If the user doesn't agree, call get_schema with version 0.5 or the plan's own
version, and write against that.
"""


def build_server() -> FastMCP[Any]:
    """Return a server with every tool group and the `agentic-workflows` skill."""
    oauth_settings = CloudOAuthSettings()
    mcp: FastMCP[Any] = FastMCP(
        SERVER_NAME,
        instructions=INSTRUCTIONS,
        version=__version__,
        auth=build_auth_provider(oauth_settings),
    )
    mcp.add_middleware(AuthenticationErrorMiddleware())
    api = WorkspaceApi(oauth_settings)
    for module_info in sorted(
        pkgutil.iter_modules(tools.__path__), key=lambda info: info.name
    ):
        if module_info.name.startswith("_"):
            continue
        module = importlib.import_module(f"{tools.__name__}.{module_info.name}")
        module.register(mcp, api)
    skill = Skill.from_package("prefect_agentic_workflows_mcp", f"skills/{SKILL_NAME}")
    mcp.add_provider(SkillCatalogProvider([skill]))
    return mcp
