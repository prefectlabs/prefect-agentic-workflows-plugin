"""Tests for the rules that apply to the server and to every tool."""

import subprocess
import sys
from typing import Any

from fastmcp import Client

from prefect_agentic_workflows_mcp.server import SKILL_SCHEMA_VERSION

OLDER_PLAN_RULE = (
    "When you edit a plan on schema version 0.5 or older, don't move it to 0.6 "
    "unless the user agrees."
)
OLDER_PLAN_REASON = "Schema 0.6 changes what the plan's outputs return"


def test_server_starts_without_importing_prefect():
    # A subprocess, because other tests import `prefect` into this one.
    script = (
        "import sys\n"
        "from prefect_agentic_workflows_mcp.server import build_server\n"
        "build_server()\n"
        "print('prefect' in sys.modules)\n"
    )

    started = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=True
    )

    assert started.stdout.strip() == "False"


async def test_server_reports_its_name_and_alpha_version(mcp_client: Client[Any]):
    server_info = mcp_client.server_info
    assert server_info is not None

    assert server_info.name == "prefect-agentic-workflows"
    assert server_info.version == "0.1.0a1"


async def test_server_instructions_say_it_is_alpha(mcp_client: Client[Any]):
    assert "alpha" in (mcp_client.instructions or "")


async def test_server_instructions_name_the_skill_schema_version(
    mcp_client: Client[Any],
):
    # An agent compares this version with the one its copy of the skill names.
    instructions = mcp_client.instructions or ""

    assert f"plan schema version {SKILL_SCHEMA_VERSION}." in instructions
    assert "npx skills update" in instructions


async def test_server_instructions_ask_before_moving_an_older_plan_to_0_6(
    mcp_client: Client[Any],
):
    # An out-of-date copy of the skill says to write against the newest schema
    # version, edits included, so the server has to state this rule itself.
    instructions = " ".join((mcp_client.instructions or "").split())

    assert OLDER_PLAN_RULE in instructions
    assert OLDER_PLAN_REASON in instructions


async def test_get_schema_says_to_ask_before_moving_an_older_plan_to_0_6(
    mcp_client: Client[Any],
):
    [get_schema] = [
        tool for tool in await mcp_client.list_tools() if tool.name == "get_schema"
    ]
    description = " ".join((get_schema.description or "").split())

    assert OLDER_PLAN_RULE in description
    assert OLDER_PLAN_REASON in description


async def test_every_tool_is_annotated_and_marked_alpha(mcp_client: Client[Any]):
    tools = await mcp_client.list_tools()

    assert tools
    for tool in tools:
        annotations = tool.annotations
        assert annotations is not None, tool.name
        assert annotations.read_only_hint is not None, tool.name
        assert annotations.destructive_hint is not None, tool.name
        assert not (annotations.read_only_hint and annotations.destructive_hint), (
            tool.name
        )
        assert "alpha" in (tool.description or ""), tool.name
        assert "workspace_id" in tool.input_schema["properties"], tool.name
        assert "workspace_id" not in tool.input_schema.get("required", []), tool.name
