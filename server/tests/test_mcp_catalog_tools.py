"""Tests for listing the connection catalog and connecting a system from it."""

from typing import Any

import pytest
import respx
from fastmcp import Client
from support import browser_user, error_text, request_body
from test_mcp_connection_tools import (
    CONNECTION_ID,
    CONNECTION_PATH,
    CONNECTIONS_PATH,
    LINEAR_URL,
    SETUP_URL,
    connection_response,
    connection_result,
)

from prefect_agentic_workflows_mcp.server import build_server

CATALOG_PATH = "/agentic/mcp-catalog"
NOTION_URL = "https://mcp.notion.com/mcp"
NOTION = {
    "id": "notion",
    "name": "Notion",
    "description": "Search, read and write pages and databases in Notion.",
    "url": NOTION_URL,
    "sign_in": "dcr",
    "scopes": [],
    "admin_setup": None,
    "icon": "notion",
}
SALESFORCE = {
    "id": "salesforce",
    "name": "Salesforce",
    "description": "Read and update records in Salesforce.",
    "url": "https://api.salesforce.com/platform/mcp/v1",
    "sign_in": "admin_client",
    "scopes": ["mcp_api", "refresh_token"],
    "admin_setup": "Create an external client app in Salesforce Setup.",
    "icon": "salesforce",
}
FROM_NOTION = {"name": "Notion", "url": NOTION_URL, "catalog_entry_id": "notion"}


async def test_list_mcp_catalog_returns_every_field_of_each_entry(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    cloud_api.get(CATALOG_PATH).respond(200, json=[NOTION, SALESFORCE])

    result = await mcp_client.call_tool("list_mcp_catalog", {})

    assert result.structured_content == {"catalog_entries": [NOTION, SALESFORCE]}


async def test_list_mcp_catalog_returns_a_field_that_cloud_adds_later(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    entry = {**NOTION, "documentation_url": "https://developers.notion.com"}
    cloud_api.get(CATALOG_PATH).respond(200, json=[entry])

    result = await mcp_client.call_tool("list_mcp_catalog", {})

    assert result.structured_content == {"catalog_entries": [entry]}


@pytest.mark.parametrize(
    "name", [{}, {"name": "Notion (legal)"}], ids=["entry's name", "own name"]
)
async def test_create_mcp_connection_sends_the_catalog_entry_instead_of_a_url(
    mcp_client: Client[Any],
    cloud_api: respx.MockRouter,
    name: dict[str, str],
):
    saved = {**FROM_NOTION, **name}
    route = cloud_api.post(CONNECTIONS_PATH).respond(
        201, json=connection_response(**saved)
    )

    result = await mcp_client.call_tool(
        "create_mcp_connection", {"catalog_entry_id": "notion", **name}
    )

    assert request_body(route.calls.last.request) == {
        "catalog_entry_id": "notion",
        "oauth": None,
        "headers": [],
        **name,
    }
    assert result.structured_content == {
        "setup": "client_cannot_open_links",
        "connection": connection_result(**saved),
    }


@pytest.mark.parametrize("mode", ["auto", "legacy"])
async def test_create_mcp_connection_from_an_entry_opens_its_setup_page(
    cloud_api: respx.MockRouter, mode: str
):
    create = cloud_api.post(CONNECTIONS_PATH).respond(
        201, json=connection_response(**FROM_NOTION)
    )
    cloud_api.get(CONNECTION_PATH).respond(
        200, json=connection_response("authorized", **FROM_NOTION)
    )
    opened_urls: list[str] = []

    async with Client(
        build_server(),
        mode=mode,
        elicitation_handler=browser_user("accept", opened_urls),
    ) as client:
        result = await client.call_tool(
            "create_mcp_connection", {"catalog_entry_id": "notion"}
        )

    assert create.call_count == 1
    assert opened_urls == [SETUP_URL]
    assert result.structured_content == {
        "setup": "opened",
        "connection": connection_result("authorized", **FROM_NOTION),
    }


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        ({"catalog_entry_id": "notion", "url": NOTION_URL}, "not both"),
        ({"name": "Linear (eddie)"}, "Send `catalog_entry_id`"),
        ({"url": LINEAR_URL}, "needs a `name`"),
    ],
    ids=["entry and url", "neither", "url without a name"],
)
async def test_create_mcp_connection_refuses_an_unclear_server_before_any_request(
    mcp_client: Client[Any],
    cloud_api: respx.MockRouter,
    arguments: dict[str, str],
    message: str,
):
    result = await mcp_client.call_tool(
        "create_mcp_connection", arguments, raise_on_error=False
    )

    assert message in error_text(result)
    assert not cloud_api.calls


async def test_create_mcp_connection_reports_why_cloud_refused_an_entry(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    detail = "The catalog has no entry 'slack'."
    cloud_api.post(CONNECTIONS_PATH).respond(422, json={"detail": detail})

    result = await mcp_client.call_tool(
        "create_mcp_connection", {"catalog_entry_id": "slack"}, raise_on_error=False
    )

    assert detail in error_text(result)


async def test_connection_reads_name_the_catalog_entry_each_one_came_from(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    from_entry = connection_response("authorized", **FROM_NOTION)
    from_url = connection_response("authorized")
    cloud_api.get(CONNECTIONS_PATH).respond(200, json=[from_entry, from_url])
    cloud_api.get(CONNECTION_PATH).respond(200, json=from_entry)

    listed = await mcp_client.call_tool("list_mcp_connections", {})
    read = await mcp_client.call_tool(
        "get_mcp_connection", {"connection_id": CONNECTION_ID}
    )

    assert listed.structured_content == {
        "mcp_connections": [
            connection_result("authorized", **FROM_NOTION),
            connection_result("authorized"),
        ]
    }
    assert read.structured_content == connection_result("authorized", **FROM_NOTION)
