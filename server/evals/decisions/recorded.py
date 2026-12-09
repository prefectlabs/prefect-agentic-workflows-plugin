"""Results for the stub server, recorded from the full evaluations' transcripts.

The results describe a workspace with no MCP connections, Secret blocks,
deployments, or flows, and the `prefect` model provider connection. IDs and
links are placeholders. Results that depend on the call, such as a new MCP
connection, are built from its arguments, with IDs that are the same for the
same arguments.

`get_schema` returns the schema in `fixtures/get_schema.json`, recorded for
plan schema version 0.5. Record it again when the skill moves to a newer
version.
"""

import json
import uuid
from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).parent / "fixtures"
ACCOUNT_ID = "00000000-0000-4000-8000-000000000001"
WORKSPACE_ID = "00000000-0000-4000-8000-000000000002"
API_URL = (
    f"https://api.prefect.cloud/api/accounts/{ACCOUNT_ID}/workspaces/{WORKSPACE_ID}"
)
APP_URL = f"https://app.prefect.cloud/account/{ACCOUNT_ID}/workspace/{WORKSPACE_ID}"
ACTOR_ID = "00000000-0000-4000-8000-000000000003"
TIMESTAMP = "2026-12-09T12:00:00.000000Z"
ID_NAMESPACE = uuid.UUID("00000000-0000-4000-8000-000000000000")


def stable_id(*parts: Any) -> str:
    """Return a UUID that is the same each time for the same parts."""
    return str(uuid.uuid5(ID_NAMESPACE, json.dumps(parts, sort_keys=True)))


# Each provider's models, as `list_providers` returned them.
MODELS = {
    "anthropic": [
        "claude-fable-5-1",
        "claude-opus-5-5",
        "claude-sonnet-5-5",
        "claude-haiku-5-5",
    ],
    "openai": ["gpt-6-astra", "gpt-6.1-sol", "gpt-6-luna"],
    "vertex": [
        "claude-fable-5-1",
        "claude-opus-5-5",
        "claude-sonnet-5-5",
        "claude-haiku-5-5",
    ],
    "prefect": [
        "gpt-6.1-sol",
        "gpt-6-luna",
        "claude-opus-5-5",
        "claude-sonnet-5-5",
        "claude-haiku-5-5",
    ],
}

# What `discover_mcp_server` returned for each server the cases use.
DISCOVERED_SERVERS: dict[str, dict[str, Any]] = {
    "https://mcp.linear.app/mcp": {
        "requires_auth": True,
        "oauth": {
            "issuer": "https://mcp.linear.app",
            "supports_dcr": True,
            "scopes_supported": ["read", "write"],
            "supports_id_token": True,
        },
    },
    "https://mcp.stripe.com": {
        "requires_auth": True,
        "oauth": {
            "issuer": "https://access.stripe.com/mcp",
            "supports_dcr": True,
            "scopes_supported": ["mcp"],
            "supports_id_token": False,
        },
    },
}


def discover_mcp_server(arguments: dict[str, Any]) -> dict[str, Any]:
    url = str(arguments.get("url", "")).rstrip("/")
    return DISCOVERED_SERVERS.get(url, {"requires_auth": False, "oauth": None})


def connection(arguments: dict[str, Any]) -> dict[str, Any]:
    """Return the connection `create_mcp_connection` saves for these arguments."""
    connection_id = stable_id("mcp_connection", arguments)
    oauth = arguments.get("oauth")
    headers = arguments.get("headers") or []
    return {
        "id": connection_id,
        "name": arguments.get("name"),
        "url": arguments.get("url"),
        "auth_method": "oauth" if oauth is not None else "headers",
        "status": {
            "state": "authorization_needed",
            "reason": None,
            "access_expires_at": None,
        },
        "headers": [
            {
                "name": header.get("name"),
                "value_prefix": header.get("value_prefix"),
                "has_value": False,
            }
            for header in headers
            if isinstance(header, dict)
        ],
        "oauth": None
        if oauth is None
        else {
            "bearer_token_source": "access_token",
            "scopes": list(oauth.get("scopes") or []),
            "issuer": None,
            "supports_dcr": None,
            "service_identity": oauth.get("service_identity"),
        },
        "last_check": None,
        "setup_url": f"{APP_URL}/mcp-connections/{connection_id}/setup",
        "created_by_actor_id": ACTOR_ID,
    }


def create_mcp_connection(arguments: dict[str, Any]) -> dict[str, Any]:
    # The SDK's client doesn't open the setup page, so the agent sends the link.
    return {"setup": "declined", "connection": connection(arguments)}


def flow(arguments: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": stable_id("flow", arguments.get("name")),
        "created": TIMESTAMP,
        "updated": TIMESTAMP,
        "name": arguments.get("name"),
        "tags": [],
        "labels": {},
        "created_by": None,
        "updated_by": None,
        "archived": False,
        "archived_at": None,
    }


RESULTS: dict[str, Any] = {
    "get_workspace": {
        "name": "acme-corp/workflows",
        "api_url": API_URL,
        "app_url": APP_URL,
    },
    "list_mcp_connections": {"mcp_connections": []},
    "list_secret_blocks": {"secret_blocks": []},
    "list_deployments": {"deployments": [], "has_more": False},
    "list_provider_connections": {
        "provider_connections": [
            {
                "id": stable_id("provider_connection", "prefect"),
                "name": "prefect",
                "provider": {"type": "prefect"},
            }
        ]
    },
    "list_providers": {
        "providers": [
            {
                "type": provider,
                "models": [{"id": model} for model in models],
                "add_url": None
                if provider == "prefect"
                else f"{APP_URL}/agentic-model-providers?add={provider}",
            }
            for provider, models in MODELS.items()
        ]
    },
    "get_schema": json.loads((FIXTURES / "get_schema.json").read_text()),
    "discover_mcp_server": discover_mcp_server,
    "create_mcp_connection": create_mcp_connection,
    "validate_plan": {"valid": True, "errors": []},
    "get_or_create_flow": lambda arguments: {"created": True, "flow": flow(arguments)},
    "get_plan": {"active_version": None},
    "list_schedules": {"schedules": []},
}
