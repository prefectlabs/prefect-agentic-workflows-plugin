"""Requests the harness sends to the Prefect Cloud sandbox workspace.

The harness uses these to seed the state a scenario starts from, to record
the state of a run's flows after the conversation, and to delete the flows
and MCP connections of a test session. Every flow the harness creates or
deletes has a name that starts with the session's prefix. Every MCP
connection it deletes has the prefix in its name, or was created by the
agent in a run of the session.

Before its first run, a session also deletes the flows and MCP connections
that earlier sessions left, such as a CI job that was cancelled before its
cleanup. It deletes only those with a session prefix in the name that were
created more than `STALE_AGE` ago. Other flows and connections in the
workspace are never changed.

Deleting a flow also deletes its execution plan, its plan versions, its
schedules, and its runs.
"""

import os
import re
import secrets
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import httpx

from evals.record import FlowState
from prefect_agentic_workflows_mcp.tools.runs import STOP_WAITING_STATUSES
from prefect_agentic_workflows_mcp.workspace_api import is_cloud_workspace_api_url

API_URL_VARIABLE = "PREFECT_API_URL"
API_KEY_VARIABLE = "PREFECT_API_KEY"
MISSING_CREDENTIALS_MESSAGE = (
    "The evaluations run against a Prefect Cloud sandbox workspace. Set "
    "PREFECT_API_URL to the sandbox's workspace API URL and PREFECT_API_KEY to "
    "an API key for it, then run them again. Missing: {missing}."
)
NOT_CLOUD_MESSAGE = (
    "PREFECT_API_URL is {api_url}, which is not a Prefect Cloud workspace API "
    "URL. Set it to the sandbox's URL, which looks like "
    "https://api.prefect.cloud/api/accounts/<id>/workspaces/<id>."
)
SECRET_BLOCK_TYPE_SLUG = "secret"
PLACEHOLDER_SECRET_VALUE = "Bearer eval-placeholder-token"
PAGE_SIZE = 200
TIMEOUT_SECONDS = 30.0
RUN_POLL_SECONDS = 5.0
# A prefix from `session_prefix()`, anywhere in a name.
SESSION_PREFIX_PATTERN = re.compile(r"\beval-[0-9a-f]{6}-")
# The CI job's `timeout-minutes`. No session in CI runs longer than this.
LONGEST_SESSION = timedelta(minutes=60)
# Sessions for other pull requests run at the same time in the same sandbox,
# so a session deletes only what is older than any running session.
STALE_AGE = timedelta(hours=2)
MCP_CONNECTIONS_PATH = "/agentic/mcp-connections"


class SandboxConfigError(Exception):
    """The environment doesn't name a Prefect Cloud workspace and API key."""


@dataclass(frozen=True)
class Credentials:
    api_url: str
    api_key: str = field(repr=False)


def read_credentials(environ: dict[str, str] | None = None) -> Credentials:
    """Return the sandbox's API URL and key from the environment.

    Raises `SandboxConfigError` with a message that says what to set when
    either one is missing, or when the URL isn't a Cloud workspace URL.
    """
    environ = dict(os.environ) if environ is None else environ
    api_url = environ.get(API_URL_VARIABLE, "")
    api_key = environ.get(API_KEY_VARIABLE, "")
    missing = [
        name
        for name, value in [(API_URL_VARIABLE, api_url), (API_KEY_VARIABLE, api_key)]
        if not value
    ]
    if missing:
        raise SandboxConfigError(
            MISSING_CREDENTIALS_MESSAGE.format(missing=", ".join(missing))
        )
    if not is_cloud_workspace_api_url(api_url):
        raise SandboxConfigError(NOT_CLOUD_MESSAGE.format(api_url=api_url))
    return Credentials(api_url.rstrip("/"), api_key)


def session_prefix() -> str:
    """Return a new flow-name prefix for one test session, such as `eval-3f9a1c-`."""
    return f"eval-{secrets.token_hex(3)}-"


class SandboxApi:
    """Sends requests to the sandbox workspace with `httpx`.

    Raises `httpx.HTTPStatusError` for an error response that a method
    doesn't expect.
    """

    def __init__(self, credentials: Credentials, client: httpx.Client | None = None):
        self.credentials = credentials
        self.client = client or httpx.Client(
            base_url=credentials.api_url,
            headers={"Authorization": f"Bearer {credentials.api_key}"},
            timeout=TIMEOUT_SECONDS,
        )

    def close(self) -> None:
        self.client.close()

    def send(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        response = self.client.request(method, path, **kwargs)
        response.raise_for_status()
        return response

    # Seeding a scenario's starting state.

    def create_flow(self, name: str) -> dict[str, Any]:
        """Create a flow, or return the existing flow with this name."""
        return self.send("POST", "/flows/", json={"name": name, "tags": []}).json()

    def publish_version(self, flow_id: str, plan: dict[str, Any]) -> dict[str, Any]:
        """Save a plan version of the flow and make it the active version."""
        versions = f"/flows/{flow_id}/execution-plan/versions"
        version = self.send("POST", versions, json={"plan": plan}).json()
        self.send("POST", f"{versions}/{version['id']}/activate")
        return version

    def create_schedule(
        self,
        flow_id: str,
        name: str,
        schedule: dict[str, Any],
        parameters: dict[str, Any],
    ) -> dict[str, Any]:
        """Create an inactive schedule, so it never starts a run."""
        return self.send(
            "POST",
            f"/flows/{flow_id}/execution-plan/schedules",
            json={
                "name": name,
                "active": False,
                "schedule": schedule,
                "parameters": parameters,
            },
        ).json()

    def prefect_provider_connection_id(self) -> str:
        """Return the ID of the provider connection that runs Prefect's models.

        Every workspace has this connection.
        """
        connections = self.send("GET", "/agentic/provider-connections").json()
        return next(
            connection["id"]
            for connection in connections
            if connection["provider"]["type"] == "prefect"
        )

    def start_run(self, flow_id: str) -> dict[str, Any]:
        """Start a run of the flow's active plan version, with no parameters."""
        return self.send(
            "POST", f"/flows/{flow_id}/execution-plan/runs", json={"parameters": {}}
        ).json()

    def wait_for_run_end(
        self, flow_run_id: str, timeout_seconds: float
    ) -> dict[str, Any]:
        """Read the run every few seconds until it ends, and return the last read.

        A run ends as `completed`, `failed`, `cancelled`, or `blocked`. Raises
        `TimeoutError` when the run hasn't ended after `timeout_seconds`.
        """
        deadline = time.monotonic() + timeout_seconds
        while True:
            run = self.send("GET", f"/flow_runs/{flow_run_id}/execution-plan").json()
            if run["status"] in STOP_WAITING_STATUSES:
                return run
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Run {flow_run_id} is still {run['status']} after "
                    f"{timeout_seconds:.0f} seconds."
                )
            time.sleep(RUN_POLL_SECONDS)

    def ensure_secret_block(self, name: str) -> None:
        """Create a Secret block with a placeholder value unless one has this name.

        The block is shared by every session, and the harness never deletes it.
        """
        found = self.client.get(
            f"/block_types/slug/{SECRET_BLOCK_TYPE_SLUG}/block_documents/name/{name}",
            params={"include_secrets": False},
        )
        if found.status_code != 404:
            found.raise_for_status()
            return
        block_type = self.send(
            "GET", f"/block_types/slug/{SECRET_BLOCK_TYPE_SLUG}"
        ).json()
        schemas = self.send(
            "POST",
            "/block_schemas/filter",
            json={
                "block_schemas": {"block_type_id": {"any_": [block_type["id"]]}},
                "limit": 1,
            },
        ).json()
        created = self.client.post(
            "/block_documents/",
            json={
                "name": name,
                "data": {"value": PLACEHOLDER_SECRET_VALUE},
                "block_schema_id": schemas[0]["id"],
                "block_type_id": block_type["id"],
            },
        )
        # Another session created the block between the read and this request.
        if created.status_code != 409:
            created.raise_for_status()

    # Reading and deleting the flows of a prefix.

    def flows_with_prefix(self, prefix: str) -> list[dict[str, Any]]:
        """Return every flow whose name starts with `prefix`.

        Cloud's `like_` filter matches the text anywhere in the name and
        ignores case, so this checks the start of each name too.
        """
        flows: list[dict[str, Any]] = []
        offset = 0
        while True:
            page = self.send(
                "POST",
                "/flows/filter",
                json={
                    "flows": {"name": {"like_": prefix}},
                    "sort": "NAME_ASC",
                    "limit": PAGE_SIZE,
                    "offset": offset,
                },
            ).json()
            flows.extend(flow for flow in page if flow["name"].startswith(prefix))
            if len(page) < PAGE_SIZE:
                return flows
            offset += PAGE_SIZE

    def delete_flows_with_prefix(self, prefix: str) -> list[str]:
        """Delete every flow whose name starts with `prefix`, and return their names.

        Raises `ValueError` for a prefix that isn't an evaluation prefix, so a
        mistake can't delete other flows in the workspace. Tries every flow
        before it raises `RuntimeError` for the ones it couldn't delete.
        """
        require_eval_prefix(prefix, "flows")
        return self.delete_each("flows", "/flows", self.flows_with_prefix(prefix))

    def delete_stale_flows(
        self, now: datetime, min_age: timedelta = STALE_AGE
    ) -> list[str]:
        """Delete each flow that an earlier session left, and return their names.

        A flow is deleted when its name starts with a session prefix, such as
        `eval-3f9a1c-`, and it was created at least `min_age` before `now`.
        `now` must have a time zone. Raises `ValueError` for a `min_age` that
        isn't longer than `LONGEST_SESSION`, so a mistake can't delete the
        flows of a session that is running. Tries every flow before it raises
        `RuntimeError` for the ones it couldn't delete.
        """
        require_stale_age(min_age, "flows")
        cutoff = now - min_age
        stale = [
            flow
            for flow in self.flows_with_prefix("eval-")
            if SESSION_PREFIX_PATTERN.match(flow["name"])
            and created_before(flow, cutoff)
        ]
        return self.delete_each("flows", "/flows", stale)

    def delete_each(
        self, objects: str, path: str, items: list[dict[str, Any]]
    ) -> list[str]:
        """Delete each item at `{path}/{id}`, and return their names.

        An item that is already gone counts as deleted, because another
        session can delete it first. Tries every item before it raises
        `RuntimeError` for the ones it couldn't delete.
        """
        deleted: list[str] = []
        failed: list[str] = []
        for item in items:
            response = self.client.delete(f"{path}/{item['id']}")
            if response.is_success or response.status_code == 404:
                deleted.append(item["name"])
            else:
                failed.append(f"{item['name']} (HTTP {response.status_code})")
        if failed:
            raise RuntimeError(f"Could not delete these {objects}: {', '.join(failed)}")
        return deleted

    def flow_state(self, flow: dict[str, Any]) -> FlowState:
        """Read a flow's active version, plan versions, and schedules."""
        plan_path = f"/flows/{flow['id']}/execution-plan"
        active = self.send("GET", plan_path).json().get("active_version") or {}
        versions: list[dict[str, Any]] = []
        page = 1
        while True:
            body = self.send(
                "GET", f"{plan_path}/versions", params={"page": page}
            ).json()
            versions.extend(body.get("results") or [])
            if page >= int(body.get("pages") or 1):
                break
            page += 1
        versions.sort(key=lambda version: str(version.get("created", "")))
        schedules = self.send("GET", f"{plan_path}/schedules").json()
        return FlowState(
            id=str(flow["id"]),
            name=flow["name"],
            active_version_id=str(active["id"]) if active.get("id") else None,
            active_plan=active.get("plan"),
            version_ids=[str(version["id"]) for version in versions],
            schedules=list(schedules.get("schedules") or []),
        )

    def snapshot(self, prefix: str) -> dict[str, FlowState]:
        """Return the state of each flow whose name starts with `prefix`.

        The keys are the flow names without the prefix.
        """
        return {
            flow["name"].removeprefix(prefix): self.flow_state(flow)
            for flow in self.flows_with_prefix(prefix)
        }

    def delete_mcp_connections(
        self, prefix: str, connection_ids: list[str]
    ) -> list[str]:
        """Delete each MCP connection whose name contains `prefix` or whose ID is
        in `connection_ids`, and return their names.

        A connection's name is the provider and the account, so a scenario
        puts the run's prefix in the account name, such as
        `Linear (eval-3f9a1c-2-acme)`. The agent names the connections it
        creates, so a name can leave out the prefix; a run passes their IDs
        too. Raises `ValueError` for a prefix that isn't an evaluation prefix.
        Tries every connection before it raises `RuntimeError` for the ones it
        couldn't delete.
        """
        require_eval_prefix(prefix, "MCP connections")
        matching = [
            connection
            for connection in self.send("GET", MCP_CONNECTIONS_PATH).json()
            if prefix in connection["name"] or connection["id"] in connection_ids
        ]
        return self.delete_each("MCP connections", MCP_CONNECTIONS_PATH, matching)

    def delete_stale_mcp_connections(
        self, now: datetime, min_age: timedelta = STALE_AGE
    ) -> list[str]:
        """Delete each MCP connection that an earlier session left, and return
        their names.

        A connection is deleted when its name contains a session prefix, such
        as `Linear (eval-3f9a1c-2-acme)`, and it was created at least
        `min_age` before `now`. A connection that the agent named without the
        prefix is kept, because only the session that created it has its ID.
        `now` must have a time zone. Raises `ValueError` for a `min_age` that
        isn't longer than `LONGEST_SESSION`, so a mistake can't delete the
        connections of a session that is running. Tries every connection
        before it raises `RuntimeError` for the ones it couldn't delete.
        """
        require_stale_age(min_age, "MCP connections")
        cutoff = now - min_age
        stale = [
            connection
            for connection in self.send("GET", MCP_CONNECTIONS_PATH).json()
            if SESSION_PREFIX_PATTERN.search(connection["name"])
            and created_before(connection, cutoff)
        ]
        return self.delete_each("MCP connections", MCP_CONNECTIONS_PATH, stale)


def require_eval_prefix(prefix: str, objects: str) -> None:
    """Raise `ValueError` unless `prefix` is an evaluation prefix with a session ID.

    A mistake can then never delete other `objects` in the workspace.
    """
    if not prefix.startswith("eval-") or len(prefix) <= len("eval-"):
        raise ValueError(f"Refusing to delete {objects} with the prefix {prefix!r}.")


def require_stale_age(min_age: timedelta, objects: str) -> None:
    """Raise `ValueError` unless `min_age` is longer than `LONGEST_SESSION`.

    A mistake can then never delete the `objects` of a CI session that is
    running.
    """
    if min_age <= LONGEST_SESSION:
        raise ValueError(
            f"Refusing to delete {objects} created less than {min_age} ago. A "
            f"session can run for {LONGEST_SESSION}."
        )


def created_before(item: dict[str, Any], cutoff: datetime) -> bool:
    """Return whether the API object `item` was created before `cutoff`.

    An object without a `created` time is never counted as created before.
    """
    created = item.get("created")
    return created is not None and datetime.fromisoformat(created) < cutoff
