"""A tool that reads one node activation's logs, split by attempt.

A code node writes its dependency install's output, its script's stdout and
stderr, and the traceback of a script that raised to the task run of its
activation, one log for each line. An activation's ID is its task run's ID,
and each item of a mapped node has its own activation. A retry runs in the
same task run, so the logs of every attempt share it.

The task run's state change events say when each attempt started and ended:
each Running state starts an attempt, and each AwaitingRetry state ends a
failed one with its failure code. The tool reads an attempt's logs from its
start to the next attempt's start, as the run view in Prefect Cloud does.
"""

import logging
from asyncio import gather
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field

from prefect_agentic_workflows_mcp.parameters import FlowRunId, WorkspaceId
from prefect_agentic_workflows_mcp.tools import tool
from prefect_agentic_workflows_mcp.tools.run_activity import (
    MAX_RESULT_CHARACTERS,
    cut_content,
    json_length,
)
from prefect_agentic_workflows_mcp.workspace_api import WorkspaceApi, read_json

# The logs route returns at most 200 logs in one page.
LOGS_PAGE_LIMIT = 200
# The events route returns at most 50 events in one page. The tool reads at
# most 4 pages, as the run view in Prefect Cloud does.
EVENTS_PAGE_LIMIT = 50
MAX_EVENT_PAGES = 4
# A task run can be recorded after its first state change events, so the read
# of its events starts this long before the task run was created.
EVENTS_LEAD = timedelta(hours=1)
# The read ends this long after now, so a clock that runs behind Prefect
# Cloud's doesn't leave out the latest event.
EVENTS_MARGIN = timedelta(minutes=5)

# The longest message of a log in `get_node_logs`. An error keeps more,
# because it is usually the traceback that explains the failure.
MESSAGE_CHARACTERS = 2_000
ERROR_MESSAGE_CHARACTERS = 10_000

# The levels of the logs that `get_node_logs` keeps first.
ERROR_LEVELS = {"ERROR", "CRITICAL"}

# Where a log came from, by its logger. The runner writes the traceback of a
# script that raised.
LOG_SOURCES = {
    "prefect.code_node.install": "install",
    "prefect.code_node.stdout": "stdout",
    "prefect.code_node.stderr": "stderr",
    "prefect.code_node": "runner",
}
UNKNOWN_ACTIVATION_MESSAGE = (
    "Prefect Cloud has no node activation {activation_id}. Pass the "
    "`activation_id` of a node or a mapped item from `get_run`. A mapped node "
    "has none of its own."
)
OTHER_RUN_MESSAGE = (
    "Activation {activation_id} is part of run {other_run}, not {flow_run_id}. "
    "Pass the `activation_id` of a node or a mapped item from `get_run` of the "
    "same run."
)
UNKNOWN_ATTEMPT_MESSAGE = (
    "Activation {activation_id} has no attempt {attempt} in its state change "
    "events. {known} Call `get_node_logs` without `attempt` to read all its logs."
)
AWAITING_RETRY = "AwaitingRetry"
# How an attempt that a terminal state ended went, by the state's type.
TERMINAL_STATUSES = {
    "COMPLETED": "completed",
    "FAILED": "failed",
    "CRASHED": "crashed",
    "CANCELLED": "cancelled",
}


@dataclass
class Attempt:
    """One attempt of a task run, as its state change events show it.

    When the events show no attempt, one `Attempt` with no number, status, or
    times stands for the whole task run.
    """

    number: int | None
    started_at: str | None
    status: str | None = "running"
    failure_code: str | None = None
    ended_at: str | None = None


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def failure_code(event: dict[str, Any]) -> str | None:
    """Return the failure code that an AwaitingRetry state carries, or None."""
    state = (event.get("payload") or {}).get("validated_state") or {}
    return (state.get("state_details") or {}).get("failure_code")


def run_count_of(resource: dict[str, Any]) -> int:
    """Return the task run's count of attempts when the state was set, or 0."""
    try:
        return int(resource.get("prefect.run-count", 0))
    except ValueError:
        return 0


def attempts_from_events(events: list[dict[str, Any]]) -> list[Attempt]:
    """Return a task run's attempts, oldest first, from its state change events."""
    attempts: list[Attempt] = []
    for event in sorted(events, key=lambda event: parse_time(event["occurred"])):
        resource = event["resource"]
        state_type = resource.get("prefect.state-type")
        state_name = resource.get("prefect.state-name")
        current = attempts[-1] if attempts else None
        if state_type == "RUNNING":
            # A retry started, so the attempt before it failed, even when the
            # state that ended it is lost.
            if current is not None and current.status == "running":
                current.status = "failed"
            # Each attempt keeps the number its task run gave it, so a lost
            # Running state leaves a gap and doesn't renumber the others.
            previous = (current.number or 0) if current is not None else 0
            run_count = run_count_of(resource)
            attempts.append(
                Attempt(
                    number=run_count if run_count > previous else previous + 1,
                    started_at=event["occurred"],
                )
            )
            continue
        if current is None:
            continue
        if state_name == AWAITING_RETRY:
            current.status = "failed"
            current.failure_code = failure_code(event)
            current.ended_at = event["occurred"]
            continue
        if state_type in TERMINAL_STATUSES:
            current.status = TERMINAL_STATUSES[state_type]
            current.ended_at = event["occurred"]
    return attempts


def log_windows(attempts: list[Attempt]) -> list[tuple[str | None, str | None]]:
    """Return the start and end of each attempt's logs.

    An attempt's logs run from its start to the next attempt's start. The
    first attempt's have no start, so a log written before its Running state
    still shows, and the last attempt's have no end.
    """
    starts = [attempt.started_at for attempt in attempts]
    return [
        (None if index == 0 else start, (starts[index + 1 :] or [None])[0])
        for index, start in enumerate(starts)
    ]


def log_entry(record: dict[str, Any]) -> dict[str, Any]:
    """Return one log as `get_node_logs` returns it."""
    limit = (
        ERROR_MESSAGE_CHARACTERS
        if record["level"] >= logging.ERROR
        else MESSAGE_CHARACTERS
    )
    return {
        "timestamp": record["timestamp"],
        "source": LOG_SOURCES.get(record["name"], "other"),
        "level": logging.getLevelName(int(record["level"])),
        "message": cut_content(record["message"], limit),
    }


def fit_logs(result: dict[str, Any]) -> None:
    """Leave logs out of `result` until it fits the character limit.

    The errors are kept first, then the other logs, the latest first in each
    group, until the next log doesn't fit. Each attempt's `logs_left_out`
    counts the logs that its list leaves out.
    """
    attempts = result["attempts"]
    logs = [attempt["logs"] for attempt in attempts]
    for attempt in attempts:
        attempt["logs"] = []
    room = MAX_RESULT_CHARACTERS - json_length(result)
    places = [
        (index, position)
        for index, entries in enumerate(logs)
        for position in range(len(entries))
    ]
    places.sort(
        key=lambda place: (logs[place[0]][place[1]]["level"] in ERROR_LEVELS, place),
        reverse=True,
    )
    kept: set[tuple[int, int]] = set()
    for index, position in places:
        # A comma separates the log from the one before it.
        length = json_length(logs[index][position]) + 1
        if length > room:
            break
        room -= length
        kept.add((index, position))
    for index, (attempt, entries) in enumerate(zip(attempts, logs, strict=True)):
        attempt["logs"] = [
            entry for position, entry in enumerate(entries) if (index, position) in kept
        ]
        attempt["logs_left_out"] += len(entries) - len(attempt["logs"])


def register(mcp: FastMCP[Any], api: WorkspaceApi) -> None:
    """Add the node logs tool to `mcp`."""

    async def read_events(
        activation_id: UUID, created: str, workspace_id: WorkspaceId
    ) -> list[dict[str, Any]]:
        since = parse_time(created) - EVENTS_LEAD
        until = datetime.now(UTC) + EVENTS_MARGIN
        body = {
            "filter": {
                "occurred": {"since": since.isoformat(), "until": until.isoformat()},
                "event": {"prefix": ["prefect.task-run."]},
                "resource": {"id": [f"prefect.task-run.{activation_id}"]},
                "order": "ASC",
            },
            "limit": EVENTS_PAGE_LIMIT,
        }
        page = await api.call(
            "POST", "/events/filter", json=body, workspace_id=workspace_id
        )
        events = list(page["events"])
        for _ in range(MAX_EVENT_PAGES - 1):
            if not page.get("next_page"):
                break
            # The next page's URL carries a signed token for the same filter.
            query = parse_qs(urlsplit(page["next_page"]).query)
            page = await api.call(
                "GET",
                "/events/filter/next",
                params={"page-token": query["page-token"][0]},
                workspace_id=workspace_id,
            )
            events.extend(page["events"])
        return events

    async def read_log_page(
        flow_run_id: UUID,
        activation_id: UUID,
        bounds: dict[str, str],
        sort: str,
        workspace_id: WorkspaceId,
    ) -> list[dict[str, Any]]:
        body = {
            "logs": {
                "flow_run_id": {"any_": [str(flow_run_id)]},
                "task_run_id": {"any_": [str(activation_id)]},
                "timestamp": bounds,
            },
            "sort": sort,
            "limit": LOGS_PAGE_LIMIT,
            "offset": 0,
        }
        return await api.call(
            "POST", "/logs/filter", json=body, workspace_id=workspace_id
        )

    async def read_logs(
        flow_run_id: UUID,
        activation_id: UUID,
        start: str | None,
        end: str | None,
        workspace_id: WorkspaceId,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Return the logs of one attempt's window, oldest first, and whether
        some logs between its first and its latest page were not read.

        The latest logs usually explain a failure, and the first ones show the
        install and the script's start, so a long attempt's middle is left out.
        """
        bounds: dict[str, str] = {}
        if start is not None:
            bounds["after_"] = start
        if end is not None:
            bounds["before_"] = end
        latest = await read_log_page(
            flow_run_id, activation_id, bounds, "TIMESTAMP_DESC", workspace_id
        )
        records = {record["id"]: record for record in latest}
        unread = False
        if len(latest) == LOGS_PAGE_LIMIT:
            first = await read_log_page(
                flow_run_id, activation_id, bounds, "TIMESTAMP_ASC", workspace_id
            )
            unread = not records.keys() & {record["id"] for record in first}
            records.update((record["id"], record) for record in first)
        # The time filter includes its bounds, and a log at the next attempt's
        # start belongs to that attempt.
        kept = [
            record
            for record in records.values()
            if end is None or parse_time(record["timestamp"]) < parse_time(end)
        ]
        kept.sort(key=lambda record: parse_time(record["timestamp"]))
        return kept, unread

    @tool(mcp, read_only=True)
    async def get_node_logs(
        flow_run_id: FlowRunId,
        activation_id: Annotated[
            UUID,
            Field(
                description=(
                    "ID of one node activation, from a node's `activation_id` "
                    "or a mapped item's `activation_id` in `get_run`."
                ),
            ),
        ],
        attempt: Annotated[
            int | None,
            Field(
                ge=1,
                description=(
                    "Number of one attempt to read, from `attempts`. Pass it to "
                    "read an attempt whose logs the full result left out."
                ),
            ),
        ] = None,
        workspace_id: WorkspaceId = None,
    ) -> dict[str, Any]:
        """Read the logs of one code node activation, split by attempt.

        Use it to explain why a code node failed: read the run with
        `get_run`, then pass a failed code node's `activation_id`. A mapped
        node has no `activation_id` of its own, so pass the `activation_id`
        of one of its `items`. For an agent node, use `get_run_activity`.

        Returns the activation's `state`, its `run_count` of attempts
        started, and `attempts` in start order. Each attempt has its
        `attempt` number, a `status` of `running`, `completed`, `failed`,
        `crashed`, or `cancelled`, and its times. `failure_code` is set on an
        attempt that was retried. The last attempt's code is the node's
        `failure.code` in `get_run`. `attempts` is empty before the first
        attempt starts.

        `logs` lists the attempt's logs, oldest first, each with its
        `timestamp`, `level`, `message`, and `source`: `install` for the
        dependency install, `stdout` and `stderr` for the script's output,
        `runner` for the traceback of a script that raised, or `other`. A
        Secret's exact value from `runtime.env` shows as `***`. A message is cut to
        2,000 characters, or 10,000 for an error, with `…[truncated]` at the
        end.

        The state change events of an attempt can arrive late or be lost.
        When `attempts` lists fewer attempts than `run_count`, a missing
        attempt's logs show under the attempt before it. When no event has
        arrived, one attempt with a null `attempt` holds every log.

        The result is at most 40,000 characters. To fit, it leaves out logs,
        and keeps the errors and the latest logs first. `logs_left_out`
        counts the logs that an attempt's list leaves out. Pass `attempt` to
        read one attempt. `logs_unread` is true when the attempt wrote 400
        logs or more: the list covers its first 200 and its latest 200, and
        can miss the logs between them.
        """
        # An activation's ID is its task run's ID.
        path = f"/task_runs/{activation_id}"
        response = await api.request("GET", path, workspace_id=workspace_id)
        if response.status_code == 404:
            raise ToolError(
                UNKNOWN_ACTIVATION_MESSAGE.format(activation_id=activation_id)
            )
        task_run = read_json(response, "GET", path)
        if task_run["flow_run_id"] != str(flow_run_id):
            raise ToolError(
                OTHER_RUN_MESSAGE.format(
                    activation_id=activation_id,
                    other_run=task_run["flow_run_id"],
                    flow_run_id=flow_run_id,
                )
            )
        state = task_run.get("state") or {}
        result: dict[str, Any] = {
            "state": {
                "type": state.get("type"),
                "name": state.get("name"),
                "message": state.get("message"),
            },
            "run_count": task_run["run_count"],
            "attempts": [],
        }
        events = await read_events(activation_id, task_run["created"], workspace_id)
        attempts = attempts_from_events(events)
        windows = log_windows(attempts)
        if attempt is not None:
            numbers = [each.number for each in attempts]
            if attempt not in numbers:
                known = (
                    f"Its attempts are {', '.join(str(n) for n in numbers)}."
                    if numbers
                    else "Prefect Cloud has no event of its attempts yet."
                )
                raise ToolError(
                    UNKNOWN_ATTEMPT_MESSAGE.format(
                        activation_id=activation_id, attempt=attempt, known=known
                    )
                )
            index = numbers.index(attempt)
            attempts, windows = [attempts[index]], [windows[index]]
        if not attempts:
            if not task_run["run_count"]:
                return result
            # The events can arrive late or be lost. The logs still explain
            # the failure, so they are returned without a split.
            attempts = [Attempt(number=None, started_at=None, status=None)]
            windows = [(None, None)]
        logs = await gather(
            *(
                read_logs(flow_run_id, activation_id, start, end, workspace_id)
                for start, end in windows
            )
        )
        result["attempts"] = [
            {
                "attempt": read.number,
                "status": read.status,
                "failure_code": read.failure_code,
                "started_at": read.started_at,
                "ended_at": read.ended_at,
                "logs": [log_entry(record) for record in records],
                "logs_left_out": 0,
                "logs_unread": unread,
            }
            for read, (records, unread) in zip(attempts, logs, strict=True)
        ]
        fit_logs(result)
        return result
