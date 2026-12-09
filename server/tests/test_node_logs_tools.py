"""Tests for `get_node_logs`, which reads one node activation's task run logs
and splits them by attempt.

A code node's retries run in one task run. Its state change events say when
each attempt started and ended, and the tool splits the task run's logs at
those times, as the run view in Prefect Cloud does. The tests fake the logs
route with the filter rules Cloud applies, so each attempt's read returns only
the records in its window.
"""

import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import respx
from fastmcp import Client
from support import (
    ACTIVATION_ID,
    FLOW_RUN_ID,
    WORKSPACE_API_URL,
    error_text,
    request_body,
)

TASK_RUN_PATH = f"/task_runs/{ACTIVATION_ID}"
TRACEBACK = (
    "Traceback (most recent call last):\n"
    '  File "script.py", line 12, in main\n'
    '    invoices = response.json()["data"]\n'
    "KeyError: 'data'"
)


def at(seconds: int) -> str:
    """Return a time in the run, `seconds` after 10:00 UTC, as Cloud writes it."""
    return f"2026-12-09T10:00:{seconds:02d}.000000Z"


def task_run_response(**overrides: Any) -> dict[str, Any]:
    """Return `GET /task_runs/{id}` for a code node activation that failed twice."""
    return {
        "id": ACTIVATION_ID,
        "flow_run_id": FLOW_RUN_ID,
        "name": "list_overdue_invoices",
        "created": at(0),
        "run_count": 2,
        "state_type": "FAILED",
        "state_name": "Failed",
        "state": {
            "type": "FAILED",
            "name": "Failed",
            "message": "A CodeNode's script raised an exception",
            "timestamp": at(20),
            "state_details": {},
        },
        **overrides,
    }


def state_event(
    name: str,
    state_type: str,
    seconds: int,
    *,
    run_count: int = 0,
    failure_code: str | None = None,
) -> dict[str, Any]:
    """Return one TaskRun state change event as the events route returns it."""
    details = {"failure_code": failure_code} if failure_code else {}
    return {
        "id": f"0193a000-0000-7000-8000-{seconds:012d}",
        "occurred": at(seconds),
        "event": f"prefect.task-run.{name}",
        "resource": {
            "prefect.resource.id": f"prefect.task-run.{ACTIVATION_ID}",
            "prefect.run-count": str(run_count),
            "prefect.state-name": name,
            "prefect.state-type": state_type,
        },
        "related": [
            {
                "prefect.resource.id": f"prefect.flow-run.{FLOW_RUN_ID}",
                "prefect.resource.role": "flow-run",
            }
        ],
        "payload": {
            "validated_state": {
                "type": state_type,
                "name": name,
                "message": "",
                "state_details": details,
            }
        },
    }


def retried_events() -> list[dict[str, Any]]:
    """The events of a task run whose first attempt raised and was retried, and
    whose second attempt raised too."""
    return [
        state_event("Pending", "PENDING", 0),
        state_event("Running", "RUNNING", 1, run_count=1),
        state_event(
            "AwaitingRetry", "SCHEDULED", 5, run_count=1, failure_code="script_failed"
        ),
        state_event("Running", "RUNNING", 15, run_count=2),
        state_event("Failed", "FAILED", 20, run_count=2),
    ]


def events_page(
    events: list[dict[str, Any]], next_page: str | None = None
) -> dict[str, Any]:
    return {"events": events, "total": len(events), "next_page": next_page}


def log_record(
    seconds: int, logger: str, message: str, level: int = 20
) -> dict[str, Any]:
    """Return one log as the logs route returns it."""
    return {
        "id": f"0193b000-0000-7000-8000-{seconds:012d}",
        "created": at(seconds),
        "name": logger,
        "level": level,
        "message": message,
        "timestamp": at(seconds),
        "flow_run_id": FLOW_RUN_ID,
        "task_run_id": ACTIVATION_ID,
    }


def retried_logs() -> list[dict[str, Any]]:
    """The logs of the two attempts in `retried_events`."""
    return [
        log_record(2, "prefect.code_node.install", "Using CPython 3.14.10"),
        log_record(3, "prefect.code_node.stdout", "listing overdue invoices"),
        log_record(4, "prefect.code_node", TRACEBACK, level=40),
        log_record(16, "prefect.code_node.install", "Using CPython 3.14.10"),
        log_record(17, "prefect.code_node.stdout", "listing overdue invoices"),
        log_record(18, "prefect.code_node", TRACEBACK, level=40),
    ]


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def fake_logs_route(records: list[dict[str, Any]]):
    """Return a side effect that answers `POST /logs/filter` from `records`.

    It applies the filters Cloud applies: the task run and flow run IDs, the
    timestamp bounds, which include their ends, the sort, and the page.
    """

    def respond(request: httpx.Request) -> httpx.Response:
        body = request_body(request)
        log_filter = body["logs"]
        bounds = log_filter.get("timestamp") or {}
        after = bounds.get("after_")
        before = bounds.get("before_")
        found = [
            record
            for record in records
            if record["task_run_id"] in log_filter["task_run_id"]["any_"]
            and record["flow_run_id"] in log_filter["flow_run_id"]["any_"]
            and (after is None or parse_time(record["timestamp"]) >= parse_time(after))
            and (
                before is None or parse_time(record["timestamp"]) <= parse_time(before)
            )
        ]
        found.sort(
            key=lambda record: parse_time(record["timestamp"]),
            reverse=body["sort"] == "TIMESTAMP_DESC",
        )
        offset = body.get("offset", 0)
        return httpx.Response(200, json=found[offset : offset + body["limit"]])

    return respond


def mock_activation(
    cloud_api: respx.MockRouter,
    *,
    task_run: dict[str, Any] | None = None,
    events: list[dict[str, Any]] | None = None,
    logs: list[dict[str, Any]] | None = None,
) -> None:
    cloud_api.get(TASK_RUN_PATH, name="task_run").respond(
        200, json=task_run or task_run_response()
    )
    cloud_api.post("/events/filter", name="events").respond(
        200, json=events_page(retried_events() if events is None else events)
    )
    cloud_api.post("/logs/filter", name="logs").mock(
        side_effect=fake_logs_route(retried_logs() if logs is None else logs)
    )


async def get_node_logs(client: Client[Any], **arguments: Any) -> dict[str, Any]:
    result = await client.call_tool(
        "get_node_logs",
        {"flow_run_id": FLOW_RUN_ID, "activation_id": ACTIVATION_ID, **arguments},
    )
    assert result.structured_content is not None
    return result.structured_content


def entry(seconds: int, source: str, message: str, level: str = "INFO") -> dict:
    """Return one log as `get_node_logs` returns it."""
    return {
        "timestamp": at(seconds),
        "source": source,
        "level": level,
        "message": message,
    }


# The logs of each attempt in `retried_logs`, as `get_node_logs` returns them.
FIRST_ATTEMPT_ENTRIES = [
    entry(2, "install", "Using CPython 3.14.10"),
    entry(3, "stdout", "listing overdue invoices"),
    entry(4, "runner", TRACEBACK, level="ERROR"),
]
SECOND_ATTEMPT_ENTRIES = [
    entry(16, "install", "Using CPython 3.14.10"),
    entry(17, "stdout", "listing overdue invoices"),
    entry(18, "runner", TRACEBACK, level="ERROR"),
]


async def test_get_node_logs_reads_state_events_from_before_the_task_run_was_recorded(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    mock_activation(cloud_api)

    before = datetime.now(UTC)
    await get_node_logs(mcp_client)

    body = request_body(cloud_api.routes["events"].calls.last.request)
    occurred = body["filter"].pop("occurred")
    # A task run can be recorded after its first events, so the read starts an
    # hour before it was created. It ends a little after now, so a clock that
    # runs behind Cloud's doesn't leave out the latest event.
    assert parse_time(occurred["since"]) == parse_time("2026-12-09T09:00:00Z")
    assert parse_time(occurred["until"]) > before
    assert body == {
        "filter": {
            "event": {"prefix": ["prefect.task-run."]},
            "resource": {"id": [f"prefect.task-run.{ACTIVATION_ID}"]},
            "order": "ASC",
        },
        "limit": 50,
    }


async def test_get_node_logs_splits_the_logs_of_each_attempt(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    mock_activation(cloud_api)

    result = await get_node_logs(mcp_client)

    assert result == {
        "state": {
            "type": "FAILED",
            "name": "Failed",
            "message": "A CodeNode's script raised an exception",
        },
        "run_count": 2,
        "attempts": [
            {
                "attempt": 1,
                "status": "failed",
                "failure_code": "script_failed",
                "started_at": at(1),
                "ended_at": at(5),
                "logs": FIRST_ATTEMPT_ENTRIES,
                "logs_left_out": 0,
                "logs_unread": False,
            },
            {
                "attempt": 2,
                "status": "failed",
                "failure_code": None,
                "started_at": at(15),
                "ended_at": at(20),
                "logs": SECOND_ATTEMPT_ENTRIES,
                "logs_left_out": 0,
                "logs_unread": False,
            },
        ],
    }


async def test_get_node_logs_numbers_attempts_by_run_count_when_events_are_lost(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    # The events are best effort. Here the AwaitingRetry state of attempt 1 and
    # the Running state of attempt 3 are lost.
    events = [
        state_event("Running", "RUNNING", 1, run_count=1),
        state_event("Running", "RUNNING", 15, run_count=2),
        state_event(
            "AwaitingRetry", "SCHEDULED", 20, run_count=2, failure_code="script_exited"
        ),
        state_event("Running", "RUNNING", 30, run_count=4),
        state_event("Failed", "FAILED", 40, run_count=4),
    ]
    mock_activation(
        cloud_api, task_run=task_run_response(run_count=4), events=events, logs=[]
    )

    result = await get_node_logs(mcp_client)

    assert [
        (attempt["attempt"], attempt["status"], attempt["failure_code"])
        for attempt in result["attempts"]
    ] == [(1, "failed", None), (2, "failed", "script_exited"), (4, "failed", None)]
    assert [attempt["ended_at"] for attempt in result["attempts"]] == [
        None,
        at(20),
        at(40),
    ]


async def test_get_node_logs_refuses_an_activation_of_another_run(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    other_run = "12121212-1212-1212-1212-121212121212"
    mock_activation(cloud_api, task_run=task_run_response(flow_run_id=other_run))

    result = await mcp_client.call_tool(
        "get_node_logs",
        {"flow_run_id": FLOW_RUN_ID, "activation_id": ACTIVATION_ID},
        raise_on_error=False,
    )

    assert error_text(result) == (
        f"Activation {ACTIVATION_ID} is part of run {other_run}, not "
        f"{FLOW_RUN_ID}. Pass the `activation_id` of a node or a mapped item "
        "from `get_run` of the same run."
    )
    assert not cloud_api.routes["logs"].called


async def test_get_node_logs_says_which_id_to_pass_for_an_unknown_activation(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    cloud_api.get(TASK_RUN_PATH).respond(404, json={"detail": "Task run not found"})

    result = await mcp_client.call_tool(
        "get_node_logs",
        {"flow_run_id": FLOW_RUN_ID, "activation_id": ACTIVATION_ID},
        raise_on_error=False,
    )

    assert error_text(result) == (
        f"Prefect Cloud has no node activation {ACTIVATION_ID}. Pass the "
        "`activation_id` of a node or a mapped item from `get_run`. A mapped "
        "node has none of its own."
    )


async def test_get_node_logs_returns_every_log_when_no_attempt_event_was_read(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    # Events can arrive late or be lost, and the logs still explain the failure.
    mock_activation(cloud_api, events=[])

    result = await get_node_logs(mcp_client)

    assert result["attempts"] == [
        {
            "attempt": None,
            "status": None,
            "failure_code": None,
            "started_at": None,
            "ended_at": None,
            "logs": FIRST_ATTEMPT_ENTRIES + SECOND_ATTEMPT_ENTRIES,
            "logs_left_out": 0,
            "logs_unread": False,
        }
    ]


async def test_get_node_logs_returns_no_attempts_before_the_first_one_starts(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    message = (
        "The account is at its code node limit. The node starts when a slot frees."
    )
    waiting = task_run_response(
        run_count=0,
        state={"type": "PENDING", "name": "Pending", "message": message},
    )
    mock_activation(
        cloud_api,
        task_run=waiting,
        events=[state_event("Pending", "PENDING", 0)],
        logs=[],
    )

    result = await get_node_logs(mcp_client)

    assert result == {
        "state": {"type": "PENDING", "name": "Pending", "message": message},
        "run_count": 0,
        "attempts": [],
    }
    assert not cloud_api.routes["logs"].called


def stdout_lines(count: int, seconds: int) -> list[dict[str, Any]]:
    """Return `count` stdout logs a microsecond apart, from `seconds` on."""
    return [
        {
            **log_record(seconds, "prefect.code_node.stdout", str(line)),
            "id": f"0193c000-0000-7000-8000-{line:012d}",
            "timestamp": f"2026-12-09T10:00:{seconds:02d}.{line:06d}Z",
        }
        for line in range(1, count + 1)
    ]


async def test_get_node_logs_reads_the_first_and_the_latest_logs_of_a_long_attempt(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    lines = stdout_lines(450, 16)
    mock_activation(cloud_api, logs=retried_logs()[:3] + lines)

    result = await get_node_logs(mcp_client)

    second = result["attempts"][1]
    assert [entry["message"] for entry in second["logs"]] == [
        str(line) for line in [*range(1, 201), *range(251, 451)]
    ]
    assert second["logs_unread"] is True
    assert result["attempts"][0]["logs_unread"] is False


async def test_get_node_logs_cuts_long_messages_and_keeps_more_of_an_error(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    mock_activation(
        cloud_api,
        logs=[
            log_record(3, "prefect.code_node.stdout", "o" * 5_000),
            log_record(4, "prefect.code_node", "e" * 15_000, level=40),
        ],
    )

    result = await get_node_logs(mcp_client)

    assert [entry["message"] for entry in result["attempts"][0]["logs"]] == [
        "o" * 2_000 + "…[truncated]",
        "e" * 10_000 + "…[truncated]",
    ]


@pytest.mark.parametrize("level", [40, 50], ids=["error", "critical"])
async def test_get_node_logs_leaves_out_the_oldest_logs_but_keeps_errors_to_fit(
    mcp_client: Client[Any], cloud_api: respx.MockRouter, level: int
):
    long_lines = [
        {**line, "message": f"{line['message']:>300}"} for line in stdout_lines(300, 16)
    ]
    traceback = log_record(4, "prefect.code_node", TRACEBACK, level=level)
    mock_activation(cloud_api, logs=[*retried_logs()[:2], traceback, *long_lines])

    result = await get_node_logs(mcp_client)

    assert len(json.dumps(result, separators=(",", ":"), ensure_ascii=False)) <= 40_000
    first, second = result["attempts"]
    assert [entry["source"] for entry in first["logs"]] == ["runner"]
    assert first["logs_left_out"] == 2
    kept = [entry["message"].strip() for entry in second["logs"]]
    assert kept == [str(line) for line in range(301 - len(kept), 301)]
    assert second["logs_left_out"] == 300 - len(kept)
    assert second["logs_left_out"] > 0


def next_page_url(token: str) -> str:
    return f"{WORKSPACE_API_URL}/events/filter/next?page-token={token}"


async def test_get_node_logs_reads_every_page_of_the_task_runs_events(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    events = retried_events()
    mock_activation(cloud_api)
    cloud_api.routes["events"].respond(
        200, json=events_page(events[:3], next_page=next_page_url("second"))
    )
    cloud_api.get("/events/filter/next", params={"page-token": "second"}).respond(
        200, json=events_page(events[3:])
    )

    result = await get_node_logs(mcp_client)

    assert [
        (attempt["attempt"], attempt["failure_code"], attempt["ended_at"])
        for attempt in result["attempts"]
    ] == [(1, "script_failed", at(5)), (2, None, at(20))]


async def test_get_node_logs_stops_reading_events_after_four_pages(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    mock_activation(cloud_api)
    cloud_api.routes["events"].respond(
        200,
        json=events_page(
            [state_event("Running", "RUNNING", 1, run_count=1)],
            next_page=next_page_url("more"),
        ),
    )
    next_events = cloud_api.get("/events/filter/next").respond(
        200, json=events_page([], next_page=next_page_url("more"))
    )

    await get_node_logs(mcp_client)

    assert next_events.call_count == 3


async def test_get_node_logs_reads_one_attempt_when_asked(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    mock_activation(cloud_api)

    result = await get_node_logs(mcp_client, attempt=1)

    assert [attempt["attempt"] for attempt in result["attempts"]] == [1]
    assert result["attempts"][0]["logs"] == FIRST_ATTEMPT_ENTRIES
    assert cloud_api.routes["logs"].call_count == 1


async def test_get_node_logs_names_the_attempts_it_found_for_an_unknown_attempt(
    mcp_client: Client[Any], cloud_api: respx.MockRouter
):
    mock_activation(cloud_api)

    result = await mcp_client.call_tool(
        "get_node_logs",
        {"flow_run_id": FLOW_RUN_ID, "activation_id": ACTIVATION_ID, "attempt": 3},
        raise_on_error=False,
    )

    assert error_text(result) == (
        f"Activation {ACTIVATION_ID} has no attempt 3 in its state change "
        "events. Its attempts are 1, 2. Call `get_node_logs` without "
        "`attempt` to read all its logs."
    )
    assert not cloud_api.routes["logs"].called
