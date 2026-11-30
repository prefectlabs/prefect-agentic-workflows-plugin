"""Tests for the per-run setup and cleanup, with Pydantic Evals and a stub sandbox."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic_evals import Case, Dataset

from evals.evaluators import CommonChecks
from evals.lifecycle import Session, current_run
from evals.record import ToolCall, Transcript
from evals.sandbox import STALE_AGE, Credentials, SandboxApi
from evals.scenario import Outcome, ScenarioInputs

SESSION_PREFIX = "eval-abc123-"


class RecordingSandbox(SandboxApi):
    """Records the flows it creates and the prefixes it deletes, and sends nothing."""

    def __init__(self, fail_deletes: bool = False) -> None:
        super().__init__(Credentials("https://api.prefect.cloud/api/x", "pnu_key"))
        self.created: list[str] = []
        self.deleted_prefixes: list[str] = []
        self.deleted_connection_prefixes: list[str] = []
        self.deleted_connection_ids: list[str] = []
        self.fail_deletes = fail_deletes

    def create_flow(self, name: str) -> dict[str, Any]:
        self.created.append(name)
        return {"id": "flow-1", "name": name}

    def delete_flows_with_prefix(self, prefix: str) -> list[str]:
        self.deleted_prefixes.append(prefix)
        if self.fail_deletes:
            raise RuntimeError("HTTP 500")
        return []

    def delete_mcp_connections(
        self, prefix: str, connection_ids: list[str]
    ) -> list[str]:
        self.deleted_connection_prefixes.append(prefix)
        self.deleted_connection_ids.extend(connection_ids)
        return []


def seed(sandbox: SandboxApi, flow_prefix: str) -> None:
    sandbox.create_flow(f"{flow_prefix}digest")


def dataset(*names: str) -> Dataset[ScenarioInputs, Outcome, None]:
    inputs = ScenarioInputs(prompt="Build it.", user=[], setup=seed)
    return Dataset(
        name="test",
        cases=[Case(name=name, inputs=inputs) for name in names],
        evaluators=[CommonChecks()],
    )


def session(tmp_path: Path, sandbox: SandboxApi) -> Session:
    return Session(sandbox, SESSION_PREFIX, tmp_path)


async def finished_task(inputs: ScenarioInputs) -> Outcome:
    run = current_run()
    # Let the other runs start, so they overlap.
    await asyncio.sleep(0.01)
    calls = [
        ToolCall("get_run", {}, prefect_tool=True),
        ToolCall("Read", {"file_path": "SKILL.md"}),
    ]
    transcript = Transcript(tool_calls=calls, cost_usd=0.5)
    return Outcome(transcript, {}, {}, run.directory, run.flow_prefix)


async def test_each_run_seeds_and_deletes_its_own_prefix(tmp_path: Path):
    sandbox = RecordingSandbox()
    current = session(tmp_path, sandbox)

    report = await dataset("first", "second").evaluate(
        finished_task,
        lifecycle=current.lifecycle,
        max_concurrency=2,
        repeat=2,
        progress=False,
    )

    prefixes = sorted(case.output.flow_prefix for case in report.cases)
    assert prefixes == [f"{SESSION_PREFIX}{number}-" for number in (1, 2, 3, 4)]
    assert sorted(sandbox.created) == [f"{prefix}digest" for prefix in prefixes]
    assert sorted(sandbox.deleted_prefixes) == prefixes
    assert sorted(sandbox.deleted_connection_prefixes) == prefixes
    directories = sorted(path.name for path in tmp_path.iterdir())
    assert directories == ["1-first", "2-first", "3-second", "4-second"]
    assert report.cases[0].metrics == {
        "agent_cost_usd": 0.5,
        "agent_turns": 0,
        "agent_tool_calls": 2,
        "prefect_tool_calls": 1,
    }
    assert current.cleanup_errors == []


async def test_the_task_reads_the_prompt_values_the_seed_returned(tmp_path: Path):
    sandbox = RecordingSandbox()

    def seed_with_values(api: SandboxApi, flow_prefix: str) -> dict[str, str]:
        return {"flow_run_id": f"{flow_prefix}run"}

    async def task(inputs: ScenarioInputs) -> Outcome:
        run = current_run()
        prompt = inputs.prompt_for(run.flow_prefix, run.prompt_values)
        return Outcome(Transcript(turn_results=[prompt]), {}, {}, run.directory)

    inputs = ScenarioInputs(
        prompt="Explain run {flow_run_id}.", user=[], setup=seed_with_values
    )
    seeded = Dataset[ScenarioInputs, Outcome, None](
        name="test", cases=[Case(name="only", inputs=inputs)]
    )

    report = await seeded.evaluate(
        task, lifecycle=session(tmp_path, sandbox).lifecycle, progress=False
    )

    [case] = report.cases
    assert case.output.transcript.turn_results == [
        f"Explain run {SESSION_PREFIX}1-run."
    ]


async def test_cleanup_runs_when_the_task_raises(tmp_path: Path):
    sandbox = RecordingSandbox()

    async def failing_task(inputs: ScenarioInputs) -> Outcome:
        raise RuntimeError("the agent crashed")

    report = await dataset("only").evaluate(
        failing_task, lifecycle=session(tmp_path, sandbox).lifecycle, progress=False
    )

    assert [failure.name for failure in report.failures] == ["only"]
    assert sandbox.created == [f"{SESSION_PREFIX}1-digest"]
    assert sandbox.deleted_prefixes == [f"{SESSION_PREFIX}1-"]


async def test_cleanup_deletes_the_connections_the_agent_created(tmp_path: Path):
    sandbox = RecordingSandbox()

    async def crashing_task(inputs: ScenarioInputs) -> Outcome:
        # The agent left the prefix out of the name, then the run raised.
        current_run().transcript.tool_calls.append(
            ToolCall(
                "create_mcp_connection",
                {"name": "BigQuery (bq-agent)"},
                result={"setup": "declined", "connection": {"id": "connection-1"}},
            )
        )
        raise RuntimeError("the agent crashed")

    await dataset("only").evaluate(
        crashing_task, lifecycle=session(tmp_path, sandbox).lifecycle, progress=False
    )

    assert sandbox.deleted_connection_ids == ["connection-1"]


async def test_cleanup_runs_when_seeding_raises(tmp_path: Path):
    sandbox = RecordingSandbox()

    def failing_seed(api: SandboxApi, flow_prefix: str) -> None:
        api.create_flow(f"{flow_prefix}digest")
        raise RuntimeError("HTTP 500")

    inputs = ScenarioInputs(prompt="Build it.", user=[], setup=failing_seed)
    failing = Dataset[ScenarioInputs, Outcome, None](
        name="test", cases=[Case(name="only", inputs=inputs)]
    )

    report = await failing.evaluate(
        finished_task, lifecycle=session(tmp_path, sandbox).lifecycle, progress=False
    )

    assert len(report.failures) == 1
    assert sandbox.deleted_prefixes == [f"{SESSION_PREFIX}1-"]


async def test_a_failed_cleanup_is_recorded_and_the_evaluation_continues(
    tmp_path: Path,
):
    sandbox = RecordingSandbox(fail_deletes=True)
    current = session(tmp_path, sandbox)

    report = await dataset("first", "second").evaluate(
        finished_task, lifecycle=current.lifecycle, progress=False
    )

    assert len(report.cases) == 2
    assert sorted(current.cleanup_errors) == [
        f"Could not delete the flows named {SESSION_PREFIX}1-*: HTTP 500",
        f"Could not delete the flows named {SESSION_PREFIX}2-*: HTTP 500",
    ]
    # A failed flow deletion doesn't stop the connection deletion.
    assert sorted(sandbox.deleted_connection_prefixes) == [
        f"{SESSION_PREFIX}1-",
        f"{SESSION_PREFIX}2-",
    ]


class StaleSandbox(RecordingSandbox):
    """Has stale flows, and fails to delete its stale MCP connections."""

    def __init__(self) -> None:
        super().__init__()
        self.stale_cutoffs: list[datetime] = []

    def delete_stale_mcp_connections(
        self, now: datetime, min_age: timedelta = STALE_AGE
    ) -> list[str]:
        self.stale_cutoffs.append(now - min_age)
        raise RuntimeError("Could not delete these MCP connections: Linear (HTTP 500)")

    def delete_stale_flows(
        self, now: datetime, min_age: timedelta = STALE_AGE
    ) -> list[str]:
        self.stale_cutoffs.append(now - min_age)
        return ["eval-53424d-18-digest"]


def test_cleaning_up_earlier_sessions_records_each_failure(tmp_path: Path):
    sandbox = StaleSandbox()
    current = session(tmp_path, sandbox)
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)

    deleted = current.clean_up_earlier_sessions(now)

    # A failed connection deletion doesn't stop the flow deletion.
    assert deleted == ["eval-53424d-18-digest"]
    assert current.cleanup_errors == [
        "Could not delete the MCP connections that earlier sessions left: "
        "Could not delete these MCP connections: Linear (HTTP 500)"
    ]
    assert sandbox.stale_cutoffs == [now - STALE_AGE, now - STALE_AGE]


def test_current_run_outside_a_case():
    with pytest.raises(RuntimeError, match="No run is in progress"):
        current_run()
