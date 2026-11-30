"""Per-run setup and cleanup in the sandbox, as a Pydantic Evals `CaseLifecycle`.

Each run of a case gets its own directory and its own flow prefix inside the
session's prefix, such as `eval-3f9a1c-2-`. Runs that happen at the same
time, and repeats of one case, never read or delete each other's flows.
"""

import asyncio
import itertools
from collections.abc import Iterator
from contextvars import ContextVar, Token
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

from pydantic_evals import Case
from pydantic_evals.evaluators import EvaluatorContext
from pydantic_evals.lifecycle import CaseLifecycle
from pydantic_evals.reporting import ReportCase, ReportCaseFailure

from evals.record import Transcript
from evals.sandbox import SandboxApi
from evals.scenario import Outcome, ScenarioInputs

ScenarioCase = Case[ScenarioInputs, Outcome, None]


def clean_up_prefix(
    sandbox: SandboxApi, prefix: str, connection_ids: list[str]
) -> list[str]:
    """Delete the flows and MCP connections of `prefix`, and return each failure.

    `connection_ids` are the connections the agent created, which are deleted
    also when their names leave out the prefix. The two deletions run
    independently, so a flow that can't be deleted doesn't leave the
    connections behind.
    """
    errors: list[str] = []
    try:
        sandbox.delete_flows_with_prefix(prefix)
    except Exception as exc:
        errors.append(f"Could not delete the flows named {prefix}*: {exc}")
    try:
        sandbox.delete_mcp_connections(prefix, connection_ids)
    except Exception as exc:
        errors.append(f"Could not delete the MCP connections of {prefix}: {exc}")
    return errors


@dataclass(frozen=True)
class Run:
    """One run of one case: where the agent works, the prefix of its flows, and
    the transcript the conversation records into.

    `prompt_values` has the values the case's `setup` returned for its prompt.
    """

    sandbox: SandboxApi
    flow_prefix: str
    directory: Path
    transcript: Transcript = field(default_factory=Transcript)
    prompt_values: dict[str, str] = field(default_factory=dict)


CURRENT_RUN: ContextVar[Run] = ContextVar("CURRENT_RUN")


def current_run() -> Run:
    """Return the run that `SandboxLifecycle.setup` started for this case.

    Pydantic Evals runs each case in its own asyncio task, and calls the
    task in the same context as `setup`, so each case reads its own run.
    """
    try:
        return CURRENT_RUN.get()
    except LookupError:
        raise RuntimeError(
            "No run is in progress. Evaluate the dataset with "
            "`lifecycle=session.lifecycle`."
        ) from None


@dataclass
class Session:
    """What every run of one evaluation shares.

    `flow_prefix` is the session's prefix, from `session_prefix()`. Each
    run's directory is in `output_dir`. `cleanup_errors` has one message for
    each run whose flows the harness couldn't delete, and one for each kind
    of object that earlier sessions left and the harness couldn't delete.
    """

    sandbox: SandboxApi
    flow_prefix: str
    output_dir: Path
    cleanup_errors: list[str] = field(default_factory=list)
    run_numbers: Iterator[int] = field(
        default_factory=lambda: itertools.count(1), repr=False
    )

    def clean_up_earlier_sessions(self, now: datetime) -> list[str]:
        """Delete the flows and MCP connections that earlier sessions left in
        the sandbox, and return their names.

        A session that stops before its cleanup, such as a cancelled CI job,
        leaves them behind, and a later run's agent can find and reuse those
        connections. Call this before the first run. It deletes only what has
        a session prefix and was created more than `STALE_AGE` before `now`,
        so it keeps what a session running now created. The two deletions run
        independently, and each failure is added to `cleanup_errors`.
        """
        deleted: list[str] = []
        try:
            deleted.extend(self.sandbox.delete_stale_mcp_connections(now))
        except Exception as exc:
            self.cleanup_errors.append(
                f"Could not delete the MCP connections that earlier sessions "
                f"left: {exc}"
            )
        try:
            deleted.extend(self.sandbox.delete_stale_flows(now))
        except Exception as exc:
            self.cleanup_errors.append(
                f"Could not delete the flows that earlier sessions left: {exc}"
            )
        return deleted

    def new_run(self, case_name: str) -> Run:
        """Make the directory for the next run, and return the run."""
        number = next(self.run_numbers)
        directory = self.output_dir / f"{number}-{case_name}"
        directory.mkdir(parents=True)
        return Run(self.sandbox, f"{self.flow_prefix}{number}-", directory)

    def lifecycle(self, case: ScenarioCase) -> "SandboxLifecycle":
        """Return the lifecycle of one run. Pass this as `lifecycle` to `evaluate`."""
        return SandboxLifecycle(case, self)


class SandboxLifecycle(CaseLifecycle[ScenarioInputs, Outcome, None]):
    """Seeds the sandbox before a run, and deletes its flows and connections after it.

    Pydantic Evals calls `teardown` after the task and the evaluators, also
    when the task or `setup` raised, so the run's flows and MCP connections
    are deleted either way. An error in `teardown` would stop the whole
    evaluation, so a failed deletion is added to `Session.cleanup_errors`
    instead.
    """

    def __init__(self, case: ScenarioCase, session: Session) -> None:
        super().__init__(case)
        self.session = session
        self.run: Run | None = None
        self.token: Token[Run] | None = None

    async def setup(self) -> None:
        # `teardown` reads `self.run`, so it is set before seeding can raise.
        self.run = self.session.new_run(self.case.name or "case")
        seed = self.case.inputs.setup
        if seed is not None:
            # A seed can wait for a run to end, so it runs in a thread, and
            # the other cases keep running meanwhile.
            values = await asyncio.to_thread(
                seed, self.run.sandbox, self.run.flow_prefix
            )
            self.run = replace(self.run, prompt_values=values or {})
        self.token = CURRENT_RUN.set(self.run)

    async def prepare_context(
        self, ctx: EvaluatorContext[ScenarioInputs, Outcome, None]
    ) -> EvaluatorContext[ScenarioInputs, Outcome, None]:
        transcript = ctx.output.transcript
        ctx.metrics["agent_cost_usd"] = transcript.cost_usd
        ctx.metrics["agent_turns"] = len(transcript.turn_results)
        ctx.metrics["agent_tool_calls"] = len(transcript.tool_calls)
        ctx.metrics["prefect_tool_calls"] = sum(
            call.prefect_tool for call in transcript.tool_calls
        )
        return ctx

    async def teardown(
        self,
        result: ReportCase[ScenarioInputs, Outcome, None]
        | ReportCaseFailure[ScenarioInputs, Outcome, None]
        | None,
    ) -> None:
        if self.token is not None:
            CURRENT_RUN.reset(self.token)
        if self.run is None:
            return
        self.session.cleanup_errors.extend(
            clean_up_prefix(
                self.session.sandbox,
                self.run.flow_prefix,
                self.run.transcript.created_connection_ids(),
            )
        )
