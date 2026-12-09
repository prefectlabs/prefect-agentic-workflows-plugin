"""Decision cases: one agent decision, tested from a fixed start of a conversation.

A decision case comes from a full evaluation case, its scenario, and uses
its prompt and its simulated user's rules. It starts from a recorded prefix
of that conversation, which ends where the simulated user is about to
answer with one of the rules labeled in `decisions`. Each run resumes the
prefix, sends that rule's reply, and goes on with the scenario's rules until the
agent calls `stop_tool`, the simulated user would answer with
`stop_label`, no rule applies, or `max_turns` turns have run. Then the
case's checks run on the outcome, as a scenario's checks do.

The agent has the same skill, tools, settings, and model as in the full
evaluations, and the stub server in `stub.py` in place of the real one, so
a run needs no workspace.
"""

import asyncio
import json
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any

from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient, HookMatcher
from claude_agent_sdk.types import (
    HookContext,
    HookInput,
    McpStdioServerConfig,
    PreToolUseHookSpecificOutput,
    SyncHookJSONOutput,
)

from evals import runner
from evals.assertions import Check
from evals.decisions.prefix import (
    Prefix,
    SessionMemory,
    private_values,
    recorded_entries,
)
from evals.record import Reply, Transcript, read_plan_files
from evals.runner import Agent, record_turn
from evals.scenario import Outcome, Rule, Scenario, next_rule

DEFAULT_MODEL = "claude-haiku-5-5"
FLOW_PREFIX = "decision-"
FIXTURES = Path(__file__).parent / "fixtures"
STOP_REASON = "The decision case stops at this tool call."
TURN_TIMEOUT_SECONDS = 600
PREFIX_TURN_LIMIT = 4


@dataclass(frozen=True)
class DecisionCase:
    """One decision, and how to check it.

    `decisions` are the labels of the scenario's rules whose reply can start
    the decision. The prefix ends at the first of them. `stop_tool` is a
    tool of the server whose call ends the run before it runs. `stop_label`
    is a rule label: when the simulated user would answer with it, the run
    records the reply and ends. `tool_results` adds to or replaces the
    stub's results in `recorded.RESULTS`.
    """

    name: str
    scenario: Scenario
    decisions: tuple[str, ...]
    checks: Callable[[Outcome], list[Check]]
    stop_tool: str | None = None
    stop_label: str | None = None
    tool_results: Mapping[str, Any] = field(default_factory=dict)
    max_turns: int = 3

    @property
    def fixture(self) -> Path:
        return FIXTURES / self.name

    @property
    def prompt(self) -> str:
        return self.scenario.inputs.prompt_for(FLOW_PREFIX)

    @property
    def user(self) -> list[Rule]:
        return self.scenario.inputs.user


@dataclass
class DecisionRun:
    """One run of a decision case."""

    number: int
    checks: list[Check]
    transcript: Transcript
    seconds: float
    error: str | None = None

    @property
    def passed(self) -> bool:
        return self.error is None and all(check.passed for check in self.checks)

    def failures(self) -> list[str]:
        if self.error is not None:
            return [f"error: {self.error}"]
        return [
            f"{check.name}: {check.detail}" if check.detail else check.name
            for check in self.checks
            if not check.passed
        ]


@dataclass
class CaseResult:
    """Every run of one decision case, and the time from the first start to the last."""

    case: DecisionCase
    runs: list[DecisionRun]
    seconds: float

    @property
    def passed(self) -> int:
        return sum(run.passed for run in self.runs)

    @property
    def pass_rate(self) -> float:
        return self.passed / len(self.runs) if self.runs else 0.0

    @property
    def cost_usd(self) -> float:
        return sum(run.transcript.cost_usd for run in self.runs)

    def meets(self, threshold: float) -> bool:
        return bool(self.runs) and self.pass_rate >= threshold


class RecordingError(Exception):
    """A recorded conversation can't be a prefix."""


class DecisionNotReached(RecordingError):
    """The recorded conversation didn't reach the decision. Another try can."""


class PrivateValues(RecordingError):
    """The recorded session holds values that describe the person recording."""


def stub_server(case: DecisionCase) -> McpStdioServerConfig:
    """Return the launch command of the stub server with the case's results."""
    return McpStdioServerConfig(
        command=sys.executable,
        args=["-m", "evals.decisions.stub", case.name],
        env={"PYTHONPATH": str(runner.SERVER_DIR)},
    )


def stop_hooks(tool: str | None) -> dict[str, list[HookMatcher]]:
    """Return hooks that stop the agent before it runs `tool` of the server."""
    if tool is None:
        return {}

    async def stop(
        _input: HookInput, _tool_use_id: str | None, _context: HookContext
    ) -> SyncHookJSONOutput:
        return SyncHookJSONOutput(
            continue_=False,
            stopReason=STOP_REASON,
            hookSpecificOutput=PreToolUseHookSpecificOutput(
                hookEventName="PreToolUse",
                permissionDecision="deny",
                permissionDecisionReason=STOP_REASON,
            ),
        )

    matcher = f"{runner.SERVER_TOOL_PREFIX}{tool}"
    return {"PreToolUse": [HookMatcher(matcher=matcher, hooks=[stop])]}


def new_workspace(directory: Path) -> Path:
    """Make the agent's working directory and Prefect home in `directory`.

    Returns the agent's working directory, resolved, so the paths in the
    session match the ones the agent sees.
    """
    directory = directory.resolve()
    runner.prepare_workspace(directory / "agent", {})
    (directory / "prefect-home").mkdir(parents=True)
    return directory / "agent"


def options_for(
    case: DecisionCase, workspace: Path, model: str | None, **changes: Any
) -> ClaudeAgentOptions:
    """Return the full evaluations' agent options, with the stub server.

    The agent's Prefect home is an empty directory, so a profile on the
    machine is never used.
    """
    home = workspace.parent / "prefect-home"
    prefect_env = {
        "PREFECT_HOME": str(home),
        "PREFECT_PROFILES_PATH": str(home / "profiles.toml"),
    }
    options = runner.agent_options(workspace, prefect_env, model, stub_server(case))
    return replace(options, hooks=stop_hooks(case.stop_tool), **changes)


def called(transcript: Transcript, tool: str | None) -> bool:
    return tool is not None and any(call.name == tool for call in transcript.tool_calls)


async def decide(
    agent: Agent,
    transcript: Transcript,
    message: str,
    user: list[Rule],
    *,
    max_turns: int,
    stop_tool: str | None = None,
    stop_label: str | None = None,
) -> None:
    """Send `message`, then answer each agent turn from the rules until the run ends.

    The run ends when the agent called `stop_tool`, when the next reply
    would come from the rule labeled `stop_label`, which is recorded but not
    sent, when no rule applies or a rule ends the conversation, or after
    `max_turns` turns.
    """
    for turn in range(1, max_turns + 1):
        await agent.query(message)
        try:
            final = await asyncio.wait_for(
                record_turn(agent, transcript, turn), TURN_TIMEOUT_SECONDS
            )
        except TimeoutError:
            transcript.errors.append(f"turn {turn} timed out")
            return
        if called(transcript, stop_tool):
            # The stop hook ends the turn, and the SDK can report that as an error.
            transcript.errors = [e for e in transcript.errors if STOP_REASON not in e]
            return
        if transcript.errors:
            return
        rule = next_rule(user, final, transcript)
        if rule is None or rule.reply is None:
            return
        transcript.replies.append(Reply(turn, rule.label, rule.reply))
        if rule.label == stop_label:
            return
        message = rule.reply


async def run_once(
    case: DecisionCase,
    prefix: Prefix,
    number: int,
    directory: Path,
    model: str | None,
) -> DecisionRun:
    """Run the case once from the prefix, in `directory`, and check the outcome.

    The prefix's replies and the decision's message are in the transcript as
    replies of turn 0, so rules count them and checks can find them.
    """
    started = time.monotonic()
    transcript = Transcript(
        replies=[replace(reply, turn=0) for reply in prefix.replies]
        + [Reply(0, prefix.label, prefix.message)]
    )
    error = None
    workspace = new_workspace(directory)
    store = SessionMemory(prefix.session_id, prefix.entries_for(workspace))
    options = options_for(
        case,
        workspace,
        model,
        session_store=store,
        resume=prefix.session_id,
        fork_session=True,
    )
    try:
        async with ClaudeSDKClient(options) as client:
            await decide(
                client,
                transcript,
                prefix.message,
                case.user,
                max_turns=case.max_turns,
                stop_tool=case.stop_tool,
                stop_label=case.stop_label,
            )
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
    finally:
        (directory / "transcript.json").write_text(
            json.dumps(asdict(transcript), indent=2, default=str)
        )
    if error is None and transcript.errors:
        error = "; ".join(transcript.errors)
    outcome = Outcome(
        transcript, read_plan_files(workspace), {}, workspace, FLOW_PREFIX
    )
    return DecisionRun(
        number,
        case.checks(outcome),
        transcript,
        time.monotonic() - started,
        error,
    )


async def run_case(
    case: DecisionCase,
    repeat: int,
    model: str | None,
    output_dir: Path,
    max_concurrency: int,
) -> CaseResult:
    """Run the case `repeat` times, at most `max_concurrency` at the same time."""
    prefix = Prefix.load(case.fixture)
    limit = asyncio.Semaphore(max_concurrency)

    async def one(number: int) -> DecisionRun:
        async with limit:
            return await run_once(
                case, prefix, number, output_dir / f"{case.name}-{number}", model
            )

    started = time.monotonic()
    runs = await asyncio.gather(*(one(number) for number in range(1, repeat + 1)))
    return CaseResult(case, list(runs), time.monotonic() - started)


async def record_prefix(
    case: DecisionCase, model: str | None, directory: Path | None = None
) -> Prefix:
    """Hold the scenario's conversation until the decision, and return it as a prefix.

    Raises `DecisionNotReached` when the conversation ends or reaches
    `PREFIX_TURN_LIMIT` turns before the simulated user would answer with
    a rule labeled in `decisions`, or when the agent already called the stop
    tool. The agent doesn't take the same path each time, so another try
    can reach it. Raises `PrivateValues` when the session holds private
    values after the attachments that describe the person recording are
    removed.
    """
    directory = Path(directory or tempfile.mkdtemp(prefix="decision-prefix-"))
    workspace = new_workspace(directory)
    store = SessionMemory()
    transcript = Transcript()
    options = options_for(case, workspace, model, session_store=store)
    decision = None
    async with ClaudeSDKClient(options) as client:
        message = case.prompt
        for turn in range(1, PREFIX_TURN_LIMIT + 1):
            await client.query(message)
            final = await record_turn(client, transcript, turn)
            if transcript.errors or called(transcript, case.stop_tool):
                break
            rule = next_rule(case.user, final, transcript)
            if rule is None or rule.reply is None:
                break
            if rule.label in case.decisions:
                decision = rule
                break
            transcript.replies.append(Reply(turn, rule.label, rule.reply))
            message = rule.reply
    (directory / "transcript.json").write_text(
        json.dumps(asdict(transcript), indent=2, default=str)
    )
    if decision is None or decision.reply is None:
        raise DecisionNotReached(
            f"the conversation didn't reach a reply in {case.decisions}; "
            f"transcript in {directory}"
        )
    if len(store.appended) != 1:
        raise RecordingError(f"expected one session, found {len(store.appended)}")
    ((session_id, entries),) = store.appended.items()
    entries = recorded_entries(entries, workspace)
    leaks = private_values(entries, Path.home())
    if leaks:
        raise PrivateValues(f"the session holds private values: {leaks}")
    return Prefix(
        session_id,
        entries,
        decision.label,
        decision.reply,
        transcript.replies,
        model,
    )
