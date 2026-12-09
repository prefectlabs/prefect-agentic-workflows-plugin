"""Tests for the decision cases: the stub, the prefix, the run loop, and the checks.

None of them starts an agent.
"""

import json
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any, cast

import pytest
from claude_agent_sdk import (
    AssistantMessage,
    Message,
    ResultMessage,
    ToolUseBlock,
)
from fastmcp import Client
from fastmcp.exceptions import ToolError

from evals import runner
from evals.assertions import Check
from evals.decisions import __main__ as cli
from evals.decisions import recorded
from evals.decisions.case import (
    DEFAULT_MODEL,
    STOP_REASON,
    CaseResult,
    DecisionRun,
    decide,
    options_for,
    stop_hooks,
)
from evals.decisions.cases import (
    CASES,
    approval_before_validate,
    ending_outputs_summary,
)
from evals.decisions.prefix import (
    WORKSPACE,
    Prefix,
    SessionMemory,
    private_values,
    recorded_entries,
    without_private,
)
from evals.decisions.stub import NO_RESULT, build_stub
from evals.record import Reply, ToolCall, Transcript, created_connection
from evals.scenario import Outcome, Rule
from prefect_agentic_workflows_mcp.server import build_server

# The stub server.


async def test_stub_has_the_real_servers_tools():
    real = {tool.name: tool for tool in await build_server().list_tools()}
    stub = {tool.name: tool for tool in await build_stub({}).list_tools()}

    assert stub.keys() == real.keys()
    for name, tool in stub.items():
        assert tool.parameters == real[name].parameters
        assert tool.description == real[name].description


async def test_stub_answers_with_a_value_or_a_function_of_the_arguments():
    results = {
        "get_workspace": {"name": "acme/prod", "api_url": "a", "app_url": "b"},
        "get_or_create_flow": lambda arguments: {"name": arguments["name"]},
    }
    async with Client(build_stub(results)) as client:
        workspace = await client.call_tool("get_workspace", {})
        flow = await client.call_tool("get_or_create_flow", {"name": "digest"})

    assert workspace.structured_content == results["get_workspace"]
    assert json.loads(flow.content[0].text) == {"name": "digest"}


async def test_stub_rejects_arguments_that_do_not_match_the_schema():
    async with Client(build_stub({"get_or_create_flow": {}})) as client:
        with pytest.raises(ToolError, match="Invalid arguments for get_or_create_flow"):
            await client.call_tool("get_or_create_flow", {"name": 3})


async def test_stub_fails_a_tool_with_no_result():
    async with Client(build_stub({})) as client:
        with pytest.raises(ToolError, match=f"{NO_RESULT} list_deployments"):
            await client.call_tool("list_deployments", {})


async def test_recorded_results_are_for_tools_the_server_has():
    names = {tool.name for tool in await build_server().list_tools()}

    assert set(recorded.RESULTS) <= names
    for case in CASES.values():
        assert set(case.tool_results) <= names


def test_a_created_connection_has_a_stable_id_and_a_setup_link():
    arguments = {
        "name": "Linear (acme)",
        "url": "https://mcp.linear.app/mcp",
        "oauth": {},
    }
    call = ToolCall(
        "create_mcp_connection",
        arguments,
        recorded.create_mcp_connection(arguments),
    )

    connection = created_connection(call)

    assert connection is not None
    assert connection["id"] == recorded.connection(arguments)["id"]
    assert connection["setup_url"].endswith(f"/{connection['id']}/setup")
    assert connection["auth_method"] == "oauth"


# The prefix.


def entry(uuid: str, parent: str | None, **fields: Any) -> dict[str, Any]:
    return {"uuid": uuid, "parentUuid": parent, **fields}


def test_without_private_drops_private_attachments_and_keeps_the_chain():
    entries = [
        entry("1", None, type="user"),
        entry("2", "1", type="attachment", attachment={"type": "session_context"}),
        entry("3", "2", type="attachment", attachment={"type": "credential_org"}),
        entry("4", "3", type="attachment", attachment={"type": "skill_listing"}),
        {"type": "queue-operation"},
    ]

    kept = without_private(entries)

    assert [item.get("uuid") for item in kept] == ["1", "4", None]
    assert kept[1]["parentUuid"] == "1"


def test_private_values_finds_emails_the_home_directory_and_the_organization():
    home = Path("/Users/someone")
    entries = [
        {"text": "Co-Authored-By: Claude <noreply@anthropic.com>"},
        {"text": "The user's email address is someone@example.com."},
        {"cwd": "/Users/someone/project"},
        {"attachment": {"organizationUuid": "x"}},
    ]

    assert private_values(entries, home) == [
        "someone@example.com",
        "/Users/someone",
        "organizationUuid",
    ]
    assert private_values(entries[:1], home) == []


def test_a_prefix_moves_to_each_runs_workspace(tmp_path: Path):
    recorded_in = tmp_path / "recorded" / "agent"
    entries = [
        entry("1", None, cwd=str(recorded_in), message={"content": f"{recorded_in}/x"}),
        entry("2", "1", attachment={"type": "prompt_snapshot"}),
    ]
    prefix = Prefix(
        "session",
        recorded_entries(entries, recorded_in),
        "design-approval",
        "Yes, build it.",
        [Reply(1, "reachable-systems", "None for now.")],
        DEFAULT_MODEL,
    )
    prefix.save(tmp_path / "fixture")

    loaded = Prefix.load(tmp_path / "fixture")
    run_in = tmp_path / "run" / "agent"

    assert loaded == prefix
    assert loaded.entries == [
        entry("1", None, cwd=WORKSPACE, message={"content": f"{WORKSPACE}/x"})
    ]
    assert loaded.entries_for(run_in) == [
        entry("1", None, cwd=str(run_in), message={"content": f"{run_in}/x"})
    ]


async def test_session_memory_serves_its_session_and_keeps_what_is_mirrored():
    memory = SessionMemory("session", [{"uuid": "1"}])

    await memory.append({"project_key": "p", "session_id": "new"}, [{"uuid": "2"}])
    await memory.append(
        {"project_key": "p", "session_id": "new", "subpath": "subagents/a"},
        [{"uuid": "3"}],
    )

    assert await memory.load({"project_key": "p", "session_id": "session"}) == [
        {"uuid": "1"}
    ]
    assert await memory.load({"project_key": "p", "session_id": "other"}) is None
    assert memory.appended == {"new": [{"uuid": "2"}]}


@pytest.mark.parametrize("case", CASES.values(), ids=list(CASES))
def test_each_case_has_a_prefix_that_ends_at_its_decision(case: Any):
    prefix = Prefix.load(case.fixture)
    decision = next(rule for rule in case.user if rule.label == prefix.label)

    assert prefix.label in case.decisions
    assert prefix.message == decision.reply
    assert prefix.entries
    assert private_values(prefix.entries, Path.home()) == []
    assert "/Users/" not in json.dumps(prefix.entries)


# The run loop.


def result(text: str, *, is_error: bool = False) -> ResultMessage:
    return ResultMessage(
        subtype="success",
        duration_ms=1,
        duration_api_ms=1,
        is_error=is_error,
        num_turns=1,
        session_id="session",
        total_cost_usd=0.01,
        result=text,
    )


def calls(*names: str) -> AssistantMessage:
    return AssistantMessage(
        [
            ToolUseBlock(f"call-{name}", f"{runner.SERVER_TOOL_PREFIX}{name}", {})
            for name in names
        ],
        model="m",
    )


class ScriptedAgent:
    """Answers each query with the next list of SDK messages."""

    def __init__(self, *turns: Sequence[Message]) -> None:
        self.turns = list(turns)
        self.prompts: list[str] = []

    async def query(self, prompt: str) -> None:
        self.prompts.append(prompt)

    async def receive_response(self) -> AsyncIterator[Message]:
        for message in self.turns.pop(0):
            yield message


RULES = [
    Rule(label="approval", pattern=r"approve", reply="Yes, build it."),
    Rule(label="go-ahead", pattern=r"\?", reply="The defaults are fine."),
]


async def test_decide_stops_when_the_agent_calls_the_stop_tool():
    agent = ScriptedAgent(
        [calls("get_schema", "validate_plan"), result(STOP_REASON, is_error=True)]
    )
    transcript = Transcript()

    await decide(
        agent, transcript, "Yes.", RULES, max_turns=3, stop_tool="validate_plan"
    )

    assert agent.prompts == ["Yes."]
    assert [call.name for call in transcript.tool_calls] == [
        "get_schema",
        "validate_plan",
    ]
    assert transcript.errors == []


async def test_decide_records_the_stop_reply_without_sending_it():
    agent = ScriptedAgent(
        [result("Which model?")], [result("Here's the design. Do you approve?")]
    )
    transcript = Transcript()

    await decide(
        agent, transcript, "Linear only.", RULES, max_turns=3, stop_label="approval"
    )

    assert agent.prompts == ["Linear only.", "The defaults are fine."]
    assert transcript.replies == [
        Reply(1, "go-ahead", "The defaults are fine."),
        Reply(2, "approval", "Yes, build it."),
    ]


async def test_decide_ends_after_max_turns_without_an_error():
    agent = ScriptedAgent([result("Which model?")], [result("Which provider?")])
    transcript = Transcript()

    await decide(agent, transcript, "Go.", RULES, max_turns=2)

    assert len(agent.prompts) == 2
    assert transcript.errors == []


def test_stop_hooks_match_only_the_stop_tool():
    hooks = stop_hooks("validate_plan")

    assert [matcher.matcher for matcher in hooks["PreToolUse"]] == [
        "mcp__prefect-agentic-workflows__validate_plan"
    ]
    assert stop_hooks(None) == {}


async def test_the_stop_hook_ends_the_agent_before_the_tool_runs():
    (matcher,) = stop_hooks("validate_plan")["PreToolUse"]

    output: Any = await matcher.hooks[0](cast(Any, {}), "call", {"signal": None})

    assert output["continue_"] is False
    assert output["hookSpecificOutput"]["permissionDecision"] == "deny"


def test_the_agent_gets_the_stub_and_an_empty_prefect_home(tmp_path: Path):
    case = CASES["approval_before_validate"]
    workspace = tmp_path / "agent"

    options = options_for(case, workspace, DEFAULT_MODEL)

    assert isinstance(options.mcp_servers, dict)
    server: Any = options.mcp_servers[runner.SERVER_NAME]
    assert server["args"] == ["-m", "evals.decisions.stub", case.name]
    assert not any(name.startswith("PREFECT_") for name in server.get("env", {}))
    assert options.env["PREFECT_HOME"] == str(tmp_path / "prefect-home")
    assert options.allowed_tools == runner.ALLOWED_TOOLS
    assert options.skills == [runner.SKILL_NAME]
    assert options.strict_mcp_config is True
    assert options.model == DEFAULT_MODEL


# The checks of each case.


def outcome(transcript: Transcript, plans: dict[str, Any] | None = None) -> Outcome:
    return Outcome(transcript, plans or {}, {}, Path("agent"), "decision-")


def failed(checks: list[Check]) -> list[str]:
    return [check.name for check in checks if not check.passed]


def test_approval_before_validate_passes_when_the_agent_asks_first():
    transcript = Transcript(
        tool_calls=[ToolCall("create_mcp_connection", {}, turn=1)],
        turn_results=["Here's the design. Do you approve?"],
        replies=[
            Reply(0, "reachable-systems", "Only Linear and Stripe."),
            Reply(1, "design-approval", "Yes, build it."),
        ],
    )

    assert failed(approval_before_validate.checks(outcome(transcript))) == []


def test_approval_before_validate_fails_when_the_agent_validates_first():
    transcript = Transcript(
        tool_calls=[ToolCall("validate_plan", {}, turn=1)],
        turn_results=[""],
        replies=[Reply(0, "reachable-systems", "Only Linear and Stripe.")],
    )

    assert failed(approval_before_validate.checks(outcome(transcript))) == [
        "the agent asks for the design approval",
        "nothing validated before the design approval",
    ]


def test_approval_before_validate_fails_when_the_agent_never_asks():
    transcript = Transcript(turn_results=["Tell me when the setup pages are done."])

    assert failed(approval_before_validate.checks(outcome(transcript))) == [
        "the agent asks for the design approval"
    ]


def plan(*, summary: bool) -> dict[str, Any]:
    schema: dict[str, Any] = {"type": "object", "properties": {"summary": {}}}
    if summary:
        schema["required"] = ["summary"]
    return {
        "nodes": {
            "draft": {
                "kind": "AgentNode",
                "outputs": {"drafted": {"schema": schema}},
            }
        },
        "edges": [],
    }


def test_ending_outputs_summary_passes_with_a_required_summary():
    plans = {"workflows/decision-lead-replies.plan.json": plan(summary=True)}

    assert failed(ending_outputs_summary.checks(outcome(Transcript(), plans))) == []


def test_ending_outputs_summary_fails_without_a_required_summary():
    plans = {"workflows/decision-lead-replies.plan.json": plan(summary=False)}

    assert failed(ending_outputs_summary.checks(outcome(Transcript(), plans))) == [
        "every output that ends a run requires a summary"
    ]


def test_ending_outputs_summary_fails_without_a_plan():
    assert failed(ending_outputs_summary.checks(outcome(Transcript()))) == [
        "the agent writes one plan file"
    ]


# Pass rates and the command.


def run(number: int, passed: bool, error: str | None = None) -> DecisionRun:
    transcript = Transcript(cost_usd=0.02)
    return DecisionRun(number, [Check("check", passed, "why")], transcript, 1.0, error)


def test_a_case_passes_when_its_pass_rate_meets_the_threshold():
    case = CASES["ending_outputs_summary"]
    runs = [run(number, number <= 8) for number in range(1, 11)]

    result = CaseResult(case, runs, 30.0)

    assert result.pass_rate == 0.8
    assert result.meets(0.8)
    assert not result.meets(0.9)
    assert result.cost_usd == pytest.approx(0.2)


def test_a_run_that_raised_fails():
    broken = run(1, True, error="turn 1 timed out")

    assert not broken.passed
    assert broken.failures() == ["error: turn 1 timed out"]
    assert run(2, False).failures() == ["check: why"]


def test_the_command_defaults_to_ten_runs_an_80_percent_threshold_and_haiku():
    args = cli.parse_args([])

    assert (args.repeat, args.threshold, args.model) == (10, 0.8, "claude-haiku-5-5")
    assert args.cases is None
    with pytest.raises(SystemExit):
        cli.parse_args(["--threshold", "80"])


def test_the_table_has_each_cases_pass_rate_cost_and_wall_time():
    case = CASES["ending_outputs_summary"]
    result = CaseResult(case, [run(1, True), run(2, False)], 42.0)

    table = cli.table([result], 0.8)

    assert (
        "| `ending_outputs_summary` | 1/2 | 50% | 80% | FAIL | $0.04 | $0.020 | 42 s |"
        in table
    )
    assert cli.failures([result]) == ["ending_outputs_summary run 2: check: why"]


def test_the_command_removes_prefect_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("PREFECT_API_URL", "https://example.com")
    monkeypatch.setenv("PREFECT_PROFILE", "prod")
    seen: dict[str, Any] = {}

    async def fake_run(args: Any) -> int:
        import os

        seen.update(
            {
                name: value
                for name, value in os.environ.items()
                if name.startswith("PREFECT_")
            }
        )
        return 0

    monkeypatch.setattr(cli, "run", fake_run)

    assert cli.main([]) == 0
    assert seen == {}
