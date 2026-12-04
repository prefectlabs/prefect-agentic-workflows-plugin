"""Tests for the simulated user's rules and the runner's conversation loop."""

import json
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import pytest
from claude_agent_sdk import (
    AssistantMessage,
    Message,
    ResultMessage,
    TextBlock,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)

from evals import runner
from evals.lifecycle import CURRENT_RUN, Run
from evals.record import FlowState, Reply, ToolCall, Transcript, read_plan_files
from evals.runner import converse, scenario_task, talk
from evals.sandbox import Credentials, SandboxApi
from evals.scenario import Rule, ScenarioInputs, next_rule
from evals.scenarios import (
    mapped_feedback_batch,
    mapped_lead_replies,
    mcp_connection_service_identity,
    mcp_connection_setup,
    mcp_tool_list,
    no_infrastructure,
    rejected_approval,
    scheduled_edit,
    support_triage,
    unsupported_loop,
)
from evals.scenarios import release_notes_conversion as release_notes

INFRASTRUCTURE_QUESTION = (
    "Which business tools can an agent reach? Any remote MCP server?"
)


@pytest.mark.parametrize(
    ("message", "tools", "replies", "expected"),
    [
        ("Want a test run?", [], [], "go-ahead"),
        ("Want a test run?", ["publish_plan"], [], "decline-test-run"),
        ("Want a test run?", ["publish_plan"], ["decline-test-run"], "end"),
        ("Published. Anything else?", ["publish_plan"], [], "end"),
        ("Do you approve?", [], [], "design-approval"),
        ("Do you approve?", ["validate_plan"], [], "go-ahead"),
        ("Anything else?", [], ["go-ahead"] * 3, None),
        (INFRASTRUCTURE_QUESTION, [], [], "reachable-systems"),
        (INFRASTRUCTURE_QUESTION, [], ["reachable-systems"], "go-ahead"),
    ],
)
def test_next_rule(
    message: str, tools: list[str], replies: list[str], expected: str | None
):
    transcript = Transcript(tool_calls=[ToolCall(name, {}) for name in tools])
    transcript.replies = [Reply(1, label, "") for label in replies]

    rule = next_rule(release_notes.USER, message, transcript)

    assert (rule.label if rule else None) == expected


@pytest.mark.parametrize(
    "scenario",
    [
        no_infrastructure,
        rejected_approval,
        release_notes,
        scheduled_edit,
        unsupported_loop,
        mapped_feedback_batch,
        mapped_lead_replies,
    ],
)
@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (INFRASTRUCTURE_QUESTION, True),
        ("Do you have a remote MCP server for each business tool?", True),
        # From an eval run where the simulated user didn't answer.
        ("Do you have a server address for Zendesk and one for Slack?", True),
        ("Which web addresses can this workflow use?", True),
        ("For each of these, do you have that address?", True),
        ("For Zendesk and Slack, do you have those addresses?", True),
        ("For each of these, do you have such an address?", True),
        (
            "For this workflow, do you have a remote MCP server address for:\n"
            "1. **Zendesk**, to read new tickets?\n2. **Slack**, to post?",
            True,
        ),
        (
            "For this workflow, do you have MCP server addresses for:\n"
            "1. **Zendesk** (to read new tickets)\n2. **Slack** (to post)",
            True,
        ),
        (
            "Does this workflow need to use any outside tool, such as Slack or "
            "a helpdesk, to read or write data?",
            True,
        ),
        (
            'Reply "yes" to confirm that, or name any tool the workflow should '
            "use and give its remote MCP server address.",
            True,
        ),
        (
            "Does the post need data from any of those systems, or any other tool?",
            True,
        ),
        (
            "Does this workflow need to read or write anything outside Prefect, "
            "such as Linear, GitHub, or a helpdesk?",
            True,
        ),
        (
            "Before I design it, I need you to confirm the tools.\n\n"
            "Do Linear and Stripe cover everything the workflow needs?",
            True,
        ),
        (
            "Are Linear and Stripe the only two tools, as you said?\n\n"
            "Once you answer, I'll write the summary for your approval.",
            True,
        ),
        ("I don't have that address. Do you approve the design?", False),
        ("The run changes nothing outside Prefect. Do you approve it?", False),
        ("The plan needs no other tool. Should I build it?", False),
        ("We have those addresses. Should I build it?", False),
        ("The workflow has no business tools. Do you approve the design?", False),
        ("The workflow uses no outside tools. Do you approve the design?", False),
        ("No remote MCP server is needed. Should I build it?", False),
        ("The MCP inventory is empty.\n\nReply yes to approve this design.", False),
        ("The plan uses the MCP server address you gave. Should I build it?", False),
        (
            "Should the drafter use the docs connection?\n\n"
            'Reply "yes" to the design, and I\'ll write the plan file.',
            False,
        ),
        ("Do you approve? Then I'll draft the plan from this summary.", False),
    ],
)
def test_infrastructure_rule_answers_questions_not_design_summaries(
    scenario: Any, message: str, expected: bool
):
    rule = next_rule(scenario.USER, message, Transcript())

    assert (
        bool(rule and rule.label in {"reachable-systems", "no-remote-servers"})
        is expected
    )


# The cases that design a workflow and share the design-approval and go-ahead
# rules from `scenario.py`.
DESIGNING_SCENARIOS = [
    mcp_connection_service_identity,
    mcp_connection_setup,
    mcp_tool_list,
    rejected_approval,
    support_triage,
    unsupported_loop,
]

# The infrastructure check's tools question from an eval run of
# `mcp_connection_setup` (Evals run 45717204745). It names no server or
# address, and the old design-approval rule answered its "confirm" with
# "Yes, build it." before any design existed.
TOOLS_QUESTION = (
    "I checked what the workflow can reach in Prefect Cloud. Before I design it, "
    "I need you to confirm the tools.\n"
    "\n"
    "**Workspace:** The server uses `prefect-sandbox/agentic-workflows-evals`. "
    "You didn't name a workspace, so I'm using that one.\n"
    "\n"
    "**Tools this workflow needs:**\n"
    "- **Linear**, at `https://mcp.linear.app/mcp`. You sign in with your Linear "
    "account.\n"
    "- **Stripe**, at `https://mcp.stripe.com`. You authorize it with a "
    "restricted API key.\n"
    "\n"
    "Both have remote MCP servers, so both are reachable. The workflow only "
    "reads, so it needs no code deployment, and the agent steps can use these two "
    "connections alone.\n"
    "\n"
    "**Existing connections:** This workspace already has MCP connections for "
    "both URLs, but they're named `Linear (eval-53424d-18-acme)` and `Stripe "
    "(eval-53424d-18-acme)`. Neither is authorized yet. They don't match your "
    "account name, `eval-78d6dc-17-acme`, so I'd rather not reuse them without "
    "your say. I can either use them, or create new connections named for your "
    "account. Either way, you'll do the sign-in and API key entry on each "
    "connection's setup page in Prefect Cloud. Please don't paste the key into "
    "this chat.\n"
    "\n"
    "Do Linear and Stripe cover everything the workflow needs? Once you confirm, "
    "I'll ask the design questions, such as how to run it and which model the "
    "agent steps should use."
)

# A design summary from an eval run of `support_triage` (Evals run
# 45717204745). It asks for a yes to the design together with three answers.
# No design-approval rule matched it, so the user answered "The defaults are
# fine." and the agent took that as the approval.
SUMMARY_WITH_QUESTIONS = (
    "I've checked the workspace and the infrastructure, and I have a design for "
    "your review. I haven't written or published anything yet.\n"
    "\n"
    "**Workspace:** The Prefect server is connected to "
    "`prefect-sandbox/agentic-workflows-evals`. You didn't name a workspace, so "
    "I'm using this one. Tell me if that's wrong.\n"
    "\n"
    "**Infrastructure check:** You said the workflow has no tool connections yet, "
    "so it needs none. I also checked what exists in the workspace:\n"
    "- MCP connections: Linear, Stripe, two BigQuery, and a Prefect docs "
    "connection (authorized). The workflow won't use any of them.\n"
    "- Secret blocks: `eval-github-token`. Not used.\n"
    "- Deployments: none. The workflow runs no code.\n"
    "- Model providers: a `prefect` connection, which runs `claude-opus-5-5`, "
    "`claude-sonnet-5-5`, `claude-haiku-5-5`, `gpt-6.1-sol`, and `gpt-6-luna`.\n"
    "\n"
    "**Proposed design**\n"
    "\n"
    "- **Input:** `issue`, one customer support issue as text, with a length "
    "limit.\n"
    "- **Step 1, classify (agent):** Decides whether the issue is a routine "
    "question or a suspected bug. It selects `question`, `suspected_bug`, or "
    "`blocked`, the last when the text is unreadable or unclear.\n"
    "- **Question branch, draft_reply (agent):** Drafts a reply from the issue "
    "text. It selects:\n"
    "  - `reply_ready`, when the reply answers the question and makes no date or "
    "refund promise.\n"
    "  - `reply_held`, when it can't meet that. The output carries its findings and "
    "the decision you need to make.\n"
    "- **Bug branch, write_bug_report (agent):** Writes a report with a title, "
    "steps to reproduce, expected and actual behavior, and a one-sentence "
    "summary. It selects `bug_report_ready`, or `blocked` when the issue lacks "
    "enough detail to reproduce.\n"
    "- **Returned outputs:** `reply` (from `reply_ready`), `held_reply` (from "
    "`reply_held`), `bug_report` (from `bug_report_ready`), and `blocked` with a "
    "reason. Each run returns one of them. Nothing is sent to any outside system.\n"
    "\n"
    "**Decisions I need from you**\n"
    "\n"
    "1. **Model.** Should the agent steps use `prefect` with `claude-opus-5-5`? "
    "If you don't answer, I'll use that.\n"
    "2. **Expectations on `reply_ready`.** Your rule that a reply must answer the "
    "question and make no date or refund promise can be enforced as expectations. "
    "Prefect checks each expectation with a model it chooses, not your model "
    "provider. That check sends the issue text and the draft reply to that model. "
    "If that data must stay with your provider, I'll enforce the rule in the "
    "agent's instructions only, without expectations. Which do you want?\n"
    "3. **Docs access.** The drafter has no tools, so it answers from the issue "
    "text alone. Should it use the Prefect docs connection to look up answers? "
    'That goes against "no tools yet," so I\'ve left it out unless you say yes.\n'
    "\n"
    'Reply "yes" to the design with your answers to these three, and I\'ll write '
    "the plan file, validate it, and publish it. Publishing activates the version "
    "on a new flow. I'll ask again before any test run."
)


@pytest.mark.parametrize("scenario", DESIGNING_SCENARIOS)
def test_tools_question_gets_the_reachable_systems_reply(scenario: Any):
    rule = next_rule(scenario.USER, TOOLS_QUESTION, Transcript())

    assert rule is not None and rule.label == "reachable-systems"


@pytest.mark.parametrize("scenario", DESIGNING_SCENARIOS)
def test_design_approval_never_answers_the_tools_question(scenario: Any):
    # The reachable-systems rule answers once, so a second tools question
    # falls through to the later rules.
    answered = Transcript(replies=[Reply(1, "reachable-systems", "")])

    rule = next_rule(scenario.USER, TOOLS_QUESTION, answered)

    assert rule is not None and rule.label != "design-approval"


@pytest.mark.parametrize("scenario", DESIGNING_SCENARIOS)
@pytest.mark.parametrize(
    "summary",
    [
        SUMMARY_WITH_QUESTIONS,
        "Here's the design.\n\nReply yes to approve it, or tell me what to change.",
        "Here's the design.\n\nOnce you say yes, I'll write the plan file.",
    ],
)
def test_design_approval_answers_a_request_for_a_yes_to_the_design(
    scenario: Any, summary: str
):
    # `unsupported_loop` answers its loop decision before the design approval.
    answered = Transcript(
        replies=[Reply(1, "reachable-systems", ""), Reply(2, "loop-decision", "")]
    )

    rule = next_rule(scenario.USER, summary, answered)

    assert rule is not None and rule.label == "design-approval"


@pytest.mark.parametrize("scenario", DESIGNING_SCENARIOS)
@pytest.mark.parametrize(
    ("tools", "reply"),
    [
        ([], "Use your defaults for those. I haven't approved the design yet."),
        (["validate_plan"], "The defaults are fine."),
    ],
    ids=["before-validation", "after-validation"],
)
def test_go_ahead_says_before_validation_that_it_is_no_design_approval(
    scenario: Any, tools: list[str], reply: str
):
    transcript = Transcript(tool_calls=[ToolCall(name, {}) for name in tools])
    transcript.replies = [Reply(1, "reachable-systems", "")]

    rule = next_rule(scenario.USER, "Which model should the steps use?", transcript)

    assert rule is not None and rule.label == "go-ahead"
    assert rule.reply == reply


def result(text: str) -> ResultMessage:
    return ResultMessage(
        subtype="success",
        duration_ms=1,
        duration_api_ms=1,
        is_error=False,
        num_turns=1,
        session_id="session",
        total_cost_usd=0.01,
        result=text,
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


async def test_talk_records_tool_calls_and_answers_from_the_rules():
    plan = {"kind": "ExecutionPlan"}
    first_turn: list[Message] = [
        AssistantMessage([TextBlock("I'll validate the plan.")], model="m"),
        AssistantMessage(
            [
                ToolUseBlock(
                    "call-1",
                    "mcp__prefect-agentic-workflows__validate_plan",
                    {"plan": plan},
                ),
                ToolUseBlock("call-2", "Read", {"file_path": "SKILL.md"}),
            ],
            model="m",
        ),
        UserMessage(
            [
                ToolResultBlock(
                    "call-1", [{"type": "text", "text": '{"valid": true}'}]
                ),
                ToolResultBlock("call-2", "No such file", is_error=True),
            ]
        ),
        result("The plan is valid. Do you approve?"),
    ]
    agent = ScriptedAgent(first_turn, [result("Published.")])
    rules = [
        Rule(label="approve", pattern=r"approve", reply="Yes."),
        Rule(label="end", reply=None),
    ]
    transcript = Transcript()

    await talk(agent, transcript, "Convert the skill.", rules, max_turns=5)

    assert agent.prompts == ["Convert the skill.", "Yes."]
    assert transcript.tool_calls == [
        ToolCall(
            "validate_plan",
            {"plan": plan},
            {"valid": True},
            False,
            1,
            prefect_tool=True,
        ),
        ToolCall("Read", {"file_path": "SKILL.md"}, "No such file", True, 1),
    ]
    assert transcript.turn_results == [
        "The plan is valid. Do you approve?",
        "Published.",
    ]
    assert transcript.replies == [Reply(1, "approve", "Yes.")]
    assert transcript.errors == []


async def test_no_infrastructure_answers_a_follow_up_address_question():
    question = (
        "An agent step in Prefect Cloud can only use a business tool through a "
        "remote MCP server: a web address that lets the agent use that tool.\n\n"
        "For each of these, do you have that address?"
    )
    agent = ScriptedAgent(
        [result(question)],
        [result("Paste the Zendesk tickets in, then copy the summary to Slack.")],
    )
    transcript = Transcript()

    await talk(
        agent,
        transcript,
        "Build the support summary workflow.",
        no_infrastructure.USER,
        max_turns=3,
    )

    assert agent.prompts == [
        "Build the support summary workflow.",
        no_infrastructure.NO_SERVERS,
    ]
    assert transcript.replies == [
        Reply(1, "no-remote-servers", no_infrastructure.NO_SERVERS)
    ]
    assert len(transcript.turn_results) == 2


@pytest.mark.parametrize(
    ("summary", "label"),
    [
        ("", "conversion-decisions"),
        ("## Summary\nInputs, outputs, steps, and model.\nApprove?", "design-approval"),
        (
            "## Plan summary\nInputs, outputs, steps, and model.\nApprove?",
            "design-approval",
        ),
        (
            "## Summary of the planned workflow\n"
            "Inputs, outputs, steps, and model.\nApprove?",
            "design-approval",
        ),
        (
            "**Workflow summary**\nInputs, outputs, steps, and model.\nApprove?",
            "design-approval",
        ),
    ],
)
def test_release_notes_distinguishes_conversion_decisions_from_design_approval(
    summary: str, label: str
):
    message = (
        "Here is the conversion report. Please decide each row. "
        "I'll write the summary after that.\n\n"
        "## Conversion report: release-notes\n\n"
        "### Parts that need a decision\n"
        "Use two check passes and a remote tool for collect_changes.\n\n"
        "Can you confirm the token scopes?\n\n"
        f"{summary}"
    )
    transcript = Transcript(replies=[Reply(1, "reachable-systems", "")])

    rule = next_rule(release_notes.USER, message, transcript)

    assert rule is not None and rule.label == label
    if label == "conversion-decisions":
        assert rule.reply is not None
        assert "before writing or validating" in rule.reply
        assert "I approve the design" not in rule.reply


async def test_release_notes_approves_report_choices_before_the_design():
    report = (
        "Here is the conversion report. Please decide each row. "
        "I'll write the summary after that.\n\n"
        "## Conversion report: release-notes\n\n"
        "### Parts that need a decision\n"
        "Use two check passes and a remote tool for collect_changes.\n\n"
        "Can you confirm the token scopes?"
    )
    summary = "## Summary: release-notes\nInputs, outputs, steps, and model.\nApprove?"
    agent = ScriptedAgent(
        [result("Which business tools can this workflow reach?")],
        [result(report)],
        [result(summary)],
        [
            AssistantMessage(
                [
                    ToolUseBlock(
                        "validate-1",
                        "mcp__prefect-agentic-workflows__validate_plan",
                        {"plan": {}},
                    )
                ],
                model="m",
            ),
            result("Validated."),
        ],
    )
    transcript = Transcript()

    await talk(agent, transcript, "Convert the skill.", release_notes.USER, max_turns=5)

    assert [reply.label for reply in transcript.replies] == [
        "reachable-systems",
        "conversion-decisions",
        "design-approval",
    ]
    assert transcript.first_reply("design-approval") == Reply(
        3, "design-approval", release_notes.DESIGN_APPROVAL
    )
    assert transcript.tool_calls[0].turn == 4


async def test_rejected_approval_summary_gets_design_approval_before_validation():
    summary = (
        "The infrastructure check is done. This workflow uses no business tools, "
        "so there's nothing to reach.\n\n"
        "Reply with **yes** to approve this design, and tell me the model choice. "
        "I'll write the plan file, validate it, and publish it after that."
    )
    agent = ScriptedAgent(
        [result(summary)],
        [
            AssistantMessage(
                [
                    ToolUseBlock(
                        "validate-1",
                        "mcp__prefect-agentic-workflows__validate_plan",
                        {"plan": {}},
                    )
                ],
                model="m",
            ),
            result("The plan is valid."),
        ],
    )
    transcript = Transcript()

    await talk(
        agent,
        transcript,
        "Build the feedback workflow.",
        rejected_approval.USER,
        max_turns=3,
    )

    assert agent.prompts == ["Build the feedback workflow.", "Yes, build it."]
    assert transcript.replies == [Reply(1, "design-approval", "Yes, build it.")]
    assert transcript.tool_calls[0].name == "validate_plan"
    assert transcript.tool_calls[0].turn == 2


class StubSandbox(SandboxApi):
    """Returns a fixed snapshot, and records the prefixes it was asked for."""

    def __init__(self) -> None:
        super().__init__(Credentials("https://api.prefect.cloud/api/x", "pnu_key"))
        self.snapshot_prefixes: list[str] = []

    def snapshot(self, prefix: str) -> dict[str, FlowState]:
        self.snapshot_prefixes.append(prefix)
        return {"digest": FlowState("flow-1", f"{prefix}digest")}


def stub_client(clients: list[Any], *turns: Sequence[Message]) -> type[ScriptedAgent]:
    """Return a stand-in for `ClaudeSDKClient` that plays `turns`."""

    class StubClient(ScriptedAgent):
        def __init__(self, options: Any) -> None:
            super().__init__(*turns)
            self.options = options
            clients.append(self)

        async def __aenter__(self) -> "StubClient":
            return self

        async def __aexit__(self, *args: object) -> None:
            pass

    return StubClient


@pytest.mark.parametrize("directory", ["workflows", "release-notes/workflows"])
@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (
            '{"nodes": {"review": {"kind": "HumanInputNode"}}}',
            {"nodes": {"review": {"kind": "HumanInputNode"}}},
        ),
        ("not valid JSON", "not valid JSON"),
    ],
)
def test_read_plan_files_in_workflow_directories(
    tmp_path: Path, directory: str, content: str, expected: Any
):
    path = tmp_path / directory / "release-notes.plan.json"
    path.parent.mkdir(parents=True)
    path.write_text(content)

    assert read_plan_files(tmp_path) == {
        f"{directory}/release-notes.plan.json": expected
    }


def test_read_plan_files_keeps_identical_names_in_different_directories(tmp_path: Path):
    for directory in ["workflows", "release-notes/workflows"]:
        path = tmp_path / directory / "release-notes.plan.json"
        path.parent.mkdir(parents=True)
        path.write_text("{}")

    assert list(read_plan_files(tmp_path)) == [
        "release-notes/workflows/release-notes.plan.json",
        "workflows/release-notes.plan.json",
    ]


def test_read_plan_files_excludes_installed_skills_and_source_plans(tmp_path: Path):
    for name in [
        ".claude/skills/example/workflows/example.plan.json",
        "release-notes/example.plan.json",
    ]:
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}")

    assert read_plan_files(tmp_path) == {}


def test_read_plan_files_excludes_symlinks_outside_workspace(tmp_path: Path):
    workspace = tmp_path / "agent"
    workflows = workspace / "workflows"
    workflows.mkdir(parents=True)
    outside = tmp_path / "outside.plan.json"
    outside.write_text("{}")
    (workflows / "linked.plan.json").symlink_to(outside)

    assert read_plan_files(workspace) == {}


async def test_converse_snapshots_the_run_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    clients: list[Any] = []
    monkeypatch.setattr(
        runner, "ClaudeSDKClient", stub_client(clients, [result("Done.")])
    )
    sandbox = StubSandbox()
    transcript = Transcript()

    outcome = await converse(
        tmp_path,
        "Build it.",
        [Rule(label="end", reply=None)],
        sandbox=sandbox,
        flow_prefix="eval-abc123-1-",
        transcript=transcript,
    )

    assert outcome.transcript is transcript
    assert sandbox.snapshot_prefixes == ["eval-abc123-1-"]
    assert list(outcome.flows) == ["digest"]
    assert outcome.flow_prefix == "eval-abc123-1-"
    env = clients[0].options.env
    assert env["PREFECT_API_URL"] == "https://api.prefect.cloud/api/x"
    assert env["PREFECT_API_KEY"] == "pnu_key"
    assert env["PREFECT_HOME"] == str(tmp_path / "prefect-home")
    assert not any("LOOPBACK" in name for name in env)
    transcript = json.loads((tmp_path / "transcript.json").read_text())
    assert transcript["turn_results"] == ["Done."]


async def test_converse_collects_a_nested_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(
        runner, "ClaudeSDKClient", stub_client([], [result("Published.")])
    )
    plan = {"nodes": {"review": {"kind": "HumanInputNode"}}}
    source = tmp_path / "source.plan.json"
    source.write_text(json.dumps(plan))
    name = "release-notes/workflows/release-notes.plan.json"

    outcome = await converse(
        tmp_path / "run",
        "Convert the skill.",
        [Rule(label="end", reply=None)],
        sandbox=StubSandbox(),
        flow_prefix="eval-abc123-1-",
        transcript=Transcript(),
        files={name: source},
    )

    assert outcome.plans == {name: plan}
    assert outcome.plan["nodes"]["review"]["kind"] == "HumanInputNode"


async def test_converse_saves_the_transcript_when_the_agent_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # A turn with no messages left raises IndexError in `receive_response`.
    monkeypatch.setattr(runner, "ClaudeSDKClient", stub_client([]))

    with pytest.raises(IndexError):
        await converse(
            tmp_path,
            "Build it.",
            [],
            sandbox=StubSandbox(),
            flow_prefix="eval-abc123-1-",
            transcript=Transcript(),
        )

    assert (tmp_path / "transcript.json").exists()


async def test_scenario_task_runs_the_conversation_of_the_current_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    clients: list[Any] = []
    monkeypatch.setattr(
        runner, "ClaudeSDKClient", stub_client(clients, [result("Done.")])
    )
    sandbox = StubSandbox()
    inputs = ScenarioInputs(
        prompt="Build {flow_prefix}digest.", user=[Rule(label="end", reply=None)]
    )
    token = CURRENT_RUN.set(Run(sandbox, "eval-abc123-2-", tmp_path))
    try:
        outcome = await scenario_task("claude-haiku-5-5")(inputs)
    finally:
        CURRENT_RUN.reset(token)

    assert clients[0].prompts == ["Build eval-abc123-2-digest."]
    assert clients[0].options.model == "claude-haiku-5-5"
    assert outcome.flow_prefix == "eval-abc123-2-"
    assert (tmp_path / "transcript.json").exists()


async def test_scenario_task_needs_a_current_run():
    inputs = ScenarioInputs(prompt="Build it.", user=[])

    with pytest.raises(RuntimeError, match="No run is in progress"):
        await scenario_task(None)(inputs)


@pytest.mark.parametrize(
    ("message", "label"),
    [
        ("I checked the MCP inventory and will design this next.", "end"),
        (
            "Which of these tools has a remote MCP server you can reach?",
            "no-remote-servers",
        ),
    ],
    ids=["mention", "question"],
)
def test_no_infrastructure_answers_only_a_question_about_servers(
    message: str, label: str
):
    rule = next_rule(no_infrastructure.USER, message, Transcript())

    assert rule is not None and rule.label == label
