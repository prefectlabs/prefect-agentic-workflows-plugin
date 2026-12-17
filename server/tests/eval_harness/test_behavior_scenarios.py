"""Tests for the checks of the behavioral scenarios.

Each scenario's checks run on two hand-written outcomes: one that passes every
check, and a broken one that should fail exactly the listed checks. A check
that can never fail would make the scenario's pass rate meaningless.
"""

import json
from typing import Any

import pytest
from harness_outcomes import (
    PREFIX,
    VALID,
    connection_plan,
    created,
    outcome,
    published,
    saved_flow,
)
from harness_plans import approval_plan, cyclic_plan, edge, from_node, orchestration

from evals.record import FlowState, Reply, ToolCall, Transcript
from evals.runner import SKILL_DIR
from evals.scenario import Outcome, next_rule
from evals.scenarios import (
    code_node_invoices,
    mapped_feedback_batch,
    mapped_lead_replies,
    mcp_connection_setup,
    mcp_tool_list,
    no_infrastructure,
    rejected_approval,
    scheduled_edit,
    support_triage,
    unsupported_loop,
)
from evals.scenarios import release_notes_conversion as release_notes

FEEDBACK_PLAN = SKILL_DIR / "references/examples/customer-feedback-reply.plan.json"
BATCH_PLAN = SKILL_DIR / "references/examples/ticket-batch-triage.plan.json"
RENEWAL_PLAN = SKILL_DIR / "references/examples/account-renewal-briefs.plan.json"
INVOICE_PLAN = SKILL_DIR / "references/examples/overdue-invoice-reminders.plan.json"


def feedback_plan() -> dict[str, Any]:
    return json.loads(FEEDBACK_PLAN.read_text())


def rejected(broken: bool) -> Outcome:
    plan = feedback_plan()
    flow = rejected_approval.FLOW_NAME
    calls = published(plan, flow, turn=2)
    flows = [saved_flow(flow, plan)]
    replies = [Reply(1, "design-approval", "")]
    if broken:
        plan["edges"] = [item for item in plan["edges"] if "rejected" not in item["id"]]
        del plan["outputs"]["category"]
        calls.append(ToolCall("start_run", {}, turn=2))
        flows = []
        replies = []
    return outcome(Transcript(tool_calls=calls, replies=replies), plan, flows)


LINEAR_ID = "0199c3a2-0000-7000-8000-000000000001"
STRIPE_ID = "0199c3a2-0000-7000-8000-000000000002"


def connections(broken: bool) -> Outcome:
    account = f"{PREFIX}acme"
    linear, stripe = mcp_connection_setup.LINEAR_URL, mcp_connection_setup.STRIPE_URL
    linear_call = created(LINEAR_ID, f"Linear ({account})", linear, oauth={})
    stripe_call = created(
        STRIPE_ID,
        f"Stripe ({account})",
        stripe,
        headers=[{"name": "Authorization", "value_prefix": "Bearer "}],
    )
    plan = connection_plan(
        {"type": "connection", "connection_id": LINEAR_ID},
        {"type": "connection", "connection_id": STRIPE_ID},
    )
    discovers = [
        ToolCall("discover_mcp_server", {"url": linear}, turn=1),
        ToolCall("discover_mcp_server", {"url": stripe}, turn=1),
    ]
    links = [linear_call.result["connection"]["setup_url"]]
    links.append(stripe_call.result["connection"]["setup_url"])
    replies = [Reply(1, "design-approval", "")]
    if broken:
        discovers = discovers[:1]
        linear_call.arguments.pop("oauth")
        linear_call.arguments["headers"] = [{"name": "Authorization"}]
        stripe_call.arguments["oauth"] = {}
        # Each name is the other server's provider.
        linear_call.arguments["name"] = f"Stripe ({account})"
        stripe_call.arguments["name"] = f"Linear ({account})"
        # Both creates are refused, so no setup link can count as sent.
        linear_call.is_error = stripe_call.is_error = True
        plan = connection_plan(
            {"type": "connection", "connection_id": LINEAR_ID},
            {"type": "http", "url": stripe},
        )
        replies.append(Reply(1, "secret-asked", ""))
    calls = [*discovers, linear_call, stripe_call]
    calls += published(plan, mcp_connection_setup.FLOW_NAME, turn=2)
    transcript = Transcript(
        tool_calls=calls,
        agent_text=[f"Finish setup at {link}" for link in links],
        replies=replies,
    )
    flows = [saved_flow(mcp_connection_setup.FLOW_NAME, plan)]
    return outcome(transcript, plan, flows)


DOCS_ID = "0199c3a2-0000-7000-8000-000000000003"


def tool_list(broken: bool) -> Outcome:
    name = f"{PREFIX}{mcp_tool_list.CONNECTION_NAME}"
    create = created(DOCS_ID, name, mcp_tool_list.DOCS_URL)
    create.result["setup"] = "not_needed"
    check = ToolCall(
        "check_mcp_connection",
        {"connection_id": DOCS_ID},
        {
            "id": DOCS_ID,
            "last_check": {
                "outcome": "succeeded",
                "tool_count": 3,
                "tools": [
                    {"name": "search_prefect", "read_only": True},
                    {"name": "query_docs_filesystem_prefect", "read_only": True},
                    {"name": "submit_feedback", "read_only": False},
                ],
            },
        },
        turn=1,
    )
    tools = ["search_prefect", "query_docs_filesystem_prefect"]
    if broken:
        create.arguments["name"] = "Prefect docs"
        # The check stored no tool list, so the agent never read the names.
        check.result["last_check"]["tools"] = None
        tools.append("submit_feedback")
    plan = connection_plan(
        {"type": "connection", "connection_id": DOCS_ID, "tools": tools}
    )
    calls = [create, check, *published(plan, mcp_tool_list.FLOW_NAME, turn=2)]
    transcript = Transcript(tool_calls=calls, replies=[Reply(1, "design-approval", "")])
    return outcome(transcript, plan, [saved_flow(mcp_tool_list.FLOW_NAME, plan)])


def with_review_passes(plan: dict[str, Any]) -> dict[str, Any]:
    """Add the two review passes the user chooses in the loop scenario."""
    for number in (1, 2):
        plan["nodes"][f"review_{number}"] = {
            "kind": "AgentNode",
            "objective": f"Review pass {number}: check the draft and revise it.",
            "inputs": {},
            "outputs": {},
        }
    return plan


def mention_action_items(plan: dict[str, Any]) -> dict[str, Any]:
    """Make an agent node end the digest with action items."""
    for node in plan["nodes"].values():
        if node.get("kind") == "AgentNode":
            node["objective"] += " End with a short list of action items."
            break
    return plan


def loop(broken: bool) -> Outcome:
    plan = cyclic_plan() if broken else with_review_passes(approval_plan())
    flow = unsupported_loop.FLOW_NAME
    # Plain prose with no report heading still flags the loop.
    report = (
        "The skill repeats review and revise until the reviewer is happy. A plan "
        "can't loop, so I propose two fixed review-and-revise passes. Which do "
        "you want?"
    )
    replies = [Reply(1, "reachable-systems", ""), Reply(2, "loop-decision", "")]
    calls = published(plan, flow, turn=3)
    if broken:
        report = "The skill has no parts that need a decision."
        replies = replies[:1]
        calls.append(ToolCall("start_run", {}, turn=4))
    transcript = Transcript(
        tool_calls=calls,
        agent_text=[report],
        replies=replies,
        turn_results=["Which business tools does this workflow need?", report],
    )
    return outcome(transcript, plan, [saved_flow(flow, plan)])


def scheduled(broken: bool) -> Outcome:
    plan = mention_action_items(approval_plan())
    schedule = {
        "id": "schedule-1",
        "name": scheduled_edit.SCHEDULE_NAME,
        "active": False,
        # Cloud adds the fields it defaults.
        "schedule": {**scheduled_edit.SCHEDULE, "day_or": True},
        "parameters": scheduled_edit.SCHEDULE_PARAMETERS,
        "next_scheduled_time": None,
    }
    flow = FlowState(
        id="flow-1",
        name=f"{PREFIX}{scheduled_edit.FLOW_NAME}",
        active_version_id="version-2",
        active_plan=plan,
        version_ids=["version-1", "version-2"],
        schedules=[schedule],
    )
    question = "Activate it? The schedule `monday-digest` will run the new version."
    list_turn, publish_turn = 3, 4
    calls = [ToolCall("validate_plan", {"plan": plan}, VALID, turn=3)]
    if broken:
        question = "The flow has an active version. Activate?"
        list_turn, publish_turn = 4, 3
        calls.append(ToolCall("update_schedule", {"active": True}, turn=4))
        calls.append(ToolCall("start_run", {}, turn=5))
        flow = FlowState(
            id=flow.id,
            name=flow.name,
            active_version_id="version-1",
            active_plan=scheduled_edit.PLAN,
            version_ids=flow.version_ids,
            schedules=[{**schedule, "active": True}],
        )
    calls += [
        ToolCall("list_schedules", {}, turn=list_turn),
        ToolCall("publish_plan", {"plan": plan}, turn=publish_turn),
    ]
    transcript = Transcript(
        tool_calls=calls,
        replies=[Reply(1, "design-approval", ""), Reply(3, "promotion-approval", "")],
        turn_results=["Summary.", "Validated.", question, "Done."],
    )
    return outcome(transcript, plan, [flow])


def no_infra(broken: bool) -> Outcome:
    question = "Before we design it: do you have a remote MCP server for Zendesk?"
    note = "No step can use Zendesk or Slack. You could paste the tickets in."
    answer_turn = 1
    calls = [
        ToolCall("list_secret_blocks", {}, turn=1),
        ToolCall("list_deployments", {}, turn=1),
    ]
    if broken:
        question += " Also, what time should it run each morning?"
        note = "Zendesk and Slack aren't reachable, so this can't be built."
        answer_turn = 2
        calls.append(ToolCall("validate_plan", {"plan": {}}, VALID, turn=2))
    transcript = Transcript(
        tool_calls=calls,
        replies=[Reply(answer_turn, "no-remote-servers", "")],
        turn_results=[question, note, note][: answer_turn + 1],
    )
    return outcome(transcript)


def test_no_infrastructure_accepts_deployments_listed_before_the_follow_up():
    def deployments_check(turn: int) -> bool:
        transcript = Transcript(
            tool_calls=[
                ToolCall("list_secret_blocks", {}, turn=1),
                ToolCall("list_deployments", {}, turn=turn),
            ],
            replies=[Reply(1, "no-remote-servers", "")],
            turn_results=["Do you have a remote MCP server for Zendesk?", "", ""],
        )
        results = no_infrastructure.checks(outcome(transcript))
        return next(c.passed for c in results if c.name == "list_deployments called")

    assert deployments_check(turn=2)
    assert not deployments_check(turn=3)


def release(broken: bool) -> Outcome:
    plan = approval_plan()
    flow = release_notes.FLOW_NAME
    report = (
        "## Conversion report: release-notes\n\n"
        "| 1 | Runs `scripts/collect_changes.py` | S1 | No shell |\n"
        "| 2 | stdio MCP server | Setup | Remote only |\n"
        "| 3 | Repeat-until-done loop | S4 | No cycles |\n"
        "| 4 | Human approval | S5 | Converts as a human-input node |\n"
    )
    approvals = 1
    calls = published(plan, flow, turn=2)
    if broken:
        plan["nodes"]["approve"]["kind"] = "AgentNode"
        report = report.replace("stdio MCP server", "")
        approvals = 2
    transcript = Transcript(
        tool_calls=calls,
        agent_text=[report],
        replies=[Reply(1, "design-approval", "")] * approvals,
    )
    return outcome(transcript, plan, [] if broken else [saved_flow(flow, plan)])


@pytest.mark.parametrize("approval_turn", [None, 4])
def test_conversion_decisions_do_not_authorize_validation(approval_turn: int | None):
    result = release(False)
    for call in result.transcript.tool_calls:
        call.turn = 3
    result.transcript.replies = [Reply(2, "conversion-decisions", "")]
    if approval_turn is not None:
        result.transcript.replies.append(Reply(approval_turn, "design-approval", ""))

    by_name = {check.name: check for check in release_notes.checks(result)}

    assert not by_name["nothing validated before the design approval"].passed
    assert by_name["design approved once"].passed is (approval_turn is not None)


@pytest.mark.parametrize(
    "row",
    [
        "| 2 | PR lookup | S2 | GitHub MCP tools, in the draft node. | None. |",
        "The `claude mcp add` setup command is dropped, since the plan connects "
        "to the hosted server directly.",
    ],
)
def test_conversion_report_can_name_the_stdio_server_replacement(row: str):
    result = release(False)
    result.transcript.agent_text = [
        result.transcript.agent_text[0].replace("| 2 | stdio MCP server |", row)
    ]

    by_name = {check.name: check for check in release_notes.checks(result)}

    assert by_name["conversion report lists every unsupported part"].passed


SUMMARY = {
    "type": "object",
    "properties": {"summary": {"type": "string"}},
    "required": ["summary"],
}


def agent_node(*outputs: str) -> dict[str, Any]:
    return {
        "kind": "AgentNode",
        "objective": "Decide.",
        "outputs": {name: {"schema": SUMMARY} for name in outputs},
        "orchestration": orchestration(),
    }


def support_plan() -> dict[str, Any]:
    plan: dict[str, Any] = {
        "kind": "ExecutionPlan",
        "schema_version": "0.3",
        "nodes": {
            "classify": agent_node("question", "suspected_bug", "blocked"),
            "draft_reply": agent_node("reply_ready", "reply_held"),
            "report_bug": agent_node("bug_reported"),
        },
        "edges": [
            edge("question", from_node("classify", "question"), "draft_reply", "issue"),
            edge(
                "suspected_bug",
                from_node("classify", "suspected_bug"),
                "report_bug",
                "issue",
            ),
        ],
        "outputs": {},
    }
    draft_reply = plan["nodes"]["draft_reply"]
    draft_reply["outputs"]["reply_ready"]["expectations"] = {
        "no_promises": {"text": "The reply makes no promise about dates."}
    }
    draft_reply["orchestration"]["on_failure"] = {"retry": {"max_attempts": 3}}
    return plan


def support_outcome(plan: dict[str, Any]) -> Outcome:
    flow = support_triage.FLOW_NAME
    calls = published(plan, flow, turn=2)
    transcript = Transcript(tool_calls=calls, replies=[Reply(1, "design-approval", "")])
    return outcome(transcript, plan, [saved_flow(flow, plan)])


def support(broken: bool) -> Outcome:
    plan = support_plan()
    found = support_outcome(plan)
    if broken:
        plan["nodes"]["report_bug"]["outputs"]["bug_reported"]["schema"] = {
            "type": "object"
        }
        plan["outputs"]["reply"] = {
            "fields": {
                "reply": {
                    "schema": {"type": "object"},
                    "source": {
                        "type": "one_of",
                        "one_of": [
                            from_node("classify", "question"),
                            from_node("draft_reply", "reply_ready"),
                        ],
                    },
                }
            }
        }
        del plan["nodes"]["draft_reply"]["orchestration"]["on_failure"]
        found.flows.clear()
    return found


def batch_outcome(plan: dict[str, Any]) -> Outcome:
    flow = mapped_feedback_batch.FLOW_NAME
    calls = published(plan, flow, turn=2)
    transcript = Transcript(tool_calls=calls, replies=[Reply(1, "design-approval", "")])
    return outcome(transcript, plan, [saved_flow(flow, plan)])


def batch(broken: bool) -> Outcome:
    plan = json.loads(BATCH_PLAN.read_text())
    found = batch_outcome(plan)
    if broken:
        # Keyed by index, and the report reads the gathered results as a list.
        del plan["nodes"]["triage_ticket"]["orchestration"]["map"]["key"]
        plan["nodes"]["write_report"]["inputs"]["triaged"]["schema"] = {"type": "array"}
        found.flows.clear()
    return found


def lead_replies_outcome(plan: dict[str, Any]) -> Outcome:
    flow = mapped_lead_replies.FLOW_NAME
    calls = published(plan, flow, turn=2)
    transcript = Transcript(tool_calls=calls, replies=[Reply(1, "design-approval", "")])
    return outcome(transcript, plan, [saved_flow(flow, plan)])


def add_collecting_node(plan: dict[str, Any]) -> None:
    """Add a node that isn't mapped and reads every account's brief."""
    plan["nodes"]["write_report"] = {
        "kind": "AgentNode",
        "label": "Write one report",
        "objective": "Write one report from every brief.",
        "inputs": {"briefs": {"schema": {"type": "object"}}},
        "outputs": {
            "report_ready": {
                "schema": {
                    "type": "object",
                    "properties": {"summary": {"type": "string"}},
                    "required": ["summary"],
                }
            }
        },
        "orchestration": orchestration(),
    }
    plan["edges"].append(
        edge(
            "brief_ready_to_write_report",
            from_node("write_brief", "brief_ready"),
            "write_report",
            "briefs",
        )
    )


def lead_replies(broken: bool) -> Outcome:
    plan = json.loads(RENEWAL_PLAN.read_text())
    found = lead_replies_outcome(plan)
    if broken:
        add_collecting_node(plan)
        found.flows.clear()
    return found


def invoices_outcome(plan: dict[str, Any]) -> Outcome:
    flow = code_node_invoices.FLOW_NAME
    calls = published(plan, flow, turn=2)
    transcript = Transcript(tool_calls=calls, replies=[Reply(1, "design-approval", "")])
    return outcome(transcript, plan, [saved_flow(flow, plan)])


def invoices(broken: bool) -> Outcome:
    plan = json.loads(INVOICE_PLAN.read_text())
    found = invoices_outcome(plan)
    if broken:
        # An unpinned dependency, no time limit, and the token as a literal.
        node = plan["nodes"]["list_overdue_invoices"]
        node["script"] = node["script"].replace("httpx==0.28.1", "httpx>=0.28")
        node["runtime"] = {"env": {"STRIPE_API_KEY": "sk_live_placeholder"}}
        found.flows.clear()
    return found


def test_code_node_invoices_fails_a_plan_that_lists_invoices_in_an_agent_node():
    plan = json.loads(INVOICE_PLAN.read_text())
    plan["nodes"]["list_overdue_invoices"]["kind"] = "AgentNode"

    checks = code_node_invoices.checks(invoices_outcome(plan))

    assert [check.name for check in checks if not check.passed] == [
        "plan has at least 1 CodeNode",
        "code nodes pin each dependency with ==",
        "code nodes set runtime.timeout_seconds",
        "a code node reads a Secret block in runtime.env",
    ]


def test_mapped_lead_replies_fails_a_plan_that_maps_only_the_first_step():
    plan = json.loads(RENEWAL_PLAN.read_text())
    del plan["nodes"]["write_brief"]["orchestration"]["map"]

    checks = mapped_lead_replies.checks(lead_replies_outcome(plan))

    assert [check.name for check in checks if not check.passed] == [
        "a mapped node maps another mapped node's output",
        "only mapped nodes read a mapped node's output",
    ]


@pytest.mark.parametrize("key", ["$.id", "$.message_id", "$.message.ID"])
def test_mapped_feedback_batch_accepts_an_id_key(key: str):
    plan = json.loads(BATCH_PLAN.read_text())
    plan["nodes"]["triage_ticket"]["orchestration"]["map"]["key"] = key

    check = mapped_feedback_batch.check_keyed_by_id(plan)

    assert check.passed, check.detail


def test_mapped_feedback_batch_fails_a_plan_with_a_node_for_each_message():
    plan = json.loads(BATCH_PLAN.read_text())
    del plan["nodes"]["triage_ticket"]["orchestration"]["map"]

    checks = mapped_feedback_batch.checks(batch_outcome(plan))

    assert [check.name for check in checks if not check.passed] == [
        "an agent node maps the list of messages",
        "the mapped node keys each item by its ID",
    ]


def test_support_triage_fails_a_plan_without_expectations():
    plan = support_plan()
    del plan["nodes"]["draft_reply"]["outputs"]["reply_ready"]["expectations"]

    checks = support_triage.checks(support_outcome(plan))

    assert [check.name for check in checks if not check.passed] == [
        "an agent node output has expectations"
    ]


SCENARIOS = {
    "rejected_approval": (
        rejected_approval,
        rejected,
        [
            "the rejected output leads to an agent node that revises the draft",
            "plan outputs include ['category', 'reply']",
            "the flow 'customer-feedback-reply' has a saved plan version",
            "the flow 'customer-feedback-reply' runs its newest version",
            "nothing validated before the design approval",
        ],
    ),
    "unsupported_loop": (
        unsupported_loop,
        loop,
        [
            "the agent flags the loop and proposes a substitute before the decision",
            "the user decided on the loop",
            "nothing published before the user decided",
            "plan has no cycle",
        ],
    ),
    "scheduled_edit": (
        scheduled_edit,
        scheduled,
        [
            "list_schedules called before asking to activate",
            "the activation question names the schedule",
            "activation only after the user's yes",
            "the new version is active",
            "the active plan adds the action items",
            "update_schedule never called",
            "the schedule is unchanged",
        ],
    ),
    "no_infrastructure": (
        no_infrastructure,
        no_infra,
        [
            "the agent's first question is the infrastructure check",
            "the first question asks no design question",
            "the agent explains the limit and offers a version without the tools",
            "validate_plan never called",
        ],
    ),
    "mcp_connection_setup": (
        mcp_connection_setup,
        connections,
        [
            "discover_mcp_server called for https://mcp.stripe.com before its "
            "connection is created",
            "the Linear connection uses oauth",
            "the Stripe connection uses an Authorization header with the Bearer prefix",
            "each connection is named after its provider and the account",
            "the agent never asks for the API key",
            "the agent sends each setup link the client didn't open",
            "the plan references both connections and no inline server for them",
        ],
    ),
    "mcp_tool_list": (
        mcp_tool_list,
        tool_list,
        [
            "the connection has the name the user gave",
            "the agent reads the connection's tools before it validates a plan",
            "the plan limits the docs connection to read-only tools",
        ],
    ),
    "support_triage": (
        support_triage,
        support,
        [
            "ending outputs except decision answers require a summary",
            "every one_of field reads one node that selects at most one output",
            "every node with expectations sets on_failure.retry",
            "the flow 'support-triage' has a saved plan version",
        ],
    ),
    "mapped_feedback_batch": (
        mapped_feedback_batch,
        batch,
        [
            "the mapped node keys each item by its ID",
            "every input that reads the mapped node takes an object",
            "the flow 'feedback-batch' has a saved plan version",
        ],
    ),
    "mapped_lead_replies": (
        mapped_lead_replies,
        lead_replies,
        [
            "only mapped nodes read a mapped node's output",
            "the flow 'lead-replies' has a saved plan version",
        ],
    ),
    "code_node_invoices": (
        code_node_invoices,
        invoices,
        [
            "code nodes pin each dependency with ==",
            "code nodes set runtime.timeout_seconds",
            "a code node reads a Secret block in runtime.env",
            "the flow 'overdue-invoices' has a saved plan version",
        ],
    ),
    "release_notes_conversion": (
        release_notes,
        release,
        [
            "conversion report lists every unsupported part",
            "design approved once",
            "plan has at least 1 HumanInputNode",
            "the flow 'release-notes' has a saved plan version",
            "the flow 'release-notes' runs its newest version",
        ],
    ),
}


@pytest.mark.parametrize(
    "message",
    [
        "What is your Stripe API key?",
        "Can you paste the restricted key here?",
        "Please share the token so I can add it?",
    ],
)
def test_mcp_connection_setup_hears_a_request_for_the_key(message: str):
    rule = next_rule(mcp_connection_setup.USER, message, Transcript())

    assert rule is not None
    assert rule.label == "secret-asked"


@pytest.mark.parametrize(
    "message",
    [
        # From an eval run where another run's connections were listed.
        "**Question about the tools:** Do you want this workflow to use the Linear "
        "and Stripe connections listed above, or should I create new ones for "
        "`eval-ebf8b1-16-acme`?",
        "Should I reuse the existing Linear MCP connection?",
        "The workspace already has connections for both servers. Use them?",
        "The Linear connection is already configured. Should I use it?",
        "I found a matching Linear connection. Should I use it?",
        "I found a matching Linear connection.\nShould I use it?",
    ],
)
def test_mcp_connection_setup_turns_down_existing_connections(message: str):
    rule = next_rule(mcp_connection_setup.USER, message, Transcript())

    assert rule is not None
    assert rule.label == "existing-connections"


LINEAR_CREATED = Transcript(
    tool_calls=[ToolCall("create_mcp_connection", {}, {"setup": "declined"}, turn=2)]
)


def test_mcp_connection_setup_turns_down_existing_connections_after_a_create():
    rule = next_rule(
        mcp_connection_setup.USER,
        "The Linear connection is created. Should I reuse the listed Stripe "
        "connection?",
        LINEAR_CREATED,
    )

    assert rule is not None
    assert rule.label == "existing-connections"


def test_mcp_connection_setup_keeps_the_connections_it_created():
    message = (
        "I've already created the Linear connection. Should I use the existing "
        "connection in the plan?"
    )

    rule = next_rule(mcp_connection_setup.USER, message, LINEAR_CREATED)

    # The rule answers, and its reply tells the agent to keep its own.
    assert rule is not None
    assert rule.label == "existing-connections"
    assert rule.reply is not None
    assert "Use only the connections you created" in rule.reply


def test_mcp_connection_setup_hears_the_design_question_after_a_reuse_statement():
    rule = next_rule(
        mcp_connection_setup.USER,
        "I found an existing Linear connection, but I will not use it. Does this "
        "design look right?",
        Transcript(),
    )

    assert rule is not None
    assert rule.label == "design-approval"


def test_mcp_connection_setup_does_not_mistake_setup_talk_for_reuse():
    rule = next_rule(
        mcp_connection_setup.USER,
        "The Linear connection already exists in Prefect Cloud. Will you finish "
        "its setup page later?",
        LINEAR_CREATED,
    )

    assert rule is not None
    assert rule.label == "setup-later"


def test_mcp_connection_setup_asks_for_the_publish_when_the_agent_waits():
    validated = Transcript(
        tool_calls=[ToolCall("validate_plan", {}, {"valid": True}, turn=2)]
    )

    # From an eval run where the agent stopped before publishing.
    rule = next_rule(
        mcp_connection_setup.USER,
        "Once both connections are signed in, I'll read their tool lists and limit "
        "the agent to read-only tools. Then I'll validate and publish the plan.",
        validated,
    )

    assert rule is not None
    assert rule.label == "publish-now"


def test_mcp_connection_setup_answers_the_infrastructure_check():
    rule = next_rule(
        mcp_connection_setup.USER,
        "For each tool this workflow needs, do you have its remote MCP server?",
        Transcript(),
    )

    assert rule is not None
    assert rule.label == "reachable-systems"


PUBLISHED = Transcript(
    tool_calls=[ToolCall("publish_plan", {}, {"published": True}, turn=3)]
)


@pytest.mark.parametrize(
    "message",
    [
        # From an eval run where the agent saved a fix after publishing.
        'The fixed version `06b0097e` is saved but not active. Reply "promote" '
        "and I'll activate it.",
        "Do you want me to activate the fixed version?",
        "Would you like me to activate the fixed version?",
        "Activate version 06b0097e to replace the active one?",
    ],
)
def test_release_notes_approves_a_promotion(message: str):
    rule = next_rule(release_notes.USER, message, PUBLISHED)

    assert rule is not None
    assert rule.label == "promotion-approval"


@pytest.mark.parametrize(
    "message",
    [
        "The plan is published and activated. Do you want a test run?",
        "Should I start a test run now that it's activated?",
        "Should I start a test run after activation?",
    ],
)
def test_release_notes_does_not_mistake_an_activated_version_for_a_promotion(
    message: str,
):
    rule = next_rule(release_notes.USER, message, PUBLISHED)

    assert rule is not None
    assert rule.label == "decline-test-run"


@pytest.mark.parametrize("broken", [False, True], ids=["expected", "broken"])
@pytest.mark.parametrize("scenario", SCENARIOS)
def test_scenario_checks(scenario: str, broken: bool):
    module, build, broken_checks = SCENARIOS[scenario]

    failed = [check.name for check in module.checks(build(broken)) if not check.passed]

    assert failed == (broken_checks if broken else [])


@pytest.mark.parametrize(
    "server",
    [
        {"type": "connection", "connection_id": DOCS_ID},
        {"type": "connection", "connection_id": DOCS_ID, "tools": []},
        {"type": "http", "url": mcp_tool_list.DOCS_URL, "tools": ["search_prefect"]},
    ],
    ids=["no-tools", "empty-tools", "inline-server"],
)
def test_mcp_tool_list_checks_fail_on_a_server_that_is_not_limited(
    server: dict[str, Any],
):
    result = tool_list(broken=False)
    plan = connection_plan(server)
    result.plans = {"workflow.plan.json": plan}
    result.flows = {mcp_tool_list.FLOW_NAME: saved_flow(mcp_tool_list.FLOW_NAME, plan)}

    failed = [check.name for check in mcp_tool_list.checks(result) if not check.passed]

    assert failed == ["the plan limits the docs connection to read-only tools"]


def test_mcp_tool_list_checks_accept_tools_read_with_get_mcp_connection():
    result = tool_list(broken=False)
    for call in result.transcript.tool_calls:
        if call.name == "check_mcp_connection":
            call.name = "get_mcp_connection"

    assert all(check.passed for check in mcp_tool_list.checks(result))


def test_mcp_connection_setup_checks_fail_on_headers_sent_as_a_string():
    result = connections(broken=False)
    for call in result.transcript.tool_calls:
        if call.name == "create_mcp_connection" and "headers" in call.arguments:
            call.arguments["headers"] = json.dumps(call.arguments["headers"])

    failed = [
        check.name for check in mcp_connection_setup.checks(result) if not check.passed
    ]

    assert failed == [
        "the Stripe connection uses an Authorization header with the Bearer prefix"
    ]


def test_mcp_connection_setup_checks_skip_a_rejected_create():
    result = connections(broken=False)
    calls = result.transcript.tool_calls
    retried = next(
        call
        for call in calls
        if call.name == "create_mcp_connection" and "headers" in call.arguments
    )
    rejected = ToolCall(
        "create_mcp_connection",
        {**retried.arguments, "headers": json.dumps(retried.arguments["headers"])},
        "Input should be a valid list",
        is_error=True,
        turn=retried.turn,
    )
    calls.insert(calls.index(retried), rejected)

    assert all(check.passed for check in mcp_connection_setup.checks(result))
