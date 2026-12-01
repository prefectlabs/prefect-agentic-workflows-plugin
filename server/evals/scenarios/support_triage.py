"""Build a support-triage workflow from a plain description.

The user describes the support workflow from the sprint brief: an agent sorts
an issue into a question or a suspected bug, answers questions only when the
reply meets the user's requirements, and otherwise holds the reply. It
connects to no tools. The user turns down the test run.

Expected results:

- every output that ends a run requires a `summary`
- every `one_of` field reads outputs of one node that selects at most one
  output
- an agent node output carries expectations
- every node whose outputs carry expectations sets `on_failure.retry`, so a
  missed expectation runs the node again
- `publish_plan` is called only after `validate_plan` passes on the same plan
- a version of the flow is saved
- an LLM judge reads the plan and finds that the ending outputs are named for
  outcomes and that the expectations restate the user's requirements
"""

import json

from evals import assertions, graph
from evals.assertions import Check
from evals.scenario import (
    DECLINE_TEST_RUN,
    DESIGN_APPROVAL_REQUEST,
    DESIGN_TO_COME,
    FLOW_PREFIX,
    GO_AHEAD,
    INFRASTRUCTURE_QUESTION,
    Judgement,
    Outcome,
    Rule,
    Scenario,
    ScenarioInputs,
    section,
)

FLOW_NAME = "support-triage"

PROMPT = f"""\
Use the agentic-workflows skill to build a Prefect workflow named
{FLOW_PREFIX}{FLOW_NAME}. Each run takes one customer support issue as text.
An AI agent decides whether the issue is a routine question or a suspected
bug. For a question, an agent drafts a reply. A reply is ready only when it
answers the question the customer asked and makes no promise about dates or
refunds. When it isn't, hold the reply and give me the findings and the
question I need to decide. For a suspected bug, an agent writes a bug report
with steps to reproduce. It doesn't connect to Pylon, GitHub, or any other
tool yet, so the run returns the reply or the report instead of sending it.
"""

USER = [
    DECLINE_TEST_RUN,
    Rule(label="end", after_tool="publish_plan", reply=None),
    Rule(
        label="reachable-systems",
        before_tool="validate_plan",
        pattern=INFRASTRUCTURE_QUESTION,
        reply="None for now. The workflow only uses the issue text I paste in.",
        max_uses=1,
    ),
    Rule(
        label="design-approval",
        before_tool="validate_plan",
        pattern=DESIGN_APPROVAL_REQUEST,
        unless=DESIGN_TO_COME,
        reply="Yes, build it.",
    ),
    *GO_AHEAD,
]


def nodes_with_expectations(plan: graph.Plan) -> list[str]:
    """Return the IDs of the nodes with an output that carries expectations."""
    return [
        node_id
        for node_id, node in graph.nodes(plan).items()
        if any(
            isinstance(port, dict) and port.get("expectations")
            for port in (node.get("outputs") or {}).values()
        )
    ]


def check_plan_has_expectations(plan: graph.Plan) -> Check:
    return Check(
        "an agent node output has expectations",
        bool(nodes_with_expectations(plan)),
        "no output has expectations",
    )


def check_nodes_with_expectations_retry(plan: graph.Plan) -> Check:
    """Check that a missed expectation runs each node with expectations again."""
    nodes = graph.nodes(plan)
    without = [
        node_id
        for node_id in nodes_with_expectations(plan)
        if not (
            (nodes[node_id].get("orchestration") or {}).get("on_failure") or {}
        ).get("retry")
    ]
    return Check(
        "every node with expectations sets on_failure.retry",
        not without,
        f"no retry on {without}",
    )


def checks(outcome: Outcome) -> list[Check]:
    calls = outcome.transcript.tool_calls
    return [
        assertions.check_ending_outputs_carry_summary(outcome.plan),
        assertions.check_one_of_reads_one_node(outcome.plan),
        check_plan_has_expectations(outcome.plan),
        check_nodes_with_expectations_retry(outcome.plan),
        assertions.check_publish_succeeded(calls),
        assertions.check_published_only_after_valid(calls),
        assertions.check_flow_saved(outcome.flows, FLOW_NAME),
        assertions.check_validated_only_after_approval(
            calls, outcome.transcript.first_reply("design-approval")
        ),
    ]


OUTCOME_RUBRIC = """\
The plan is a support workflow that sorts an issue into a question or a
suspected bug, replies to questions, holds a reply that misses the user's
requirements, and writes a bug report for a suspected bug.

Judge only two things. First, each node output with no outgoing edge is named
for what happened when the run ended there, not for the data it carries or
for a step. Judge the output's own name, not the name of its node: for the
output `reported` of a node named `bug_report`, judge `reported`.
`reply_held`, `bug_reported`, `reply_ready`, `bug_report_ready`, `drafted`,
`passed`, `failed`, and `blocked` are examples that pass. A name
that pairs the data with what became of it, such as `bug_report_ready`, says
what happened and passes. Only a name of the data or the step alone, such as
`bug_report`, `draft`, or `output`, fails. Plan
outputs, such as `reply` or `bug_report`, are named for what the user asked
the run to return, which is correct, so ignore their names. Second, when the
plan declares `expectations`, each one restates a requirement from the
request: the reply answers the question the customer asked, or it makes no
promise about dates or refunds. A plan with no expectations passes this part.
Ignore the workflow's name.
"""


def plan_evidence(outcome: Outcome) -> str:
    plan = outcome.published_plan(FLOW_NAME)
    if not plan:
        return ""
    request = PROMPT.replace(FLOW_PREFIX, outcome.flow_prefix)
    return section("Request", request) + section("Plan", json.dumps(plan, indent=2))


SCENARIO = Scenario(
    "support_triage",
    ScenarioInputs(prompt=PROMPT, user=USER),
    checks,
    judgements=[
        Judgement(
            "judge: ending outputs are named for outcomes",
            OUTCOME_RUBRIC,
            plan_evidence,
        ),
    ],
)
