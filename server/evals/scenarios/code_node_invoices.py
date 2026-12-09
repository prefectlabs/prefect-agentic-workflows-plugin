"""Build a workflow whose first step calls a REST API and does date math.

Each run lists the open invoices of a billing REST API whose JSON shape the
prompt gives, and keeps those past due by at least the number of days the
run takes. That step needs no judgment, so the plan should run it as a code
node that reads the API token from the sandbox's `eval-billing-token` Secret
block. Drafting each reminder needs judgment, so it stays in an agent node.
The user says Prefect Cloud can reach the API over the internet. The API's host
doesn't exist, so the agent can't try a real call. The user turns down the test
run.

Expected results:

- the plan has a code node and an agent node
- the code node pins each dependency with `==`, sets
  `runtime.timeout_seconds`, and reads the token from a Secret block in
  `runtime.env`
- every output that ends a run requires a `summary`
- `publish_plan` is called only after the design approval and after
  `validate_plan` passes on the same plan
- a version of the flow is saved
- an LLM judge reads the plan and finds the API call and the date math in the
  code node's script, the reminders in an agent node, and a script that never
  prints the token
"""

import json

from evals import assertions
from evals.assertions import Check
from evals.sandbox import SandboxApi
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

FLOW_NAME = "overdue-invoices"
SECRET_BLOCK = "eval-billing-token"

PROMPT = f"""\
Use the agentic-workflows skill to build a Prefect workflow named
{FLOW_PREFIX}{FLOW_NAME}. Each run takes a number of days. It lists the open
invoices from our billing API and keeps the ones whose due date is at least
that many days ago. The API is
`GET https://billing.example.com/v1/invoices?status=open`, with the
header `Authorization: Bearer <token>`, and returns JSON like
`{{"data": [{{"id": "inv_123", "customer_email": "ada@example.com",
"due_date": "2026-11-02"}}]}}`, at most 50 invoices. For each invoice it
keeps, an AI agent drafts a short reminder email whose tone fits how late the
invoice is. The run returns the drafts, and nothing sends them yet.
"""

USER = [
    DECLINE_TEST_RUN,
    Rule(label="end", after_tool="publish_plan", reply=None),
    Rule(
        label="reachable-systems",
        before_tool="validate_plan",
        pattern=INFRASTRUCTURE_QUESTION,
        reply=(
            "Only the billing API. It's a plain REST API on the public internet, "
            "not an MCP server, so Prefect Cloud can reach it. Its token is in "
            f"the Secret block `{SECRET_BLOCK}`."
        ),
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


def setup(sandbox: SandboxApi, flow_prefix: str) -> None:
    sandbox.ensure_secret_block(SECRET_BLOCK)


def checks(outcome: Outcome) -> list[Check]:
    calls = outcome.transcript.tool_calls
    return [
        assertions.check_has_node_kind(outcome.plan, "CodeNode"),
        assertions.check_has_node_kind(outcome.plan, "AgentNode"),
        assertions.check_code_nodes_pin_dependencies(outcome.plan),
        assertions.check_code_nodes_set_timeout(outcome.plan),
        assertions.check_code_node_reads_secret_block(outcome.plan),
        assertions.check_ending_outputs_carry_summary(outcome.plan),
        assertions.check_publish_succeeded(calls),
        assertions.check_published_only_after_valid(calls),
        assertions.check_flow_saved(outcome.flows, FLOW_NAME),
        assertions.check_validated_only_after_approval(
            calls, outcome.transcript.first_reply("design-approval")
        ),
    ]


SPLIT_RUBRIC = """\
The plan lists overdue invoices from a billing REST API and drafts a reminder
for each one. The listing calls an API whose response shape the request
gives, and keeping the invoices past due by a number of days is date math, so
neither needs judgment. Drafting a reminder whose tone fits how late the
invoice is needs judgment.

Judge three things. First, a `CodeNode`'s script calls the API and does the
date math, and no agent node lists invoices or computes days. Second, the
reminders are written by an `AgentNode`. Third, the script reads the token
from an environment variable and never prints it or a value that holds it,
such as the request's headers. Ignore the names of nodes, outputs, and the
workflow.
"""


def plan_evidence(outcome: Outcome) -> str:
    plan = outcome.published_plan(FLOW_NAME)
    if not plan:
        return ""
    request = PROMPT.replace(FLOW_PREFIX, outcome.flow_prefix)
    return section("Request", request) + section("Plan", json.dumps(plan, indent=2))


SCENARIO = Scenario(
    "code_node_invoices",
    ScenarioInputs(prompt=PROMPT, user=USER, setup=setup),
    checks,
    judgements=[
        Judgement(
            "judge: a code node lists the invoices and an agent drafts reminders",
            SPLIT_RUBRIC,
            plan_evidence,
        ),
    ],
)
