"""Build a workflow that runs several steps for each lead of a list.

Each run takes a list of sales leads. For each lead, an agent decides whether
the company fits, an agent drafts a reply to each lead that fits, and a second
agent checks each draft. The user asks for no result over the whole list, so
each lead's path should end on its own outputs, with no node that reads every
lead's result. It connects to no tools. The user turns down the test run.

Expected results:

- an agent node maps the list, and a later mapped node maps its output, so the
  draft and the check run once for each lead
- no node that isn't mapped reads a mapped node's output
- every output that ends a run requires a `summary`
- `publish_plan` is called only after the design approval and after
  `validate_plan` passes on the same plan
- a version of the flow is saved
"""

from evals import assertions
from evals.assertions import Check
from evals.scenario import (
    DECLINE_TEST_RUN,
    DESIGN_APPROVAL_REQUEST,
    DESIGN_TO_COME,
    FLOW_PREFIX,
    GO_AHEAD,
    INFRASTRUCTURE_QUESTION,
    Outcome,
    Rule,
    Scenario,
    ScenarioInputs,
)

FLOW_NAME = "lead-replies"

PROMPT = f"""\
Use the agentic-workflows skill to build a Prefect workflow named
{FLOW_PREFIX}{FLOW_NAME}. Each run takes a list of up to 20 inbound sales
leads, each with an ID, the company name, and the lead's message. For each
lead, an AI agent decides whether the company fits our product, a data
platform for teams of 50 or more engineers. For each lead that fits, an agent
drafts a reply email, and then a second agent checks the draft: under 120
words, and no discount or price. It doesn't connect to any tool yet, so the run
returns the drafts that pass the check.
"""

USER = [
    DECLINE_TEST_RUN,
    Rule(label="end", after_tool="publish_plan", reply=None),
    Rule(
        label="reachable-systems",
        before_tool="validate_plan",
        pattern=INFRASTRUCTURE_QUESTION,
        reply="None for now. The workflow only uses the leads I pass in.",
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


def checks(outcome: Outcome) -> list[Check]:
    calls = outcome.transcript.tool_calls
    return [
        assertions.check_maps_a_mapped_output(outcome.plan),
        assertions.check_only_mapped_nodes_read_mapped_outputs(outcome.plan),
        assertions.check_ending_outputs_carry_summary(outcome.plan),
        assertions.check_publish_succeeded(calls),
        assertions.check_published_only_after_valid(calls),
        assertions.check_flow_saved(outcome.flows, FLOW_NAME),
        assertions.check_validated_only_after_approval(
            calls, outcome.transcript.first_reply("design-approval")
        ),
    ]


SCENARIO = Scenario(
    "mapped_lead_replies",
    ScenarioInputs(prompt=PROMPT, user=USER),
    checks,
)
