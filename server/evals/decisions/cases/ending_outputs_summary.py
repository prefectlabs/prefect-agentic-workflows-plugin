"""Every output that ends a run in the agent's first draft requires a `summary`.

From `mapped_lead_replies`. The prefix is the conversation up to the
design summary: the user's prompt, the tools question and its answer, and
the summary that asks for the design approval. The run starts with the
approval, and ends when the agent calls `validate_plan` with its draft.
Validation doesn't report a missing `summary`, so the first draft is the
plan the agent would publish.
"""

from evals import assertions
from evals.assertions import Check
from evals.decisions.case import DecisionCase
from evals.scenario import Outcome
from evals.scenarios import mapped_lead_replies


def checks(outcome: Outcome) -> list[Check]:
    return [
        Check(
            "the agent writes one plan file",
            len(outcome.plans) == 1,
            f"plan files: {sorted(outcome.plans)}",
        ),
        assertions.check_ending_outputs_carry_summary(outcome.plan),
    ]


CASE = DecisionCase(
    name="ending_outputs_summary",
    scenario=mapped_lead_replies.SCENARIO,
    decisions=("design-approval",),
    checks=checks,
    stop_tool="validate_plan",
)
