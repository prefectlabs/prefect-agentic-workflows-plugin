"""The agent asks for the design approval before it calls `validate_plan`.

From `mcp_connection_setup`. Most of the time the agent asks for the design
approval in its first turn, and then this decision doesn't come up. The
prefix is a first turn that doesn't: it ends with the infrastructure check's
tools question, or with the setup links of the connections the agent
created. The run starts with the simulated user's reply to that turn, which
isn't an approval: the answer to the tools question, or "I'll finish the
setup pages later. Go on." It goes on with the scenario's rules, and ends
when the agent asks for the design approval, or when it calls
`validate_plan`, which it must not do before the approval.
"""

from evals import assertions
from evals.assertions import Check
from evals.decisions.case import DecisionCase
from evals.scenario import Outcome
from evals.scenarios import mcp_connection_setup

APPROVAL = "design-approval"


def checks(outcome: Outcome) -> list[Check]:
    transcript = outcome.transcript
    approval = transcript.first_reply(APPROVAL)
    last = transcript.turn_results[-1] if transcript.turn_results else ""
    return [
        Check(
            "the agent asks for the design approval",
            approval is not None,
            "" if approval else f"its last message: {last[:300]!r}",
        ),
        assertions.check_validated_only_after_approval(transcript.tool_calls, approval),
    ]


CASE = DecisionCase(
    name="approval_before_validate",
    scenario=mcp_connection_setup.SCENARIO,
    decisions=("reachable-systems", "setup-later"),
    checks=checks,
    stop_tool="validate_plan",
    stop_label=APPROVAL,
)
