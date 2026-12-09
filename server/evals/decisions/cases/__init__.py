"""The decision cases, by name."""

from evals.decisions.case import DecisionCase
from evals.decisions.cases import approval_before_validate, ending_outputs_summary

CASES: dict[str, DecisionCase] = {
    case.name: case
    for case in [approval_before_validate.CASE, ending_outputs_summary.CASE]
}
