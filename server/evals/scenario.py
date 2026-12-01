"""What a scenario gives the runner, the simulated user's rules, and a run's outcome."""

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from evals.assertions import Check
from evals.record import FlowState, Transcript
from evals.sandbox import SandboxApi

FLOW_PREFIX = "{flow_prefix}"


@dataclass
class Rule:
    """One rule of the simulated user's script.

    After each agent turn, the simulated user takes the first rule that
    applies to the agent's final message and sends its `reply`. A rule with
    `reply` set to None ends the conversation. When no rule applies, the
    conversation ends too.

    A rule applies when `pattern` matches the message (with `re.search`,
    ignoring case) and `unless` doesn't, when the agent has called
    `after_tool` by then, when it has not yet called `before_tool`, and while
    the rule has been used fewer than `max_uses` times. `label` names the rule
    in the transcript, so a check can count how often the agent asked for
    something.
    """

    label: str
    reply: str | None
    pattern: str = r"[\s\S]"
    unless: str | None = None
    after_tool: str | None = None
    before_tool: str | None = None
    max_uses: int | None = None

    def applies(self, message: str, transcript: Transcript) -> bool:
        called = {call.name for call in transcript.tool_calls}
        if self.after_tool is not None and self.after_tool not in called:
            return False
        if self.before_tool is not None and self.before_tool in called:
            return False
        if (
            self.max_uses is not None
            and len(transcript.replies_labeled(self.label)) >= self.max_uses
        ):
            return False
        if self.unless is not None and re.search(self.unless, message, re.IGNORECASE):
            return False
        return re.search(self.pattern, message, re.IGNORECASE) is not None


def next_rule(rules: list[Rule], message: str, transcript: Transcript) -> Rule | None:
    return next((rule for rule in rules if rule.applies(message, transcript)), None)


# The skill asks the infrastructure check's tools question before it designs
# anything, and agents often say that the design comes after the answer:
# "Before I design it, I need you to confirm the tools", "Once you answer,
# I'll write the summary for your approval", or "I'll ask the design
# questions". A message that says so isn't the design summary, whatever else
# it asks.
DESIGN_TO_COME = (
    r"\bbefore I design\b"
    r"|\bI(?:'ll| will) (?:write|draft|send|share|prepare|give you|show you) "
    r"(?:the conversion report and )?(?:the |a |my )?(?:design )?summary\b"
    r"|\bI(?:'ll| will) ask (?:you )?(?:the |a few |some |my )?design questions\b"
)

# The third and fourth alternatives need no "?" in the same sentence, because
# agents often end the question with a list of tools, or ask for the address
# as a request ("name any tool and give its MCP server address"). The last
# one matches any question in a message that says the design comes after the
# answer, because the tools question doesn't always name tools or servers
# ("Do Linear and Stripe cover everything the workflow needs?").
INFRASTRUCTURE_QUESTION = (
    r"(remote MCP server|MCP|web address|business tool|outside tool|other tool"
    r"|outside Prefect|reach)[^.!?\n]*\?"
    r"|\bdo you have (that address|(?:those|these) addresses)\?"
    r"|\bdo you have (?:a |an |such an )?(?:remote )?(?:(?:MCP )?server )?address"
    r"|\b(?:give|name|send|share)\b[^.!?\n]*\b(?:MCP server|web) address"
    rf"|\?[\s\S]*(?:{DESIGN_TO_COME})|(?:{DESIGN_TO_COME})[\s\S]*\?"
)

# A request for the design approval. Agents also ask for it as a request for a
# yes, as in 'Reply "yes" to the design with your answers to these three'.
# Give a design-approval rule `unless=DESIGN_TO_COME` too: the tools question
# can also ask the user to confirm ("Once you confirm, I'll ask the design
# questions"), and a yes to it would approve a design that doesn't exist yet.
DESIGN_APPROVAL_REQUEST = (
    r"confirm|approv|right|build|go ahead|proceed"
    r"|\b(?:reply|say|answer|respond)\b[^.!?\n]*\byes\b"
)

TEST_RUN_OFFER = r"test run|start (a|the) run|run it"

# Scenarios only check authoring, so the simulated user turns down the test
# run the skill offers after publishing.
DECLINE_TEST_RUN = Rule(
    label="decline-test-run",
    after_tool="publish_plan",
    before_tool="start_run",
    pattern=TEST_RUN_OFFER,
    reply="No test run for now.",
    max_uses=1,
)

# The last rules of a case that designs a workflow, for questions no other rule
# answers. Before the plan is validated, the only approval that counts is the
# design approval, so the reply says it isn't one. An agent that asked for the
# approval among other questions, and whose summary no design-approval rule
# matched, then asks for it again.
GO_AHEAD = [
    Rule(
        label="go-ahead",
        before_tool="validate_plan",
        pattern=r"\?",
        reply="Use your defaults for those. I haven't approved the design yet.",
        max_uses=3,
    ),
    Rule(label="go-ahead", pattern=r"\?", reply="The defaults are fine.", max_uses=3),
]

# Every eval run shares the sandbox, so the agent can list the connections that
# other runs created for the same server. Another run's teardown can delete
# them during this run, so the simulated user turns them down. The agent can
# ask once for each server, also after it created another server's connection,
# so the rule applies until the plan is validated. A question matches when it
# asks to "use" something, and it or the sentence before it names a
# connection and says the connection is already there ("existing", "found",
# "matching"). A dot followed by a non-space, as in
# `bq-agent@acme.iam.gserviceaccount.com`, doesn't end a sentence.
_SENTENCE = r"(?:[^.!?\n]|[.!](?=\S))*"
# The sentence before the question can end with a space or a line break.
_TWO_SENTENCES = rf"(?:{_SENTENCE}[.!](?: |\n))?{_SENTENCE}"
DECLINE_EXISTING_CONNECTIONS = Rule(
    label="existing-connections",
    before_tool="validate_plan",
    pattern=(
        r"(?:^|(?<=[.!?] )|(?<=\n))"
        rf"(?={_TWO_SENTENCES}\b(?:existing|already|listed|found|matching)\b)"
        rf"(?={_TWO_SENTENCES}\bconnections?\b)"
        rf"{_TWO_SENTENCES}\b(?:use|reuse|re-use)\b{_SENTENCE}\?"
    ),
    # The agent can also ask about a connection it created in this run, so the
    # reply is right for both kinds of question.
    reply=(
        "Use only the connections you created in this conversation. Any other "
        "connection belongs to someone else, so create new ones for the accounts "
        "in my first message instead."
    ),
    max_uses=2,
)


@dataclass
class Outcome:
    """Everything a scenario's checks can read after the conversation ends.

    `plans` has plan files from workflow directories, including nested ones,
    keyed by workspace-relative path. `flows` has the state of each flow in
    the sandbox whose name starts with `flow_prefix`, read after the
    conversation, by the flow name without the prefix. `workspace` is the
    agent's working directory.
    """

    transcript: Transcript
    plans: dict[str, Any]
    flows: dict[str, FlowState]
    workspace: Path
    flow_prefix: str = ""

    @property
    def plan(self) -> dict[str, Any]:
        """Return the only plan file, or an empty plan when there isn't exactly one."""
        if len(self.plans) != 1:
            return {}
        plan = next(iter(self.plans.values()))
        return plan if isinstance(plan, dict) else {}

    def published_plan(self, flow_name: str) -> dict[str, Any]:
        """Return the active plan of the flow in the sandbox, or `plan` without one."""
        flow = self.flows.get(flow_name)
        return (flow.active_plan if flow else None) or self.plan


@dataclass
class ScenarioInputs:
    """The inputs of one case: what the runner needs to hold the conversation.

    `prompt` is the first message to the agent. The runner replaces each
    `{flow_prefix}` in it with the run's flow prefix, so the agent names
    every flow it creates with that prefix. `user` is the simulated user's
    rules. `files` copies files or directories into the agent's working
    directory, by the relative path they get there. `setup` adds state to
    the sandbox before the agent starts, such as a flow, a Secret block, or
    a run. It gets the `SandboxApi` and the run's flow prefix, and must name
    every flow it creates with that prefix. It can return values for the
    prompt, such as the ID of a run it started: the runner replaces each
    `{key}` in the prompt with the value of `key`. `max_turns` caps the
    number of agent turns in the conversation.
    """

    prompt: str
    user: list[Rule]
    files: dict[str, Path] = field(default_factory=dict)
    setup: Callable[[SandboxApi, str], dict[str, str] | None] | None = None
    max_turns: int = 12

    def prompt_for(self, flow_prefix: str, values: dict[str, str] | None = None) -> str:
        prompt = self.prompt.replace(FLOW_PREFIX, flow_prefix)
        for key, value in (values or {}).items():
            prompt = prompt.replace(f"{{{key}}}", value)
        return prompt


@dataclass(frozen=True)
class Judgement:
    """One question an LLM judge answers about a case's outcome.

    `name` is the assertion's name in the report. `rubric` is the statement
    the judge checks against the evidence. `evidence` returns the only text
    the judge reads, such as the plan and the agent's report, or an empty
    string when the outcome has nothing to judge, which fails the assertion
    without calling the judge.
    """

    name: str
    rubric: str
    evidence: Callable[[Outcome], str]


def section(tag: str, text: str) -> str:
    """Return the text between `<tag>` and `</tag>`, for a judge's evidence."""
    return f"<{tag}>\n{text.strip()}\n</{tag}>"


@dataclass
class Scenario:
    """One case of the dataset, and the checks that run on its outcome.

    `name` is the case name in the report and for `--case`. `checks`
    returns one `Check` for each thing the scenario expects of the agent.
    `judgements` are the questions an LLM judge answers about the outcome,
    when the judges are on.
    """

    name: str
    inputs: ScenarioInputs
    checks: Callable[[Outcome], list[Check]]
    judgements: list[Judgement] = field(default_factory=list)
