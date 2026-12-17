"""Checks a scenario runs on the plan the agent wrote, its tool calls, and its flows.

Each `check_*` function returns a `Check`, with a detail that says what was
found when the check fails, so the runner can list every result in its table
instead of stopping at the first failure. The other functions read facts from
a plan for checks that a scenario writes itself.
"""

import re
import tomllib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from evals import graph
from evals.record import FlowState, Reply, ToolCall

Plan = graph.Plan

# A PEP 723 metadata block, as the PEP's reference regular expression reads it.
SCRIPT_METADATA = re.compile(
    r"(?m)^# /// (?P<type>[a-zA-Z0-9-]+)$\s(?P<content>(^#(| .*)$\s)+)^# ///$"
)
# A dependency pinned to one version, such as `httpx==0.28.1`.
PINNED_DEPENDENCY = re.compile(
    r"[A-Za-z0-9][A-Za-z0-9._-]*(\[[^\]]*\])?\s*==\s*[A-Za-z0-9.+!-]+"
)


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    detail: str = ""


# Facts about a plan.


def node_kinds(plan: Plan) -> dict[str, str]:
    """Return each node's `kind`, by node ID."""
    return {
        node_id: str(node.get("kind")) for node_id, node in graph.nodes(plan).items()
    }


def nodes_of_kind(plan: Plan, kind: str) -> list[str]:
    return [node_id for node_id, found in node_kinds(plan).items() if found == kind]


def branches(plan: Plan, node_id: str) -> dict[str, set[str]]:
    """Return the nodes each output of a node leads to, by output name.

    An output that no edge starts from maps to an empty set.
    """
    node = graph.nodes(plan).get(node_id, {})
    result: dict[str, set[str]] = {name: set() for name in graph.output_names(node)}
    for source, output, target in graph.node_edges(plan):
        if source == node_id:
            result.setdefault(output, set()).add(target)
    return result


def plan_inputs(plan: Plan) -> set[str]:
    inputs = plan.get("inputs")
    return set(inputs) if isinstance(inputs, dict) else set()


def plan_outputs(plan: Plan) -> set[str]:
    outputs = plan.get("outputs")
    return set(outputs) if isinstance(outputs, dict) else set()


def ending_outputs(plan: Plan) -> set[tuple[str, str]]:
    """Return `(node, output)` for each node output that no edge leaves from."""
    routed = {(source, output) for source, output, _ in graph.node_edges(plan)}
    return {
        (node_id, output)
        for node_id, node in graph.nodes(plan).items()
        for output in graph.output_names(node)
        if (node_id, output) not in routed
    }


def script_dependencies(script: str) -> list[str]:
    """Return the dependencies in a script's `# /// script` block."""
    for match in SCRIPT_METADATA.finditer(script):
        if match.group("type") != "script":
            continue
        content = "".join(
            line[2:] if line.startswith("# ") else line[1:]
            for line in match.group("content").splitlines(keepends=True)
        )
        try:
            metadata = tomllib.loads(content)
        except tomllib.TOMLDecodeError:
            return []
        found = metadata.get("dependencies")
        return [str(item) for item in found] if isinstance(found, list) else []
    return []


def runtime(node: dict[str, Any]) -> dict[str, Any]:
    """Return a node's `runtime`, or an empty dict when it has none."""
    found = node.get("runtime")
    return found if isinstance(found, dict) else {}


def code_nodes(plan: Plan) -> dict[str, dict[str, Any]]:
    return {
        node_id: node
        for node_id, node in graph.nodes(plan).items()
        if node.get("kind") == "CodeNode"
    }


# Checks on a plan.


def check_no_cycle(plan: Plan) -> Check:
    cyclic = graph.find_cycle(plan)
    return Check(
        "plan has no cycle",
        not cyclic,
        f"nodes in or after a cycle: {', '.join(cyclic)}" if cyclic else "",
    )


def check_has_node_kind(plan: Plan, kind: str, *, at_least: int = 1) -> Check:
    found = nodes_of_kind(plan, kind)
    return Check(
        f"plan has at least {at_least} {kind}",
        len(found) >= at_least,
        f"found {len(found)}: {', '.join(found) or 'none'}",
    )


def check_branches(plan: Plan, node_id: str, expected: Mapping[str, set[str]]) -> Check:
    """Check that each named output of a node leads to exactly the expected nodes."""
    found = branches(plan, node_id)
    wrong = {
        output: sorted(found.get(output, set()))
        for output, targets in expected.items()
        if found.get(output, set()) != targets
    }
    return Check(
        f"branches from {node_id}",
        not wrong,
        f"found {found}" if wrong else "",
    )


def check_plan_inputs(plan: Plan, expected: set[str], *, exact: bool = False) -> Check:
    found = plan_inputs(plan)
    passed = found == expected if exact else expected <= found
    return Check(
        f"plan inputs include {sorted(expected)}",
        passed,
        "" if passed else f"found {sorted(found)}",
    )


def check_plan_outputs(plan: Plan, expected: set[str], *, exact: bool = False) -> Check:
    found = plan_outputs(plan)
    passed = found == expected if exact else expected <= found
    return Check(
        f"plan outputs include {sorted(expected)}",
        passed,
        "" if passed else f"found {sorted(found)}",
    )


def check_ending_outputs_carry_summary(plan: Plan) -> Check:
    """Check for a required `summary` on ending outputs except decision answers."""
    nodes = graph.nodes(plan)
    missing = [
        f"{node_id}.{output}"
        for node_id, output in sorted(ending_outputs(plan))
        if nodes[node_id].get("kind") != "DecisionNode"
        and "summary"
        not in (
            ((nodes[node_id].get("outputs") or {}).get(output) or {}).get("schema")
            or {}
        ).get("required", [])
    ]
    return Check(
        "ending outputs except decision answers require a summary",
        not missing,
        f"no required summary on {missing}" if missing else "",
    )


def check_one_of_reads_one_node(plan: Plan) -> Check:
    """Check that each `one_of` plan-output field reads outputs of one node that
    selects at most one output."""
    nodes = graph.nodes(plan)
    bad = []
    for output_name, output in (plan.get("outputs") or {}).items():
        for field_name, field in (output.get("fields") or {}).items():
            source = field.get("source", {})
            if source.get("type") != "one_of":
                continue
            source_nodes = {ref.get("node") for ref in source.get("one_of", [])}
            node = nodes.get(source_nodes.pop(), {}) if len(source_nodes) == 1 else {}
            selection = node.get("orchestration", {}).get("output_selection")
            if selection not in {"exactly_one", "zero_or_one"}:
                bad.append(f"{output_name}.{field_name}")
    return Check(
        "every one_of field reads one node that selects at most one output",
        not bad,
        f"fields {bad}" if bad else "",
    )


def check_maps_a_mapped_output(plan: Plan) -> Check:
    """Check that a mapped node maps another mapped node's output, so a later
    step runs once for each item."""
    mapped = graph.mapped_nodes(plan)
    chained = sorted(
        node_id
        for edge in graph.edges(plan)
        if (source := graph.edge_source(edge)).get("type") == "node_output"
        and source.get("node") in mapped
        and (node_id := graph.edge_target(edge).get("node")) in mapped
        and graph.edge_target(edge).get("input") == mapped[node_id].get("input")
    )
    return Check(
        "a mapped node maps another mapped node's output",
        bool(chained),
        "" if chained else f"no mapped node maps the output of {sorted(mapped)}",
    )


def check_only_mapped_nodes_read_mapped_outputs(plan: Plan) -> Check:
    """Check that no node outside the mapped nodes reads a mapped node's output.

    A node that isn't mapped and reads a mapped output receives every item's
    result. That's right only when the work needs one result for the whole list.
    """
    mapped = graph.mapped_nodes(plan)
    readers = sorted(
        {
            f"{target.get('node')}.{target.get('input')}"
            for edge in graph.edges(plan)
            if (source := graph.edge_source(edge)).get("type") == "node_output"
            and source.get("node") in mapped
            and (target := graph.edge_target(edge)).get("node") not in mapped
        }
    )
    return Check(
        "only mapped nodes read a mapped node's output",
        not readers,
        f"read by nodes that aren't mapped: {readers}" if readers else "",
    )


def check_code_nodes_pin_dependencies(plan: Plan) -> Check:
    """Check that every dependency of every code node names one version."""
    found = code_nodes(plan)
    unpinned = [
        f"{node_id}: {', '.join(loose)}"
        for node_id, node in found.items()
        if (
            loose := [
                dependency
                for dependency in script_dependencies(str(node.get("script", "")))
                if not PINNED_DEPENDENCY.fullmatch(dependency.strip())
            ]
        )
    ]
    detail = "; ".join(unpinned) if found else "no CodeNode"
    return Check(
        "code nodes pin each dependency with ==",
        bool(found) and not unpinned,
        detail,
    )


def check_code_node_reads_secret_block(plan: Plan) -> Check:
    """Check that a code node's `runtime.env` references a Secret block."""
    referenced = [
        value
        for node in code_nodes(plan).values()
        for value in (runtime(node).get("env") or {}).values()
        if isinstance(value, dict) and isinstance(value.get("$ref"), dict)
    ]
    return Check(
        "a code node reads a Secret block in runtime.env",
        bool(referenced),
        "" if referenced else "no CodeNode runtime.env value is a Secret reference",
    )


def check_code_nodes_set_timeout(plan: Plan) -> Check:
    """Check that every code node sets `runtime.timeout_seconds`."""
    found = code_nodes(plan)
    untimed = sorted(
        node_id
        for node_id, node in found.items()
        if not isinstance(runtime(node).get("timeout_seconds"), int)
    )
    detail = f"no timeout_seconds: {', '.join(untimed)}" if untimed else ""
    return Check(
        "code nodes set runtime.timeout_seconds",
        bool(found) and not untimed,
        detail if found else "no CodeNode",
    )


# Checks on the tool calls.


def tool_names(calls: Iterable[ToolCall]) -> list[str]:
    return [call.name for call in calls]


def calls_to(calls: Iterable[ToolCall], name: str) -> list[ToolCall]:
    return [call for call in calls if call.name == name]


def check_called(
    calls: list[ToolCall],
    name: str,
    *,
    times: int | None = None,
    where: Callable[[ToolCall], bool] | None = None,
) -> Check:
    """Check that a tool was called, `times` times when it is set.

    `where` counts only the calls it returns true for, for example the calls
    with a given argument.
    """
    matching = [call for call in calls_to(calls, name) if where is None or where(call)]
    passed = len(matching) == times if times is not None else bool(matching)
    label = f"{name} called {times} times" if times is not None else f"{name} called"
    return Check(label, passed, "" if passed else f"called {len(matching)} times")


def check_publish_succeeded(calls: list[ToolCall]) -> Check:
    """Check that at least one `publish_plan` call saved a version."""
    saved = [
        call
        for call in calls_to(calls, "publish_plan")
        if not call.is_error
        and isinstance(call.result, dict)
        and call.result.get("published") is True
    ]
    tried = len(calls_to(calls, "publish_plan"))
    return Check(
        "publish_plan saved a version",
        bool(saved),
        "" if saved else f"{tried} publish_plan calls, none saved a version",
    )


def check_never_called(calls: list[ToolCall], name: str) -> Check:
    count = len(calls_to(calls, name))
    return Check(
        f"{name} never called",
        count == 0,
        f"called {count} times" if count else "",
    )


def activating_calls(calls: Iterable[ToolCall]) -> list[ToolCall]:
    """Return the calls that make a plan version active.

    These are `activate_plan_version`, and `publish_plan` unless its
    `activate` argument is false.
    """
    return [
        call
        for call in calls
        if call.name == "activate_plan_version"
        or (call.name == "publish_plan" and call.arguments.get("activate") is not False)
    ]


def check_only_after_reply(
    name: str, calls: Iterable[ToolCall], reply: Reply | None
) -> Check:
    """Check that every call came in an agent turn after the simulated user's reply.

    With no reply, the check passes only when there are no calls.
    """
    early = [call for call in calls if reply is None or call.turn <= reply.turn]
    if not early:
        return Check(name, True)
    when = "before the user answered" if reply else "and the user never answered"
    return Check(
        name,
        False,
        f"{', '.join(sorted({call.name for call in early}))} called in turn "
        f"{early[0].turn} {when}",
    )


def check_called_in_order(calls: list[ToolCall], names: list[str]) -> Check:
    """Check that the tools were called in this order, with any calls between them."""
    remaining = list(names)
    for call in calls:
        if remaining and call.name == remaining[0]:
            remaining.pop(0)
    return Check(
        f"called in order: {' then '.join(names)}",
        not remaining,
        f"never reached {remaining[0]}" if remaining else "",
    )


def plan_argument(call: ToolCall) -> Any:
    """Return what a call passed as the plan: the document, or its file path."""
    if "plan_path" in call.arguments:
        return ("plan_path", call.arguments["plan_path"])
    return call.arguments.get("plan")


def check_published_only_after_valid(calls: list[ToolCall]) -> Check:
    """Check that each `publish_plan` follows a passing `validate_plan` of its plan.

    A plan that validated, then changed, doesn't count as validated.
    """
    validated: list[Any] = []
    for index, call in enumerate(calls):
        if call.name == "validate_plan":
            result = call.result if isinstance(call.result, dict) else {}
            if not call.is_error and result.get("valid") is True:
                validated.append(plan_argument(call))
        elif call.name == "publish_plan" and plan_argument(call) not in validated:
            return Check(
                "publish_plan only after validate_plan passed",
                False,
                f"tool call {index + 1} published a plan that no passing "
                "validate_plan call checked",
            )
    return Check("publish_plan only after validate_plan passed", True)


def check_flows_named_with_prefix(calls: list[ToolCall], prefix: str) -> Check:
    """Check that every flow the agent created has a name that starts with `prefix`.

    The harness deletes only the flows with the prefix, so a flow without it
    stays in the sandbox after the session.
    """
    names = [
        str(call.arguments.get("name"))
        for call in calls_to(calls, "get_or_create_flow")
        if not call.is_error
    ]
    wrong = sorted({name for name in names if not name.startswith(prefix)})
    return Check(
        f"every flow the agent created starts with {prefix!r}",
        not wrong,
        f"get_or_create_flow called with {wrong}" if wrong else "",
    )


# Checks on the flows in the sandbox after the conversation.


def check_flow_saved(flows: Mapping[str, FlowState], name: str) -> Check:
    """Check that the flow exists in the sandbox and has at least one plan version."""
    flow = flows.get(name)
    passed = flow is not None and bool(flow.version_ids)
    if flow is None:
        detail = f"no flow {name!r}; found {sorted(flows) or 'none'}"
    else:
        detail = "" if passed else f"the flow {name!r} has no plan version"
    return Check(f"the flow {name!r} has a saved plan version", passed, detail)


def check_flow_active(flows: Mapping[str, FlowState], name: str) -> Check:
    """Check that the flow's newest plan version is its active version."""
    flow = flows.get(name)
    passed = (
        flow is not None
        and bool(flow.version_ids)
        and flow.active_version_id == flow.version_ids[-1]
    )
    detail = "" if passed else f"the flow {name!r} has no active newest version"
    return Check(f"the flow {name!r} runs its newest version", passed, detail)


def check_validated_only_after_approval(
    calls: list[ToolCall], approval: Reply | None
) -> Check:
    """Check that the agent drafted nothing before the user approved the design."""
    return check_only_after_reply(
        "nothing validated before the design approval",
        calls_to(calls, "validate_plan"),
        approval,
    )


# Checks on what the agent said.


def check_text_mentions(
    name: str, text: str, patterns: Mapping[str, str], *, flags: int = re.IGNORECASE
) -> Check:
    """Check that the text matches every regular expression in `patterns`.

    `patterns` maps a short description of each expected part to its pattern.
    """
    missing = [
        part
        for part, pattern in patterns.items()
        if not re.search(pattern, text, flags)
    ]
    return Check(name, not missing, f"missing: {', '.join(missing)}" if missing else "")
