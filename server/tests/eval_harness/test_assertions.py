"""Tests for the plan checks that scenarios build on."""

from typing import Any

from harness_plans import approval_plan, cyclic_plan

from evals import assertions
from evals.record import FlowState, ToolCall


def test_branches_lists_the_nodes_each_output_leads_to():
    assert assertions.branches(approval_plan(), "approve") == {
        "approved": {"publish"},
        "rejected": set(),
    }


def test_ending_decision_answers_need_no_summary_but_agent_outputs_still_do():
    plan = {
        "nodes": {
            "route": {
                "kind": "DecisionNode",
                "outputs": {
                    "billing": {"criteria": "The customer asks about a charge."},
                    "other": {"criteria": "Any other request."},
                },
            },
            "reply": {"kind": "AgentNode", "outputs": {"drafted": {}}},
        },
        "edges": [
            {
                "from": {"type": "node_output", "node": "route", "output": "billing"},
                "to": {"node": "reply", "input": "team"},
            }
        ],
    }

    check = assertions.check_ending_outputs_carry_summary(plan)

    assert not check.passed
    assert check.detail == "no required summary on ['reply.drafted']"


def test_check_no_cycle():
    assert assertions.check_no_cycle(approval_plan()).passed is True
    failed = assertions.check_no_cycle(cyclic_plan())
    assert failed.passed is False
    assert failed.detail == "nodes in or after a cycle: approve, draft, publish"


def test_check_flows_named_with_prefix():
    named = [ToolCall("get_or_create_flow", {"name": "eval-abc123-1-digest"})]
    unnamed = [*named, ToolCall("get_or_create_flow", {"name": "digest"})]

    assert assertions.check_flows_named_with_prefix(named, "eval-abc123-1-").passed
    failed = assertions.check_flows_named_with_prefix(unnamed, "eval-abc123-1-")
    assert failed.passed is False
    assert failed.detail == "get_or_create_flow called with ['digest']"


def test_check_flows_named_with_prefix_skips_failed_calls():
    calls = [
        ToolCall(
            "get_or_create_flow",
            {"flow_name": "eval-abc123-1-digest"},
            "Missing required argument",
            is_error=True,
        ),
        ToolCall("get_or_create_flow", {"name": "eval-abc123-1-digest"}),
    ]

    assert assertions.check_flows_named_with_prefix(calls, "eval-abc123-1-").passed


def test_check_flow_saved():
    saved = FlowState("flow-1", "eval-abc123-1-digest", version_ids=["version-1"])
    empty = FlowState("flow-1", "eval-abc123-1-digest")

    assert assertions.check_flow_saved({"digest": saved}, "digest").passed
    assert not assertions.check_flow_saved({"digest": empty}, "digest").passed
    missing = assertions.check_flow_saved({}, "digest")
    assert missing.passed is False
    assert missing.detail == "no flow 'digest'; found none"


def code_node_plan(
    dependencies: str = '["httpx==0.28.1"]',
    runtime: dict[str, Any] | None = None,
) -> dict[str, Any]:
    script = (
        "# /// script\n"
        '# requires-python = ">=3.12"\n'
        f"# dependencies = {dependencies}\n"
        "# ///\n"
        "def main() -> dict:\n"
        "    return {}\n"
    )
    node = {"kind": "CodeNode", "label": "Fetch", "script": script, "outputs": {}}
    if runtime is not None:
        node["runtime"] = runtime
    return {"kind": "ExecutionPlan", "nodes": {"fetch": node}, "edges": []}


SECRET_ENV = {"API_TOKEN": {"$ref": {"block_document_id": "block-1"}}}


def test_check_code_nodes_pin_dependencies():
    assert assertions.check_code_nodes_pin_dependencies(code_node_plan()).passed
    unpinned = assertions.check_code_nodes_pin_dependencies(
        code_node_plan('["httpx>=0.28", "tenacity==9.1.2", "rich"]')
    )
    assert unpinned.passed is False
    assert unpinned.detail == "fetch: httpx>=0.28, rich"
    no_block = code_node_plan()
    no_block["nodes"]["fetch"]["script"] = "def main() -> dict:\n    return {}\n"
    assert assertions.check_code_nodes_pin_dependencies(no_block).passed
    none = assertions.check_code_nodes_pin_dependencies({"nodes": {}, "edges": []})
    assert none.passed is False
    assert none.detail == "no CodeNode"


def test_check_code_node_reads_secret_block():
    plan = code_node_plan(runtime={"env": SECRET_ENV})

    assert assertions.check_code_node_reads_secret_block(plan).passed
    literal = assertions.check_code_node_reads_secret_block(
        code_node_plan(runtime={"env": {"API_TOKEN": "token"}})
    )
    assert literal.passed is False
    assert literal.detail == "no CodeNode runtime.env value is a Secret reference"


def test_check_code_nodes_set_timeout():
    timed = code_node_plan(runtime={"timeout_seconds": 300})

    assert assertions.check_code_nodes_set_timeout(timed).passed
    untimed = assertions.check_code_nodes_set_timeout(
        code_node_plan(runtime={"env": SECRET_ENV})
    )
    assert untimed.passed is False
    assert untimed.detail == "no timeout_seconds: fetch"
    null_runtime = code_node_plan()
    null_runtime["nodes"]["fetch"]["runtime"] = None
    assert not assertions.check_code_nodes_set_timeout(null_runtime).passed


def test_check_only_mapped_nodes_read_mapped_outputs_counts_a_mapped_code_node():
    mapped = {"input": "item", "concurrency": 5}
    plan = {
        "nodes": {
            "draft": {
                "kind": "AgentNode",
                "outputs": {"drafted": {}},
                "orchestration": {"map": {**mapped, "key": "$.id"}},
            },
            "check": {
                "kind": "CodeNode",
                "outputs": {"passed": {}},
                "orchestration": {"map": {"input": "draft", "concurrency": 5}},
            },
        },
        "edges": [
            {
                "id": "drafted_to_check",
                "from": {"type": "node_output", "node": "draft", "output": "drafted"},
                "to": {"node": "check", "input": "draft"},
            }
        ],
    }

    assert assertions.check_only_mapped_nodes_read_mapped_outputs(plan).passed
    assert assertions.check_maps_a_mapped_output(plan).passed
