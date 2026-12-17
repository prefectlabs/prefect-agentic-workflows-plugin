"""Checks that the agentic-workflows skill matches the server it drives.

The skill is Markdown in the server package's `skills/` directory. These tests
read it as text and fail when it names a tool the server doesn't register or
links to a file that doesn't exist. They also check the example plans offline. The
integration suite validates the example plans against Cloud.
"""

import json
import re
from pathlib import Path
from typing import Any

from fastmcp import Client

from evals import assertions, graph
from prefect_agentic_workflows_mcp.server import SKILL_SCHEMA_VERSION

SKILL_DIR = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "prefect_agentic_workflows_mcp"
    / "skills"
    / "agentic-workflows"
)

# A backticked name that starts with one of these verbs is read as a tool name.
TOOL_NAME = re.compile(
    r"`((?:get|list|create|connect|update|delete|validate|publish|start|submit"
    r"|activate|discover|check|retry)"
    r"_[a-z_]+)`"
)
MARKDOWN_LINK = re.compile(r"\]\(([^)#]+)\)")


def skill_files() -> list[Path]:
    files = sorted(SKILL_DIR.rglob("*.md"))
    assert files, f"no skill files under {SKILL_DIR}"
    return files


async def test_skill_names_only_registered_tools(mcp_client: Client[Any]):
    registered = {tool.name for tool in await mcp_client.list_tools()}

    unknown = {
        f"{path.relative_to(SKILL_DIR)}: {name}"
        for path in skill_files()
        for name in TOOL_NAME.findall(path.read_text())
        if name not in registered
    }

    assert not unknown


def test_skill_links_point_at_existing_files():
    missing = [
        f"{path.relative_to(SKILL_DIR)}: {target}"
        for path in skill_files()
        for target in MARKDOWN_LINK.findall(path.read_text())
        if "://" not in target and not (path.parent / target).exists()
    ]

    assert not missing


def test_platform_limits_say_when_they_were_last_verified():
    text = (SKILL_DIR / "references" / "design-guidance.md").read_text()

    assert re.search(r"^Last verified: \d{4}-\d{2}-\d{2}", text, re.MULTILINE)


def example_plans() -> list[Path]:
    examples = sorted((SKILL_DIR / "references" / "examples").glob("*.plan.json"))
    assert examples, "the skill has no example plans"
    return examples


def test_example_plans_are_linked_from_the_examples_reference():
    text = (SKILL_DIR / "references" / "design-guidance.md").read_text()
    linked = set(MARKDOWN_LINK.findall(text))

    unlinked = [
        path.name for path in example_plans() if f"examples/{path.name}" not in linked
    ]

    assert not unlinked


def test_example_plans_are_plan_documents_without_a_layout():
    for path in example_plans():
        plan = json.loads(path.read_text())

        assert plan["kind"] == "ExecutionPlan", path.name
        assert "layout" not in plan, path.name


def test_example_plans_have_no_cycle():
    for path in example_plans():
        plan = json.loads(path.read_text())

        assert graph.find_cycle(plan) == [], path.name


def test_example_plans_follow_the_plan_output_rules():
    for path in example_plans():
        plan = json.loads(path.read_text())

        for check in (
            assertions.check_ending_outputs_carry_summary(plan),
            assertions.check_one_of_reads_one_node(plan),
        ):
            assert check.passed, f"{path.name}: {check.name}: {check.detail}"


def test_ticket_routing_example_checks_urgency_only_for_billing():
    path = SKILL_DIR / "references" / "examples" / "ticket-routing.plan.json"
    plan = json.loads(path.read_text())
    nodes = graph.nodes(plan)

    assert {node["kind"] for node in nodes.values()} == {"DecisionNode"}
    assert assertions.branches(plan, "route") == {
        "billing": {"check_urgency"},
        "access": set(),
        "other": set(),
    }
    assert {
        edge["to"]["input"]: edge["from"]
        for edge in graph.edges(plan)
        if edge["to"]["node"] == "check_urgency"
    } == {
        "ticket": {"type": "plan_input", "input": "ticket"},
        "team": {"type": "node_output", "node": "route", "output": "billing"},
    }
    urgency = nodes["check_urgency"]
    assert urgency["inputs"]["team"]["expects"]["cardinality"] == "exactly_one"
    assert urgency["orchestration"]["evaluate_when"] == "all_required_inputs_produced"
    assert all(
        set(answer) == {"criteria"}
        for node in nodes.values()
        for answer in node["outputs"].values()
    )


def test_batch_triage_example_maps_each_ticket_and_reads_the_gathered_results():
    plan = json.loads(
        (
            SKILL_DIR / "references" / "examples" / "ticket-batch-triage.plan.json"
        ).read_text()
    )
    nodes = graph.nodes(plan)
    triage = nodes["triage_ticket"]

    assert triage["orchestration"]["map"] == {
        "input": "ticket",
        "key": "$.id",
        "concurrency": 5,
    }
    # The mapped input's schema is one item of the plan input's array.
    item_schema = plan["inputs"]["tickets"]["schema"]["items"]
    assert triage["inputs"]["ticket"]["schema"]["required"] == item_schema["required"]
    assert plan["inputs"]["tickets"]["schema"]["maxItems"] <= 100
    # An item that can't be sorted completes on `blocked` instead of failing
    # the whole batch.
    assert set(triage["outputs"]) == {"triaged", "blocked"}
    # Each node that reads a mapped output receives an object keyed by item.
    # Either output is skipped when no item selects it, so the report reads
    # both as optional and still runs when every ticket is blocked.
    for name in ("triaged", "blocked"):
        reading = nodes["write_report"]["inputs"][name]
        assert reading["schema"]["type"] == "object"
        assert "additionalProperties" in reading["schema"]
        assert reading["expects"]["cardinality"] == "zero_or_one"
    assert nodes["write_report"]["orchestration"]["evaluate_when"] == (
        "all_reachable_terminal"
    )


def test_feedback_reply_example_needs_no_tools_and_revises_a_rejected_draft():
    plan = json.loads(
        (
            SKILL_DIR / "references" / "examples" / "customer-feedback-reply.plan.json"
        ).read_text()
    )
    nodes = graph.nodes(plan)

    # The README quickstart runs this plan with no MCP server, Secret block,
    # or deployment.
    assert {node["kind"] for node in nodes.values()} == {"AgentNode", "HumanInputNode"}
    assert not any("mcp" in node for node in nodes.values())
    assert "$ref" not in json.dumps(plan)

    assert graph.find_cycle(plan) == []
    assert ("review_reply", "rejected", "finish_reply") in graph.node_edges(plan)
    reply_sources = plan["outputs"]["reply"]["fields"]["reply"]["source"]["one_of"]
    assert {"node": "finish_reply", "output": "revised_reply"} in [
        {"node": source["node"], "output": source["output"]} for source in reply_sources
    ]
    assert set(plan["inputs"]) == {"feedback"}
    assert set(plan["outputs"]) == {"reply", "category"}


def test_skill_and_examples_name_the_schema_version_the_server_reports():
    # The server's instructions name this version, so an agent can tell that a
    # copy of the skill that names an older one is out of date.
    skill = (SKILL_DIR / "SKILL.md").read_text()
    guidance = (SKILL_DIR / "references" / "design-guidance.md").read_text()

    assert f"written for plan schema version {SKILL_SCHEMA_VERSION}." in skill
    assert f"All use schema version {SKILL_SCHEMA_VERSION}." in guidance
    for path in example_plans():
        plan = json.loads(path.read_text())
        assert plan["schema_version"] == SKILL_SCHEMA_VERSION, path.name


def test_renewal_example_runs_each_step_for_each_account_and_joins_by_key():
    plan = json.loads(
        (
            SKILL_DIR / "references" / "examples" / "account-renewal-briefs.plan.json"
        ).read_text()
    )
    nodes = graph.nodes(plan)
    mapped = graph.mapped_nodes(plan)

    # Two steps map the list that the first node makes, keyed by account ID.
    assert ("list_renewals", "renewals", "read_usage") in graph.node_edges(plan)
    assert ("list_renewals", "renewals", "read_tickets") in graph.node_edges(plan)
    assert (
        mapped["read_usage"]["key"] == mapped["read_tickets"]["key"] == ("$.account_id")
    )
    # The brief maps one step's output and keeps its keys. The other step's
    # output reaches each item whole, keyed by account.
    assert ("read_usage", "usage_read", "write_brief") in graph.node_edges(plan)
    assert mapped["write_brief"] == {"input": "usage", "concurrency": 5}
    tickets = nodes["write_brief"]["inputs"]["tickets"]
    assert tickets["schema"]["type"] == "object"
    assert "additionalProperties" in tickets["schema"]
    # When every ticket read selects `blocked`, the tickets output is skipped.
    # The brief still runs for each account and selects `blocked`.
    assert tickets["expects"]["cardinality"] == "zero_or_one"
    assert nodes["write_brief"]["orchestration"]["evaluate_when"] == (
        "all_reachable_terminal"
    )
    # Each mapped output that the brief reads carries the key it joins on.
    for node_id, output in (
        ("read_usage", "usage_read"),
        ("read_tickets", "tickets_read"),
    ):
        schema = nodes[node_id]["outputs"][output]["schema"]
        assert "account_id" in schema["required"], node_id
    # No node reads every account's result, so each account's path ends on its
    # own outputs.
    check = assertions.check_only_mapped_nodes_read_mapped_outputs(plan)
    assert check.passed, check.detail
    assert assertions.check_maps_a_mapped_output(plan).passed


def test_invoice_example_lists_invoices_in_a_code_node_and_maps_an_agent_over_them():
    plan = json.loads(
        (
            SKILL_DIR
            / "references"
            / "examples"
            / "overdue-invoice-reminders.plan.json"
        ).read_text()
    )
    nodes = graph.nodes(plan)
    code_node = nodes["list_overdue_invoices"]
    script = code_node["script"]

    assert code_node["kind"] == "CodeNode"
    assert assertions.script_dependencies(script) == ["httpx==0.28.1"]
    assert assertions.check_code_nodes_pin_dependencies(plan).passed
    assert assertions.check_code_nodes_set_timeout(plan).passed
    assert code_node["runtime"]["env"]["STRIPE_API_KEY"] == {
        "$ref": {"block_document_id": "00000000-0000-0000-0000-000000000000"}
    }
    assert code_node["orchestration"]["on_failure"]["retry"]["max_attempts"] == 3
    # The script never prints the key, and it can be tried on its own.
    printed = [line for line in script.splitlines() if "print(" in line]
    assert printed and not any("environ" in line or "KEY" in line for line in printed)
    assert 'if __name__ == "__main__":' in script
    # The judgment step is an agent node, run once for each overdue invoice.
    assert ("list_overdue_invoices", "overdue", "draft_reminder") in graph.node_edges(
        plan
    )
    assert graph.mapped_nodes(plan)["draft_reminder"] == {
        "input": "invoice",
        "key": "$.invoice_id",
        "concurrency": 5,
    }
