# Design guidance

`get_schema` is the source of truth for field names and shapes. This file covers how to use them well and what the platform allows.

## A plan is a graph of outcomes

Each node makes one scoped decision and selects a named output, and edges leave from named outputs, so the selected output decides what runs next. Name outputs for the outcome they mean (`approved`, `summary_ready`), and keep the names: edges, plan outputs, and run history refer to them.

Declare a JSON Schema for each port except decision outputs, whose names determine their values. `validate_plan` checks schema compatibility only for plan outputs, so check yourself that each edge's target input accepts what its source output allows. Small object schemas with `required` fields work best. Leave out `layout`.

## Node kinds

- **DecisionNode.** Answer one question about the inputs by selecting one named output. See [Decision nodes](#decision-nodes).
- **AgentNode.** Write the `objective` as the decision: what to read, which tools to use, and which output to select with which fields. Give it only the MCP servers it needs, and when it needs only a few of a server's tools, only those tools: see [mcp-connections.md](mcp-connections.md). Use `output_selection` `exactly_one` for a branch, and `one_or_more` or `zero_or_more` for a fan-out where several next steps run. To run the same node once for each item of a list, map it: see [Mapped nodes](#mapped-nodes).

  Give every agent node an output for when it can't do its job, such as `blocked` with a `reason`, and say in the objective when to select it. With only success outputs, an agent that hits a missing permission or bad input writes its error text into a success output, and the next node treats it as real data. An output with no outgoing edge is valid; selecting it ends that branch.

  Bound every list or search in the objective: a date range, a small page size (30 or fewer), and the tool's field selector when it has one. One unbounded list call can add over 100,000 tokens to the agent's context.

  Have the agent compute exact facts with a script. Which items fall inside a range, a count, and a length limit are facts, not judgment. Tell the agent to write and run a short script for each one while it works, and to use the script's answer. A rule given only in prose, such as "leave out the commit the range starts from", tends to break again on a later run.

  When a later node checks an agent's result, put the same limits in that agent's objective, and have it measure its result with a script before it selects an output. Aim a little inside the check's limit. Otherwise the agent misses a limit it never saw, and the run ends on the check's failure branch.
- **CodeNode.** Runs a Python script, with no model, for a step that needs no judgment. See [Code nodes](#code-nodes).
- **HumanInputNode.** Put the question in `human_input.form_schema`. With several outputs, the form needs a required `decision` property whose choices are the output names. A `deadline` with `on_expiry` selects an output when nobody answers, and that output isn't a `decision` choice. When the node activates, Prefect Cloud writes a short briefing for the person from the values the upstream nodes delivered and the form, and shows it above the raw values; the upstream nodes' labels and objectives go into it, so name them for what they do. Set `human_input.briefing` to `false` on a node whose inputs must not leave the workflow's own model providers.
- **DeploymentNode.** Runs a deployment by `deployment.id`, with `wait` set to `{"for": "child_flow_run", "until": "terminal"}`. Pass run parameters through an input named `parameters`. `get_deployment` shows the parameters and their defaults. Declare an output per end state to route on, such as `completed` or `failed`.

Use a Deployment node for work that already runs as a Prefect deployment, or that needs the deployment's own infrastructure, such as a private network. A Deployment node passes on only whether the work succeeded. When a later node needs the work's result, write the step as a code node, or expose the work as a tool on a remote MCP server.

## Decision nodes

Use a `DecisionNode` when the next step depends on one judgment about the values already in the graph. Check that `get_schema` lists version `0.6` in `supported_schema_versions` before using that version. If the newest supported schema lacks `DecisionNode`, use an `AgentNode` with `output_selection` set to `exactly_one` and declare its output schemas.

Write one `question` and name an output for each possible answer. Give the node 2 to 255 answers. Give each output only `criteria`, a plain-language description of when to choose it. Set `orchestration.output_selection` to `exactly_one`. Include an answer such as `other` when the inputs can be ambiguous. A refusal or invalid answer fails the node and selects no output, including `other`.

In [ticket-routing.plan.json](examples/ticket-routing.plan.json), the first decision asks which team should handle a ticket. For “You charged me twice,” the `billing` output sends the string `"billing"` along every edge from that output. Prefect skips the edges from the other outputs.

Only billing tickets need a second decision about urgency. Give that node two required inputs. Connect `team` to the first decision's `billing` output and `ticket` directly to the plan input. With `evaluate_when` set to `all_required_inputs_produced`, the ticket alone can't start the urgency check. The plan output requires `team` and leaves `urgency` optional because only billing tickets produce it.

## Code nodes

A code node runs a Python script with no model. Use one for a step that needs no judgment: parsing, a transform, arithmetic, or a call to an API whose requests and responses have a known shape. Use an agent node for work such as drafting a reply, and a decision node for a single choice based on the inputs. [overdue-invoice-reminders.plan.json](examples/overdue-invoice-reminders.plan.json) lists overdue invoices from the Stripe API in a code node, and maps an agent node over them to write each reminder.

Write the script yourself unless the user gives one. It defines `main`, whose keyword arguments are the node's inputs and whose return selects its outputs. `get_schema` and the findings of `validate_plan` give the rules for `main`, its annotations, and the dependency block.

- Pin each dependency to one version with `==` in the script's `# /// script` block, such as `httpx==0.28.1`. Each attempt installs the dependencies again, so a range can install a different version on a later run.
- Pass a credential through `runtime.env` as a Secret block reference, as [Credentials](../SKILL.md#credentials) says, and read it with `os.environ`. Never print it, or a value that holds it, such as a request's headers. Prefect replaces a Secret's exact value with `***` in the logs, but not a value that the script changed, such as an encoded token.
- Set `runtime.timeout_seconds` to a little more than the longest time the script should take. Without it, an attempt that hangs runs for 23 hours 59 minutes before it fails.
- Set `orchestration.on_failure.retry` with `max_attempts` of 3 on a script that calls an API. Each retry runs the script again from the start, so a script that writes to an outside system checks for its own earlier writes first.
- Raise an exception for an error the script can't handle: the node fails with `script_failed`, and its logs show the traceback. Return an output, such as `none_overdue`, for each result the design routes on. An output that ends a run requires a `summary` string, as [Outputs that end a run](#outputs-that-end-a-run) says, so the script sets it to one sentence that says what happened.
- Print a line for each step, such as how many records the script read. The logs show the script's stdout and stderr, and `get_node_logs` reads them when a run fails.

Before you validate, try the script when you can run `uv` here. Save it as a file with an `if __name__ == "__main__":` block that calls `main` with sample inputs, and run `uv run <file>`. Prefect never runs that block. Don't ask the user for a credential to try it: when the script needs one that isn't set here, try the parts that don't, such as the parsing, and tell the user what you couldn't try. Then put the script in `script` as one JSON string.

## Mapped nodes

A mapped node is an agent node or a code node that runs once for each item of a list that the run reads, such as one review for each account that an earlier node lists. Each item runs as its own agent session or script, with its own task run. Set `orchestration.map` on the node. [ticket-batch-triage.plan.json](examples/ticket-batch-triage.plan.json) maps a list from a plan input, [account-renewal-briefs.plan.json](examples/account-renewal-briefs.plan.json) runs three mapped steps for each account that an earlier node lists, and [overdue-invoice-reminders.plan.json](examples/overdue-invoice-reminders.plan.json) maps a list that a code node makes.

Map a node when every item gets the same work and no item needs another item's result. When the items must be compared, ranked, or merged in one judgment, handle the list in one node, or map first and judge the gathered result in a later node. When each branch does different work, use a fixed fan-out of separate nodes.

- `map.input` names the input to map, and that input's schema describes one item. Its one edge delivers an array whose `items` match that schema, or the output of another mapped node. Every other input gives each item the same value. Write the objective for one item, such as "Read the ticket in the `ticket` input".
- `map.key` is a path into each array item, such as `$.id`. Point it at a field that is unique in every item, such as an ID. The later nodes receive the results keyed by it, and each item's task run is named for it, such as `triage_ticket[T-1042]`. Without `key`, items are keyed by their index. A node that maps another mapped node's output sets no `key`, and its items keep the earlier node's keys.
- `map.concurrency` sets how many items run at once, from 1 to 100, and defaults to 10. Lower it when each item calls a rate-limited API. Each running item also counts toward the plan's `max_active_nodes`. A mapped node can't set `orchestration.limits`.
- A list of more than 100 items fails the node with `too_many_mapped_items`, and no item runs. Bound the list where it's made: in the `maxItems` and `description` of a plan input, or in the objective of the node that lists the items. A list with no items completes the node, and each of its outputs is skipped.
- `on_failure.retry`, expectations, and a code node's `runtime.timeout_seconds` apply to each item separately.

Give the mapped node a `blocked` output, and tell the agent to select it when it can't handle its item. In a mapped code node, catch the errors you expect for one item, such as a record that no longer exists, and return `blocked`. When an item fails, crashes, or times out after its retries, Prefect starts no more items, and the node fails with no outputs. The results of the items that completed reach no later node. An item that selects `blocked` completes, so the other items' results go on.

A node or plan output that reads a mapped node's output receives one object, keyed by item. Its values are the output values of the items that selected that output. For an output whose schema is `S`, give the reading input the schema `{"type": "object", "additionalProperties": S}`, and say in its objective that the input maps each item's key to that item's result. A plan output field needs a schema that accepts the object, such as `{"type": "object"}`.

Each item selects its own outputs, so one run of a mapped node can deliver several of them. A node that reads two of its outputs, such as `triaged` and `blocked`, is a join: set `evaluate_when` to `all_reachable_terminal`, and give each input that can stay empty `expects` with `cardinality` `zero_or_one`. A `one_of` plan output field can't list two outputs of a mapped node; give each one its own field.

To run several steps for each item, map each step. A node that maps another mapped node's output runs once for each item that selected that output, and keeps the item's key. An item that selects a different output, such as `blocked`, runs no later step on that path. Several mapped nodes can map the same output, and then each item runs all of them side by side.

To join two results of the same item, map one of them and read the other whole. Every input other than the mapped one gets the whole value, so an input that reads another mapped node's output holds the result of every item in the run. Put the item's key, such as `account_id`, in the schema of each mapped output that a later item reads. Tell that item's agent to take its own entry by that key with a script, and to use only that entry. Otherwise it can mix another item's facts into its result. When no item selects the output that the whole input reads, that input is skipped, and a node that requires it never runs. Give the input `expects` with `cardinality` `zero_or_one`, set `evaluate_when` to `all_reachable_terminal`, and tell the agent what to select when the input is absent.

Add a node that reads every item's result only when the work needs one result for the whole list, such as a report, a ranking, or one message. Otherwise, let each item's path end on its own outputs. Then every `blocked` output of a mapped node and every output of the last step ends the run, so name each one for what happened to the item and give each one a required `summary`, as [Outputs that end a run](#outputs-that-end-a-run) says. When every path ends on one collecting node, every run ends on that node, and the output a run ended on no longer shows how its items went.

The object has the 1 MiB limit of one node output, and every item's value counts toward it. With 100 items, each value gets about 10 KiB. Keep each item's output to the fields later nodes use, such as an ID, a category, and a one-sentence summary. A node whose values add up to more than the limit fails with `output_size_limit_exceeded`.

Every item of a mapped agent node is a separate agent session, so a run's tokens grow with the number of items. Give the mapped node only the tools and the context that one item needs.

A mapped code node runs `main` once for each item, and the mapped input's parameter gets that one item. Each item installs the dependencies again. Set `runtime.timeout_seconds` for one item's work: an item that hangs holds one of the `concurrency` slots until it times out.

```json
"runtime": {"timeout_seconds": 120},
"orchestration": {
  "output_selection": "exactly_one",
  "evaluate_when": "all_required_inputs_produced",
  "map": {"input": "invoice", "key": "$.invoice_id", "concurrency": 5}
}
```

## Checking an agent's result

Before an approval or an outside write, a second agent node can check the first one's result and select `passed` or `failed`. It catches made-up links, wrong ranges, and empty results before a person spends time reviewing them. Have it run scripted checks for the mechanical rules, and use MCP tools for checks against the source system. Write each check to fail on empty input, since "no links, so no bad links" passes an empty result. Its outputs carry only its findings. When no node follows the check, its outputs end the run, so each one, `passed` included, also requires a `summary`.

When every rule of the check is mechanical, such as a word limit or a forbidden word, the check can be a code node instead. Its outputs follow the same rules: `passed` and `failed` carry the findings, and when they end the run, each one requires a `summary` that the script sets. A condition that the user states for a step's result is still an expectation on that step's output, as [Expectations](#expectations) says. A code node check doesn't replace it.

Read bounds limit what the agent loads, not what a check covers. Have it check every item in the result, and read them from a bounded list call when one holds them all, instead of one call per item. A cap on the number of items makes every busy run fail the check.

Route each value from the node that produced it. Every later node that needs the draft, including the approval and the node that publishes it, takes it on an edge from the drafting node. The check's `passed` output joins as a second required input, so those nodes run only after the check passes. Don't ask an agent to pass a value through unchanged when a later node can take it on an edge instead: it can shorten or replace the value, and the later nodes then act on what it wrote.

A plan output is the exception. Its fields take whole node outputs and can't wait on an approval, so a value that depends on a decision needs a node on that path to produce it. Keep that node copy-only, and also expose the original as a plan output so the reviewed version is on record. [customer-feedback-reply.plan.json](examples/customer-feedback-reply.plan.json) does this with `category`.

List the fields a successful run must produce in the plan output's `required`. Without it, a run that stops before the source node reports the output as `available` with an empty value, which reads like success. With it, the output ends as `failed` with `required_field_missing`.

When a plan output field's schema declares properties, set `additionalProperties` to false on each `one_of` source schema that lacks one of them. An open source can hold any value under that name, so `validate_plan` rejects it with `incompatible_output_schema`.

For a join after a fan-out, set `orchestration.evaluate_when` to `all_reachable_terminal` and take the branch results through a `list` or `source_map` input.

## Outputs that end a run

An output with no outgoing edge ends a run, so `blocked` outputs count too. The output a run ended on is what a person reads first when they review runs.

- Name each one for what happened, such as `replied`, `reply_held`, or `pr_opened`. Name what happened (`bug_reported`), not the data it carries (`bug_report`).
- A decision answer is already a string. Leave its output schema and `summary` out. For every other ending output, require a `summary` string in its schema and have the step say what happened in one sentence.

## Text formats

Prefect shows text outputs as Markdown. Write them to match.

- A string field that holds more than two sentences, such as a report, a draft, or a brief, is Markdown, whatever its name. Say "as Markdown" in the field's `description` and in the objective, as the examples do. Use headings, lists, emphasis, links, code, and tables. Prefect shows raw HTML and images as text, and doesn't draw diagrams, so don't ask for them.
- A field that holds one or two sentences or one value, such as the one-sentence `summary` of an output that ends a run, a `reason`, a label, or a category, is plain text with no Markdown syntax.
- Only a node that gives text to a tool that needs another format, such as Slack markup or an HTML email body, writes that format. Name the format in its objective and in the field's `description`. The nodes before it and the plan outputs stay in Markdown.
- Put the format in the `description`, not in `contentMediaType`. `validate_plan` can't check `contentMediaType` on a plan output's source, and rejects the plan with `unsupported_output_schema`.

## Plan outputs

Use a `one_of` source only to put one value in one field whichever output produced it, such as the reply text from `approved_reply` or `revised_reply` in [customer-feedback-reply.plan.json](examples/customer-feedback-reply.plan.json). Every source in it must be an output of the same node, and that node's `output_selection` must be `exactly_one` or `zero_or_one`. Otherwise one run can select two of them, and the whole plan output fails with `multiple_alternatives_produced`. `validate_plan` rejects such a field with `one_of_alternatives_not_exclusive`; give each source its own field instead. Don't use `one_of` to tell outcomes apart: separate fields already say which one the run reached.

When a plan output becomes available, Prefect Cloud writes a short summary of it from the output's name, field names, and field values, and the run view shows it on the Outcome node. Name the plan output and its fields for what they hold, since the summary is written from them. Set `summary` to `false` on a plan output whose value must not leave the workflow's own model providers. This switch isn't the required `summary` string from [Outputs that end a run](#outputs-that-end-a-run): that one is a field the agent writes in a node output, and this one turns off the summary Prefect Cloud writes for a plan output.

## Expectations

An AgentNode output can declare `expectations`: conditions that Prefect checks against the node's inputs, its selected outputs, and its recorded tool calls and results. Prefect holds the output while it checks, and releases it to later nodes only when every expectation is met.

- Add expectations only for a requirement the user states. Put them on the output that leads to the action the requirement guards, such as `reply_ready` before the step that sends the reply.
- Write each `text` as a condition that the session's tool calls can show, such as "The reply links only to docs pages that a tool call in this session fetched." The agent's own statements aren't evidence.
- In the objective, tell the agent to read the state each expectation asks about with a tool call before it selects the output. When the session doesn't show whether an expectation is met, the node fails, and Prefect doesn't run it again.
- Set `orchestration.on_failure.retry` on the node, with `max_attempts` of 3 unless the user asks for another number. When an output misses an expectation, Prefect runs the node again and tells the agent which expectation it missed and why. Without `retry`, the first miss fails the node.
- A node whose output still misses an expectation on its last attempt fails, and the run fails. No output reaches later nodes, so don't design a branch that depends on a failed check.
- Give the node an output with no expectations for when the agent itself finds it can't meet them, such as `reply_held`, and say in the objective when to select it. The run then ends there with the findings instead of failing.
- To check an expectation, Prefect sends the node's inputs, outputs, and tool results to a model that Prefect chooses, not to the node's own model provider. Leave expectations off a node whose data must stay with its provider.
- A key identifies its expectation across plan versions. Keep the key when only the text changes.

```json
"reply_ready": {
  "schema": {"type": "object", "properties": {"reply": {"type": "string"}, "summary": {"type": "string"}}, "required": ["reply", "summary"]},
  "expectations": {
    "cites_fetched_docs": {"text": "The reply links only to docs pages that a tool call in this session fetched."},
    "answers_the_question": {"text": "The reply answers the question in the issue, as the issue text read in this session shows."}
  }
}
```

The node that declares the output also sets the retry:

```json
"orchestration": {
  "output_selection": "exactly_one",
  "evaluate_when": "all_required_inputs_produced",
  "on_failure": {"retry": {"max_attempts": 3}}
}
```

## Platform limits

Last verified: 2026-12-09, against Prefect Cloud's plan validation and documentation. When an error from `validate_plan` or `publish_plan` disagrees with this list, follow the error and tell the user this file may be out of date.

- Plans run only in Prefect Cloud. Versions are immutable.
- Set `model` on every agent node: a model through one of the workspace's provider connections, with an optional `effort`. [Models](../SKILL.md#models) says how to pick one.
- An agent node can run shell commands and read and write files while it works, but nothing it writes carries over to later nodes; pass results on through outputs. `runtime.env` sets environment variables for the agent, and a name that looks like a credential must be a Secret block reference.
- An agent doesn't know the current date. Pass dates as plan inputs, or tell the agent to run `date -u` before any date math. Otherwise it guesses a date and reads the wrong time window.
- Don't write a JSON `null` anywhere in a plan, such as an `on_expiry.value`. Use `{}` or `""`, with an output schema of the matching type.
- Tools come only from remote MCP servers over Streamable HTTP, not stdio and not `/sse` URLs. Reference a server through its MCP connection (`"type": "connection"`), as [mcp-connections.md](mcp-connections.md) shows. An inline server (`"type": "http"`) is for an account without MCP connections.
- An inline server URL has no credentials, query string, fragment, or `;` parameters. A sensitive header or query value, such as `Authorization` or any name containing `token`, `secret`, `password`, or `apikey`, must be `{"$ref": {"block_document_id": "<id>"}}`.
- No cycles: a loop becomes a fixed number of steps or a human checkpoint.
- A code node's script is at most 128 KiB, and its dependencies come from PyPI. One output value is at most 1 MiB, and all of them together at most 4 MiB. `runtime.timeout_seconds` is from 1 to 86,340 (23 hours 59 minutes), and defaults to 86,340. `runtime.env` has at most 100 entries, a value is at most 32,768 characters, all of them at most 256 KiB, and no name starts with `UV_` or `PREFECT_CODE_NODE_`. The script can reach the internet. A code node's outputs take no `expectations`.
- Agent and code nodes can be mapped. A mapped node runs at most 100 items, at most 100 of them at once, and its gathered output has the 1 MiB limit of one node output. See [Mapped nodes](#mapped-nodes).
- Node `orchestration.on_failure.retry` runs a failed agent or code node again, with `max_attempts` of at most 10. An agent node retries an output that misses an expectation and a failure that another attempt can fix, such as a timeout. A code node retries every failure except `invalid_configuration`, `credential_reference_unavailable`, and `code_node_disabled`. Node `orchestration.limits` validates, but the runtime doesn't apply it, and a mapped node can't set it. Use plan-level `max_active_nodes` and `max_active_child_flow_runs`, or a mapped node's `map.concurrency`, to limit concurrency.
- Timer nodes and `evaluate_when` set to `manual` can't be activated. A root node can't use `any_upstream_terminal`.
- Human-input and Deployment nodes use `output_selection` `exactly_one`. Human-input nodes can't retry.
- A Deployment node passes on only the child run's ID and state. The user who publishes and runs the plan needs permission to run the deployment, which seeing it doesn't prove, so name this in the summary.
- A plan that validates can still fail to publish, for example when an MCP server's hostname doesn't resolve or you can't see a referenced Secret block or MCP connection.
- Another user can activate a different version between your check and your activation or run.

## Examples

All use schema version 0.6. If the newest supported version is 0.5, use it for the examples without decisions. Replace all-zero placeholder IDs before publishing.

- [examples/ticket-routing.plan.json](examples/ticket-routing.plan.json) chooses a team and checks urgency only for billing tickets. Start here for a branch that needs both the original input and the answer to a question.
- [examples/customer-feedback-reply.plan.json](examples/customer-feedback-reply.plan.json): an agent drafts a reply, a person approves or rejects it with notes, and a rejection gets one revision. No MCP server, Secret block, or deployment. Start here for approvals and branches.
- [examples/single-agent-with-mcp.plan.json](examples/single-agent-with-mcp.plan.json): one agent node uses an inline remote MCP server whose `Authorization` header references a Secret block holding `Bearer <token>`. Start here for tools, and replace the inline server with a connection reference when the workspace has MCP connections.
- [examples/ticket-batch-triage.plan.json](examples/ticket-batch-triage.plan.json): a mapped node sorts each ticket of a plan input list, keyed by ticket ID, five at a time. A second node reads the gathered results and writes one report. Each item can select `blocked`, so one unreadable ticket doesn't fail the batch. Start here for a list whose items each get the same work, and one result for the whole list.
- [examples/account-renewal-briefs.plan.json](examples/account-renewal-briefs.plan.json): one node lists the accounts that renew in a month. Two mapped nodes read each account's usage and open tickets side by side, each through its own MCP connection, and a third mapped node joins them by account ID into one brief for each account. Each account's path ends on its own output, with no node that reads every account. Start here for several steps for each item.
- [examples/overdue-invoice-reminders.plan.json](examples/overdue-invoice-reminders.plan.json): a code node lists the open Stripe invoices that are past due by the number of days in a plan input, with the API key from a Secret block, and selects `none_overdue` when there are none. A mapped agent node drafts one reminder for each invoice, keyed by invoice ID. Start here for a step that calls an API or computes a value without judgment.
