---
name: agentic-workflows
description: Build a Prefect Cloud agentic workflow (an execution plan) and publish, run, and schedule it with the prefect-agentic-workflows MCP server. Use when the user wants a workflow that runs in Prefect Cloud, from a description, from an existing skill, or from scratch, or wants to edit, roll back, run, schedule, or group existing execution plans.
---

# Agentic workflows

This skill is written for plan schema version 0.5.

An execution plan is a JSON graph of agent, code, human-input, and deployment nodes attached to a Prefect Cloud flow. You design one with the user, save it as `workflows/<file-name>.plan.json` in their working directory, and publish it with the `prefect-agentic-workflows` MCP tools. Both are alpha.

## Start

When the user names a workspace, such as `Workspace: prefect-staging/eng-and-product (a63a76bd-…)`, call `get_workspace` before any other tool and confirm that its `name`, or the workspace ID in its `api_url`, matches. When `get_workspace` lists several workspaces, pass the matching one's `workspace_id` to it and to every later tool. When nothing matches, stop: tell the user which workspace the server uses, by its `name` or `app_url`, and ask them to switch the server to the one they named. Do nothing else until it matches.

When building a workflow, or editing one to use a new system, run the [infrastructure check](references/infrastructure-check.md) first. The conversion guide runs it once it knows which systems the skill uses. Running, rolling back, scheduling, or grouping published workflows skips it. Then:

- **Converting an existing skill:** follow [references/conversion.md](references/conversion.md).
- **The user describes the workflow:** fill the checklist below from the description and the defaults, and ask only about the gaps. Ask them after the user answers the infrastructure check's tools question, never in the same message.
- **The user gives you nothing:** ask the checklist in one message, with each default beside its item. For a workflow with several branches, approvals, or systems, also ask per step what it decides, what it reads and hands on, and what happens when it fails or nobody answers.

| Checklist item | Default |
|---|---|
| Trigger | Started by hand. Schedule it after a test run works. |
| Inputs | A value that changes between runs is a plan input. A fixed instruction stays in the node objective. |
| Steps | Ask. |
| Tools | The systems the infrastructure check found reachable. |
| Approvals | One before any step that writes to an outside system. |
| Requirements | Only the conditions the user states for a step's result, such as "reply only when the answer cites the docs". Each one becomes an expectation on that step's output. |
| Outputs | One plan output for each thing the user asked the run to return, named after it. Only when they didn't say: one plan output, `result`, from the last node. |

## Pipeline

A design has two stops, where you end your turn and wait for the user's answer: after the infrastructure check's tools question, and after the summary. Draft nothing before the summary is approved, even when the request already names every tool and the design looks settled.

1. **Summary.** Once the user has answered the infrastructure check, describe the nodes, branches, approvals, tools, MCP connections, Secret blocks, inputs, requirements, and outputs in plain language, with the reason for each node boundary. For a code node, say what its script does and which packages it installs. For a mapped node, name the list it runs over, the most items one run can have, and how many run at once. Say that an item that fails ends the node, and then no item's result reaches a later node, so the node has a `blocked` output that an item it can't handle selects instead of failing. A later step for each item is a mapped node too. Add a node that reads every item's result only when the user wants one result for the whole list, such as a report; otherwise each item's path ends on its own outputs, and each of them, `blocked` included, requires a `summary`. When the user has said that a step's data must stay with one model provider and that step has a requirement, say that Prefect checks requirements with a model it chooses, and ask whether to keep the requirement as an expectation. When the user hasn't named a model, ask here which model the agent steps should use, and say Prefect's models are the easiest start. An approval that doesn't answer it means the `prefect` connection with `claude-opus-5-5`, so don't ask again. For a conversion, start this message with the conversion report, in the template from the conversion guide, and put the summary after it. The step is done when the user confirms it: the design approval. Only a yes to the summary itself counts. An answer to another question, such as the tools question, doesn't.
2. **Draft.** Read [references/design-guidance.md](references/design-guidance.md) and start from its closest example. Call `get_schema`, and when `supported_schema_versions` lists a newer version, call it again with that version and write against it. Write each code node's script yourself unless the user gave one, and try it before you validate, as [Code nodes](references/design-guidance.md#code-nodes) says. Name the file after the flow, with every character other than letters, digits, `-`, and `_` replaced by `-`. Ask before overwriting an existing file, unless you're editing the flow it was written for.
3. **Validate.** Call `validate_plan` with `plan_path` set to the plan file's absolute path, and fix the file until `valid` is true. A hosted server can't read your files and says so; then pass the file's contents in `plan` here and when you publish. When an error and the reference files disagree, the error is right. Then read `warnings`, and tell the user about each one.
4. **Publish.** Call `get_or_create_flow`, then `get_plan`. When the flow has an active version, activating the new one is a promotion: call `list_schedules` first, then ask for the promotion approval. Call `publish_plan` with the same `plan_path`. It activates the new version by default, which the design approval covers on a new flow. Set `activate` to false only when the user asks to save without activating. A fix that changes the design goes back to step 1. A fix that only changes the document's shape goes back to step 3.
5. **Test run.** Offer one, and follow [Running](#running).
6. **Report.** Give the workflow's link, the published version ID, any run's results from `get_run_output` and the version it used (`snapshot.execution_plan_version_id`), and every platform limit that still affects the workflow. Build links from `app_url` with the agentic workflow paths that `get_workspace` describes. For a conversion, name every source step that isn't in the plan and why.

## Node-splitting rule

Start a new node only at a branch, a human approval, a change of tools or credentials, a check that gates a later step, a step that needs no judgment (a code node, or a Deployment node for work that already runs as a deployment), or work that repeats for each item of a list (a mapped node). Everything else stays in one agent node.

## Approvals

Ask at these five points only, and act only on an explicit yes:

1. **Design**: the summary. It also covers the first activation on a flow.
2. **External effects**: every `start_run` and `retry_run`. Say which outside systems the run can change. For a retry, call `retry_run` with `dry_run` first, and name the nodes in `nodes_to_run`. A user message that asks for the run or the retry counts, when every input value is known.
3. **Promotion**: activating over an existing active version, including a rollback. Say what changes, and which schedules from `list_schedules` will run the new version.
4. **Recurring runs**: every schedule create, update, or delete. State the schedule in plain words with its time zone and parameters, reading an existing one with `get_schedule` first.
5. **Groups**: every change to a workflow group, because everyone in the workspace sees it. A user message that names the workflows and the group counts. When you choose the grouping, list each group with its workflows, and say which workflows leave another group.

## Running

Read the active plan with `get_plan`, and `get_deployment` for each Deployment node, collect a value for each required plan input, and include them in the external-effects approval. A run always uses the active version, so when the new version was saved without activating or failed to activate, tell the user which version the test would run. Create one idempotency key per run the user approved, and reuse it when a `start_run` call fails without a clear result. Watch with `get_run`, `wait_seconds` of 30, `until='settled'`, and `compact=true`, and repeat the call until the status is `completed`, `failed`, `cancelled`, or `blocked`, or a node waits for human input. A node with the status `verifying` has finished, and Prefect is checking its expectations before later nodes get its outputs. A mapped node has no `activation_id` of its own: its `items` list each item's `key`, `status`, and `activation_id`. Pass an item's `activation_id` to read that item, and read the results gathered from all items with `get_run_output` and `node`. A compact result leaves out the snapshot, so read the plan version for the report with one `get_run` call without `compact`. When it isn't `completed`, read `diagnostics` and each node's `failure`, and tell the user the cause. When the run failed and the fix is outside the plan, offer a retry, as [references/run-debugging.md](references/run-debugging.md#retry-a-failed-run) says. A node that failed with `internal_error` right after failed MCP tool calls usually has a credential that lacks a permission the tool needs; ask the user to check the token's scopes. A node that failed with `mcp_connection_unavailable` or `mcp_authentication_failed` uses an MCP connection the user must set up again; [references/mcp-connections.md](references/mcp-connections.md) says how. A code node that failed has a code such as `script_failed` or `dependency_install_failed`; read its logs with `get_node_logs`, as [references/run-debugging.md](references/run-debugging.md#a-code-node-that-failed) says. A node that failed with `expectation_violated`, `expectation_inconclusive`, or `verification_unavailable` didn't pass Prefect's checks of its expectations; read them with `get_run_checks`, as [references/run-debugging.md](references/run-debugging.md) says. `completed` only means every reachable node finished: a run that ended on an output the design treats as failure, such as `blocked` or `rejected`, is also `completed`, so read which output each node selected, in `selected_outputs` with `compact`, before reporting success.

To explain why a run failed or ended on an unexpected output, including a run the user started in the UI, follow [references/run-debugging.md](references/run-debugging.md).

When the user asks what a workflow costs or whether it is inefficient, read it with `get_flow_cost`. Prefect Cloud doesn't price runs yet, so answer in tokens and say that dollar amounts aren't available. Start with the tokens of a typical run, from `per_run`, then name the node and the model that use the most. A mapped node's `invocations` count its items, so its tokens divided by its invocations are the tokens of one item. When `cache_read_input_tokens` is a large part of a node's or a model's `input_tokens`, the provider bills that input at a fraction of the usual price, so say so before you call the node expensive. When one node uses most of the tokens, read one of its runs with `get_run_activity` to find the calls that added the most, and suggest a change from [references/design-guidance.md](references/design-guidance.md), such as a bounded list or search. Tell the user when `complete` or `final` is false.

The user answers every human-input form: show it in plain words and submit only their answer. When they ask to leave it unanswered, for example to test its expiry, submit nothing, stop watching, and tell them to come back after the form's `deadline_at`.

## Credentials

Give an agent node an MCP server through an MCP connection, which keeps the server's sign-in in Prefect Cloud: follow [references/mcp-connections.md](references/mcp-connections.md). When the user names a Secret block that already holds a server's credential, use an inline server that references it instead. Any other credential, such as one in `runtime.env`, is a Secret block reference by its ID from `list_secret_blocks`. When the block is missing, ask the user to create a **Secret** block in the Prefect Cloud UI under **Blocks**, or with `prefect block create secret`, then list the blocks again. Never ask the user to type a secret value. If they paste one, keep it out of the plan and tell them to rotate it and store the new one on the connection's setup page or in a block.

## Models

Set `model` on every agent node. Call `list_provider_connections` and `list_providers` instead of asking for an ID, and set `model` to a connection that runs the user's model and that model's id from `list_providers`; with no preference, use the `prefect` connection and `claude-opus-5-5`. When several connections run it, ask which one by name. When none does, have the user add their own provider account through `connect_model_provider`. After a new connection, set `model` on every agent node the user's choice covers. Never ask for API keys or other credentials. If the user pastes one, keep it out of the plan, tell them to rotate it, and use `connect_model_provider`.

## Later changes

Find a published workflow by its exact name with `get_flow`, or search with `list_flows`. Neither creates one.


- **Edit:** start from the active plan from `get_plan`. When the local plan file differs from it, ask the user which to build on. Then run the pipeline from step 1 with a summary of what changes.
- **Roll back:** pick a version with `list_plan_versions`, compare it with the active plan using `get_plan` with and without its `version_id`, get the promotion approval, and call `activate_plan_version`.
- **Schedule:** when creating a schedule or replacing its parameters, collect a value for each required input of the active plan. Get the recurring-runs approval, then use the schedule tools. When `create_schedule` fails without a clear result, check `list_schedules` before trying again, so the schedule isn't created twice. A schedule runs whatever version is active when it fires.
- **Group:** read the current groups with `list_flows` and `list_flow_groups`, and get the groups approval. Create a group with `create_flow_group`, or move workflows into an existing one with `add_flows_to_group`. A workflow is in at most one group. When a change leaves a group empty, offer to delete it: Prefect Cloud hides an empty group, but it keeps its name.
