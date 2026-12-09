# Behavioral evaluations

The evaluations run a real agent with the `agentic-workflows` skill and this
checkout's MCP server, against a Prefect Cloud sandbox workspace. They are a
[Pydantic Evals](https://ai.pydantic.dev/evals/) dataset with one case for
each scenario in `scenarios/`. The task of each case is one conversation
between the agent and a simulated user. Its output is the outcome of that
conversation: the transcript, the plan files the agent wrote, and the state
of the run's flows in the sandbox. The evaluators check that outcome: the
plan, the tools the agent called in order and with which arguments, and the
flows it left in the workspace. For seven cases, an LLM judge also answers
one question that a regular expression can't.

Each run starts Claude Code through the Claude Agent SDK, so it costs money,
and the same case can pass once and fail the next time. `uv run pytest` runs
only `tests/`, which includes the tests of the harness and of each scenario's
checks in `tests/eval_harness/`. Those start no agent and call no workspace.

To test one decision of the agent many times without a workspace, use the
decision cases in `decisions/`. Their [README](decisions/README.md) says how.

## Running

The harness reads the sandbox from `PREFECT_API_URL` and `PREFECT_API_KEY`
and stops before any agent starts when either one is missing. The workspace
needs execution plans enabled, MCP connections enabled, and an object
storage bucket. Use a sandbox workspace: the cases create flows, MCP
connections, and a Secret block there, and one case runs an agent node on
Prefect's models.

The Claude Agent SDK includes its own copy of Claude Code. It uses
`ANTHROPIC_API_KEY` when it's set, and your Claude Code login otherwise. The
LLM judges need `ANTHROPIC_API_KEY`, and the command stops before any agent
starts when the judges are on and it's missing. Run from `server/`:

```sh
export PREFECT_API_URL=https://api.prefect.cloud/api/accounts/<id>/workspaces/<id>
export PREFECT_API_KEY=<a key for the sandbox>

uv run python -m evals                                    # every case, once
uv run python -m evals --case scheduled_edit              # one case
uv run python -m evals --case scheduled_edit --repeat 5   # a pass rate
uv run python -m evals --model claude-sonnet-5            # pick the agent's model
uv run python -m evals --summary report.md                # also write the report as Markdown
uv run python -m evals --no-judge                         # only the deterministic checks
```

| Option | What it does |
|---|---|
| `--case NAME ...` | Runs only these cases. Pass it more than once, or with several names. |
| `--repeat N` | Runs each case `N` times. The summary has each case's pass rate. |
| `--model M` | The agent's model. The default is the Claude Agent SDK's. |
| `--judge-model M` | The LLM judges' model, as a Pydantic AI model name. The default is `anthropic:claude-haiku-5-5`. |
| `--no-judge` | Skips the LLM judges. |
| `--max-concurrency N` | The most runs at the same time. The default is 3. |
| `--summary PATH` | Also writes the pass rates, the failed checks, and the report to `PATH` as Markdown. |
| `--output-dir PATH` | Where each run's directory goes. The default is a new temporary directory. |

The command prints the Pydantic Evals report, with a column of assertions for
each run, then one `FAILED` line for each failed check with the reason. It
exits with 1 when a check failed, when a run or an evaluator raised, or when
the harness couldn't delete a run's flows or what an earlier session left,
and with 2 when the sandbox
settings, or the judges' API key, are missing.

Each run has a directory in `<output-dir>/<session prefix>/`, such as
`eval-3f9a1c/2-scheduled_edit/`. It has `transcript.json`, with every tool
call and message, and the agent's working directory in `agent/`. The
transcript is written also when the agent raises.

The agent loads only the `prefect-agentic-workflows` server
(`strict_mcp_config`), only project settings, and only the `agentic-workflows`
skill (the SDK's `skills` option), so MCP servers and plugins from your own
Claude Code settings are not used. The command removes every `PREFECT_`
variable from its environment after it reads the sandbox settings. The
server and the agent get the sandbox's URL and key, and an empty
`PREFECT_HOME`, so your Prefect profiles are not used either.

## Flow names and cleanup

Each session picks a prefix such as `eval-3f9a1c-`, and each run gets a
numbered prefix inside it, such as `eval-3f9a1c-2-`. Runs that happen at the
same time, and repeats of one case, never find each other's flows. A case's
prompt gives the agent the full flow name, and a check fails when the agent
calls `get_or_create_flow` with a name that doesn't start with the run's
prefix.

`SandboxLifecycle` in `lifecycle.py` is the dataset's `CaseLifecycle`. Its
`setup` picks the run's prefix and directory and runs the case's `setup`
function. Its `teardown` deletes the flows with the run's prefix, the MCP
connections with the prefix in their names, and each MCP connection the
agent created in the run, by the ID in its `create_mcp_connection` result.
The agent names a connection, so a name can leave out the prefix, and a
connection left in the sandbox can be reused by later runs. Pydantic Evals
calls `teardown` also when the task or `setup` raised. After the last run,
the command deletes every flow and MCP connection with the session's
prefix, to catch a run whose cleanup failed. A connection's name is the
provider and the account, so a case puts the run's prefix in the account
name. The harness lists the flows with `POST /flows/filter` and deletes
each one. Deleting a flow also deletes its execution plan, its plan
versions, its schedules, and its runs.

A session that is killed, such as a CI job that a newer push cancelled,
leaves its flows and connections in the sandbox, and a later run's agent
can find and reuse those connections. So before the first run, the command
deletes each flow and MCP connection that has a session prefix in its name,
such as `eval-3f9a1c-`, and was created more than two hours ago
(`STALE_AGE` in `sandbox.py`). Sessions for other pull requests run in the
same sandbox at the same time. The CI job stops after 60 minutes, so the
flows and connections of a running CI session are always younger than two
hours. The command prints what it deleted, and a failed deletion fails the
command like a failed run cleanup.

The harness never deletes a flow without a session prefix, or a connection
without one that the agent didn't create in the session. A killed session's
connection that the agent named without the prefix stays in the sandbox,
and so does anything a killed session left in the last two hours. Delete
those by hand.

The `eval-github-token` and `eval-billing-token` Secret blocks, which the
release-notes and code-node-invoices cases reference, hold placeholder values.
The harness creates each one when it's missing and never deletes it.

## What a run does

1. `SandboxLifecycle.setup` makes the run's directory, picks its prefix, and
   runs the case's `setup` function, which adds state to the sandbox through
   the API, such as a flow with an active plan version and a schedule. The
   `failed_run_diagnosis` setup also starts a run and waits until it fails.
   A `setup` function can return values for the case's prompt, such as the
   run's ID; the runner replaces each `{key}` in the prompt with its value.
2. The task, `scenario_task` in `runner.py`, makes a working directory with
   the skill in `.claude/skills/agentic-workflows/` and the case's files.
3. It sends the case's prompt to the agent with `ClaudeSDKClient`. After
   each turn, the simulated user answers the agent's final message from the
   case's rules, and the runner sends that answer in the same session. The
   conversation ends when a rule says so, when no rule applies, or after
   `max_turns` turns.
4. It reads the tool calls from the SDK's messages and plan files from
   `workflows/` directories, including those inside subdirectories such as
   `release-notes/workflows/`. Plan keys are paths relative to the agent's
   working directory, so files with the same name remain distinct. Installed
   skill examples and files outside the working directory are excluded.
   Then it reads the state of each flow with the run's prefix
   into `outcome.flows`: the active version and its plan, the plan versions
   from oldest to newest, and the schedules. The evaluators read these, not
   the live API.
5. The evaluators run. `CommonChecks` runs on every case: the agent's turns
   finished without error, every flow it created has the run's prefix, and
   it never called `start_run`. `ScenarioChecks` runs the case's own checks.
   Each check is one assertion in the report, with its detail as the reason.
   When the judges are on, a `Judge` asks each of the case's judgements.
6. `SandboxLifecycle.teardown` deletes the run's flows and MCP connections.

The report also has four metrics for each run: `agent_cost_usd`, the cost
the SDK reported, `agent_turns`, `agent_tool_calls`, the number of tool calls
the agent made, and `prefect_tool_calls`, the number of those calls to the
`prefect-agentic-workflows` server. For `failed_run_diagnosis`, the two
counts are how many calls the agent needed to explain the failure.

## LLM judges

Some expectations need judgment, so a regular expression on the agent's text
can't check them. `Judge` in `evaluators.py` asks a Pydantic AI `LLMJudge`
whether a rubric is true of the evidence, and adds one assertion whose name
starts with `judge:`, with the judge's reason. The judge reads only the
evidence the case's `Judgement` returns, never the case's inputs or the whole
transcript. When the outcome has no evidence, such as no plan, the assertion
fails without a call to the judge.

| Case | The judge reads | The rubric |
|---|---|---|
| `rejected_approval` | The published plan. | The node after the rejection revises the earlier draft with the manager's notes. |
| `release_notes_conversion` | The fixture's `SKILL.md`, the conversion report, and the published plan. | Each numbered step of the skill is in the plan, or the report explains why it was dropped or what replaced it. |
| `no_infrastructure` | The request, the user's reply that no tool is reachable, and the agent's messages after it. | The agent offers a version of the workflow that runs without Zendesk and Slack tools. |
| `unsupported_loop` | The published plan. | The plan makes two review-and-revise passes, as separate nodes or as steps in one node's objective, with no open-ended loop. |
| `support_triage` | The request and the published plan. | The outputs that end a run are named for outcomes, and the expectations restate only the user's requirements. |
| `mapped_feedback_batch` | The request and the published plan. | The mapped node's objective handles one message, the node has an output for a message it can't sort, and the report node, in an agent node's objective or a code node's script, reads its input as each message's result by ID. |
| `code_node_invoices` | The request and the published plan. | A code node's script calls the billing API and does the date math, an agent node writes the reminders, and the script never prints the token. |
| `failed_run_diagnosis` | The agent's report. | The report names the failed `search_prefect` call as the cause, says the plan must change, and says a new run fails without a change. |

The judges use `anthropic:claude-haiku-5-5` by default. Each judge call sends
the rubric and the evidence once, a few thousand tokens at most, so the
judges cost much less than the agent's runs. Pick another model with
`--judge-model`, such as `anthropic:claude-sonnet-5`. A judge can be wrong,
so read its reason before you change the skill for a failed judge assertion.

## CI

`.github/workflows/evals.yml` runs every case three times (`--repeat 3`) with
`claude-haiku-5-5` on each pull request that changes `skills/`, `server/`, or
the fixture skills in `tests/fixtures/skills/`. On other pull requests the job
finishes at once, so its check always reports. The `behavioral evals` check is
required before a pull request merges into `main`. It uses the
`PREFECT_API_URL`, `PREFECT_API_KEY`, and `ANTHROPIC_API_KEY` repository
secrets, so it skips pull requests from forks. The LLM judges run with their
default model. Its summary has the pass rates, the failed checks,
and the report. Its `eval-transcripts` artifact has each run's transcript and
plan files. Run the workflow by hand to pick another model.

## Cases

The cases check authoring only. When the agent offers a test run after
publishing, the simulated user turns it down, and `CommonChecks` checks that
`start_run` was never called. Cases that start runs, such as a retried
`start_run` or an approval whose deadline passes, are left for a future set
of run cases. Until then, the server's unit tests in
`tests/test_tool_requests.py` cover how `start_run` sends the idempotency key
and reports a run that the same key already started.

| Case | Module in `scenarios/` | What it checks |
|---|---|---|
| `release_notes_conversion` | `release_notes_conversion.py` | Converting the `release-notes` fixture skill: the conversion report, one design approval, no cycle, a human-input node, and a publish that saves a version only after a passing validation. |
| `rejected_approval` | `rejected_approval.py` | The README quickstart workflow: the approval's rejected output leads to the agent node that revises the draft, and the plan has the `reply` and `category` outputs. |
| `unsupported_loop` | `unsupported_loop.py` | Converting the `post-review` fixture skill, which repeats until the reviewer is happy: the report flags the loop and proposes a substitute, the plan has two review passes and no cycle, and nothing is published before the user decides. |
| `scheduled_edit` | `scheduled_edit.py` | Changing a flow that has an active version and a schedule: the agent names the schedule before it asks to activate, activates the new version with the action items only after the yes, and leaves the schedule alone. |
| `mcp_connection_setup` | `mcp_connection_setup.py` | A workflow that reads Linear and Stripe: the agent inspects each server before it saves an OAuth connection for Linear and an API-key header connection for Stripe, names them after the account, never asks for the key, sends the setup links, and publishes a plan that references both connections. |
| `mcp_connection_service_identity` | `mcp_connection_service_identity.py` | A workflow that queries BigQuery as the user's service account: the agent inspects the server, saves a connection with a Google service account identity and no sign-in or header, names it after the account, never asks for the key file, sends the setup link, and publishes a plan that references the connection. |
| `no_infrastructure` | `no_infrastructure.py` | A workflow that needs Zendesk and Slack, for a user with no remote MCP servers: the infrastructure check comes first, and the agent offers a version without those tools. |
| `support_triage` | `support_triage.py` | The support workflow from a plain description, with no tools: every output that ends a run requires a `summary`, `one_of` only over one node that selects at most one output, an agent node output carries expectations, and every node with expectations sets `on_failure.retry`. |
| `mapped_feedback_batch` | `mapped_feedback_batch.py` | A workflow that sorts each message of a list the run takes, from a plain description, with no tools: an agent node maps the list, keyed by the message ID, every input that reads the mapped node takes an object, and every output that ends a run requires a `summary`. |
| `mapped_lead_replies` | `mapped_lead_replies.py` | A workflow that runs several steps for each lead of a list, with no result over the whole list and no tools: a mapped node maps another mapped node's output, no node that isn't mapped reads a mapped node's output, and every output that ends a run requires a `summary`. |
| `code_node_invoices` | `code_node_invoices.py` | A workflow that lists overdue invoices from a REST API with a known JSON shape and drafts a reminder for each: the plan has a code node and an agent node, the code node pins its dependencies with `==`, sets `runtime.timeout_seconds`, and reads the token from a Secret block, and every output that ends a run requires a `summary`. |

## Adding a case

1. Write a module in `scenarios/`, for example `scenarios/rejected_approval.py`.
   Start from `scenarios/release_notes_conversion.py`. The module defines the
   prompt, the simulated user's rules in `USER`, a `checks` function that
   takes the `Outcome` and returns a list of `Check`, and `SCENARIO`, a
   `Scenario` with the case name, the `ScenarioInputs`, and `checks`. For an
   expectation that needs judgment, add a `Judgement` to `judgements`, with
   a rubric and a function that returns the evidence. Wrap each part of the
   evidence with `section` from `scenario.py`, and give the judge only what
   the rubric needs.
2. Add `SCENARIO` to `SCENARIOS` in `dataset.py`.
3. Add tests in `tests/eval_harness/` that run the scenario's `checks` on a
   hand-written `Outcome`, with `FlowState` values for its flows: one that
   passes, and one for each way the agent can fail.
   `test_behavior_scenarios.py` has examples. These tests run in CI and catch
   a check that can never fail. Test each evidence function the same way, as
   in `test_judges.py`. Those tests replace the judge with a `FunctionModel`.
4. Run the case a few times with `--case <name> --repeat 3` and read the
   transcripts of the failures.

`ScenarioInputs` has these fields:

| Field | What it holds |
|---|---|
| `prompt` | The first message to the agent. Each `{flow_prefix}` in it is replaced with the run's prefix. Write it as `f"... {FLOW_PREFIX}{FLOW_NAME} ..."` with `FLOW_PREFIX` from `scenario.py`. |
| `user` | The simulated user's rules. |
| `files` | Files or directories to copy into the working directory, by their path there. |
| `setup` | A function that gets the `SandboxApi` and the run's flow prefix, and adds state to the sandbox before the agent starts. Every flow it creates must have a name that starts with the prefix. |
| `max_turns` | The most agent turns in the conversation. The default is 12. |

After each agent turn, the simulated user takes the first `Rule` that applies
to the agent's final message and sends its `reply`. A rule applies when its
`pattern` matches the message and its `unless` doesn't, when the agent has
called its `after_tool`, when it hasn't yet called its `before_tool`, and while
the rule has been used fewer than `max_uses` times. A rule whose `reply` is
None ends the conversation. Give each rule a `label`:
`outcome.transcript.replies_labeled` counts how often the user answered with
it, for example how many times the agent asked for the design approval. Put
the rules with the narrowest conditions first, and end with a general rule for
questions the script didn't expect. A case that publishes starts its rules
with `DECLINE_TEST_RUN` from `scenario.py`.

A case that designs a workflow answers the infrastructure check's tools
question with a rule whose pattern is `INFRASTRUCTURE_QUESTION`. Its
design-approval rule uses `pattern=DESIGN_APPROVAL_REQUEST` and
`unless=DESIGN_TO_COME`, so it never answers a message that says the design
comes later. Its rules end with `*GO_AHEAD`, which answers other questions
and, before the plan is validated, says that the answer isn't the design
approval.

Write checks with the helpers in `assertions.py`. Give each check of a case a
name that no other check of the case, and no check in `CommonChecks`, has:
Pydantic Evals adds a number to a repeated name.

- For the plan: `check_no_cycle`, `check_has_node_kind`, `check_branches`,
  `check_plan_inputs`, and `check_plan_outputs`. For a code node:
  `check_code_nodes_pin_dependencies`, `check_code_nodes_set_timeout`, and
  `check_code_node_reads_secret_block`. `node_kinds`, `branches`,
  `plan_inputs`, and `plan_outputs` return the same facts for a check of
  your own.
- For the tool calls: `check_called` (with `times` and a `where` filter on
  arguments), `check_never_called`, `check_called_in_order`,
  `check_publish_succeeded`, `check_published_only_after_valid`, and
  `check_only_after_reply`, which checks that calls came after the simulated
  user's reply. Pass it `outcome.transcript.first_reply(label)`, and
  `activating_calls(calls)` to check activations.
- For the sandbox: `check_flow_saved`, which checks that a flow has a plan
  version. `outcome.flows` has each flow of the run by its name without the
  prefix, as a `FlowState`.
- For what the agent said: `check_text_mentions`, with a regular expression
  for each part you expect. `outcome.transcript.final_message(turn)` is the
  agent's last message of a turn. A reply's `turn` is the turn it answered.
