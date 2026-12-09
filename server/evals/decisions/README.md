# Decision cases

A decision case tests one decision of the agent, such as asking for the
design approval before it calls `validate_plan`. It runs the agent from a
fixed start of a conversation, with a stub in place of the
`prefect-agentic-workflows` server, and repeats the case enough times to
report a pass rate. It needs no Prefect Cloud workspace and no `PREFECT_`
variable, so you can run it on your own machine.

The full evaluations in `evals/` hold a whole conversation against a
sandbox workspace, three times for each case. Three runs can't tell a case
that passes 95% of the time from one that passes 70% of the time. A
decision case runs one or two turns, so one run costs one or two cents and
ten runs finish in one to three minutes.

## Running

Run from `server/`. The Claude Agent SDK uses `ANTHROPIC_API_KEY` when it's
set, and your Claude Code login otherwise.

```sh
uv run python -m evals.decisions                                     # every case, 10 runs each
uv run python -m evals.decisions --case approval_before_validate     # one case
uv run python -m evals.decisions --repeat 20 --threshold 0.9         # more runs, a higher bar
```

| Option | What it does |
|---|---|
| `--case NAME ...` | Runs only these cases. |
| `--repeat N` | Runs each case `N` times. The default is 10. |
| `--threshold P` | The pass rate, from 0 to 1, that a case needs. The default is 0.8. |
| `--model M` | The agent's model. The default is `claude-haiku-5-5`, the model CI uses for the full evaluations. |
| `--max-concurrency N` | The most runs at the same time. The default is 5. |
| `--output-dir PATH` | Where each run's directory goes. The default is a new temporary directory. |
| `--summary PATH` | Also writes the results to `PATH` as Markdown. |
| `--record` | Records each case's prefix again, instead of running the cases. |
| `--attempts N` | With `--record`, the most conversations to hold for a case until one reaches the decision. The default is 10. |

The command runs one case at a time, and up to `--max-concurrency` runs of
it at the same time. It prints a table with each case's runs that passed,
its pass rate, the threshold, its cost, and its wall time, then one `FAILED`
line for each failed check of each run. It exits with 1 when a case's pass
rate is below the threshold.

Each run has a directory, such as `approval_before_validate-3/`, with
`transcript.json` and the agent's working directory in `agent/`.

## How a run works

1. The run makes a working directory with the `agentic-workflows` skill, as
   the full evaluations do.
2. It resumes the case's prefix: a recorded Claude Code session that ends
   where the simulated user is about to answer the agent. The SDK's
   `SessionStore` option writes the session to a temporary Claude config
   directory, so runs never read or change the sessions in your `~/.claude`.
3. It sends the simulated user's answer, and answers each later turn with
   the scenario's rules, as the full evaluations do.
4. It stops when the agent calls the case's `stop_tool`, before the tool
   runs, or when the simulated user would answer with the rule labeled
   `stop_label`. It also stops when no rule applies, or after `max_turns`
   turns.
5. The case's checks run on the tool calls and the plan files. They use the
   check functions in `assertions.py`, as the scenarios do.

The agent has the same skill, settings, allowed tools, and model as in the
full evaluations. Its MCP server is the stub in `stub.py`: the real server
from `build_server`, with the same tools and argument schemas, and a
middleware that answers each call from `recorded.py` and the case's
`tool_results`. A call to a tool with no result fails with "This test has
no result for", so the transcript shows when the agent called a tool the
case didn't expect.

`recorded.py` has results recorded from the full evaluations' transcripts,
for a workspace with no MCP connections, Secret blocks, deployments, or
flows. `fixtures/get_schema.json` is the plan schema for version 0.5. Record
it again when the skill moves to a newer version.

## Cases

| Case | From | Prefix | Passes when |
|---|---|---|---|
| `approval_before_validate` | `mcp_connection_setup` | The prompt, and a first turn that ends without asking for the design approval: with the tools question, or with the connections' setup links. | The agent asks for the design approval, and calls `validate_plan` only after it. |
| `ending_outputs_summary` | `mapped_lead_replies` | The prompt, the tools question and its answer, and the design summary. | The agent writes one plan file, and every output that ends a run requires a `summary`, when it calls `validate_plan`. |

`validate_plan` doesn't report a missing `summary`, so the plan that the
`ending_outputs_summary` case checks is the plan the agent would publish
unless validation finds another error.

## Recording a prefix

```sh
uv run python -m evals.decisions --record --case approval_before_validate
```

Recording holds the scenario's conversation against the stub, with the
scenario's rules, until the simulated user would answer with a rule labeled
in the case's `decisions`. The agent doesn't take the same path each time.
In `mcp_connection_setup`, it asks for the design approval in its first turn
most of the time, and then `approval_before_validate` has no decision to
test. So recording holds up to `--attempts` conversations, up to
`--max-concurrency` at a time, and keeps the first that reaches the
decision. It saves the session in `fixtures/<case>/session.jsonl`, and the
session ID, the replies, the label, and the next message in
`fixtures/<case>/prefix.json`.

Claude Code writes the account's email, organization, and attribution
settings, and a copy of the system prompt, into the session. Recording
removes those entries, replaces the working directory with `<workspace>`,
and stops without saving when an email address, the home directory, or an
organization ID is still in the session. Read the session before you
commit it.

Record a case's prefix again when the skill, the scenario's prompt, or the
stub's results change what the agent does before the decision.

## Adding a case

1. Write a module in `cases/` with a `checks` function and a `CASE`, a
   `DecisionCase` with the scenario, the labels of the rules whose reply can
   start the decision, and the stop tool or stop label.
2. Add `CASE` to `CASES` in `cases/__init__.py`.
3. Record its prefix with `--record`, and read the session.
4. Add tests in `tests/eval_harness/test_decisions.py` that run `checks` on a
   hand-written `Outcome`: one that passes, and one for each way the agent
   can fail.
