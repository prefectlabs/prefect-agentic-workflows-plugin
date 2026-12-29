# Prefect agentic workflows

> [!WARNING]
> **This project is alpha.** Tool names, arguments, results, and the skill's
> steps can change in any commit. The install commands below track the `main`
> branch, and there are no tagged releases yet.

Prefect Cloud can run a workflow in which AI agents and people each do a step.
For example, an agent drafts a reply, a person approves it, and an agent
finishes it. This repository has two parts that let an AI agent app, such as
Claude Code, build these workflows for you and publish them to Prefect Cloud.

- **The MCP server**, `prefect-agentic-workflows`, is in
  [`server/`](server/). It gives your agent the tools to publish, run, and
  schedule workflows in your Prefect Cloud workspace.
- **The skill**, `agentic-workflows`, is in
  [`skills/agentic-workflows/`](skills/agentic-workflows/). It tells your agent
  how to design a workflow that Prefect Cloud can run, and which questions to
  ask you.

Prefect calls a workflow of this kind an *execution plan*: a JSON graph of
agent, human-input, and deployment nodes attached to a flow.

The server also serves the skill over MCP. An agent app that supports the
[MCP Skills extension](https://modelcontextprotocol.io/seps/2640-skills-extension)
gets the skill when it connects to the server. The server that Prefect hosts
also has tools that list and read its skills, so any agent app can load the
skill from it. You can also install the skill separately.

## Quickstart: reply to customer feedback

This quickstart builds a workflow that answers one piece of customer feedback:

1. You paste in the feedback when you start a run.
2. An AI agent sorts it into a bug, a feature request, praise, or a complaint,
   and drafts a reply.
3. A manager reads the draft and approves it, or rejects it with notes.
4. If the manager rejects it, an AI agent rewrites the draft once, using the
   notes.
5. The run ends with the final reply and the category.

The workflow doesn't connect to any of your other tools, so it needs no setup
beyond the steps below. You copy the reply and send it yourself.
[Connect it to your tools](#connect-it-to-your-tools) explains how a later
version can post the reply for you.

### What you need

- A Prefect Cloud workspace. Ask your Prefect contact to turn on agentic
  workflows for your account, and to set up storage for the workspace.
- [Claude Code](https://docs.anthropic.com/en/docs/claude-code) or
  [Codex](https://github.com/openai/codex). The commands below are for
  Claude Code. [Install reference](#install-reference) has the Codex commands.
- [Node.js](https://nodejs.org/). The skill command uses it.

### 1. Connect Claude Code to Prefect Cloud

Open a terminal and run these two commands. The first adds the MCP server that
Prefect hosts. The second signs in to it:

```sh
claude mcp add --scope user --transport http prefect-agentic-workflows https://prefect-agentic-workflows-mcp.fastmcp.app/mcp
claude mcp login prefect-agentic-workflows
```

The second command opens a browser. Open **Needs Access**, select your
workspace, and select **Authorize**. If the browser asks for an organization,
select Prefect.

### 2. Install the skill

Run this command in the same terminal:

```sh
npx skills add prefectlabs/prefect-agentic-workflows-plugin --global
```

The command asks which agents to install the skill for. Choose Claude Code.

### 3. Ask your agent for the workflow

Start Claude Code in an empty folder. The agent saves the workflow file there.
Paste this request:

```text
Use the agentic-workflows skill to build a Prefect workflow named
customer-feedback-reply. Start from the customer feedback reply example.
Each run takes one piece of customer feedback as text. An AI agent sorts it
into bug, feature request, praise, or complaint, and drafts a reply. A
manager approves the draft, or rejects it with notes. If the manager rejects
it, an agent revises the draft once, using the notes. The workflow returns
the final reply and the category. It doesn't connect to any other tools.
```

### 4. Answer the agent's questions

The agent asks a few questions before it publishes anything. It may skip some
of these if your prompt already answered them. Answer them like this:

| The agent asks | Answer |
|---|---|
| Which of your business tools the workflow can use, through a "remote MCP server" | "None. The workflow only uses the feedback I paste in." |
| Anything else about the design | "The defaults are fine." |
| Whether its summary of the workflow is right | Check that it has three steps: sort and draft, manager review, and finish the reply. Check that it has one input, `feedback`, and two results, `reply` and `category`. Then answer "Yes, build it." |
| Whether to start a test run | "No. I'll run it in Prefect Cloud." |

The agent then saves the workflow as
`workflows/customer-feedback-reply.plan.json`, checks it, and publishes it to
your workspace. It ends with a link to the workflow in Prefect Cloud.

### 5. Run the workflow

1. Open the link the agent gave you. You can also find the workflow in the
   list of agentic workflows in Prefect Cloud, by the name
   `customer-feedback-reply`.
2. Click **Run**.
3. In **Customer feedback**, paste one piece of feedback, for example: "I
   ordered a blue sweater two weeks ago and it still hasn't arrived. I emailed
   twice and nobody answered."
4. Click **Run**.

The run's page opens and shows the workflow's steps.

### 6. Approve or reject the draft

1. When **Sort the feedback and draft a reply** has finished, click it. Under
   **Outputs**, click `drafted` to read the category and the draft.
2. Click **Provide input** at the top of the page, or on the **Manager review**
   step.
3. In **Decision**, choose `approved`. Or choose `rejected`, and write in
   **Notes** what the reply should change.
4. Click **Submit**.

The run waits until someone answers. A manager can answer from their own
Prefect Cloud login.

### 7. Read the reply

When the run completes, click **Finish the reply**. Under **Outputs**, click
`approved_reply` if the manager approved the draft. The step copied the draft
unchanged. Click `revised_reply` if the manager rejected it. The other output
shows **Not selected**.

You can also ask your agent for the results: "Show me the reply and the
category from the latest customer-feedback-reply run." The agent finds runs by
the workflow's name, including runs you start in the UI. To ask about an older
run, paste its URL from the Prefect UI.

The `category` result holds the draft as well as the category, because a
workflow result takes a whole step output.

## Connect it to your tools

In the quickstart, you send each reply yourself. For the workflow to post the
approved reply to a Slack channel, it needs two more things.

**A remote MCP server.** This is a web address that lets an AI agent use one of
your business tools, such as Slack or your helpdesk. Many services offer one.
Search the service's help pages for "MCP server". Prefect Cloud runs the agent
steps, so it has to reach that address over the internet. A server that runs
only on your own computer, or only inside your company network, doesn't work.

**An MCP connection.** The MCP server needs to know who you are before it acts
for you. The agent saves the server in Prefect Cloud as an MCP connection and
opens its setup page, where you sign in to the service, enter an API key, or
save a service account key. Prefect Cloud keeps the credential and refreshes
a sign-in or a token before it expires.
The agent and the workflow never see the credential. The workflow refers to
the connection by its ID.

When you have the web address, ask your agent:

```text
Change the customer-feedback-reply workflow: after the reply is final, post
it to the #customer-replies Slack channel.
```

The agent checks which MCP connections the workflow can use, sets up the ones
that are missing, and tells you before the design what it couldn't set up.
The change publishes a new version of the workflow. The agent asks before it
replaces the version that runs now.

## Install reference

### Prerequisites

- A Prefect Cloud workspace. Execution plans are not available in a
  self-hosted Prefect server.
- Agentic workflows turned on for your Prefect Cloud account. Ask your Prefect
  contact to turn them on.
- An object storage bucket configured for the workspace. Prefect Cloud stores
  plan versions in it. Ask your Prefect contact to configure one.
- Node.js, which provides `npx`, if you install the skill with the `skills`
  CLI.

Prefect hosts the MCP server at
`https://prefect-agentic-workflows-mcp.fastmcp.app/mcp`. Your agent signs in to
it with your Prefect Cloud account, so you don't need uv, Python, or a Prefect
profile. To run the server on your own machine instead, for development or
with your Prefect profile, see
[Run the server locally](#run-the-server-locally).

### Add the MCP server

#### Claude Code

```sh
claude mcp add --scope user --transport http prefect-agentic-workflows https://prefect-agentic-workflows-mcp.fastmcp.app/mcp
claude mcp login prefect-agentic-workflows
```

`--scope user` makes the server available in every project. Leave it out to
add the server to the current project only. Run `claude mcp list` to check
that the server connects.

#### Codex

```sh
codex mcp add prefect-agentic-workflows --url https://prefect-agentic-workflows-mcp.fastmcp.app/mcp
```

This command can also start sign-in. If it doesn't, run the login command:

```sh
codex mcp login prefect-agentic-workflows
```

Run `codex mcp list` to check that the server is added.

#### Other MCP clients

Your client must support OAuth sign-in for remote MCP servers. Most MCP
clients read a JSON file with an `mcpServers` object. Add an entry with the
server's URL. Some clients also need `"type": "http"` in the entry.

```json
{
  "mcpServers": {
    "prefect-agentic-workflows": {
      "url": "https://prefect-agentic-workflows-mcp.fastmcp.app/mcp"
    }
  }
}
```

### Sign in

The login command opens a browser. Open **Needs Access**, select the
workspace, and select **Authorize**. If the browser asks for an organization,
select Prefect.

To add another workspace, run the login command again and select that
workspace. When you have authorized more than one workspace, the agent asks
which one to use.

### Install the skill

The hosted server gives your agent the skill in two ways. An agent app that
supports the
[MCP Skills extension](https://modelcontextprotocol.io/seps/2640-skills-extension)
loads the skill when it connects. Any other agent can load it with the
hosted server's tools that list and read its skills. Prefect's MCP gateway
adds these tools, so the server in this repository doesn't register them.

If your agent doesn't load the skill from the server, install it with the
`skills` CLI:

```sh
npx skills add prefectlabs/prefect-agentic-workflows-plugin
```

The `skills` CLI asks which agents to install the skill for. Add `--global` to
install it for your user instead of the current project.

An installed copy doesn't change when the skill does. Update it with
`npx skills update`, or copy a skill you installed by hand again. The server's
instructions name the schema version that the current skill is written for, so
your agent can tell you when its copy is out of date.

To install the skill by hand, copy `skills/agentic-workflows/` into your
agent's skills directory. For Claude Code, that is `~/.claude/skills/` for
every project or `.claude/skills/` in one project:

```sh
git clone https://github.com/prefectlabs/prefect-agentic-workflows-plugin
cp -R prefect-agentic-workflows-plugin/skills/agentic-workflows ~/.claude/skills/
```

## Build other workflows

Ask your agent for a workflow that runs in Prefect Cloud. The skill has three
ways to start:

- **Describe the workflow.** For example: "Build a Prefect workflow that
  summarizes yesterday's failed flow runs and posts the summary to Slack." The
  agent fills in what your description covers, picks safe defaults for the
  rest, and asks only about the gaps.
- **Give it nothing.** For example: "Help me build a Prefect agentic
  workflow." The agent interviews you with one short checklist that includes a
  recommended default for each item.
- **Convert an existing skill.** Point the agent at a skill directory that
  works locally. The agent reports which parts need a change to run in Prefect
  Cloud, for example a local script or a stdio MCP server, and proposes a
  substitute for each one.

Before any design questions, and before a conversion report, the agent checks
what the workflow can use: which of your business tools an agent can reach
from Prefect Cloud, which Secret blocks exist, and which deployments exist. If
a step needs a tool it can't reach yet, the agent tells you before you spend
time on the design.

All three ways continue with the same steps:

1. The agent writes a plain-language summary of the plan and waits for you to
   confirm it.
2. It drafts the plan in `workflows/<file-name>.plan.json` in your working
   directory, where the file name is the flow name with unusual characters
   replaced by `-`.
3. It validates the plan against the live schema and fixes errors until the
   plan passes.
4. It publishes the plan to a flow, which it creates if needed.
5. It offers a test run. You answer any human-input form yourself.
6. It reports the workflow and run links, the results, and any platform limits
   that still affect the workflow.

The agent asks for your approval at five points: the design summary, before
each run it starts, before it activates a new version on a flow that already
has an active plan, before it creates, changes, or deletes a schedule, and
before it changes a workflow group in a way you didn't spell out. A run always
uses the flow's active version, and the agent's report names the version a run
used. Credentials stay in Prefect Secret blocks. The agent refers to a block by
its ID and never asks for a secret value.

## Ask about runs

Ask your agent about a workflow's runs, including runs you start in the UI or
on a schedule. Name the workflow, or paste a run's URL from the Prefect UI. For
example:

- "Why did the latest customer-feedback-reply run fail?"
- "This run failed. What went wrong?
  https://app.prefect.cloud/account/.../workspace/.../runs/flow-run/..."
- "The last customer-feedback-reply run completed, but the revised reply
  ignored the manager's notes. Why?"
- "Show me the full result of that failed tool call."
- "How have the customer-feedback-reply runs gone since I published the new
  version?"

When a step fails, its panel on the run page in Prefect Cloud also has
**Debug with agent**, which copies a prompt with the run's details for you to
paste into your agent.

The agent lists the workflow's runs and reads the failed run's steps. For each
AI agent step, it reads the model calls and tool calls in order, and bases its
answer on what they returned, for example a tool's error text or the output
the model chose. It then says what you can change, such as an MCP connection's
credential or the step's instructions, and asks before it publishes a change.

To read what the calls sent and returned, your workspace role needs the "View
agent prompts, outputs, and tool data" permission, which the Admin and
Developer roles have. Without it, the agent sees only which tools were called
and whether they failed. If your workspace doesn't record agent sessions, the
agent explains the failure from the run's step statuses alone.

## Tools

Every tool sets the MCP `readOnlyHint` and `destructiveHint` annotations, so
your agent can ask before a tool writes.

| Tools | What they do |
|---|---|
| `get_schema`, `validate_plan` | Read the current plan schema and validate a plan without publishing it |
| `get_flow` | Find an existing flow by name |
| `list_flows` | List the workspace's agentic workflows, each with the group it is in |
| `get_or_create_flow` | Find a flow by name, or create it |
| `publish_plan`, `get_plan`, `list_plan_versions`, `activate_plan_version` | Publish a plan as a new version, read versions, and activate one, for example to roll back |
| `start_run`, `get_run`, `get_run_output`, `submit_human_input` | Start a run of the active plan, watch its status, read outputs, and answer human-input forms |
| `retry_run` | Retry a failed run from its failed nodes, reusing the outputs of the nodes that completed |
| `list_runs`, `get_run_activity`, `get_activity_record` | List a flow's recent runs with what each produced, and read the model calls and tool calls of a run's agent nodes to explain a failure |
| `get_node_logs` | Read a code node activation's logs, split by attempt, to explain a failure |
| `get_run_checks` | Read how Prefect Cloud checked the expectations on a run's agent node outputs, with each check's verdict and reason |
| `get_flow_cost` | Report how expensive a flow's runs are, in tokens per run, by node, and by model |
| `create_schedule`, `list_schedules`, `get_schedule`, `update_schedule`, `delete_schedule` | Manage a flow's plan schedules |
| `list_flow_groups`, `create_flow_group`, `add_flows_to_group`, `remove_flows_from_group`, `rename_flow_group`, `delete_flow_group` | Organize workflows into the groups that everyone in the workspace sees in Prefect Cloud |
| `list_secret_blocks` | List Secret block names and IDs, never their values |
| `list_deployments` | List deployment names and IDs, for Deployment nodes |
| `get_deployment` | Read one deployment's parameters and their schema |
| `list_provider_connections`, `list_providers` | List the workspace's model provider connections, and each provider's models, each with its tier (`small`, `mid`, or `top`), and a link to add a connection, for an agent node's `model` |
| `connect_model_provider` | Have you add a connection to your own provider account in Prefect Cloud, and return it |
| `discover_mcp_server` | Report how an MCP server signs in: OAuth, a fixed credential such as an API key, or none |
| `list_mcp_catalog` | List the systems Prefect has vetted, each with its MCP server's address and how a connection signs in to it |
| `list_mcp_connections`, `get_mcp_connection` | List or read the workspace's MCP connections, with each one's status, who signed in to it, the catalog entry it came from, and its setup link, never a credential |
| `create_mcp_connection` | Save a system from the catalog, or any MCP server by its address, as a connection, and open its Prefect Cloud setup page, where you sign in, enter its header values, or save a service account key |
| `check_mcp_connection` | Check a connection by listing the server's tools with its saved credentials |
| `get_workspace` | Show the workspace the server uses, by name (such as `my-account/my-workspace`) and Prefect Cloud UI address |

## Run the server locally

A local server runs on your machine over stdio and uses the workspace and API
key in your active Prefect profile. It needs
[uv](https://docs.astral.sh/uv/getting-started/installation/), which provides
`uvx`. If you have not logged in to Prefect Cloud on this machine, log in and
pick the workspace:

```sh
uvx prefect cloud login
```

The commands below name the server `prefect-agentic-workflows-local`, so that
you can add it to an agent that already has the hosted server.

### Run the latest commit on `main`

`uvx` runs the server from this repository. You don't need to clone the
repository or install a package first.

Claude Code:

```sh
claude mcp add --scope user prefect-agentic-workflows-local -- \
  uvx --from "git+https://github.com/prefectlabs/prefect-agentic-workflows-plugin#subdirectory=server" prefect-agentic-workflows-mcp
```

Codex:

```sh
codex mcp add prefect-agentic-workflows-local -- \
  uvx --from "git+https://github.com/prefectlabs/prefect-agentic-workflows-plugin#subdirectory=server" prefect-agentic-workflows-mcp
```

Other MCP clients read a JSON file with an `mcpServers` object. Add this
entry:

```json
{
  "mcpServers": {
    "prefect-agentic-workflows-local": {
      "command": "uvx",
      "args": [
        "--from",
        "git+https://github.com/prefectlabs/prefect-agentic-workflows-plugin#subdirectory=server",
        "prefect-agentic-workflows-mcp"
      ]
    }
  }
}
```

`uvx` caches the version it installed. To get the latest commit on `main`, run
the `uvx` command once with `--refresh` after `uvx`, then restart your agent.
The command starts the server and waits for input, so stop it with Ctrl-C once
it has started.

### Run your own checkout

To try changes to the server or the skill, point the agent at the `server/`
directory of your clone. `uv run` installs the package from your checkout when
the agent starts the server:

```sh
claude mcp add --scope user prefect-agentic-workflows-local -- \
  uv --directory /path/to/prefect-agentic-workflows-plugin/server run prefect-agentic-workflows-mcp
```

For Codex, put the same command after
`codex mcp add prefect-agentic-workflows-local --`. Restart the agent after
you change the code.

The local server serves the skill from your checkout with the MCP Skills
extension. It doesn't have the hosted server's tools that list and read
skills. If your agent doesn't support the extension, link the skill directory
into your agent's skills directory, such as `~/.claude/skills/` for Claude
Code. Remove an installed copy of the skill first:

```sh
ln -s /path/to/prefect-agentic-workflows-plugin/skills/agentic-workflows ~/.claude/skills/agentic-workflows
```

### Use another Prefect profile

To use a Prefect profile other than the active one, add
`"env": {"PREFECT_PROFILE": "<profile name>"}` to the JSON entry, or pass
`--env PREFECT_PROFILE=<profile name>` to `claude mcp add` or `codex mcp add`.

The server starts even when the profile is wrong. The first tool call checks
the profile and the workspace and returns an error that says what to fix, for
example a profile that points at a self-hosted server or an account without
agentic workflows.

## Development

See [`server/README.md`](server/README.md) to run the server's tests and type
checker.

## License

[Apache 2.0](LICENSE)
