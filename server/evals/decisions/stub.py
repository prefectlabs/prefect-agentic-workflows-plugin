"""A stand-in for the `prefect-agentic-workflows` server, with fixed results.

The stub is the real server from `build_server`, with the same tools,
descriptions, argument schemas, instructions, and skill, plus a middleware
that answers each tool call from a table of results instead of calling a
workspace. So the agent sees the same tools as in the full evaluations, and a
tool that changes in `src/` changes here too.

A table maps a tool's name to its result: a JSON value, or a function that
takes the call's arguments and returns one. A call with arguments that don't
match the tool's schema fails as it would on the real server. A call to a
tool with no result fails with `NO_RESULT`, so a transcript shows when the
agent left the case's script.

`python -m evals.decisions.stub <case>` runs the stub for a decision case
over stdio, with `recorded.RESULTS` and the case's own results.
"""

import copy
import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import jsonschema
import mcp.types as mt
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult

from prefect_agentic_workflows_mcp.server import build_server

Responder = Callable[[dict[str, Any]], Any]
Results = Mapping[str, Any]

NO_RESULT = "This test has no result for"


def respond(result: Any, arguments: dict[str, Any]) -> Any:
    """Return a table entry's result for a call with these arguments."""
    if callable(result):
        return result(arguments)
    return copy.deepcopy(result)


class FixedResults(Middleware):
    """Answer every tool call from `results`, and never run the tool."""

    def __init__(self, server: FastMCP[Any], results: Results) -> None:
        self.server = server
        self.results = results

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        name = context.message.name
        arguments = dict(context.message.arguments or {})
        tool = await self.server.get_tool(name)
        if tool is None:
            raise ToolError(f"Unknown tool: {name}")
        try:
            jsonschema.validate(arguments, tool.parameters)
        except jsonschema.ValidationError as exc:
            raise ToolError(f"Invalid arguments for {name}: {exc.message}") from exc
        if name not in self.results:
            raise ToolError(f"{NO_RESULT} {name}.")
        return tool.convert_result(respond(self.results[name], arguments))


def build_stub(results: Results) -> FastMCP[Any]:
    """Return the real server, answering tool calls from `results`."""
    server = build_server()
    server.add_middleware(FixedResults(server, results))
    return server


def main(argv: Sequence[str] | None = None) -> None:
    from evals.decisions.cases import CASES
    from evals.decisions.recorded import RESULTS

    (name,) = argv if argv is not None else sys.argv[1:]
    build_stub({**RESULTS, **CASES[name].tool_results}).run(
        transport="stdio", show_banner=False
    )


if __name__ == "__main__":
    main()
