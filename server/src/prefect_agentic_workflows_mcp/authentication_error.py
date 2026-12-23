"""The structured error for credentials that Prefect Cloud refuses.

A failed tool call normally returns only text. When a tool raises
`AuthenticationError`, the result also has `AUTHENTICATION_ERROR_META_KEY` in
its `_meta`, so a client can detect the error without parsing the text.
"""

from typing import Literal

from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from mcp.types import CallToolRequestParams

AUTHENTICATION_ERROR_META_KEY = "io.prefect/authentication-error"

AuthenticationErrorReason = Literal["unauthorized", "access_rule_refusal"]


class AuthenticationError(ToolError):
    """Prefect Cloud refused the credentials, whatever the tool asked for."""

    def __init__(self, message: str, reason: AuthenticationErrorReason) -> None:
        super().__init__(message)
        self.reason: AuthenticationErrorReason = reason


class AuthenticationErrorMiddleware(Middleware):
    """Return an `AuthenticationError` as an error result with its `_meta`."""

    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        try:
            return await call_next(context)
        except AuthenticationError as exc:
            # The error isn't in `structuredContent`, because the TypeScript
            # MCP SDK checks that against the tool's output schema even when
            # the call failed. It would then replace the message with its own.
            return ToolResult(
                content=str(exc),
                meta={AUTHENTICATION_ERROR_META_KEY: {"reason": exc.reason}},
                is_error=True,
            )
