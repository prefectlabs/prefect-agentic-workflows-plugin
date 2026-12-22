"""The HTTP client for requests to Prefect Cloud."""

import os

import httpx

# The operator sets the variable to a fixed label, such as `workflow-builder`.
# Cloud records the label on audit events.
AUTHORING_CLIENT_VARIABLE = "PREFECT_AUTHORING_CLIENT"
AUTHORING_CLIENT_HEADER = "X-Prefect-Authoring-Client"


def cloud_client(
    token: str, *, timeout: float, base_url: str = ""
) -> httpx.AsyncClient:
    """Return a client that sends `token`, an API key or OAuth token, to Cloud.

    Every request that a tool sends to Cloud uses this client, so that all of
    them have the `X-Prefect-Authoring-Client` header when the operator sets
    one.
    """
    headers = {"Authorization": f"Bearer {token}"}
    if authoring_client := os.environ.get(AUTHORING_CLIENT_VARIABLE):
        headers[AUTHORING_CLIENT_HEADER] = authoring_client
    return httpx.AsyncClient(base_url=base_url, headers=headers, timeout=timeout)
