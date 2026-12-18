"""Check of the API keys of the APIs (REST API, MCP server)."""

import os
import secrets

INVALID_API_KEY_MESSAGE = "Invalid or missing API key"


def is_configured_key(api_key: str | None, env_var: str) -> bool:
    """Return whether the key is the one configured in the environment variable; never if none is configured."""
    # read per call: an API must work for its open reads without a configured key
    expected = os.environ.get(env_var)
    return bool(
        expected
        and api_key is not None
        and secrets.compare_digest(api_key.encode(), expected.encode())
    )
