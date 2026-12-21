"""The REST API as reference of the tool results; imports nothing of the server, for the e2e tests."""

from typing import Any


def without_nulls(value: Any) -> Any:
    """Return JSON data as a tool returns it: without the object fields that are null, at every level."""
    if isinstance(value, dict):
        return {k: without_nulls(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [without_nulls(v) for v in value]
    return value
