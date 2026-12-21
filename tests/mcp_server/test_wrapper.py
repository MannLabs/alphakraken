"""Tests for the wrapper the tools are registered with."""

import inspect
import logging

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from mcp_server.wrapper import reporting_errors
from shared.api.api_responses import DATABASE_ERROR_DETAIL, DATABASE_UNAVAILABLE_DETAIL
from shared.domain.errors import (
    AlreadyExistsError,
    DatabaseError,
    DatabaseUnavailableError,
    InvalidInputError,
    NotFoundError,
)

DRIVER_MESSAGE = "mongo1:27017: connection refused"


def _failing_with(error: Exception) -> None:
    """A tool that fails."""
    raise error


def test_wrapped_tool_keeps_result_and_signature() -> None:
    """The wrapper passes arguments and result through and looks like the tool to the SDK."""

    def add(a: int, *, b: int = 1) -> int:
        """Add two numbers."""
        return a + b

    wrapped = reporting_errors(add)

    assert wrapped(2, b=3) == 5
    # the SDK builds the tool's name, description and schema from these
    assert getattr(wrapped, "__name__", None) == "add"
    assert wrapped.__doc__ == "Add two numbers."
    assert inspect.signature(wrapped) == inspect.signature(add)


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (NotFoundError("No project P1"), "No project P1"),
        (
            AlreadyExistsError("Project 'P1' already exists."),
            "Project 'P1' already exists.",
        ),
        (
            InvalidInputError(["name: is required.", "Unknown scopes ['x']"]),
            "name: is required.; Unknown scopes ['x']",
        ),
    ],
)
def test_domain_error_becomes_tool_error_with_its_message(
    error: Exception, message: str
) -> None:
    """The errors a client can act on reach it with their message, all violations included."""
    with pytest.raises(ToolError) as e:
        reporting_errors(_failing_with)(error)

    assert str(e.value) == message


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (DatabaseUnavailableError(DRIVER_MESSAGE), DATABASE_UNAVAILABLE_DETAIL),
        (DatabaseError(DRIVER_MESSAGE), DATABASE_ERROR_DETAIL),
    ],
)
def test_database_error_becomes_tool_error_with_fixed_text(
    error: Exception, message: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The message of the driver is logged, the client gets a fixed text."""
    with caplog.at_level(logging.ERROR), pytest.raises(ToolError) as e:
        reporting_errors(_failing_with)(error)

    assert str(e.value) == message
    assert DRIVER_MESSAGE in caplog.text


def test_other_exception_is_not_reported() -> None:
    """Anything else stays what it is: the SDK treats it as a crash and withholds its text."""
    with pytest.raises(RuntimeError):
        reporting_errors(_failing_with)(RuntimeError("secret"))
