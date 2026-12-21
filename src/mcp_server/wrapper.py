"""The wrapper every tool of the MCP server is registered with."""

import functools
import logging
from collections.abc import Callable
from typing import ParamSpec, TypeVar

from mcp.server.mcpserver.exceptions import ToolError

from shared.api.api_responses import DATABASE_ERROR_DETAIL, DATABASE_UNAVAILABLE_DETAIL
from shared.domain.errors import (
    AlreadyExistsError,
    DatabaseError,
    DatabaseUnavailableError,
    InvalidInputError,
    NotFoundError,
)

P = ParamSpec("P")
R = TypeVar("R")


def reporting_errors(tool: Callable[P, R]) -> Callable[P, R]:
    """Return the tool with the errors of `shared.db` reported to the client as tool errors.

    The SDK passes on only the message of a `ToolError`. Any other exception is a crash to it:
    it logs the traceback and tells the client the tool name, nothing else.
    """

    @functools.wraps(tool)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return tool(*args, **kwargs)
        except (NotFoundError, AlreadyExistsError, InvalidInputError) as e:
            raise ToolError(str(e)) from e
        # the driver's message names hosts, collections and indexes, so it is logged, not returned
        except DatabaseUnavailableError as e:
            logging.error(f"Database unavailable: {e}")  # noqa: TRY400
            raise ToolError(DATABASE_UNAVAILABLE_DETAIL) from e
        except DatabaseError as e:
            logging.error("Database error", exc_info=e)  # noqa: TRY400
            raise ToolError(DATABASE_ERROR_DETAIL) from e

    return wrapper
