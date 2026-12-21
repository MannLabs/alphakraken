"""Logging setup of the API services (REST API, MCP server)."""

import logging

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def log_from_info_level() -> None:
    """Set up the root logger to log from INFO on, replacing what was set up before.

    `shared` logs while it is imported, which sets up the root logger at WARNING, and neither
    uvicorn nor the MCP SDK changes a logger that is set up. Without this call, the INFO lines of
    `shared.db`, one per write, are dropped.
    """
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, force=True)
