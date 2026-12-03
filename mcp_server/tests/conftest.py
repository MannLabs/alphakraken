"""Shared code for all tests."""

# ruff: noqa: E402, I001  # the environment must be set before the server module is imported
import os

os.environ["ENV_NAME"] = "_test_"

from collections.abc import Iterator
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from mcp.server.mcpserver import MCPServer

from mcp_server.middleware import API_KEY_ENV_VAR
from mcp_server.write_tools import DESTRUCTIVE_TOOLS_ENV_VAR, ENABLED

# `mcp_server.server` builds its server at import with what the shell has set
os.environ.pop(API_KEY_ENV_VAR, None)
os.environ.pop(DESTRUCTIVE_TOOLS_ENV_VAR, None)

from mcp_server.server import build_server
from shared.keys import MetricsTypes
from shared.tests.factories import metrics, raw_file

CREATED_AT = datetime(2025, 1, 2, 3, 4, 5, 678, tzinfo=UTC)


@pytest.fixture
def mock_db() -> Iterator[dict[str, MagicMock]]:
    """The two queries the raw file tools use: `f1` with two metrics types, `f2` without metrics."""
    with (
        patch("shared.db.raw_files.find") as find,
        patch("shared.db.metrics.latest_by_raw_file") as latest,
    ):
        find.return_value = [
            raw_file(id="f1", status_details=None, size=1024, created_at=CREATED_AT),
            raw_file(id="f2", status_details="oops", created_at=CREATED_AT),
        ]
        latest.return_value = {
            "f1": {
                MetricsTypes.ALPHADIA: metrics(
                    relative_output_path="P1/out_f1/fallback_v1",
                    output_display_base_path="/output",
                    values={
                        "proteins": 5000,
                        "gradient_length": 21.123456,
                        "precursors": 40000,
                    },
                ),
                MetricsTypes.MSQC: metrics(
                    type=MetricsTypes.MSQC,
                    relative_output_path=None,
                    values={"gradient_length": 44.0, "pressure": 100.0},
                ),
            }
        }
        yield {"find": find, "latest": latest}


API_KEY = "some-key"
BEARER = {"Authorization": f"Bearer {API_KEY}"}


@pytest.fixture
def write_server(monkeypatch: pytest.MonkeyPatch) -> MCPServer:
    """A server with a configured key and the destructive tools enabled, i.e. with every tool."""
    monkeypatch.setenv(API_KEY_ENV_VAR, API_KEY)
    monkeypatch.setenv(DESTRUCTIVE_TOOLS_ENV_VAR, ENABLED)
    return build_server()
