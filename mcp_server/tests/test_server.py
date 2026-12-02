"""Tests for the MCP server."""

import logging
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from starlette.testclient import TestClient

from mcp_server.read_tools import (
    _matches_gradient_length,
    get_available_instruments,
)
from mcp_server.server import (
    HEALTH_PATH,
    PORT_ENV_VAR,
    TRANSPORT_ENV_VAR,
    main,
    mcp,
)

CREATED_AT = datetime(2025, 1, 2, 3, 4, 5, 678, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _keep_root_logger(monkeypatch: pytest.MonkeyPatch) -> None:
    """Undo after each test what `main` sets up on the root logger."""
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setattr(root, "level", root.level)


def test_health() -> None:
    """Test that the HTTP app answers the health check next to the MCP endpoint."""
    app = mcp.streamable_http_app()

    response = TestClient(app).get(HEALTH_PATH)

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert {getattr(route, "path", None) for route in app.routes} == {
        HEALTH_PATH,
        "/mcp",
    }


@patch.object(mcp, "run")
def test_main_runs_stdio_by_default(
    mock_run: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that without a configured transport the server talks over stdio."""
    monkeypatch.delenv(TRANSPORT_ENV_VAR, raising=False)

    main()

    mock_run.assert_called_once_with()


@patch.object(mcp, "run")
def test_main_runs_stateless_http_on_all_interfaces(
    mock_run: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that the HTTP transport is stateless and listens on the configured port."""
    monkeypatch.setenv(TRANSPORT_ENV_VAR, "streamable-http")
    monkeypatch.setenv(PORT_ENV_VAR, "8089")

    main()

    mock_run.assert_called_once_with(
        transport="streamable-http",
        host="0.0.0.0",  # noqa: S104
        port=8089,
        stateless_http=True,
    )


@patch.object(mcp, "run")
def test_main_does_not_start_a_disabled_server(
    mock_run: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that the transport `disabled` starts nothing."""
    monkeypatch.setenv(TRANSPORT_ENV_VAR, "disabled")

    main()

    mock_run.assert_not_called()


def test_main_logs_at_info_level(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that the audit lines of the writes, logged at INFO, are not dropped."""
    monkeypatch.setenv(TRANSPORT_ENV_VAR, "disabled")
    logging.getLogger().setLevel(logging.WARNING)

    main()

    assert logging.getLogger().getEffectiveLevel() == logging.INFO


@patch.object(mcp, "run")
def test_main_rejects_unknown_transport(
    mock_run: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that an unsupported transport is an error, not a silent default."""
    monkeypatch.setenv(TRANSPORT_ENV_VAR, "carrier-pigeon")

    with pytest.raises(ValueError, match="supported MCP transport"):
        main()

    mock_run.assert_not_called()


@pytest.mark.parametrize(
    ("gradient_length", "expected"),
    [
        (21.0, True),
        # 5% tolerance around the gradient length
        (20.0, True),
        (22.1, True),
        (19.9, False),
        (22.2, False),
        ("21.0", True),
        (None, False),
    ],
)
def test_matches_gradient_length(gradient_length: Any, *, expected: bool) -> None:
    """Test that the target has to be within the tolerance of the gradient length."""
    assert _matches_gradient_length(gradient_length, 21.0) is expected


@patch("shared.db.status.instrument_ids", return_value=["inst1", "inst2"])
def test_get_available_instruments(mock_instrument_ids: MagicMock) -> None:  # noqa: ARG001
    """Test that each instrument is returned as a dict."""
    assert get_available_instruments() == [
        {"instrument_id": "inst1"},
        {"instrument_id": "inst2"},
    ]
