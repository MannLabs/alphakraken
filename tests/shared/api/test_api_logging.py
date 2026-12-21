"""Tests for the logging setup of the API services."""

import logging

import pytest

from shared.api.api_logging import log_from_info_level


@pytest.fixture(autouse=True)
def _keep_root_logger(monkeypatch: pytest.MonkeyPatch) -> None:
    """Undo after each test what the setup does to the root logger."""
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setattr(root, "level", root.level)


def test_info_lines_are_logged_although_the_root_logger_was_set_up_at_warning(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A root logger left at WARNING by an earlier log call is set up anew, so INFO lines appear."""
    logging.basicConfig(level=logging.WARNING, force=True)

    log_from_info_level()
    logging.info("Adding to DB: something")

    assert "INFO root: Adding to DB: something" in capsys.readouterr().err
