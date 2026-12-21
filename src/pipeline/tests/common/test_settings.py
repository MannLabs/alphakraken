"""Tests for the settings module."""

from unittest.mock import patch

import pytest

from pipeline.lib.common.settings import get_instrument_settings


def test_get_instrument_settings_returns_setting_for_existing_instrument_and_key() -> (
    None
):
    """Test that a setting is returned for an existing instrument and key."""
    with (
        patch(
            "pipeline.lib.common.settings._INSTRUMENTS",
            {"instrument1": {"key1": "value1"}},
        ),
        patch("pipeline.lib.common.settings.INSTRUMENT_SETTINGS_DEFAULTS", {}),
    ):
        assert get_instrument_settings("instrument1", "key1") == "value1"


def test_get_instrument_settings_raises_key_error_for_non_existing_key() -> None:
    """Test that a KeyError is raised if the key does not exist in the instrument settings."""
    with (
        patch(
            "pipeline.lib.common.settings._INSTRUMENTS",
            {"instrument1": {"key1": "value1"}},
        ),
        patch("pipeline.lib.common.settings.INSTRUMENT_SETTINGS_DEFAULTS", {}),
        pytest.raises(KeyError),
    ):
        get_instrument_settings("instrument1", "key2")


def test_get_instrument_settings_raises_key_error_for_non_existing_instrument() -> None:
    """Test that a KeyError is raised if the instrument does not exist in the instrument settings."""
    with (
        patch(
            "pipeline.lib.common.settings._INSTRUMENTS",
            {"instrument1": {"key1": "value1"}},
        ),
        patch("pipeline.lib.common.settings.INSTRUMENT_SETTINGS_DEFAULTS", {}),
        pytest.raises(KeyError),
    ):
        get_instrument_settings("instrument2", "key1")


def test_get_instrument_settings_returns_default_setting_if_key_not_in_instrument_settings() -> (
    None
):
    """Test that a default setting is returned if the key is not in the instrument settings."""
    with (
        patch("pipeline.lib.common.settings._INSTRUMENTS", {"instrument1": {}}),
        patch(
            "pipeline.lib.common.settings.INSTRUMENT_SETTINGS_DEFAULTS",
            {"key1": "default_value"},
        ),
    ):
        assert get_instrument_settings("instrument1", "key1") == "default_value"
