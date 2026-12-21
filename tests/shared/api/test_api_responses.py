"""Tests for the response shapes shared by the read APIs."""

from dataclasses import fields
from typing import Any

import pytest
from pydantic import BaseModel

from shared.api.api_responses import (
    OUTPUT_PATH_KEY,
    ProjectResponse,
    RawFileResponse,
    SettingsAssignmentResponse,
    SettingsResponse,
    StatusResponse,
    UserResponse,
    to_metrics_dict,
)
from shared.domain.projects import Project, ProjectSettings
from shared.domain.raw_files import RawFile
from shared.domain.settings import Settings
from shared.domain.status import KrakenStatus
from shared.domain.users import User
from tests.shared import factories
from tests.shared.factories import settings


def test_to_metrics_dict() -> None:
    """Test that the dict holds the type, the settings, the time, the values and the output folder as users see it."""
    metrics = factories.metrics(
        type="alphadia",
        settings_name="fallback",
        settings_version=7,
        relative_output_path="P1/out_f.raw/alphadia",
        output_display_base_path="/fs/pool/output",
        values={"proteins": 5000},
    )

    assert to_metrics_dict(metrics) == {
        "type": "alphadia",
        "settings_id": "fallback_v7",
        "created_at": factories.SOME_TIME,
        "proteins": 5000,
        "output_path": "/fs/pool/output/P1/out_f.raw/alphadia",
    }


def test_to_metrics_dict_without_recorded_output_path() -> None:
    """Test that metrics without a recorded output path carry no output folder."""
    metrics = factories.metrics(
        type="msqc", relative_output_path=None, values={"pressure": 100.0}
    )

    assert OUTPUT_PATH_KEY not in to_metrics_dict(metrics)


def test_settings_response_of_legacy_settings() -> None:
    """Legacy settings, with values the domain type does not allow, can be served."""
    # the type hints of the domain do not hold for documents written before the validation
    legacy = settings(number=-1, runner_name=None, metrics_type=None, owner_email=None)

    response = SettingsResponse.of(legacy)

    assert response.number == -1
    assert response.runner_name is None
    assert response.metrics_type is None


@pytest.mark.parametrize(
    ("domain", "not_returned", "response", "joined"),
    [
        (RawFile, {"created_at_"}, RawFileResponse, {"metrics", "backup_path"}),
        (Project, set(), ProjectResponse, {"settings"}),
        (Settings, set(), SettingsResponse, set()),
        (
            ProjectSettings,
            # the settings are returned as their id, name and version
            {"settings", "created_at_"},
            SettingsAssignmentResponse,
            {"settings_id", "name", "version"},
        ),
        (KrakenStatus, set(), StatusResponse, set()),
        (User, {"messenger_id", "status", "created_at_"}, UserResponse, set()),
    ],
)
def test_response_returns_every_domain_field(
    domain: type[Any],
    not_returned: set[str],
    response: type[BaseModel],
    joined: set[str],
) -> None:
    """A field added to a domain type must be added to its response, or be left out here on purpose."""
    domain_fields = {field.name for field in fields(domain)}

    assert domain_fields - not_returned == set(response.model_fields) - joined
