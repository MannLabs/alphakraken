"""Fixtures of the integration tests: the app in-process against a real MongoDB, cf. README.md."""

import uuid
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from rest_api.auth import API_KEY_ENV_VAR, API_KEY_HEADER
from rest_api.main import app
from shared.tests.integration_database import seeded_database

API_KEY = "integration-key"


@pytest.fixture(scope="package", autouse=True)
def database() -> Iterator[None]:
    """A freshly seeded database that `shared.db` is connected to."""
    with seeded_database():
        yield


@pytest.fixture(scope="package")
def client() -> TestClient:
    """A client for the REST API."""
    return TestClient(app)


@pytest.fixture(autouse=True)
def api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Configure the API key."""
    monkeypatch.setenv(API_KEY_ENV_VAR, API_KEY)


@pytest.fixture(scope="package")
def key_headers() -> dict[str, str]:
    """The header with the API key that the writes need."""
    return {API_KEY_HEADER: API_KEY}


@pytest.fixture
def unique_id() -> str:
    """An id no other test uses, valid as a project id (upper-case letters and digits)."""
    return f"IT{uuid.uuid4().hex[:6].upper()}"


@pytest.fixture
def unique_settings_name(unique_id: str) -> str:
    """A settings name no other test uses."""
    return f"it_{unique_id.lower()}"
