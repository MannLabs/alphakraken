"""Tests for the response models of the REST API."""

from fastapi.testclient import TestClient

from rest_api.main import app
from rest_api.schemas import ErrorResponse, InvalidInputResponse
from shared.api.api_responses import RawFileResponse


def test_openapi_lists_all_raw_file_fields() -> None:
    """The schema of a raw file lists the fields of the model and allows no undeclared ones."""
    schema = app.openapi()["components"]["schemas"]["RawFileResponse"]

    assert set(schema["properties"]) == set(RawFileResponse.model_fields)
    assert schema.get("additionalProperties") is not True


WRITE_METHODS = {"post", "put", "patch", "delete"}
ERROR_SCHEMA = {"$ref": "#/components/schemas/ErrorResponse"}
INVALID_INPUT_SCHEMA = {"$ref": "#/components/schemas/InvalidInputResponse"}


def _schema(operation: dict, status_code: str) -> dict:
    return operation["responses"][status_code]["content"]["application/json"]["schema"]


def test_openapi_documents_the_errors_as_they_are_returned() -> None:
    """No route documents FastAPI's default validation error; writes document 401 and 422."""
    openapi = app.openapi()

    assert "HTTPValidationError" not in openapi["components"]["schemas"]
    writes = [
        (path, method, operation)
        for path, operations in openapi["paths"].items()
        for method, operation in operations.items()
        if method in WRITE_METHODS
    ]
    assert writes
    for path, method, operation in writes:
        assert _schema(operation, "401") == ERROR_SCHEMA, (method, path)
        assert _schema(operation, "422") == INVALID_INPUT_SCHEMA, (method, path)
        if "{" in path:
            assert _schema(operation, "404") == ERROR_SCHEMA, (method, path)


def test_openapi_documents_the_remaining_errors() -> None:
    """Conflicts on create, the key of the users, and unknown ids of the reads are documented."""
    paths = app.openapi()["paths"]

    assert _schema(paths["/projects/"]["post"], "409") == ERROR_SCHEMA
    assert _schema(paths["/settings/"]["post"], "409") == ERROR_SCHEMA
    assert _schema(paths["/users/"]["get"], "401") == ERROR_SCHEMA
    assert _schema(paths["/projects/{project_id}"]["get"], "404") == ERROR_SCHEMA
    assert _schema(paths["/settings/{settings_id}"]["get"], "404") == ERROR_SCHEMA
    assert _schema(paths["/projects/"]["get"], "422") == INVALID_INPUT_SCHEMA


def test_error_responses_match_their_models() -> None:
    """The bodies the handlers return validate against the documented models."""
    client = TestClient(app)

    ErrorResponse.model_validate(client.post("/projects/", json={}).json())
    InvalidInputResponse.model_validate(
        client.get("/projects/", params={"limit": 0}).json()
    )
