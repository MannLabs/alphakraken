"""FastAPI application for the AlphaKraken REST API."""

import logging
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from rest_api import __version__
from rest_api.auth import RejectWritesWithoutApiKey
from rest_api.routers import assignments, projects, raw_files, settings, users
from rest_api.routers import status as status_router
from rest_api.schemas import INVALID_INPUT
from shared.api.api_logging import log_from_info_level
from shared.api.api_responses import DATABASE_ERROR_DETAIL, DATABASE_UNAVAILABLE_DETAIL
from shared.domain.errors import (
    AlreadyExistsError,
    DatabaseError,
    DatabaseUnavailableError,
    InvalidInputError,
    NotFoundError,
)
from shared.domain.inputs import message

# first element of the location of an error in the request body
_BODY_LOCATION = "body"
# FastAPI's error type for a body that is no JSON
_INVALID_JSON_ERROR_TYPE = "json_invalid"

REST_API_PORT = int(os.getenv("REST_API_PORT", "8090"))

# path prefix the API is served under by a reverse proxy, needed to generate correct URLs
REST_API_ROOT_PATH = os.getenv("REST_API_ROOT_PATH", "")


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    # at startup, not at import: however the app is served, and not when it is only imported
    log_from_info_level()
    yield


app = FastAPI(
    title="AlphaKraken REST API",
    description=(
        "API for querying raw files and metrics, and for managing projects, settings and "
        "their assignments."
    ),
    version=__version__,
    lifespan=_lifespan,
    root_path=REST_API_ROOT_PATH,
)

app.add_middleware(RejectWritesWithoutApiKey)

for router in (
    raw_files.router,
    projects.router,
    settings.router,
    assignments.router,
    status_router.router,
    users.router,
):
    # replaces FastAPI's default 422 schema, which the handlers below do not return
    app.include_router(router, responses=INVALID_INPUT)


@app.exception_handler(NotFoundError)
def _not_found(_request: Request, error: NotFoundError) -> JSONResponse:
    return JSONResponse({"detail": str(error)}, status.HTTP_404_NOT_FOUND)


@app.exception_handler(AlreadyExistsError)
def _already_exists(_request: Request, error: AlreadyExistsError) -> JSONResponse:
    return JSONResponse({"detail": str(error)}, status.HTTP_409_CONFLICT)


@app.exception_handler(InvalidInputError)
def _invalid_input(_request: Request, error: InvalidInputError) -> JSONResponse:
    return JSONResponse({"detail": error.errors}, status.HTTP_422_UNPROCESSABLE_CONTENT)


# the driver's message names hosts, collections and indexes, so it is logged, not returned
@app.exception_handler(DatabaseUnavailableError)
def _database_unavailable(
    _request: Request, error: DatabaseUnavailableError
) -> JSONResponse:
    logging.error(f"Database unavailable: {error}")
    return JSONResponse(
        {"detail": DATABASE_UNAVAILABLE_DETAIL}, status.HTTP_503_SERVICE_UNAVAILABLE
    )


@app.exception_handler(DatabaseError)
def _database_error(_request: Request, error: DatabaseError) -> JSONResponse:
    logging.error("Database error", exc_info=error)
    return JSONResponse(
        {"detail": DATABASE_ERROR_DETAIL}, status.HTTP_500_INTERNAL_SERVER_ERROR
    )


@app.exception_handler(RequestValidationError)
def _invalid_request(_request: Request, error: RequestValidationError) -> JSONResponse:
    """Report the errors of FastAPI's validation in the format of `InvalidInputError`."""
    return JSONResponse(
        {"detail": [_request_error_message(e) for e in error.errors()]},
        status.HTTP_422_UNPROCESSABLE_CONTENT,
    )


def _request_error_message(error: dict[str, Any]) -> str:
    location = error["loc"]
    if error["type"] == _INVALID_JSON_ERROR_TYPE:
        # its location is the character offset, which would read like a field name
        return f"{error['msg']} at character {location[-1]}: {error['ctx']['error']}"
    # a body error names its field like the domain errors do: `name: ...`
    if location and location[0] == _BODY_LOCATION:
        location = location[1:]
    return message({**error, "loc": location})


@app.get("/health")
def _health() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=REST_API_PORT)  # noqa: S104
