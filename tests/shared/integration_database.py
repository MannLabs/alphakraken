"""The database of the integration tests: a real MongoDB, seeded, that `shared.db` is connected to."""

import os
from collections.abc import Generator
from contextlib import contextmanager
from unittest.mock import patch

import mongoengine
import pytest
from pymongo.errors import PyMongoError

from shared.db._mongo import connection
from tests.shared.integration_seed import seed

MONGO_HOST = "localhost"
MONGO_PORT_ENV_VAR = "INTEGRATION_MONGO_PORT"
# not Mongo's default port, to never meet the database of a local AlphaKraken stack
DEFAULT_MONGO_PORT = 37018
DB_NAME = "krakendb_integration"
SERVER_SELECTION_TIMEOUT_MS = 2000
# set by GitHub Actions
CI_ENV_VAR = "CI"


@contextmanager
def seeded_database() -> Generator[None]:
    """Connect `shared.db` to a freshly seeded database; drop it afterwards.

    Without a MongoDB the calling tests are skipped; in CI they fail.
    """
    port = int(os.environ.get(MONGO_PORT_ENV_VAR, DEFAULT_MONGO_PORT))
    mongoengine.disconnect()
    client = mongoengine.connect(
        DB_NAME,
        host=MONGO_HOST,
        port=port,
        serverSelectionTimeoutMS=SERVER_SELECTION_TIMEOUT_MS,
    )
    try:
        client.drop_database(DB_NAME)
    except PyMongoError:
        _disconnect()
        message = f"No MongoDB at {MONGO_HOST}:{port}, cf. tests/rest_api/integration/README.md"
        if os.environ.get(CI_ENV_VAR):
            pytest.fail(message, pytrace=False)  # type: ignore[ty:invalid-argument-type, ty:parameter-already-assigned]
        pytest.skip(message)  # type: ignore[ty:invalid-argument-type, ty:too-many-positional-arguments]

    try:
        # `shared.db` would connect with the credentials of a deployment
        with patch.object(connection, "connect_db"):
            seed()
            yield
    finally:
        client.drop_database(DB_NAME)
        _disconnect()


def _disconnect() -> None:
    """Disconnect, so that later tests of the process do not run against this database."""
    mongoengine.disconnect()
    connection.ensure_connected.cache_clear()
