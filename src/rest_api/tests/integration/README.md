# Integration tests of the REST API

The app runs in-process (`TestClient`) against a real MongoDB: routes, `shared.db` and the
queries are real, nothing is mocked.

```bash
docker run --rm -d --name kraken-integration-mongo -p 37018:27017 mongo:8.0-noble
python -m pytest src/rest_api/tests/integration
docker stop kraken-integration-mongo
```

- Without a MongoDB on `localhost:37018` (`INTEGRATION_MONGO_PORT`) the tests are skipped; in CI they fail.
- They use their own database `krakendb_integration`, dropped and seeded (`src/shared/tests/integration_seed.py`)
  on every run. Setup and seed are shared with the integration tests of the MCP server.
- The yaml is the built-in one of `ENV_NAME=_test_`: one instrument, `_test1_`.

Not covered: the Docker image, and the Mongo users and roles of `misc/initial_setup/init-mongo.sh`.
