# Integration tests of the MCP server

The server runs in-process against a real MongoDB: tools, middleware, `shared.db` and the queries are real, nothing
is mocked. A tool is called with one HTTP request to the stateless app, as in a deployment. The REST API runs in the
same process against the same database and is the reference: each result and error is compared with what REST
returns for the same data.

```bash
docker run --rm -d --name kraken-integration-mongo -p 37018:27017 mongo:8.0-noble
python -m pytest src/mcp_server/tests/integration
docker stop kraken-integration-mongo
```

- Database, seed and the skip without a MongoDB are those of the REST integration tests, cf.
  `src/rest_api/tests/integration/README.md` and `src/shared/tests/integration_database.py`.
- Both API keys are configured and every tool is enabled (`MCP_ENABLE_DESTRUCTIVE_TOOLS`).

Not covered: the Docker image, the Mongo user of the MCP server, a real MCP client and the network.
