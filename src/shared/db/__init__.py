"""The one API for reading and writing the database, independent of the storage provider.

More than persistence: the write functions of users, projects, settings, their assignments and
alert suppressions enforce the rules of the data, i.e. input validation, status changes, the
protection of the fallback project and duplicate detection. The other write functions (raw files,
metrics, status, alert issues and leases, Slurm jobs) are for the pipeline and the monitoring only:
they check little more than the field limits, so a client must not call them. Some rules read
alphakraken.yaml (known scopes, runners): it is loaded when `shared.db.settings` or
`shared.db.project_settings` is imported, so every process using them needs that file, also
for reading.
"""

# The validated write functions take the built input type (`shared.domain`), which rejects
# unknown keys. A REST route or MCP tool calling them must:
# 1. take the input type itself as its body or argument, never its fields as flat parameters:
#    MCPServer drops an unknown flat argument silently (checked with mcp 2.3.0), so a misspelled
#    optional key would fall back to its default (e.g. `excluded_scope` -> none excluded),
# 2. have a test sending a misspelled key that expects a validation error,
# 3. derive `allow_fallback` from the caller's authentication (e.g. an admin role), never from
#    the request, so that a client cannot grant itself the right to change the fallback project,
# 4. never make or change an input type with `model_construct` or `model_copy(update=...)`:
#    both skip every validator, and the write functions trust the type. To set a value on the
#    server side, build a new instance, e.g. `NewProject(**{**new.model_dump(), "owner_email": x})`.

from shared.db._mongo import connection as _connection


def ping() -> None:
    """Check that the database is reachable.

    Raises:
        DatabaseUnavailableError: if it is not.

    """
    _connection.ping()
