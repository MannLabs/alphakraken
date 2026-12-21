# Upgrade from v0.16.0

## Software types in `config/software.yaml` (required)
The software types and the mapping of alphaDIA log lines to error codes moved from the code to `config/software.yaml`
(part of the repository, cf. [customization.md](../customization.md#adding-a-software-type)).
It is mounted read-only into the Airflow, WebApp, REST API and MCP server containers, which do not start without it:
make sure the file and the updated `docker-compose.yaml` are on every PC.

Changed behavior for failed alphaDIA jobs:
- All lines of `log.txt` are matched, not only those containing `ERROR`.
- The error mapping holds regular expressions.
- `__COULD_NOT_DETERMINE_ERROR` is gone: a log without a known error gives `__UNKNOWN_ERROR`.
  Adapt alert suppressions or own queries using the old code.
