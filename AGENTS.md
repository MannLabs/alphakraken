# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

AlphaKraken: automated processing of mass spectrometry acquisitions. Airflow DAGs watch instruments, copy raw
files to a backup, run quanting software (AlphaDIA, msqc-extractor, any CLI) on a compute runner, and store
metrics in MongoDB. A Streamlit webapp, a REST API and an MCP server expose the data; an alerting service sends alerts.

Python 3.13, Airflow 3.4.1. No installable package: each component has its own `requirements_*.txt` and Dockerfile.

## Commands

Setup, pre-commit, type checking, local stack and local test runs: see `docs/development.md` and `README.md` (Quick start).
Below is only what differs from there; `.github/workflows/branch-checks.yaml` is the reference for requirement files and test commands.

```bash
# unit tests, as in CI. Needs `airflow db migrate` once
# (otherwise test_dags.py fails with "sqlite3.OperationalError: no such table: dag")
python -m pytest tests --ignore=tests/rest_api/integration --ignore=tests/mcp_server/integration

# integration tests: need a MongoDB on localhost:37018 (INTEGRATION_MONGO_PORT); skipped without one, failing in CI
python -m pytest tests/rest_api/integration tests/mcp_server/integration

# single test
python -m pytest tests/pipeline/dags/impl/test_handler_impl.py::test_name
```

`pre-commit run --all-files` skips untracked files: `git add` new files first, or use `--files`.

## Architecture

### Components

| Directory | Role |
|---|---|
| `src/shared/` | Code used by all components: DB API, domain types, yaml settings, runners, path handling |
| `src/pipeline/dags/` | DAG definitions (thin); task logic in `dags/impl/*_impl.py` |
| `src/pipeline/lib/` | Sensors, job handlers, metrics calculation, file handling, raw file wrappers |
| `src/webapp/` | Streamlit app: `pages_/` (UI), `pages_/impl/`, `service/` |
| `src/rest_api/` | FastAPI; writes need an API key |
| `src/mcp_server/` | MCP server; read and write tools, every tool registered through `wrapper.reporting_errors` |
| `src/alerting/` | Standalone alert loop (`main.py`, `alerts/*_alert.py`), sends via apprise |
| `src/msqc-extractor/` | Separate Docker image producing QC metrics |

`docker-compose.yaml` runs everything; profiles (`local`, `dbs`, `infrastructure`, `workers`, ...) select what runs on which machine.

### Pipeline

DAGs are instantiated once per instrument from `alphakraken.yaml` (`<dag_name>.<instrument_id>`), and run on an
instrument-specific Celery queue/worker that has the instrument's mounts.

`instrument_watcher` (continuous: finds new raw files, decides handling) → `acquisition_handler` (waits for end of
acquisition, checksum, copy to backup) → `acquisition_processor` (resolve settings, submit job, monitor, compute
metrics), `file_mover`, `s3_uploader`. `cluster_job_poller` and `file_remover` run on their own.

- All DAG/task/XCom/Airflow-variable names are constants in `src/pipeline/lib/common/keys.py`; cross-component constants in `src/shared/keys.py`.
- Instrument-type differences (Thermo `.raw` file, Sciex `.wiff` files, Bruker `.d` folder) are encapsulated in `lib/file_handling/raw_file_wrapper_factory.py`. "raw file" = what the instrument produces; "main file" = the one physical file monitored for size.
- Job execution is abstracted by `lib/jobs/job_handler.py` (Slurm via SSH, simple SSH, pueue, Docker, file-based). Runners are named and configured in `alphakraken.yaml` (`src/shared/settings/runners.py`).
- Metrics: either read from a `metrics.csv` written by the software, or calculated in `lib/metrics/`; cf. `docs/customization.md`.

### Database layer

`src/shared/db/*.py` is the only API to the database. `src/shared/db/_mongo/` (mongoengine models, mappers) is private:
ruff bans importing `mongoengine`, `pymongo` and `shared.db._mongo` anywhere else (`pyproject.toml`, `banned-api`),
except in migration scripts and backend tests.

- `src/shared/domain/` holds the provider-free dataclasses, input types (`inputs.py`) and errors that cross this boundary.
- The write functions for users, projects, settings, assignments and alert suppressions enforce the data rules (validation, status changes, fallback project protection, duplicates). The other write functions are for the pipeline and alerting only.
- Rules for REST routes and MCP tools calling the validated writes are in the comment at the top of `src/shared/db/__init__.py`. Read it before adding one.
- `src/shared/api/queries.py` composes several `shared.db` reads for the REST API and the MCP server.
- Webapp, REST API and MCP server all write. Do not reason from "only X calls this".

### Configuration

- `config/alphakraken.<ENV_NAME>.yaml` (template: `config/alphakraken.yaml.template`): instruments, mounts, runners, notifications. Loaded by `src/shared/settings/yamlsettings.py` at import time; `ENV_NAME=_test_` yields built-in test settings.
- `config/<ENV>.env`: credentials and env vars for compose.
- `src/webapp/columns_config.yaml`: webapp columns and plots.

### Schema changes

No migration framework. One-off scripts live in `src/shared/_migrations/from_<version>/` (see `README.migrations.md` there),
with a matching `docs/upgrade_guides/upgrade_from_v<version>.md`.

## Import paths and test pitfalls

Only `src/` is on `PYTHONPATH`: in the images (Dockerfiles) and for pytest (`pyproject.toml`).
The tests live in `tests/<component>/`, outside the images; pytest also has the repo root on its path, for test helpers (`from tests.shared.factories ...`).
Every import is fully qualified: `from pipeline.lib.common.keys ...`, `from pipeline.dags.impl.handler_impl ...`,
`from webapp.service...`, `from alerting.alerts...`, `from shared...`. The same holds for patch targets in tests.

- Never import a module by a shorter path (`import yamlsettings`, `from common.keys ...`): it becomes a second module object and patches hit only one copy.
  Airflow puts the DAG folder and Streamlit the folder of `webapp/main.py` on `sys.path`, so such imports would resolve.
- No module next to `webapp/main.py` may be named like a top-level package (`webapp`, `shared`): it would shadow it.
- The `conftest.py` files set `ENV_NAME=_test_` process-wide at collection. A test that passes alone but fails in the full run: check module identity and `ENV_NAME` first.

## Conventions

- Commits to `main` are blocked by a pre-commit hook; work on a branch.
- Version is managed by bumpversion (`.bumpversion.toml`); do not edit version strings by hand.

## Design principles

- All operations supported by the WebApp should be available via the REST API and the MCP server, and vice versa (with the exception of the admin-only operations that are exposed only in the WebApp).

## Notes

- A agent skill for setting up the deployment is in `misc/skills/deploying-alphakraken`. If deployment docs change, check if it needs updating.
