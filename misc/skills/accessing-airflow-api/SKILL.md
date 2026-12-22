---
name: accessing-airflow-api
description: Queries a running AlphaKraken Airflow instance (sandbox or production) through its REST API: component health, DAG runs, failed task instances, task logs, XComs, audit log (read-only), and restarting a failed task after the operator approved it. Use when troubleshooting a deployed Airflow ("why did task X fail", "is the scheduler healthy", "what happened to this raw file's DAG run", "check the Airflow instance", "restart the failed task"), or whenever the Airflow UI would be the place to look but only a terminal is available. Not for other state changes (triggering DAGs, marking runs or tasks, variables) and not for the local test stack's unit tests.
---

# Accessing Airflow via its REST API

`scripts/airflow_api.sh` wraps `curl`: it stores a token once, then does authenticated GETs.
Its only write is restarting a failed task, see *Restarting a failed task*. Requires `curl` and `jq`.

## Setup

1. **The operator logs in**, in their own terminal (the prompt is interactive, the password must not enter the conversation):

   `misc/skills/accessing-airflow-api/scripts/airflow_api.sh login https://<apiserver_host>:8080`

   Base url: `AIRFLOW_BASE_URL`, user and password: `AIRFLOW_USER` / `AIRFLOW_PASSWORD` in `config/<ENV>.env`.
   Never read that file yourself; ask.

   It has to be a real terminal window. Without one (Claude Code's `!` prefix, an agent's shell) the script stops with
   `login prompts for the password: run it in an interactive terminal.` Success ends with `Session stored in ...`.
   `No session: run 'airflow_api.sh login <base-url>' first.` on a later call means the login did not happen.
2. The token is obtained from `POST /auth/token` (FAB auth manager) and stored with the base url in
   `~/.cache/alphakraken_airflow_session`. A `401` later means it expired: ask for a new login.
3. Check: `airflow_api.sh /api/v2/version` prints the Airflow version.

In a sandboxed agent session the script may fail although it works in the operator's terminal:
the session file below `~` is hidden (`Operation not permitted`), TLS verification fails
(`self signed certificate in certificate chain`). Ask before running it outside the sandbox; never use `curl -k`.

## Rules

1. **Quote the path** (`'...'`): it contains `?`, `&` and `~`.
2. **Encode the run id**: `+` → `%2B`, otherwise the server reads a space and answers `404`.
   `enc=$(printf '%s' "$run_id" | sed 's/+/%2B/g')`
3. **Reduce with `jq`** before reading; responses are large. Lists are paged: `limit` (max 100), `offset`,
   `total_entries` in the response.
4. `~` is the wildcard for a DAG id or a run id in a path.
5. A `422` names the offending parameter. Parameters differ between Airflow versions: check
   `<base-url>/docs` (OpenAPI) instead of guessing.
6. Times are UTC. DAG ids are `<dag_name>.<instrument_id>`; tasks in a group are `<group>.<task_id>`
   (e.g. `processing.submit_job`).

## Queries

`A` = `misc/skills/accessing-airflow-api/scripts/airflow_api.sh`. All verified against Airflow 3.4.1.

| Question | Command |
|---|---|
| Components healthy? | `$A /api/v2/monitor/health` |
| Latest runs of a DAG | `$A '/api/v2/dags/<dag_id>/dagRuns?order_by=-run_after&limit=5' \| jq '.dag_runs[] \| {dag_run_id, state, start_date, end_date, conf}'` |
| Runs in a time window | `...dagRuns?run_after_gte=2026-12-16T18:00:00Z&run_after_lte=2026-12-16T22:00:00Z&order_by=run_after&limit=100` |
| Failed tasks of a DAG | `$A '/api/v2/dags/<dag_id>/dagRuns/~/taskInstances?state=failed&order_by=-start_date&limit=20' \| jq '.task_instances[] \| {task_id, dag_run_id, try_number, map_index, start_date, end_date, hostname}'` |
| Failed tasks, all DAGs | `$A '/api/v2/dags/~/dagRuns/~/taskInstances?state=failed&start_date_gte=<ts>&order_by=start_date&limit=100'` |
| All tasks of one run | `$A "/api/v2/dags/<dag_id>/dagRuns/${enc}/taskInstances"` |
| One task instance | `$A "/api/v2/dags/<dag_id>/dagRuns/${enc}/taskInstances/<task_id>"` |
| Task log | `$A "/api/v2/dags/<dag_id>/dagRuns/${enc}/taskInstances/<task_id>/logs/<try_number>?full_content=true"` |
| XCom keys of a task | `$A ".../taskInstances/<task_id>/xcomEntries" \| jq '.xcom_entries[] \| {key, timestamp}'` |
| XCom value | `$A ".../taskInstances/<task_id>/xcomEntries/<key>" \| jq '.value'` |
| Audit log of a run | `$A "/api/v2/eventLogs?dag_id=<dag_id>&run_id=${enc}&limit=50" \| jq -c '.event_logs[] \| {when, event, task_id, owner, extra}'` |

Readable log, errors with exception type and message:

```bash
$A "<log path>" | jq -r '.content[] | [(.timestamp // "")[11:23], (.level // ""), .event, ((.error_detail[0] // {}) | "\(.exc_type // "") \(.exc_value // "")")] | @tsv' | cut -c1-600
```

The full traceback is in `.error_detail[].frames`.

## Restarting a failed task

`$A clear-dry-run <dag_id> <run_id> <task_id>` lists what would be restarted, `$A clear <dag_id> <run_id> <task_id>` does it.
Here the run id is passed as is, **not** encoded. Both are verified against Airflow 3.3.2 code and a fake server only,
not yet against a live instance: read the output of the first real use closely.

What `clear` does: restarts the task if it is `failed`, together with its downstream tasks that are `failed` or
`upstream_failed`, and sets the DAG run back to running. Tasks in any other state are left alone.

1. **Find the cause first.** Read the log. Restart only if the error is gone or transient; a restart of a task that
   fails for the same reason only hides the first log behind a new try.
2. **Dry run, then ask.** Run `clear-dry-run`, show the operator its output and the exact `clear` command, and wait
   for their go-ahead. An earlier approval does not cover the next task.
3. **One task at a time.** Never loop `clear` over a list of failures. Many similar failures have one cause: report it.
4. **Mind the side effects.** A restart repeats what the task does: `submit_job` submits another cluster job,
   `move_raw_file` / `remove_raw_files` / `copy_raw_file` touch files on the instrument or the backup. Say so when asking.
5. **Check afterwards**: list the task instances of the run again and report the new state.

## Reading the results

- **`triggerer: unhealthy`** in the health check is expected: the service is not part of `docker-compose.yaml`.
- **Several schedulers / DAG processors / workers per queue** are normal when the stack runs on more than one machine.
- **Failed with `try_number` 0, empty `hostname`, `start_date` null**: the task never ran (marked failed, or its run was failed).
  `order_by=-start_date` sorts these first; filter with `select(.hostname != "")`.
- **`Could not read served logs ... NameResolutionError` / `Read timed out`**: the api-server that answered does not
  have this worker's log file. Retry later; otherwise the operator reads it on the worker's machine
  (`<airflow logs folder>/dag_id=.../run_id=.../task_id=.../attempt=<n>.log`).
- **A failed task is not necessarily a lost file**: `instrument_watcher` and the handlers are built to pick work up
  again. Check the follow-up runs (`conf.raw_file_id` of `acquisition_handler.*` / `acquisition_processor.*`) before concluding.
- **Many requests**: loop over a saved id list, one request per item; do not parallelise against production.
