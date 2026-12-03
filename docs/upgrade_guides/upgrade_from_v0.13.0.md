# Upgrade from v0.13.0

## Before deploying
Pause the `instrument_watcher`s and wait until no `acquisition_handler` or `acquisition_processor` run is active;
unpause after the deploy. Runs that started before the deploy fail afterwards (raw file status `ERROR`).

## REST API: new MongoDB user (required)
The REST API (0.2.0) connects with its own user, for reads too. `misc/init-mongo.sh` creates it only on a new database.
Without the env variables no `./compose.sh` command works; without the user, `/health` is green but every other request fails.

1. On every PC (VM): add `MONGO_USER_REST_API` and `MONGO_PASSWORD_REST_API` to `envs/<ENV>.env`.
   Optional, enables the writes and `GET /users/`: `REST_API_KEY`, identical on every PC running `rest-api`
   (cf. [API key](../deployment.md#api-key)).
2. On the PC hosting the dbs (`export ENV=production`), open a `mongosh` session
   ```bash
   ./compose.sh --profile dbs exec mongodb-service sh -c 'mongosh -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin krakendb'
   ```
   and run
   - the `db.createRole({role: "restApiRole", ...});` statement of `misc/init-mongo.sh`,
   - `db.createUser({user: "<MONGO_USER_REST_API>", pwd: "<MONGO_PASSWORD_REST_API>", roles: ["restApiRole"]})`.
3. On the PC hosting the infrastructure: `./compose.sh up rest-api --build -d`.
4. Verify: `curl "http://<alphakraken_ip_address>:8090/projects/?limit=1"` returns a project.

## MCP server: new MongoDB user (required)
The MCP server connects with its own user, for reads too. `misc/init-mongo.sh` creates it only on a new database.
Without the env variables no `./compose.sh` command works; without the user, `/health` is green but every tool fails.

1. On every PC (VM): add `MONGO_USER_MCP` and `MONGO_PASSWORD_MCP` to `envs/<ENV>.env`.
   Optional: `MCP_API_KEY`, identical on every PC running `mcp-server`, enables `get_users` and the write tools;
   `MCP_ENABLE_DESTRUCTIVE_TOOLS=true` on top enables the tools that archive and delete
   (cf. [MCP Servers](../deployment.md#tools)). Without them the server only reads, as before.
2. On the PC hosting the dbs, in a `mongosh` session as for the REST API user above, run
   `db.createUser({user: "<MONGO_USER_MCP>", pwd: "<MONGO_PASSWORD_MCP>", roles: ["restApiRole"]})`.
   The role is the one of the REST API user; create it first if it does not exist.
3. On the PC hosting the infrastructure: `./compose.sh up mcp-server --build -d`.
4. Verify: the tool `get_status` returns the status of the instruments.

## Metric key names
After deploying, rename the keys of the existing metrics. Until then, `gradient_length` and
`evosep_pump_hp_pressure_max` are missing for them (pump pressure alert, MCP server).
```
./compose.sh exec -w /opt/airflow -e PYTHONPATH=/opt/airflow airflow-worker-file-mover python shared/_migrations/from_0.12.0/_migrate_legacy_metrics_keys.py --dry-run
```

## Alert settings in `envs/alerts.yaml`

The alert thresholds, tuning parameters, and the destinations and cooldowns of each alert are the
same for all environments and live in `envs/alerts.yaml` (template in the repository, with the
values that were hardcoded before).

1. Create `envs/alerts.yaml` from the template on every machine running the monitoring.
2. Remove `free_space_threshold_gb`, `file_system_free_space_thresholds_gb`,
   `local_free_space_threshold_gb`, `pump_pressure_threshold_bar` and
   `pump_pressure_absolute_threshold_bar` from `general.notifications` in `envs/alphakraken.${ENV}.yaml`
   if present, and set them under `thresholds` in `envs/alerts.yaml` instead.

## Changes for clients
REST API and MCP server:
- Datetimes carry their UTC offset (`2024-01-02T03:04:05Z`); the values are unchanged.
- `metrics` entries also carry `settings_id` and `created_at`.
- `GET /raw_files/` takes `status`, which can be repeated; a malformed assignment id is answered with 404, no longer 422.

MCP server:
- `metrics` of a raw file is a list with one entry per metrics type (key `type`), no longer one flat dict.
  `settings_name`, `settings_version` and `relative_output_path` are gone; the output folder is in `output_path`.
- `get_raw_files_by_names` and `get_raw_files_for_instrument` are gone. Use `get_raw_files` (paged, exact values)
  with `ids`, or with `instrument_ids`, `name_contains`, `created_after` and `gradient_length`; it returns four
  fields per raw file unless more are requested with `fields`, and metrics only with `include_metrics`.
  As before, `gradient_length` searches the last 30 days unless `created_after` is given.
- New tools: the reads `get_projects`, `get_settings`, `get_settings_by_id`, `get_status`, `get_options` and
  `get_users`, and write tools for projects, settings and their assignments
  (cf. [Tools](../deployment.md#tools)). The write tools and `get_users` need an API key.
- A result leaves out the fields without a value.
- The server uses version 2 of the MCP SDK; the docs now point clients to the TLS port.
- A failing tool call is reported as a tool error (`isError`), no longer as a result `[{"error": "..."}]`.
  A database failure reads `The database is not available.` or `The database request failed.`; any other
  failure names only the tool. Details are in the log of the MCP server.

REST API (0.2.0):
- New endpoints for projects, settings, assignments, status and users, cf. [REST API](../deployment.md#rest-api).
- New fields: `id` and `project_id` in the assignments of `/projects/`, `owner_email` in projects and settings.
- Raw files: `collision_flag`, `status_details`, `backup_status`, `backup_display_base_path`, `s3_upload_path`,
  `instrument_file_status` and `finalized_at` are always present (`null` when unset).
- `422` is `{"detail": ["<location>: <message>", ...]}`, e.g. `["query.limit: Input should be greater than or equal to 1"]`.
- The `detail` of a `404` changed, e.g. `No project P1`.
- OpenAPI: the list schemas are named `Page_<Model>_`.

## Configuration files are mounted
`envs/alphakraken.${ENV}.yaml` and `envs/alerts.yaml` are no longer copied into the images but mounted read-only
(cf. `docker-compose.yaml`). Both must exist on every machine and be readable by the container users.
A change needs a restart of the services, no rebuild. The `username` entries are no longer stripped:
they are visible inside the containers.
