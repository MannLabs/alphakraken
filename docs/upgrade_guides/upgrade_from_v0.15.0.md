# Upgrade from v0.15.0

## PostgreSQL 13 → 17 (required)

Airflow 3.3 and later support PostgreSQL 14 to 18 only.
PostgreSQL 17 does not start on a data folder of version 13: the Airflow DB is moved by dump and restore.

Rollback: stop `postgres-service`, move the folder of step 4 back, set the image to `postgres:13`.

Test on `sandbox` first.

### Steps
On the PC (VM) hosting the dbs, `cd` to the alphakraken source directory and `export ENV=production`.
Do steps 1 to 3 **before** `git pull`.

1. Pause the `instrument_watcher`s and wait until no DAG run is active. On all PCs, stop workers and infrastructure;
   keep `postgres-service` running.
2. Dump the Airflow DB and note the number of DAG runs:
   ```bash
   ./compose.sh --profile dbs exec -T postgres-service sh -c 'pg_dump -Fc -U "$POSTGRES_USER" "$POSTGRES_DB"' > airflow_pg13.dump
   ./compose.sh --profile dbs exec postgres-service sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT count(*) FROM dag_run;"'
   ```
   Check that the dump is not empty: `ls -lh airflow_pg13.dump`.
3. Stop and remove the container: `./compose.sh --profile dbs rm -sf postgres-service`
4. Move the data folder aside: `sudo mv airflowdb_data_${ENV} airflowdb_data_${ENV}.bak_13`
5. `git pull` (the `postgres-service` image is now `postgres:17`), then start it. It creates an empty DB:
   `./compose.sh --profile dbs up -d postgres-service`
6. Restore the dump and update the planner statistics (they are not part of the dump):
   ```bash
   ./compose.sh --profile dbs exec -T postgres-service sh -c 'pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < airflow_pg13.dump
   ./compose.sh --profile dbs exec postgres-service sh -c 'vacuumdb -U "$POSTGRES_USER" -d "$POSTGRES_DB" --analyze-only'
   ```
   `pg_restore` must not print errors.
7. Verify: the count of step 2 is unchanged, and the version is 17:
   `./compose.sh --profile dbs exec postgres-service sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT version();"'`
8. Start infrastructure and workers, unpause the `instrument_watcher`s. Check that Airflow connections and variables are present.
9. Once operation is confirmed, delete `airflowdb_data_${ENV}.bak_13` and `airflow_pg13.dump`.

### Developer environments
No migration needed: delete `airflowdb_data_local` and set up Airflow again (`misc/bootstrap_airflow.sh`).


## Airflow 3.3.2 → 3.4.1

Requires PostgreSQL 14 or later: do the section above first.
All machines must be upgraded together: 3.4 workers need a 3.4 api-server.

### Before cutover
1. SSH host keys (required): the SSH provider 7 verifies host keys and refuses hosts it does not know. Without this
   step all jobs on SSH runners fail. In every `<ssh_connection_id_prefix>_<n>` connection (Admin → Connections),
   set "Extra" to either
   - `{"host_key": "<key type> <key>"}`, with the output of `ssh-keyscan -t ed25519 <host>` minus the host name
     (verify the key with the admin of the host), or
   - `{"no_host_key_check": true}` to keep the previous, unverified behaviour.

   Both are understood by the current version, so this can be done days ahead.
2. If `envs/${ENV}.env` or a compose override sets a `postgresql+psycopg2://` URL: Airflow 3.4 uses psycopg 3,
   `docker-compose.yaml` now has `postgresql+psycopg://`.
3. Test on `sandbox` first.

### Cutover
1. Pause the `instrument_watcher`s and wait until no DAG run is active, then `./compose.sh down` on all machines
   except for the dbs.
2. Back up the Airflow DB (the only rollback path), on the PC hosting the dbs:
   `./compose.sh --profile dbs exec -T postgres-service sh -c 'pg_dump -Fc -U "$POSTGRES_USER" "$POSTGRES_DB"' > airflow_pre_3.4.dump`
3. `git pull`, then migrate the DB: `./compose.sh --profile dbs up --build airflow-init`.
   Grep its log for `Traceback`: exit code 0 proves nothing.
4. Start infrastructure and workers with `--build`; rebuild webapp, rest_api, mcp_server and monitoring (new pins).
5. Log in again if the UI rejects the existing session.

### After cutover
- Smoke test as in [upgrade_from_v0.11.0.md](upgrade_from_v0.11.0.md) 3.3; `acquisition_processor` checks the SSH host keys.
- A failing api-server now fails running tasks only after about 150 s (`[workers] max_failed_heartbeats`: 3 → 30).
- The api-server opens up to 30 DB connections per worker process (second connection pool).
- Rendered task fields are no longer fully cleaned up during execution: run `airflow db clean` periodically
  (cf. [maintenance.md](../maintenance.md)).
- FAB roles `Viewer` and `User` lose access to the Dag bundles page.
- In state `up_for_retry`, the try number of a task is now the one of the upcoming try.

### Rollback
Stop everything, restore the dump into an empty DB (as in step 6 of the PostgreSQL section), `git checkout` the previous
commit and rebuild. `airflow db downgrade` is not an alternative: it can be slow (XCom rows are moved back).

### Developer environments
Recreate the python environment (`docs/development.md`).
