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
