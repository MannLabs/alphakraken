
## Local development

### Development setup
This is required to have all the required dependencies for local development, in order to enable your IDE
dereference all dependencies and to run the tests.
1. Set up your environment for developing locally with
```bash
PYTHON_VERSION=3.13
AIRFLOW_VERSION=3.4.1
git clone git@github.com:MannLabs/alphakraken.git
cd alphakraken
conda create --name alphakraken python=${PYTHON_VERSION} -y
conda activate alphakraken
pip install apache-airflow==${AIRFLOW_VERSION} --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

2. Install all requirements for running, developing and testing with
```bash
pip install -r misc/requirements_development.txt
pip install -r src/shared/requirements_shared.txt
pip install -r src/pipeline/requirements_pipeline.txt
pip install -r src/pipeline/requirements_docker_job_engine.txt
pip install -r src/webapp/requirements_webapp.txt
pip install -r src/rest_api/requirements_rest_api.txt
pip install -r src/mcp_server/requirements_mcp_server.txt
pip install -r src/alerting/requirements_alerting.txt
```

3. (optional) Mount the code directly into the containers. This way, changes are reflected immediately, without having to
rebuild or restart containers (this could be still necessary on certain changes though).
Locate the corresponding mappings in `docker-compose.yaml` (look for "Uncomment for local development") and uncomment them.

### Unit Tests
Run the tests with
```bash
python -m pytest tests --ignore=tests/rest_api/integration --ignore=tests/mcp_server/integration
```
If you encounter a `sqlite3.OperationalError: no such table: dag`, run `airflow db migrate` once.

### Integration tests
The integration tests of the REST API and the MCP server need a MongoDB without credentials on `localhost:37018`
(other port: `INTEGRATION_MONGO_PORT`) and are skipped without one. They drop the database `krakendb` in it.
```bash
docker run --rm -d --name kraken-integration-mongo -p 127.0.0.1:37018:27017 mongo:8.0-noble
python -m pytest tests/rest_api/integration tests/mcp_server/integration
docker stop kraken-integration-mongo
```

#### Coverage badge
Run the `coverage-badge` workflow manually on `main` (GitHub Actions) to update it: it publishes the unit test coverage to the `badges` branch.

### Local testing
This allows testing most of the functionality on your local machine. A
special worker ("test1") is used that has the `local_test/mounts` folder mounted (instead of the acquisition directory and the central file system).

1. Run the `docker compose` (`./compose.sh`) command for the local setup (cf. above) and log into the Airflow UI.
2. (one-time setup) Create the required pools and variables with `./misc/setup/bootstrap_airflow.sh`
(cf. [here](deployment.md#setup-required-pools)).
In the WebApp, create a project with the name `P123`, and add settings to it that use a runner reachable from
your machine, e.g. the `docker` runner (cf. the deployment guide, "Single-machine deployment without compute nodes").

3. Unpause all `*.test*` DAGs. The `instrument_watcher`s should start running.

4. Create a test raw file in the acquisition directory to fake the acquisition
```bash
local_test/create_test_run.sh test1
```
here, `test1` is a Thermo Fisher instrument. For other vendors, use `test2` (Bruker) or `test3` (SCIEX).

5. Wait until the `instrument_watcher` picks up the file (you may mark the `wait_for_new_files` task as "success" to speed up the process)
and triggers an `acquisition_handler` DAG. Here again, you can mark the `monitor_acquisition` task as "success" to speed up the process.

6. Wait until DAG run finished and check results in the WebApp.

### Connect to the DB
Use e.g. MongoDB Compass to connect to the MongoDB running in Docker using the url `<hostname>:27017` (e.g. `localhost:27017`),
the credentials (defined in `config/${ENV}.env`) and make sure the "Authentication Database" is "`krakendb`".

#### Changing the DB 'schema'
Although MongoDB is schema-less in principle, the use of `mongoengine` enforces a schema-like structure.
In order to modify this structure of the DB (e.g. rename a field), you need to
1. Backup the DB by copying the `mongodb_data_${ENV}` folder
2. Pause all DAGs and other services that may write to the DB
3. Connect to the DB using  MongoDB Compass and use the `update` button with a command like
```
{ $rename: { 'old_name': 'new_name' } }
```
4. Check that the operation was successful.
5. Deploy the new code that is compatible with the new schema.
6. Restart everything.

### pre-commit hooks
It is highly recommended to use the provided pre-commit hooks, as the CI pipeline enforces all checks therein to
pass in order to merge a branch.

The hooks need to be installed once by
```bash
pre-commit install
```
You can run the checks yourself using:
```bash
pre-commit run --all-files
```

### Type checking
The type check (also as pre-commit hook) needs the activated environment with [all requirements](#development-setup) in
the pinned versions. If it reports unresolved imports or unused ignores in code you did not touch, update the environment.

The code can be type-checked by
```bash
uvx ty==1.5.0 check
```

### A note on importing and PYTHONPATH
All components live in `src/`, which is the only folder added to the `PYTHONPATH`:
in the Dockerfiles for the images, and in `pyproject.toml` for `pytest`.
The tests are in `tests/<component>/`, mirroring `src/`; they are not part of the images.
All imports are fully qualified, e.g. `from pipeline.lib.common.keys import ...` or `from shared.keys import ...`.

Note: Airflow adds the DAG folder (cf. [here](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/modules_management.html#built-in-pythonpath-entries-in-airflow)),
and Streamlit the folder of the main script, to the `PYTHONPATH`. Do not rely on this:
importing a module by two different paths yields two module objects.

To have your IDE recognize the imports correctly, you might need to take some action.
E.g. in PyCharm, you need to mark `src` as "Sources Root".
