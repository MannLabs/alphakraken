
## Deployment
This guide is both valid for a local setup (without connection to a central file system or compute nodes), and for sandbox/production setups.

Upfront, set an environment variable `ENV`, which is either `local`, `sandbox`, or `production`, e.g.
```bash
ENV=local && export ENV=$ENV
```
This will use the environment variables defined in `config/${ENV}.env` and point shell scripts to the correct configuration.

### Overview
<img src="deployment.svg" alt="deployment overview" style="max-width: 600px;"/>

### Deployment workflow: 'local' vs. 'sandbox' vs. 'production'
All features should be tested on `local` before deploying them to the `sandbox` environment
for further testing. `sandbox` is technically equivalent to `production`, but it does not contain any valuable
data and therefore it's perfectly fine to break and/or wipe it.
There, depending on the scope of the feature, and of the likeliness of breaking something,
another test with real data might be necessary.

Use common sense when deciding the scope of testing:
- Cosmetic changes (e.g. WebApp text/styling): test on local should suffice
- Infrastructure changes (e.g. new DB fields) or data handling changes (e.g. file operations): test on local and sandbox

Only a well-tested feature should be deployed to production. Make sure a pull request is always self-contained
and 'shippable', i.e. deployment to production should be possible at any time. After a production deployment,
it is good practise to check for errors in the Airflow UI.

### Initial deployment
All commands in this Readme assume you are in the root folder of the repository.
Please note that running and developing the alphakraken is only tested for MacOS and Linux
(the UI can be accessed from any OS, of course).

#### Folder layout on a pipeline node
Each environment lives in its own folder, so `sandbox` and `production` can coexist on one pipeline node.
Not every pipeline node holds every folder: the data directories exist only on the node hosting the databases, and the
`backup`, `output` and `instruments` mounts only on the nodes running the workers.

```
/home/<user>/alphakraken/<env>/           # e.g. /home/kraken-user/alphakraken/production
├── alphakraken/                          # the git clone, all commands are run from here
│   ├── config/                           # <env>.env, alphakraken.<env>.yaml, alerts.yaml, timings.yaml, software.yaml, .env-airflow
│   ├── config/nginx                      # nginx config
│   ├── airflowdb_data_<env>/             # Airflow postgres data
│   ├── mongodb_data_<env>/               # MongoDB data
│   └── certs/                            # fullchain.pem, privkey.pem for nginx
└── mounts/                               # = MOUNTS_PATH, all cifs mounts live below (cf. misc/setup/mount.sh)
    ├── airflow_logs/                     # -> central file system, on every node running Airflow
    ├── backup/                           # -> central file system
    ├── output/                           # -> central file system
    ├── instruments/
    │   └── <instrument_id>/              # -> acquisition PC, one per instrument
    └── db_backups/                       # target of misc/maintenance/backup_db.sh, created manually
```

The `mounts` folder must match `MOUNTS_PATH` in `config/${ENV}.env`, the folder names below it are
fixed by `docker-compose.yaml` and the `mounts` section of `config/alphakraken.${ENV}.yaml`.

#### Setting up a new pipeline node (workers and/or infrastructure)
The following steps are required for both the `local` and the `sandbox`/`production` deployments.
For the latter, additional steps are required, see [here](#additional-steps-required-for-initial-sandboxproduction-deployment).

1. Install [Docker](https://docs.docker.com/engine/install/ubuntu/) and `python3`.

2. Clone the repository into a folder (cf. [above](#folder-layout-on-a-pipeline-node)) and `cd` into it.

3. Set the current user as the user within the airflow containers and get the correct permissions on the "logs"
directory (otherwise, `root` would be used)
```bash
echo -e "AIRFLOW_UID=$(id -u)" > config/.env-airflow
```

#### One-time initialization of Airflow infrastructure
This needs to be done only once for a brand-new installation. It is not required
e.g. to spin up another pipeline node hosting workers only.

1. On the pipeline node that will host the Airflow-internal database (this is not the MongoDB!), initialize it and create
the required Pools and Variables (see [below](#setup-required-pools))
```bash
./misc/setup/bootstrap_airflow.sh --init
```

2. In the Airflow UI, set up the SSH connection to the compute nodes (see [below](#setup-ssh-connection)).
If you have no compute nodes, skip this and use a runner that needs none, e.g. the
[docker engine](#single-machine-deployment-without-compute-nodes).

#### Run the containers (local version)
Start all docker containers required for local testing with
```bash
./compose.sh --profile local up --build -d
```
After startup, the Airflow UI runs on http://localhost:8080/ (default credentials: `airflow`/`airflow`), the WebApp on http://localhost:8501/ .

To spin all containers down again, use
```bash
./compose.sh --profile local down
```
A more graceful 'warm shutdown' can be achieved by
```bash
./compose.sh --profile local stop
```

See below for [some useful Docker commands](maintenance.md/#some-useful-docker-commands).


### Additional steps required for initial sandbox/production deployment

The main differences between the `local` and the `sandbox`/`production` deployments are:
- `local` has all pipeline components running on the same pipeline node within the same docker-compose network,
whereas `sandbox`/`production` is per default distributed over two pipeline nodes
- `sandbox`/`production` needs additional steps to configure the compute nodes and the network bind mounts

Only the `local` configuration is part of the repository. For `sandbox`/`production`, create it from the templates
(on every pipeline node) and replace every `<placeholder>`, see the comments there. The copies are ignored by git.
```bash
cp config/env.template config/${ENV}.env
cp config/alphakraken.yaml.template config/alphakraken.${ENV}.yaml
```
`config/alphakraken.${ENV}.yaml`, `config/alerts.yaml`, `config/timings.yaml` and `config/software.yaml` are mounted read-only into the containers: after a change,
restart the services (no rebuild needed).

The pipeline components can be distributed over several pipeline nodes. The only important thing is that there
is exactly one instance of each of the stateful components: `postgres-service`, `redis-service`, and `mongodb-service`.
One reasonable setup is to have the stateful components on one pipeline node,
and Airflow infrastructure (scheduler, dag-processor & api-server), workers and WebApp on another.
This is the current setup in the docker-compose, which is reflected by the
profiles `dbs`, and `infrastructure`/`workers`/`webapp`, respectively. If you move one of the stateful components
to another pipeline node, you might need to adjust the `*_HOST` variables in the
`config/${ENV}.env` files (see comments there). Of course, one pipeline node could also host them all.
Every task needs the api-server: `AIRFLOW_APISERVER_HOST`/`AIRFLOW_APISERVER_PORT` must be reachable from all pipeline nodes
running workers, and `AIRFLOW_BASE_URL` is the URL of the UI as seen from the browser. `AIRFLOW_JWT_SECRET` must be
identical on all pipeline nodes.

Make sure that the time is in sync between all pipeline nodes, e.g. by using the same NTP time server.

For production: set strong passwords for `AIRFLOW_PASSWORD`, `POSTGRES_PASSWORD`, `AIRFLOW_JWT_SECRET` and all `MONGO_PASSWORD_*` variables
in `config/production.env` and `MONGO_INITDB_ROOT_PASSWORD` in `config/.env-mongo`.
Make sure they don't contain special characters (e.g. '\', '#', '@', '$', ..) as they might interfere with name resolution in `docker-compose.yaml`.
Optionally set `ADMIN_PASSWORD_WEBAPP` to enable the WebApp's admin login (sidebar), which unlocks admin-only actions (e.g. assigning the fallback project on the Projects page).

#### Required users
Two different users are recommended for the deployment:
one ("`kraken-write`") that has write access to the `backup` folder on the central file system,
and one  ("`kraken-read`") that has only _read_ access.
Both users should be able to write to the `airflow_logs` and `output` directories, and to read from `settings`.

#### On the pipeline node hosting the databases (MongoDB, Airflow Postgres, Redis)

1. `ssh` into the pipeline node, `cd` to the alphakraken source directory, and set `export ENV=sandbox` (`export ENV=production`).

2. Run the MongoDB, airflow db & redis services
```bash
./compose.sh --profile dbs up --build -d
```

#### On the pipeline node hosting the Airflow infrastructure (scheduler, dag-processor, api-server)

1. `ssh` into the pipeline node, `cd` to the alphakraken source directory, and set `export ENV=sandbox` (`export ENV=production`).

1. Set up the [network bind mounts](#set-up-network-bind-mounts) for `airflow_logs` only. Here, the logs of the individual task runs will be stored
for display in the Airflow UI.

2. Run the worker and/or infrastructure containers
```bash
./compose.sh --profile infrastructure up --build -d
```




#### On the pipeline node hosting the workers
1. `ssh` into the pipeline node, `cd` to the alphakraken source directory, and set `export ENV=sandbox` (`export ENV=production`).

2. Set up the [network bind mounts](#set-up-network-bind-mounts) for all instruments and `airflow_logs`, `backup` and `output`.

3. Run the worker and/or infrastructure containers
```bash
./compose.sh --profile workers up --build -d
```


#### URL redirect
In case you want to set up a URL redirect from one pipeline node to one or multiple others, do the following on the redirecting node:
1. Edit `config/nginx/nginx.conf`: substitute the placeholder IP addresses (e.g. `255.255.0.1`) with the correct ones.
2. Create the basic auth credentials file `config/nginx/.htpasswd` (gitignored). The WebApp is served behind HTTP basic auth with two users, `admin` and `kraken`:
   ```bash
   htpasswd -cB config/nginx/.htpasswd admin     # -c creates the file, -B uses bcrypt; prompts for password
   htpasswd -B  config/nginx/.htpasswd kraken    # add the second user (no -c, appends)
   ```
   The REST API (port 8090) is also served behind basic auth, with a dedicated API user `kraken-api`. Add it to the same `config/nginx/.htpasswd` file:
   ```bash
   htpasswd -B config/nginx/.htpasswd kraken-api    # add the API user (no -c, appends)
   ```
   The REST API's `/health` endpoint is exempted from auth so liveness probes can poll it.

   Note: the file must exist before starting nginx, otherwise docker will auto-create it as an empty directory and nginx will fail to start. Basic auth covers the WebApp (ports 443/8501) and the REST API (8090). Airflow (8080) has its own login. The MCP server (8089) has no login: its reads are open, only its keyed tools need an API key (cf. [MCP Servers](#mcp-servers)).
3. Provide a TLS certificate. `config/nginx/nginx.conf` serves all endpoints over HTTPS and mounts the certificate via the `certs` volume in `docker-compose.yaml`, expecting:
   - `certs/fullchain.pem` — the server certificate followed by the intermediate chain (leaf first). A bare leaf certificate will fail verification in strict clients such as the alerting server.
   - `certs/privkey.pem` — the private key.

   If you do not have a certificate, use the plaintext variant instead: point the nginx config mount in `docker-compose.yaml` at `config/nginx/nginx_no_ssl.conf`. With the no-SSL config the WebApp is served on ports 80/8501 instead of 443, and the `certs` volume is not needed.
4. Start the respective container `./compose.sh up nginx --build --force-recreate -d`, view logs with `./compose.sh logs nginx`

To **deactivate** basic auth (e.g. for debugging), comment out the two `auth_basic*` lines in `config/nginx/nginx.conf` and reload nginx:
```bash
docker compose exec nginx nginx -s reload      # or: ./compose.sh restart nginx
```

#### On the compute nodes (Slurm cluster)
1. Log into the cluster using the `kraken-read` user.
2. Copy the cluster run script `submit_slurm_job.sh` to the `software` location of the `slurm` runner
(`view.software` in the `runners:` block of `config/alphakraken.${ENV}.yaml`)
and adapt the `partition` (and optionally `nodelist`) directives.
For AlphaDIA, copy also `alphadia/run_alphadia.sh` there, keeping the subfolder, and make it executable.
These are the defaults: settings with a partition, node list or excluded nodes ("Resource parameters") override them per job.
Make sure to update also this file when deploying a new version of the AlphaKraken.
Keep it writable by operators only: anyone who can edit it can execute arbitrary code as the cluster user.

3. Set up AlphaDIA (see [below](#setup-alphadia-on-the-cluster)).

4. (optional) Once the [SSH connection](#setup-ssh-connection) is set up, unpause the `cluster_job_poller` DAG in the Airflow UI
(like all DAGs, it is paused when first deployed). It continuously collects the states of all Slurm jobs, so that the tasks waiting
for a job read its state from the DB instead of each querying the cluster.

### General note on how AlphaKraken gets to know the data

Each worker needs two 'views' on the raw and output data.

The first view ("pipeline node view") enables read/write access from the worker containers.
This is achieved by mounting on the pipeline node a specific network folder of the central file system (e.g. `\\pool-backup\pool-backup` or `\\pool-output\pool-output`)
using `cifs` mounts (wrapped by `mount.sh`) to a local target folder and then mapping this target folder to a worker container
in `docker-compose.yaml`, such that it can be accessed in a unified manner from within the containers (cf. the `AIRFLOW_CONTAINER_VIEW` view in `src/shared/paths/path_views.py`).

The second view ("runner view") is the location of the data on the central file system as seen from the compute nodes of the respective runner
which is required to set the paths for the analysis jobs correctly.
E.g. from a Slurm cluster, the output location could be seen under `/fs/pool/output`, whereas on a Windows compute node, the same location could be
references as "X:\pool-output" or "\\pool-output\pool-output".

For acquisition PCs, only the first type of view is required, as the compute nodes never see them directly.

The DB stores paths relative to these locations. The `display_paths` section of `config/alphakraken.${ENV}.yaml`
holds the absolute paths users see, which the WebApp and the REST API prepend for display (and show as upload
and software folders on the settings page).

The paths of the two views are configured in the `mounts` and `runners` sections of the same file (see comments in
`alphakraken.yaml.template` for details).

### Set up network bind mounts
All airflow components (api-server, scheduler, dag-processor and workers) need a bind mount to a folder on the central file system to read and write `airflow_logs`.
The workers need in addition bind mounts to the central file system for `backup` and for reading the `output` data of the analysis software,
and to the acquisition PCs.

This section describes the setup of the bind mounts via `/etc/fstab`, see [below](#alternative-non-persistent-mounts)
for an alternative.

IMPORTANT NOTE: it is absolutely crucial that the mounts are set correctly (as provided by the `config/alphakraken.${ENV}.yaml` file)
as the workers operate only on docker-internal paths and cannot verify the correctness of the mounts.

0. (on demand) Install the `cifs-utils` package (otherwise you might get errors like
`CIFS: VFS: cifs_mount failed w/return code = -13` or `mount(2)  system call failed: No route to host.`)
```bash
sudo apt install cifs-utils
```

1. Create folders `settings`, `output`, and `airflow_logs` in the desired location(s) on the central file system, e.g. under `/fs/pool/pool-alphakraken`.

2. Make sure `MOUNTS_PATH` in the `config/${ENV}.env` file is set correctly: `mount.sh` creates mounts below it and the
containers bind from it. Must be absolute in order to make the docker job engine and fstab mounting work properlt (can be relative in local test setups).

3. Create `fstab` entries for the `backup`, `output`, and `airflow_logs` folders, and all  instruments (here: `test1`).
This also protects the target folders against a lost mount (see [below](#protect-against-lost-mounts)):
```bash
./misc/setup/mount.sh backup fstab
./misc/setup/mount.sh output fstab
./misc/setup/mount.sh airflow_logs fstab
./misc/setup/mount.sh test1 fstab
```

4. Add the created entries to the `/etc/fstab` file and set the correct password for each entry.


Note: user `kraken-write` needs `read/write` access to the `backup` and the `output` folder on the central file system
(cf. [Required users](#required-users)).



#### Alternative: non-persistent mounts
You can also mount the folder manually, at the disadvantage that it needs to be re-done after a reboot. However,
this can be handy for debugging on initial setup.

1. Disable the automatic restart of the Docker service
([cf. here](https://docs.docker.com/engine/install/linux-postinstall/#configure-docker-to-start-on-boot-with-systemd))
```bash
sudo systemctl disable docker.service
sudo systemctl disable docker.socket
sudo systemctl disable containerd.service
```
This is required, as an automated restart without mounts would leave the system in an inconsitent state.

2. Set up all mounts for all instruments (`test1`, ..) and the other folders (you will be asked for passwords):
```bash
for entity in test1 backup output airflow_logs; do
  ./misc/setup/mount.sh $entity mount
done
```

If you need to remount one of the folders, pass the `umount` flag, e.g.
`./misc/setup/mount.sh output umount`.

3. Start the docker service
```bash
sudo systemctl start docker
```

#### Protect against lost mounts
Docker bind-mounts the host folder `${MOUNTS_PATH}/<mount_target>` into the containers.
If the network share is not mounted on the host when a container starts, Docker silently binds the empty local folder instead.
A worker would then e.g. copy raw files to the local disk instead of the central file system.

`mount.sh` configures the local folders to prevent this:
- It creates an empty `alphakraken_local_dir_sentinel` file in the target folder, which is hidden by the share while mounted.
The health check of the acquisition workers reports `mounted=False` if this file is visible.
- It makes the target folder immutable (`chattr +i`), so nothing can be written into it while the share is not mounted.

If a folder is set up without `mount.sh`, do this manually while it is not mounted:
`touch <folder>/alphakraken_local_dir_sentinel && sudo chattr +i <folder>` (undo with `sudo chattr -i <folder>`).

Note: a running container keeps its own reference to a share. Unmounting or remounting a share on the host
is not visible inside running containers (they keep using the old mount), so restart the affected workers after remounting.

#### Backup file system cutover
When the backup file system changes, the FileRemover needs to verify older files against the previous backup.
This is supported, but needs code changes:
1. mount the previous backup file system to `${MOUNTS_PATH}/backup_previous`.
2. In `docker-compose.yaml`, uncomment the `backup_previous` volume of `airflow-worker-file-remover`.
3. Uncomment and activate the respective code in `remover_impl.py:_is_file_on_backup()`, rebuild the file-remover image, and restart the FileRemover worker.
Once the previous backup is not needed anymore, revert these steps.


### Setup SSH connection
At least one connection is required to interact with the Slurm cluster.

1. Open the Airflow UI, navigate to "Admin" -> "Connections" and click the "+" button.
2. Fill in the following fields:
    - Connection Id: `cluster_ssh_connection_1`
    - Conn Type: `SSH`
    - Host: `<cluster_head_node_ip>`  # the IP address of a cluster head node, in this case `<cluster_head_node>`
    - Username: `<user name of user kraken-read>`
    - Password: `<password of user kraken-read>`
    - Extra: `{"host_key": "<key type> <key>"}`  # the output of `ssh-keyscan -t ed25519 <host>` minus the host name.
      Without it the connection is refused: there is no `known_hosts` file in the containers.
      `{"no_host_key_check": true}` disables the verification.
3. (optional) Click "Test" to verify the connection.
4. Click "Save".
Note: make sure to use the `kraken-read` user with read-only access to the `backup` folder on the central file system.

A runner uses the connections `<ssh_connection_id_prefix>_1`, `<ssh_connection_id_prefix>_2`, ... cycling through them on
retries. Numbering must start at 1 and have no gaps: connections after a gap are silently ignored.


### Setup required pools
Pools are used to limit the number of parallel tasks for certain operations, Variables steer the behavior of the
whole pipeline (cf. [maintenance.md](maintenance.md#airflow-variables)). Both need to be created once.

Create them with defaults using
```bash
./misc/setup/bootstrap_airflow.sh
```
The script only adds what is missing, so it is safe to re-run.
Pass `--init` to initialize the airflow database beforehand. Afterwards, review the values in the Airflow UI
under "Admin" -> "Pools" and "Admin" -> "Variables": the defaults are deliberately conservative, e.g.
`min_free_space_gb=-1` disables the purging of files from the acquisition PCs.

Alternatively, create them manually in the Airflow UI, one for each entry in `common/constants.py:Pools`
and `common/keys.py:AirflowVars`.

### Setup AlphaDIA on the cluster
For details on how to install AlphaDIA on the Slurm cluster, follow the AlphaDIA
[Readme](https://github.com/MannLabs/alphadia/blob/main/docs/installation.md#slurm-cluster-installation).

In a nutshell, to install a certain version, e.g. `VERSION=1.7.0`:

1. Log in (make sure to use the same user as configured in the [SSH connection](#setup-ssh-connection)!)
```bash
ssh kraken-read@<cluster_head_node>
```
2. create a new conda environment and activate it
```bash
conda create --name alphadia-${VERSION} python=3.13 -y && conda activate alphadia-${VERSION}
```
3. Install desired version
```bash
pip install "alphadia[stable]==${VERSION}"
```
Make sure the environment is named `alphadia-${VERSION}`, as this is the scheme that is expected by the module starting
the AlphaDIA jobs.
Also, don't forget to install `mono` (cf. AlphaDIA Readme).

### Setup a custom software on the cluster
Any software with a CLI can be used as analysis software. `submit_slurm_job.sh` runs every software type as
```
<software location>/<software> <config_params>
```
where `<software location>` is the runner's `view.software` (`runners:` block in `config/alphakraken.${ENV}.yaml`),
and `software` and `config_params` come from the settings entry (the WebApp lists the available `{{PLACEHOLDER}}`s).

Your job as an operator is to provide the executable in the `software` location. Anything that is not a single
binary needs a wrapper script there. Example for the MSQC-extractor (`src/msqc-extractor/`, whose CLI is
`main.py <raw_file_path> <output_path> <num_threads>`), assuming `<software location>` is `/fs/home/kraken-read/software`:

1. Copy the `msqc-extractor` folder to `/fs/home/kraken-read/software/alphakraken/`.

2. Create the environment
```bash
conda create --name msqc-extractor python=3.13 -y
conda run -n msqc-extractor pip install -r /fs/home/kraken-read/software/alphakraken/msqc-extractor/requirements.txt
```

3. Copy the wrapper `misc/software/run_msqc.sh` to `/fs/home/kraken-read/software/`, `chmod +x` it and
adapt `SOFTWARE_DIR` and `CONDA_ENV` in it, if they differ from the above.

4. In the WebApp, create a settings entry with software type `msqc`, metrics type `msqc`,
`software` set to `run_msqc.sh` and empty `config_params`: the wrapper reads the environment variables
`RAW_FILE_PATH`, `OUTPUT_PATH` and `NUM_THREADS` that are set for every job.

The MSQC-extractor is a good first analysis software to configure on a new deployment: it needs no spectral library, fasta or config file,
and its resource defaults are small (cf. `src/shared/keys.py:SOFTWARE_TYPE_TO_DEFAULT_RESOURCE_PARAMS`), so a failing job points at
the connection to the compute nodes rather than at the analysis.

For a runner with the `docker` engine, `software` is an image name instead, see [below](#single-machine-deployment-without-compute-nodes).
The `docker`, `simple_ssh` and `pueue_ssh` engines accept software type `custom` only.
If AlphaKraken has no metrics calculation for your software, let it report its own metrics, see
[below](#metrics-reported-by-the-analysis-software).

### Single-machine deployment without compute nodes
For deployments without compute nodes, analysis jobs can be run in Docker containers on a
pipeline node, using a runner with the `docker` engine (`runners:` block in `config/alphakraken.${ENV}.yaml`,
cf. `src/pipeline/lib/jobs/docker_job_handler.py`).
Currently the MSQC-extractor (`src/msqc-extractor/`) is available for this.

0. The engine needs the optional requirements in `src/pipeline/requirements_docker_job_engine.txt`, which
the airflow image does not install unless the build argument `INSTALL_DOCKER_ENGINE=true`. Set it in
`config/${ENV}.env` and rebuild the airflow image (e.g. `./compose.sh up --build ...`).
1. Build the image on the pipeline node that runs the workers. The name is free to choose, it just has to
match the `software` field of the settings that use the image (see below):
```bash
docker build -t alphakraken-msqc src/msqc-extractor
```
2. On Linux hosts, allow the workers to talk to the docker daemon: set `DOCKER_GID` in `config/${ENV}.env`
to the group id of the docker socket:
```bash
stat -c '%g' /var/run/docker.sock
```
On Docker Desktop (macOS/Windows) this is not needed: the socket appears as `root:root` inside the
container, so the default `DOCKER_GID=0` already grants access.
Note that the docker socket is mounted into the workers that start the analysis jobs, which is equivalent to root access on
the pipeline node. This is acceptable for a single-machine deployment, but it should not be enabled on a production setup with several pipeline nodes.
3. Make sure `MOUNTS_PATH` in `config/${ENV}.env` is absolute: the docker daemon resolves the job containers'
bind mounts on the host and rejects relative sources.
4. In the WebApp, create a settings entry with
    - software type `custom` (the only type the `docker` engine is allowed for) and the metrics type
      you want, e.g. `msqc`,
    - runner `docker` (or any runner declared with the `docker` engine),
    - `software` set to the image name, e.g. `alphakraken-msqc`,
    - `config_params` set to the arguments for the image, with the usual placeholders, e.g.
      `{{RAW_FILE_PATH}} {{OUTPUT_PATH}} {{NUM_THREADS}}` for the msqc image. They may be left empty if the
      image's entrypoint reads the environment variables instead (the msqc image supports both).
   - memory and cpus are taken from the slurm settings

Notes:
- Images are never pulled: the image named in the `software` field must already be present on the
pipeline node running the workers, otherwise the job fails.
- Unlike Slurm, docker has no wall clock limit, so the `slurm_time` resource parameter is ignored and a
hanging container is monitored indefinitely.
- Containers are kept after they exited so that their logs and exit code can be read. Clean them up
occasionally with `docker container prune --filter label=alphakraken.job`.

### Compute node reachable via SSH
For a compute node without Slurm, use a runner with the `simple_ssh` engine.
The executable named in the `software` field is run directly on that compute node as a background process; its output goes to `job_log.txt` in the job's output folder,
its exit code to `.alphakraken_exit_code` next to it.

Prerequisites:
1. Airflow SSH connections to the compute node, named `<ssh_connection_id_prefix>_1`, `_2`, ... of the runner,
cf. [Setup SSH connection](#setup-ssh-connection). On Windows, the OpenSSH server is required; its default
shell may be `cmd.exe`, PowerShell or git-bash.
2. The `output` and `backup` folders mounted on the compute node at the paths given in the runner's `view`.
3. Settings entries on this runner use software type `custom`, with `software`
pointing to the executable as reachable from the compute node via the path configured in the `software` view.

Limitations:
   - no concurrency or resource control: the `slurm_*` resource parameters are ignored, and the number of
concurrent jobs is not limited.
- on Windows, the reported `time_elapsed` is always 0.

To smoke-test the setup before pointing it at real software, put `misc/software/run_dummy.sh` (executable,
`misc/software/run_dummy.cmd` on Windows) into the runner's `software` folder and use it as the `software` of
a settings entry: it logs the arguments, the environment and the mounted paths, sleeps, and writes a `metrics.csv`.
For the bare minimum, use `misc/software/hello_world.sh` instead (on Windows `hello_world.cmd`, with `hello_world.ps1`
next to it): it prints all variables available to the job and writes a `hello_world.log` into the output folder.


### Compute node with pueue reachable via SSH
Like `simple_ssh`, but jobs are queued with [pueue](https://github.com/Nukesor/pueue) instead of being started as
plain background processes.
This adds a queue per compute node with a configurable number of parallel jobs, a `PENDING` state, and reliable
process tracking, at the price of a daemon that has to run on the compute node.

Prerequisites:
1. Airflow SSH connections to the compute node, named `<ssh_connection_id_prefix>_1`, `_2`, ... of the runner,
cf. [Setup SSH connection](#setup-ssh-connection).
2. The folders of the runner's `view` mounted on the compute node at the given paths. `output` must be the same folder
the workers see as their output mount: the job runs in the folder the worker created there.
3. Settings entries on this runner use software type `custom`, with `software` pointing to the executable as reachable
from the compute node.
4. `pueue` and `pueued` 4.x from the [release page](https://github.com/Nukesor/pueue/releases), installed as
described in the [pueue docs](https://github.com/Nukesor/pueue#installation), plus:
   - Linux: put the binaries into `/usr/local/bin` to make them accessible in a non-interactive SSH session,
     adapt `ExecStart` in `pueued.service`, and run `sudo loginctl enable-linger $USER` so the user service survives logouts.
   - Windows: run `pueued` as a Windows service. It runs as the user logged in at the console, so that must be the
     runner's SSH user (auto-logon on a headless machine). Put the pueue folder on the *machine-wide* `PATH` and
     restart `sshd`, which hands its `PATH` to the SSH sessions:
     ```
     $pueueDir = "D:\kraken-test\software\pueue"   # folder where pueue.exe and pueued.exe live
     [Environment]::SetEnvironmentVariable("Path", [Environment]::GetEnvironmentVariable("Path", "Machine") + ";$pueueDir", "Machine")
     Restart-Service sshd
     ```

Verify from a pipeline node with `ssh <user>@<host> pueue status`.

Operation:
- `pueue parallel <n>` on the compute node sets its number of parallel jobs.
- Tasks are labeled with the raw file id, so `pueue status` shows which job is which.
- Finished tasks stay in pueue until `pueue clean`; a job whose task has been cleaned is reported as `UNKNOWN`.
- The `slurm_*` resource parameters are ignored, pueue limits parallelism only.

### Metrics reported by the analysis software
Independently of the software type and runner, the analysis software can report metrics itself
by writing a `metrics.csv` file into its output folder. AlphaKraken reads that file after the job finished and
stores its content together with the metrics it calculated itself, under the metrics type configured in
the settings. So an image configured with metrics type `msqc` produces `msqc__*` columns in the WebApp,
no matter whether AlphaKraken or the image itself computed the numbers.

The file is expected to have one header row with the metric names and one row with the values:
```
proteins,precursors,my_own_metric
8123,95012,0.42
```
If it has more than one row, only the first one is used. If a metric name is
both calculated by AlphaKraken and present in the file, the value from the file wins. In both cases a warning is logged in Airflow.

This is the only way to get metrics out of a software that AlphaKraken has no metrics calculation for, so it
does not require any code change: pick the metrics type that labels the metrics best, e.g. `custom` if
AlphaKraken calculates nothing at all for that software.

### Summary
The following files need to be edited to customize your deployment:
- `config/.env-airflow`: set the current user as the user within the airflow containers
- `config/.env-mongo`: set the MongoDB root password
- `config/${ENV}.env` (copy of `config/env.template`): set the environment variables for the basic wiring of components
- `config/alphakraken.${ENV}.yaml` (copy of `config/alphakraken.yaml.template`): set up the paths and add a configuration for each instrument
- `docker-compose.yaml`: add a worker for each instrument
- `misc/software/submit_slurm_job.sh` make a cluster-local copy and configure partition and nodelist; `misc/software/alphadia/run_alphadia.sh` goes to the subfolder `alphadia` next to it

### Deploying new code versions
These steps need to be done on all pipeline nodes.
Make sure the code is always consistent across all pipeline nodes!
0. If in doubt that something could break, create a backup copy of the `mongodb_data_${ENV}` and `airflowdb_data_${ENV}` folders (on the pipeline node that hosts the databases).
1. On each pipeline node, pull the most recent version of the code from the repository using `git pull`.
2. Check if there are any special changes to be done (e.g. updating `submit_slurm_job.sh` and `run_alphadia.sh` on the cluster,
new mounts, new environment variables, manual database interventions, ..) and apply them.
3. (when deploying workers) To avoid copying processes being interrupted, in the Airflow UI set the size of the `file_copy_pool` to 0 and wait until all `copy_raw_file` tasks are finished.
4. Stop all docker compose services that need to be updated across all pipeline nodes using the `./compose.sh --profile $PROFILE stop` command, once with `$PROFILE` set to `workers`,
and once to `infrastructure`.
5. Restart all docker compose services again, first the `workers` services, then the `infrastructure` services (with the `--build` flag).
6. Set the size of `file_copy_pool` to the number it was before.
7. Normal operation should be resumed after about 5 minutes. Depending on when they were shut down, some tasks
could be in an `error` state though. Check after a few hours if some files are stuck and resolve the issues with the Airflow UI.

## Alerting
The alerting server (`alerting` service) sends alerts to users and operators via [apprise](https://github.com/caronc/apprise) (e.g. to a Slack or MS Teams channel) in the following cases
- MongoDB or the WebApp is not reachable
- the last health status of an instrument, file system or job is stale or reports an error
- the free disk space of an instrument, a file system or the alerting host is low
- raw files pile up in a non-terminal status (e.g. "quanting"), or on an instrument
- no new raw file was acquired on an instrument for a while (only instruments in `instrument_stall_instrument_ids`)
- a raw file changed to `error` status, or its S3 upload failed
- the pump pressure of an instrument increases over a few raw files, or exceeds an absolute threshold
- the measurement queue of a user ended

Thresholds, destinations and cooldowns are configured in `config/alerts.yaml`, where alerts can also be disabled.

The pump pressure alerts need metrics of type `msqc`: they read `evosep_pump_hp_pressure_max` and
`gradient_length` from them. So the raw files must be processed with settings of that metrics type, e.g. the
MSQC-extractor (`src/msqc-extractor/`). A raw file without the pressure is ignored by both alerts; one without the
gradient length is not compared with others for an increase.

This component allows to detect issues early and to react before they become critical.
See the `alerting` folder for details.

## MongoDB User Management
AlphaKraken implements a role-based access control system for MongoDB with six user types:

1. `MONGO_USER_READWRITE`: Full read-write access to the database, used by Airflow workers that need to update file status
2. `MONGO_USER_READ`: Read-only access to all collections, used by no service; for read-only clients, e.g. a local MCP server
3. `MONGO_USER_WEBAPP`: Custom role with read access to all collections, but write access only to project, settings and user collections
4. `MONGO_USER_ALERTING`: Custom role with read access to all collections, but write access only to the `alert_issue` and
`alerting_active_instance` collections, used by the alerting server to record the issues it found and notified and to elect
the one instance that runs the checks
5. `MONGO_USER_REST_API`: Custom role with read access to all collections, but write access only to the `project`, `settings`
and `project_settings` collections, used by the REST API. Unlike the role of the WebApp, it cannot write users or alert suppressions.
6. `MONGO_USER_MCP`: The same role as `MONGO_USER_REST_API`, used by the hosted MCP server.

This separation follows the principle of least privilege, ensuring each component has only the permissions it needs.


## MCP Servers

### Use a hosted MCP server
To access the server that is spun up with the infrastructure, use the following configuration:
```json
  {
    "mcpServers": {
      "alphakraken": {
        "command": "npx",
        "args": ["mcp-remote", "https://<alphakraken_address>:8089/mcp"]
      }
    }
  }
```
where `<alphakraken_address>` is the address that nginx serves with TLS (cf. [URL redirect](#url-redirect)).
Without nginx, use `"http://<alphakraken_ip_address>:8089/mcp", "--allow-http"`, with the IP address of the pipeline node hosting
the Airflow infrastructure (api-server, scheduler): the connection is not encrypted then.

The service connects to MongoDB as `MONGO_USER_MCP` (cf. [MongoDB User Management](#mongodb-user-management)); a
database created before this user existed needs it set up, cf. the
[upgrade guide](upgrade_guides/upgrade_from_v0.13.0.md#mcp-server-new-mongodb-user-required).

The server offers what the [REST API](#rest-api) offers, with the same rules.
Admin actions (e.g. fallback project edits) are not supported through the MCP server.


#### API key of the MCP server
The keyed tools need the header `Authorization: Bearer <api_key>` with the value of `MCP_API_KEY`
(`config/<ENV>.env`, identical on every pipeline node running `mcp-server`); without it they answer `Invalid or missing API key`.
If `MCP_API_KEY` is not set, the write tools are not offered at all and `get_users` is always refused, i.e. the
server only reads.

With `mcp-remote` (the value is passed through `env`, as some clients mishandle a space in `args`):
```json
  {
    "mcpServers": {
      "alphakraken": {
        "command": "npx",
        "args": ["mcp-remote", "https://<alphakraken_address>:8089/mcp", "--header", "Authorization:${AUTH_HEADER}"],
        "env": {"AUTH_HEADER": "Bearer <api_key>"}
      }
    }
  }
```
Send the key only over the TLS port: over plain HTTP anyone on the network can read it.

### Run it locally
Set up a local MCP server using the following configuration:
```json
{
  "mcpServers": {
    "AlphaKraken": {
      "command": "docker",
      "args": [
        "run",
        "--rm",
        "-i",
        "--network", "host",
        "-e", "MONGO_PORT=<MONGO_PORT>",
        "-e", "MONGO_HOST=<MONGO_HOST>",
        "-e", "MONGO_USER=<MONGO_USER_READ>",
        "-e", "MONGO_PASSWORD=<MONGO_PASSWORD_READ>",
        "-e", "MCP_TRANSPORT=stdio",
        "-e", "ENV_NAME=<ENV_NAME>",
        "mannlabs/alphakraken-mcp-server:latest"
      ]
    }
  }
}
```
where the variables need to be set according to the `config/${ENV}.env` file.
A local server does not require the API key: what it may do is decided by its MongoDB user. It offers the write
tools only if `MCP_API_KEY` is set to any value (`-e MCP_API_KEY=...`), and they work only with a MongoDB user
that may write, e.g. `MONGO_USER_MCP`.
`MCP_TRANSPORT` can also be set to `streamable-http` to run the server in http mode (default port: 8089, override by `MCP_PORT`).

Alternatively, create the image yourself. First build the `alphakraken-mcp-server` container
```
docker build -t alphakraken-mcp-server -f src/mcp_server/Dockerfile .
```
and check if it start without errors
```bash
docker run -t alphakraken-mcp-server
```
Finally, substitute `mannlabs/alphakraken-mcp-server:latest` -> `alphakraken-mcp-server` in the above configuration.


## REST API
A REST API for programmatic access, available on port 8090: it reads raw files with metrics, projects, settings and the
status, and manages projects, settings and their assignments like the WebApp does (no admin operations).

- Interactive docs with all endpoints and request bodies: `http://<alphakraken_ip_address>:8090/docs`
- OpenAPI spec in JSON format, e.g. for generating client code: `http://<alphakraken_ip_address>:8090/openapi.json`.

Admin actions (e.g. fallback project edits) are not supported through the REST API.

The service is started automatically with the `local` and `infrastructure` profiles. It connects to MongoDB as
`MONGO_USER_REST_API` (cf. [MongoDB User Management](#mongodb-user-management)); a database created before version 0.2.0
needs this user set up, cf. the [upgrade guide](upgrade_guides/upgrade_from_v0.13.0.md#rest-api-new-mongodb-user-required).
See [nbs/rest_api_client_example.ipynb](../nbs/rest_api_client_example.ipynb) for usage examples of the reads and of the writes with the API key.

### API key
The writes and `GET /users/` need the header `X-API-Key` with the value of `REST_API_KEY` (`config/<ENV>.env`):
```bash
curl -X POST "http://<alphakraken_ip_address>:8090/projects/" -H "X-API-Key: <api_key>" -H "Content-Type: application/json" -d '{"project_id": "P1234", "name": "My project"}'
```
A missing or wrong key gives `401`. If `REST_API_KEY` is not set, every such request gives `401`, i.e. the API is read-only.
The key is needed in addition to the basic auth of nginx (cf. [URL redirect](#url-redirect)), as port 8090 is also published directly.
Generate one e.g. with `openssl rand -hex 32`.


## Automated MongoDB Database Backups

Optionally, you can set up automated backups of the MongoDB database using the provided backup script:

1. **Configure the backup mount**: Add an additional mount for backup storage to your docker-compose setup. The script expects backup storage at `/home/kraken-user/alphakraken/production/mounts/db_backups`.

2. **Configure the backup script**: Edit `misc/maintenance/backup_db.sh` and set the correct path for `MONGODB_FOLDER` to point to your MongoDB data directory (typically `mongodb_data_production` or similar).

3. **Set up automated backups** using cron:
   ```bash
   # Add to crontab (sudo crontab -e)
   0 0 * * * /path/to/alphakraken/misc/maintenance/backup_db.sh nightly    # Daily backup
   0 * * * * /path/to/alphakraken/misc/maintenance/backup_db.sh hourly     # Hourly backup
   ```

The script creates rotating daily backups (named by weekday) and maintains an hourly backup. All backup operations are logged to the backup directory.

### Restore a backup
To restore a backup, stop the MongoDB service and replace the contents of the MongoDB data directory with the contents of the desired backup folder. Then restart the MongoDB service.

## S3 Configuration (Optional)
AlphaKraken supports uploading raw files to a cloud storage with an AWS S3 interface as an alternative to local backup. When enabled, files are uploaded by the FileUploader DAG (`s3_uploader`) after the file is available on the central file system.

### Configuration

1. **Enable S3 in YAML config** (`config/alphakraken.${ENV}.yaml`):
```yaml
backup:
  backup_type: s3  # Change from 'local' to 's3'
  s3:
    region: eu-central-1
    bucket_prefix: alphakraken
```

2. **Configure AWS connection in Airflow UI**:
   - Navigate to "Admin" -> "Connections" -> "+" button
   - Connection Id: `aws_default`
   - Connection Type: `Amazon Web Services`
   - AWS Access Key ID: `<your_access_key>`
   - AWS Secret Access Key: `<your_secret_key>`
   - Click "Save"

   For S3-compatible services (e.g., custom endpoints):
   - Extra: `{"endpoint_url": "https://your-s3-endpoint.com"}`, e.g. `https://objectstore.hpccloud.mpcdf.mpg.de`

3. **Create S3 upload pool in Airflow UI**:
   - Navigate to "Admin" -> "Pools" -> "+" button
   - Pool Name: `s3_upload_pool`
   - Slots: `2` (max concurrent S3 uploads)
   - Click "Save"

4. **Deploy the FileUploader worker**:
   The S3 jobs run as a dedicated Celery workers. Start it using:
   ```bash
   ./compose.sh --profile s3 up --build -d
   ```

### How it works

- Files are organized in S3 by project and instrument: `{bucket_prefix}-{project_id}/{file_path}` or `{bucket_prefix}-{fallback_project_id}/{instrument_id}/{year_month}/{file_path}` (the latter if no project is defined)
- Upload happens in chunks with automatic multipart upload
- Upload integrity is verified using ETag comparison
- Upload status is tracked in the database (`backup_status` field: `UPLOAD_IN_PROGRESS`, `UPLOAD_DONE`, `UPLOAD_FAILED`)
- Failed uploads do not block file processing and can be retried manually
