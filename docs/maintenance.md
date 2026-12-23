
## A note on 'state', fallback & catchup
AlphaKraken is designed to be robust against interruptions, and built to be distributed easily across several pipeline nodes.
One main design principle is that all relevant state of AlphaKraken is stored in the MongoDB database.
Together with the raw files on the acquisition PCs and on the central file system, this defines the state of the pipeline.
All other pipeline components can, in principle, be shut down, restarted and/or deleted any time without loss of information,
in particular:

- The Airflow scheduler, dag-processor and api-server, and the WebApp can be restarted at any point.

- The Airflow workers can be restarted at any point, with a little caveat: if this happens while the `copy_file`
task is being run, the file copy operation can be interrupted mid-way. Once the worker is restarted, the task will
then report a hashsum mismatch, which needs to be resolved (e.g. using the `force_overwrite_for_raw_file_id` variable).

- The Airflow DB can in principle be deleted and rebuilt from scratch, as all information is stored in the MongoDB database.
Under certain circumstances, files will stay in non-final states, which can be detected easily in the WebApp.

### Fallback & catchup
Suppose a given AlphaKraken instance `A`, with a certain state in its `MongoDB`, becomes temporarily unavailable.
To continue operation, one a completely independent new instance `B` can be set up
(with the same configuration, mounts, settings),
which will take care of the raw file handling and analysis while `A` is down. As `B` would be starting from a completely
clean MongoDB instance, the comparison to past data will of course be limited.
Also, the `debug_max_file_age_in_hours` Airflow variable can be used to avoid re-processing older files
in case the acquisition directory contains many old files.
Note that, in order to allow `A` to pick up from where it stopped, the `file_move` task should be disabled on `B`
as the files in the acquisition directories are the entrypoint for the whole processing.

Once `A` is available again, shut down `B` and restart `A` with the Airflow variables `output_exists_mode=associate`
and `consider_old_files_acquired=True`. This will allow `A` to quickly recover by leveraging
- that most of the files are already present on the central file system and
- that most of the analysis is already done.

Note that during a catchup phase, it might be required to increase the number of scheduler instances and/or workers,
and to monitor the system closely.

## Airflow Variables
These variables are set in the Airflow UI under "Admin" -> "Variables". They steer the behavior of the whole pipeline,
so be careful when changing them. If in doubt, pause all DAGs that are not part of the current problem before changing them.

### consider_old_files_acquired (default: False)
If this is set to `True`, the acquisition monitor will use an additional check to decide whether acquisition is done:
it will compare the creation date of the currently monitored file with that of the youngest file.
If this is more than a certain threshold (currently 5 hours), the acquisition is considered done.
This is useful to speed up the `acquisition_handler` DAG in case there a many 'old' files,
e.g. when processing was halted for some time.

### force_overwrite_for_raw_file_id (default: None)
In case the `compute_checksum` or `file_copy` task is interrupted (e.g. manually) while a file is being
checksummed or copied, simply restarting it will not help, as the partially computed checksum or partially
copied file will not be overwritten due to a security mechanism.
In this case, set the `force_overwrite_for_raw_file_id` variable to the file _id_ (not: file _name_), i.e. including
potential collision flags, and restart the task. The overwrite protection
will be deactivated just for this file id and the task should succeed.
Existing backup files are not deleted but renamed to `<name>.<n>.alphakraken.bkp`.

To repair multiple files at once, either give a comma-separated list of file ids,
or set the variable to `INSTRUMENT_<instrument_id>` (e.g. `INSTRUMENT_test1`):
the overwrite protection is then deactivated for all files of that instrument.
Both forms can be mixed. As this affects all files of that instrument, reset the variable right after the repair.


### accept_missing_files_for_raw_file_id (default: None)
If a file of a raw file is not found while the `compute_checksum` or `file_copy` task runs
(e.g. because it was removed from the instrument), the task fails. Check the root cause first.
To repair, set the `accept_missing_files_for_raw_file_id` variable to the file _id_ and restart the failed task:
the raw file is then marked with status `disappeared` (also as instrument file status),
and downstream tasks are skipped. Note that this acts on any file-not-found error in these tasks,
including ones on the backup side.

The value format is the same as for `force_overwrite_for_raw_file_id`. Reset the variable right after the repair.


### output_exists_mode (default: raise)
Convenience switch to avoid manual handling of output files
in case something went wrong with the analysis job.

If set to `raise`, processing of the file will stop in case the output folder exists.
An empty output folder is ignored on automatic retries of the `submit_job` task, but not after a manual restart.
If set to `associate`, the system will try to read off the Slurm job id from the existing AlphaDIA `log.txt`
(from the first line containing "slurm_job_id: ", taking the first word after that)
and associate the current task to the slurm job with that id.
If set to `add`, the system creates a new output folder with a `.run2` suffix (or `.run3`, `.run4`, etc.) and starts a new job there.
This happens in the `prepare_job` task: restart that one, not `submit_job`.

Recommended setting in production: 'raise' (default)



### min_free_space_gb (default: -1)
If set to a positive number (unit: GB), the FileRemover (`file_remover`) will purge files (oldest first) from the
`Backup` folder of the acquisition directory until the free space is above this threshold.
The value of `min_file_age_to_remove_in_days` (see below) is taken into account when
selecting files to purge.
Can be overruled per instrument by setting the `min_free_space_gb` variable in the `alphakraken.yaml` file.

Recommended setting in production: `300` (big enough to avoid running out of space over a weekend
(in the worst case scenario that the FileRemover stops running on Friday).

### min_file_age_to_remove_in_days (default: 14)
The minimum file age in days for files to be purged by the FileRemover.

Recommended setting in production: `14` (default)


### debug_max_file_age_in_hours (default: -1)
If set, files that are older will not be processed by the AcquisitionHandler, i.e. neither copied to the central file system nor analyzed.
They will nevertheless be added to the DB, with status="ignored".
Needs to be a valid float, "-1" to deactivate.

Recommended setting in production: -1 (default)


## Troubleshooting

### Problem: worker does not start

A worker fails to start up with the error
```
Error response from daemon: Mounts denied:
The path /home/kraken-user/alphakraken/sandbox/mounts/.... is not shared from the host and is not known to Docker.
```

#### Solution
Check that the mounting has been done correctly. If the acquisition PC is currently unavailable,
you can either ignore the error or temporarily comment out the corresponding worker definition in `docker-compose.yaml`.
Once the acquisition PC is available again, uncomment the worker definition and restart the container.

Sometimes, substituting `--build` with `--build --force-recreate` in the `docker compose` command helps
resolve mounting problems.


### Problem: a lot of tasks are in the 'scheduled' state
This can be seen in the Airflow UI -> Admin -> Pools.
If "Scheduled Slots" is large, but "Running Slots" reasonable small (less than 32 per scheduler)
then it might help to give the scheduler a fresh start on the pipeline node hosting the infrastructure:
```bash
./compose.sh up airflow-scheduler --build --force-recreate -d
```

### Problem: a `copy_raw_file` task is stuck
Symptom: the `copy_raw_file` task gets stuck when checking whether the file
is already present on the central file system. In addition, `ls` from the
pipeline node hosting the worker on the `backup` folder containing the file does not
return (from a compute node, it does).

#### Solution
Most likely, this is because the file copying got interrupted, e.g. due to manual restart of the worker.
To resolve, move the file from the `backup` folder and restart the `copy_raw_file` task.


### Problem: Tasks fail with "task instance .. finished with state failed"
More specific, the Airflow logs show
`ERROR - The executor reported that the task instance <TaskInstance: instrument_watcher.test1.wait_for_raw_file_creation ...> finished with state failed, but the task instance's state attribute is queued.`

#### Solution
Most likely, the code that the task should run is broken (e.g. due to an import or configuration error). Look at the
respective worker's container logs to find out the root cause.


## Useful commands

### Some useful MongoDB commands
`init-mongo.sh` runs only when the database is created. Do not re-run it to apply a change: creating the existing users and
roles again fails. Instead, log into the DB (see below), select the DB with `use krakendb` and run only the new or changed
statements, e.g. `db.grantPrivilegesToRole(..)` for a changed role.

Log into the DB as admin user:
```
./compose.sh exec mongodb-service mongosh -u <MONGO_INITDB_ROOT_USERNAME> -p <MONGO_INITDB_ROOT_PASSWORD>
```
using the credentials from `config/.env-mongo`.


Query to find all files for a given instrument with a given status that are younger than a given date
```
{ $and: [{status:"error"}, {instrument_id:"test1"}, {created_at_: {$gte: new ISODate("2024-06-27")}}]}
```

### Some useful Docker commands

See state of containers
```bash
docker ps
```

See state of mounts
```bash
df -h
```

Instead of interacting with multiple services (by using `--profile`), you can also interact only with individual services,
e.g.
```bash
./compose.sh up airflow-worker-test1 --build -d
./compose.sh down airflow-worker-test1
```

If you encounter problems with mounting or any sorts of caching issues, try to replace
`--build` with `--build --force-recreate`.

Bring down all containers
```
./compose.sh --profile "*" down
```

Sometimes, a container would refuse to stop ("Error while Stopping"):
to force kill it, get its `ID` from the above command and kill it manually
```bash
ID=<ID of container, e.g. 8fb6a5985>
sudo kill -9 $(ps ax | grep $ID | grep -v grep | awk '{print $1}')
```

Watch logs for a given service (don't confuse with the Airflow logs)
```bash
./compose.sh logs airflow-worker-test1 -f
```

Start bash in a given service container
```bash
./compose.sh exec airflow-worker-test1 bash
```

Clean up all containers, volumes, and images
```bash
./compose.sh down --volumes  --remove-orphans --rmi
```

As a last resort, try restarting Docker (this will kill all running containers!)
```
systemctl restart docker
```
or the whole machine:
```
sudo reboot now
```

#### Drain a worker
This will stop the worker from taking up new tasks, but will not kill the currently running ones.
This is useful to give a worker a fresh start without interrupting ongoing processing.
```bash
docker update --restart=no $ID
docker kill --signal=SIGTERM $ID
```
(cf, above for how to get the container ID). In the Airflow logs, you should see a message like
`worker: Warm shutdown (MainProcess)`.

Once all tasks are finished (hint: find them with e.g. `ps aux | grep airflow-worker-test1 |  grep task`), it will stop.
To start it again, simply restart the container with the usual `./compose.sh ..` command.


## Airflow maintenance

### Cleaning up the Airflow DB

Over time, the Airflow metadata DB accumulates DAG runs, task instances, and event logs that are no longer needed.
The `airflow db clean` command (run inside an Airflow container) archives rows older than a given timestamp, which can then be exported and dropped
(cf. [Airflow docs](https://airflow.apache.org/docs/apache-airflow/stable/howto/usage-cli.html#purge-history-from-metadata-database))

Note: this is a destructive operation! If in doubt, create a backup copy Airflow DB (i.e. the `airflowdb_local_data` folder).

First, run the airflow-cli
```bash
./compose.sh run --build airflow-cli bash
```
Then execute the following to export and remove the db entries
```bash
airflow db clean --dry-run --clean-before-timestamp '2025-01-01 00:00:00+00:00'
```
Verify the output, then re-run without `--dry-run`.
Next, run
```bash
mkdir -p /opt/airflow/logs/db_export/2025
airflow db export-archived --output-path /opt/airflow/logs/db_export/2025
airflow db drop-archived
```


After this the space needs to be reclaimed (execute on the pipeline node that runs the `postgres-service`):
```bash
./compose.sh exec postgres-service psql -U airflow -d airflow
# then execute
VACUUM FULL;
```

### Cleaning up the logs

#### Airflow logs
Airflow writes task logs to disk under `dag_id=<name>/run_id=<id>/` directories. Over time these accumulate and consume significant disk space.
The `archive_airflow_logs.sh` script compresses all run directories for a given DAG and month into a single `.tar.gz` file, and can optionally delete the originals after archiving.

First, go to the folder containing the Airflow Logs, e.g. `cd /fs/pool-2/airflow_logs`
Then use the `misc/maintenance/archive_airflow_logs.sh` script to move dedicated folders to an archive (see the help message there).
Note: this is a destructive operation!

Alternatively, delete the logs manually: `rm -rf /fs/pool-2/airflow_logs/dag_id\=*/run_id\=*__2025-12*`


### Upgrading Airflow
Every once in a while, the Airflow version should be updated.

1. Create a backup copy of the `mongodb_data_${ENV}` and `airflowdb_data_${ENV}` folders (on the pipeline node that hosts the databases).
2. Locate the current version in the Airflow Dockerfile, line `ARG AIRFLOW_VERSION=3.4.1`
3. Check for breaking changes between the current and the new version [here](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html)
and adapt the code if necessary.
4. Search and replace the old version string (e.g. `3.3.2`) with the new version throughout the code.
5. Shutdown all workers and infrastructure (up to the databases), generally following the instructions on how to deploy new code versions [here](deployment.md#deploying-new-code-versions).
6. Migrate the Airflow DB: `./compose.sh run airflow-cli db migrate`
7. Spin up workers and infrastructure again.
