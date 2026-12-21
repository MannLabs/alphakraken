# Self-contained AlphaKraken demo

Runs the whole pipeline on a single Linux or macOS host. A feeder script simulates an instrument acquiring one Thermo `.raw` file about every
3 minutes, the `docker` job engine runs the [msqc-extractor](../../src/msqc-extractor) in a container, and
all four components are served behind one nginx under a single path prefix.

## Prerequisites

- A Linux/macOS host with docker, at least 16 GB RAM and 4 CPU cores.

Optional:
- python environment with `alphabase` installed on the host, for the automated raw file download only.


## Starting the demo

1. Clone the repository. All commands below are run from its root folder:
```bash
git clone https://github.com/MannLabs/alphakraken.git && cd alphakraken
```
2. Get the raw files, either with the download script:
```bash
NUM_FILES=12 python misc/demo/download_raw_files.py     # max. 12 files from MPIB datashare (7.3 GB in total); adapt NUM_FILES as you like
```
or manually: download them from https://datashare.biochem.mpg.de/s/XHPBc9nRAo2Wfd2 and put the
`.raw` files directly into `misc/demo/raw_files/` (create the folder if missing, no subfolders).
Any Thermo `.raw` file works; the feeder adds the project token and a timestamp to the name.
3. Start the demo stack and seed the project:
```bash
misc/demo/setup_demo.sh
```
Depending on whether your user is in the `docker` group, you may need to prepend `sudo` to the command.

`setup_demo.sh` renders the configuration, builds the images, starts the stack, configures Airflow
(pool, unpausing the demo DAGs), seeds the project and settings, and prints
the URLs. It might take some minutes to complete. It is safe to re-run.

When the setup is done, open the shown link `http://localhost/alphakraken/demo`.

Then start the feeder that simulates an instrument:
```bash
nohup misc/demo/feed_instrument.sh > misc/demo/.state/feeder.log 2>&1 &
```


## URLs

| component | URL |
| --- | --- |
| landing page | http://localhost/alphakraken/demo (links to the others, with credentials) |
| webapp | http://localhost/alphakraken/ |
| Airflow UI | http://localhost/alphakraken/airflow/ (`airflow` / `airflow`) |
| MCP server | http://localhost/alphakraken/mcp |
| REST API | http://localhost/alphakraken/api/docs |

For other hosts, TLS and a UUID prefix, cf. [Advanced hosting](#advanced-hosting).

## What to expect

The feeder copies the next raw file into `mounts/instruments/demo1/` every 172 seconds, appending
the project token and a timestamp to the name. Per file:

1. `instrument_watcher.demo1` picks it up and starts `acquisition_handler.demo1`.
2. Monitoring finishes when the **next** file appears — an acquisition counts as done once exactly
   one new file shows up (cf. `AcquisitionMonitor`). The feeder interval therefore paces the whole
   pipeline, and this is why the feeder cycles forever instead of stopping.
3. The file is checksummed and copied to `mounts/backup/demo1/<year_month>/`.
4. `acquisition_processor.demo1` starts a `kraken-demo_msqc-v1-<raw file>` container that writes
   `msqc_results.tsv`, `msqc_tic.tsv` and `log.txt` to
   `mounts/output/ADIAMA/out_<raw file>/demo_msqc_v1/`.
5. Metrics appear in the webapp, the REST API and the MCP server.

The feeder adds `ADIAMA` as an underscore-separated token to the file names, which is what
associates them with the seeded project of that name.

## Housekeeping

`prune_demo_data.sh` keeps only the newest `KEEP_LAST=2` raw files in the pool backup, the quanting
output and the instrument backup folder — roughly 10 GB on disk, regardless of how long the demo
runs. It is safe to run at any time: keeping the newest two covers whatever is in flight, so it
cannot race the pipeline. **MongoDB is not touched**, so the metrics history in the webapp keeps
growing while the disk usage stays flat.

The pool backup additionally keeps every file that the instrument backup folder still holds, so it
lags one prune cycle behind and can carry a few GB more than `KEEP_LAST` suggests. This keeps the
pool copy from vanishing while the instrument copy is still there, which is the order the remover
expects.

Without the cron job, `mounts/{backup,output}` grow by roughly 500 runs per day. Check with
`du -sh misc/demo/mounts/*`.

As a backstop, the feeder skips an acquisition when less than `REQUIRED_SPACE_PERCENT=220` of the
source file size is free on the instrument mount — twice the file size, for the raw file and its
pool backup copy, plus 10% headroom. It retries the same file at the next interval, so a full disk
pauses the demo instead of breaking it.

Airflow logs under `mounts/airflow_logs` are not pruned (see `misc/maintenance/archive_airflow_logs.sh`).


## Compose

The demo's services and overrides live in `misc/demo/docker-compose.demo.yaml`, not in the main
`docker-compose.yaml`. Use `misc/demo/compose_demo.sh` instead of `compose.sh` for every compose
command on the demo, e.g. `misc/demo/compose_demo.sh --profile demo ps`: it adds that file and
sets `ENV=demo`. Needs Docker Compose 2.24 or newer.

## Stopping and resetting

```bash
pkill -f feed_instrument.sh
misc/demo/compose_demo.sh --profile demo down
```

Full reset, which also drops the accumulated history:

```bash
pkill -f feed_instrument.sh
misc/demo/compose_demo.sh --profile demo down -v
sudo rm -rf misc/demo/mounts mongodb_data_demo airflowdb_data_demo
misc/demo/setup_demo.sh
```

## Known limitations

- **Only twelve source files exist**, and cycling re-feeds the same bytes, so every metric repeats
  with a period of twelve: the QC trend plots are a flat sawtooth, not realistic instrument drift.
  Add more varied `.raw` files to `misc/demo/raw_files/` to fix that.

## Advanced hosting

By default the demo is served at `http://localhost`, for a browser on the same machine. To serve it
to others, set the host name and switch on TLS:

```bash
DEMO_HOST=my-host.example.org DEMO_SCHEME=https misc/demo/setup_demo.sh
```
Before that, replace the default path prefix `alphakraken` by a UUID:
```bash
mkdir -p misc/demo/.state && uuidgen | tr '[:upper:]' '[:lower:]' > misc/demo/.state/uuid
```
`setup_demo.sh` uses the content of that file as prefix whenever it exists.

`DEMO_HOST` has to be the name the browser uses, because Airflow generates absolute URLs from it;
re-run `setup_demo.sh` if it changes. This requires a certificate in `certs/` (`fullchain.pem` +
  `privkey.pem`) valid for the demo host.

With `UUID=alphakraken`, or the content of `misc/demo/.state/uuid` if that file exists:

| component | URL |
| --- | --- |
| landing page | `$DEMO_SCHEME://$DEMO_HOST/$UUID/demo` (links to the others, with credentials) |
| webapp | `$DEMO_SCHEME://$DEMO_HOST/$UUID/` |
| Airflow UI | `$DEMO_SCHEME://$DEMO_HOST/$UUID/airflow/` (`airflow` / `airflow`) |
| MCP server | `$DEMO_SCHEME://$DEMO_HOST/$UUID/mcp` |
| REST API | `$DEMO_SCHEME://$DEMO_HOST/$UUID/api/docs` |

Anything outside the prefix gets a 404. There is no basic auth: with the default prefix the demo
is open to everyone who can reach the host. A UUID prefix
is then the only barrier; treat it as a share link, not as a secret — it shows up in nginx logs and
browser history.


For extended demo runtime, install the pruner that regularly cleans the "backup" folder of the demo data:
```
crontab -e   # 0 * * * * <repo>/misc/demo/prune_demo_data.sh >> <repo>/misc/demo/.state/prune.log 2>&1
```
