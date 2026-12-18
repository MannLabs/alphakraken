---
name: deploying-alphakraken
description: Plans a first sandbox or production AlphaKraken deployment on custom infrastructure as a walking skeleton — one instrument, no optional components — with checkpoints at file discovery, backup, and the first cluster job. Interviews the operator about available machines, compute, storage and instruments, edits the config files accordingly, and writes a phased DEPLOYMENT_CHECKLIST.md grouped per machine, with the exact commands to run and a success check after each one. Use when setting up AlphaKraken on new hardware ("how do I deploy this on our machines", "set up AlphaKraken here", "deploy to our cluster"). Not for local development (see docs/development.md) and not for day-2 ops (see docs/instruments.md, docs/maintenance.md).
---

# Deploying AlphaKraken on custom infrastructure

`docs/deployment.md` is the source of truth. This skill does not repeat it — it decides **which**
of its steps apply to *this* operator's infrastructure, in **which order**, on **which machine**,
and **how to tell each step worked**.

"Machine" here always means a *pipeline node* of the docs: a PC, VM or cloud instance that runs
AlphaKraken containers. Machines that run analysis jobs are *compute nodes*, the PC at an
instrument is the *acquisition PC* (cf. `docs/terminology.md`).

Scope: `sandbox` and `production` only. A `local` setup is development, not deployment — point at
`docs/development.md#local-testing` and stop.

## Rules

1. **Walking skeleton first.** Plan the smallest end-to-end pipeline that can process one file,
   then grow it. Never plan the full installation in one pass — see *Phase plan*.
2. **Link, never restate.** A checklist item is one imperative line + the machine + the command or
   file + a link `docs/deployment.md#anchor`. If you find yourself explaining *how* a documented
   step works, delete the explanation and link instead.
3. **Every action gets a check.** No item is done because a command exited 0. Give the observable
   proof as an indented `Check:` line — see *Standard checks* below.
4. **Commands are quoted verbatim** in the checklist (`./compose.sh …`, `./misc/setup/mount.sh …`,
   `docker build …`), so the operator can copy-paste. Substitute their real `ENV`, addresses,
   instrument ids and profiles — no placeholders they have to resolve themselves.
5. **You edit config; the operator runs commands.** You may create `config/${ENV}.env` and
   `config/alphakraken.${ENV}.yaml` from `config/env.template` and `config/alphakraken.yaml.template`,
   and edit them, `config/alerts.yaml`, `config/timings.yaml`, `config/software.yaml`, `config/.env-airflow`, `config/.env-mongo`, `docker-compose.yaml`,
   `config/nginx/nginx.conf`, `config/nginx/nginx_no_ssl.conf`. You never run `compose.sh`, `mount.sh`, `docker`,
   `sudo`, or touch `/etc/fstab`.
6. **Passwords by environment.** `sandbox` holds no valuable data: set simple, obvious passwords
   yourself (e.g. `sandbox`) so the operator is not blocked, and say so. `production`: never invent
   one — write `SET_STRONG_PASSWORD_NO_SPECIAL_CHARS` and make filling it a checklist item.
   The template ships every password commented out (`#..._PASSWORD=<password>`): uncomment all of
   them, compose refuses to start otherwise. `AIRFLOW_JWT_SECRET` is a secret too, and must be
   identical on all machines.
   Constraints in `#additional-steps-required-for-initial-sandboxproduction-deployment`.
7. **Every cross-machine reference is an IP or an FQDN**, never a short name — see
   *Cross-machine references* below.
8. If an answer maps to no documented path, say so plainly instead of improvising a deployment.

## Step 1 — read

Read `docs/deployment.md` in full, `config/alphakraken.yaml.template` (the commented reference for
the yaml), `config/env.template` (in particular the `*_HOST` and `AIRFLOW_*` comments) and
`config/alerts.yaml`. Skim `README.md#system-requirements`. Do not start the interview before that.

## Step 2 — interview

Three `AskUserQuestion` batches, in this order. Skip any question already answered in the prompt.

**Batch A — topology**
- Target environment: `sandbox` or `production` (or a custom name, the templates fit any).
- Machine layout: one machine for everything / two (dbs + rest) / three or more
  (dbs, infrastructure, workers) / already-running instance, adding a machine. Ask for each
  machine's **IP address or FQDN**, not the short name it is known by.
- Which OS account owns the checkout and runs `compose.sh` on each machine — and whether Docker and
  `python3` are installed. `compose.sh` calls `docker compose` without `sudo`, so the account must
  be in the `docker` group. Reject `root`, see *Push back when*.
- Which **single** instrument to start with, and its vendor (thermo / bruker / sciex). Ask for the
  full list too, but only to plan phase 4 — the skeleton gets one.

**Batch B — compute and storage**
- Where analysis jobs run (compute nodes): Slurm cluster over SSH / containers on the worker host (`docker` engine)
  / a Linux or Windows machine over SSH (`simple_ssh`, or `pueue_ssh` for a queue) /
  nothing yet (discovery and backup only).
- Shared file system: CIFS shares reachable from the worker host / already mounted natively /
  none. Also: is it reachable from the compute side under a *different* path? (the "runner view").
- Raw file backup target: folder on the central file system (`local`) or S3.
- Which phase they want to reach now (see *Phase plan*), if the goal is a partial deployment.

**Batch C — accounts and what comes later** (multi-select where sensible)
- Two service accounts available (`kraken-write` with write access to backup, `kraken-read`
  read-only access to backup, cf. `#required-users`)? If only one exists, flag the least-privilege loss.
- Which of these are wanted **eventually**: nginx reverse proxy · Slack/Teams alerting · nightly
  MongoDB backups · S3 upload worker · webapp admin login (`ADMIN_PASSWORD_WEBAPP`) · writes via
  the REST API (`REST_API_KEY`) or the MCP server (`MCP_API_KEY`) — both services come with the
  `infrastructure` profile anyway, read-only without a key. None of them enter the skeleton —
  they are phase 6.
- If nginx: TLS and basic auth are two independent choices — ask for both (see *nginx* below).
  With TLS, ask whether a certificate exists already.

## Phase plan

The checklist is organised by phase, and each phase ends in one observable checkpoint. Do not let
the operator start a phase before the previous checkpoint holds.

| Phase | Content | Checkpoint |
|---|---|---|
| 0 | Prerequisites, accounts, per-host env wiring, config edits | `compose.sh ps` and the db ports answer from every machine |
| 1 | `dbs` → `infrastructure` → `workers` for **one** instrument, all its mounts. Unpause `instrument_watcher.<id>` only | **File discovery**: the watcher logs list real files and they appear in the webapp |
| 2 | Unpause `acquisition_handler.<id>` | **Backup**: a file is copied to the backup location and its checksum matches |
| 3 | The first analysis software: **MSQC-extractor**, then unpause `acquisition_processor.<id>` | **Compute reachable**: one job runs on the cluster and `msqc__*` metrics appear in the webapp |
| 4 | AlphaDIA (or the real analysis software), then the remaining instruments | metrics for the real software; each new instrument reaches checkpoint 2 |
| 5 | File mover, then file remover — the write operations on the instruments | files move, then old files are purged, with free space as expected |
| 6 | nginx, alerting, S3, db backups, anything else from Batch C | each component's own check |

**Why MSQC before AlphaDIA** (phase 3): it needs no spectral library, no fasta, no config file and
no `mono` — so a failure points at the connection, not at the analysis. It
exercises everything the wiring needs: the SSH connection, `submit_slurm_job.sh`, the runner view
paths, the central file system being visible from the compute node, the output write-back and metrics ingestion.
Recipe in `#setup-a-custom-software-on-the-cluster`; for a runner with the `docker` engine use
`#single-machine-deployment-without-compute-nodes` instead. On a `simple_ssh`/`pueue_ssh` runner, run
`misc/software/hello_world.sh` first (on Windows `hello_world.cmd`, with `hello_world.ps1` next to
it): it prints the job's variables and writes `hello_world.log` into the output folder. Then
`misc/software/run_dummy.sh` (`.cmd` on Windows), which also checks the paths and reports a metric.

### Partial deployments

Keep the phase order and drop what does not apply. Say explicitly in the checklist which phase the
plan stops at, and what is therefore *not* running yet.

- No cluster → phase 3 uses the `docker` engine instead, which is the documented msqc path.
- Discovery and backup only → stop after phase 2; leave `skip_processing: true` and say so.
- Adding a machine or an instrument to a running instance → phases 0, 1, 2 for that scope only.
- Instrument that must not be written to → its `file_move_delay_m: -1` and `min_free_space_gb: -1`
  stay set, and phase 5 is skipped for it, not postponed.

## Step 3 — decide

Map answers to steps. Always in the checklist:

| Step | Machine | Phase | Doc anchor |
|---|---|---|---|
| Install Docker + `python3`, clone repo at the same commit | every | 0 | `#setting-up-a-new-pipeline-node-workers-andor-infrastructure` |
| `echo -e "AIRFLOW_UID=$(id -u)" > config/.env-airflow` — per machine, never copied | every | 0 | same |
| `export ENV=<env>` in every shell that runs `compose.sh`/`mount.sh` | every | 0 | `#deployment` |
| `config/${ENV}.env` and `config/alphakraken.${ENV}.yaml` exist (copies of the templates, gitignored) with no `<placeholder>` left; `config/alerts.yaml`, `config/timings.yaml` and `config/software.yaml` present | every | 0 | `#additional-steps-required-for-initial-sandboxproduction-deployment` |
| `./misc/setup/bootstrap_airflow.sh --init` (once, ever — db init + Pools + Variables) | db host | 1 | `#one-time-initialization-of-airflow-infrastructure` |
| Review the bootstrapped Pools and Variables | UI | 1 | `#setup-required-pools` |

Conditional:

| Answer | Adds |
|---|---|
| one machine | `dbs`, then `infrastructure`, then `workers` profiles on that host; `*_HOST` and `AIRFLOW_APISERVER_HOST` may stay at the compose service names |
| ≥2 machines | per-host env wiring (see below); bring-up in dependency order (dbs → infrastructure → workers); NTP time sync (`#additional-steps-required-for-initial-sandboxproduction-deployment`) |
| CIFS shares | `sudo apt install cifs-utils`; `MOUNTS_PATH` **absolute**; create the mount targets first (`mount.sh` will not mount into a missing folder); one `./misc/setup/mount.sh <entity> fstab` per entity, pasted into `/etc/fstab` with passwords (`#set-up-network-bind-mounts`). `airflow_logs` on every machine that runs an airflow container; `backup`, `output` and the skeleton instrument on worker machines. All of them in phase 1 — a missing bind mount target is silently created as an empty local folder, so never defer one. `mount.sh` guards each target with a sentinel file and `chattr +i` (asks for `sudo`), `#protect-against-lost-mounts` |
| debugging / first try | offer `./misc/setup/mount.sh <entity> mount` instead (`#alternative-non-persistent-mounts`) |
| Slurm | `submit_slurm_job.sh` (and `alphadia/run_alphadia.sh` for AlphaDIA, executable) copied to the runner's `software` view, with adapted `partition`/`nodelist` (defaults: a settings entry can set partition, node list and excluded nodes per job), writable by operators only; Airflow connection `cluster_ssh_connection_1` — `<ssh_connection_id_prefix>_1`, `_2`, … no gaps (`#setup-ssh-connection`); `runners[].view` paths = *runner view* (phase 1); `misc/software/run_msqc.sh` in the `software` view (phase 3, `#setup-a-custom-software-on-the-cluster`); optionally unpause `cluster_job_poller`, it reduces the polling load on the cluster (phase 6); AlphaDIA env named `alphadia-<version>` + `mono` (phase 4) (`#on-the-compute-nodes-slurm-cluster`, `#setup-alphadia-on-the-cluster`) |
| `docker` engine | `INSTALL_DOCKER_ENGINE=true` + `DOCKER_GID`; `docker build -t alphakraken-msqc src/msqc-extractor`; no SSH connection needed; settings entry in the webapp with software type `custom` (`#single-machine-deployment-without-compute-nodes`) |
| `simple_ssh` / `pueue_ssh` | SSH connections `<prefix>_1`, …; the `view` folders mounted on that machine; software type `custom`; for pueue the `pueued` daemon (`#compute-node-reachable-via-ssh`, `#compute-node-with-pueue-reachable-via-ssh`) |
| no analysis yet | `skip_processing: true` per instrument in the yaml; stop after phase 2 |
| S3 backup | phase 6: `backup.backup_type: s3`, `aws_default` connection, `s3_upload_pool`, `./compose.sh --profile s3 up --build -d` (`#s3-configuration-optional`) |
| each further instrument | phase 4: yaml block + worker service in `docker-compose.yaml` + mount + unpause DAGs (`docs/instruments.md`) |
| nginx | phase 6: see *nginx: TLS and basic auth* below (`#url-redirect`) |
| alerting | phase 6: the apprise URLs in `general.notifications.*` of the yaml; thresholds, destinations and cooldowns in `config/alerts.yaml`, shared by all environments; `enabled: false` there switches a single alert off (`#alerting`) |
| admin login, API keys | phase 6: `ADMIN_PASSWORD_WEBAPP`, `REST_API_KEY`, `MCP_API_KEY` in `config/${ENV}.env` on the infrastructure machine (`#rest-api`, `#mcp-servers`) |
| db backups | phase 6: `misc/maintenance/backup_db.sh` path + cron (`#automated-mongodb-database-backups`) |

### Per-host env wiring

`config/${ENV}.env` is a **per-machine** file, not a shared one, and no longer in git: each machine
gets its own copy of `config/env.template`. Copying one machine's copy verbatim
to the others is the most common deployment bug: `MONGO_HOST=mongodb-service` resolves only inside
the compose network of the machine that actually runs the `dbs` profile.

Decide and state, per machine, in the checklist:
- `MONGO_HOST` / `POSTGRES_HOST` / `REDIS_HOST` — the db machine's address on every machine that
  does *not* run the `dbs` profile. Simplest correct choice: use that address on **all** machines;
  the service-name variant is valid only on the db machine itself. Comments in `config/env.template`.
- `AIRFLOW_APISERVER_HOST` / `AIRFLOW_APISERVER_PORT` — every task talks to the api-server, so on
  worker machines this is the infrastructure machine's address; `airflow-apiserver` only where the
  api-server runs.
- `AIRFLOW_BASE_URL` — the Airflow UI URL as typed into the browser; behind nginx its scheme, host
  and port, not the api-server's.
- `AIRFLOW_JWT_SECRET` and all users/passwords — identical on all machines. Compose interpolates
  the whole file, so every machine needs every variable, also the `MONGO_*` ones it does not use.
- `MOUNTS_PATH` — absolute, and may legitimately differ per machine. The template value contains
  `<env>`: `mount.sh` reads it literally and would mount below a folder of that name.
- `config/.env-airflow` — generated on each machine (`id -u` differs); never copy it.
- `config/.env-mongo` — needed only on the db machine.
- Ports — only meaningful on the machine that serves them.

Identical on all machines, and copied by hand as git no longer carries them:
`config/alphakraken.${ENV}.yaml`, `config/alerts.yaml`, `config/timings.yaml`, `config/software.yaml` (only if changed) and the edited
`docker-compose.yaml`. The yaml files are bind-mounted read-only into the containers: a change
needs a restart of the services, not a rebuild, and a missing file makes `compose.sh up` fail.

Every value that differs between machines gets its own checklist item under that machine, plus a
connectivity check.

### Cross-machine references: IP or FQDN only

Anything on one machine that names another machine gets an **IP address or a fully qualified
hostname** — never a short name, and never `localhost`. A short name resolves through the host's
own resolver and `/etc/hosts`, neither of which the containers inherit reliably: a name that works
in the operator's shell can fail inside the container, and a single-label name can also collide
with a compose service name. Ask for the IP or FQDN during the interview rather than accepting the
short name the operator naturally uses; if only a short name is available, use the IP.

Applies to every one of these:
- `MONGO_HOST` / `POSTGRES_HOST` / `REDIS_HOST` in `config/${ENV}.env`, on machines that do not run
  the `dbs` profile (the compose service names are the one legitimate exception, and only on the
  machine that runs them).
- `AIRFLOW_APISERVER_HOST` (same exception) and the host in `AIRFLOW_BASE_URL`.
- `mount_src` of every instrument and every central file system mount in `config/alphakraken.${ENV}.yaml`.
- `general.notifications.webapp_url` in the yaml — it goes into alerts that people click from
  elsewhere.
- The `server` lines in `config/nginx/nginx.conf` (the shipped file uses IPs) and the MCP/REST URLs handed
  to clients.
- The host in every `<ssh_connection_id_prefix>_<n>` Airflow connection.

`view` and `display_paths` entries are file paths, not host references — they are unaffected.

### nginx: TLS and basic auth

Two independent choices, four combinations. In every case, put the real addresses into the `server`
lines of the config you end up using, and start it **after** the upstreams exist — nginx resolves
them at startup. `config/nginx/.htpasswd` must exist before the first start (also with auth off, unless
its volume is removed too): docker would create it as a folder. `AIRFLOW_BASE_URL` follows the
choice: `https://<nginx host>:8080` with TLS, `http://…` without. Details in `#url-redirect`.

| TLS | Basic auth | What you do |
|---|---|---|
| yes | yes | `config/nginx/nginx.conf` unchanged (the shipped default); operator adds `certs/fullchain.pem` (leaf **plus** intermediates) + `certs/privkey.pem` and the three `htpasswd` users |
| no | yes | point the nginx config mount in `docker-compose.yaml` at `config/nginx/nginx_no_ssl.conf`; the `certs` volume is not needed; webapp on 80/8501 instead of 443 |
| yes | no | `config/nginx/nginx.conf` + certs, then comment out **both** `auth_basic` / `auth_basic_user_file` pairs (webapp and REST API) |
| no | no | `config/nginx/nginx_no_ssl.conf` with the same edit |

Two consequences to state, not discover later:
- **Admin actions do not depend on nginx.** They are unlocked by the webapp's own admin login,
  which exists only if `ADMIN_PASSWORD_WEBAPP` is set — with or without basic auth.
- Basic auth covers the **webapp and the REST API** only. Airflow (8080) has its own login. The MCP
  server (8089) has none: its reads are open to everyone who can reach the port, only its keyed
  tools need `MCP_API_KEY`. The `/_stcore/health` and `/health` exemptions must stay, or the alerting
  service's liveness probes break.

Push back on **no TLS and no auth in `production`**: the webapp and the REST API reads are then
open to everyone who can reach the port. Acceptable on `sandbox`, or behind a VPN the operator
confirms.

### No writes to the instrument before phase 5

Phases 1–4 must not modify anything on the acquisition PC. Per instrument in
`config/alphakraken.${ENV}.yaml`: `file_move_delay_m: -1` (no file moving) and
`min_free_space_gb: -1` (no file removing) — semantics in the yaml comments — and the
`file_mover.*` DAGs and the `file_remover` DAG stay paused. There is only one `file_remover` for
all instruments: once unpaused, `min_free_space_gb: -1` is the only thing that keeps it off an
instrument. Copying to backup (phase 2) only reads.

Carry phase 5 in the checklist as an explicit "not yet" item, so nobody assumes purging works.

### Push back when

- **`root` as the OS account** owning the checkout or running `compose.sh`. `AIRFLOW_UID` would be
  `0`, so every container writes root-owned files into the mounts and logs. Insist on an
  unprivileged account (the operator's own, or a dedicated `kraken` login) with docker access.
  Same for the CIFS accounts of the central file system: use the dedicated `kraken-read`/`kraken-write` service accounts,
  not a root or admin account (`#required-users`).
- **All instruments at once**, or AlphaDIA before a cluster job has ever run. Offer the phase plan
  and name what the shortcut costs: a failure then has a dozen possible causes instead of one.
- Slurm chosen but no shared file system reachable from both sides — the runner view cannot be
  resolved; this is not a supported deployment.
- A software type other than `custom` on a `docker`, `simple_ssh` or `pueue_ssh` runner — the
  settings entry is rejected.
- `docker` engine on a multi-machine production setup — mounting the docker socket into workers is
  root on the host (`#single-machine-deployment-without-compute-nodes`).
- Relative `MOUNTS_PATH` — breaks fstab lines and the docker job engine.
- One shared account instead of `kraken-read`/`kraken-write` — the `backup` folder loses its read-only
  guard.

## Step 4 — edit config

Make the edits from Rule 5, one file at a time, and list each in the checklist under
*Config already edited* so the operator reviews rather than repeats them. Everything that must be
edited is enumerated in `#summary` — check your edits against that list before moving on.

Configure **only the skeleton**: one instrument in the yaml, one worker service in
`docker-compose.yaml`, one runner — delete the template's other example runners, each SSH-based
one expects Airflow connections. Leave the later instruments and components for their phase, and
say in the checklist where they will be added.

`config/${ENV}.env` and `config/alphakraken.${ENV}.yaml` are gitignored: they hold the secrets, and
nothing but the operator carries them to the other machines. Flag what you edited that **is
tracked by git** (`config/.env-mongo`, `config/alerts.yaml`, `config/timings.yaml`, `config/software.yaml`, `docker-compose.yaml`, `config/nginx/*.conf`)
so a filled-in password is not committed and a conflict on the next `git pull` is no surprise.

## Step 5 — write `DEPLOYMENT_CHECKLIST.md`

Repo root. Gitignored — never commit it.

**Phase first, machine second.** One `##` section per phase, ending in its checkpoint; inside it,
one `###` group per machine, in the order the operator should work through them, each headed by the
machine's role. A step that genuinely applies everywhere goes in a group named `all machines`
(`both machines` for two). Never make the reader scan a mixed list to find out where they are
supposed to be sitting.

```markdown
# AlphaKraken deployment checklist
Generated <date> · ENV=<env> · <one-line summary of the setup>
Plan: walking skeleton on <instrument>, then <what phase 4-6 add>. Stops at phase <n>.

## Your setup — review before starting
<the tables from *Setup tables* below>
- [ ] Every row above confirmed correct.

## Config already edited
<one item per file, what changed, and what the operator still has to fill in>

## Phase 0 — prerequisites and wiring
### all machines
### <db-host>
...
> **Checkpoint 0:** <the observable proof>

## Phase 1 — skeleton up, file discovery on <instrument>
### <db-host> — central components
### <worker-host> — mounts
### <infra-host> — airflow infrastructure
### <worker-host> — workers
### any machine — Airflow UI
> **Checkpoint 1:** the `instrument_watcher.<instrument>` log lists real files and they appear in
> the webapp. Nothing has been written to the instrument.

## Phase 2 — backup
> **Checkpoint 2:** …
## Phase 3 — first cluster job (MSQC)
> **Checkpoint 3:** …
## Phase 4 — real analysis software, remaining instruments
## Phase 5 — file mover, then remover  (not yet — see above)
## Phase 6 — optional components
```

### Setup tables

Open the checklist with the collected data as tables, so the operator reviews it in one place
before touching anything. This is the cheapest possible moment to catch a wrong address, account
or path: `#set-up-network-bind-mounts` warns that the workers operate on docker-internal paths only
and cannot verify a mount is pointing where it should.

Fill every cell from the interview — never leave a `<placeholder>` or a guess in a table; if a
value is still unknown, write `TO BE PROVIDED` and add a checklist item for it. Omit a whole table
only if it would have a single trivial row.

**Machines**

| Role | Address (IP/FQDN) | OS account | Compose profiles | Checkout path | `MOUNTS_PATH` |
|---|---|---|---|---|---|

**Accounts** — one row per account the deployment uses, so duplicates and over-privileged reuse
become visible

| Account | Type | Used for | Access |
|---|---|---|---|

Cover: the OS login per machine, the CIFS write and read accounts of the central file system, the cluster SSH user, the
Airflow UI user, the six MongoDB users (`#mongodb-user-management`), the basic-auth users if nginx
is in scope, and the webapp admin password and API keys if wanted.

**Storage and mounts**

| Entity | `mount_src` (host view) | Mount target | Runner view | Display path | Access |
|---|---|---|---|---|---|

One row per `backup`, `output`, `airflow_logs`, `settings`, `software` and each instrument. Only
`backup`, `output`, `airflow_logs` and the instruments are mounted on the hosts; `settings` and
`software` exist in the runner view and `display_paths` only. Access is `ro`/`rw` as it will be in
`docker-compose.yaml`.

**Instruments**

| Id | Vendor type | Address | Share | Instrument account | Writes enabled |
|---|---|---|---|---|---|

`Writes enabled` is `no` until phase 5 — see *No writes to the instrument before phase 5*.

**Compute**

| Runner | Engine | SSH connection prefix | Software / image | Notes |
|---|---|---|---|---|

**Endpoints**

| Service | Machine | Port | Reachable via |
|---|---|---|---|

**Decisions** — the remaining scalars: `ENV`, backup type, phase the plan stops at, TLS and basic
auth, and which optional components are deferred to phase 6.

Item shape — action, then the proof, nothing more:

```markdown
- [ ] `sudo mount -a` — [docs](docs/deployment.md#set-up-network-bind-mounts)
  - Check: `ls <MOUNTS_PATH>/backup` lists the content of the central file system, `findmnt <MOUNTS_PATH>/backup` shows a `cifs` entry
```

Order strictly by dependency: `config/${ENV}.env` filled before `mount.sh` (it reads `MOUNTS_PATH`
from it, literally, placeholders included); mount targets exist before `mount.sh`;
mounts before the containers that bind them; `bootstrap_airflow.sh --init` before any airflow
container; api-server up before connections are created in the UI; workers before infrastructure
on restarts.

### Standard checks

Use these rather than inventing weaker ones:

| After | Check |
|---|---|
| creating a mount target | `ls -ld <target>` exists, owned by the deployment account |
| `mount.sh … fstab` + `sudo mount -a` | `ls <target>` shows the **remote** content (not empty, no `alphakraken_local_dir_sentinel`), `findmnt <target>` shows `cifs`. (`mount.sh <entity> mount` prints that listing itself.) |
| an instrument mount | the acquisition folder and its `Backup` folder are listed |
| filling `config/${ENV}.env` | `grep -n '<' config/${ENV}.env` finds no placeholder, no `#…_PASSWORD` line is left commented |
| filling `config/${ENV}.env` on a non-db machine | from that machine, each db port answers: `nc -z <db-ip-or-fqdn> 27017`, then `5432`, then `6379` |
| filling `config/${ENV}.env` on a worker machine | once the infrastructure is up: `nc -z <AIRFLOW_APISERVER_HOST> <AIRFLOW_APISERVER_PORT>` |
| editing `config/alphakraken.${ENV}.yaml`, `config/alerts.yaml`, `config/timings.yaml` or `config/software.yaml` | the same file on every machine (`md5sum`), and the affected services restarted |
| writing any cross-machine address | it is an IP or an FQDN, and it resolves **from inside a container**, not only in the shell: `docker run --rm busybox ping -c1 <address>` |
| `compose.sh … up` | `./compose.sh ps` — every service `healthy`/`running`, none restarting; `./compose.sh logs <svc>` free of errors |
| `dbs` profile | mongo logs show the six users created (`#mongodb-user-management`) |
| `bootstrap_airflow.sh --init` | Airflow UI → Admin → Pools and → Variables list the entries |
| `infrastructure` profile | Airflow UI, webapp, `:8090/health` (REST API) and `:8089/health` (MCP server) answer; no DAG import errors |
| `workers` profile | every expected worker container is `healthy` in `./compose.sh ps` (its health check pings the Celery worker) |
| the SSH connection | "Test" in the Airflow UI succeeds |
| unpausing `instrument_watcher.<id>` | its task log lists the real file names from the instrument; rows appear in the webapp |
| unpausing `acquisition_handler.<id>` | the file lands in the backup location, status reaches `done`, checksum matches |
| the first MSQC job | the slurm log and `job_log.txt` exist in the job's output folder and the exit code is 0; `msqc__*` columns are filled in the webapp |
| unpausing `file_mover.<id>` (phase 5) | a file moves to the instrument's `Backup` folder, and only then |
| unpausing `file_remover` (phase 5, one DAG for all instruments) | free space grows as expected on the instruments with a `min_free_space_gb`, the ones with `-1` are untouched |
| nginx | every URL answers on the ports of the config in use (443 vs. 80), basic auth prompts if enabled, `/_stcore/health` and `/health` answer without credentials; `./compose.sh logs nginx` clean |
| `ADMIN_PASSWORD_WEBAPP` | the webapp sidebar offers the admin login, and it unlocks the admin-only actions |
| alerting | provoke one alert (e.g. stop `mongodb-service` briefly) and see the notification arrive |

## Step 6 — hand over

Point at `docs/maintenance.md#troubleshooting` for failures. Then tell the operator, in two lines,
what you edited, where the checklist is, and which checkpoint to stop at before continuing.
