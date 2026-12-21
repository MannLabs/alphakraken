# Upgrade from v0.15.1

## Repository layout (required)
Folders were moved and renamed. `git pull` moves the tracked files; the files below are untracked or
typically edited per deployment, and need manual steps. Do this on every PC (VM), with all services stopped.

### Before `git pull`
Save local edits of tracked files, as they block the pull: `git stash`.

### After `git pull`
1. Restore the local edits: `git stash pop`. Git applies them to the moved files; resolve conflicts if any.
   Typically edited:

   | Old | New |
   |---|---|
   | `docker-compose.yaml` | same file, paths inside changed |
   | `misc/nginx.conf`, `misc/nginx_no_ssl.conf` | `config/nginx/` |
   | `misc/backup_db.sh` | `misc/maintenance/backup_db.sh` |
   | `envs/alerts.yaml`, `envs/timings.yaml` | `config/` |
   | `webapp/columns_config.yaml` | `src/webapp/columns_config.yaml` |

2. Move the untracked files:
   ```bash
   mv envs/.env-airflow envs/*.env envs/alphakraken.*.yaml config/
   rmdir envs
   mv misc/.htpasswd config/nginx/.htpasswd
   ```
   Without `config/nginx/.htpasswd`, docker creates a folder of that name and basic auth fails.
3. Own modules added to `airflow_src/plugins/` (e.g. custom metrics): move them to `src/pipeline/lib/`.
   All imports are now fully qualified: replace `from plugins.` by `from pipeline.lib.`,
   and prefix bare imports, e.g. `from common.keys` becomes `from pipeline.lib.common.keys`.
4. Crontab: replace `misc/backup_db.sh` by `misc/maintenance/backup_db.sh`
   (same for `misc/archive_airflow_logs.sh`, if used).
5. Rebuild all images, as paths inside the containers changed: add `--build` to the `./compose.sh up` calls.
   The code is now at `/opt/airflow/src/` (Airflow) and `/app/src/` (other images): adapt own volume mounts
   into the old locations (e.g. `/opt/airflow/dags`, `/app/webapp/info_message.txt`).
6. The compose service `monitoring` is now `alerting`: adapt own commands (e.g. `./compose.sh logs alerting`).
   If the old container was not stopped before the pull, remove it with `./compose.sh down --remove-orphans`.
   Its lease in the database was renamed, too: while old and new instances run side by side,
   both are active and alerts are sent twice. Upgrade all PCs in one go.
7. Migration commands of older upgrade guides no longer work as written: use the ones in the scripts' docstrings
   (`src/shared/_migrations/from_<version>/`); in a container, with `-w /opt/airflow/src -e PYTHONPATH=/opt/airflow/src`.

### Renamed commands
| Old | New |
|---|---|
| `./mount.sh` | `./misc/setup/mount.sh` |
| `./misc/bootstrap_airflow.sh` | `./misc/setup/bootstrap_airflow.sh` |

Both are still run from the repository root. Existing `/etc/fstab` entries are not affected.
