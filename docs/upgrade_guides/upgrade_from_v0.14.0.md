# Upgrade from v0.14.0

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
   | `misc/nginx.conf`, `misc/nginx_no_ssl.conf` | `misc/nginx/` |
   | `misc/backup_db.sh` | `misc/maintenance/backup_db.sh` |
   | `envs/alerts.yaml`, `envs/timings.yaml` | `config/` |
   | `webapp/columns_config.yaml` | `src/webapp/columns_config.yaml` |

2. Move the untracked files:
   ```bash
   mv envs/.env-airflow envs/*.env envs/alphakraken.*.yaml config/
   rmdir envs
   mv misc/.htpasswd misc/nginx/.htpasswd
   ```
   Without `misc/nginx/.htpasswd`, docker creates a folder of that name and basic auth fails.
3. Own modules added to `airflow_src/plugins/` (e.g. custom metrics): move them to `src/pipeline/lib/`,
   and replace `from plugins.` by `from lib.` in them.
4. Crontab: replace `misc/backup_db.sh` by `misc/maintenance/backup_db.sh`
   (same for `misc/archive_airflow_logs.sh`, if used).
5. Rebuild all images, as paths inside the containers changed: add `--build` to the `./compose.sh up` calls.

### Renamed commands
| Old | New |
|---|---|
| `./mount.sh` | `./misc/setup/mount.sh` |
| `./misc/bootstrap_airflow.sh` | `./misc/setup/bootstrap_airflow.sh` |

Both are still run from the repository root. Existing `/etc/fstab` entries are not affected.
