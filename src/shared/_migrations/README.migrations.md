# Migrations

One-off scripts for migrating/backfilling the database between releases.

- Subfolders (`from_<version>/`) group migrations by the release they upgrade from.
  `pre_0.1.0/` holds the ones older than the first release; they are run from a Python shell in an Airflow worker container.
- Each script documents its purpose and usage in its module docstring.
- Most support `--dry-run`; run it first.
- Make a copy of the database before applying any migration!
- Stop all worker tasks before, to avoid conflicts.
- Test on the local and sandbox environments first.

Run with DB credentials exported as env vars, e.g.:

```
set -a; source config/sandbox.env ; set +a;
PYTHONPATH=src python src/shared/_migrations/from_0.8.0/_backfill_fallback_project_id.py --dry-run
```
