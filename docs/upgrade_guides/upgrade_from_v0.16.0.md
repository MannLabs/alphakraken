# Upgrade from v0.16.0

## Software types in `config/software.yaml` (required)
The software types and the mapping of alphaDIA log lines to error codes moved from the code to `config/software.yaml`
(part of the repository, cf. [customization.md](../customization.md#adding-a-software-type)).
It is mounted read-only into the Airflow, WebApp, REST API, MCP server and alerting containers, which do not start without it:
make sure the file and the updated `docker-compose.yaml` are on every PC.

Changed behavior for failed alphaDIA jobs:
- All lines of `log.txt` are matched, not only those containing `ERROR`.
- The error mapping holds regular expressions.
- `__COULD_NOT_DETERMINE_ERROR` is gone: a log without a known error gives `__UNKNOWN_ERROR`.
  Adapt alert suppressions or own queries using the old code.

## Cluster scripts (required)
`submit_slurm_job.sh` no longer knows AlphaDIA: that part moved to `misc/software/alphadia/run_alphadia.sh`.
Together with the new code, on the cluster:
1. Copy `run_alphadia.sh` to the subfolder `alphadia` of the `software` location of the `slurm` runner
   (`submit_slurm_job.sh` is in that location),
   executable and writable by administrators only. Without it, every AlphaDIA job fails.
2. Update `submit_slurm_job.sh`, keeping the local `partition`/`nodelist` and `module` lines.
   If the `module` lines are needed for AlphaDIA only, they can move to `run_alphadia.sh`.

## Software output in `job_log.txt`
All engines (Slurm, `simple_ssh`, `pueue_ssh`, `docker`) write the stdout and stderr of the software to
`job_log.txt` in the output folder, no longer to `log.txt`. Adapt own tooling reading that file,
and `log_file` in `config/software.yaml`.
AlphaDIA keeps writing its own `log.txt`; what `run_alphadia.sh` prints (conda environment, checksums)
moved from the Slurm log to `job_log.txt`.

## `output_exists_mode`: `overwrite` removed (required if used)
The value `overwrite` of the Airflow variable `output_exists_mode` is gone, as it allowed two jobs to write to the
same output folder. With this value set, `submit_job` now fails if the output folder exists:
set the variable to `raise` (default), `add` or `associate`.
