
## Customization

### Adding a software type

The software types that settings can have are the entries of `config/software.yaml` (no code change).
A new type behaves like `custom`: the settings hold an executable and its parameters, and any metrics type can be selected.

```yaml
- software: some_software
  log_file: "**/log*.txt"   # optional, relative to the output path
  error_mapping:            # optional, error code -> regular expression
    "LICENSE_ISSUE": "license (expired|missing)"
```

If a job fails, each line of the log file(s) is searched for the regular expressions (Python `re.search`), last line first.
The stdout and stderr of the software are in `job_log.txt`.
The first match gives the error code that is shown for the raw file. Without a match, the error is `__UNKNOWN_ERROR`
(`__NO_LOG_FILE` if there is no log file) and the Airflow task fails, to make new errors visible.
Without `log_file`, the error is just `FAILED`.

The file is the same on all machines; restart the Airflow services, the WebApp, the REST API and the MCP server after a change.

### Adding metrics

There are two ways to get metrics for a raw file into AlphaKraken. Both store them under the
metrics type configured in the settings, so they show up as `<metrics_type>__<metric_name>`
columns in the WebApp.

#### 1. Let the analysis software report them (no code change)

Have the software write a `metrics.csv` into its output folder, with one header row of metric
names and one row of values:

```
proteins,precursors,my_own_metric
8123,95012,0.42
```

AlphaKraken reads that file after the job finished. Set the metrics type of the settings entry to
whatever labels the metrics best, e.g. `msqc` for an MSQC-extractor image, or `custom` if
AlphaKraken should calculate nothing at all on its own. See
[deployment.md](deployment.md#metrics-reported-by-the-analysis-software) for the details.

Prefer this way: it needs no deployment of new AlphaKraken code, and it keeps the knowledge about
a software's output inside that software.

`custom` doubles as the off switch: it is selectable for every software type, so setting it on e.g.
an "mzml conversion" settings entry stops AlphaKraken from calculating any metrics (`time_elapsed` is
stored in any case.)

#### 2. Add a calculation to the codebase

Use this when the software cannot be changed, e.g. for a third-party search engine that only
leaves its own output files behind. Look for "dummy code for adding new metrics" and code along the example.

1. Add a module in `src/pipeline/lib/metrics/metrics/`, using
   `example_metrics.py` as the starting point and `msqc.py` as a full example.

2. Add the metrics type to `MetricsTypes` in `src/shared/keys.py`, and wire the new function into the
   dispatch in `calc_metrics()` in `src/pipeline/lib/metrics/metrics_calculator.py`.


Notes:
- Metrics are stored in a `DynamicDocument`, so no database migration is needed for new metrics.
- New metrics show up in the WebApp table on their own, appended after the configured columns. Add
  them to `src/webapp/columns_config.yaml` to control their position and to give them a color gradient
  and/or a plot.
