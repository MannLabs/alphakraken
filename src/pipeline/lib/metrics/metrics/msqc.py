"""MSQC metrics calculation module."""

from pathlib import Path
from typing import ClassVar

import pandas as pd

from pipeline.lib.metrics.metrics.base import DataStore, Metrics, read_tsv


class OutputFiles:
    """String constants for the output file names."""

    RESULTS = "msqc_results.tsv"


file_name_to_read_method_mapping = {
    OutputFiles.RESULTS: read_tsv,
}


class BasicStats(Metrics):
    """Basic statistics."""

    _file = OutputFiles.RESULTS
    _tolerate_missing = True

    _columns: ClassVar[dict[str, str | None]] = {
        "ms1_median_injection_time": None,
        "ms1_scans": None,
        "ms1_median_tic": None,
        "ms2_median_injection_time": None,
        "ms2_scans": None,
        "ms2_median_tic": None,
        "evosep_pump_hp_pressure_max": None,
        "gradient_length": None,
    }

    def _calc(self, df: pd.DataFrame, source_column: str, target_column: str) -> None:
        """Calculate metrics."""
        self._metrics[target_column] = df[source_column].mean()


def calc_msqc_metrics(output_directory: Path) -> dict[str, str | int | float]:
    """Calculate MSQC metrics."""
    data_store = DataStore(output_directory, file_name_to_read_method_mapping)

    return BasicStats(data_store).get()
