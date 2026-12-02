"""Tools of the MCP server that read raw files, metrics and instruments.

Needs `alphakraken.<ENV_NAME>.yaml` at import time, for the display paths of the output folders.
"""

import logging
import math

# ruff: noqa: ANN401  #  Dynamically typed expressions (typing.Any) are disallowed
from datetime import UTC, datetime, timedelta
from typing import Any

from shared.api_responses import METRICS_TYPE_KEY, to_metrics_dict
from shared.db import metrics as metrics_store
from shared.db import raw_files as raw_file_store
from shared.db import status as status_store
from shared.domain.metrics import GRADIENT_LENGTH_KEY
from shared.domain.raw_files import RawFile

logger = logging.getLogger(__name__)


def _format(x: Any, n_digits: int = 5) -> Any:
    """Reduce information content of numbers and date fields for LLMs.

    Round a number to a specified number of digits, handling edge cases.
    Format datetime objects to a string representation.
    Leave strings and other types unchanged.
    """
    if isinstance(x, str):
        return x
    if isinstance(x, datetime):
        return x.replace(microsecond=0).replace(second=0).isoformat()
    if not isinstance(x, (int, float)):
        return x

    if x == 0:
        return 0
    try:
        ret_val = round(x, n_digits - int(math.floor(math.log10(abs(x)))) - 1)
    except Exception:  # noqa: BLE001
        ret_val = x
    return int(ret_val) if isinstance(ret_val, int) else ret_val


# some thoughts for future improvements:
# TODO: offer combined queries, like multiple instruments etc
# TODO: offer a dict of metrics with its description, plus a filter to retrieve only certain metrics
# TODO: offer regexps
# TODO: think about pagination, if the number of files is large
# TODO: make this a rest API?
# TODO: add raw file location -> to allow other tools to pick up the raw files


raw_file_keys_whitelist = [
    "instrument_id",
    "status",
    "status_details",
    "size",
    "created_at",
]
basic_metrics_keys = ["proteins", GRADIENT_LENGTH_KEY]
# relative tolerance of the gradient length filter
GRADIENT_LENGTH_TOLERANCE = 0.05


def get_available_instruments() -> list[dict[str, Any]]:
    """Retrieve a list of all available instruments.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing instrument information.
                             Each dictionary has keys:
                             - "instrument_id": The ID of the instrument

    """
    return [
        {"instrument_id": instrument_id}
        for instrument_id in status_store.instrument_ids()
    ]


def get_raw_files_by_names(
    raw_file_names: list[str],
) -> list[dict[str, Any]]:
    """Retrieve raw files by their names and their latest metrics from the database.

    Args:
        raw_file_names (list[str]): A list of raw file names to search for in the database. Case sensitive, needs to match exactly.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing raw file information and their latest metrics.
                              Each dictionary has the keys:
                              - "raw_file": A dictionary with raw file details.
                              - "metrics": A list with the latest metrics of each type, one dictionary per type with its
                                "type" key, or an empty list if none exist.

    """
    found = raw_file_store.find(raw_file_store.RawFileFilter(ids=raw_file_names))
    return _with_latest_metrics(
        found, gradient_length_filter=None, only_basic_metrics=False
    )


def get_raw_files_for_instrument(
    instrument_id: str,
    name_search_string: str = "",
    max_age_in_days: int = 30,
    gradient_length_filter: float | None = None,
    *,
    only_basic_metrics: bool = True,
) -> list[dict[str, Any]]:
    """Retrieve raw files for a specific instrument and their latest metrics from the database.

    Args:
        instrument_id (str): The ID of the instrument to filter raw files.
        name_search_string (str): A substring to search for in raw file IDs, case insensitive. Default is an empty string.
        max_age_in_days (int): The maximum age of raw files in days. Default is 30.
        gradient_length_filter (float | None): If not None, filters raw_files by gradient length (minutes).
            Raw files without metrics or outside this range are excluded. Filter has a tolerance of 5% around the provided value.
            Default is None.
        only_basic_metrics (bool): If True, only basic metrics (gradient_length, number of proteins) are returned, for a quick overview.
            Default is True.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing raw file information and their latest metrics.
                              Each dictionary has the keys:
                              - "raw_file": A dictionary with raw file details.
                              - "metrics": A list with the latest metrics of each type, one dictionary per type with its
                                "type" key, or an empty list if none exist.

    """
    # Note: the docstring is used by the MCP server to generate the API documentation for the LLM!

    cutoff = datetime.now(tz=UTC) - timedelta(days=max_age_in_days)
    found = raw_file_store.find(
        raw_file_store.RawFileFilter(
            instrument_id=instrument_id,
            name_contains=name_search_string or None,
            created_after=cutoff,
        )
    )
    return _with_latest_metrics(
        found,
        gradient_length_filter=gradient_length_filter,
        only_basic_metrics=only_basic_metrics,
    )


def _matches_gradient_length(gradient_length: Any, target: float) -> bool:
    """Return whether the gradient length is within the tolerance of the target; a missing one never is."""
    if gradient_length is None:
        return False
    return (
        float(gradient_length) * (1 - GRADIENT_LENGTH_TOLERANCE)
        <= target
        <= float(gradient_length) * (1 + GRADIENT_LENGTH_TOLERANCE)
    )


def _with_latest_metrics(
    found: list[RawFile],
    *,
    gradient_length_filter: float | None,
    only_basic_metrics: bool,
) -> list[dict[str, Any]]:
    """Combine raw files with their latest metrics.

    Args:
        found (list[RawFile]): The raw files to combine with their metrics.
        gradient_length_filter (float | None): If not None, filters raw_files by gradient length (minutes).
            Raw files without metrics or outside this range are excluded. Filter has a tolerance of +/- 5% around the provided value.
        only_basic_metrics (bool): If True, only basic metrics (gradient_length, number of proteins) are returned, for a quick overview.

    Returns:
        list[dict[str, Any]]: A list of dictionaries containing raw file information and their latest metrics.
                              Each dictionary has the keys:
                              - "raw_file": A dictionary with raw file details.
                              - "metrics": A list with the latest metrics of each type, one dictionary per type with its
                                "type" key, or an empty list if none exist.

    """
    latest_metrics = metrics_store.latest_by_raw_file(
        [raw_file.id for raw_file in found]
    )

    results = []
    for raw_file in found:
        metrics = [
            to_metrics_dict(type_metrics)
            for type_metrics in latest_metrics.get(raw_file.id, {}).values()
        ]

        if gradient_length_filter and not any(
            _matches_gradient_length(
                type_metrics.get(GRADIENT_LENGTH_KEY), gradient_length_filter
            )
            for type_metrics in metrics
        ):
            continue

        results.append(
            {
                "raw_file": {
                    k: _format(v)
                    for k, v in vars(raw_file).items()
                    if k in raw_file_keys_whitelist and v is not None
                }
                | {"name": raw_file.id},
                "metrics": [
                    {
                        k: _format(v)
                        for k, v in type_metrics.items()
                        if k in (METRICS_TYPE_KEY, *basic_metrics_keys)
                        or not only_basic_metrics
                    }
                    for type_metrics in metrics
                ],
            }
        )
    return results
