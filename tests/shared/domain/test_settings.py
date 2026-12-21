"""Tests for the domain.settings module."""

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from shared.domain.errors import InvalidInputError
from shared.domain.settings import (
    SETTINGS_NAME_REGEX,
    SLURM_MEM_REGEX,
    SLURM_NODELIST_REGEX,
    SLURM_PARTITION_REGEX,
    SLURM_TIME_REGEX,
    NewSettings,
    selectable_metrics_types,
)

ALPHADIA: dict[str, Any] = {
    "name": "plasma_fast",
    "software_type": "alphadia",
    "software": "alphadia-2.0.0",
    "runner_name": "slurm",
    "metrics_type": "alphadia",
    "fasta_file_name": "human.fasta",
}
CUSTOM: dict[str, Any] = {
    "name": "diann",
    "software_type": "custom",
    "software": "diann/diann-linux",
    "runner_name": "slurm",
    "metrics_type": "diann",
    "config_params": "--f {{RAW_FILE_PATH}} --threads {{NUM_THREADS}}",
}


def _new(**fields: Any) -> NewSettings:
    """Build the input type from fields that are not checked statically."""
    return NewSettings(**fields)


def test_new_settings_cleans_fields() -> None:
    """Strings are stripped, empty optional fields become None, missing resources are the defaults."""
    new = _new(
        **{**ALPHADIA, "name": " plasma_fast ", "description": " ", "slurm_mem": ""},
    )

    assert new.model_dump() == {
        **ALPHADIA,
        "description": None,
        "speclib_file_name": None,
        "config_file_name": None,
        "config_params": None,
        "slurm_cpus_per_task": 8,
        "slurm_mem": "62G",
        "slurm_time": "02:00:00",
        "slurm_partition": None,
        "slurm_nodelist": None,
        "slurm_exclude": None,
        "num_threads": 8,
        "owner_email": None,
    }


def test_new_settings_fills_resource_defaults_of_the_software_type() -> None:
    """Missing resources are the defaults of the software type, given ones are kept."""
    new = _new(
        **{**CUSTOM, "software_type": "msqc", "metrics_type": "msqc"},
        slurm_time="01:00:00",
    )

    assert (
        new.slurm_cpus_per_task,
        new.slurm_mem,
        new.slurm_time,
        new.num_threads,
    ) == (2, "31G", "01:00:00", 2)


def test_new_settings_with_unknown_software_type_reports_only_that() -> None:
    """Filling the defaults does not fail on an unknown software type."""
    with pytest.raises(InvalidInputError) as e:
        _new(**{**ALPHADIA, "software_type": "other"})

    assert [error.split(",")[0] for error in e.value.errors] == [
        "software_type: Unknown software type 'other'"
    ]


@patch.dict("shared.domain.settings.SOFTWARE", {"other": MagicMock()})
def test_new_settings_accepts_software_type_declared_in_software_yaml() -> None:
    """A software type without built-in behaviour is treated like the custom one."""
    new = _new(**{**CUSTOM, "software_type": "other"})

    assert new.software_type == "other"
    assert (new.slurm_mem, new.slurm_time) == ("62G", "02:00:00")


def test_new_settings_lower_cases_owner_email() -> None:
    """Users are stored with a lower-cased email."""
    new = _new(**ALPHADIA, owner_email=" Jane@B.de ")

    assert new.owner_email == "jane@b.de"


def test_new_settings_accepts_custom_software_with_resources() -> None:
    """A custom software may use any metrics type, placeholders and resource parameters."""
    new = _new(
        **CUSTOM,
        slurm_cpus_per_task=8,
        slurm_mem="62G",
        slurm_time="02:00:00",
        num_threads=8,
    )

    assert (new.slurm_mem, new.slurm_time) == ("62G", "02:00:00")


@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"name": "plasma fast"}, "name: may only contain letters, digits and"),
        ({"name": ""}, "name: is required."),
        ({"name": "n" * 65}, "name: String should have at most 64 characters"),
        ({"software_type": "other"}, "software_type: Unknown software type 'other'"),
        (
            {"metrics_type": "msqc"},
            "metrics_type: Metrics type 'msqc' cannot be used with software type 'alphadia'",
        ),
        ({"software": " "}, "software: is required."),
        ({"software": "s" * 129}, "software: String should have at most 128"),
        ({"software": "../bin/sh"}, r"software: Cannot contain '\.\.'"),
        ({"software": "/bin/sh"}, "software: Cannot be an absolute path"),
        ({"software": "a;b"}, "software: Contains invalid characters"),
        ({"fasta_file_name": "a b.fasta"}, "fasta_file_name: Contains invalid"),
        ({"speclib_file_name": "a$(b)"}, "speclib_file_name: Contains invalid"),
        ({"config_file_name": "c\\"}, "config_file_name: Cannot end with a backslash"),
        ({"runner_name": ""}, "runner_name: is required."),
        ({"slurm_mem": "62"}, "slurm_mem: Memory must be a number followed by a unit"),
        ({"slurm_time": "2h"}, "slurm_time: SLURM time must be in HH:MM:SS format."),
        # Arabic-Indic digits, which `\d` matches
        (
            {"slurm_mem": "\u0663G"},
            "slurm_mem: Memory must be a number followed by a unit",
        ),
        (
            {"slurm_time": "\u0660\u0661:\u0660\u0662:\u0660\u0663"},
            "slurm_time: SLURM time must be in HH:MM:SS format.",
        ),
        ({"slurm_partition": "p.a b"}, "slurm_partition: Partition may only contain"),
        ({"slurm_partition": "p;id"}, "slurm_partition: Partition may only contain"),
        ({"slurm_nodelist": "n01 $(id)"}, "slurm_nodelist: Node list may only contain"),
        ({"slurm_nodelist": "n'01"}, "slurm_nodelist: Node list may only contain"),
        ({"slurm_exclude": "n01;id"}, "slurm_exclude: Excluded node list may only"),
        ({"slurm_cpus_per_task": 0}, "slurm_cpus_per_task: Input should be greater"),
        ({"num_threads": 0}, "num_threads: Input should be greater"),
    ],
)
def test_new_settings_rejects_invalid_fields(
    overrides: dict[str, Any], error: str
) -> None:
    """Each rule is reported once, with today's messages for the hand-written ones."""
    with pytest.raises(InvalidInputError, match=error) as e:
        _new(**{**ALPHADIA, **overrides})

    assert len(e.value.errors) == 1


@pytest.mark.parametrize(
    ("config_params", "error"),
    [
        ("--f {{RAW_FILE}}", "config_params: Unknown placeholder: {{RAW_FILE}}"),
        ("--f {RAW_FILE_PATH}", "config_params: Unknown placeholder: {RAW_FILE_PATH}"),
        ("--f a; rm -rf x", "config_params: Contains invalid characters"),
        ("--f {{RAW_FILE_PATH}} && ls", "config_params: Contains invalid characters"),
    ],
)
def test_new_settings_rejects_unsafe_config_params(
    config_params: str, error: str
) -> None:
    """Unknown placeholders are reported first, then content that is unsafe after substitution."""
    with pytest.raises(InvalidInputError) as e:
        _new(**{**CUSTOM, "config_params": config_params})

    assert len(e.value.errors) == 1
    assert e.value.errors[0].startswith(error)


@pytest.mark.parametrize("software_type", ["alphadia", "msqc", "skyline", "custom"])
def test_new_settings_accepts_custom_metrics_for_any_software_type(
    software_type: str,
) -> None:
    """Metrics can be switched off for every software type."""
    fields = {**ALPHADIA, "software_type": software_type, "metrics_type": "custom"}

    assert _new(**fields).metrics_type == "custom"


@pytest.mark.parametrize(
    ("software_type", "expected"),
    [
        ("alphadia", ["alphadia", "custom"]),
        ("custom", ["custom", "alphadia", "msqc", "skyline", "diann", "peaks"]),
        # a software type declared in software.yaml only
        ("other", ["custom", "alphadia", "msqc", "skyline", "diann", "peaks"]),
    ],
)
def test_selectable_metrics_types(software_type: str, expected: list[str]) -> None:
    """The metrics types of the software type come first, custom is always among them, once."""
    assert selectable_metrics_types(software_type) == expected


def test_new_settings_reports_all_invalid_fields() -> None:
    """Several invalid fields are reported together."""
    with pytest.raises(InvalidInputError) as e:
        _new(**{**ALPHADIA, "software": "/x", "slurm_time": "soon"})

    assert e.value.errors == [
        "software: Cannot be an absolute path",
        "slurm_time: SLURM time must be in HH:MM:SS format.",
    ]


@pytest.mark.parametrize(
    ("field", "pattern"),
    [
        ("name", SETTINGS_NAME_REGEX),
        ("slurm_mem", SLURM_MEM_REGEX),
        ("slurm_time", SLURM_TIME_REGEX),
        ("slurm_partition", SLURM_PARTITION_REGEX),
        ("slurm_nodelist", SLURM_NODELIST_REGEX),
        ("slurm_exclude", SLURM_NODELIST_REGEX),
    ],
)
def test_new_settings_schema_shows_pattern(field: str, pattern: str) -> None:
    """The JSON schema shows the pattern that the field is checked against."""
    assert NewSettings.model_json_schema()["properties"][field]["pattern"] == pattern


def test_new_settings_accepts_slurm_partition_and_node_lists() -> None:
    """Partition lists and node ranges are accepted, empty values become None."""
    new = _new(
        **ALPHADIA,
        slurm_partition="p.a,p.b",
        slurm_nodelist="n[01-03],n07",
        slurm_exclude="n[04-05]",
    )

    assert (new.slurm_partition, new.slurm_nodelist, new.slurm_exclude) == (
        "p.a,p.b",
        "n[01-03],n07",
        "n[04-05]",
    )
    assert _new(**ALPHADIA, slurm_partition=" ").slurm_partition is None
