"""Tests for the software.yaml settings."""

import re

import pytest

from shared.config.software import SOFTWARE, SoftwareConfig, load_software
from shared.keys import SoftwareTypes

# the strings of the former hard-coded mapping whose regular expression differs from them
_ESCAPED_ALPHADIA_ERROR_STRINGS = {
    "_CANNOT_FIND_ITEM": "Cannot find item [Idx] within the current storage",
    "_READ_BEYOND_STREAM2": "ERROR: Unable to read beyond the end of the stream.",
}


def test_shipped_file_declares_the_software_types_with_built_in_behaviour() -> None:
    """Test that the software.yaml of the repository holds all software types the code knows."""
    assert set(SoftwareTypes.get_values()) <= set(SOFTWARE)
    assert SOFTWARE[SoftwareTypes.ALPHADIA].log_file == "*log.txt"
    assert SOFTWARE[SoftwareTypes.CUSTOM] == SoftwareConfig(
        software="custom", log_file=None, error_mapping={}
    )


def test_shipped_alphadia_patterns_match_the_error_strings() -> None:
    """Test that each alphadia pattern of the repository's software.yaml matches the literal error string."""
    for error_code, pattern in SOFTWARE[SoftwareTypes.ALPHADIA].error_mapping.items():
        error_string = _ESCAPED_ALPHADIA_ERROR_STRINGS.get(error_code, pattern.pattern)
        assert pattern.search(f"some prefix {error_string} some suffix"), error_code


def test_load_software_compiles_the_patterns() -> None:
    """Test that the error mapping holds compiled regular expressions."""
    software = load_software(
        [
            {
                "software": "some_software",
                "log_file": "*/log.txt",
                "error_mapping": {"CODE": r"failed with \d+"},
            }
        ]
    )

    assert software == {
        "some_software": SoftwareConfig(
            software="some_software",
            log_file="*/log.txt",
            error_mapping={"CODE": re.compile(r"failed with \d+")},
        )
    }


def test_load_software_rejects_invalid_pattern() -> None:
    """Test that an invalid regular expression fails on loading."""
    with pytest.raises(re.error):
        load_software([{"software": "some_software", "error_mapping": {"CODE": "("}}])
