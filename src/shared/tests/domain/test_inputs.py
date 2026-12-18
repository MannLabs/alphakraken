"""Tests for the domain.inputs module."""

from typing import Annotated, Any, Self

import pytest
from pydantic import (
    Field,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)

from shared.domain.errors import InvalidInputError
from shared.domain.inputs import (
    InputModel,
    empty_to_none,
    matching,
    max_length,
    required,
)


class _Input(InputModel):
    name: str
    size: int = 1

    @field_validator("name")
    @classmethod
    def _not_reserved(cls, value: str) -> str:
        if value == "reserved":
            raise ValueError("is reserved.")
        return value

    @model_validator(mode="after")
    def _size_fits_name(self) -> Self:
        if self.size > len(self.name):
            raise ValueError("Size exceeds the name.")
        return self


def test_validating_a_dict_raises_the_error_of_pydantic() -> None:
    """The validation of a dict, as done for a request body or a tool argument, keeps pydantic's error.

    Guards the pydantic-internal marker on `InputModel.__init__`.
    """
    with pytest.raises(ValidationError, match="is reserved"):
        _Input.model_validate({"name": "reserved"})


def test_input_type_is_immutable() -> None:
    """A built input type cannot be changed."""
    built = _Input(name="abc")

    with pytest.raises(ValidationError):
        built.name = "other"  # ty: ignore[invalid-assignment]


def test_input_type_reports_every_invalid_field() -> None:
    """Each invalid field gets one entry, prefixed with its name."""
    with pytest.raises(InvalidInputError) as e:
        _Input(name="reserved", size="big")  # ty: ignore[invalid-argument-type]

    assert e.value.errors == [
        "name: is reserved.",
        "size: Input should be a valid integer, unable to parse string as an integer",
    ]


def test_input_type_reports_missing_field() -> None:
    """A missing required field is an error like an invalid one."""
    with pytest.raises(InvalidInputError, match="name: Field required"):
        _Input()  # ty: ignore[missing-argument]


def test_input_type_reports_cross_field_rule_without_prefix() -> None:
    """A rule spanning several fields is reported with its bare message."""
    with pytest.raises(InvalidInputError) as e:
        _Input(name="abc", size=4)

    assert e.value.errors == ["Size exceeds the name."]


@pytest.mark.parametrize(
    ("value", "expected"),
    [("", None), ("  ", None), (" a ", " a "), (None, None), (0, 0)],
)
def test_empty_to_none(value: Any, expected: Any) -> None:
    """Only empty and blank strings become None."""
    assert empty_to_none(value) == expected


class _Limited(InputModel):
    plain: str | None = Field(default=None, max_length=8)
    constrained: Annotated[str, StringConstraints(to_lower=True, max_length=16)]
    unlimited: str


@pytest.mark.parametrize(("field", "expected"), [("plain", 8), ("constrained", 16)])
def test_max_length(field: str, expected: int) -> None:
    """The declared maximum length is found for both ways of declaring it."""
    assert max_length(_Limited, field) == expected


def test_max_length_of_unlimited_field_raises() -> None:
    """A field without a maximum length is named, not a bare StopIteration."""
    with pytest.raises(
        ValueError, match=r"_Limited.unlimited declares no maximum length"
    ):
        max_length(_Limited, "unlimited")


def test_input_type_rejects_unknown_field() -> None:
    """A misspelled field is an error, not silently dropped."""
    with pytest.raises(InvalidInputError) as e:
        _Input(name="abc", sise=2)  # ty: ignore[unknown-argument]

    assert e.value.errors == ["sise: Extra inputs are not permitted"]


def test_input_type_rejects_field_named_self() -> None:
    """A field named like the first parameter of a method is an unknown field, not a crash."""
    with pytest.raises(InvalidInputError) as e:
        _Input(name="abc", self=1)  # ty: ignore[unknown-argument]

    assert e.value.errors == ["self: Extra inputs are not permitted"]


def test_input_type_strips_strings() -> None:
    """Strings are stripped before they are validated."""
    assert _Input(name=" abc ").name == "abc"


@pytest.mark.parametrize("value", [None, "", "  "])
@pytest.mark.parametrize(
    ("hint", "message"),
    [(None, "is required."), ("use '*' for any", "is required, use '*' for any.")],
)
def test_required_rejects_missing_value(
    value: str | None, hint: str | None, message: str
) -> None:
    """None and empty or blank strings are rejected, the hint is appended."""
    with pytest.raises(ValueError) as e:
        required(hint)(value)

    assert str(e.value) == message


@pytest.mark.parametrize("value", ["a", " a ", 0])
def test_required_passes_given_value(value: Any) -> None:
    """Any other value is returned as it is."""
    assert required()(value) == value


def test_matching_rejects_mismatch_with_the_given_message() -> None:
    """A string that does not match the pattern is rejected with the message, not the regex."""
    with pytest.raises(ValueError) as e:
        matching(r"^[a-z]+$", "must be lower-case letters.")("A1")

    assert str(e.value) == "must be lower-case letters."


def test_matching_rejects_trailing_newline() -> None:
    """A trailing newline is not ignored, although `$` matches before it."""
    with pytest.raises(ValueError):
        matching(r"^[a-z]+$", "must be lower-case letters.")("abc\n")


@pytest.mark.parametrize("value", ["abc", None])
def test_matching_passes_match_and_none(value: str | None) -> None:
    """A matching string and None, the value of an empty optional field, pass."""
    assert matching(r"^[a-z]+$", "must be lower-case letters.")(value) == value
