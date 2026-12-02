"""The results of the tools as a client gets them."""

from typing import Any

from pydantic import BaseModel


def compact(response: BaseModel, **dump_options: Any) -> dict[str, Any]:
    """Return the response without the fields that have no value.

    Such a field tells a client nothing, but costs a language model tokens.

    :param dump_options: passed on to `model_dump`, e.g. `include`
    """
    return response.model_dump(mode="json", exclude_none=True, **dump_options)
