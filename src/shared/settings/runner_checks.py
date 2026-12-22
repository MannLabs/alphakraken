"""Checks of settings entries against the runners of alphakraken.yaml."""

from shared.config.runners import RUNNERS
from shared.keys import JobEngines, SoftwareTypes

# these engines run the `software` as given, which these software types do not provide
_SOFTWARE_TYPES_NOT_RUN_AS_GIVEN = (
    SoftwareTypes.ALPHADIA,
    SoftwareTypes.MSQC,
    SoftwareTypes.SKYLINE,
)
_ENGINES_RUNNING_SOFTWARE_AS_GIVEN = (
    JobEngines.DOCKER,
    JobEngines.SIMPLE_SSH,
    JobEngines.PUEUE_SSH,
)


def check_runner_supports_software_type(
    runner_name: str, software_type: str
) -> list[str]:
    """Check that the runner is declared in alphakraken.yaml and can run the software type."""
    if runner_name not in RUNNERS:
        return [
            f"Unknown runner '{runner_name}', declared in alphakraken.yaml are: {list(RUNNERS)}."
        ]
    engine = RUNNERS[runner_name].engine
    if (
        engine in _ENGINES_RUNNING_SOFTWARE_AS_GIVEN
        and software_type in _SOFTWARE_TYPES_NOT_RUN_AS_GIVEN
    ):
        return [
            f"Runner `{runner_name}` uses the `{engine}` engine, which does not support "
            f"software type `{software_type}`."
        ]
    return []
