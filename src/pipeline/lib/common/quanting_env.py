"""The environment of a quanting job."""

from pydantic import BaseModel, ConfigDict, Field


class QuantingEnv(BaseModel):
    """Environment of a quanting job.

    The field aliases are the environment variable names as read by e.g. `submit_slurm_job.sh`,
    e.g. `raw_file_path -> RAW_FILE_PATH`.
    Aliases with a leading underscore are not exported to the job, cf. the job handlers.
    """

    model_config = ConfigDict(
        frozen=True, populate_by_name=True, extra="forbid", alias_generator=str.upper
    )

    # do not rename any field names without updating the aliases, see module docstring.
    raw_file_path: str
    settings_path: str
    output_path: str
    relative_output_path: str

    speclib_file_name: str | None
    fasta_file_name: str | None
    config_file_name: str | None
    software: str
    software_type: str

    metrics_type: str
    custom_command: str

    slurm_cpus_per_task: int = Field(alias="_SLURM_CPUS_PER_TASK")
    slurm_mem: str = Field(alias="_SLURM_MEM")
    slurm_time: str = Field(alias="_SLURM_TIME")
    slurm_partition: str | None = Field(default=None, alias="_SLURM_PARTITION")
    slurm_nodelist: str | None = Field(default=None, alias="_SLURM_NODELIST")
    slurm_exclude: str | None = Field(default=None, alias="_SLURM_EXCLUDE")
    num_threads: int

    raw_file_id: str
    project_id: str
    settings_name: str
    settings_version: int

    relative_raw_file_path: str = Field(alias="_RELATIVE_RAW_FILE_PATH")
    config_params: str = Field(alias="_CONFIG_PARAMS")
    runner_name: str = Field(alias="_RUNNER_NAME")

    def to_dict(self) -> dict:
        """Convert to a dict keyed by the environment variable names."""
        return self.model_dump(by_alias=True)

    def to_exportable_dict(self) -> dict[str, str]:
        """Get the variables to set for the job, ignoring keys with leading underscore.

        Unset values are exported as empty strings.
        """
        return {
            # not omitted, as job scripts may use `set -u`
            k: "" if v is None else str(v)
            for k, v in self.to_dict().items()
            if not k.startswith("_")
        }

    @classmethod
    def from_dict(cls, data: dict) -> "QuantingEnv":
        """Create from a dict keyed by the environment variable names."""
        return cls.model_validate(data)
