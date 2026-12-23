"""Classes wrapping instrument-type specific logic for acquisition monitoring and file copying.

A general note on naming:
Within this code base, the term "raw file" refers to the file (or folder) produced by the instrument.
For Thermo, it is the ".raw" file, for Sciex, it is the ".wiff" file, and for Bruker, it is the ".d" folder.

The term "main file" refers to one physical file that is monitored for changes during acquisition, and used for
decisions that involve size comparisons. For Thermo, it is the ".raw" file itself, for Sciex, it is the ".wiff.scan" file,
for Bruker, it is the "analysis.tdf_bin" file within the ".d" folder.
"""

import glob
import logging
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Union, cast

from airflow.sdk.exceptions import AirflowFailException

from pipeline.lib.common.keys import InstrumentKeys
from pipeline.lib.common.paths import (
    get_internal_backup_path,
    get_internal_instrument_data_path,
)
from pipeline.lib.common.settings import (
    INSTRUMENT_BACKUP_FOLDER_NAME,
    get_instrument_settings,
)
from shared.domain.raw_files import RawFile
from shared.keys import InstrumentTypes
from shared.paths.path_layout import get_raw_file_folder_rel_path

MONITOR = "monitor"
COPIER = "copier"


class RawFileStemEmptyError(Exception):
    """Raise in case the raw file name equals the file extension."""

    def __init__(self, raw_file_name: str):
        """Initialize the error."""
        super().__init__(
            f"Raw file name equals the file extension: {raw_file_name}. "
            f"This case is not handled by AlphaKraken. Please take care of this file manually.\n"
            f"Important: think twice before renaming it on the acquisition folder (cf. Readme!)."
        )


_BRUKER_MAIN_FILE_NAME = "analysis.tdf_bin"


class RawFileMonitorWrapper(ABC):
    """Abstract base class for wrapping raw files for monitoring acquisitions."""

    _raw_file_extension: str
    # The 'main file name' is just required if the instrument produces a folder.
    main_file_name: str | None = None

    def __init__(
        self,
        instrument_id: str,
        raw_file: RawFile | None = None,
        raw_file_original_name: str | None = None,
    ):
        """Initialize the RawFileMonitorWrapper.

        :param instrument_id: The ID of the instrument
        :param raw_file: The raw file object from DB.
        :param raw_file_original_name: The original name of the raw file.

        raw_file and raw_file_original_name are mutually exclusive, one of them
        needs to be set to allow calling main_file_path().
        """
        self._instrument_path = get_internal_instrument_data_path(instrument_id)

        original_name = None
        if raw_file_original_name is not None:
            if raw_file is not None:
                raise ValueError(
                    "Either raw_file or raw_file_original_name should be set, not both."
                )
            original_name = raw_file_original_name
        elif raw_file is not None:
            original_name = raw_file.original_name

        if original_name == self._raw_file_extension:
            # The edge case when the file stem is "" (e.g. filename is ".raw") needs to be handled manually:
            # there could be downstream consequences that are not worth thinking of given this is clearly a mistake
            # and should happen very rarely.
            raise RawFileStemEmptyError(str(original_name))

        if (
            original_name is not None
            and (ext := Path(original_name).suffix) != self._raw_file_extension
        ):
            raise ValueError(
                f"Unsupported file extension: {ext}, expected {self._raw_file_extension}"
            )

        self._raw_file_original_name: str | None = original_name

    def get_raw_files_on_instrument(self) -> set[str]:
        """Get the current raw file names (only with the relevant extension) in the instrument directory."""
        dir_contents = set(self._instrument_path.glob(f"*{self._raw_file_extension}"))

        return {d.name for d in dir_contents}

    def main_file_path(self) -> Path:
        """Get the (absolute) path to the main file, i.e. the one to monitor."""
        if self._raw_file_original_name is None:
            raise ValueError("Raw file name not set.")

        return self._main_file_path()

    @property
    def _original_name(self) -> str:
        """The original name of the raw file; raises if neither a raw file nor its name was given."""
        if self._raw_file_original_name is None:
            raise ValueError("Raw file name not set.")
        return self._raw_file_original_name

    @abstractmethod
    def _main_file_path(self) -> Path:
        """Get the (absolute) path to the raw file to monitor."""

    @classmethod
    @abstractmethod
    def get_associated_paths(cls, folder: Path, file_name: str) -> list[Path]:
        """Get the absolute paths of all entries in `folder` belonging to the raw file `file_name`.

        May contain directories and non-existing paths.
        """

    @classmethod
    def get_associated_files(cls, folder: Path, file_name: str) -> list[Path]:
        """Get the absolute paths of all files in `folder` belonging to the raw file `file_name`.

        Only existing files are returned.
        """
        return [
            path
            for path in cls.get_associated_paths(folder, file_name)
            if path.is_file()
        ]

    @property
    def instrument_path(self) -> Path:
        """Get the path to the instrument data directory."""
        return self._instrument_path

    def get_corrupted_file_name(self) -> str | None:
        """Get the name of the file that the raw file is renamed to by the acquisition software in certain failure cases.

        Defaults to None -> handling of corrupted files turned off.
        """
        return None

    @classmethod
    def is_corrupted_file_name(cls, file_name: str) -> bool:
        """Check if the given file name is a corrupted file (i.e. renamed by acquisition software).

        Defaults to False -> handling of corrupted files turned off.
        """
        del file_name  # unused
        return False


class ThermoRawFileMonitorWrapper(RawFileMonitorWrapper):
    """RawFileMonitorWrapper for Thermo instruments."""

    _raw_file_extension = ".raw"
    _corrupted_file_suffix = f"_CORRUPTED{_raw_file_extension}"

    def _main_file_path(self) -> Path:
        """Get the (absolute) path to the raw file to monitor."""
        return self._instrument_path / self._original_name

    @classmethod
    def get_associated_paths(cls, folder: Path, file_name: str) -> list[Path]:
        """Get the path of the raw file."""
        return [folder / file_name]

    def get_corrupted_file_name(self) -> str | None:
        """Get the name of the file that the raw file is renamed to by the acquisition software in certain failure cases.

        Only the Thermo acquisition software does these renamings on certain acquisition failures.
        """
        return f"{Path(self._original_name).stem}{self._corrupted_file_suffix}"

    @classmethod
    def is_corrupted_file_name(cls, file_name: str) -> bool:
        """Check if the given file name is a corrupted file (i.e. renamed by acquisition software)."""
        return file_name.endswith(cls._corrupted_file_suffix)


class SciexRawFileMonitorWrapper(RawFileMonitorWrapper):
    """RawFileMonitorWrapper for Sciex instruments."""

    _raw_file_extension = ".wiff"
    _main_file_suffix = ".scan"

    def _main_file_path(self) -> Path:
        """Get the (absolute) path to the .wiff.scan file to monitor."""
        return self._instrument_path / (
            f"{self._raw_file_original_name}{self._main_file_suffix}"
        )

    @classmethod
    def get_associated_paths(cls, folder: Path, file_name: str) -> list[Path]:
        """Get the paths of all entries sharing the stem with the raw file.

        E.g. for `some_file.wiff` (stem: `some_file`): some_file.wiff, some_file.wiff.scan, some_file.wiff2,
        some_file.timeseries.data.
        Entries belonging to another raw file whose stem extends this one (e.g. some_file.rep2.wiff.scan) are excluded.
        """
        escaped_stem = glob.escape(Path(file_name).stem)
        other_stems = [
            p.stem for p in folder.glob(f"{escaped_stem}.*{cls._raw_file_extension}")
        ]
        return [
            p
            for p in folder.glob(f"{escaped_stem}.*")
            if not any(p.name.startswith(f"{other}.") for other in other_stems)
        ]


class BrukerRawFileMonitorWrapper(RawFileMonitorWrapper):
    """RawFileMonitorWrapper for Bruker instruments."""

    _raw_file_extension = ".d"
    main_file_name = _BRUKER_MAIN_FILE_NAME

    def _main_file_path(self) -> Path:
        """Get the (absolute) path to the main raw data file to monitor."""
        return self._instrument_path / self._original_name / _BRUKER_MAIN_FILE_NAME

    @classmethod
    def get_associated_paths(cls, folder: Path, file_name: str) -> list[Path]:
        """Get the paths of all entries within the raw file directory (including those in subfolders)."""
        return list((folder / file_name).rglob("*"))


class PathProvider(ABC):
    """Abstract base class for providing source and target paths for raw file operations.

    Depending on the use case (copy to pool backup, move to instrument backup, compare before deletion, the
    source and target paths and file names can differ. This class provides a common interface for all of them.
    """

    def __init__(self, instrument_id: str, raw_file: RawFile):
        """Initialize the PathProvider."""
        self._instrument_id = instrument_id  # TODO: no need to pass this, stored in raw_file.instrument_id
        self._raw_file = raw_file

    @abstractmethod
    def get_source_folder_path(self) -> Path:
        """Get the source path (=folder where raw file is located) for a raw file operation."""

    @abstractmethod
    def get_target_folder_path(self) -> Path:
        """Get the target path (=folder where raw file is located) for a raw file operation."""

    @abstractmethod
    def get_source_file_name(self) -> str:
        """Get the source file name for a raw file operation."""

    @abstractmethod
    def get_target_file_name(self) -> str:
        """Get the target file name for a raw file operation."""


class CopyPathProvider(
    PathProvider
):  # TODO: rename to InstrumentToPoolCopyPathProvider
    """PathProvider for copying raw files from the instrument (original name) to the pool backup (raw file id)."""

    def get_source_folder_path(self) -> Path:
        """See docu of superclass."""
        return get_internal_instrument_data_path(self._instrument_id)

    def get_target_folder_path(self) -> Path:
        """See docu of superclass."""
        return get_internal_backup_path() / get_raw_file_folder_rel_path(self._raw_file)

    def get_source_file_name(self) -> str:
        """See docu of superclass."""
        return self._raw_file.original_name

    def get_target_file_name(self) -> str:
        """See docu of superclass."""
        return self._raw_file.id


class MovePathProvider(PathProvider):  # TODO: rename to MoveOnInstrumentPathProvider
    """PathProvider for moving raw files from the instrument (original name) to the instrument backup (raw file id)."""

    def get_source_folder_path(self) -> Path:
        """See docu of superclass."""
        return get_internal_instrument_data_path(self._instrument_id)

    def get_target_folder_path(self) -> Path:
        """See docu of superclass."""
        return (
            get_internal_instrument_data_path(self._instrument_id)
            / INSTRUMENT_BACKUP_FOLDER_NAME
        )

    def get_source_file_name(self) -> str:
        """See docu of superclass."""
        return self._raw_file.original_name

    def get_target_file_name(self) -> str:
        """See docu of superclass."""
        return self._raw_file.id


class RemovePathProvider(
    PathProvider
):  # TODO: rename to RemoveFromInstrumentPathProvider
    """PathProvider for comparing raw files from instrument backup (raw file id) to keys in file info (raw file id)."""

    def get_source_folder_path(self) -> Path:
        """See docu of superclass."""
        return (
            get_internal_instrument_data_path(self._instrument_id)
            / INSTRUMENT_BACKUP_FOLDER_NAME
        )

    def get_target_folder_path(self) -> Path:
        """See docu of superclass."""
        # the desired target is a relative path (to access file_info), so we return an empty Path here
        return Path()

    def get_source_file_name(self) -> str:
        """See docu of superclass."""
        return self._raw_file.id

    def get_target_file_name(self) -> str:
        """See docu of superclass."""
        return self._raw_file.id


class RawFileWriteWrapper(ABC):
    """Abstract base class for preparing write operations (copying, moving or removing) of raw data files."""

    def __init__(
        self,
        instrument_id: str,
        *,
        raw_file: RawFile,
        path_provider: type[PathProvider],
    ):
        """Initialize the RawFileWriteWrapper.

        :param instrument_id: the ID of the instrument
        :param raw_file: a raw file object
        :param path_provider: the path provider class for the operation
        """
        self._path_provider_instance = path_provider(instrument_id, raw_file)

        self._source_folder_path = self._path_provider_instance.get_source_folder_path()
        self._target_folder_path = self._path_provider_instance.get_target_folder_path()
        self._source_file_name = self._path_provider_instance.get_source_file_name()
        self._target_file_name = self._path_provider_instance.get_target_file_name()

        self._acquisition_monitor = RawFileWrapperFactory.create_monitor_wrapper(
            instrument_id, raw_file
        )

    def _check_path_provider(self, path_provider: type[PathProvider]) -> None:
        """Check if the path provider is the correct one for the operation."""
        if not isinstance(self._path_provider_instance, path_provider):
            raise TypeError(
                f"Wrong path provider for operation: {self._path_provider_instance.__class__}"
            )

    def get_files_to_copy(self) -> dict[Path, Path]:
        """Get a dictionary mapping source file to destination paths for file-by-file operations (copying or removing).

        This gives a 1:1 mapping between source and destination files (not folders!).
        Only existing source files are contained.

        :return: A dictionary mapping source to destination paths for 'copy' operations.
        :raises ValueError: If the path provider is not the correct one for the operation.
        """
        self._check_path_provider(CopyPathProvider)

        files = self._get_files_to_copy()
        logging.debug(f"{files=}")
        return files

    @property
    def target_folder_path(self) -> Path:
        """The target folder path for the raw file operation, e.g. '/opt/airflow/mounts/backup/test2/2025_07'."""
        return self._target_folder_path

    @abstractmethod
    def _get_files_to_copy(self) -> dict[Path, Path]:
        """Actual implementation."""

    def get_files_to_move(self) -> dict[Path, Path]:
        """Get a dictionary mapping source file to destination paths for moving.

        Only existing sources are contained.

        :return: A dictionary mapping source to destination paths for 'move' operations.
        :raises ValueError: If the path provider is not the correct one for the operation.
        """
        self._check_path_provider(MovePathProvider)

        files = self._get_files_to_move()
        logging.debug(f"{files=}")
        return files

    @abstractmethod
    def _get_files_to_move(self) -> dict[Path, Path]:
        """Actual implementation."""

    def get_folder_to_remove(self) -> Path | None:
        """Get the absolute path of the folder to remove.

        None if no folder to be removed.
        """
        self._check_path_provider(RemovePathProvider)

        return self._get_folder_to_remove()

    @abstractmethod
    def _get_folder_to_remove(self) -> Path | None:
        """Actual implementation."""

    def get_files_to_remove(self) -> dict[Path, Path]:
        """Get a dictionary mapping source file to destination paths for comparing before removing the 'keys'.

        Only existing source files are contained.

        :return: A dictionary mapping source to destination paths for comparing before 'remove' operations.
        :raises ValueError: If the path provider is not the correct one for the operation.
        """
        self._check_path_provider(RemovePathProvider)

        files = self._get_files_to_copy()
        logging.debug(f"{files=}")
        return files

    def _get_source_files(self) -> list[Path]:
        """Get the absolute paths of all existing source files belonging to the raw file."""
        return self._acquisition_monitor.get_associated_files(
            self._source_folder_path, self._source_file_name
        )

    def main_file_path(self) -> Path:
        """Get the absolute path to the main file (i.e. the one to monitor)."""
        return self._acquisition_monitor.main_file_path()


class ThermoRawFileWriteWrapper(RawFileWriteWrapper):
    """Class wrapping Thermo-specific logic."""

    def _get_files_to_copy(self) -> dict[Path, Path]:
        """Get the mapping of source to destination path (both absolute) for the raw file."""
        # Thermo raw files consist of a single file
        src_paths = self._get_source_files()
        assert len(src_paths) <= 1
        dst_path = self._target_folder_path / self._target_file_name

        return {src_path: dst_path for src_path in src_paths}

    def _get_files_to_move(self) -> dict[Path, Path]:
        """Get a dictionary mapping source file to destination paths for moving."""
        return self._get_files_to_copy()

    def _get_folder_to_remove(self) -> Path | None:
        """Get the folder to remove."""
        return None


class SciexRawFileWriteWrapper(RawFileWriteWrapper):
    """Class wrapping Sciex-specific logic."""

    def _get_files_to_copy(self) -> dict[Path, Path]:
        """Get the mapping of source to destination paths (both absolute) for all files sharing the raw file stem."""
        files_to_copy = {}

        src_file_stem = Path(self._source_file_name).stem
        dst_file_stem = Path(self._target_file_name).stem

        for src_file_path in self._get_source_files():
            # resorting to string manipulation here, because of double-extensions (e.g. .wiff.scan)
            dst_file_name = Path(
                dst_file_stem + src_file_path.name.removeprefix(src_file_stem)
            )

            files_to_copy[src_file_path] = self._target_folder_path / dst_file_name

        return files_to_copy

    def _get_files_to_move(self) -> dict[Path, Path]:
        """Get a dictionary mapping source file to destination paths for moving."""
        return self._get_files_to_copy()

    def _get_folder_to_remove(self) -> Path | None:
        """Get the folder to remove."""
        return None


class BrukerRawFileWriteWrapper(RawFileWriteWrapper):
    """Class wrapping Bruker-specific logic."""

    def _get_files_to_copy(self) -> dict[Path, Path]:
        """Get the mapping of source to destination paths (both absolute) for all files in the raw file directory.

        Note that the code that does the copying must take care of creating the target directory if it does not exist.
        """
        src_base_path = self._source_folder_path / self._source_file_name
        dst_base_path = self._target_folder_path / self._target_file_name

        return {
            src_file_path: dst_base_path / src_file_path.relative_to(src_base_path)
            for src_file_path in self._get_source_files()
        }

    def _get_files_to_move(self) -> dict[Path, Path]:
        """Get a dictionary mapping of items that can be passed to a "move" command.

        In the case of Bruker, just map the folder name as "move" can handle it.
        """
        src_path = self._source_folder_path / self._source_file_name
        if not src_path.exists():
            return {}
        return {src_path: self._target_folder_path / self._target_file_name}

    def _get_folder_to_remove(self) -> Path | None:
        """Get the folder to remove.

        For Bruker instruments, the folder to remove is the source folder of the raw data.
        """
        return self._source_folder_path / self._source_file_name


class RawFileWrapperFactory:
    """Factory class for creating appropriate handlers based on instrument type."""

    _handlers: dict[str, dict[str, type]] = {  # noqa: RUF012
        InstrumentTypes.THERMO: {
            MONITOR: ThermoRawFileMonitorWrapper,
            COPIER: ThermoRawFileWriteWrapper,
        },
        InstrumentTypes.SCIEX: {
            MONITOR: SciexRawFileMonitorWrapper,
            COPIER: SciexRawFileWriteWrapper,
        },
        InstrumentTypes.BRUKER: {
            MONITOR: BrukerRawFileMonitorWrapper,
            COPIER: BrukerRawFileWriteWrapper,
        },
    }

    @classmethod
    def _create_handler(
        cls, handler_type: str, instrument_id: str, **kwargs
    ) -> Union["RawFileMonitorWrapper", "RawFileWriteWrapper"]:
        """Create a handler of the specified type for the given instrument.

        :param handler_type: The type of handler to create ('lister', 'monitor', or 'copier')
        :param instrument_id: The ID of the instrument
        :param args: Additional arguments to pass to the handler constructor
        :raises ValueError: If the instrument type or handler type is not supported
        """
        instrument_type = get_instrument_settings(instrument_id, InstrumentKeys.TYPE)
        handler_class = cls._handlers.get(instrument_type, {}).get(handler_type)

        if handler_class is None:
            raise ValueError(
                f"Unsupported instrument type or handler type for {instrument_id}: {instrument_type}, {handler_type}"
            )

        return handler_class(instrument_id, **kwargs)

    @classmethod
    def create_monitor_wrapper(
        cls,
        instrument_id: str,
        raw_file: RawFile | None = None,
        raw_file_original_name: str | None = None,
    ) -> RawFileMonitorWrapper:
        """Create an RawFileMonitorWrapper for the specified instrument and raw file.

        :param instrument_id: The ID of the instrument
        :param raw_file: The RawFile instance of the raw file to monitor
        :return: An instance of the appropriate RawFileMonitorWrapper subclass
        """
        return cast(
            "RawFileMonitorWrapper",
            cls._create_handler(
                MONITOR,
                instrument_id,
                raw_file=raw_file,
                raw_file_original_name=raw_file_original_name,
            ),
        )

    @classmethod
    def create_write_wrapper(
        cls,
        raw_file: RawFile,
        path_provider: type[PathProvider],
    ) -> RawFileWriteWrapper:
        """Create a RawFileWriteWrapper for the specified instrument and raw file.

        :param raw_file: a raw file object
        :param path_provider: the path provider class for the operation
        """
        instrument_id = raw_file.instrument_id
        return cast(
            "RawFileWriteWrapper",
            cls._create_handler(
                COPIER,
                instrument_id,
                raw_file=raw_file,
                path_provider=path_provider,
            ),
        )


def get_main_file_size_from_db(raw_file: RawFile) -> float | None:
    """Get the size in bytes of the main file from the `raw_file` object in the database.

    Returns None if the main file is not found in the `raw_file.file_info` dictionary.
    """
    file_info = raw_file.get_file_info()
    if file_info == {}:
        return None

    monitor_wrapper = RawFileWrapperFactory.create_monitor_wrapper(
        instrument_id=raw_file.instrument_id, raw_file=raw_file
    )

    # to enable size lookup in file_info in case of collisions, we need to replace the original name with the raw file id to
    main_file_name = monitor_wrapper.main_file_path().name.replace(
        raw_file.original_name, raw_file.id
    )

    file_sizes = [
        size
        for path, (size, *_hashes) in file_info.items()
        # this compares only file names, could be made more robust by comparing relative paths
        if Path(path).name == main_file_name
    ]

    if len(file_sizes) > 1:
        raise AirflowFailException(
            f"Found more than one item for {main_file_name}: got {file_sizes=} from {file_info}"
        )

    if len(file_sizes) == 1:
        return file_sizes[0]

    logging.warning(
        f"Main file {main_file_name} not found in raw file {file_info}, returning None."
    )

    return None
