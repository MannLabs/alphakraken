"""Download the demo raw files from MPIB datashare into misc/demo/raw_files.

Requires `pip install alphabase progressbar2`. Runs on the host, not in a container.

Set NUM_FILES to download only the first files.
"""

import os
from pathlib import Path

from alphabase.tools.data_downloader import DataShareDownloader

_SHARE_URL = "https://datashare.biochem.mpg.de/public.php/dav/files/XHPBc9nRAo2Wfd2"

NUM_FILES_AVAILABLE = 12
NUM_FILES_ENV_VAR = "NUM_FILES"

# The names lack the token of the demo project, which feed_instrument.sh adds when copying.
RAW_FILE_NAME_TEMPLATE = "20261202_OA2_Eno07_2p3min_JBMR_HeLa_200ng_F-40_HT_{:02d}.raw"

OUTPUT_DIR = Path(__file__).parent / "raw_files"


def main() -> None:
    """Download all demo raw files that are not present yet."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    num_files = int(os.getenv(NUM_FILES_ENV_VAR, str(NUM_FILES_AVAILABLE)))
    if not 1 <= num_files <= NUM_FILES_AVAILABLE:
        raise ValueError(f"{NUM_FILES_ENV_VAR} must be 1..{NUM_FILES_AVAILABLE}.")

    for file_number in range(1, num_files + 1):
        file_name = RAW_FILE_NAME_TEMPLATE.format(file_number)
        if (OUTPUT_DIR / file_name).exists():
            print(f"Already present, skipping: {file_name}")  # noqa: T201
            continue

        print(f"Downloading {file_name} ..")  # noqa: T201
        DataShareDownloader(
            url=f"{_SHARE_URL}/{file_name}", output_dir=str(OUTPUT_DIR)
        ).download()

    print(f"All demo raw files are in {OUTPUT_DIR}")  # noqa: T201


if __name__ == "__main__":
    main()
