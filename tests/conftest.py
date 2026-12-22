"""Environment for the tests of all components."""

import os
from pathlib import Path

# Set before any component is imported: modules like `shared.path_views` read these at import time,
# and the first test folder to be collected decides what they see.
os.environ["ENV_NAME"] = "_test_"
os.environ["MOUNTS_PATH"] = "./tmp/test/mounts"
# Airflow reads its configuration at import time
os.environ["AIRFLOW__CORE__PLUGINS_FOLDER"] = str(
    Path(__file__).parents[1] / "src/pipeline/plugins"
)
