"""Environment for the tests of all components."""

import os

# Set before any component is imported: modules like `shared.path_views` read these at import time,
# and the first test folder to be collected decides what they see.
os.environ["ENV_NAME"] = "_test_"
os.environ["MOUNTS_PATH"] = "./tmp/test/mounts"
