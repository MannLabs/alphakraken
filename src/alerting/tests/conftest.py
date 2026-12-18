"""Shared configuration for alerting tests."""

import os
import sys
from pathlib import Path

# Add alerting directory to sys.path so that 'alerts' and 'messenger' can be imported
# This mimics the runtime behavior where PYTHONPATH includes the alerting directory
alerting_dir = Path(__file__).parent.parent
if str(alerting_dir) not in sys.path:
    sys.path.insert(0, str(alerting_dir))

# Webhook URLs are now configured via YAML settings.
# Test configuration is handled in shared/yamlsettings.py when ENV_NAME="_test_"


os.environ["ENV_NAME"] = "_test_"
