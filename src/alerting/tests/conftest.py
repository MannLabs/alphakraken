"""Shared configuration for alerting tests."""

import os

# Webhook URLs are now configured via YAML settings.
# Test configuration is handled in shared/yamlsettings.py when ENV_NAME="_test_"


os.environ["ENV_NAME"] = "_test_"
