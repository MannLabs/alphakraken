#!/bin/bash

# Minimal quanting software to check that a runner starts jobs: prints all variables available
# to the job and writes a slim log file into the output folder.
#
# Usage:
#   hello_world.sh [any arguments]
#
# Set it as `software` of a settings entry with software type `custom`; the arguments come
# from `config_params`.

set -u -e

LOG_FILE_NAME=hello_world.log

echo "hello world"
echo "args: $*"

echo "--- variables ---"
env | sort
echo "--- end of variables ---"

{
  echo "time: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "host: $(hostname)"
  echo "user: $(whoami)"
  echo "raw file: ${RAW_FILE_PATH}"
} > "${OUTPUT_PATH}/${LOG_FILE_NAME}"
