#!/bin/bash

# compose.sh for the self-contained demo: adds the demo's compose file and environment.
#
# example:
# misc/demo/compose_demo.sh --profile demo ps

set -e -u

DEMO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

cd "${DEMO_DIR}/../.."

export ENV=demo
export COMPOSE_FILE=docker-compose.yaml:misc/demo/docker-compose.demo.yaml

exec ./compose.sh "$@"
