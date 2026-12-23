#!/bin/bash

# A thin wrapper around docker compose

# example:
# ./compose.sh [compose-commands]

if [ "${ENV}" == "" ]; then
  echo "Please set the ENV variable, e.g. 'export ENV=local' (or 'export ENV=sandbox', 'export ENV=production')"
  exit 1
fi

# passed inline because docker compose sees only exported variables, which HOSTNAME is not
KRAKEN_HOSTNAME="${HOSTNAME:-$(hostname)}"
KRAKEN_HOSTNAME=$KRAKEN_HOSTNAME docker compose --env-file=config/.env-airflow --env-file=config/${ENV}.env "$@"
