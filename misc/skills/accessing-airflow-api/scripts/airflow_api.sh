#!/usr/bin/env bash
# Read-only access to the Airflow REST API.
#   airflow_api.sh login <base-url>   prompt for credentials, store base url and token
#   airflow_api.sh <api-path>         GET, e.g. /api/v2/monitor/health
set -euo pipefail

USAGE="usage: airflow_api.sh login <base-url> | <api-path>"
# outside of the repository, so the token cannot be committed
SESSION_FILE="${HOME}/.cache/alphakraken_airflow_session"

if [[ "${1:?${USAGE}}" == "login" ]]; then
  base_url="${2:?${USAGE}}"
  base_url="${base_url%/}"
  read -r -p "Airflow user: " username
  read -r -s -p "Airflow password: " password
  echo
  # credentials go via stdin so they do not show up in the process list
  token=$(jq -n --arg u "${username}" --arg p "${password}" '{username: $u, password: $p}' \
    | curl -sS --fail-with-body -X POST "${base_url}/auth/token" -H "Content-Type: application/json" -d @- \
    | jq -er '.access_token')
  mkdir -p "$(dirname "${SESSION_FILE}")"
  (umask 077 && printf '%s\n%s\n' "${base_url}" "${token}" > "${SESSION_FILE}")
  echo "Session stored in ${SESSION_FILE}"
  exit
fi

{ read -r base_url && read -r token; } < "${SESSION_FILE}"
curl -sS --fail-with-body -H "Authorization: Bearer ${token}" "${base_url}${1}"
