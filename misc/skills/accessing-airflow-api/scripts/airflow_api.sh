#!/usr/bin/env bash
# Access to the Airflow REST API: read, and restart of failed tasks.
#   airflow_api.sh login <base-url>                           prompt for credentials, store base url and token
#   airflow_api.sh <api-path>                                 GET, e.g. /api/v2/monitor/health
#   airflow_api.sh clear-dry-run <dag_id> <run_id> <task_id>  show what `clear` would restart
#   airflow_api.sh clear <dag_id> <run_id> <task_id>          restart the failed task and its failed downstream tasks
set -euo pipefail

USAGE="usage: airflow_api.sh login <base-url> | <api-path> | clear-dry-run|clear <dag_id> <run_id> <task_id>"
# outside of the repository, so the token cannot be committed
SESSION_FILE="${HOME}/.cache/alphakraken_airflow_session"


command="${1:?${USAGE}}"

if [[ "${command}" == "login" ]]; then
  base_url="${2:?${USAGE}}"
  base_url="${base_url%/}"
  if [[ ! -t 0 ]]; then
    echo "login prompts for the password: run it in an interactive terminal." >&2
    exit 1
  fi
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

if [[ ! -f "${SESSION_FILE}" ]]; then
  echo "No session: run 'airflow_api.sh login <base-url>' first." >&2
  exit 1
fi
{ read -r base_url && read -r token; } < "${SESSION_FILE}"

if [[ "${command}" != "clear" && "${command}" != "clear-dry-run" ]]; then
  curl -sS --fail-with-body -H "Authorization: Bearer ${token}" "${base_url}${command}"
  exit
fi

dag_id="${2:?${USAGE}}"
run_id="${3:?${USAGE}}"
task_id="${4:?${USAGE}}"

post_clear() {
  # only_failed: tasks in another state are left alone. include_downstream: otherwise the
  # downstream tasks stay in upstream_failed and the run does not continue.
  jq -n --arg run_id "${run_id}" --arg task_id "${task_id}" --argjson dry_run "$1" \
    '{dry_run: $dry_run, dag_run_id: $run_id, task_ids: [$task_id], only_failed: true,
      include_downstream: true, include_upstream: false, include_past: false, include_future: false,
      reset_dag_runs: true}' \
    | curl -sS --fail-with-body -X POST "${base_url}/api/v2/dags/${dag_id}/clearTaskInstances" \
        -H "Authorization: Bearer ${token}" -H "Content-Type: application/json" -d @-
}

summarize() {
  jq -r '.task_instances[] | [.task_id, .map_index, .state, .try_number] | @tsv'
}

affected=$(post_clear true)
echo "Affected task instances of ${dag_id} / ${run_id} (task_id, map_index, state, try_number):"
summarize <<< "${affected}"

if [[ "$(jq '.task_instances | length' <<< "${affected}")" == "0" ]]; then
  echo "Nothing to clear: ${task_id} is not in a failed state in this run." >&2
  exit 1
fi

if [[ "${command}" == "clear-dry-run" ]]; then
  echo "Dry run, nothing changed."
  exit
fi

echo "Cleared:"
post_clear false | summarize
