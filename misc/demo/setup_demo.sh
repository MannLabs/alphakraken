#!/bin/bash

# Sets up the self-contained AlphaKraken demo from scratch. Safe to re-run: everything is rendered
# or reconciled.
#
# The components are served below the path prefix "alphakraken". To serve them below a UUID
# instead, put it into misc/demo/.state/uuid first, cf. misc/demo/README.md.
#
# Set DEMO_HOST to the host name the demo is reached under (Airflow needs it up front, as it
# generates absolute URLs). Default: localhost, i.e. reachable from this machine only.
#
# Set DEMO_SCHEME=https to serve with TLS, which needs a certificate in certs/. Default: http.
#
# Does not start the feeder, cf. misc/demo/README.md.

set -e -u

DEMO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_DIR=$(cd "${DEMO_DIR}/../.." && pwd)

STATE_DIR=${DEMO_DIR}/.state
MOUNTS_DIR=${DEMO_DIR}/mounts
INSTRUMENT=demo1

DEMO_HOST=${DEMO_HOST:-localhost}
DEMO_SCHEME=${DEMO_SCHEME:-http}

MSQC_IMAGE=alphakraken-msqc

# path prefix all components are served behind, unless ${STATE_DIR}/uuid holds another one
DEFAULT_PATH_PREFIX=alphakraken

cd "$REPO_DIR"

# ########################################### PREFLIGHT

case "$DEMO_SCHEME" in
  https)
    for cert in certs/fullchain.pem certs/privkey.pem; do
      if [ ! -f "$cert" ]; then
        echo "Missing ${cert}. DEMO_SCHEME=https needs the certificate."
        exit 1
      fi
    done
    NGINX_LISTEN="443 ssl"
    # keep the TLS-only block of the nginx template, drop only its marker lines
    TLS_ONLY_BLOCK_SED='/__TLS_ONLY_[A-Z]*__/d'
    ;;
  http)
    NGINX_LISTEN="80"
    TLS_ONLY_BLOCK_SED='/__TLS_ONLY_BEGIN__/,/__TLS_ONLY_END__/d'
    ;;
  *)
    echo "Unknown DEMO_SCHEME '${DEMO_SCHEME}', use 'https' or 'http'."
    exit 1
    ;;
esac

if [ ! -f config/.env-airflow ]; then
  echo "AIRFLOW_UID=${SUDO_UID:-$(id -u)}" > config/.env-airflow
  echo "Created config/.env-airflow."
fi

if [ ! -S /var/run/docker.sock ]; then
  echo "Missing /var/run/docker.sock. The 'docker' job engine starts the quanting containers through it."
  exit 1
fi
if [ "$(uname)" = "Darwin" ]; then
  # Docker Desktop: the socket is root:root inside the containers, whatever its group on the host
  DOCKER_GID=0
else
  DOCKER_GID=$(stat -c '%g' /var/run/docker.sock)
fi

# ########################################### RENDER CONFIGURATION

mkdir -p "$STATE_DIR"

if [ -f "${STATE_DIR}/uuid" ]; then
  UUID=$(cat "${STATE_DIR}/uuid")
else
  UUID=$DEFAULT_PATH_PREFIX
fi

render() {
  sed -e "s|__UUID__|${UUID}|g" \
    -e "s|__DEMO_HOST__|${DEMO_HOST}|g" \
    -e "s|__SCHEME__|${DEMO_SCHEME}|g" \
    -e "s|__NGINX_LISTEN__|${NGINX_LISTEN}|g" \
    -e "$TLS_ONLY_BLOCK_SED" \
    -e "s|__ABS_MOUNTS_PATH__|${MOUNTS_DIR}|g" \
    -e "s|__DOCKER_GID__|${DOCKER_GID}|g" \
    "$1" > "$2"
  echo "  rendered $2"
}

echo "Rendering configuration for ${DEMO_SCHEME}://${DEMO_HOST}:"
render "${DEMO_DIR}/templates/demo.env.template" config/demo.env
render "${DEMO_DIR}/templates/alphakraken.demo.yaml.template" config/alphakraken.demo.yaml
render "${DEMO_DIR}/templates/nginx.demo.conf.template" "${STATE_DIR}/nginx.conf"
render "${DEMO_DIR}/templates/landing.html.template" "${STATE_DIR}/landing.html"

mkdir -p "${MOUNTS_DIR}/instruments/${INSTRUMENT}" \
  "${MOUNTS_DIR}/backup/${INSTRUMENT}" \
  "${MOUNTS_DIR}/output" \
  "${MOUNTS_DIR}/settings/config" \
  "${MOUNTS_DIR}/settings/fasta" \
  "${MOUNTS_DIR}/settings/speclib" \
  "${MOUNTS_DIR}/airflow_logs" \
  "${DEMO_DIR}/raw_files"

# with sudo, the folders belong to root, but the workers and the feeder write to them as normal user
if [ "$(id -u)" -eq 0 ]; then
  AIRFLOW_UID=$(sed -n 's/^AIRFLOW_UID=//p' config/.env-airflow)
  chown -R "$AIRFLOW_UID" "$MOUNTS_DIR" "${DEMO_DIR}/raw_files" "$STATE_DIR"
fi

# ########################################### BUILD AND START

echo "Building the ${MSQC_IMAGE} image .."
docker build -t "$MSQC_IMAGE" src/msqc-extractor

# Also the one-off services (airflow-init, airflow-cli), which `up --build` below would not cover:
# a stale image of another Airflow version would migrate the database to the wrong schema.
echo "Building the images .."
"${DEMO_DIR}/compose_demo.sh" --profile demo --profile airflow-init --profile debug build

# `run --rm` rather than `up`: it fails this script if the initialization fails, and leaves no
# container behind that would refer to a network removed by `compose down`.
echo "Initializing the Airflow database .."
"${DEMO_DIR}/compose_demo.sh" --profile dbs run --rm airflow-init

echo "Starting the demo .."
"${DEMO_DIR}/compose_demo.sh" --profile demo up -d

# `up` leaves a running nginx alone, which then keeps serving the previously rendered configuration
"${DEMO_DIR}/compose_demo.sh" --profile demo restart nginx-demo

# ########################################### CONFIGURE

retry() {
  local description=$1
  shift
  for _ in $(seq 30); do
    if "$@" > /dev/null 2>&1; then
      return 0
    fi
    sleep 10
  done
  echo "Timed out waiting for: ${description}"
  return 1
}

echo "Waiting for the Airflow api-server .."
retry "airflow api-server" curl -sf "http://127.0.0.1:28080/${UUID}/airflow/api/v2/monitor/health"

airflow_cli() {
  "${DEMO_DIR}/compose_demo.sh" --profile debug run --rm airflow-cli bash -c "$1"
}

echo "Configuring Airflow .."
airflow_cli "airflow pools set file_copy_pool 3 'concurrent file transfers'"

for dag_id in "instrument_watcher.${INSTRUMENT}" \
  "acquisition_handler.${INSTRUMENT}" \
  "acquisition_processor.${INSTRUMENT}" \
  "file_mover.${INSTRUMENT}" \
  file_remover; do
  echo "  unpausing ${dag_id}"
  retry "DAG ${dag_id} to be parsed" airflow_cli "airflow dags unpause ${dag_id}"
done

# not going through retry(): the seed script's stdin has to be re-read on every attempt, and its
# output is worth seeing
echo "Seeding the database .."
for _ in $(seq 30); do
  if "${DEMO_DIR}/compose_demo.sh" --profile demo exec -T webapp python - < "${DEMO_DIR}/seed_db.py"; then
    seeded=true
    break
  fi
  sleep 10
done
if [ "${seeded:-false}" != "true" ]; then
  echo "Timed out waiting for: the database to accept the seed"
  exit 1
fi

# ########################################### REPORT

cat <<EOF

The demo is up:

  landing   ${DEMO_SCHEME}://${DEMO_HOST}/${UUID}/demo
  webapp    ${DEMO_SCHEME}://${DEMO_HOST}/${UUID}/
  airflow   ${DEMO_SCHEME}://${DEMO_HOST}/${UUID}/airflow/   (airflow / airflow)
  mcp       ${DEMO_SCHEME}://${DEMO_HOST}/${UUID}/mcp
  rest api  ${DEMO_SCHEME}://${DEMO_HOST}/${UUID}/api/docs

Start the acquisition feeder (once misc/demo/raw_files is populated by download_raw_files.py):

  nohup misc/demo/feed_instrument.sh > ${STATE_DIR}/feeder.log 2>&1 &

For a long-running demo, bound the disk usage out the backup dir by adding this to your crontab (\`crontab -e\`):

  0 * * * * ${DEMO_DIR}/prune_demo_data.sh >> ${STATE_DIR}/prune.log 2>&1
EOF
