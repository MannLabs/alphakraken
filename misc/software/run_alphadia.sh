#!/usr/bin/env bash

# Runs alphaDIA on one raw file: the command of settings with software type `alphadia`.
# Must be in the `software` location of the runner, next to submit_slurm_job.sh, and executable.
#
# SECURITY: keep this file writable by administrators only. AlphaKraken runs it on the cluster
# for every alphaDIA job, so anyone who can edit it can execute arbitrary code as the cluster user.

set -u -e

export TQDM_MININTERVAL=10  # avoid lots of tqdm outputs

# INPUT taken from environment variables:
# RAW_FILE_PATH # e.g. "/fs/pool/pool-backup/Test2/2024_07/20240606_OA1_Evo12_16min_JBMR_ADIAMA_HeLa_5ng_F-40_01.raw"
# SETTINGS_PATH # e.g. "/fs/pool/pool-alphakraken/settings/PID123"
# OUTPUT_PATH # e.g. "/fs/pool/pool-alphakraken/output/PID123/out_20240606_OA1_Evo12_16min_JBMR_ADIAMA_HeLa_5ng_F-40_01.raw"
# SPECLIB_FILE_NAME # e.g."hela_hybrid.small.hdf"
# FASTA_FILE_NAME # e.g. 2024_01_12_human.fasta
# CONFIG_FILE_NAME #e.g. "config.yaml"
# SOFTWARE # e.g. alphadia-1.6.2
# NUM_THREADS # e.g. 8

# these are determined by convention:
CONDA_ENV=$SOFTWARE

CONFIG_FILE_PATH="${SETTINGS_PATH}/${CONFIG_FILE_NAME}"

echo CONFIG_FILE_PATH=${CONFIG_FILE_PATH}
echo CONDA_ENV=${CONDA_ENV}

echo CONFIG_FILE:
echo size and md5sum: $(du -s ${CONFIG_FILE_PATH}) $(md5sum ${CONFIG_FILE_PATH})
cat ${CONFIG_FILE_PATH}

# here we assume that at least one of these is set
SPECLIB_COMMAND=""
FASTA_COMMAND=""
if [ -n "$FASTA_FILE_NAME" ]; then
  FASTA_FILE_PATH="${SETTINGS_PATH}/${FASTA_FILE_NAME}"
  echo FASTA_FILE_PATH=${FASTA_FILE_PATH}
  echo FASTA_FILE size and md5sum: $(du -s ${FASTA_FILE_PATH}) $(md5sum ${FASTA_FILE_PATH})
  FASTA_COMMAND="--fasta ${FASTA_FILE_PATH}"
fi
if [ -n "$SPECLIB_FILE_NAME" ]; then
  SPECLIB_FILE_PATH="${SETTINGS_PATH}/${SPECLIB_FILE_NAME}"
  echo SPECLIB_FILE_PATH=${SPECLIB_FILE_PATH}
  echo SPECLIB size and md5sum: $(du -s ${SPECLIB_FILE_PATH}) $(md5sum ${SPECLIB_FILE_PATH})
  SPECLIB_COMMAND="--library ${SPECLIB_FILE_PATH}"
fi

echo CONDA_ENV ">>>>>>"
conda info
conda run -n $CONDA_ENV pip freeze
echo "<<<<<<"

echo MONO_VERSION ">>>>>>"
conda run -n $CONDA_ENV mono --version
echo "<<<<<<"

echo "Running alphadia.."
echo "Check the logs in ${OUTPUT_PATH}/log.txt"

set +e
conda run -n $CONDA_ENV alphadia \
    --file "${RAW_FILE_PATH}" \
    ${SPECLIB_COMMAND} \
    ${FASTA_COMMAND} \
    --config "${CONFIG_FILE_PATH}" \
    --output "${OUTPUT_PATH}" \
    --config-dict "{\"general\": {\"thread_count\": $NUM_THREADS}}"
software_exit_code=$?  # this line must immediately follow the `conda run ..` command
set -e

exit $software_exit_code
