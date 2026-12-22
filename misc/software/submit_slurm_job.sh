#!/usr/bin/env bash
#SBATCH --job-name=alphakraken
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --partition=p.<node>  # default, overridden by settings with a partition
####SBATCH --nodelist=<node>02,<node>03  # default, overridden by settings with a node list
####SBATCH --nice=9001
####SBATCH --cpus-per-task=8  # set by calling command
####SBATCH --mem=62G  # set by calling command
####SBATCH --time=02:00:00  # set by calling command

# SECURITY: keep this file writable by administrators only. AlphaKraken runs it on the cluster
# for every job, so anyone who can edit it can execute arbitrary code as the cluster user.

set -u -e
echo HOSTNAME=$HOSTNAME

# cluster-specific code:
module purge
module load anaconda/3/2023.03

# INPUT taken from environment variables:
# RAW_FILE_PATH # e.g. "/fs/pool/pool-backup/Test2/2024_07/20240606_OA1_Evo12_16min_JBMR_ADIAMA_HeLa_5ng_F-40_01.raw"
# SETTINGS_PATH # e.g. "/fs/pool/pool-alphakraken/settings/PID123"
# OUTPUT_PATH # e.g. "/fs/pool/pool-alphakraken/output/PID123/out_20240606_OA1_Evo12_16min_JBMR_ADIAMA_HeLa_5ng_F-40_01.raw"
# SOFTWARE_TYPE # e.g. "alphadia" or "custom"
# CUSTOM_COMMAND # e.g. "/fs/home/alphakraken/software/custom1.2.3 --qvalue 0.01 --f /path/to/file.raw ..."
# All variables set by AlphaKraken are also visible to the command, cf. run_alphadia.sh.


echo RAW_FILE_PATH=${RAW_FILE_PATH}
echo SETTINGS_PATH=${SETTINGS_PATH}
echo OUTPUT_PATH=${OUTPUT_PATH}
echo SOFTWARE_TYPE=${SOFTWARE_TYPE}
echo CUSTOM_COMMAND=${CUSTOM_COMMAND}

echo INPUT INFORMATION ">>>>>>"
if [ -d "$RAW_FILE_PATH" ]; then
  # RAW_FILE_PATH is a directory
  du -s ${RAW_FILE_PATH}/*
  find ${RAW_FILE_PATH} -type f -exec md5sum {} +
  stat ${RAW_FILE_PATH}/*
else
  # RAW_FILE_PATH is a file
  du -s ${RAW_FILE_PATH}
  md5sum ${RAW_FILE_PATH}
  stat ${RAW_FILE_PATH}
fi

echo "<<<<<<"


echo Creating output path ..
mkdir -p ${OUTPUT_PATH}
cd ${OUTPUT_PATH}

# output directory could already exists at this stage if 'output_exists_mode' variable it set
echo OUTPUT_PATH ">>>>>>"
set +e
du -s ${OUTPUT_PATH}/*
md5sum ${OUTPUT_PATH}/*
stat ${OUTPUT_PATH}/*
set -e
echo "<<<<<<"

##################### SCIEX HACK pt. 1 ###############
# Sciex files cannot be opened in read-only mode, so we create
# a temporary directory in the output folder and copy the files there.
# After quanting, this temporary directory is removed (see pt. 2)

strip_all_extensions() {
    # strip all extensions off a path, e.g. "/fs/pool/filename.ext1.ext2" -> "/fs/pool/filename"
    local path="$1"
    while [[ "$path" == *.* ]]; do
        path="${path%.*}"
    done
    echo "$path"
}

if [[ ${RAW_FILE_PATH} == *.wiff ]]; then
  echo copying over raw files to tmp_raw_data ..
  mkdir -p "${OUTPUT_PATH}/tmp_raw_data"

  stripped_path=$(strip_all_extensions "$RAW_FILE_PATH")
  cp "${stripped_path}".wiff "${OUTPUT_PATH}/tmp_raw_data"
  cp "${stripped_path}".wiff2 "${OUTPUT_PATH}/tmp_raw_data"
  cp "${stripped_path}".wiff.scan "${OUTPUT_PATH}/tmp_raw_data"
  echo .. copying done

  raw_file_name_stem=$(basename $stripped_path)
  # a command reading RAW_FILE_PATH from the environment (e.g. run_alphadia.sh) gets the copy;
  # a path already substituted into CUSTOM_COMMAND is not updated
  RAW_FILE_PATH="${OUTPUT_PATH}/tmp_raw_data/${raw_file_name_stem}.wiff"
  echo updated RAW_FILE_PATH=${RAW_FILE_PATH}

  du -s "${OUTPUT_PATH}/tmp_raw_data/"*
  md5sum "${OUTPUT_PATH}/tmp_raw_data/"*
  stat "${OUTPUT_PATH}/tmp_raw_data/"*

fi
##################### SCIEX HACK END #####################

echo "Running software.."
echo "Command: ${CUSTOM_COMMAND}"
echo "Check the logs in ${OUTPUT_PATH}/job_log.txt"

set +e
${CUSTOM_COMMAND} > ${OUTPUT_PATH}/job_log.txt 2>&1
software_exit_code=$?  # this line must immediately follow the command
set -e

echo OUTPUT_PATH ">>>>>>"
set +e
du -s ${OUTPUT_PATH}/*
md5sum ${OUTPUT_PATH}/*
stat ${OUTPUT_PATH}/*
set -e
echo "<<<<<<"

echo SOFTWARE EXIT CODE ">>>>>>"
echo $software_exit_code
echo "<<<<<<"


##################### SCIEX HACK pt. 2 ###############
# remove very defensively (file by file, then empty dir)
if [[ ${RAW_FILE_PATH} == *.wiff ]]; then
  echo removing tmp_raw_data ..
  ls -l "${OUTPUT_PATH}/tmp_raw_data/"*
  rm "${OUTPUT_PATH}/tmp_raw_data/${raw_file_name_stem}.wiff"
  rm "${OUTPUT_PATH}/tmp_raw_data/${raw_file_name_stem}.wiff2"
  rm "${OUTPUT_PATH}/tmp_raw_data/${raw_file_name_stem}.wiff.scan"
  echo .. done removing
fi
##################### SCIEX HACK END #####################

if [ ! "$software_exit_code" -eq 0 ]; then
    echo got nonzero exit code $software_exit_code
    exit $software_exit_code
fi
