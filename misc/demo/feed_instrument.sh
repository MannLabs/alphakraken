#!/bin/bash

# Fakes an instrument acquiring one raw file every INTERVAL_S seconds: sleeps, then copies the next
# source file into the demo instrument folder with the project token and a timestamp appended to its
# name. Cycles through the source files forever.
#
# Note that an acquisition is considered finished once the *next* file shows up in the instrument
# folder (cf. AcquisitionMonitor), so this interval is what paces the whole pipeline.
#
# A file is only copied if there is enough free disk space for it and for the pool backup copy that
# follows; otherwise the acquisition is skipped and retried at the next interval.
#
# Run in the foreground to watch it, or detached:
#   nohup misc/demo/feed_instrument.sh > misc/demo/.state/feeder.log 2>&1 &

set -e -u

DEMO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

SOURCE_DIR=${SOURCE_DIR:-${DEMO_DIR}/raw_files}
TARGET_DIR=${TARGET_DIR:-${DEMO_DIR}/mounts/instruments/demo1}
INTERVAL_S=${INTERVAL_S:-$((43 * 4))}
# as an underscore-separated token it associates the files with the project seeded by seed_db.py
PROJECT_ID=ADIAMA
# a file that gets acquired is also copied to the pool backup, hence twice its size, plus 10% headroom
REQUIRED_SPACE_PERCENT=${REQUIRED_SPACE_PERCENT:-220}
BYTES_PER_KIB=1024

SOURCE_FILES=()
while IFS= read -r source_file; do
  SOURCE_FILES+=("$source_file")
done < <(find "$SOURCE_DIR" -maxdepth 1 -name '*.raw' 2> /dev/null | sort)

if [ ${#SOURCE_FILES[@]} -eq 0 ]; then
  echo "No .raw files in ${SOURCE_DIR}. Run 'python misc/demo/download_raw_files.py' first."
  exit 1
fi

if [ ! -d "$TARGET_DIR" ]; then
  echo "Target folder ${TARGET_DIR} does not exist. Run 'misc/demo/setup_demo.sh' first."
  exit 1
fi

echo "Feeding ${#SOURCE_FILES[@]} raw file(s) from ${SOURCE_DIR} to ${TARGET_DIR} every ${INTERVAL_S}s."

i=0
while true; do
  sleep "$INTERVAL_S"

  source_file=${SOURCE_FILES[$i]}

  # `wc` and `df -Pk` rather than `stat -c` and `df -B1`, which only exist on Linux
  required=$(($(wc -c < "$source_file") * REQUIRED_SPACE_PERCENT / 100))
  available=$(($(df -Pk "$TARGET_DIR" | awk 'NR==2 {print $4}') * BYTES_PER_KIB))
  if [ "$available" -lt "$required" ]; then
    # not advancing the index: the same file is retried next interval, by which time the hourly
    # pruner may have freed up space again
    echo "$(date +%Y-%m-%dT%H:%M:%S) skipping $(basename "$source_file"): ${available} bytes available on ${TARGET_DIR}, ${required} required"
    continue
  fi

  stem=$(basename "$source_file" .raw)
  # ':' is not allowed in raw file names, cf. src/shared/validation.py
  target_file="${TARGET_DIR}/${stem}_${PROJECT_ID}_$(date +%Y%m%d-%H%M%S).raw"

  echo "$(date +%Y-%m-%dT%H:%M:%S) acquiring $(basename "$target_file")"
  # copied in place rather than written to a temp file and moved: a partially written file is what a
  # real acquisition looks like, and the acquisition monitor is built to handle it
  cp "$source_file" "$target_file"

  i=$(((i + 1) % ${#SOURCE_FILES[@]}))
done
