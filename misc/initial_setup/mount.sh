#!/bin/bash

# A little helper for mounting.
# Will read the mount data from the environment-specific alphakraken.yaml file and the mounts folder
# (MOUNTS_PATH) from the environment-specific .env file, then do the mounting or create fstab entries.

# IMPORTANT NOTE: it is absolutely crucial that the mounts are set correctly in the respective alphakraken.yaml file!
# Make sure the data (user names, ip addresses) are always up to date!
# If you need to change this script, do so with caution and test it on a sandbox first!

# This could be used to loop over all instruments:
# for i in $(python3 -c "import yaml, sys; print(' '.join(yaml.safe_load(open(sys.argv[1]))[sys.argv[2]].keys()))" config/alphakraken.${ENV}.yaml instruments); do ./misc/initial_setup/mount.sh $i; done

if [ "$ENV" == "" ]; then
  echo "Please set the ENV variable, e.g. 'export ENV=local' (or 'export ENV=sandbox', 'export ENV=production')"
  exit 1
fi

set -e -u

# keep in sync with shared.keys.InternalPaths.LOCAL_DIR_SENTINEL_FILE
LOCAL_DIR_SENTINEL_FILE=alphakraken_local_dir_sentinel

if [ -z "${1:-}" ] ; then
  echo "Usage: $0 <entity> [fstab|mount|umount]"
  echo "<entity> can be an instrument name (e.g. test1, ..) or a special folder (airflow_logs, backup, or output)."
  echo "If 'fstab' is passed, an entry for the /etc/fstab file will be created."
  echo "If 'mount' is passed, the source folder will be mounted to the target folder."
  echo "If 'umount' is passed, the target folder will be unmounted first, before mounting the source folder to the target folder."
  echo "All actions protect the (unmounted) target folder: it gets a '${LOCAL_DIR_SENTINEL_FILE}' sentinel file and is made immutable (chattr +i), cf. docs/deployment.md."
  echo
  echo "Example 1: $0 airflow_logs fstab"
  echo "Example 2: $0 test1 mount"
  echo "Example 3: $0 backup umount"
  exit 1
fi

# arguments:
ENTITY=$1 # instrument name as defined in alphakraken.yaml, e.g. test1
ACTION=${2:-fstab}  # set to "umount" for unmounting first, "fstab" for generating entry

FILE_NAME=config/alphakraken.${ENV}.yaml
if [ ! -f $FILE_NAME ]; then
   echo Configuration file $FILE_NAME not found.
   exit 1
fi

get_data() {
  # get a certain information (key) for an entity from alphakraken.yaml ($FILE_NAME)
  local entity_type=$1
  local entity=$2
  local key=$3
  python3 -c 'import yaml, sys; print(yaml.safe_load(open(sys.argv[1]))[sys.argv[2]][sys.argv[3]][sys.argv[4]])' "$FILE_NAME" "$entity_type" "$entity" "$key"
}

# a little hack to look up the correct information
# the mount target below MOUNTS_PATH is the entity name, cf. docker-compose.yaml
if [[ "$ENTITY" == "backup" || "$ENTITY" == "output" || "$ENTITY" == "airflow_logs" ]]; then
  ENTITY_TYPE="mounts"
  MOUNT_TARGET="$ENTITY"
else
  ENTITY_TYPE="instruments"
  MOUNT_TARGET="instruments/$ENTITY"
fi

# read literally: the file is docker-compose KEY=VALUE, not shell, so sourcing it would execute
# metacharacters in a value, e.g. a password containing `$(`, a backtick or `>`
MOUNTS_PATH=$(sed -n 's/^MOUNTS_PATH=//p' "config/${ENV}.env" | tail -1)
if [ -z "$MOUNTS_PATH" ]; then
  echo "Could not read MOUNTS_PATH from config/${ENV}.env. It must be set."
  exit 1
fi
USERNAME=$(get_data $ENTITY_TYPE $ENTITY username)
MOUNT_SRC="$(get_data $ENTITY_TYPE $ENTITY mount_src)"

MOUNT_TARGET=$MOUNTS_PATH/$MOUNT_TARGET

isMounted() { findmnt "$1" > /dev/null && echo 1 || echo 0; }
isImmutable() { lsattr -d "$1" | cut -d' ' -f1 | grep -q i && echo 1 || echo 0; }

# sentinel file + immutable folder make a lost mount visible and prevent writing into the local folder, cf. docs/deployment.md
# must only be called when the target is not mounted, otherwise the sentinel would end up on the share
protectTarget() {
  if [ ! -e "$MOUNT_TARGET/$LOCAL_DIR_SENTINEL_FILE" ]; then
    sudo chattr -i "$MOUNT_TARGET"
    touch "$MOUNT_TARGET/$LOCAL_DIR_SENTINEL_FILE"
  fi
  if [ $(isImmutable $MOUNT_TARGET) == 0 ]; then
    sudo chattr +i "$MOUNT_TARGET"
  fi
  lsattr -d "$MOUNT_TARGET"
}

if [ "${ACTION}" == "fstab" ]; then
  # messages go to stderr so that stdout can be redirected into fstab
  if [ ! -e "$MOUNT_TARGET" ]; then
    echo "WARNING: '${MOUNT_TARGET}' does not exist, cannot protect it. Create it and re-run." >&2
  elif [ $(isMounted $MOUNT_TARGET) == 0 ]; then
    protectTarget >&2
  fi
  # file_mode & dir_mode sometime required to prevent a read-only mount
  # noperm: the client strips write bits for the Windows READONLY attribute (e.g. set by instrument software), let the server decide instead
  echo "${MOUNT_SRC// /\\040}" "${MOUNT_TARGET// /\\040}" cifs username=$USERNAME,password=SET_PASSWORD,uid=$(id -u),gid=$(id -g),file_mode=0755,dir_mode=0755,noperm 0 0
  exit 0
fi

echo MOUNT_SRC=$MOUNT_SRC
echo MOUNT_TARGET=$MOUNT_TARGET
echo USERNAME=$USERNAME
echo ENV=$ENV

echo "Are you sure you want to continue? (ENTER to continue, CTRL-C to abort)"
read IGNORE


# to prevent mounting into the wild the user needs to create the mounts dir
if [ ! -e $MOUNT_TARGET ]; then
  echo Mounts directory does not exist. Check if it is correct: \'${MOUNT_TARGET}\'. Create it if desired.
  exit 1
fi

if [ -n "$(find $MOUNT_TARGET -mindepth 1 -maxdepth 1 -not -name "$LOCAL_DIR_SENTINEL_FILE")" ] && [ $(isMounted $MOUNT_TARGET) == 0 ]; then
  echo "Mount target path is not a mount and is not empty: '${MOUNT_TARGET}'"
  echo "Check if data has been written to a local folder by accident and take care of it (e.g. move it away)."
  exit 1
fi

echo mounting "$MOUNT_SRC" to "$MOUNT_TARGET"

if [ "${ACTION}" == "umount" ]; then
  if [ $(isMounted $MOUNT_TARGET) == 0 ]; then
    echo "Nothing to unmount, $MOUNT_TARGET is not mounted."
    exit
  fi
  echo unmounting "$MOUNT_TARGET" ...
  sudo umount "$MOUNT_TARGET"
elif [ $(isMounted $MOUNT_TARGET) == 1 ]; then
  echo "'${MOUNT_TARGET}' is already mounted. Use the 'umount' action to remount."
  exit 1
fi

protectTarget

# pass user id (uid) and group id (gid) otherwise would be mounted as root
sudo mount -t cifs -o username=$USERNAME,uid=$(id -u),gid=$(id -g),noperm "$MOUNT_SRC" "$MOUNT_TARGET"

echo contents of  "$MOUNT_TARGET":
ls "$MOUNT_TARGET"
