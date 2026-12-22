"""Utility functions for SSH operations."""

import logging
from time import sleep

from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowFailException,
    AirflowNotFoundException,
)
from paramiko.ssh_exception import SSHException

from pipeline.lib.common.constants import (
    CLUSTER_SSH_COMMAND_TIMEOUT,
    CLUSTER_SSH_CONNECTION_TIMEOUT,
    CLUSTER_SSH_EXIT_STATUSES_RETRY_IMMEDIATELY,
    CLUSTER_SSH_MAX_CONNECTIONS,
    CLUSTER_SSH_MAX_TRIES,
    CLUSTER_SSH_MAX_TRIES_FAIL_FAST,
    CLUSTER_SSH_RETRY_DELAY_S,
)
from pipeline.lib.common.utils import truncate_string


def ssh_execute(
    command: str,
    ssh_connection_id_prefix: str,
    *,
    fail_fast: bool = False,
) -> str:
    """Execute the given `command` over one of the SSH connections with the given prefix.

    Sometimes the SSH command returns a nonzero exit status '254' or empty byte string,
    in this case it is retried until it is 0 and nonempty, for a limited number of tries.
    Each retry uses the next connection. Exit status 254 retries right away, as the
    next connection usually works; other failures wait increasingly long.

    :param fail_fast: If True, give up after a few tries without waiting in between, with an exception that lets Airflow retry the task.
    :raises AirflowFailException: If the command failed too often.
    :raises AirflowException: If the command failed too often and `fail_fast` is True.
    """
    max_tries = CLUSTER_SSH_MAX_TRIES_FAIL_FAST if fail_fast else CLUSTER_SSH_MAX_TRIES
    call_count = 0
    retry_delay_s = 0
    str_stdout = None
    while True:
        if call_count >= max_tries:
            logging.error(f"Execution of SSH command failed too often: {command=}")
            msg = "Execution of SSH command failed too often."
            if fail_fast:
                # a waiting task does not occupy a worker slot, a waiting loop does
                raise AirflowException(msg)
            raise AirflowFailException(msg)

        sleep(retry_delay_s)
        call_count += 1
        retry_delay_s = 0 if fail_fast else CLUSTER_SSH_RETRY_DELAY_S * call_count

        ssh_hook = None
        try:
            ssh_hook = get_cluster_ssh_hook(
                attempt_no=call_count - 1,
                ssh_connection_id_prefix=ssh_connection_id_prefix,
            )
            exit_status, agg_stdout, agg_stderr = ssh_hook.exec_ssh_client_command(
                ssh_hook.get_conn(),
                command,
                timeout=60,
                get_pty=False,
                environment={},
            )
        except (
            SSHException,  # "Timeout opening channel."
            AirflowException,  # "SSH command timed out"
            TimeoutError,
        ) as e:
            logging.warning(f"Exception while executing SSH command: {e}")
            continue
        finally:
            if ssh_hook is not None and ssh_hook.client is not None:
                ssh_hook.client.close()

        str_stdout = _byte_to_string(agg_stdout)
        str_stdout_trunc = truncate_string(str_stdout)

        logging.info(
            f"ssh command call #{call_count} returned: {exit_status=} {str_stdout_trunc=} {agg_stderr=}"
        )

        if exit_status in CLUSTER_SSH_EXIT_STATUSES_RETRY_IMMEDIATELY:
            retry_delay_s = 0
            continue

        # in rare cases, exit_status=0 but agg_stderr contains an error message
        error_messages = ["Batch job submission failed"]
        if (str_stderr := _byte_to_string(agg_stderr)) and any(
            e in str_stderr for e in error_messages
        ):
            logging.warning(f"SSH command returned error: {str_stderr}")
            continue

        if exit_status == 0 and agg_stdout not in [b"", b"\n"]:
            break

    assert str_stdout is not None  # for type checker

    return str_stdout


def _byte_to_string(input_: bytes | None) -> str | None:
    """Convert the given `input_` to a string, return None if None is passed."""
    if input_ is None:
        return None

    return input_.decode("utf-8").strip()


def get_cluster_ssh_hook(
    ssh_connection_id_prefix: str,
    attempt_no: int,
    conn_timeout: int = CLUSTER_SSH_CONNECTION_TIMEOUT,
    cmd_timeout: int = CLUSTER_SSH_COMMAND_TIMEOUT,
) -> SSHHook:
    """Get an SSH hook for the compute cluster.

    :param ssh_connection_id_prefix: Prefix of the Airflow connection IDs to choose from.
    :param attempt_no: The attempt number to select the SSH connection ID. Will return a different connection ID on each attempt.
    :param conn_timeout: Connection timeout in seconds.
    :param cmd_timeout: Command execution timeout in seconds.

    The connections need to be defined in the Airflow UI as `<prefix>_1`, `<prefix>_2`, ... without gaps.
    """
    # workers cannot list connections, so probe the ids until the first missing one
    hooks: list[SSHHook] = []
    for n in range(1, CLUSTER_SSH_MAX_CONNECTIONS + 1):
        try:
            hooks.append(
                SSHHook(
                    ssh_conn_id=f"{ssh_connection_id_prefix}_{n}",
                    conn_timeout=conn_timeout,
                    cmd_timeout=cmd_timeout,
                )
            )
        except AirflowNotFoundException:  # noqa: PERF203 probing is the purpose of this loop
            break

    if not hooks:
        raise AirflowFailException(
            f"No SSH connections found.\n"
            f"Please set up a connection '{ssh_connection_id_prefix}_1' in the Airflow UI ('Admin -> Connections')."
        )

    ssh_hook = hooks[attempt_no % len(hooks)]
    logging.info(
        f"Using {ssh_hook.ssh_conn_id=} of {len(hooks)} connections (attempt {attempt_no})"
    )
    return ssh_hook
