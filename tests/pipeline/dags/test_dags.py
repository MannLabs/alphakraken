"""Test thats DAGs are correctly loaded."""

import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from airflow.models import DagBag
from airflow.sdk import Connection
from airflow.serialization.serialized_objects import DagSerialization
from airflow.task.priority_strategy import validate_and_load_priority_weight_strategy

from pipeline.lib.common.priority_weight import NEWEST_FIRST_PRIORITY_WEIGHT_STRATEGY
from pipeline.lib.common.settings import Concurrency, Timings

DAG_FOLDER = Path(__file__).parents[3] / "src/pipeline/dags"

# Note: mocking in this module is not straightforward, as in dagbag.py:347 modules are imported again


@pytest.fixture
def fixture_cluster_ssh_connection_uri() -> str:
    """Fixture for a mock cluster SSH connection URI."""
    mock_cluster_ssh_connection = Connection(
        conn_id="cluster_ssh_connection",
        conn_type="ssh",
        host="mock-conn-host",
    )
    return mock_cluster_ssh_connection.get_uri()


@pytest.fixture
def dagbag(fixture_cluster_ssh_connection_uri: str) -> DagBag:
    """Fixture for a DagBag instance with the DAGs loaded."""
    with (
        patch.dict(
            "os.environ",
            AIRFLOW_CONN_CLUSTER_SSH_CONNECTION=fixture_cluster_ssh_connection_uri,
            ENV_NAME="_test_",
            AIRFLOW__CORE__LOAD_EXAMPLES="False",
        ),
    ):
        return DagBag(dag_folder=DAG_FOLDER)


def test_dag_load_instrument_watcher(dagbag: DagBag) -> None:
    """Test that instrument_watcher loads correctly."""
    # when
    for instrument in [
        "_test1_",
    ]:
        dag = dagbag.get_dag(dag_id=f"instrument_watcher.{instrument}")

        # then
        assert dagbag.import_errors == {}
        assert dag is not None
        assert len(dag.tasks) == 4


def test_dag_load_acquisition_handler(dagbag: DagBag) -> None:
    """Test that acquisition_handler loads correctly."""
    # when
    for instrument in [
        "_test1_",
    ]:
        dag = dagbag.get_dag(dag_id=f"acquisition_handler.{instrument}")

        # then
        assert dagbag.import_errors == {}
        assert dag is not None
        assert len(dag.tasks) == 5


def test_dag_load_acquisition_processor(dagbag: DagBag) -> None:
    """Test that instrument_watcher loads correctly."""
    # when
    for instrument in [
        "_test1_",
    ]:
        dag = dagbag.get_dag(dag_id=f"acquisition_processor.{instrument}")

        # then
        assert dagbag.import_errors == {}
        assert dag is not None
        assert len(dag.tasks) == 8


def test_submit_job_waits_for_the_cluster_outside_of_a_worker_slot(
    dagbag: DagBag,
) -> None:
    """Test that submit_job is retried with a growing, capped delay."""
    # when
    task = dagbag.get_dag(dag_id="acquisition_processor._test1_").get_task(
        "processing.submit_job"
    )

    # then
    assert task.retries == Timings.SUBMIT_JOB_RETRIES
    assert task.retry_delay == timedelta(minutes=1)
    assert task.retry_exponential_backoff == Timings.SUBMIT_JOB_RETRY_BACKOFF_MULTIPLIER
    assert task.max_retry_delay == timedelta(
        minutes=Timings.SUBMIT_JOB_MAX_RETRY_DELAY_M
    )
    assert task.max_active_tis_per_dag == Concurrency.MAXNO_SUBMIT_JOB_TASKS_PER_DAG


def test_backup_has_priority_over_processing(dagbag: DagBag) -> None:
    """Test that every acquisition_handler task outranks every acquisition_processor task, but not the watcher."""
    # when
    handler_weights, processor_weights, watcher_weights = (
        [
            validate_and_load_priority_weight_strategy(task.weight_rule).get_weight(
                SimpleNamespace(task=task)  # type: ignore[ty:invalid-argument-type]
            )
            for task in dagbag.get_dag(dag_id=dag_id).tasks
        ]
        for dag_id in [
            "acquisition_handler._test1_",
            "acquisition_processor._test1_",
            "instrument_watcher._test1_",
        ]
    )

    # then
    assert min(handler_weights) > max(processor_weights)
    assert max(watcher_weights) > max(handler_weights)


def test_processor_dag_does_not_change_between_parses(dagbag: DagBag) -> None:
    """Test that the acquisition_processor definition holds neither a weight nor a memory address.

    Either would give a new DAG version with every parse.
    """
    dag = dagbag.get_dag(dag_id="acquisition_processor._test1_")

    # when
    serialized_dag = json.dumps(DagSerialization.to_dict(dag))

    # then
    assert {task.priority_weight for task in dag.tasks} == {1}
    assert " object at 0x" not in serialized_dag
    assert NEWEST_FIRST_PRIORITY_WEIGHT_STRATEGY in serialized_dag


def test_dag_load_file_mover(dagbag: DagBag) -> None:
    """Test that file_mover loads correctly."""
    # when
    for instrument in [
        "_test1_",
    ]:
        dag = dagbag.get_dag(dag_id=f"file_mover.{instrument}")

        # then
        assert dagbag.import_errors == {}
        assert dag is not None
        assert len(dag.tasks) == 2


def test_dag_load_file_remover(dagbag: DagBag) -> None:
    """Test that file_remover loads correctly."""
    # when
    dag = dagbag.get_dag(dag_id="file_remover")

    # then
    assert dagbag.import_errors == {}
    assert dag is not None
    assert len(dag.tasks) == 2
    assert dag.timetable.expression == Timings.FILE_REMOVER_SCHEDULE


def test_dag_load_cluster_job_poller(dagbag: DagBag) -> None:
    """Test that cluster_job_poller loads correctly."""
    # when
    dag = dagbag.get_dag(dag_id="cluster_job_poller")

    # then
    assert dagbag.import_errors == {}
    assert dag is not None
    assert len(dag.tasks) == 1
