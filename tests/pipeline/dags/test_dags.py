"""Test thats DAGs are correctly loaded."""

from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from airflow.models import DagBag
from airflow.sdk import Connection

from pipeline.lib.common.settings import Timings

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
