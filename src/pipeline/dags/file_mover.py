"""DAG to move files to backup folder on instrument disk."""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param, ParamsDict  # ty: ignore[missing-module-member]

from pipeline.dags.impl.mover_impl import get_files_to_move, move_files
from pipeline.lib.common.constants import (
    AIRFLOW_QUEUE_PREFIX,
)
from pipeline.lib.common.keys import (
    DAG_DELIMITER,
    DagParams,
    Dags,
    Tasks,
)
from pipeline.lib.common.settings import (
    Concurrency,
    Timings,
    get_instrument_ids,
)


def create_file_mover_dag(instrument_id: str) -> None:
    """Create file_mover dag."""
    with (
        DAG(
            f"{Dags.FILE_MOVER}{DAG_DELIMITER}{instrument_id}",
            schedule=None,
            catchup=False,
            # these are the default arguments for each TASK
            default_args={
                "depends_on_past": False,
                "retries": 4,
                "retry_delay": timedelta(minutes=5),
                # this maps the DAG to the worker that is responsible for that queue, cf. docker-compose.yaml
                # and https://airflow.apache.org/docs/apache-airflow-providers-celery/stable/celery_executor.html#queues
                "queue": f"{AIRFLOW_QUEUE_PREFIX}file_mover",  # no instrument-specific queue for file mover, they all share the same worker(s)
            },
            description="Move file from acquisition folder to backup folder on instrument.",
            tags={"mover", instrument_id},
            params=ParamsDict(
                {DagParams.RAW_FILE_ID: Param(type="string", minLength=3)}
            ),
        ) as dag
    ):
        dag.doc_md = __doc__

        get_files_to_move_ = PythonOperator(
            task_id=Tasks.GET_FILES_TO_MOVE,
            python_callable=get_files_to_move,
        )

        move_raw_files_ = PythonOperator(
            task_id=Tasks.MOVE_RAW_FILES,
            python_callable=move_files,
            max_active_tis_per_dag=Concurrency.MAXNO_MOVE_RAW_FILE_TASKS_PER_DAG,
            retry_delay=timedelta(minutes=Timings.FILE_MOVE_RETRY_DELAY_M),
            retry_exponential_backoff=True,
            execution_timeout=timedelta(minutes=Timings.MOVE_RAW_FILE_TASK_TIMEOUT_M),
        )

    get_files_to_move_ >> move_raw_files_


for instrument_id in get_instrument_ids():
    create_file_mover_dag(instrument_id)
