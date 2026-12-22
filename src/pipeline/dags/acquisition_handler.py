"""DAG to watch acquisition, copy raw files and trigger follow-up DAGs."""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.standard.operators.python import (
    PythonOperator,
    ShortCircuitOperator,
)
from airflow.sdk import DAG, Param, ParamsDict  # ty: ignore[missing-module-member]
from airflow.task.trigger_rule import TriggerRule

from pipeline.dags.impl.handler_impl import (
    compute_checksum,
    copy_raw_file,
    start_acquisition_processor,
    start_file_mover,
    start_s3_uploader,
)
from pipeline.lib.callbacks import on_failure_callback
from pipeline.lib.common.constants import (
    AIRFLOW_QUEUE_PREFIX,
    Pools,
)
from pipeline.lib.common.keys import (
    DAG_DELIMITER,
    DagParams,
    Dags,
    OpArgs,
    Tasks,
)
from pipeline.lib.common.settings import (
    Concurrency,
    Timings,
    get_instrument_ids,
)
from pipeline.lib.sensors.acquisition_monitor import AcquisitionMonitor
from shared.config.yamlsettings import is_s3_upload_enabled


def create_acquisition_handler_dag(instrument_id: str) -> None:
    """Create acquisition_handler dag for instrument with `instrument_id`."""
    with DAG(
        f"{Dags.ACQUISITION_HANDLER}{DAG_DELIMITER}{instrument_id}",
        schedule=None,
        # max_active_runs=32,
        # max_active_tasks=32,
        # these are the default arguments for each TASK
        default_args={
            "depends_on_past": False,
            "retries": 4,
            "retry_delay": timedelta(minutes=1),
            # this maps the DAG to the worker that is responsible for that queue, cf. docker-compose.yaml
            # and https://airflow.apache.org/docs/apache-airflow-providers-celery/stable/celery_executor.html#queues
            "queue": f"{AIRFLOW_QUEUE_PREFIX}{instrument_id}",
            # this callback is executed when tasks fail
            "on_failure_callback": on_failure_callback,
            # finish tasks before tackling new ones, otherwise on catch up all hashsums would be calculated first before any copying
            # cf. https://airflow.apache.org/docs/apache-airflow/2.10.5/administration-and-deployment/priority-weight.html
            "weight_rule": "upstream",
            "priority_weight": Concurrency.ACQUISITION_HANDLER_PRIORITY_WEIGHT,
        },
        description="Watch acquisition, handle raw files and trigger follow-up DAGs on demand.",
        catchup=False,
        tags={"handler", instrument_id},
        params=ParamsDict({DagParams.RAW_FILE_ID: Param(type="string", minLength=3)}),
    ) as dag:
        dag.doc_md = __doc__

        monitor_acquisition_ = AcquisitionMonitor(
            task_id=Tasks.MONITOR_ACQUISITION,
            instrument_id=instrument_id,
            poke_interval=Timings.ACQUISITION_MONITOR_POKE_INTERVAL_S,
            max_active_tis_per_dag=Concurrency.MAXNO_MONITOR_ACQUISITION_TASKS_PER_DAG,
            execution_timeout=timedelta(minutes=Timings.ACQUISITION_MONITOR_TIMEOUT_M),
        )

        compute_checksum_ = ShortCircuitOperator(
            task_id=Tasks.COMPUTE_CHECKSUM,
            python_callable=compute_checksum,
            max_active_tis_per_dag=Concurrency.MAXNO_COPY_RAW_FILE_TASKS_PER_DAG,
            execution_timeout=timedelta(minutes=Timings.RAW_DATA_COPY_TASK_TIMEOUT_M),
            pool=Pools.FILE_COPY_POOL,  # uses file_copy_pool because hash computation also requires file transfer over network
        )

        copy_raw_file_ = PythonOperator(
            task_id=Tasks.COPY_RAW_FILE,
            python_callable=copy_raw_file,
            max_active_tis_per_dag=Concurrency.MAXNO_COPY_RAW_FILE_TASKS_PER_DAG,
            execution_timeout=timedelta(minutes=Timings.RAW_DATA_COPY_TASK_TIMEOUT_M),
            pool=Pools.FILE_COPY_POOL,
        )

        start_acquisition_processor_ = PythonOperator(
            task_id=Tasks.START_ACQUISITION_PROCESSOR,
            python_callable=start_acquisition_processor,
            op_kwargs={OpArgs.INSTRUMENT_ID: instrument_id},
        )

        # run regardless of start_acquisition_processor outcome, but only if copy_raw_file succeeded
        if is_s3_upload_enabled():
            start_s3_uploader_ = PythonOperator(
                task_id=Tasks.START_S3_UPLOADER,
                python_callable=start_s3_uploader,
                trigger_rule=TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
            )

        start_file_mover_ = PythonOperator(
            task_id=Tasks.START_FILE_MOVER,
            python_callable=start_file_mover,
            op_kwargs={OpArgs.INSTRUMENT_ID: instrument_id},
            trigger_rule=TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
        )

    (
        monitor_acquisition_
        >> compute_checksum_
        >> copy_raw_file_
        >> start_acquisition_processor_
    )
    if not is_s3_upload_enabled():
        [copy_raw_file_, start_acquisition_processor_] >> start_file_mover_
    else:
        (
            [copy_raw_file_, start_acquisition_processor_]
            >> start_s3_uploader_
            >> start_file_mover_
        )


for instrument_id in get_instrument_ids():
    create_acquisition_handler_dag(instrument_id)
