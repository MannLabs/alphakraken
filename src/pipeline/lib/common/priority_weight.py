"""Priority weight strategies, cf. https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/priority-weight.html ."""

from datetime import datetime

import pytz
from airflow.models.taskinstance import TaskInstance
from airflow.task.priority_strategy import PriorityWeightStrategy

_SECONDS_PER_MINUTE = 60


class NewestFirstPriorityWeightStrategy(PriorityWeightStrategy):
    """Give a task instance a higher weight the later it is created (last in, first out).

    The weight is the number of minutes since the start of the year. Airflow asks for it when it creates
    the task instance, and again before each retry.
    """

    def get_weight(self, ti: TaskInstance) -> int:  # noqa: ARG002
        """Return the weight of the task instance `ti`."""
        # Counting from the start of the year bounds the weights (< 527041), so they stay below the constant
        # weights of the other DAGs for good. The price: a backlog that spans New Year is processed oldest first.
        now = datetime.now(tz=pytz.utc)
        start_of_year = datetime(now.year, 1, 1, tzinfo=pytz.utc)
        return int((now - start_of_year).total_seconds() // _SECONDS_PER_MINUTE)


NEWEST_FIRST_PRIORITY_WEIGHT_STRATEGY = f"{NewestFirstPriorityWeightStrategy.__module__}.{NewestFirstPriorityWeightStrategy.__qualname__}"
