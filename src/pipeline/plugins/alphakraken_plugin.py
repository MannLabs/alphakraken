"""Airflow plugin that registers the custom extensions of AlphaKraken."""

from airflow.plugins_manager import AirflowPlugin

from pipeline.lib.common.priority_weight import NewestFirstPriorityWeightStrategy


class AlphaKrakenPlugin(AirflowPlugin):
    """Register the priority weight strategies."""

    name = "alphakraken_plugin"
    priority_weight_strategies = [NewestFirstPriorityWeightStrategy]  # noqa: RUF012
